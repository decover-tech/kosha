//! Stable document row ids and the namespace vector index reference
//! (G4 step 1, `work/handoffs/design-g4-namespace-ivf.md` §3-§4).
//!
//! A *row id* is a namespace-monotonic `u64` naming one stored version of
//! one document. It survives compaction (the merged segment carries its
//! inputs' row ids) and is never reused, so an index built over row ids
//! stays valid while compaction moves documents between segments.
//!
//! Where row ids live:
//!
//! - A segment that was never rewritten (a flush) has an **implicit** span:
//!   [`RowIdSpan`] `{lo, hi}` in its manifest entry, `row_id = lo + doc_seq`.
//!   Nothing is written into the segment; the span is assigned when the
//!   entry is first published ([`crate::Manifest::assign_row_ids`]), under
//!   the same compare-and-swap that advances
//!   [`crate::Manifest::next_row_id`]. Two writers can therefore never hand
//!   out the same id: whichever CAS loses re-assigns after its rebase.
//! - A compaction output has a **file** span (`f = true`): its row ids are
//!   arbitrary (copied from the inputs) and stored per `doc_seq` in
//!   [`ROW_IDS_FILE`] beside the segment's other files; `lo`/`hi` bound
//!   them for routing.
//!
//! Nothing here is on unless the process opts in ([`namespace_ivf_enabled`],
//! `KOSHA_NAMESPACE_IVF`, default off) **and** the namespace's schema sets
//! `vector_index.mode` to something other than `per_segment`. With either
//! off, manifests and segments are byte-identical to before.

use serde::{Deserialize, Serialize};

use crate::{DistanceMetric, KoshaError};

/// Per-segment row-id file written by compaction (file spans only).
pub const ROW_IDS_FILE: &str = "row_ids.bin";

/// Magic prefix of [`ROW_IDS_FILE`] ("KRI1", little-endian u32).
const ROW_IDS_MAGIC: u32 = u32::from_le_bytes(*b"KRI1");

/// A document a compaction copied from an input that had no row ids yet
/// (an input not published with a span). It is left out of every
/// namespace vector index; see the module doc.
pub const NO_ROW_ID: u64 = u64::MAX;

/// Where one segment's row ids come from. Serialized compactly into the
/// manifest entry as `"rid": {"lo": .., "hi": .., "f": true?}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowIdSpan {
    /// Smallest row id in the segment.
    pub lo: u64,
    /// Largest row id in the segment (inclusive).
    pub hi: u64,
    /// `true`: per-`doc_seq` ids are in [`ROW_IDS_FILE`]. `false`:
    /// `row_id = lo + doc_seq`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub f: bool,
}

impl RowIdSpan {
    /// The implicit span of a freshly published segment of `doc_count`
    /// documents starting at `lo`. `None` for an empty segment.
    pub fn implicit(lo: u64, doc_count: u32) -> Option<Self> {
        (doc_count > 0).then(|| Self {
            lo,
            hi: lo + doc_count as u64 - 1,
            f: false,
        })
    }

    /// Whether `row_id` may be in this segment.
    pub fn may_contain(&self, row_id: u64) -> bool {
        self.lo <= row_id && row_id <= self.hi
    }

    /// The implicit span's `doc_seq` for `row_id`, if it is in range.
    pub fn implicit_doc_seq(&self, row_id: u64) -> Option<u32> {
        (!self.f && self.may_contain(row_id)).then(|| (row_id - self.lo) as u32)
    }
}

/// Encode a segment's per-`doc_seq` row ids ([`ROW_IDS_FILE`]):
/// `[magic u32][count u32]` then zig-zag delta varints (first delta from
/// 0). Arrival-ordered compactions copy runs of consecutive ids, which
/// cost one byte each; [`NO_ROW_ID`] encodes like any other value.
pub fn encode_row_ids(ids: &[u64]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + ids.len() * 2);
    out.extend_from_slice(&ROW_IDS_MAGIC.to_le_bytes());
    out.extend_from_slice(&(ids.len() as u32).to_le_bytes());
    let mut prev = 0u64;
    for &id in ids {
        let delta = id.wrapping_sub(prev) as i64;
        let mut zz = ((delta << 1) ^ (delta >> 63)) as u64;
        loop {
            let byte = (zz & 0x7f) as u8;
            zz >>= 7;
            if zz == 0 {
                out.push(byte);
                break;
            }
            out.push(byte | 0x80);
        }
        prev = id;
    }
    out
}

/// Decode [`encode_row_ids`]: one `u64` per `doc_seq`.
pub fn decode_row_ids(bytes: &[u8]) -> Result<Vec<u64>, KoshaError> {
    let corrupt = |why: &str| KoshaError::CorruptSegment(format!("{ROW_IDS_FILE}: {why}"));
    if bytes.len() < 8 {
        return Err(corrupt("truncated header"));
    }
    if u32::from_le_bytes(bytes[0..4].try_into().unwrap()) != ROW_IDS_MAGIC {
        return Err(corrupt("bad magic"));
    }
    let count = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    // Every id takes at least one byte: a count above the payload is corrupt
    // (and would otherwise size an allocation from untrusted input).
    if count > bytes.len() - 8 {
        return Err(corrupt("count exceeds payload"));
    }
    let mut ids = Vec::with_capacity(count);
    let mut pos = 8;
    let mut prev = 0u64;
    for _ in 0..count {
        let mut zz = 0u64;
        let mut shift = 0u32;
        loop {
            let Some(&byte) = bytes.get(pos) else {
                return Err(corrupt("truncated varint"));
            };
            pos += 1;
            if shift >= 64 {
                return Err(corrupt("varint overflow"));
            }
            zz |= ((byte & 0x7f) as u64) << shift;
            shift += 7;
            if byte & 0x80 == 0 {
                break;
            }
        }
        let delta = ((zz >> 1) as i64) ^ -((zz & 1) as i64);
        let id = prev.wrapping_add(delta as u64);
        ids.push(id);
        prev = id;
    }
    if pos != bytes.len() {
        return Err(corrupt("trailing bytes"));
    }
    Ok(ids)
}

/// How a namespace's kNN uses a namespace-wide vector index
/// (`schema.vector_index.mode`, design D1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorIndexMode {
    /// Today's path only; no row ids are assigned, no index is built.
    #[default]
    PerSegment,
    /// Row ids are assigned at publish and an index may be built on
    /// demand; kNN queries also run on the index in the background and
    /// record its recall against the served result. Served results are
    /// unchanged.
    Shadow,
    /// A mode this binary does not know (set by a newer one): treated as
    /// `per_segment`, so an older binary never assigns or reads anything
    /// for it.
    #[serde(other)]
    Unknown,
}

/// `schema.vector_index`: the per-namespace opt-in.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct VectorIndexSetting {
    #[serde(default)]
    pub mode: VectorIndexMode,
}

/// One built namespace vector index, referenced from the manifest
/// (`Manifest::vector_indexes`, keyed by vector field). The objects live
/// under `prefix` (`{ns}/ivf/{field}/g{generation}`); see
/// `kosha_segment::namespace_ivf` for their layout.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorIndexRef {
    pub generation: u64,
    /// Storage-relative directory of the index objects.
    pub prefix: String,
    pub dim: u32,
    pub metric: DistanceMetric,
    /// Top-level (L1) cells.
    pub cells: u32,
    /// Fine clusters over all cells.
    pub clusters: u32,
    /// Vectors indexed.
    pub docs: u64,
    /// Every row id below this was considered by the build: a row id at
    /// or above it (or a segment without a span) is *uncovered* and only
    /// reachable through the per-segment path.
    pub covered_below: u64,
    /// Manifest version the build read.
    pub built_from_version: u64,
    /// Total bytes of the index objects.
    pub bytes: u64,
    pub built_at_ms: u64,
}

/// `KOSHA_NAMESPACE_IVF` (G4 step 1): the process-wide switch for row ids,
/// the namespace index builder and shadow reads. Default off: with it off
/// a namespace's `vector_index` setting is stored but has no effect.
pub fn namespace_ivf_enabled() -> bool {
    use std::sync::atomic::Ordering;
    match FORCE.load(Ordering::Relaxed) {
        1 => return true,
        2 => return false,
        _ => {}
    }
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| {
        matches!(
            std::env::var("KOSHA_NAMESPACE_IVF")
                .ok()
                .map(|v| v.trim().to_ascii_lowercase())
                .as_deref(),
            Some("1" | "true" | "on")
        )
    })
}

static FORCE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

/// Tests: force [`namespace_ivf_enabled`] on (`Some(true)`), off, or back
/// to the environment (`None`). Process-wide; it only matters for
/// namespaces whose schema opts in, which only G4 tests create.
pub fn set_namespace_ivf_enabled_for_tests(on: Option<bool>) {
    FORCE.store(
        match on {
            Some(true) => 1,
            Some(false) => 2,
            None => 0,
        },
        std::sync::atomic::Ordering::Relaxed,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_ids_round_trip_including_gaps_reversals_and_the_sentinel() {
        let ids = vec![0, 1, 2, 3, 1000, 999, 5, NO_ROW_ID, 7, u64::MAX - 1, 0];
        let bytes = encode_row_ids(&ids);
        assert_eq!(decode_row_ids(&bytes).unwrap(), ids);
        let consecutive: Vec<u64> = (5_000_000..5_010_000).collect();
        let bytes = encode_row_ids(&consecutive);
        // One byte per id after the first: the arrival-order case.
        assert!(bytes.len() <= 8 + 4 + consecutive.len(), "{}", bytes.len());
        assert_eq!(decode_row_ids(&bytes).unwrap(), consecutive);
        assert_eq!(
            decode_row_ids(&encode_row_ids(&[])).unwrap(),
            Vec::<u64>::new()
        );
    }

    #[test]
    fn corrupt_row_id_files_are_refused() {
        let good = encode_row_ids(&[1, 2, 3]);
        assert!(decode_row_ids(&good[..good.len() - 1]).is_err());
        let mut extra = good.clone();
        extra.push(0);
        assert!(decode_row_ids(&extra).is_err());
        let mut magic = good.clone();
        magic[0] ^= 1;
        assert!(decode_row_ids(&magic).is_err());
        let mut huge = good;
        huge[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_row_ids(&huge).is_err());
    }

    fn manifest(docs: &[u32]) -> crate::Manifest {
        let mut m = crate::Manifest::empty(3);
        for (i, &n) in docs.iter().enumerate() {
            m.segments.push(crate::ManifestEntry::new(
                crate::SegmentId(format!("s{i}")),
                n,
            ));
        }
        m
    }

    #[test]
    fn a_manifest_without_row_ids_serializes_exactly_as_before() {
        let m = manifest(&[5, 7]);
        let json = serde_json::to_string(&m).unwrap();
        assert!(!json.contains("rid"), "{json}");
        assert!(!json.contains("next_row_id"), "{json}");
        assert!(!json.contains("vector_indexes"), "{json}");
        // And an old manifest (no such fields) parses with them empty.
        let back: crate::Manifest = serde_json::from_str(&json).unwrap();
        assert_eq!(back.next_row_id, 0);
        assert!(back.vector_indexes.is_empty());
        assert!(back.segments.iter().all(|e| e.row_ids.is_none()));
    }

    #[test]
    fn assignment_is_dense_monotonic_and_survives_serde() {
        let mut m = manifest(&[5, 0, 7]);
        assert_eq!(m.assign_row_ids(), 2);
        assert_eq!(m.segments[0].row_ids, RowIdSpan::implicit(0, 5));
        assert_eq!(m.segments[1].row_ids, None, "an empty segment holds no id");
        assert_eq!(m.segments[2].row_ids, RowIdSpan::implicit(5, 7));
        assert_eq!(m.next_row_id, 12);
        // Already-assigned spans never move.
        assert_eq!(m.assign_row_ids(), 0);
        assert_eq!(m.next_row_id, 12);
        m.segments
            .push(crate::ManifestEntry::new(crate::SegmentId("s3".into()), 3));
        m.assign_row_ids();
        assert_eq!(m.segments[3].row_ids, RowIdSpan::implicit(12, 3));
        let back: crate::Manifest =
            serde_json::from_str(&serde_json::to_string(&m).unwrap()).unwrap();
        assert_eq!(back.next_row_id, 15);
        let spans: Vec<_> = back.segments.iter().map(|e| e.row_ids).collect();
        let before: Vec<_> = m.segments.iter().map(|e| e.row_ids).collect();
        assert_eq!(spans, before);
    }

    #[test]
    fn the_counter_never_reissues_an_id_a_span_or_an_index_holds() {
        // A manifest republished without its counter (e.g. by an older
        // binary) still never hands out an id below a live span or the
        // coverage of a built index.
        let mut m = manifest(&[4]);
        m.segments[0].row_ids = Some(RowIdSpan {
            lo: 90,
            hi: 99,
            f: true,
        });
        m.vector_indexes.insert(
            "v".into(),
            VectorIndexRef {
                generation: 1,
                prefix: "ns/ivf/v/g1".into(),
                dim: 4,
                metric: DistanceMetric::Cosine,
                cells: 1,
                clusters: 1,
                docs: 1,
                covered_below: 250,
                built_from_version: 1,
                bytes: 1,
                built_at_ms: 0,
            },
        );
        m.segments
            .push(crate::ManifestEntry::new(crate::SegmentId("new".into()), 2));
        m.assign_row_ids();
        assert_eq!(m.segments[1].row_ids, RowIdSpan::implicit(250, 2));
        assert_eq!(m.next_row_id, 252);
    }

    #[test]
    fn row_ids_are_wanted_only_with_the_switch_and_the_opt_in() {
        let mut m = manifest(&[1]);
        set_namespace_ivf_enabled_for_tests(Some(true));
        assert!(!m.row_ids_wanted(), "no schema opt-in");
        m.schema = Some(crate::NamespaceSchema {
            vector_index: Some(VectorIndexSetting {
                mode: VectorIndexMode::PerSegment,
            }),
            ..Default::default()
        });
        assert!(!m.row_ids_wanted());
        m.schema.as_mut().unwrap().vector_index = Some(VectorIndexSetting {
            mode: VectorIndexMode::Shadow,
        });
        assert!(m.row_ids_wanted());
        set_namespace_ivf_enabled_for_tests(Some(false));
        assert!(!m.row_ids_wanted(), "switch off");
        set_namespace_ivf_enabled_for_tests(None);
        let json = serde_json::to_string(m.schema.as_ref().unwrap()).unwrap();
        assert!(
            json.contains(r#""vector_index":{"mode":"shadow"}"#),
            "{json}"
        );
    }

    #[test]
    fn an_unknown_mode_from_a_newer_binary_parses_and_counts_as_off() {
        let setting: VectorIndexSetting = serde_json::from_str(r#"{"mode":"global"}"#).unwrap();
        assert_eq!(setting.mode, VectorIndexMode::Unknown);
        let mut m = manifest(&[1]);
        m.schema = Some(crate::NamespaceSchema {
            vector_index: Some(setting),
            ..Default::default()
        });
        set_namespace_ivf_enabled_for_tests(Some(true));
        assert!(!m.row_ids_wanted());
        set_namespace_ivf_enabled_for_tests(None);
    }

    #[test]
    fn implicit_spans_map_doc_seqs() {
        let span = RowIdSpan::implicit(100, 10).unwrap();
        assert_eq!((span.lo, span.hi), (100, 109));
        assert_eq!(span.implicit_doc_seq(100), Some(0));
        assert_eq!(span.implicit_doc_seq(109), Some(9));
        assert_eq!(span.implicit_doc_seq(110), None);
        assert!(RowIdSpan::implicit(5, 0).is_none());
        let file = RowIdSpan { f: true, ..span };
        assert_eq!(file.implicit_doc_seq(100), None);
    }
}
