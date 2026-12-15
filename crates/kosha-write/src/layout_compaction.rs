//! G2 phase B: layout-aware merge selection.
//!
//! Off unless the global switch [`LayoutPolicy::enabled`]
//! (`KOSHA_LAYOUT_COMPACTION`, default off) is on. With it off nothing here
//! runs and no new manifest field is written, so selection, flushes and
//! manifests are byte-for-byte today's.
//!
//! With it on:
//! - **arrival** (a namespace without a clustering key, or with
//!   `layout.disabled`): merges join only segments adjacent in arrival
//!   order (`ManifestEntry::arrival`), so a filter correlated with time
//!   keeps pruning after compaction (step 1);
//! - **clustered** (a learned or declared key): levelled compaction of
//!   sorted runs (step 2, [`crate::layout_compaction::select_levelled`]).
//!
//! `time_partition` namespaces keep the TWCS selector unchanged.

use std::sync::OnceLock;

use kosha_core::{Manifest, ManifestEntry, SegmentId};

use crate::compaction::{
    is_fully_deleted, over_tombstone_ratio_pub, tombstone_ratio, CompactMode, CompactOptions,
    CompactionPolicy, MergePlan,
};

/// `KOSHA_LAYOUT_COMPACTION`: the global switch for every G2 phase B
/// behaviour (arrival-neighbour merges, clustered levels, the learned-key
/// rewrite). `1`/`on`/`true` turns it on; anything else (and unset) is off.
/// Off is the default for this build: the rollout is the user's decision.
pub fn layout_compaction_from_env() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        let raw = std::env::var("KOSHA_LAYOUT_COMPACTION").unwrap_or_default();
        let on = matches!(
            raw.trim().to_ascii_lowercase().as_str(),
            "1" | "on" | "true" | "yes"
        );
        if on {
            eprintln!(
                "INFO: KOSHA_LAYOUT_COMPACTION=on: arrival-neighbour merges, clustered levels \
                 and learned clustering keys are active (G2 phase B)"
            );
        }
        on
    })
}

/// Layout knobs carried in [`CompactionPolicy`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayoutPolicy {
    /// The global switch (`KOSHA_LAYOUT_COMPACTION`).
    pub enabled: bool,
    /// Local scratch bytes compaction may use (the indexer's data volume).
    /// Derives the size ratio T and the per-job byte bound (§4.4). `None`
    /// (unknown) uses the segment cap's [`MIN_SIZE_RATIO`] shape.
    pub scratch_bytes: Option<u64>,
    /// Concurrent compaction jobs per pod sharing `scratch_bytes`.
    pub concurrency: usize,
    /// Bytes of legacy (other-epoch / unclustered) segments one plan may
    /// rewrite into the current layout: the throttle of the background
    /// rewrite. `None` = unthrottled (local `compact_namespace`); `Some(0)`
    /// = no rewrite now.
    pub rewrite_budget: Option<u64>,
}

impl LayoutPolicy {
    /// The switch off, whatever the environment says.
    pub fn off() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }

    /// The switch on, whatever the environment says (tests, explicit
    /// opt-in by an embedding caller).
    pub fn on() -> Self {
        Self {
            enabled: true,
            ..Self::default()
        }
    }
}

impl Default for LayoutPolicy {
    fn default() -> Self {
        Self {
            enabled: layout_compaction_from_env(),
            scratch_bytes: None,
            concurrency: 1,
            rewrite_budget: None,
        }
    }
}

/// Bounds of the derived size ratio T (design §4.4). Below 4 levels get
/// deep fast (opens grow as log_T); above 10 a partial merge's job (T+2
/// segments) no longer fits a scratch volume sized for today's merges.
pub const MIN_SIZE_RATIO: u32 = 4;
pub const MAX_SIZE_RATIO: u32 = 10;

/// T = clamp(scratch / (concurrency x S_cap) - 3, 4, 10): a partial merge
/// holds 1 upper + ~T lower inputs + 1 output in progress + 1 awaiting
/// publish, i.e. (T + 3) segments, per concurrent job. Prod indexer
/// (100 GiB, 2 jobs, 5 GiB cap) -> 7.
pub fn derive_size_ratio(scratch_bytes: Option<u64>, concurrency: usize, s_cap: u64) -> u32 {
    let Some(scratch) = scratch_bytes else {
        return MIN_SIZE_RATIO;
    };
    if s_cap == 0 {
        return MAX_SIZE_RATIO;
    }
    let per_job = scratch / concurrency.max(1) as u64;
    ((per_job / s_cap).saturating_sub(3) as u32).clamp(MIN_SIZE_RATIO, MAX_SIZE_RATIO)
}

/// Whether `manifest` is compacted by the arrival-neighbour selector:
/// switch on, no `time_partition`, and no usable clustering key.
pub fn uses_arrival(manifest: &Manifest, policy: &CompactionPolicy) -> bool {
    policy.layout.enabled && !has_time_partition(manifest) && sort_spec(manifest).is_none()
}

pub(crate) fn has_time_partition(manifest: &Manifest) -> bool {
    manifest
        .schema
        .as_ref()
        .is_some_and(|s| s.time_partition.is_some())
}

/// The namespace's current sort key, when it has a usable clustering key.
pub fn sort_spec(manifest: &Manifest) -> Option<kosha_core::layout::SortKeySpec> {
    manifest
        .schema
        .as_ref()?
        .layout
        .as_ref()
        .and_then(kosha_core::layout::SortKeySpec::from_layout)
}

/// The arrival interval of a merge output: the span of its inputs'.
/// `None` when no input has one.
pub fn merged_arrival<'a>(inputs: impl IntoIterator<Item = &'a ManifestEntry>) -> Option<[u64; 2]> {
    inputs
        .into_iter()
        .filter_map(|e| e.arrival)
        .reduce(|a, b| [a[0].min(b[0]), a[1].max(b[1])])
}

/// The manifest's segments in arrival order: segments without an arrival
/// interval (written before the switch) first, in manifest order, then by
/// `arrival[0]` (ties in manifest order).
pub fn arrival_order(manifest: &Manifest) -> Vec<&ManifestEntry> {
    let mut order: Vec<(usize, &ManifestEntry)> = manifest.segments.iter().enumerate().collect();
    order.sort_by_key(|(pos, e)| (e.arrival.map_or(0, |a| a[0].saturating_add(1)), *pos));
    order.into_iter().map(|(_, e)| e).collect()
}

/// Arrival-neighbour selection (design §4.1), tiered mode only.
///
/// 1. A tombstone-heavy segment (#464) is rewritten alone, most deleted
///    first: a single rewrite keeps its arrival interval, so it never
///    breaks adjacency.
/// 2. Segments are walked in arrival order and cut into *runs* of
///    consecutive mergeable segments (a candidate under the doc cap whose
///    size is known and under the byte cap). Any other segment ends a run.
/// 3. The newest run merges once it holds `trigger_mergeable_segments`;
///    an older run (closed on both sides) merges once it holds
///    `min_mergeable_segments`. Within the run, the oldest window of
///    consecutive segments under the byte cap and `max_segments_per_merge`
///    with at least two members is merged, in input order.
///
/// `candidates` are the segments the caller may read (all of them when
/// planning from remote sizes); a segment that is not a candidate ends a
/// run, so two segments are never merged across one that stays.
pub fn select_arrival<G>(
    manifest: &Manifest,
    opts: &CompactOptions,
    candidates: &[ManifestEntry],
    segment_bytes: &mut G,
) -> Option<MergePlan>
where
    G: FnMut(&SegmentId) -> Option<u64>,
{
    debug_assert_eq!(opts.mode, CompactMode::Tiered);
    let policy = &opts.policy;
    let is_candidate = |e: &ManifestEntry| candidates.iter().any(|c| c.segment_id == e.segment_id);

    let mut heavy: Vec<&ManifestEntry> = candidates
        .iter()
        .filter(|e| over_tombstone_ratio_pub(manifest, policy, e))
        .collect();
    heavy.sort_by(|a, b| {
        tombstone_ratio(manifest, b)
            .total_cmp(&tombstone_ratio(manifest, a))
            .then_with(|| a.segment_id.0.cmp(&b.segment_id.0))
    });
    if let Some(e) = heavy.first() {
        let bytes = segment_bytes(&e.segment_id);
        if bytes.is_some() {
            return Some(MergePlan::new(vec![(*e).clone()]));
        }
    }

    let cap = policy.max_merged_segment_bytes;
    let order = arrival_order(manifest);
    let mut runs: Vec<Vec<(u64, &ManifestEntry)>> = vec![Vec::new()];
    for e in order {
        let bytes = segment_bytes(&e.segment_id);
        let mergeable = is_candidate(e)
            && !is_fully_deleted(e, manifest.tombstones.get(&e.segment_id))
            && (policy.max_mergeable_docs == 0 || e.doc_count < policy.max_mergeable_docs)
            && !over_tombstone_ratio_pub(manifest, policy, e)
            && bytes.is_some_and(|b| cap == 0 || b < cap);
        if mergeable {
            runs.last_mut().unwrap().push((bytes.unwrap(), e));
        } else if !runs.last().unwrap().is_empty() {
            runs.push(Vec::new());
        }
    }
    let newest_open = runs.last().is_some_and(|r| !r.is_empty());
    let last = runs.len() - 1;
    // Newest run first: it is where fresh flushes accumulate.
    for (i, run) in runs.iter().enumerate().rev() {
        let need = if i == last && newest_open {
            policy.trigger_mergeable_segments
        } else {
            policy.min_mergeable_segments
        };
        if run.len() < need.max(2) {
            continue;
        }
        for start in 0..run.len() {
            let mut total = 0u64;
            let mut inputs = Vec::new();
            for (bytes, e) in &run[start..] {
                if inputs.len() >= policy.max_segments_per_merge
                    || (cap > 0 && total.saturating_add(*bytes) > cap)
                {
                    break;
                }
                total += bytes;
                inputs.push((*e).clone());
            }
            if inputs.len() >= policy.min_mergeable_segments.max(2) {
                return Some(MergePlan::new(inputs));
            }
        }
    }
    None
}

/// `needs_compaction` under the arrival selector: exactly "a plan exists",
/// from manifest sizes (`size_bytes`), so the scheduler is not woken for a
/// namespace whose small segments sit in runs too short to merge.
pub fn arrival_needs_compaction(manifest: &Manifest, policy: &CompactionPolicy) -> bool {
    let opts = CompactOptions::tiered(policy.clone());
    let candidates: Vec<ManifestEntry> = manifest.segments.clone();
    let sizes: std::collections::HashMap<&SegmentId, Option<u64>> = manifest
        .segments
        .iter()
        .map(|e| (&e.segment_id, e.size_bytes))
        .collect();
    select_arrival(manifest, &opts, &candidates, &mut |id| {
        sizes.get(id).copied().flatten()
    })
    .is_some()
}

/// The order that sorts `docs` by the namespace's clustering key for a
/// flush, or `None` when nothing should be reordered: the switch is off,
/// there is no key, the namespace is time-partitioned (TWCS sorts its own
/// way), or the batch holds one id twice (reordering two copies could
/// change which one wins).
pub fn flush_sort_order(
    manifest: &Manifest,
    enabled: bool,
    docs: &[kosha_core::Document],
) -> Option<Vec<usize>> {
    if !enabled || has_time_partition(manifest) || docs.len() < 2 {
        return None;
    }
    let spec = sort_spec(manifest)?;
    let mut ids = std::collections::HashSet::with_capacity(docs.len());
    if !docs.iter().all(|d| ids.insert(d.id.0.as_str())) {
        return None;
    }
    drop(ids);
    let keys: Vec<Vec<u8>> = docs.iter().map(|d| spec.sort_key(&d.fields)).collect();
    let mut order: Vec<usize> = (0..docs.len()).collect();
    order.sort_by(|&a, &b| {
        keys[a]
            .cmp(&keys[b])
            .then_with(|| docs[a].id.0.cmp(&docs[b].id.0))
    });
    Some(order)
}

/// Reorder `items` by `order` (a permutation from [`flush_sort_order`]).
pub fn apply_order<T>(items: Vec<T>, order: &[usize]) -> Vec<T> {
    let mut slots: Vec<Option<T>> = items.into_iter().map(Some).collect();
    order
        .iter()
        .map(|&i| slots[i].take().expect("order is a permutation"))
        .collect()
}

/// Sort `docs` (and `seqs` alongside, when given) in place by the
/// clustering key; see [`flush_sort_order`].
pub fn sort_flush_docs(
    manifest: &Manifest,
    enabled: bool,
    docs: &mut Vec<kosha_core::Document>,
    seqs: Option<&mut Vec<u64>>,
) {
    let Some(order) = flush_sort_order(manifest, enabled, docs) else {
        return;
    };
    if let Some(seqs) = seqs {
        if seqs.len() == docs.len() {
            *seqs = apply_order(std::mem::take(seqs), &order);
        } else {
            return;
        }
    }
    *docs = apply_order(std::mem::take(docs), &order);
}

/// The placement of a freshly flushed segment holding `docs` in this order
/// (switch on only): its arrival interval `[v, v]` (the manifest version
/// it is published under), and, for a clustered namespace whose rows are
/// in key order, a level-0 tag with the key range. Unsorted rows (a batch
/// that could not be reordered) get no level: the rewrite re-sorts them.
pub fn place_flushed(
    mut entry: ManifestEntry,
    manifest: &Manifest,
    enabled: bool,
    docs: &[kosha_core::Document],
) -> ManifestEntry {
    if !enabled {
        return entry;
    }
    entry.arrival = Some([manifest.version, manifest.version]);
    if has_time_partition(manifest) || docs.is_empty() {
        return entry;
    }
    let Some(spec) = sort_spec(manifest) else {
        return entry;
    };
    let mut prev: Option<Vec<u8>> = None;
    let mut first: Option<Vec<u8>> = None;
    for doc in docs {
        let key = spec.sort_key(&doc.fields);
        if prev.as_ref().is_some_and(|p| *p > key) {
            return entry;
        }
        if first.is_none() {
            first = Some(key.clone());
        }
        prev = Some(key);
    }
    entry.level = Some(kosha_core::layout::LevelTag {
        epoch: spec.epoch,
        level: 0,
        lo: first.unwrap_or_default(),
        hi: prev.unwrap_or_default(),
    });
    entry
}

/// What a clustered plan does with its inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanKind {
    /// Sorted k-way merge into key-contiguous outputs at `target_level`.
    Merge,
    /// Trivial move: relabel the inputs to `target_level`, no rewrite.
    Move,
}

/// How a clustered merge orders and places its outputs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanLayout {
    pub kind: PlanKind,
    /// Layout epoch the outputs are sorted under.
    pub epoch: u32,
    pub target_level: u8,
    /// Rotate the output at a key boundary once it holds about this many
    /// bytes (estimated from the inputs' bytes per document).
    pub target_bytes: u64,
}

#[cfg(test)]
mod arrival_tests {
    use super::*;
    use std::collections::HashMap;

    fn entry(id: &str, docs: u32, arrival: Option<u64>, bytes: u64) -> ManifestEntry {
        let mut e = ManifestEntry::new(SegmentId(id.into()), docs);
        e.arrival = arrival.map(|v| [v, v]);
        e.size_bytes = Some(bytes);
        e
    }

    fn opts(trigger: usize, cap: u64) -> CompactOptions {
        CompactOptions::tiered(CompactionPolicy {
            max_mergeable_docs: 0,
            max_segments_per_merge: 32,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: trigger,
            max_merged_segment_bytes: cap,
            tombstone_ratio_bp: None,
            layout: LayoutPolicy::on(),
        })
    }

    fn plan(m: &Manifest, o: &CompactOptions) -> Option<Vec<String>> {
        let sizes: HashMap<SegmentId, u64> = m
            .segments
            .iter()
            .map(|e| (e.segment_id.clone(), e.size_bytes.unwrap()))
            .collect();
        crate::compaction::plan_merge_group(m, o, |id| sizes.get(id).copied())
            .map(|p| p.inputs.iter().map(|e| e.segment_id.0.clone()).collect())
    }

    /// Smallest-first would merge the four 1-byte segments across the two
    /// big ones; arrival merging only joins neighbours.
    #[test]
    fn merges_only_arrival_neighbours() {
        // Manifest order differs from arrival order on purpose.
        let mut m = Manifest {
            segments: vec![
                entry("a", 1, Some(1), 1),
                entry("big1", 1000, Some(2), 100),
                entry("c", 1, Some(4), 1),
                entry("b", 1, Some(3), 1),
                entry("big2", 1000, Some(5), 100),
                entry("d", 1, Some(6), 1),
                entry("e", 1, Some(7), 2),
            ],
            ..Default::default()
        };
        let o = opts(2, 100);
        // Newest run [d, e] first.
        assert_eq!(plan(&m, &o).unwrap(), ["d", "e"]);
        m.segments.retain(|e| e.segment_id.0 != "e");
        // [d] alone; next the closed run [b, c] (arrival order).
        assert_eq!(plan(&m, &o).unwrap(), ["b", "c"]);
        // Today's selector picks the smallest four, across big1/big2.
        let mut today = o.clone();
        today.policy.layout = LayoutPolicy::off();
        today.policy.max_mergeable_docs = 500;
        let mut got = plan(&m, &today).unwrap();
        got.sort();
        assert_eq!(got, ["a", "b", "c", "d"]);
    }

    #[test]
    fn newest_run_waits_for_the_trigger_and_respects_the_cap() {
        let m = Manifest {
            segments: (0..5)
                .map(|i| entry(&format!("s{i}"), 1, Some(i), 30))
                .collect(),
            ..Default::default()
        };
        assert!(plan(&m, &opts(8, 100)).is_none());
        assert!(!crate::compaction::needs_compaction(
            &m,
            &opts(8, 100).policy
        ));
        assert!(crate::compaction::needs_compaction(
            &m,
            &opts(5, 100).policy
        ));
        // Cap 100 -> the oldest three (90 bytes).
        assert_eq!(plan(&m, &opts(5, 100)).unwrap(), ["s0", "s1", "s2"]);
    }

    /// Segments written before the switch (no arrival) come first; a
    /// non-candidate (not local) segment splits a run.
    #[test]
    fn legacy_first_and_non_candidates_split_runs() {
        let m = Manifest {
            segments: vec![
                entry("n2", 1, Some(2), 1),
                entry("old", 1, None, 1),
                entry("n1", 1, Some(1), 1),
            ],
            ..Default::default()
        };
        assert_eq!(
            arrival_order(&m)
                .iter()
                .map(|e| e.segment_id.0.as_str())
                .collect::<Vec<_>>(),
            ["old", "n1", "n2"]
        );
        let o = opts(2, 100);
        let candidates: Vec<ManifestEntry> = m
            .segments
            .iter()
            .filter(|e| e.segment_id.0 != "n1")
            .cloned()
            .collect();
        let got = crate::compaction::select_merge_inputs(
            &m,
            &o,
            |id| candidates.iter().any(|c| c.segment_id == *id),
            |_| Some(1),
        );
        assert!(got.is_none(), "old and n2 are not neighbours");
    }

    #[test]
    fn merged_arrival_spans_inputs() {
        let a = entry("a", 1, Some(3), 1);
        let mut b = entry("b", 1, Some(9), 1);
        b.arrival = Some([5, 9]);
        let legacy = entry("l", 1, None, 1);
        assert_eq!(merged_arrival([&a, &b, &legacy]), Some([3, 9]));
        assert_eq!(merged_arrival([&legacy]), None);
    }
}
