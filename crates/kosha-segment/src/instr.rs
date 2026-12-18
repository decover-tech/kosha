//! Test-branch instrumentation (perf/latency-instrumentation only): process-wide
//! counters the server's `/metrics` collector reads at scrape time. Recording is
//! relaxed atomic adds; nothing here changes behaviour.

use std::sync::atomic::{AtomicU64, Ordering};

/// Vector column index builds, by `(origin, path, reason)`
/// (`kosha_instr_vector_builds_total`). `origin`: `flush` or `merge` (a
/// compaction output: the writer measures cohesion only there). `path` is
/// [`crate::VectorIndexBuild::path`]; `reason` says why that path:
///
/// | path | reason |
/// | --- | --- |
/// | `centroids` | `seeded` (start centroids covered >= half the column) |
/// | `lire` | `membership_seeds` (seeded build kept) |
/// | `rebuild` | the [`crate::VectorRebuildReason`] that discarded the seeded build |
/// | `scratch` | `centroids_undercovered` (start centroids offered, under half covered), `seeds_unusable` (membership seeds offered, none usable), `no_seeds` (nothing offered) |
pub const VECTOR_BUILD_LABELS: [(&str, &str); 8] = [
    ("centroids", "seeded"),
    ("lire", "membership_seeds"),
    ("rebuild", "tombstones"),
    ("rebuild", "radius_inflation"),
    ("rebuild", "npa_violations"),
    ("scratch", "centroids_undercovered"),
    ("scratch", "seeds_unusable"),
    ("scratch", "no_seeds"),
];

/// `[flush, merge][label]`.
static VECTOR_BUILDS: [[AtomicU64; 8]; 2] = [const { [const { AtomicU64::new(0) }; 8] }; 2];

pub(crate) fn record_vector_build(merge: bool, label: usize) {
    VECTOR_BUILDS[usize::from(merge)][label].fetch_add(1, Ordering::Relaxed);
}

/// `(origin, path, reason, count)` for every label.
pub fn vector_builds() -> Vec<(&'static str, &'static str, &'static str, u64)> {
    let mut out = Vec::with_capacity(16);
    for (o, origin) in ["flush", "merge"].into_iter().enumerate() {
        for (i, (path, reason)) in VECTOR_BUILD_LABELS.into_iter().enumerate() {
            out.push((
                origin,
                path,
                reason,
                VECTOR_BUILDS[o][i].load(Ordering::Relaxed),
            ));
        }
    }
    out
}

/// G1: `doc_store.offsets` parses by backing (`mapped` with
/// `KOSHA_DOC_IDS_MMAP=1`, `file` = ids on the heap, spans read by pread,
/// `heap` = ids and spans on the heap): `[parses, bytes, nanos]` each.
pub const DOC_INDEX_MODES: [&str; 3] = ["mapped", "file", "heap"];
static DOC_INDEX: [[AtomicU64; 3]; 3] = [const { [const { AtomicU64::new(0) }; 3] }; 3];

pub(crate) fn record_doc_index_parse(mode: usize, bytes: u64, nanos: u64) {
    DOC_INDEX[mode][0].fetch_add(1, Ordering::Relaxed);
    DOC_INDEX[mode][1].fetch_add(bytes, Ordering::Relaxed);
    DOC_INDEX[mode][2].fetch_add(nanos, Ordering::Relaxed);
}

/// `(mode, parses, bytes, nanos)` per [`DOC_INDEX_MODES`].
pub fn doc_index_parses() -> [(&'static str, u64, u64, u64); 3] {
    std::array::from_fn(|m| {
        let l = |i: usize| DOC_INDEX[m][i].load(Ordering::Relaxed);
        (DOC_INDEX_MODES[m], l(0), l(1), l(2))
    })
}
