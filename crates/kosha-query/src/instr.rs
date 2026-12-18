//! Test-branch instrumentation (perf/latency-instrumentation only): process-wide
//! counters the server's `/metrics` collector reads at scrape time. Recording is
//! a few relaxed atomic adds; nothing here changes behaviour.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::SegmentBytesBreakdown;

const N_COMPONENTS: usize = SegmentBytesBreakdown::COMPONENTS.len();

static OPEN_CHARGED: [AtomicU64; N_COMPONENTS] = [const { AtomicU64::new(0) }; N_COMPONENTS];
static OPENS: AtomicU64 = AtomicU64::new(0);
static LONE_ADMITS: AtomicU64 = AtomicU64::new(0);
static LONE_ADMIT_BYTES: AtomicU64 = AtomicU64::new(0);
static LONE_ADMITS_OVER: AtomicU64 = AtomicU64::new(0);
/// `[inverted, doc_store]`.
static LAZY_LOADS: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
static LAZY_LOAD_CHARGED: AtomicU64 = AtomicU64::new(0);
static VECTOR_UPGRADES: AtomicU64 = AtomicU64::new(0);
static VECTOR_UPGRADE_BYTES: AtomicU64 = AtomicU64::new(0);
static LONE_UNPINNED: AtomicU64 = AtomicU64::new(0);
static LONE_UNPINNED_READERS: AtomicU64 = AtomicU64::new(0);
static REPINS: AtomicU64 = AtomicU64::new(0);
static REPIN_RESERVED_BYTES: AtomicU64 = AtomicU64::new(0);
static REPIN_TIMEOUTS: AtomicU64 = AtomicU64::new(0);

/// One cold segment open charged `b` to the ledger.
pub(crate) fn record_open(b: &SegmentBytesBreakdown) {
    OPENS.fetch_add(1, Ordering::Relaxed);
    for (counter, part) in OPEN_CHARGED.iter().zip(b.parts()) {
        counter.fetch_add(part, Ordering::Relaxed);
    }
}

/// An admission granted by the anti-starvation path (no other admitted
/// search, eviction already tried). `over` = it did not fit under the
/// watermark.
pub(crate) fn record_lone_admit(estimate: u64, over: bool) {
    LONE_ADMITS.fetch_add(1, Ordering::Relaxed);
    LONE_ADMIT_BYTES.fetch_add(estimate, Ordering::Relaxed);
    if over {
        LONE_ADMITS_OVER.fetch_add(1, Ordering::Relaxed);
    }
}

/// A cached segment loaded a file it had skipped at open (`inverted` or
/// `doc_store`), on a cache hit (RC4 charges its growth: see
/// [`record_lazy_load_charged`]).
pub(crate) fn record_lazy_load(inverted: bool) {
    LAZY_LOADS[usize::from(!inverted)].fetch_add(1, Ordering::Relaxed);
}

/// RC4: bytes a cache-hit lazy load added to the ledger (`TrackedSegment::recharge`).
pub(crate) fn record_lazy_load_charged(bytes: u64) {
    LAZY_LOAD_CHARGED.fetch_add(bytes, Ordering::Relaxed);
}

/// OS1: a kNN enabled vectors on a cached lexical reader instead of opening
/// the segment again, charging `bytes` (the vector part only).
pub(crate) fn record_vector_upgrade(bytes: u64) {
    VECTOR_UPGRADES.fetch_add(1, Ordering::Relaxed);
    VECTOR_UPGRADE_BYTES.fetch_add(bytes, Ordering::Relaxed);
}

/// RC4: a search admitted alone past the watermark kept no pins; `readers`
/// = cached readers its plan counted as resident and left evictable.
pub(crate) fn record_lone_admit_unpinned(readers: usize) {
    LONE_UNPINNED.fetch_add(1, Ordering::Relaxed);
    LONE_UNPINNED_READERS.fetch_add(readers as u64, Ordering::Relaxed);
}

/// RC4: a search admitted after a wait re-pinned its readers; `evicted` =
/// bytes of readers evicted meanwhile that it re-reserved, `reserved` =
/// whether room came before the deadline (else they count live, unreserved).
pub(crate) fn record_repin(evicted: u64, reserved: bool) {
    REPINS.fetch_add(1, Ordering::Relaxed);
    REPIN_RESERVED_BYTES.fetch_add(evicted, Ordering::Relaxed);
    if !reserved {
        REPIN_TIMEOUTS.fetch_add(1, Ordering::Relaxed);
    }
}

// ─── staging observability: filter-set and term-maxima caches ───────────────

/// Per-segment filter-set (and id-column verdict) cache, `TrackedSegment::
/// filter_sets`: `[hits, misses, inserts, inserted_bytes, clears,
/// cleared_entries, cleared_bytes, resident_bytes, resident_entries]`.
/// `resident_*` go up on insert and down on clear or when the segment
/// reader drops (eviction from the segment cache).
static FILTER_SETS: [AtomicU64; 9] = [const { AtomicU64::new(0) }; 9];

/// Bytes a cached filter set costs: its bit words plus its key.
pub(crate) fn filter_set_bytes(key: &str, universe: u32) -> u64 {
    (universe as u64).div_ceil(64) * 8 + key.len() as u64
}

pub(crate) fn record_filter_set_hit() {
    FILTER_SETS[0].fetch_add(1, Ordering::Relaxed);
}

/// A miss that evaluated and inserted a set of `bytes`; `cleared` = entries
/// (and their bytes) the 64-entry cap dropped first.
pub(crate) fn record_filter_set_insert(bytes: u64, cleared: (u64, u64)) {
    FILTER_SETS[1].fetch_add(1, Ordering::Relaxed);
    FILTER_SETS[2].fetch_add(1, Ordering::Relaxed);
    FILTER_SETS[3].fetch_add(bytes, Ordering::Relaxed);
    if cleared.0 > 0 {
        FILTER_SETS[4].fetch_add(1, Ordering::Relaxed);
        FILTER_SETS[5].fetch_add(cleared.0, Ordering::Relaxed);
        FILTER_SETS[6].fetch_add(cleared.1, Ordering::Relaxed);
    }
    FILTER_SETS[7].fetch_add(bytes, Ordering::Relaxed);
    FILTER_SETS[8].fetch_add(1, Ordering::Relaxed);
    resident_sub(cleared.0, cleared.1);
}

/// A miss whose evaluation failed (nothing cached).
pub(crate) fn record_filter_set_miss_uncached() {
    FILTER_SETS[1].fetch_add(1, Ordering::Relaxed);
}

/// A segment reader dropped with `entries` cached sets of `bytes`.
pub(crate) fn record_filter_sets_dropped(entries: u64, bytes: u64) {
    resident_sub(entries, bytes);
}

fn resident_sub(entries: u64, bytes: u64) {
    if entries == 0 && bytes == 0 {
        return;
    }
    let sub = |a: &AtomicU64, v: u64| {
        let mut cur = a.load(Ordering::Relaxed);
        while let Err(now) = a.compare_exchange_weak(
            cur,
            cur.saturating_sub(v),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            cur = now;
        }
    };
    sub(&FILTER_SETS[7], bytes);
    sub(&FILTER_SETS[8], entries);
}

/// Filter-set cache figures (see [`FILTER_SETS`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FilterSetCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub inserted_bytes: u64,
    pub clears: u64,
    pub cleared_entries: u64,
    pub cleared_bytes: u64,
    pub resident_bytes: u64,
    pub resident_entries: u64,
}

pub fn filter_set_cache_stats() -> FilterSetCacheStats {
    let l = |i: usize| FILTER_SETS[i].load(Ordering::Relaxed);
    FilterSetCacheStats {
        hits: l(0),
        misses: l(1),
        inserts: l(2),
        inserted_bytes: l(3),
        clears: l(4),
        cleared_entries: l(5),
        cleared_bytes: l(6),
        resident_bytes: l(7),
        resident_entries: l(8),
    }
}

/// Term-maxima sidecar cache (G5b/G5c, `TermMaximaCache`): `[hits, misses
/// (sidecar read from disk), absent (no usable sidecar), inserts,
/// inserted_bytes, evictions, evicted_bytes, rejected_too_large]`. Bytes and
/// entries held are read from the cache at scrape time.
static TERM_MAXIMA: [AtomicU64; 8] = [const { AtomicU64::new(0) }; 8];

pub(crate) fn record_term_maxima(slot: TermMaximaEvent, bytes: u64) {
    TERM_MAXIMA[slot as usize].fetch_add(1, Ordering::Relaxed);
    match slot {
        TermMaximaEvent::Insert => {
            TERM_MAXIMA[4].fetch_add(bytes, Ordering::Relaxed);
        }
        TermMaximaEvent::Evict => {
            TERM_MAXIMA[6].fetch_add(bytes, Ordering::Relaxed);
        }
        _ => {}
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TermMaximaEvent {
    Hit = 0,
    Miss = 1,
    Absent = 2,
    Insert = 3,
    Evict = 5,
    TooLarge = 7,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TermMaximaCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub absent: u64,
    pub inserts: u64,
    pub inserted_bytes: u64,
    pub evictions: u64,
    pub evicted_bytes: u64,
    pub rejected_too_large: u64,
    /// Filled by [`crate::Searcher::term_maxima_cache_stats`].
    pub bytes: u64,
    pub entries: u64,
    pub max_bytes: u64,
}

pub(crate) fn term_maxima_counters() -> TermMaximaCacheStats {
    let l = |i: usize| TERM_MAXIMA[i].load(Ordering::Relaxed);
    TermMaximaCacheStats {
        hits: l(0),
        misses: l(1),
        absent: l(2),
        inserts: l(3),
        inserted_bytes: l(4),
        evictions: l(5),
        evicted_bytes: l(6),
        rejected_too_large: l(7),
        ..Default::default()
    }
}

/// Snapshot of every counter, for the scrape.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueryInstrStats {
    pub opens: u64,
    /// Bytes charged at open, by [`SegmentBytesBreakdown::COMPONENTS`].
    pub open_charged: [u64; N_COMPONENTS],
    pub lone_admits: u64,
    pub lone_admit_bytes: u64,
    /// Lone admits that were over the watermark.
    pub lone_admits_over: u64,
    /// `[inverted, doc_store]`.
    pub lazy_loads: [u64; 2],
    pub lazy_load_charged_bytes: u64,
    /// OS1: cached lexical readers upgraded with vectors, and bytes charged.
    pub vector_upgrades: u64,
    pub vector_upgrade_bytes: u64,
    /// Over-watermark lone admits that pinned nothing (RC4).
    pub lone_admits_unpinned: u64,
    pub lone_admits_unpinned_readers: u64,
    /// Re-pins after an admission wait (RC4).
    pub repins: u64,
    pub repin_reserved_bytes: u64,
    /// Re-pins whose re-reserve hit the deadline.
    pub repin_timeouts: u64,
}

pub fn stats() -> QueryInstrStats {
    let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
    QueryInstrStats {
        opens: load(&OPENS),
        open_charged: std::array::from_fn(|i| load(&OPEN_CHARGED[i])),
        lone_admits: load(&LONE_ADMITS),
        lone_admit_bytes: load(&LONE_ADMIT_BYTES),
        lone_admits_over: load(&LONE_ADMITS_OVER),
        lazy_loads: std::array::from_fn(|i| load(&LAZY_LOADS[i])),
        lazy_load_charged_bytes: load(&LAZY_LOAD_CHARGED),
        vector_upgrades: load(&VECTOR_UPGRADES),
        vector_upgrade_bytes: load(&VECTOR_UPGRADE_BYTES),
        lone_admits_unpinned: load(&LONE_UNPINNED),
        lone_admits_unpinned_readers: load(&LONE_UNPINNED_READERS),
        repins: load(&REPINS),
        repin_reserved_bytes: load(&REPIN_RESERVED_BYTES),
        repin_timeouts: load(&REPIN_TIMEOUTS),
    }
}

/// The ledger's figures at one instant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LedgerFigures {
    pub live: u64,
    pub reserved: u64,
    pub active: u64,
    pub max_live: u64,
}

/// Top `n` namespaces by resident (charged) segment-cache bytes, from
/// `(namespace, bytes)` per cached entry: `(namespace, bytes, segments)`,
/// largest first, ties by name.
pub fn top_namespaces<'a>(
    entries: impl Iterator<Item = (&'a str, u64)>,
    n: usize,
) -> Vec<(String, u64, usize)> {
    let mut by_ns: std::collections::HashMap<&str, (u64, usize)> = Default::default();
    for (ns, bytes) in entries {
        let e = by_ns.entry(ns).or_default();
        e.0 = e.0.saturating_add(bytes);
        e.1 += 1;
    }
    let mut out: Vec<(String, u64, usize)> = by_ns
        .into_iter()
        .map(|(ns, (b, c))| (ns.to_string(), b, c))
        .collect();
    out.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    out.truncate(n);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn top_namespaces_sums_per_namespace_and_keeps_the_largest() {
        let entries = [("a", 10), ("b", 5), ("a", 7), ("c", 30), ("b", 12)];
        let top = top_namespaces(entries.iter().map(|(n, b)| (*n, *b as u64)), 2);
        assert_eq!(
            top,
            vec![("c".to_string(), 30, 1), ("a".to_string(), 17, 2)]
        );
        assert!(top_namespaces(std::iter::empty(), 3).is_empty());
    }

    #[test]
    fn filter_set_resident_tracks_insert_clear_and_drop() {
        assert_eq!(filter_set_bytes("ab", 128), 16 + 2);
        assert_eq!(filter_set_bytes("", 1), 8);
        let before = filter_set_cache_stats();
        record_filter_set_insert(100, (0, 0));
        record_filter_set_insert(50, (1, 100));
        record_filter_set_hit();
        let after = filter_set_cache_stats();
        assert!(after.inserts >= before.inserts + 2);
        assert!(after.misses >= before.misses + 2);
        assert!(after.hits > before.hits);
        assert!(after.clears > before.clears);
        assert!(after.cleared_bytes >= before.cleared_bytes + 100);
        record_filter_sets_dropped(1, 50);
        record_term_maxima(TermMaximaEvent::Insert, 7);
        record_term_maxima(TermMaximaEvent::Evict, 7);
        let t = term_maxima_counters();
        assert!(t.inserts >= 1 && t.evictions >= 1 && t.inserted_bytes >= 7);
    }

    #[test]
    fn breakdown_total_is_the_sum_of_its_parts() {
        let b = SegmentBytesBreakdown {
            footer: 1,
            inverted: 2,
            tier_metadata: 3,
            doc_store: 4,
            filters: 5,
            vectors: 6,
        };
        assert_eq!(b.total(), 21);
        let before = stats();
        record_open(&b);
        let after = stats();
        assert!(after.opens > before.opens);
        assert!(after.open_charged[5] >= before.open_charged[5] + 6);
    }
}
