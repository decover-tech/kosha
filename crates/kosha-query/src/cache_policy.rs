//! Replacement policy of the segment cache (`KOSHA_SEGMENT_CACHE_POLICY`).
//!
//! `lru` (the default) is the cache as it has always been: least recently
//! used first. `wtinylfu` is a size-aware W-TinyLFU (Einziger, Friedman,
//! Manes, "TinyLFU: A Highly Efficient Cache Admission Policy", 2017):
//!
//! * a *window* of about 1% of the byte budget that admits every new entry;
//! * a *main* area, the other 99%: *probation* plus *protected* (an SLRU;
//!   protected is capped at 80% of main, a hit in probation promotes);
//! * an *admission filter*: an entry leaving the window enters main only
//!   if its usage score beats the summed scores of every main entry it
//!   would displace; otherwise it is the one evicted.
//!
//! The window and protected fractions are the paper's defaults (§4.2 and
//! §5, 1% window / 80% protected), not tuned here.
//!
//! Why a search needs it: a search reads every segment of its namespace, so
//! a namespace (or a set of namespaces searched in turn) larger than the
//! cache is a cyclic scan, and LRU evicts exactly the segment the next
//! search reads first. Frequency admission keeps a stable subset resident
//! instead, so the hit rate tracks the fraction that fits.
//!
//! Usage scores are exact per-segment counts (not a sketch: the population
//! is the manifest segments of the namespaces searched, thousands, not
//! millions of keys), +1 per segment per admitted search, all halved every
//! [`HALVING_WINDOW_PER_SEGMENT`] × cached-segments accesses so old
//! popularity fades.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};

/// W-TinyLFU admission outcomes ([`crate::Searcher::segment_cache_policy_stats`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SegmentCachePolicyStats {
    /// Window candidates admitted to the main area (monotonic).
    pub admitted: u64,
    /// Window candidates that lost admission (monotonic).
    pub rejected: u64,
    /// Of those, still read by a search at the last walk: kept outside the
    /// byte budget until it ends (gauge), and their bytes.
    pub rejected_in_use: u64,
    pub rejected_in_use_bytes: u64,
}

/// Which replacement policy the segment cache runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SegmentCachePolicy {
    /// Least recently used first (the default; unchanged behaviour).
    #[default]
    Lru,
    /// Size-aware W-TinyLFU (see the module doc).
    WTinyLfu,
}

impl SegmentCachePolicy {
    /// `KOSHA_SEGMENT_CACHE_POLICY`: `lru` (default) or `wtinylfu`. Any
    /// other value warns and keeps `lru`.
    pub fn from_env() -> Self {
        Self::parse(std::env::var("KOSHA_SEGMENT_CACHE_POLICY").ok().as_deref())
    }

    pub fn parse(raw: Option<&str>) -> Self {
        match raw.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
            None | Some("") | Some("lru") => Self::Lru,
            Some("wtinylfu") | Some("w-tinylfu") => Self::WTinyLfu,
            Some(other) => {
                eprintln!(
                    "warn: KOSHA_SEGMENT_CACHE_POLICY={other:?} is not lru|wtinylfu; using lru"
                );
                Self::Lru
            }
        }
    }
}

/// The window's share of the byte budget, in 1/100ths (paper default 1%).
pub(crate) const WINDOW_PERCENT: u64 = 1;
/// Protected's share of the main area, in 1/100ths (paper default 80%).
pub(crate) const PROTECTED_PERCENT: u64 = 80;
/// Scores halve every this many accesses per cached segment. 2: a cache
/// holding n segments forgets half its history every 2n accesses, about
/// two full passes over what it holds — so a workload switch takes over
/// within ~2 cache-fulls of searches (measured, see the policy tests). The
/// paper's sample size is 10× the cache's entry count; that adapted
/// slower in the switch test without changing the steady-state hit rates.
pub(crate) const HALVING_WINDOW_PER_SEGMENT: u64 = 2;

/// Where a cached entry sits under W-TinyLFU.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Region {
    Window,
    Probation,
    Protected,
    /// Lost admission while a search still read it: evicted once idle.
    Rejected,
}

const SHARDS: usize = 16;

/// One namespace's scores: exactly the segments of the newest manifest
/// version seen for it.
struct NsScores {
    version: u64,
    scores: HashMap<String, AtomicU32>,
}

/// Per-segment usage scores, sharded by namespace so recording an access
/// takes one shard's read lock and one atomic add — no exclusive lock on
/// the search path. The map holds only segments of the newest manifest seen
/// per namespace; a segment leaving the manifest leaves the map.
pub(crate) struct UsageScores {
    shards: Vec<RwLock<HashMap<String, Arc<NsScores>>>>,
    accesses: AtomicU64,
    next_halving: AtomicU64,
    /// Cached segment count, kept by the cache: sizes the halving window.
    cached: AtomicUsize,
    halvings: AtomicU64,
    /// [`HALVING_WINDOW_PER_SEGMENT`]; tests vary it.
    per_segment: AtomicU64,
}

impl Default for UsageScores {
    fn default() -> Self {
        Self {
            shards: (0..SHARDS).map(|_| RwLock::new(HashMap::new())).collect(),
            accesses: AtomicU64::new(0),
            next_halving: AtomicU64::new(0),
            cached: AtomicUsize::new(0),
            halvings: AtomicU64::new(0),
            per_segment: AtomicU64::new(HALVING_WINDOW_PER_SEGMENT),
        }
    }
}

impl UsageScores {
    fn shard(&self, namespace: &str) -> &RwLock<HashMap<String, Arc<NsScores>>> {
        let mut h = DefaultHasher::new();
        namespace.hash(&mut h);
        &self.shards[(h.finish() as usize) % SHARDS]
    }

    fn get_ns(&self, namespace: &str) -> Option<Arc<NsScores>> {
        self.shard(namespace)
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(namespace)
            .cloned()
    }

    /// Bring `namespace`'s scores to manifest `version` with `segments`.
    /// Older or equal versions are ignored (a search on an older snapshot).
    /// Segments kept keep their scores; segments gone drop theirs; a new
    /// segment that appears while others leave (a compaction output)
    /// inherits the highest score of those that left, so merging hot
    /// segments does not reset them to cold. O(segments), once per version.
    ///
    /// Copy-on-write, racy by design: an access recorded into the old map
    /// between the snapshot below and the swap is lost, and two observers
    /// of the same new version build it twice (the later swap is skipped).
    /// A lost +1 only delays an admission; no score or entry can leak.
    pub(crate) fn observe<'a>(
        &self,
        namespace: &str,
        version: u64,
        segments: impl Iterator<Item = &'a str> + Clone,
    ) {
        let old = self.get_ns(namespace);
        if old.as_ref().is_some_and(|o| o.version >= version) {
            return;
        }
        let load = |o: &NsScores, s: &str| o.scores.get(s).map(|a| a.load(Ordering::Relaxed));
        let inherit = old.as_ref().map_or(0, |o| {
            let present: std::collections::HashSet<&str> = segments.clone().collect();
            o.scores
                .iter()
                .filter(|(s, _)| !present.contains(s.as_str()))
                .map(|(_, a)| a.load(Ordering::Relaxed))
                .max()
                .unwrap_or(0)
        });
        let scores = segments
            .map(|s| {
                let score = old.as_ref().map_or(0, |o| load(o, s).unwrap_or(inherit));
                (s.to_string(), AtomicU32::new(score))
            })
            .collect();
        let mut shard = self
            .shard(namespace)
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if shard.get(namespace).is_some_and(|o| o.version >= version) {
            return;
        }
        shard.insert(
            namespace.to_string(),
            Arc::new(NsScores { version, scores }),
        );
    }

    /// One access to `segment` ([`Self::record_many`]).
    #[cfg(test)]
    pub(crate) fn record(&self, namespace: &str, segment: &str) {
        self.record_many(namespace, std::iter::once(segment));
    }

    /// One access to each of `segments` (one search pass): +1 each, under
    /// one shard read lock, and one add to the access clock; every halving
    /// window, halve all. Segments not in the namespace's current manifest
    /// are not counted.
    pub(crate) fn record_many<'a>(&self, namespace: &str, segments: impl Iterator<Item = &'a str>) {
        let counted = {
            let shard = self
                .shard(namespace)
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let Some(ns) = shard.get(namespace) else {
                return;
            };
            let mut counted = 0u64;
            for segment in segments {
                if let Some(score) = ns.scores.get(segment) {
                    // Bounded by the halving window, far below u32::MAX.
                    score.fetch_add(1, Ordering::Relaxed);
                    counted += 1;
                }
            }
            counted
        };
        if counted == 0 {
            return;
        }
        let cached = self.cached.load(Ordering::Relaxed) as u64;
        if cached == 0 {
            // Nothing cached yet: no window to size, and no eviction reads
            // a score until something is.
            return;
        }
        let n = self.accesses.fetch_add(counted, Ordering::Relaxed) + counted;
        let due = self.next_halving.load(Ordering::Relaxed);
        if n >= due {
            let window = self.per_segment.load(Ordering::Relaxed) * cached;
            // One thread wins each window and halves.
            if self
                .next_halving
                .compare_exchange(due, n + window, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
                && due > 0
            {
                // `due == 0`: the first access only starts the clock.
                self.halve();
            }
        }
    }

    fn halve(&self) {
        self.halvings.fetch_add(1, Ordering::Relaxed);
        for shard in &self.shards {
            let shard = shard.read().unwrap_or_else(|e| e.into_inner());
            for ns in shard.values() {
                for score in ns.scores.values() {
                    let mut v = score.load(Ordering::Relaxed);
                    while let Err(now) =
                        score.compare_exchange_weak(v, v / 2, Ordering::Relaxed, Ordering::Relaxed)
                    {
                        v = now;
                    }
                }
            }
        }
    }

    pub(crate) fn score(&self, namespace: &str, segment: &str) -> u32 {
        self.get_ns(namespace)
            .and_then(|ns| ns.scores.get(segment).map(|a| a.load(Ordering::Relaxed)))
            .unwrap_or(0)
    }

    pub(crate) fn set_cached(&self, n: usize) {
        self.cached.store(n, Ordering::Relaxed);
    }

    /// Drop one segment's score: it was retired (local GC releases it).
    /// Not for a reopen (`Searcher::forget_segment` keeps the score).
    pub(crate) fn forget_segment(&self, namespace: &str, segment: &str) {
        let mut shard = self
            .shard(namespace)
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(ns) = shard.get(namespace) else {
            return;
        };
        if !ns.scores.contains_key(segment) {
            return;
        }
        let scores = ns
            .scores
            .iter()
            .filter(|(s, _)| s.as_str() != segment)
            .map(|(s, a)| (s.clone(), AtomicU32::new(a.load(Ordering::Relaxed))))
            .collect();
        let version = ns.version;
        shard.insert(
            namespace.to_string(),
            Arc::new(NsScores { version, scores }),
        );
    }

    pub(crate) fn forget_namespaces(&self, matches: &dyn Fn(&str) -> bool) {
        for shard in &self.shards {
            shard
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|ns, _| !matches(ns));
        }
    }

    /// Scored segments across all namespaces.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|s| {
                s.read()
                    .unwrap_or_else(|e| e.into_inner())
                    .values()
                    .map(|ns| ns.scores.len())
                    .sum::<usize>()
            })
            .sum()
    }

    #[cfg(test)]
    pub(crate) fn set_halving_per_segment(&self, n: u64) {
        self.per_segment.store(n, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn halvings(&self) -> u64 {
        self.halvings.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_defaults_to_lru() {
        assert_eq!(SegmentCachePolicy::parse(None), SegmentCachePolicy::Lru);
        assert_eq!(
            SegmentCachePolicy::parse(Some("lru")),
            SegmentCachePolicy::Lru
        );
        assert_eq!(
            SegmentCachePolicy::parse(Some(" WTinyLFU ")),
            SegmentCachePolicy::WTinyLfu
        );
        assert_eq!(
            SegmentCachePolicy::parse(Some("lfu")),
            SegmentCachePolicy::Lru
        );
    }

    #[test]
    fn scores_follow_the_manifest_and_compaction_inherits_the_max() {
        let s = UsageScores::default();
        s.set_cached(1000); // no halving in this test
        s.observe("ns", 1, ["a", "b", "c"].into_iter());
        for _ in 0..5 {
            s.record("ns", "a");
        }
        s.record("ns", "b");
        s.record("ns", "zzz"); // not in the manifest: ignored
        assert_eq!((s.score("ns", "a"), s.score("ns", "b")), (5, 1));
        assert_eq!(s.score("ns", "zzz"), 0);
        // An older snapshot changes nothing.
        s.observe("ns", 0, ["x"].into_iter());
        assert_eq!(s.len(), 3);
        // a+b compacted into ab; c stays.
        s.observe("ns", 2, ["ab", "c"].into_iter());
        assert_eq!((s.score("ns", "ab"), s.score("ns", "c")), (5, 0));
        assert_eq!(s.len(), 2, "segments that left the manifest drop out");
        // A flush adds a segment with nothing leaving: it starts cold.
        s.observe("ns", 3, ["ab", "c", "d"].into_iter());
        assert_eq!(s.score("ns", "d"), 0);
        s.forget_segment("ns", "c");
        assert_eq!(s.len(), 2);
        s.forget_namespaces(&|ns| ns == "ns");
        assert_eq!(s.len(), 0);
    }

    #[test]
    fn scores_halve_every_window() {
        let s = UsageScores::default();
        s.set_cached(4); // window = 8 accesses
        s.observe("ns", 1, ["a", "b"].into_iter());
        for _ in 0..8 {
            s.record("ns", "a");
        }
        assert_eq!((s.score("ns", "a"), s.halvings()), (8, 0));
        s.record("ns", "b"); // 9th access: 1 + 8, the first window ends
        assert_eq!(s.halvings(), 1);
        assert_eq!((s.score("ns", "a"), s.score("ns", "b")), (4, 0));
    }
}
