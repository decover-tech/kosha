//! Size-tiered compaction policy (DESIGN.md §7.1).
//!
//! Selection only — merge I/O and manifest publish live on `Indexer`.

use std::collections::HashSet;
use std::sync::OnceLock;

use kosha_core::{Manifest, ManifestEntry, SegmentId};

/// Default per-segment document ceiling for tiered compaction inputs.
/// Set well above typical ingest flush thresholds (`KOSHA_FLUSH_THRESHOLD`,
/// ~50K) so flushed and intermediate segments continue merging until bounded
/// by `max_merged_segment_bytes` (5 GiB) rather than freezing at ~50–100K docs.
pub const DEFAULT_MAX_MERGEABLE_DOCS: u32 = 500_000;

/// Knobs for size-tiered (lite) compaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionPolicy {
    /// Segments with `doc_count >=` this are never merge inputs (`0` disables
    /// the doc-count cap so tiered merges are bounded solely by
    /// `max_merged_segment_bytes` and `max_segments_per_merge`).
    pub max_mergeable_docs: u32,
    /// Cap on how many segments one pass may merge.
    pub max_segments_per_merge: usize,
    /// No-op unless at least this many mergeable segments exist.
    pub min_mergeable_segments: usize,
    /// `needs_compaction` flips true when mergeable segment count reaches this.
    pub trigger_mergeable_segments: usize,
    /// Byte ceiling on a merge's *combined input size* — no pass may produce
    /// a segment larger than this (`0` disables the cap). Guards memory:
    /// the parsed-segment cache and live-bytes budget evict whole segments,
    /// so an unbounded merge (167 → 1 on the 10M MSMarco bench) produces
    /// one giant, effectively unevictable entry and the box lives in
    /// reclaim stalls. Same idea as Lucene's 5GB `max_merged_segment`;
    /// oversized segments are simply never merge inputs again. `Full` mode
    /// under a cap merges one greedy smallest-first group per pass, so
    /// repeated passes converge to ~`ceil(total_bytes / cap)` segments —
    /// callers loop until `segments_after` stops dropping.
    pub max_merged_segment_bytes: u64,
    /// Research #464: a segment whose tombstoned share of documents is at
    /// or above this, in basis points (1/10,000), is a tiered merge input
    /// whatever its size, is listed first, and may be rewritten on its own
    /// when nothing else fits with it (Lucene's `forceMergeDeletes`).
    /// Tiered selection otherwise never looks at deletes, so a large
    /// segment keeps its tombstoned documents (and their vectors, which
    /// still inflate posting radii and probe cost) until a full pass.
    /// `None` (the default: `KOSHA_COMPACT_TOMBSTONE_RATIO` unset) is that
    /// behaviour.
    pub tombstone_ratio_bp: Option<u32>,
    /// G2 phase B layout knobs, including the global switch (off by
    /// default). See [`crate::layout_compaction`].
    pub layout: crate::layout_compaction::LayoutPolicy,
}

/// Default `KOSHA_COMPACT_MAX_SEGMENTS_PER_MERGE`.
pub const DEFAULT_MAX_SEGMENTS_PER_MERGE: usize = 32;
/// Default `KOSHA_COMPACT_MAX_SEGMENT_BYTES` (5 GiB).
pub const DEFAULT_MAX_MERGED_SEGMENT_BYTES: u64 = 5 * 1024 * 1024 * 1024;

impl Default for CompactionPolicy {
    fn default() -> Self {
        Self {
            max_mergeable_docs: max_mergeable_docs_from_env(),
            max_segments_per_merge: DEFAULT_MAX_SEGMENTS_PER_MERGE,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: 8,
            max_merged_segment_bytes: DEFAULT_MAX_MERGED_SEGMENT_BYTES,
            tombstone_ratio_bp: tombstone_ratio_bp_from_env(),
            layout: crate::layout_compaction::LayoutPolicy::default(),
        }
    }
}

/// `KOSHA_COMPACT_MAX_MERGEABLE_DOCS`, read once: per-segment document ceiling
/// for tiered compaction inputs. `0` disables the doc-count ceiling (leaving
/// `max_merged_segment_bytes` as the sole size cap). Unset or invalid defaults
/// to [`DEFAULT_MAX_MERGEABLE_DOCS`].
pub fn max_mergeable_docs_from_env() -> u32 {
    static MAX_DOCS: OnceLock<u32> = OnceLock::new();
    *MAX_DOCS.get_or_init(|| {
        let raw = std::env::var("KOSHA_COMPACT_MAX_MERGEABLE_DOCS").ok();
        let docs = parse_max_mergeable_docs(raw.as_deref());
        if raw.as_deref().is_some_and(|s| !s.trim().is_empty()) {
            eprintln!(
                "INFO: KOSHA_COMPACT_MAX_MERGEABLE_DOCS={docs}{}",
                if docs == 0 {
                    " (doc-count cap disabled; bounded by max_merged_segment_bytes)"
                } else {
                    ""
                }
            );
        }
        docs
    })
}

fn parse_max_mergeable_docs(raw: Option<&str>) -> u32 {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return DEFAULT_MAX_MERGEABLE_DOCS;
    };
    match raw.parse::<u32>() {
        Ok(n) => n,
        Err(_) => {
            eprintln!(
                "WARN: KOSHA_COMPACT_MAX_MERGEABLE_DOCS={raw} is not a non-negative u32 — \
                 using default {DEFAULT_MAX_MERGEABLE_DOCS}"
            );
            DEFAULT_MAX_MERGEABLE_DOCS
        }
    }
}

impl CompactionPolicy {
    /// Policy seeded from process environment variables:
    /// - `KOSHA_COMPACT_MAX_SEGMENTS_PER_MERGE` (default 32, >= 2)
    /// - `KOSHA_COMPACT_MAX_MERGEABLE_DOCS` (default 500,000, 0 disables)
    /// - `KOSHA_COMPACT_MAX_SEGMENT_BYTES` (default 5 GiB, 0 disables)
    /// - `KOSHA_COMPACT_TOMBSTONE_RATIO` (default off)
    pub fn from_env() -> Self {
        Self::parse_env(
            std::env::var("KOSHA_COMPACT_MAX_SEGMENTS_PER_MERGE")
                .ok()
                .as_deref(),
            std::env::var("KOSHA_COMPACT_MAX_MERGEABLE_DOCS")
                .ok()
                .as_deref(),
            std::env::var("KOSHA_COMPACT_MAX_SEGMENT_BYTES")
                .ok()
                .as_deref(),
        )
    }

    pub fn parse_env(
        max_segments_per_merge: Option<&str>,
        max_mergeable_docs: Option<&str>,
        max_segment_bytes: Option<&str>,
    ) -> Self {
        let mut policy = Self::default();
        if let Some(v) = max_segments_per_merge
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            match v.parse::<usize>() {
                Ok(n) if n >= policy.min_mergeable_segments => policy.max_segments_per_merge = n,
                _ => eprintln!(
                    "WARN: KOSHA_COMPACT_MAX_SEGMENTS_PER_MERGE={v} must be an integer >= {} — \
                     using {}",
                    policy.min_mergeable_segments, policy.max_segments_per_merge
                ),
            }
        }
        policy.max_mergeable_docs = parse_max_mergeable_docs(max_mergeable_docs);
        if let Some(v) = max_segment_bytes.map(str::trim).filter(|s| !s.is_empty()) {
            match v.parse::<u64>() {
                Ok(n) => policy.max_merged_segment_bytes = n,
                _ => eprintln!(
                    "WARN: KOSHA_COMPACT_MAX_SEGMENT_BYTES={v} must be a non-negative integer — \
                     using {}",
                    policy.max_merged_segment_bytes
                ),
            }
        }
        policy
    }
}

/// `KOSHA_COMPACT_TOMBSTONE_RATIO` (#464, experimental), read once: a
/// fraction in `(0, 1]`, e.g. `0.2`. Unset, empty or `off` disables the
/// trigger; anything else is warned about and disabled.
pub fn tombstone_ratio_bp_from_env() -> Option<u32> {
    static BP: OnceLock<Option<u32>> = OnceLock::new();
    *BP.get_or_init(|| {
        let raw = std::env::var("KOSHA_COMPACT_TOMBSTONE_RATIO").ok();
        let bp = parse_tombstone_ratio(raw.as_deref());
        if let Some(bp) = bp {
            eprintln!(
                "INFO: KOSHA_COMPACT_TOMBSTONE_RATIO={}: segments with at least that share of \
                 tombstoned documents are compaction inputs whatever their size (#464, \
                 experimental)",
                bp as f64 / 10_000.0
            );
        }
        bp
    })
}

fn parse_tombstone_ratio(raw: Option<&str>) -> Option<u32> {
    let raw = raw?.trim();
    if raw.is_empty() || raw.eq_ignore_ascii_case("off") {
        return None;
    }
    match raw.parse::<f64>() {
        Ok(r) if r.is_finite() && r > 0.0 && r <= 1.0 => {
            Some(((r * 10_000.0).round() as u32).max(1))
        }
        _ => {
            eprintln!(
                "WARN: KOSHA_COMPACT_TOMBSTONE_RATIO={raw} is not a fraction in (0, 1] — \
                 tombstone-ratio compaction stays off"
            );
            None
        }
    }
}

fn deleted_docs(manifest: &Manifest, entry: &ManifestEntry) -> u64 {
    manifest
        .tombstones
        .get(&entry.segment_id)
        .map_or(0, |t| t.len() as u64)
}

/// Tombstoned share of `entry`'s documents, from the manifest's tombstones.
pub fn tombstone_ratio(manifest: &Manifest, entry: &ManifestEntry) -> f64 {
    if entry.doc_count == 0 {
        return 0.0;
    }
    deleted_docs(manifest, entry) as f64 / entry.doc_count as f64
}

/// Whether `entry` is an inherited/shared segment (referenced via
/// `branch.segment_homes`, e.g. after online split or grow, sharding v2 P3-5).
pub fn is_shared_segment(manifest: &Manifest, entry: &ManifestEntry) -> bool {
    manifest
        .branch
        .as_ref()
        .is_some_and(|b| b.segment_homes.contains_key(&entry.segment_id))
}

/// A shared/inherited segment whose route mask tombstones at least 10% of its
/// documents is eligible for single-segment rewrite into a shard-owned segment
/// so split/grow shards naturally shed shared parent segments (sharding v2 P3-5).
fn shared_rewrite_eligible(manifest: &Manifest, entry: &ManifestEntry) -> bool {
    if !is_shared_segment(manifest, entry) || entry.doc_count == 0 {
        return false;
    }
    let deleted = deleted_docs(manifest, entry);
    deleted > 0 && deleted * 10 >= entry.doc_count as u64
}

/// Whether `entry` is at or above the policy's tombstone ratio (#464), or is a
/// masked shared segment eligible for rewrite out of its parent prefix (P3-5).
fn over_tombstone_ratio(
    manifest: &Manifest,
    policy: &CompactionPolicy,
    entry: &ManifestEntry,
) -> bool {
    if shared_rewrite_eligible(manifest, entry) {
        return true;
    }
    let Some(bp) = policy.tombstone_ratio_bp else {
        return false;
    };
    let deleted = deleted_docs(manifest, entry);
    deleted > 0 && deleted * 10_000 >= bp as u64 * entry.doc_count as u64
}

/// [`over_tombstone_ratio`] for the layout selectors.
pub(crate) fn over_tombstone_ratio_pub(
    manifest: &Manifest,
    policy: &CompactionPolicy,
    entry: &ManifestEntry,
) -> bool {
    over_tombstone_ratio(manifest, policy, entry)
}

/// Segments at or above the policy's tombstone ratio (#464); empty when
/// the trigger is off.
pub fn tombstone_heavy_segments<'a>(
    manifest: &'a Manifest,
    policy: &CompactionPolicy,
) -> Vec<&'a ManifestEntry> {
    manifest
        .segments
        .iter()
        .filter(|e| over_tombstone_ratio(manifest, policy, e))
        .collect()
}

/// Whether every document of `entry` is deleted: `tombstones` (the
/// segment's deleted doc_seqs) covers every doc_seq in `0..doc_count`.
/// Nothing in such a segment is live, so a compaction drops it from the
/// manifest without reading it: it needs no local copy, adds nothing to the
/// merged output and costs nothing against the merge caps. A doc_seq at or
/// past `doc_count` (never written by this codebase) does not count.
pub fn is_fully_deleted(entry: &ManifestEntry, tombstones: Option<&HashSet<u32>>) -> bool {
    let Some(dead) = tombstones else {
        return false;
    };
    let docs = entry.doc_count as usize;
    docs > 0
        && dead.len() >= docs
        && dead.iter().filter(|&&seq| seq < entry.doc_count).count() == docs
}

fn fully_deleted(manifest: &Manifest, entry: &ManifestEntry) -> bool {
    is_fully_deleted(entry, manifest.tombstones.get(&entry.segment_id))
}

/// Whether `inputs` is a single segment over the tombstone ratio: a
/// rewrite that expunges its deletes is worth running on its own (#464).
pub fn is_tombstone_rewrite(
    manifest: &Manifest,
    policy: &CompactionPolicy,
    inputs: &[ManifestEntry],
) -> bool {
    inputs.len() == 1 && over_tombstone_ratio(manifest, policy, &inputs[0])
}

/// Listed segments that hold a field the schema indexes store-only
/// ([`Manifest::reindex_pending`], see `kosha_core::reindex`). Searches on
/// that field are refused until each one is rewritten, so compaction
/// rewrites them before anything else, in either mode, and one may be
/// rewritten on its own: the rewrite re-derives every column from the
/// stored documents under the current schema.
pub fn reindex_pending_entries(manifest: &Manifest) -> Vec<&ManifestEntry> {
    let pending = manifest.reindex_pending_segments();
    if pending.is_empty() {
        return Vec::new();
    }
    manifest
        .segments
        .iter()
        .filter(|e| pending.contains(&e.segment_id))
        .collect()
}

/// Whether `inputs` are all reindex-pending (and there is at least one):
/// a group worth rewriting whatever its size, even a lone segment.
pub fn is_reindex_rewrite(manifest: &Manifest, inputs: &[ManifestEntry]) -> bool {
    if inputs.is_empty() || manifest.reindex_pending.is_empty() {
        return false;
    }
    let pending = manifest.reindex_pending_segments();
    inputs.iter().all(|e| pending.contains(&e.segment_id))
}

/// Whether a single live input is worth rewriting on its own: a tombstone
/// rewrite (#464) or a reindex-pending segment.
pub fn is_single_rewrite(
    manifest: &Manifest,
    policy: &CompactionPolicy,
    inputs: &[ManifestEntry],
) -> bool {
    inputs.len() == 1
        && (is_tombstone_rewrite(manifest, policy, inputs) || is_reindex_rewrite(manifest, inputs))
}

/// How aggressively to select merge inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompactMode {
    /// Merge only small segments under [`CompactionPolicy`] caps (scheduler-safe).
    #[default]
    Tiered,
    /// Merge every segment present in the plan's candidate set (admin/emergency).
    Full,
}

/// Options for a single compaction pass.
#[derive(Debug, Clone, Default)]
pub struct CompactOptions {
    pub mode: CompactMode,
    pub policy: CompactionPolicy,
    /// How the merged segment's vector indexes are built (#253); `None`
    /// reads `KOSHA_VECTOR_COMPACTION` (see
    /// [`kosha_segment::VectorCompactionMode`]).
    pub vector_index: Option<kosha_segment::VectorCompactionMode>,
}

impl CompactOptions {
    pub fn tiered(policy: CompactionPolicy) -> Self {
        Self {
            mode: CompactMode::Tiered,
            policy,
            vector_index: None,
        }
    }

    /// `self`, building merged vector indexes with `mode` regardless of
    /// `KOSHA_VECTOR_COMPACTION`.
    pub fn with_vector_index(mut self, mode: kosha_segment::VectorCompactionMode) -> Self {
        self.vector_index = Some(mode);
        self
    }

    pub fn full() -> Self {
        Self {
            mode: CompactMode::Full,
            policy: CompactionPolicy::default(),
            vector_index: None,
        }
    }
}

/// Outcome of one compaction attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactResult {
    pub merged: bool,
    pub segments_before: usize,
    pub segments_after: usize,
    pub segments_merged: usize,
    /// The segments this merge consumed (empty when nothing merged). They
    /// are gone from the manifest once the merge publishes, so the caller
    /// may evict their local copies (#242).
    pub merged_inputs: Vec<SegmentId>,
    /// The segment the merge produced, if it merged. `None` after a merge
    /// whose inputs held no live document: they only left the manifest.
    pub output: Option<SegmentId>,
    /// Every segment the merge produced (`output` is the first). A
    /// clustered merge (G2 phase B) cuts its output at the target size, so
    /// it may write several; every other merge writes at most one.
    pub outputs: Vec<SegmentId>,
    /// Outputs the next merge of this namespace will likely read (an upper
    /// level of a clustered layout): an indexer may keep their local copy
    /// instead of evicting it, so the next job does not download them again
    /// (RC2). Always a subset of `outputs`.
    pub keep_local: Vec<SegmentId>,
    /// How a clustered merge built its outputs' vector indexes (phase E);
    /// `None` for every other merge.
    pub vector_seeding: Option<VectorSeeding>,
    /// How each vector column of the output was built
    /// ([`kosha_segment::VectorIndexBuild::path`]: `centroids`, `lire`,
    /// `rebuild` or `scratch`), one entry per column.
    pub vector_build_paths: Vec<&'static str>,
}

/// Vector index builds of one clustered merge's outputs, one count per
/// output column (phase E).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VectorSeeding {
    /// Built from start centroids (the inputs' centroids, every vector at
    /// its exact nearest, refined).
    pub centroids: usize,
    /// Clustered from scratch (inputs too small, or under half the column
    /// covered by inputs large enough).
    pub scratch: usize,
    /// Any other build (LIRE, rebuild).
    pub other: usize,
}

impl CompactResult {
    /// A pass that merged nothing.
    pub fn unchanged(segments: usize) -> Self {
        Self {
            merged: false,
            segments_before: segments,
            segments_after: segments,
            segments_merged: 0,
            merged_inputs: Vec::new(),
            output: None,
            outputs: Vec::new(),
            keep_local: Vec::new(),
            vector_seeding: None,
            vector_build_paths: Vec::new(),
        }
    }
}

/// Planned merge inputs (segment ids + doc counts at selection time).
#[derive(Debug, Clone, Default)]
pub struct MergePlan {
    pub inputs: Vec<ManifestEntry>,
    /// G2 phase B: how a clustered merge orders and places its outputs.
    /// `None` = today's merge (one output, input order). A plan with a
    /// layout is **all-or-nothing**: `compact_planned` merges every input or
    /// none, and memory admission (C3) must not trim it; its memory bound
    /// is one output's writer, not the sum of inputs (`outputs_bound`, see
    /// `clustered_merge`).
    pub layout: Option<crate::layout_compaction::PlanLayout>,
}

impl MergePlan {
    /// A plain merge of `inputs` (today's kind).
    pub fn new(inputs: Vec<ManifestEntry>) -> Self {
        Self {
            inputs,
            layout: None,
        }
    }

    pub fn input_ids(&self) -> Vec<SegmentId> {
        self.inputs.iter().map(|e| e.segment_id.clone()).collect()
    }

    /// Whether every input is reindex-pending in `manifest` (see
    /// [`reindex_pending_entries`]). A pass that rewrote such a group goes
    /// on to the next one until none is left.
    pub fn rewrites_pending(&self, manifest: &Manifest) -> bool {
        is_reindex_rewrite(manifest, &self.inputs)
    }

    /// Whether every input is fully deleted in `manifest`: the merge only
    /// drops them (see [`select_merge_inputs`]).
    pub fn drops_only(&self, manifest: &Manifest) -> bool {
        !self.inputs.is_empty() && self.inputs.iter().all(|e| fully_deleted(manifest, e))
    }
}

pub(crate) fn mergeable_by_docs(entry: &ManifestEntry, policy: &CompactionPolicy) -> bool {
    policy.max_mergeable_docs == 0 || entry.doc_count < policy.max_mergeable_docs
}

/// Count segments that would be eligible as tiered merge inputs.
pub fn mergeable_segment_count(manifest: &Manifest, policy: &CompactionPolicy) -> usize {
    manifest
        .segments
        .iter()
        .filter(|e| mergeable_by_docs(e, policy))
        .count()
}

/// Time-window partitioning config on `manifest`, when enabled (#709).
fn twcs_config(manifest: &Manifest) -> Option<&kosha_core::TimePartitionConfig> {
    manifest
        .schema
        .as_ref()
        .and_then(|s| s.time_partition.as_ref())
}

/// Bucket index of `entry` under time-window compaction (`max_ms / window_ms`,
/// matching Cassandra/ScyllaDB TWCS). Returns `None` for untimed segments.
pub fn segment_time_bucket(
    entry: &ManifestEntry,
    tp: &kosha_core::TimePartitionConfig,
) -> Option<i64> {
    entry.time_bounds.map(|[_, max_ms]| tp.bucket_of(max_ms))
}

/// Whether a scheduler should consider running a tiered pass.
pub fn needs_compaction(manifest: &Manifest, policy: &CompactionPolicy) -> bool {
    if !tombstone_heavy_segments(manifest, policy).is_empty()
        || manifest.segments.iter().any(|e| fully_deleted(manifest, e))
        || !reindex_pending_entries(manifest).is_empty()
    {
        return true;
    }
    if let Some(tp) = twcs_config(manifest) {
        let mut by_bucket: std::collections::BTreeMap<Option<i64>, Vec<&ManifestEntry>> =
            std::collections::BTreeMap::new();
        for entry in &manifest.segments {
            by_bucket
                .entry(segment_time_bucket(entry, tp))
                .or_default()
                .push(entry);
        }
        let newest = by_bucket.keys().copied().flatten().max();
        for (bucket, entries) in by_bucket {
            match bucket {
                // Any sealed past window with >= 2 segments needs sealing down to 1.
                Some(b) if Some(b) < newest => {
                    if entries.len() >= 2 {
                        return true;
                    }
                }
                // Active (newest) window or untimed bucket uses tiered trigger count.
                _ => {
                    let mergeable = entries
                        .iter()
                        .filter(|e| e.doc_count < policy.max_mergeable_docs)
                        .count();
                    if mergeable >= policy.trigger_mergeable_segments {
                        return true;
                    }
                }
            }
        }
        return false;
    }
    if crate::layout_compaction::uses_arrival(manifest, policy) {
        return crate::layout_compaction::arrival_needs_compaction(manifest, policy);
    }
    if crate::layout_compaction::uses_levels(manifest, policy) {
        return crate::layout_compaction::levelled_needs_compaction(manifest, policy);
    }
    mergeable_segment_count(manifest, policy) >= policy.trigger_mergeable_segments
}

/// Select merge inputs under `opts`.
///
/// `is_local` filters out segments that are not present on disk (same safe
/// partial-merge behavior as the legacy all-to-one compact path).
///
/// `segment_bytes` reports a candidate's on-disk size for the
/// `max_merged_segment_bytes` cap. `None` (size unknowable) is treated as
/// "too big to group" — the segment is conservatively left unmerged rather
/// than risking an over-cap output.
///
/// Fully deleted segments ([`is_fully_deleted`]) come first, as a group
/// of their own, in either mode, whatever their size and whether or not
/// they are local: dropping them reads nothing and writes nothing, so the
/// caps do not apply. They are never planned together with live segments:
/// a live input overwritten during the merge makes the publish's rebase
/// abort, and the drop would be lost with it, whereas a fully deleted
/// segment cannot gain deletes. Once none is left, the live segments are
/// selected as before. Without this an update-heavy namespace keeps every
/// superseded segment: a group of them merged to nothing and published
/// nothing, and the next pass picked the same smallest-first group again.
pub fn select_merge_inputs<F, G>(
    manifest: &Manifest,
    opts: &CompactOptions,
    mut is_local: F,
    segment_bytes: G,
) -> Option<MergePlan>
where
    F: FnMut(&SegmentId) -> bool,
    G: FnMut(&SegmentId) -> Option<u64>,
{
    let mut dead = Vec::new();
    let mut candidates = Vec::new();
    for entry in &manifest.segments {
        if fully_deleted(manifest, entry) {
            dead.push(entry.clone());
        } else if is_local(&entry.segment_id) {
            candidates.push(entry.clone());
        }
    }
    if !dead.is_empty() {
        return Some(MergePlan::new(dead));
    }
    let mut segment_bytes = segment_bytes;
    if let Some(plan) = select_reindex_inputs(manifest, opts, &candidates, &mut segment_bytes) {
        return Some(plan);
    }
    select_live_inputs(manifest, opts, candidates, segment_bytes)
}

/// The next group of reindex-pending segments (see
/// [`reindex_pending_entries`]), in either mode: smallest first under the
/// policy's segment-count and byte caps, never across time windows. The
/// first one is kept even alone, and even when its size is unknown or over
/// the cap: rewriting one segment only reproduces it, and until it is
/// rewritten searches on its pending field are refused.
fn select_reindex_inputs<G>(
    manifest: &Manifest,
    opts: &CompactOptions,
    candidates: &[ManifestEntry],
    segment_bytes: &mut G,
) -> Option<MergePlan>
where
    G: FnMut(&SegmentId) -> Option<u64>,
{
    let pending = manifest.reindex_pending_segments();
    if pending.is_empty() {
        return None;
    }
    let mut group: Vec<&ManifestEntry> = candidates
        .iter()
        .filter(|e| pending.contains(&e.segment_id))
        .collect();
    if group.is_empty() {
        return None;
    }
    if let Some(tp) = twcs_config(manifest) {
        let first = group
            .iter()
            .map(|e| segment_time_bucket(e, tp))
            .min()
            .flatten();
        group.retain(|e| segment_time_bucket(e, tp) == first);
    }
    let mut sized: Vec<(u64, &ManifestEntry)> = group
        .into_iter()
        .map(|e| (segment_bytes(&e.segment_id).unwrap_or(u64::MAX), e))
        .collect();
    sized.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.segment_id.0.cmp(&b.1.segment_id.0))
    });
    let cap = opts.policy.max_merged_segment_bytes;
    let max_inputs = opts.policy.max_segments_per_merge.max(1);
    let mut total = 0u64;
    let mut inputs = Vec::new();
    for (bytes, entry) in sized {
        // The first input is always taken (see above).
        if !inputs.is_empty()
            && (inputs.len() >= max_inputs
                || bytes == u64::MAX
                || (cap > 0 && total.saturating_add(bytes) > cap))
        {
            break;
        }
        total = total.saturating_add(bytes);
        inputs.push(entry.clone());
    }
    Some(MergePlan::new(inputs))
}

/// [`select_merge_inputs`] over the segments that still hold a live
/// document.
fn select_live_inputs<G>(
    manifest: &Manifest,
    opts: &CompactOptions,
    candidates: Vec<ManifestEntry>,
    mut segment_bytes: G,
) -> Option<MergePlan>
where
    G: FnMut(&SegmentId) -> Option<u64>,
{
    if let Some(tp) = twcs_config(manifest) {
        return select_twcs_inputs(manifest, opts, tp, candidates, &mut segment_bytes);
    }
    if opts.mode == CompactMode::Tiered
        && crate::layout_compaction::uses_arrival(manifest, &opts.policy)
    {
        return crate::layout_compaction::select_arrival(
            manifest,
            opts,
            &candidates,
            &mut segment_bytes,
        );
    }
    if opts.mode == CompactMode::Tiered
        && crate::layout_compaction::uses_levels(manifest, &opts.policy)
    {
        return crate::layout_compaction::select_levelled(
            manifest,
            opts,
            &candidates,
            &mut segment_bytes,
        );
    }
    select_unbucketed_inputs(manifest, opts, candidates, &mut segment_bytes)
}

/// Time-window compaction strategy (#709): groups inputs by `max_ms / window_ms`
/// and NEVER merges across time-window boundaries. Sealed past windows compact
/// down to 1 segment (respecting `max_merged_segment_bytes`) and are then left
/// untouched; the newest (open) window compacts under the normal tiered/full
/// policy.
fn select_twcs_inputs<G>(
    manifest: &Manifest,
    opts: &CompactOptions,
    tp: &kosha_core::TimePartitionConfig,
    candidates: Vec<ManifestEntry>,
    segment_bytes: &mut G,
) -> Option<MergePlan>
where
    G: FnMut(&SegmentId) -> Option<u64>,
{
    let mut by_bucket: std::collections::BTreeMap<Option<i64>, Vec<ManifestEntry>> =
        std::collections::BTreeMap::new();
    for entry in candidates {
        by_bucket
            .entry(segment_time_bucket(&entry, tp))
            .or_default()
            .push(entry);
    }
    let newest = manifest
        .segments
        .iter()
        .filter_map(|e| segment_time_bucket(e, tp))
        .max();

    // Priority 1: tombstone-heavy segments within their own bucket only.
    if opts.mode == CompactMode::Tiered {
        for entries in by_bucket.values() {
            if entries
                .iter()
                .any(|e| over_tombstone_ratio(manifest, &opts.policy, e))
            {
                if let Some(plan) =
                    select_unbucketed_inputs(manifest, opts, entries.clone(), segment_bytes)
                {
                    return Some(plan);
                }
            }
        }
    }

    // Priority 2: sealed past windows (`Some(b) < newest`) with >= 2 segments.
    // Compact each sealed window down to 1 segment (or ceil(bytes / cap)).
    let cap = opts.policy.max_merged_segment_bytes;
    for (&bucket, entries) in &by_bucket {
        let Some(b) = bucket else {
            continue;
        };
        if Some(b) >= newest || entries.len() < 2 {
            continue;
        }
        let mut sized: Vec<(u64, ManifestEntry)> = entries
            .iter()
            .cloned()
            .map(|e| (segment_bytes(&e.segment_id).unwrap_or(u64::MAX), e))
            .collect();
        sized.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| a.1.segment_id.0.cmp(&b.1.segment_id.0))
        });
        let mut total = 0u64;
        let mut inputs = Vec::new();
        for (bytes, entry) in sized {
            if inputs.len() >= opts.policy.max_segments_per_merge {
                break;
            }
            if cap > 0 && total.saturating_add(bytes) > cap {
                break;
            }
            total = total.saturating_add(bytes);
            inputs.push(entry);
        }
        if inputs.len() >= 2 {
            return Some(MergePlan::new(inputs));
        }
    }

    // Priority 3: active (newest) open window, strictly within its own bucket.
    if let Some(newest_bucket) = newest {
        if let Some(active) = by_bucket.remove(&Some(newest_bucket)) {
            if let Some(plan) = select_unbucketed_inputs(manifest, opts, active, segment_bytes) {
                return Some(plan);
            }
        }
    }

    // Priority 4: untimed segments (`None` bucket) merge only with each other.
    if let Some(untimed) = by_bucket.remove(&None) {
        return select_unbucketed_inputs(manifest, opts, untimed, segment_bytes);
    }

    None
}

pub(crate) fn select_unbucketed_inputs<G>(
    manifest: &Manifest,
    opts: &CompactOptions,
    mut candidates: Vec<ManifestEntry>,
    segment_bytes: &mut G,
) -> Option<MergePlan>
where
    G: FnMut(&SegmentId) -> Option<u64>,
{
    // A lone segment is a plan only as a tiered tombstone rewrite (#464).
    if candidates.len() < 2
        && !(opts.mode == CompactMode::Tiered
            && is_tombstone_rewrite(manifest, &opts.policy, &candidates))
    {
        return None;
    }

    let cap = opts.policy.max_merged_segment_bytes;
    match opts.mode {
        CompactMode::Full => {
            if cap == 0 {
                return Some(MergePlan::new(candidates));
            }
            // Greedy smallest-first group under the cap: one group per
            // pass; repeated passes converge to ~ceil(total/cap) segments.
            // Sort is (size, id) so planning is deterministic; unknown
            // sizes sort last and can never join a capped group.
            let mut sized: Vec<(u64, ManifestEntry)> = candidates
                .into_iter()
                .map(|e| (segment_bytes(&e.segment_id).unwrap_or(u64::MAX), e))
                .collect();
            sized.sort_by(|a, b| {
                a.0.cmp(&b.0)
                    .then_with(|| a.1.segment_id.0.cmp(&b.1.segment_id.0))
            });
            let mut total = 0u64;
            let mut inputs = Vec::new();
            for (bytes, entry) in sized {
                if total.saturating_add(bytes) > cap {
                    break;
                }
                total += bytes;
                inputs.push(entry);
            }
            if inputs.len() < 2 {
                return None;
            }
            Some(MergePlan::new(inputs))
        }
        CompactMode::Tiered => {
            let policy = &opts.policy;
            // #464: tombstone-heavy segments join whatever their size,
            // most-deleted first. With the trigger off this is empty and
            // what follows is the plain doc-count tiering.
            let mut heavy: Vec<ManifestEntry> = candidates
                .iter()
                .filter(|e| over_tombstone_ratio(manifest, policy, e))
                .cloned()
                .collect();
            heavy.sort_by(|a, b| {
                tombstone_ratio(manifest, b)
                    .total_cmp(&tombstone_ratio(manifest, a))
                    .then_with(|| a.segment_id.0.cmp(&b.segment_id.0))
            });
            candidates.retain(|e| {
                mergeable_by_docs(e, policy) && !over_tombstone_ratio(manifest, policy, e)
            });
            if heavy.is_empty() && candidates.len() < policy.min_mergeable_segments {
                return None;
            }
            candidates.sort_by_key(|e| e.doc_count);
            heavy.extend(candidates);
            let mut candidates = heavy;
            candidates.truncate(policy.max_segments_per_merge);
            if cap > 0 {
                // Same greedy prefix, in the order above. A first input
                // over the cap on its own is kept only when it is
                // tombstone-heavy: rewriting it alone only shrinks it.
                let mut total = 0u64;
                let mut kept = Vec::new();
                for entry in candidates {
                    let bytes = segment_bytes(&entry.segment_id).unwrap_or(u64::MAX);
                    if total.saturating_add(bytes) > cap {
                        if kept.is_empty()
                            && bytes != u64::MAX
                            && over_tombstone_ratio(manifest, policy, &entry)
                        {
                            kept.push(entry);
                        }
                        break;
                    }
                    total += bytes;
                    kept.push(entry);
                }
                candidates = kept;
            }
            if candidates.len() < policy.min_mergeable_segments
                && !is_tombstone_rewrite(manifest, policy, &candidates)
            {
                return None;
            }
            Some(MergePlan::new(candidates))
        }
    }
}

/// Plan one merge group *before* anything is hydrated (#242).
///
/// Same selection as [`select_merge_inputs`], but every manifest segment is
/// a candidate whether or not it is on local disk: `segment_bytes` reports
/// its size from object storage (S3 object sizes), so a `full` pass no
/// longer has to download the whole namespace just to learn which segments
/// fit under `max_merged_segment_bytes`. The caller hydrates only the
/// returned group, merges it with [`crate::Indexer::compact_planned`], and
/// evicts the inputs once the merge is published. Peak local disk for one
/// group is then its inputs plus its output, about `2 x cap`.
///
/// An unknown size (`None`) never joins a capped group, exactly as in
/// `select_merge_inputs`.
pub fn plan_merge_group<G>(
    manifest: &Manifest,
    opts: &CompactOptions,
    segment_bytes: G,
) -> Option<MergePlan>
where
    G: FnMut(&SegmentId) -> Option<u64>,
{
    select_merge_inputs(manifest, opts, |_| true, segment_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_core::SegmentId;

    fn entry(id: &str, docs: u32) -> ManifestEntry {
        ManifestEntry {
            segment_id: SegmentId(id.into()),
            doc_count: docs,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        }
    }

    fn manifest(segments: Vec<ManifestEntry>) -> Manifest {
        Manifest {
            version: 1,
            segments,
            segment_footers: Default::default(),
            footer_crc32: Default::default(),
            wal_checkpoint: 0,
            wal_origin: None,
            tombstones: Default::default(),
            deletion_vectors: Default::default(),
            deletion_snapshot: None,
            branch: None,
            schema: None,
            retired: Default::default(),
            shards: None,
            ..Default::default()
        }
    }

    #[test]
    fn tiered_skips_large_segments_and_caps_batch() {
        let m = manifest(vec![
            entry("tiny-a", 10),
            entry("tiny-b", 20),
            entry("tiny-c", 30),
            entry("huge", 80_000),
        ]);
        let opts = CompactOptions {
            mode: CompactMode::Tiered,
            policy: CompactionPolicy {
                max_mergeable_docs: 50_000,
                max_segments_per_merge: 2,
                min_mergeable_segments: 2,
                trigger_mergeable_segments: 8,
                ..CompactionPolicy::default()
            },
            vector_index: None,
        };
        let plan = select_merge_inputs(&m, &opts, |_| true, |_| Some(1)).expect("plan");
        assert_eq!(plan.inputs.len(), 2);
        assert_eq!(plan.inputs[0].segment_id.0, "tiny-a");
        assert_eq!(plan.inputs[1].segment_id.0, "tiny-b");
        assert!(!plan.inputs.iter().any(|e| e.segment_id.0 == "huge"));
    }

    /// 4b: fully deleted segments form a group of their own, planned first,
    /// outside the caps (doc tier, segment count, bytes) and with no local
    /// copy; once none is left the live segments are selected as before.
    #[test]
    fn fully_deleted_segments_join_every_plan_outside_the_caps() {
        let mut m = manifest(vec![
            entry("dead-big", 80_000),
            entry("dead-remote", 3),
            entry("live-a", 10),
            entry("live-b", 20),
            entry("live-c", 30),
            entry("half-dead", 2),
        ]);
        m.tombstones
            .insert(SegmentId("dead-big".into()), (0..80_000).collect());
        m.tombstones
            .insert(SegmentId("dead-remote".into()), [0, 1, 2].into());
        m.tombstones
            .insert(SegmentId("half-dead".into()), [0, 7].into());
        let policy = CompactionPolicy {
            max_segments_per_merge: 2,
            max_merged_segment_bytes: 100,
            ..CompactionPolicy::default()
        };
        let ids = |plan: MergePlan| -> Vec<String> {
            plan.inputs.into_iter().map(|e| e.segment_id.0).collect()
        };
        let local = |id: &SegmentId| id.0 != "dead-remote";
        let sizes = |id: &SegmentId| Some(if id.0 == "dead-big" { 10_000 } else { 40 });

        let tiered = CompactOptions::tiered(policy.clone());
        let full = CompactOptions {
            mode: CompactMode::Full,
            policy: policy.clone(),
            vector_index: None,
        };
        for opts in [&tiered, &full] {
            let plan = select_merge_inputs(&m, opts, local, sizes).expect("plan");
            assert!(plan.drops_only(&m));
            assert_eq!(ids(plan), vec!["dead-big", "dead-remote"]);
        }
        assert!(needs_compaction(&m, &policy));
        // With the dead ones gone: the unchanged tiered group (count 2,
        // 80 of 100 bytes) and the full smallest-first group.
        m.segments.retain(|e| !e.segment_id.0.starts_with("dead-"));
        for opts in [&tiered, &full] {
            let plan = select_merge_inputs(&m, opts, local, sizes).expect("plan");
            assert!(!plan.drops_only(&m));
            assert_eq!(ids(plan), vec!["half-dead", "live-a"]);
        }

        // Only dead segments: a plan of them alone, even a single one.
        let mut lone = manifest(vec![entry("dead", 1), entry("huge", 80_000)]);
        lone.tombstones.insert(SegmentId("dead".into()), [0].into());
        for opts in [tiered, full] {
            let plan = select_merge_inputs(&lone, &opts, |_| true, |_| Some(1)).expect("plan");
            assert_eq!(ids(plan), vec!["dead"]);
        }
        // A tombstone past doc_count is not a live document's: never dead.
        let mut bogus = manifest(vec![entry("x", 2)]);
        bogus
            .tombstones
            .insert(SegmentId("x".into()), [0, 5].into());
        assert!(!is_fully_deleted(
            &bogus.segments[0],
            bogus.tombstones.get(&SegmentId("x".into()))
        ));
    }

    #[test]
    fn tiered_noop_when_below_min_mergeable() {
        let m = manifest(vec![
            entry("a", 10),
            entry("huge", DEFAULT_MAX_MERGEABLE_DOCS + 30_000),
        ]);
        let opts = CompactOptions::tiered(CompactionPolicy::default());
        assert!(select_merge_inputs(&m, &opts, |_| true, |_| Some(1)).is_none());
    }

    #[test]
    fn parse_max_mergeable_docs_handles_default_zero_custom_and_invalid() {
        assert_eq!(parse_max_mergeable_docs(None), DEFAULT_MAX_MERGEABLE_DOCS);
        assert_eq!(
            parse_max_mergeable_docs(Some("")),
            DEFAULT_MAX_MERGEABLE_DOCS
        );
        assert_eq!(parse_max_mergeable_docs(Some("0")), 0);
        assert_eq!(parse_max_mergeable_docs(Some(" 250000 ")), 250_000);
        for bad in ["-1", "abc", "999999999999"] {
            assert_eq!(
                parse_max_mergeable_docs(Some(bad)),
                DEFAULT_MAX_MERGEABLE_DOCS,
                "{bad}"
            );
        }
    }

    #[test]
    fn tiered_merges_segments_above_50k_and_zero_disables_doc_cap() {
        // Segments above the old 50K flush-threshold cap now merge under the
        // default policy instead of freezing forever.
        let m = manifest(vec![entry("s1", 80_000), entry("s2", 100_000)]);
        let default_opts = CompactOptions::tiered(CompactionPolicy::default());
        let plan = select_merge_inputs(&m, &default_opts, |_| true, |_| Some(1024))
            .expect("80K + 100K segments should merge under default policy");
        assert_eq!(ids(&plan), vec!["s1", "s2"]);

        // `max_mergeable_docs = 0` disables the doc-count ceiling so merges are
        // governed solely by `max_merged_segment_bytes`.
        let giant = manifest(vec![
            entry("g1", 1_000_000),
            entry("g2", 1_500_000),
            entry("g3", 2_000_000),
        ]);
        let uncapped_docs = CompactOptions::tiered(CompactionPolicy {
            max_mergeable_docs: 0,
            max_merged_segment_bytes: 250,
            ..CompactionPolicy::default()
        });
        assert_eq!(mergeable_segment_count(&giant, &uncapped_docs.policy), 3);
        let plan = select_merge_inputs(&giant, &uncapped_docs, |_| true, |_| Some(100))
            .expect("byte-capped merge with max_mergeable_docs = 0");
        assert_eq!(ids(&plan), vec!["g1", "g2"]);
    }

    #[test]
    fn full_merges_all_local_segments() {
        let m = manifest(vec![
            entry("a", 10),
            entry("b", 80_000),
            entry("missing", 5),
        ]);
        let opts = CompactOptions::full();
        let plan =
            select_merge_inputs(&m, &opts, |id| id.0 != "missing", |_| Some(1)).expect("plan");
        assert_eq!(plan.inputs.len(), 2);
        assert!(plan.inputs.iter().any(|e| e.segment_id.0 == "b"));
    }

    #[test]
    fn full_capped_groups_smallest_first_and_converges() {
        let m = manifest(vec![
            entry("big", 100),
            entry("small-a", 10),
            entry("small-b", 20),
            entry("mid", 50),
        ]);
        let sizes = |id: &SegmentId| -> Option<u64> {
            Some(match id.0.as_str() {
                "small-a" => 10,
                "small-b" => 20,
                "mid" => 50,
                "big" => 4_000,
                _ => unreachable!(),
            })
        };
        let mut opts = CompactOptions::full();
        opts.policy.max_merged_segment_bytes = 100;
        // Greedy smallest-first: small-a(10) + small-b(20) + mid(50) = 80
        // fits; big(4000) would blow the cap and is left alone.
        let plan = select_merge_inputs(&m, &opts, |_| true, sizes).expect("plan");
        let ids: Vec<&str> = plan
            .inputs
            .iter()
            .map(|e| e.segment_id.0.as_str())
            .collect();
        assert_eq!(ids, vec!["small-a", "small-b", "mid"]);

        // Converged state: every remaining pair exceeds the cap → no plan,
        // which is how repeated capped-full passes terminate.
        let m2 = manifest(vec![entry("x", 1), entry("y", 1)]);
        let plan2 = select_merge_inputs(&m2, &opts, |_| true, |_| Some(90));
        assert!(
            plan2.is_none(),
            "two 90-byte segments can't fit a 100-byte cap"
        );
    }

    #[test]
    fn full_cap_zero_disables_the_cap() {
        let m = manifest(vec![entry("a", 1), entry("b", 1), entry("c", 1)]);
        let mut opts = CompactOptions::full();
        opts.policy.max_merged_segment_bytes = 0;
        let plan = select_merge_inputs(&m, &opts, |_| true, |_| Some(u64::MAX)).expect("plan");
        assert_eq!(plan.inputs.len(), 3, "cap 0 must merge everything");
    }

    #[test]
    fn unknown_size_never_joins_a_capped_group() {
        let m = manifest(vec![entry("a", 1), entry("b", 1), entry("c", 1)]);
        let mut opts = CompactOptions::full();
        opts.policy.max_merged_segment_bytes = 100;
        // "c" has no readable size: it must be excluded, the sized pair merges.
        let plan = select_merge_inputs(
            &m,
            &opts,
            |_| true,
            |id| if id.0 == "c" { None } else { Some(10) },
        )
        .expect("plan");
        let ids: Vec<&str> = plan
            .inputs
            .iter()
            .map(|e| e.segment_id.0.as_str())
            .collect();
        assert_eq!(ids, vec!["a", "b"]);
    }

    #[test]
    fn tiered_honors_byte_cap() {
        let m = manifest(vec![entry("t1", 10), entry("t2", 20), entry("t3", 30)]);
        let policy = CompactionPolicy {
            max_merged_segment_bytes: 25,
            ..CompactionPolicy::default()
        };
        let opts = CompactOptions::tiered(policy);
        // doc-count order t1,t2,t3 at 10 bytes each: t1+t2=20 fits, t3 would
        // make 30 > 25 → prefix stops at two inputs.
        let plan = select_merge_inputs(&m, &opts, |_| true, |_| Some(10)).expect("plan");
        assert_eq!(plan.inputs.len(), 2);
    }

    /// #242: planning from remote sizes. Nothing is local; the plan must
    /// still pick the smallest-first group under the cap, never let a
    /// segment of unknown size join it, and terminate once nothing fits.
    #[test]
    fn plan_merge_group_uses_remote_sizes_and_skips_unknown() {
        let m = manifest(vec![
            entry("s1", 1),
            entry("s2", 1),
            entry("unknown", 1),
            entry("s3", 1),
            entry("s4", 1),
            entry("huge", 1),
        ]);
        let remote = |id: &SegmentId| -> Option<u64> {
            match id.0.as_str() {
                "s1" => Some(30),
                "s2" => Some(10),
                "s3" => Some(40),
                "s4" => Some(25),
                "huge" => Some(1_000),
                _ => None, // S3 listed nothing for it
            }
        };
        let mut opts = CompactOptions::full();
        opts.policy.max_merged_segment_bytes = 70;
        let plan = plan_merge_group(&m, &opts, remote).expect("plan");
        let ids: Vec<&str> = plan
            .inputs
            .iter()
            .map(|e| e.segment_id.0.as_str())
            .collect();
        // 10 + 25 + 30 = 65 fits; adding s3 (40) would exceed 70.
        assert_eq!(ids, vec!["s2", "s4", "s1"]);
        assert!(!ids.contains(&"unknown"));

        // Even with an uncapped-looking budget, an unknown size stays out.
        opts.policy.max_merged_segment_bytes = u64::MAX - 1;
        let plan = plan_merge_group(&m, &opts, remote).expect("plan");
        assert!(plan.inputs.iter().all(|e| e.segment_id.0 != "unknown"));

        // Only unknown sizes left: no group, so a looping pass stops.
        let m2 = manifest(vec![entry("u1", 1), entry("u2", 1)]);
        assert!(plan_merge_group(&m2, &opts, |_| None).is_none());

        // Tiered planning works from remote sizes too.
        let tiered = CompactOptions::tiered(CompactionPolicy {
            max_merged_segment_bytes: 70,
            ..CompactionPolicy::default()
        });
        let plan = plan_merge_group(&m, &tiered, remote).expect("plan");
        assert!(plan.inputs.len() >= 2);
        assert!(plan.inputs.iter().all(|e| e.segment_id.0 != "unknown"));
    }

    #[test]
    fn needs_compaction_respects_trigger() {
        let mut segments = Vec::new();
        for i in 0..8 {
            segments.push(entry(&format!("s{i}"), 1));
        }
        let m = manifest(segments);
        assert!(needs_compaction(&m, &CompactionPolicy::default()));
        let m2 = manifest(vec![entry("a", 1), entry("b", 1)]);
        assert!(!needs_compaction(&m2, &CompactionPolicy::default()));
    }

    // ── #464: tombstone-ratio trigger ───────────────────────────────────

    /// `m` with `deleted` doc_seqs tombstoned in segment `id`.
    fn delete(mut m: Manifest, id: &str, deleted: u32) -> Manifest {
        m.tombstones
            .insert(SegmentId(id.into()), (0..deleted).collect());
        m
    }

    fn policy(trigger_bp: Option<u32>) -> CompactionPolicy {
        CompactionPolicy {
            max_mergeable_docs: 50_000,
            max_segments_per_merge: 32,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: 8,
            max_merged_segment_bytes: 0,
            tombstone_ratio_bp: trigger_bp,
            layout: crate::layout_compaction::LayoutPolicy::off(),
        }
    }

    fn ids(plan: &MergePlan) -> Vec<&str> {
        plan.inputs
            .iter()
            .map(|e| e.segment_id.0.as_str())
            .collect()
    }

    #[test]
    fn tombstone_ratio_parses_fractions_and_rejects_the_rest() {
        assert_eq!(parse_tombstone_ratio(None), None);
        assert_eq!(parse_tombstone_ratio(Some("")), None);
        assert_eq!(parse_tombstone_ratio(Some("off")), None);
        assert_eq!(parse_tombstone_ratio(Some("0.2")), Some(2_000));
        assert_eq!(parse_tombstone_ratio(Some(" 1 ")), Some(10_000));
        assert_eq!(parse_tombstone_ratio(Some("0.00001")), Some(1));
        for bad in ["0", "-0.1", "1.5", "nan", "inf", "x"] {
            assert_eq!(parse_tombstone_ratio(Some(bad)), None, "{bad}");
        }
    }

    #[test]
    fn trigger_off_leaves_tiered_planning_unchanged() {
        let segments = vec![
            entry("small-a", 10),
            entry("small-b", 20),
            entry("big", 80_000),
        ];
        let clean = manifest(segments.clone());
        let deleted = delete(manifest(segments), "big", 60_000);
        let opts = CompactOptions::tiered(policy(None));
        let a = select_merge_inputs(&clean, &opts, |_| true, |_| Some(1)).unwrap();
        let b = select_merge_inputs(&deleted, &opts, |_| true, |_| Some(1)).unwrap();
        assert_eq!(ids(&a), ids(&b));
        assert_eq!(ids(&b), vec!["small-a", "small-b"]);
        assert!(!needs_compaction(&deleted, &policy(None)));
        assert!(tombstone_heavy_segments(&deleted, &policy(None)).is_empty());
    }

    #[test]
    fn heavy_segment_joins_first_whatever_its_size() {
        let m = delete(
            manifest(vec![
                entry("small-a", 10),
                entry("small-b", 20),
                entry("big", 80_000),
            ]),
            "big",
            40_000,
        );
        let p = policy(Some(2_000));
        assert!(needs_compaction(&m, &p), "a heavy segment alone triggers");
        let plan = select_merge_inputs(&m, &CompactOptions::tiered(p), |_| true, |_| Some(1))
            .expect("plan");
        assert_eq!(ids(&plan), vec!["big", "small-a", "small-b"]);
    }

    #[test]
    fn under_the_ratio_is_ignored() {
        // 10% deleted against a 20% trigger.
        let m = delete(
            manifest(vec![entry("a", 10), entry("big", 80_000)]),
            "big",
            8_000,
        );
        let p = policy(Some(2_000));
        assert!(!needs_compaction(&m, &p));
        assert!(
            select_merge_inputs(&m, &CompactOptions::tiered(p), |_| true, |_| Some(1)).is_none()
        );
    }

    #[test]
    fn a_lone_heavy_segment_is_rewritten_on_its_own() {
        let m = delete(
            manifest(vec![entry("big", 80_000), entry("other-big", 90_000)]),
            "big",
            80_000,
        );
        let p = policy(Some(5_000));
        let plan = select_merge_inputs(
            &m,
            &CompactOptions::tiered(p.clone()),
            |_| true,
            |_| Some(1),
        )
        .expect("singleton rewrite");
        assert_eq!(ids(&plan), vec!["big"]);
        assert!(is_tombstone_rewrite(&m, &p, &plan.inputs));
        // A lone segment that is not heavy is never a plan.
        let clean = manifest(vec![entry("big", 80_000), entry("other-big", 90_000)]);
        assert!(
            select_merge_inputs(&clean, &CompactOptions::tiered(p), |_| true, |_| Some(1))
                .is_none()
        );
    }

    #[test]
    fn heavy_segment_over_the_byte_cap_is_rewritten_alone() {
        let m = delete(
            manifest(vec![entry("small", 10), entry("big", 80_000)]),
            "big",
            50_000,
        );
        let mut p = policy(Some(5_000));
        p.max_merged_segment_bytes = 100;
        let sizes = |id: &SegmentId| Some(if id.0 == "big" { 1_000 } else { 10 });
        let plan = select_merge_inputs(&m, &CompactOptions::tiered(p.clone()), |_| true, sizes)
            .expect("plan");
        assert_eq!(
            ids(&plan),
            vec!["big"],
            "shrinks it; joins nothing over the cap"
        );
        // Unknown size: never planned, heavy or not.
        let plan = select_merge_inputs(
            &m,
            &CompactOptions::tiered(p),
            |_| true,
            |id| (id.0 != "big").then_some(10),
        );
        assert!(plan.is_none());
    }

    #[test]
    fn most_deleted_heavy_segment_goes_first() {
        let m = delete(
            delete(
                manifest(vec![entry("h30", 100), entry("h60", 100)]),
                "h30",
                30,
            ),
            "h60",
            60,
        );
        let plan = select_merge_inputs(
            &m,
            &CompactOptions::tiered(policy(Some(2_500))),
            |_| true,
            |_| Some(1),
        )
        .expect("plan");
        assert_eq!(ids(&plan), vec!["h60", "h30"]);
    }

    #[test]
    fn parse_env_overrides_tiered_caps_and_rejects_invalid_values() {
        let d = CompactionPolicy::parse_env(None, None, None);
        assert_eq!(d.max_segments_per_merge, DEFAULT_MAX_SEGMENTS_PER_MERGE);
        assert_eq!(d.max_mergeable_docs, DEFAULT_MAX_MERGEABLE_DOCS);
        assert_eq!(d.max_merged_segment_bytes, DEFAULT_MAX_MERGED_SEGMENT_BYTES);

        let custom = CompactionPolicy::parse_env(Some("128"), Some("200000"), Some("2147483648"));
        assert_eq!(custom.max_segments_per_merge, 128);
        assert_eq!(custom.max_mergeable_docs, 200_000);
        assert_eq!(custom.max_merged_segment_bytes, 2 * 1024 * 1024 * 1024);

        let uncapped = CompactionPolicy::parse_env(Some("2"), Some("0"), Some("0"));
        assert_eq!(uncapped.max_segments_per_merge, 2);
        assert_eq!(uncapped.max_mergeable_docs, 0);
        assert_eq!(uncapped.max_merged_segment_bytes, 0);

        let bad = CompactionPolicy::parse_env(Some("1"), Some("-1"), Some("nope"));
        assert_eq!(bad.max_segments_per_merge, DEFAULT_MAX_SEGMENTS_PER_MERGE);
        assert_eq!(bad.max_mergeable_docs, DEFAULT_MAX_MERGEABLE_DOCS);
        assert_eq!(
            bad.max_merged_segment_bytes,
            DEFAULT_MAX_MERGED_SEGMENT_BYTES
        );
    }

    #[test]
    fn twcs_never_merges_across_time_windows_and_seals_past_windows() {
        let hour = 3_600_000i64;
        let base = 1_764_547_200_000i64; // aligned to hour
        let timed = |id: &str, h: i64, docs: u32| ManifestEntry {
            segment_id: SegmentId(id.into()),
            doc_count: docs,
            size_bytes: None,
            time_bounds: Some([base + h * hour, base + h * hour + 60_000]),
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        };
        let mut m = manifest(vec![
            timed("h0-a", 0, 100),
            timed("h0-b", 0, 150),
            timed("h1-only", 1, 200),
            timed("h2-a", 2, 100),
            timed("h2-b", 2, 100),
        ]);
        m.schema = Some(kosha_core::NamespaceSchema {
            time_partition: Some(kosha_core::TimePartitionConfig {
                field: None,
                window_secs: 3600,
                sort_within_segment: true,
                split_late_events: true,
                max_windows_per_flush: 8,
            }),
            ..Default::default()
        });
        let pol = CompactionPolicy::default();
        // Sealed bucket h0 has 2 segments -> needs compaction.
        assert!(needs_compaction(&m, &pol));
        let plan = select_merge_inputs(
            &m,
            &CompactOptions::tiered(pol.clone()),
            |_| true,
            |_| Some(1024),
        )
        .expect("should compact sealed bucket h0");
        assert_eq!(ids(&plan), vec!["h0-a", "h0-b"]);

        // Full compaction also respects window boundaries and never merges h0 with h1 or h2.
        let full_plan = select_merge_inputs(&m, &CompactOptions::full(), |_| true, |_| Some(1024))
            .expect("full plan");
        assert_eq!(ids(&full_plan), vec!["h0-a", "h0-b"]);

        // Once h0 is sealed into 1 segment, h1 has 1 segment, and active h2 has only 2 (< trigger 8),
        // compaction stops touching sealed windows.
        let mut sealed = manifest(vec![
            timed("h0-sealed", 0, 250),
            timed("h1-only", 1, 200),
            timed("h2-a", 2, 100),
            timed("h2-b", 2, 100),
        ]);
        sealed.schema = m.schema.clone();
        assert!(!needs_compaction(&sealed, &pol));
        // Even if forced, tiered only merges inside active window h2, never touching h0/h1.
        let active_plan = select_merge_inputs(
            &sealed,
            &CompactOptions::tiered(pol),
            |_| true,
            |_| Some(1024),
        )
        .expect("active bucket plan");
        assert_eq!(ids(&active_plan), vec!["h2-a", "h2-b"]);
    }

    fn pending(m: &mut Manifest, field: &str, ids: &[&str]) {
        m.reindex_pending.insert(
            field.into(),
            ids.iter().map(|id| SegmentId((*id).into())).collect(),
        );
    }

    /// Reindex-pending segments (`kosha_core::reindex`) are planned before
    /// any live group, in either mode, smallest first under the count and
    /// byte caps, and a lone one is a plan of its own even when it is too
    /// big, of unknown size, or past the doc tier.
    #[test]
    fn reindex_pending_segments_are_planned_first_even_alone() {
        let mut m = manifest(vec![
            entry("a", 10),
            entry("b", 20),
            entry("c", 30),
            entry("p-big", 80_000),
            entry("p-small", 5),
            entry("p-mid", 6),
        ]);
        let policy = CompactionPolicy {
            max_segments_per_merge: 2,
            max_merged_segment_bytes: 100,
            ..CompactionPolicy::default()
        };
        let tiered = CompactOptions::tiered(policy.clone());
        let full = CompactOptions {
            mode: CompactMode::Full,
            policy: policy.clone(),
            vector_index: None,
        };
        let sizes = |id: &SegmentId| match id.0.as_str() {
            "p-big" => Some(10_000),
            "p-small" => Some(10),
            "p-mid" => Some(20),
            _ => Some(40),
        };
        // Nothing pending: the ordinary groups, never the 80k segment.
        assert!(!needs_compaction(&m, &policy));
        pending(&mut m, "meta", &["p-big", "p-small", "p-mid"]);
        assert!(needs_compaction(&m, &policy));
        for opts in [&tiered, &full] {
            let plan = select_merge_inputs(&m, opts, |_| true, sizes).expect("plan");
            assert!(plan.rewrites_pending(&m));
            assert_eq!(ids(&plan), vec!["p-small", "p-mid"]);
        }
        // The big one alone, over the byte cap and the doc tier.
        m.segments
            .retain(|e| e.segment_id.0 != "p-small" && e.segment_id.0 != "p-mid");
        m.retain_listed_reindex_pending();
        let plan = select_merge_inputs(&m, &tiered, |_| true, sizes).expect("plan");
        assert_eq!(ids(&plan), vec!["p-big"]);
        assert!(is_single_rewrite(&m, &policy, &plan.inputs));
        // Of unknown size: still planned alone.
        let plan = select_merge_inputs(&m, &tiered, |_| true, |_| None).expect("plan");
        assert_eq!(ids(&plan), vec!["p-big"]);
        // A pending segment that is not local is left for later.
        let plan = select_merge_inputs(&m, &tiered, |id| id.0 != "p-big", sizes);
        assert!(plan.is_none_or(|p| !p.rewrites_pending(&m)));
        // Rewritten: the list is empty and planning is as before.
        m.segments.retain(|e| e.segment_id.0 != "p-big");
        m.retain_listed_reindex_pending();
        assert!(m.reindex_pending.is_empty());
        assert!(!needs_compaction(&m, &policy));
        assert!(!is_single_rewrite(&m, &policy, &[entry("a", 10)]));
    }

    /// Fully deleted segments still go first; reindex-pending groups never
    /// mix with ordinary ones nor cross time windows.
    #[test]
    fn reindex_pending_groups_follow_drops_and_stay_in_one_window() {
        let hour = 3_600_000i64;
        let base = 1_764_547_200_000i64;
        let timed = |id: &str, h: i64| ManifestEntry {
            segment_id: SegmentId(id.into()),
            doc_count: 10,
            size_bytes: None,
            time_bounds: Some([base + h * hour, base + h * hour + 60_000]),
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        };
        let mut m = manifest(vec![
            timed("h0-old", 0),
            timed("h1-a", 1),
            timed("h1-b", 1),
            timed("h2-new", 2),
            timed("dead", 2),
        ]);
        m.schema = Some(kosha_core::NamespaceSchema {
            time_partition: Some(kosha_core::TimePartitionConfig {
                field: None,
                window_secs: 3600,
                sort_within_segment: true,
                split_late_events: true,
                max_windows_per_flush: 8,
            }),
            ..Default::default()
        });
        m.tombstones
            .insert(SegmentId("dead".into()), (0..10).collect());
        pending(&mut m, "meta", &["h1-a", "h1-b", "h2-new"]);
        let opts = CompactOptions::tiered(CompactionPolicy::default());
        let plan = select_merge_inputs(&m, &opts, |_| true, |_| Some(1)).expect("plan");
        assert!(plan.drops_only(&m));
        m.segments.retain(|e| e.segment_id.0 != "dead");
        let plan = select_merge_inputs(&m, &opts, |_| true, |_| Some(1)).expect("plan");
        assert_eq!(ids(&plan), vec!["h1-a", "h1-b"]);
        m.segments
            .retain(|e| e.segment_id.0 != "h1-a" && e.segment_id.0 != "h1-b");
        let plan = select_merge_inputs(&m, &opts, |_| true, |_| Some(1)).expect("plan");
        assert_eq!(ids(&plan), vec!["h2-new"]);
    }
}
