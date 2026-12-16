//! G2 phase B: layout-aware merge selection.
//!
//! Off unless the global switch [`LayoutPolicy::enabled`]
//! (`KOSHA_LAYOUT_COMPACTION`, default off) is on. With it off nothing here
//! runs and no new manifest field is written, so selection, flushes and
//! manifests are byte-for-byte today's.
//!
//! Per namespace ([`LayoutPolicy::active`], phase D), the switch only
//! applies to a namespace inside the rollout scope
//! (`KOSHA_LAYOUT_COMPACTION_NAMESPACES`, unset = every namespace) whose
//! schema does not say `layout.disabled`. Any other namespace is treated
//! exactly as with the switch off.
//!
//! With it on, for an active namespace:
//! - **arrival** (a namespace without a clustering key): merges join only
//!   segments adjacent in arrival order (`ManifestEntry::arrival`), so a
//!   filter correlated with time keeps pruning after compaction (step 1);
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

/// `KOSHA_LAYOUT_COMPACTION_NAMESPACES`: the rollout scope of the switch.
/// A comma-separated list of entries; an entry with `*` or `?` is a glob
/// over the whole namespace name, any other entry a name prefix. A shard
/// (`<root>/_shard-NNNN`) is matched by its root's name. Unset, empty or
/// only blanks = every namespace (the behaviour before the scope existed).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LayoutScope {
    /// `None` = every namespace.
    entries: Option<std::sync::Arc<[String]>>,
}

impl LayoutScope {
    /// Every namespace.
    pub fn all() -> Self {
        Self { entries: None }
    }

    /// Parse a `KOSHA_LAYOUT_COMPACTION_NAMESPACES` value.
    pub fn parse(raw: &str) -> Self {
        let entries: Vec<String> = raw
            .split(',')
            .map(str::trim)
            .filter(|e| !e.is_empty())
            .map(str::to_string)
            .collect();
        if entries.is_empty() {
            return Self::all();
        }
        Self {
            entries: Some(entries.into()),
        }
    }

    /// Whether this is "every namespace".
    pub fn is_all(&self) -> bool {
        self.entries.is_none()
    }

    /// Whether `namespace` (or, for a shard, its root) is in scope.
    pub fn matches(&self, namespace: &str) -> bool {
        let Some(entries) = &self.entries else {
            return true;
        };
        let name = shard_root_name(namespace);
        entries.iter().any(|e| {
            if e.contains(['*', '?']) {
                glob_matches(e.as_bytes(), name.as_bytes())
            } else {
                name.starts_with(e.as_str())
            }
        })
    }
}

/// `root` for a shard namespace `root/_shard-NNNN`, else `namespace`.
/// Same shape as `kosha_core::sharding::shard_index_of`, without building
/// a `NamespaceId` on every flush.
fn shard_root_name(namespace: &str) -> &str {
    match namespace.rsplit_once('/') {
        Some((root, last))
            if last
                .strip_prefix("_shard-")
                .is_some_and(|d| d.len() == 4 && d.bytes().all(|b| b.is_ascii_digit())) =>
        {
            root
        }
        _ => namespace,
    }
}

/// `*` = any run of bytes (including `/`), `?` = one byte; everything else
/// literal. Iterative with one backtrack point: O(len(p) x len(s)) worst.
fn glob_matches(pattern: &[u8], s: &[u8]) -> bool {
    let (mut p, mut i) = (0usize, 0usize);
    let mut star: Option<(usize, usize)> = None;
    while i < s.len() {
        if p < pattern.len() && (pattern[p] == b'?' || pattern[p] == s[i]) {
            p += 1;
            i += 1;
        } else if p < pattern.len() && pattern[p] == b'*' {
            star = Some((p, i));
            p += 1;
        } else if let Some((sp, si)) = star {
            p = sp + 1;
            i = si + 1;
            star = Some((sp, si + 1));
        } else {
            return false;
        }
    }
    pattern[p..].iter().all(|&c| c == b'*')
}

fn layout_scope_from_env() -> LayoutScope {
    static SCOPE: OnceLock<LayoutScope> = OnceLock::new();
    SCOPE
        .get_or_init(|| {
            let raw = std::env::var("KOSHA_LAYOUT_COMPACTION_NAMESPACES").unwrap_or_default();
            let scope = LayoutScope::parse(&raw);
            if !scope.is_all() && layout_compaction_from_env() {
                eprintln!(
                    "INFO: KOSHA_LAYOUT_COMPACTION_NAMESPACES={}: layout compaction applies \
                     only to matching namespaces; every other namespace behaves as with the \
                     switch off",
                    raw.trim()
                );
            }
            scope
        })
        .clone()
}

/// Whether `manifest`'s schema turns the layout off (`layout.disabled`):
/// the per-namespace kill switch. Such a namespace behaves exactly as
/// with `KOSHA_LAYOUT_COMPACTION` off.
pub fn layout_disabled(manifest: &Manifest) -> bool {
    manifest
        .schema
        .as_ref()
        .and_then(|s| s.layout.as_ref())
        .is_some_and(|l| l.disabled)
}

/// `KOSHA_LAYOUT_QUANTILES`: quantile-normalise Z-order images. **Off by
/// default**: measured on the shared-prefix test it moves pruning between
/// the two key columns (cust 300 -> 126 opens, amount 46 -> 227) rather
/// than reducing the total, and the bounds are sampled once per key epoch
/// (no re-sampling as the data drifts). On with `1`/`on`.
fn quantiles_from_env() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        matches!(
            std::env::var("KOSHA_LAYOUT_QUANTILES")
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase()
                .as_str(),
            "1" | "on" | "true" | "yes"
        )
    })
}

/// Layout knobs carried in [`CompactionPolicy`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LayoutPolicy {
    /// The global switch (`KOSHA_LAYOUT_COMPACTION`). Per namespace, use
    /// [`Self::active`] / [`Self::in_scope`], never this alone.
    pub enabled: bool,
    /// Which namespaces the switch applies to
    /// (`KOSHA_LAYOUT_COMPACTION_NAMESPACES`).
    pub scope: LayoutScope,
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
    /// Quantile-normalise Z-order images (`KOSHA_LAYOUT_QUANTILES`, off by
    /// default). Off keeps raw 8-byte images.
    pub quantiles: bool,
}

impl LayoutPolicy {
    /// The switch off, whatever the environment says.
    pub fn off() -> Self {
        Self {
            enabled: false,
            ..Self::default()
        }
    }

    /// The switch on for every namespace, whatever the environment says
    /// (tests, explicit opt-in by an embedding caller).
    pub fn on() -> Self {
        Self {
            enabled: true,
            scope: LayoutScope::all(),
            ..Self::default()
        }
    }

    /// Switch on and `namespace` inside the rollout scope. The learner
    /// (which applies keys, so cannot ask a schema that says `disabled`
    /// anything else) and process-wide decisions use this; selection,
    /// flushes and merges use [`Self::active`].
    pub fn in_scope(&self, namespace: &str) -> bool {
        self.enabled && self.scope.matches(namespace)
    }

    /// Whether any layout behaviour applies to `namespace` now: the switch
    /// is on, the namespace is in scope, and its schema does not say
    /// `layout.disabled`. `false` = exactly today's main.
    pub fn active(&self, namespace: &str, manifest: &Manifest) -> bool {
        self.in_scope(namespace) && !layout_disabled(manifest)
    }

    /// Resolve the scope for `namespace`: the switch stays on only when
    /// the namespace is in scope. A policy resolved this way can be handed
    /// to the namespace-less selectors (`needs_compaction`,
    /// `select_merge_inputs`), which then check `layout.disabled` against
    /// the manifest themselves.
    pub fn scope_to(&mut self, namespace: &str) {
        self.enabled = self.in_scope(namespace);
    }
}

impl Default for LayoutPolicy {
    fn default() -> Self {
        Self {
            enabled: layout_compaction_from_env(),
            scope: layout_scope_from_env(),
            scratch_bytes: None,
            concurrency: 1,
            rewrite_budget: None,
            quantiles: quantiles_from_env(),
        }
    }
}

impl CompactionPolicy {
    /// This policy for `namespace`: borrowed unchanged when the layout
    /// switch applies to it (or is off anyway), else a copy with the
    /// switch off ([`LayoutPolicy::scope_to`]).
    pub fn scoped(&self, namespace: &str) -> std::borrow::Cow<'_, CompactionPolicy> {
        if !self.layout.enabled || self.layout.scope.matches(namespace) {
            return std::borrow::Cow::Borrowed(self);
        }
        let mut p = self.clone();
        p.layout.enabled = false;
        std::borrow::Cow::Owned(p)
    }
}

/// Bounds of the derived size ratio T (design §4.4). Below 4 levels get
/// deep fast (opens grow as log_T); above 10 a partial merge's job (T+2
/// segments) no longer fits a scratch volume sized for today's merges.
pub const MIN_SIZE_RATIO: u32 = 4;
pub const MAX_SIZE_RATIO: u32 = 10;

/// T = clamp(scratch / (2 x concurrency x S_cap) - 1, 4, 10). A partial
/// merge reads 1 upper + ~T lower inputs, (T + 1) x S, and every output it
/// cuts stays on local disk until the job's single CAS publish: about the
/// same bytes again. So one job needs ~2 (T + 1) S of scratch. Prod indexer
/// (100 GiB, 2 jobs, 5 GiB cap) -> 4.
pub fn derive_size_ratio(scratch_bytes: Option<u64>, concurrency: usize, s_cap: u64) -> u32 {
    let Some(scratch) = scratch_bytes else {
        return MIN_SIZE_RATIO;
    };
    if s_cap == 0 {
        return MAX_SIZE_RATIO;
    }
    let per_job_inputs = scratch / (2 * concurrency.max(1) as u64);
    ((per_job_inputs / s_cap).saturating_sub(1) as u32).clamp(MIN_SIZE_RATIO, MAX_SIZE_RATIO)
}

/// Whether `manifest` is compacted by the arrival-neighbour selector:
/// switch on (and scoped to this namespace by the caller, see
/// [`LayoutPolicy::scope_to`]), layout not `disabled`, no `time_partition`,
/// and no usable clustering key.
pub fn uses_arrival(manifest: &Manifest, policy: &CompactionPolicy) -> bool {
    policy.layout.enabled
        && !layout_disabled(manifest)
        && !has_time_partition(manifest)
        && sort_spec(manifest).is_none()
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
    let candidate_ids: std::collections::HashSet<&SegmentId> =
        candidates.iter().map(|c| &c.segment_id).collect();
    let is_candidate = |e: &ManifestEntry| candidate_ids.contains(&e.segment_id);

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
            return Some(arrival_plan(vec![(*e).clone()]));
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
                return Some(arrival_plan(inputs));
            }
        }
    }
    None
}

fn arrival_plan(inputs: Vec<ManifestEntry>) -> MergePlan {
    MergePlan {
        inputs,
        layout: Some(PlanLayout {
            kind: PlanKind::Arrival,
            epoch: 0,
            target_level: 0,
            target_bytes: 0,
        }),
    }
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
    flush_sort_order_by(flush_sort_spec(manifest, enabled).as_ref(), docs)
}

/// The key a flush of `manifest`'s namespace sorts its batch by (switch on,
/// a clustering key, layout not `disabled`, not time-partitioned). Small
/// enough to take under the state lock instead of a copy of the manifest
/// (the write paths read what they need under one lock hold, #1042).
pub fn flush_sort_spec(
    manifest: &Manifest,
    enabled: bool,
) -> Option<kosha_core::layout::SortKeySpec> {
    if !enabled || layout_disabled(manifest) || has_time_partition(manifest) {
        return None;
    }
    sort_spec(manifest)
}

/// [`sort_flush_docs`] with the key taken by [`flush_sort_spec`].
pub fn sort_flush_docs_by(
    spec: Option<&kosha_core::layout::SortKeySpec>,
    docs: &mut Vec<kosha_core::Document>,
) {
    if let Some(order) = flush_sort_order_by(spec, docs) {
        *docs = apply_order(std::mem::take(docs), &order);
    }
}

fn flush_sort_order_by(
    spec: Option<&kosha_core::layout::SortKeySpec>,
    docs: &[kosha_core::Document],
) -> Option<Vec<usize>> {
    if docs.len() < 2 {
        return None;
    }
    let spec = spec?;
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
    if !enabled || layout_disabled(manifest) {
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

// ─── Step 2: clustered levels ─────────────────────────────────────────────

/// Whether `manifest` is compacted by the levelled selector: switch on, no
/// `time_partition`, and a usable clustering key (learned or declared).
pub fn uses_levels(manifest: &Manifest, policy: &CompactionPolicy) -> bool {
    policy.layout.enabled
        && !layout_disabled(manifest)
        && !has_time_partition(manifest)
        && sort_spec(manifest).is_some()
}

/// The level shape of a clustered namespace (design §4.2, §4.4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LevelShape {
    /// Size ratio between adjacent levels.
    pub t: u32,
    /// Output target (and segment size) S: the segment byte cap.
    pub s_target: u64,
    /// Input bytes one job may read: scratch / (2 x concurrency) (its
    /// outputs stay local until the publish, about as many bytes again), or
    /// (T + 2) x S when scratch is unknown.
    pub job_max: u64,
}

impl LevelShape {
    pub fn of(manifest: &Manifest, policy: &CompactionPolicy) -> Self {
        let cap = policy.max_merged_segment_bytes;
        let s_target = if cap == 0 { u64::MAX / 4 } else { cap };
        let t = manifest
            .schema
            .as_ref()
            .and_then(|s| s.layout.as_ref())
            .and_then(|l| l.size_ratio)
            .filter(|t| *t >= 2)
            .unwrap_or_else(|| {
                derive_size_ratio(policy.layout.scratch_bytes, policy.layout.concurrency, cap)
            });
        // Input bytes of one job: half its scratch share, since its outputs
        // (about as large) stay local until the publish.
        let job_max = policy
            .layout
            .scratch_bytes
            .map(|s| s / (2 * policy.layout.concurrency.max(1) as u64))
            .unwrap_or_else(|| s_target.saturating_mul(t as u64 + 2));
        Self {
            t,
            s_target,
            job_max,
        }
    }

    /// Capacity of level `i >= 1`: S x T^i (static levels: level 1 holds
    /// T segments, each deeper level T times more).
    pub fn capacity(&self, level: u8) -> u64 {
        let mut c = self.s_target;
        for _ in 0..level {
            c = c.saturating_mul(self.t as u64);
        }
        c
    }
}

#[derive(Debug, Clone)]
struct Placed<'a> {
    entry: &'a ManifestEntry,
    tag: &'a kosha_core::layout::LevelTag,
    bytes: u64,
}

fn overlapping<'a>(level: &[Placed<'a>], lo: &[u8], hi: &[u8]) -> Vec<Placed<'a>> {
    level
        .iter()
        .filter(|p| p.tag.overlaps_range(lo, hi))
        .cloned()
        .collect()
}

fn union_range(parts: &[Placed<'_>]) -> (Vec<u8>, Vec<u8>) {
    let lo = parts
        .iter()
        .map(|p| p.tag.lo.clone())
        .min()
        .unwrap_or_default();
    let hi = parts
        .iter()
        .map(|p| p.tag.hi.clone())
        .max()
        .unwrap_or_default();
    (lo, hi)
}

fn merge_plan(inputs: Vec<ManifestEntry>, epoch: u32, level: u8, s_target: u64) -> MergePlan {
    MergePlan {
        inputs,
        layout: Some(PlanLayout {
            kind: PlanKind::Merge,
            epoch,
            target_level: level,
            target_bytes: s_target,
        }),
    }
}

/// Levelled selection for a clustered namespace (design §4.2), tiered
/// mode only, in priority order:
///
/// 1. a tombstone-heavy current-epoch segment is rewritten alone at its
///    level (its range only shrinks, so its level stays non-overlapping);
/// 2. **L0 -> L1** once level 0 holds `trigger_mergeable_segments`: the
///    oldest L0 segments (up to `max_segments_per_merge`) plus every L1
///    segment overlapping their union, dropping the newest L0 inputs until
///    the job fits `job_max`;
/// 3. **level i over capacity** (S x T^i): the segment of level i with the
///    least overlap (bytes) in level i+1 per own byte, plus that overlap;
///    segments with no overlap move down without a rewrite (one plan moves
///    every such segment needed to bring the level under capacity);
/// 4. **rewrite** of legacy segments (written unclustered or under another
///    epoch), oldest first, within `rewrite_budget` and `job_max`. A
///    namespace with no current-epoch segment, rewritten whole in one job,
///    goes straight to level 1; otherwise outputs enter level 0.
///
/// A job always takes every overlapping lower segment and never consumes
/// part of a segment; a lower segment that is not a candidate (not local)
/// blocks the job rather than being skipped. Every non-candidate is also
/// never an input.
pub fn select_levelled<G>(
    manifest: &Manifest,
    opts: &CompactOptions,
    candidates: &[ManifestEntry],
    segment_bytes: &mut G,
) -> Option<MergePlan>
where
    G: FnMut(&SegmentId) -> Option<u64>,
{
    let policy = &opts.policy;
    let spec = sort_spec(manifest)?;
    let shape = LevelShape::of(manifest, policy);
    let candidate_ids: std::collections::HashSet<&SegmentId> =
        candidates.iter().map(|c| &c.segment_id).collect();
    let is_candidate = |e: &ManifestEntry| candidate_ids.contains(&e.segment_id);
    let order: Vec<&ManifestEntry> = arrival_order(manifest);

    let mut levels: std::collections::BTreeMap<u8, Vec<Placed<'_>>> = Default::default();
    let mut legacy: Vec<(&ManifestEntry, Option<u64>)> = Vec::new();
    let mut blocked: std::collections::BTreeSet<u8> = Default::default();
    for e in &order {
        if is_fully_deleted(e, manifest.tombstones.get(&e.segment_id)) {
            continue;
        }
        let bytes = segment_bytes(&e.segment_id);
        match e.level.as_ref().filter(|t| t.epoch == spec.epoch) {
            Some(tag) => {
                if !is_candidate(e) || bytes.is_none() {
                    // An unreadable segment in a level: no job may touch
                    // the levels it sits between.
                    blocked.insert(tag.level);
                    if tag.level > 0 {
                        blocked.insert(tag.level - 1);
                    }
                    continue;
                }
                levels.entry(tag.level).or_default().push(Placed {
                    entry: e,
                    tag,
                    bytes: bytes.unwrap(),
                });
            }
            None => {
                if is_candidate(e) {
                    legacy.push((e, bytes));
                }
            }
        }
    }

    // 1. Tombstone-heavy rewrite at its level.
    let mut heavy: Vec<&Placed<'_>> = levels
        .values()
        .flatten()
        .filter(|p| over_tombstone_ratio_pub(manifest, policy, p.entry))
        .collect();
    heavy.sort_by(|a, b| {
        tombstone_ratio(manifest, b.entry)
            .total_cmp(&tombstone_ratio(manifest, a.entry))
            .then_with(|| a.entry.segment_id.0.cmp(&b.entry.segment_id.0))
    });
    if let Some(p) = heavy.first() {
        return Some(merge_plan(
            vec![p.entry.clone()],
            spec.epoch,
            p.tag.level,
            shape.s_target,
        ));
    }

    // 2. L0 -> L1.
    let l0: Vec<Placed<'_>> = levels.get(&0).cloned().unwrap_or_default();
    let empty = Vec::new();
    let l1 = levels.get(&1).unwrap_or(&empty);
    if l0.len() >= policy.trigger_mergeable_segments.max(2) && !blocked.contains(&0) {
        let mut take = l0.len().min(policy.max_segments_per_merge.max(2));
        while take >= 1 {
            let chosen = &l0[..take];
            let (lo, hi) = union_range(chosen);
            let lower = overlapping(l1, &lo, &hi);
            let bytes: u64 = chosen.iter().chain(&lower).map(|p| p.bytes).sum();
            if bytes <= shape.job_max {
                let inputs: Vec<ManifestEntry> = chosen
                    .iter()
                    .chain(&lower)
                    .map(|p| p.entry.clone())
                    .collect();
                if inputs.len() == 1 {
                    // One L0 run overlapping nothing in L1: relabel.
                    return Some(MergePlan {
                        inputs,
                        layout: Some(PlanLayout {
                            kind: PlanKind::Move,
                            epoch: spec.epoch,
                            target_level: 1,
                            target_bytes: shape.s_target,
                        }),
                    });
                }
                return Some(merge_plan(inputs, spec.epoch, 1, shape.s_target));
            }
            take -= 1;
        }
        // The L1 overlap does not fit beside even one L0 segment: push L1
        // down first (below) and come back.
    }

    // 3. Levels over capacity, shallowest first.
    let deepest = levels.keys().copied().max().unwrap_or(0);
    for level in 1..=deepest {
        let Some(segs) = levels.get(&level) else {
            continue;
        };
        if blocked.contains(&level) {
            continue;
        }
        let total: u64 = segs.iter().map(|p| p.bytes).sum();
        let cap = shape.capacity(level);
        if total <= cap {
            continue;
        }
        let next = levels.get(&(level + 1)).unwrap_or(&empty);
        // Trivial moves: every segment with no overlap below, until the
        // level is under capacity. One plan, one publish.
        let mut moves = Vec::new();
        let mut left = total;
        for p in segs {
            if left <= cap {
                break;
            }
            if overlapping(next, &p.tag.lo, &p.tag.hi).is_empty() {
                // Two moved segments must not overlap each other either
                // (they cannot: one level is non-overlapping).
                moves.push(p.entry.clone());
                left -= p.bytes;
            }
        }
        if !moves.is_empty() {
            return Some(MergePlan {
                inputs: moves,
                layout: Some(PlanLayout {
                    kind: PlanKind::Move,
                    epoch: spec.epoch,
                    target_level: level + 1,
                    target_bytes: shape.s_target,
                }),
            });
        }
        // Least overlap per own byte (RocksDB kMinOverlappingRatio).
        let mut best: Option<(u128, Vec<ManifestEntry>)> = None;
        for p in segs {
            let lower = overlapping(next, &p.tag.lo, &p.tag.hi);
            let lower_bytes: u64 = lower.iter().map(|q| q.bytes).sum();
            if p.bytes.saturating_add(lower_bytes) > shape.job_max {
                continue;
            }
            let ratio = (lower_bytes as u128) * 1_000_000 / (p.bytes.max(1) as u128);
            if best.as_ref().is_none_or(|(r, _)| ratio < *r) {
                let mut inputs = vec![p.entry.clone()];
                inputs.extend(lower.iter().map(|q| q.entry.clone()));
                best = Some((ratio, inputs));
            }
        }
        if let Some((_, inputs)) = best {
            return Some(merge_plan(inputs, spec.epoch, level + 1, shape.s_target));
        }
    }

    // 4. Rewrite legacy segments into the current layout (throttled).
    let budget = policy.layout.rewrite_budget.unwrap_or(u64::MAX);
    if budget == 0 || legacy.is_empty() {
        return None;
    }
    let mut total = 0u64;
    let mut inputs = Vec::new();
    for (e, bytes) in &legacy {
        let Some(bytes) = bytes else {
            continue;
        };
        if inputs.len() >= policy.max_segments_per_merge.max(1)
            || total.saturating_add(*bytes) > shape.job_max.min(budget)
        {
            break;
        }
        total += bytes;
        inputs.push((*e).clone());
    }
    if inputs.is_empty() {
        return None;
    }
    let current = levels.values().map(Vec::len).sum::<usize>();
    let whole = inputs.len() == legacy.len() && current == 0;
    let level = if whole { 1 } else { 0 };
    Some(merge_plan(inputs, spec.epoch, level, shape.s_target))
}

/// `needs_compaction` under the levelled selector: exactly "a plan exists",
/// from manifest sizes. The rewrite counts only when the policy's budget
/// allows it now.
pub fn levelled_needs_compaction(manifest: &Manifest, policy: &CompactionPolicy) -> bool {
    let opts = CompactOptions::tiered(policy.clone());
    let candidates: Vec<ManifestEntry> = manifest.segments.clone();
    let sizes: std::collections::HashMap<&SegmentId, Option<u64>> = manifest
        .segments
        .iter()
        .map(|e| (&e.segment_id, e.size_bytes))
        .collect();
    select_levelled(manifest, &opts, &candidates, &mut |id| {
        sizes.get(id).copied().flatten()
    })
    .is_some()
}

/// What a clustered plan does with its inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanKind {
    /// Arrival-neighbour merge: today's merge (input order, one output),
    /// but planned all-or-nothing: dropping an input would join segments
    /// that are not neighbours.
    Arrival,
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
mod scope_tests {
    use super::*;

    #[test]
    fn scope_entries_are_prefixes_or_globs_and_shards_match_by_root() {
        for blank in ["", "  ", " , ,"] {
            assert!(LayoutScope::parse(blank).is_all(), "{blank:?}");
        }
        let s = LayoutScope::parse(" acme/pilot- , */canary-?? ,x*y");
        assert!(!s.is_all());
        assert!(s.matches("acme/pilot-1"));
        assert!(s.matches("acme/pilot-"));
        assert!(!s.matches("acme/pilo"));
        assert!(!s.matches("other/acme/pilot-1"), "prefix, not substring");
        assert!(s.matches("org/canary-ab"));
        assert!(!s.matches("org/canary-abc"), "a glob spans the whole name");
        assert!(s.matches("xy") && s.matches("x/any/y") && !s.matches("xya"));
        // A shard is matched by its root (a glob would not match the shard
        // name itself).
        assert!(s.matches("org/canary-ab/_shard-0003"));
        assert!(!s.matches("org/canary-ab/_shard-03"), "not a shard name");
        assert!(LayoutScope::all().matches("anything"));
    }

    #[test]
    fn active_needs_the_switch_the_scope_and_no_disabled_layout() {
        let mut on = LayoutPolicy::on();
        on.scope = LayoutScope::parse("p-");
        let plain = Manifest::default();
        let off = Manifest {
            schema: Some(kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    disabled: true,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(on.active("p-1", &plain));
        assert!(!on.active("p-1", &off), "disabled");
        assert!(!on.active("q-1", &plain), "out of scope");
        assert!(!LayoutPolicy::off().active("p-1", &plain), "switch off");
        let policy = CompactionPolicy {
            layout: on,
            ..CompactionPolicy::default()
        };
        assert!(uses_arrival(&plain, &policy.scoped("p-1")));
        assert!(!uses_arrival(&off, &policy.scoped("p-1")));
        assert!(!uses_arrival(&plain, &policy.scoped("q-1")));
        assert!(matches!(
            policy.scoped("p-1"),
            std::borrow::Cow::Borrowed(_)
        ));
    }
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

/// Write amplification and point-filter opens of the real selectors on a
/// synthetic stream (design §2's g2sim shapes, here through
/// `plan_merge_group` itself). The unit is one flush of `F` keys; the
/// segment cap is 5 flushes; L0 trigger 8, as the design's model.
#[cfg(test)]
pub(crate) mod wa_sim {
    use super::*;
    use std::collections::HashMap;

    pub const F: u64 = 1000;

    #[derive(Clone, Copy, Debug, PartialEq)]
    pub enum Policy {
        Today,
        Arrival,
        Levelled(u32),
    }

    pub struct Outcome {
        pub wa: f64,
        pub segments: usize,
        pub opens: f64,
        pub levels: usize,
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
    }

    fn tag(epoch: u32, level: u8, keys: &[u64]) -> kosha_core::layout::LevelTag {
        kosha_core::layout::LevelTag {
            epoch,
            level,
            lo: keys[0].to_be_bytes().to_vec(),
            hi: keys[keys.len() - 1].to_be_bytes().to_vec(),
        }
    }

    pub fn run(policy: Policy, flushes: u64, correlated: bool) -> Outcome {
        let cap = 5 * F;
        let mut p = CompactionPolicy {
            max_mergeable_docs: 0,
            max_segments_per_merge: 32,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: 8,
            max_merged_segment_bytes: cap,
            tombstone_ratio_bp: None,
            layout: LayoutPolicy::off(),
        };
        let mut m = Manifest::default();
        if policy != Policy::Today {
            p.layout = LayoutPolicy::on();
        }
        if let Policy::Levelled(t) = policy {
            m.schema = Some(kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    key: vec!["k".into()],
                    size_ratio: Some(t),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        let opts = CompactOptions::tiered(p);
        let mut keys: HashMap<SegmentId, Vec<u64>> = HashMap::new();
        let mut rng = Rng(0x2545_F491_4F6C_DD1D);
        let (mut written, mut ingested) = (0u64, 0u64);
        let mut next_id = 0u64;
        let mut new_seg = |m: &mut Manifest,
                           keys: &mut HashMap<SegmentId, Vec<u64>>,
                           ks: Vec<u64>,
                           level: Option<u8>,
                           arrival: Option<[u64; 2]>| {
            next_id += 1;
            let id = SegmentId(format!("s{next_id:08}"));
            let mut e = ManifestEntry::new(id.clone(), ks.len() as u32);
            e.size_bytes = Some(ks.len() as u64);
            e.arrival = arrival;
            e.level = level.map(|l| tag(0, l, &ks));
            m.segments.push(e);
            keys.insert(id, ks);
        };
        for f in 0..flushes {
            let mut ks: Vec<u64> = (0..F)
                .map(|i| if correlated { f * F + i } else { rng.next() })
                .collect();
            ks.sort_unstable();
            ingested += F;
            m.version += 1;
            let level = matches!(policy, Policy::Levelled(_)).then_some(0);
            let v = m.version;
            new_seg(&mut m, &mut keys, ks, level, Some([v, v]));
            for _ in 0..1000 {
                let sizes: HashMap<SegmentId, u64> = m
                    .segments
                    .iter()
                    .map(|e| (e.segment_id.clone(), e.doc_count as u64))
                    .collect();
                let Some(plan) =
                    crate::compaction::plan_merge_group(&m, &opts, |id| sizes.get(id).copied())
                else {
                    break;
                };
                let ids: Vec<SegmentId> = plan.input_ids();
                m.version += 1;
                match plan
                    .layout
                    .as_ref()
                    .filter(|l| l.kind != PlanKind::Arrival)
                    .map(|l| (l.kind, l.target_level, l.target_bytes))
                {
                    Some((PlanKind::Move, level, _)) => {
                        for e in m
                            .segments
                            .iter_mut()
                            .filter(|e| ids.contains(&e.segment_id))
                        {
                            e.level.as_mut().unwrap().level = level;
                        }
                    }
                    other => {
                        let arrival = merged_arrival(&plan.inputs);
                        let mut all: Vec<u64> =
                            ids.iter().flat_map(|id| keys.remove(id).unwrap()).collect();
                        m.segments.retain(|e| !ids.contains(&e.segment_id));
                        written += all.len() as u64;
                        match other {
                            Some((_, level, target)) => {
                                all.sort_unstable();
                                for chunk in all.chunks(target as usize) {
                                    new_seg(
                                        &mut m,
                                        &mut keys,
                                        chunk.to_vec(),
                                        Some(level),
                                        arrival,
                                    );
                                }
                            }
                            None => {
                                // Input order; only min/max matter here.
                                all.sort_unstable();
                                new_seg(&mut m, &mut keys, all, None, arrival);
                            }
                        }
                    }
                }
            }
        }
        // Point-filter opens: segments whose [min, max] holds the key.
        let mut opens = 0u64;
        let probes = 200;
        for i in 0..probes {
            let k = if correlated {
                (rng.next() % (flushes * F)).max(i)
            } else {
                rng.next()
            };
            opens += keys
                .values()
                .filter(|ks| ks[0] <= k && k <= ks[ks.len() - 1])
                .count() as u64;
        }
        let levels = m
            .segments
            .iter()
            .filter_map(|e| e.level.as_ref().map(|t| t.level))
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        Outcome {
            wa: (ingested + written) as f64 / ingested as f64,
            segments: m.segments.len(),
            opens: opens as f64 / probes as f64,
            levels,
        }
    }

    /// A small run in the normal suite: the orderings the model predicts.
    #[test]
    fn selectors_write_amplification_orders_as_the_model() {
        let today = run(Policy::Today, 400, false);
        let arrival = run(Policy::Arrival, 400, false);
        let lev = run(Policy::Levelled(4), 400, false);
        for (name, o) in [
            ("today", &today),
            ("arrival", &arrival),
            ("levelled T=4", &lev),
        ] {
            println!(
                "{name}: WA {:.2} segments {} point opens {:.1} levels {}",
                o.wa, o.segments, o.opens, o.levels
            );
        }
        assert!(
            arrival.wa < today.wa,
            "arrival {} vs today {}",
            arrival.wa,
            today.wa
        );
        assert!((arrival.wa - 2.0).abs() < 0.3, "arrival WA {}", arrival.wa);
        assert!(lev.opens * 4.0 < today.opens);
        assert!(lev.wa > today.wa);
    }

    /// The design's table at 800 segments (4,000 flushes). Release only:
    /// `cargo test --release -p kosha-write --lib wa_sim -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement; run in release with --ignored --nocapture"]
    fn selectors_write_amplification_table() {
        for correlated in [false, true] {
            for policy in [
                Policy::Today,
                Policy::Arrival,
                Policy::Levelled(4),
                Policy::Levelled(7),
                Policy::Levelled(10),
            ] {
                let o = run(policy, 4000, correlated);
                println!(
                    "keys {}: {policy:?}: WA {:.2} segments {} point opens {:.1} levels {}",
                    if correlated { "time" } else { "uniform" },
                    o.wa,
                    o.segments,
                    o.opens,
                    o.levels
                );
            }
        }
    }
}

#[cfg(test)]
mod levelled_tests {
    use super::*;
    use std::collections::HashMap;

    fn seg(id: &str, level: Option<(u32, u8, u8, u8)>, bytes: u64) -> ManifestEntry {
        let mut e = ManifestEntry::new(SegmentId(id.into()), bytes as u32);
        e.size_bytes = Some(bytes);
        e.level = level.map(|(epoch, l, lo, hi)| kosha_core::layout::LevelTag {
            epoch,
            level: l,
            lo: vec![lo],
            hi: vec![hi],
        });
        e
    }

    fn clustered(segments: Vec<ManifestEntry>, t: u32) -> Manifest {
        Manifest {
            segments,
            schema: Some(kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    key: vec!["k".into()],
                    size_ratio: Some(t),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn opts(cap: u64, budget: Option<u64>) -> CompactOptions {
        let mut layout = LayoutPolicy::on();
        layout.rewrite_budget = budget;
        CompactOptions::tiered(CompactionPolicy {
            max_mergeable_docs: 0,
            max_segments_per_merge: 32,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: 4,
            max_merged_segment_bytes: cap,
            tombstone_ratio_bp: None,
            layout,
        })
    }

    fn plan_of(m: &Manifest, o: &CompactOptions, local: Option<&[&str]>) -> Option<MergePlan> {
        let sizes: HashMap<SegmentId, u64> = m
            .segments
            .iter()
            .map(|e| (e.segment_id.clone(), e.size_bytes.unwrap()))
            .collect();
        crate::compaction::select_merge_inputs(
            m,
            o,
            |id| local.is_none_or(|l| l.contains(&id.0.as_str())),
            |id| sizes.get(id).copied(),
        )
    }

    fn ids(p: &MergePlan) -> Vec<&str> {
        p.inputs.iter().map(|e| e.segment_id.0.as_str()).collect()
    }

    #[test]
    fn l0_merges_with_the_overlapping_l1_only() {
        let m = clustered(
            vec![
                seg("a", Some((0, 1, 0, 9)), 10),
                seg("b", Some((0, 1, 10, 19)), 10),
                seg("c", Some((0, 1, 20, 29)), 10),
                seg("f1", Some((0, 0, 11, 12)), 2),
                seg("f2", Some((0, 0, 12, 15)), 2),
                seg("f3", Some((0, 0, 13, 22)), 2),
                seg("f4", Some((0, 0, 14, 14)), 2),
            ],
            4,
        );
        let p = plan_of(&m, &opts(10, None), None).unwrap();
        let l = p.layout.as_ref().unwrap();
        assert_eq!((l.kind, l.target_level), (PlanKind::Merge, 1));
        assert_eq!(ids(&p), ["f1", "f2", "f3", "f4", "b", "c"]);
        // L1 segment `c` not local: no job may skip it.
        assert!(plan_of(
            &m,
            &opts(10, None),
            Some(&["a", "b", "f1", "f2", "f3", "f4"])
        )
        .is_none());
    }

    #[test]
    fn over_capacity_level_moves_without_rewrite_when_nothing_overlaps() {
        // T=2, S=10: level 1 holds 20 bytes; 40 is over.
        let m = clustered(
            vec![
                seg("a", Some((0, 1, 0, 9)), 10),
                seg("b", Some((0, 1, 10, 19)), 10),
                seg("c", Some((0, 1, 20, 29)), 10),
                seg("d", Some((0, 1, 30, 39)), 10),
                seg("x", Some((0, 2, 12, 14)), 10),
            ],
            2,
        );
        let p = plan_of(&m, &opts(10, None), None).unwrap();
        let l = p.layout.as_ref().unwrap();
        assert_eq!((l.kind, l.target_level), (PlanKind::Move, 2));
        assert_eq!(
            ids(&p),
            ["a", "c"],
            "b overlaps x; two moves bring 40 to 20"
        );
    }

    #[test]
    fn over_capacity_level_merges_least_overlap_and_respects_job_bound() {
        let m = clustered(
            vec![
                seg("a", Some((0, 1, 0, 9)), 10),
                seg("b", Some((0, 1, 10, 19)), 10),
                seg("c", Some((0, 1, 20, 29)), 10),
                seg("x", Some((0, 2, 0, 5)), 10),
                seg("y", Some((0, 2, 6, 9)), 10),
                seg("z", Some((0, 2, 10, 29)), 10),
            ],
            2,
        );
        let mut o = opts(10, None);
        // b overlaps 10 bytes, c 10, a 20 -> b (first least).
        let p = plan_of(&m, &o, None).unwrap();
        assert_eq!(ids(&p), ["b", "z"]);
        assert_eq!(p.layout.as_ref().unwrap().target_level, 2);
        // Job bound below any upper+overlap: nothing (never partial).
        o.policy.layout.scratch_bytes = Some(15);
        assert!(plan_of(&m, &o, None).is_none());
    }

    #[test]
    fn legacy_segments_are_rewritten_within_the_budget() {
        let m = clustered(
            vec![
                seg("old1", None, 10),
                seg("old2", Some((7, 1, 0, 9)), 10),
                seg("old3", None, 10),
            ],
            4,
        );
        let p = plan_of(&m, &opts(10, None), None).unwrap();
        assert_eq!(ids(&p), ["old1", "old2", "old3"]);
        assert_eq!(
            p.layout.as_ref().unwrap().target_level,
            1,
            "whole namespace"
        );
        let p = plan_of(&m, &opts(10, Some(20)), None).unwrap();
        assert_eq!(ids(&p).len(), 2);
        assert_eq!(p.layout.as_ref().unwrap().target_level, 0, "partial -> L0");
        assert!(plan_of(&m, &opts(10, Some(0)), None).is_none());
        assert!(!crate::compaction::needs_compaction(
            &m,
            &opts(10, Some(0)).policy
        ));
    }

    #[test]
    fn tombstone_heavy_segment_is_rewritten_at_its_level() {
        let mut m = clustered(vec![seg("a", Some((0, 2, 0, 9)), 10)], 4);
        m.tombstones.insert(SegmentId("a".into()), (0..5).collect());
        let mut o = opts(10, None);
        o.policy.tombstone_ratio_bp = Some(2000);
        let p = plan_of(&m, &o, None).unwrap();
        assert_eq!(ids(&p), ["a"]);
        assert_eq!(p.layout.as_ref().unwrap().target_level, 2);
    }

    #[test]
    fn time_partition_and_switch_off_keep_todays_selector() {
        let mut m = clustered(vec![seg("a", None, 1), seg("b", None, 1)], 4);
        assert!(uses_levels(&m, &opts(10, None).policy));
        let mut off = opts(10, None);
        off.policy.layout = LayoutPolicy::off();
        assert!(!uses_levels(&m, &off.policy));
        assert!(plan_of(&m, &off, None).is_some_and(|p| p.layout.is_none()));
        m.schema.as_mut().unwrap().time_partition =
            Some(serde_json::from_value(serde_json::json!({"window_secs": 3600})).unwrap());
        assert!(!uses_levels(&m, &opts(10, None).policy));
        assert!(!uses_arrival(&m, &opts(10, None).policy));
    }

    #[test]
    fn size_ratio_derivation() {
        let gib = 1u64 << 30;
        assert_eq!(derive_size_ratio(Some(100 * gib), 2, 5 * gib), 4);
        assert_eq!(derive_size_ratio(Some(200 * gib), 2, 5 * gib), 9);
        assert_eq!(
            derive_size_ratio(Some(20 * gib), 2, 5 * gib),
            MIN_SIZE_RATIO
        );
        assert_eq!(
            derive_size_ratio(Some(1000 * gib), 1, 5 * gib),
            MAX_SIZE_RATIO
        );
        assert_eq!(derive_size_ratio(None, 2, 5 * gib), MIN_SIZE_RATIO);
    }
}

#[cfg(test)]
mod flush_sort_cost {
    use super::*;

    /// What sorting a 50K-doc flush by key costs while the namespace state
    /// lock is held (`take_flush_chunks_in`). Release only:
    /// `cargo test --release -p kosha-write --lib flush_sort_cost -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement"]
    fn flush_sort_under_the_state_lock() {
        let m = Manifest {
            schema: Some(kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    key: vec!["hi_u".into()],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let docs: Vec<kosha_core::Document> = (0..50_000u64)
            .map(|i| kosha_core::Document {
                id: kosha_core::DocumentId(format!("d{i:010}")),
                fields: vec![
                    kosha_core::Field::text("text_s", "w1 w2 w3"),
                    kosha_core::Field::keyword("lo_u", "L1"),
                    kosha_core::Field::keyword("hi_u", format!("H{:06}", (i * 7919) % 100_000)),
                    kosha_core::Field::integer("seq", i as i64),
                ],
            })
            .collect();
        let started = std::time::Instant::now();
        let order = flush_sort_order(&m, true, &docs).unwrap();
        let docs = apply_order(docs, &order);
        println!(
            "flush sort of {} docs: {:.1} ms",
            docs.len(),
            started.elapsed().as_secs_f64() * 1000.0
        );
    }
}
