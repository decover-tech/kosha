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
//!   sorted runs (step 2, [`crate::layout_compaction::select_levelled`]),
//!   or with `KOSHA_LAYOUT_COMPACTION=bulk` (phase F) bulk sort-once of each
//!   key range ([`crate::layout_bulk`]).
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
    layout_mode_from_env().is_some()
}

/// Which clustered selector the switch turns on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LayoutMode {
    /// `KOSHA_LAYOUT_COMPACTION=1`/`on`/`true`/`yes`: levelled compaction
    /// of sorted runs (phases B-E, [`select_levelled`]).
    #[default]
    Levelled,
    /// `KOSHA_LAYOUT_COMPACTION=bulk` (phase F): flushes stay unsorted
    /// level-0 runs, bounded by cheap tiered merges, and each key range is
    /// sorted once, in bulk, when it goes cold or grows past a size
    /// ([`crate::layout_bulk`]).
    Bulk,
}

/// `KOSHA_LAYOUT_COMPACTION`, parsed once: `None` = off (unset or any
/// other value), else the selector it turns on.
fn layout_mode_from_env() -> Option<LayoutMode> {
    static MODE: OnceLock<Option<LayoutMode>> = OnceLock::new();
    *MODE.get_or_init(|| {
        let raw = std::env::var("KOSHA_LAYOUT_COMPACTION").unwrap_or_default();
        let mode = parse_layout_mode(&raw);
        match mode {
            Some(LayoutMode::Levelled) => eprintln!(
                "INFO: KOSHA_LAYOUT_COMPACTION=on: arrival-neighbour merges, clustered levels \
                 and learned clustering keys are active (G2 phase B)"
            ),
            Some(LayoutMode::Bulk) => {
                let b = crate::layout_bulk::BulkPolicy::default();
                eprintln!(
                    "INFO: KOSHA_LAYOUT_COMPACTION=bulk: arrival-neighbour merges, learned \
                     clustering keys and bulk sort-once of clustered namespaces (G2/G3 phase F): \
                     size trigger {} bytes (KOSHA_LAYOUT_BULK_SIZE_BYTES), cold after {} ms \
                     without a write (KOSHA_LAYOUT_BULK_COLD_MS)",
                    b.size_trigger_bytes, b.cold_ms
                )
            }
            None => {}
        }
        mode
    })
}

/// A `KOSHA_LAYOUT_COMPACTION` value: `bulk` -> [`LayoutMode::Bulk`],
/// `1`/`on`/`true`/`yes` -> [`LayoutMode::Levelled`], anything else off.
pub fn parse_layout_mode(raw: &str) -> Option<LayoutMode> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "on" | "true" | "yes" => Some(LayoutMode::Levelled),
        "bulk" => Some(LayoutMode::Bulk),
        _ => None,
    }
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
    /// The selector of a clustered namespace (`KOSHA_LAYOUT_COMPACTION`
    /// value). Only read with `enabled`.
    pub mode: LayoutMode,
    /// Phase F bulk sort-once settings, used with [`LayoutMode::Bulk`].
    pub bulk: crate::layout_bulk::BulkPolicy,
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
            mode: LayoutMode::Levelled,
            ..Self::default()
        }
    }

    /// The switch on in bulk mode for every namespace, whatever the
    /// environment says (tests, explicit opt-in).
    pub fn bulk_on() -> Self {
        Self {
            mode: LayoutMode::Bulk,
            ..Self::on()
        }
    }

    /// Whether the bulk sort-once selector plans this policy's clustered
    /// namespaces.
    pub fn bulk_mode(&self) -> bool {
        self.enabled && self.mode == LayoutMode::Bulk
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
            mode: layout_mode_from_env().unwrap_or_default(),
            bulk: crate::layout_bulk::BulkPolicy::default(),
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
            bulk: None,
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
    if !enabled || layout_disabled(manifest) || has_time_partition(manifest) || docs.len() < 2 {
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
    /// Output target (and segment size) S of levels >= 1: the segment byte
    /// cap, lowered so one partial merge (an upper segment and the ~T + 1
    /// segments below it) fits `job_max` (phase E).
    pub s_target: u64,
    /// Input bytes one job may read: scratch / (2 x concurrency) (its
    /// outputs stay local until the publish, about as many bytes again), or
    /// (T + 2) x S when scratch is unknown.
    pub job_max: u64,
    /// K in 1/1000 ([`L0_OVERLAP_RATIO_MILLI`]): an L0 -> L1 merge runs once
    /// its L0 bytes x K >= the L1 bytes it rewrites.
    pub k_milli: u64,
}

/// Phase E: K, the most L1 bytes an L0 -> L1 merge may rewrite per L0 byte
/// it absorbs, in 1/1000 (fractional K supported). Below that ratio level 0
/// merges with itself first (main's tiered rule).
///
/// Derivation (ARITH, per flushed byte, key spread over every flush):
/// - L0 tiers: data is merged with fan-in b (= `trigger`) from a flush F
///   up to the batch that goes down, L1/K bytes: ~log_b(L1 / (K F)).
/// - L0 -> L1: (upper + lower) / upper <= 1 + K.
/// - L1 -> L2: level 1 is capped at job_max x K / (K + 1) (so that a full
///   L1 leaves room for its batch), so a smaller K pushes more of the data
///   past L1, each pushed byte costing ~T_eff + 1.
///
/// The first two alone give dWA/dK = -1/(K ln b) + 1 = 0 at K = 1/ln b
/// (0.48 for b = 8); the third term rises as K falls, so the optimum sits
/// above 1/ln b. MEASURED (`k_sweep`: tester shape at 0.5/1/1.5/2M docs,
/// mean; prod limits 1,500 flushes), WA / settle after the last flush:
///
/// | K | tester WA | tester settle | prod WA |
/// |---|---|---|---|
/// | 0.48 (= 1/ln 8) | 4.58 | 482 s | 10.99 |
/// | 0.70 | 3.89 | 376 s | 10.41 |
/// | 1.00 | 4.13 | 394 s | 10.27 |
/// | 1.40 | 4.13 | 402 s | 10.00 |
/// | 2.00 | 4.53 | 469 s | 16.77 |
/// | 4.00 | 6.35 | 801 s | 10.55 |
///
/// The optimum is flat over K ~ 0.7-1.4 and worse on both sides; K = 1 is
/// its middle (chosen from this sweep of the model, not derived in closed
/// form). Read side: level 0 holds up to L1 / K bytes of overlapping
/// segments that every key filter opens.
pub const L0_OVERLAP_RATIO_MILLI: u64 = 1000;

#[cfg(test)]
thread_local! {
    /// Test only: K override for the sweep.
    static K_OVERRIDE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

fn l0_overlap_ratio_milli() -> u64 {
    #[cfg(test)]
    if let Some(k) = K_OVERRIDE.with(|c| c.get()) {
        return k;
    }
    L0_OVERLAP_RATIO_MILLI
}

/// Test only: run `f` with K = `k_milli` / 1000.
#[cfg(test)]
pub(crate) fn with_k<R>(k_milli: u64, f: impl FnOnce() -> R) -> R {
    K_OVERRIDE.with(|c| c.set(Some(k_milli)));
    let r = f();
    K_OVERRIDE.with(|c| c.set(None));
    r
}

#[cfg(test)]
thread_local! {
    /// Test only: plan with the phase B-D selector (for before/after sims).
    static V1_SELECTOR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn v1() -> bool {
    V1_SELECTOR.with(|c| c.get())
}

#[cfg(not(test))]
const fn v1() -> bool {
    false
}

/// Test only: run `f` with the phase B-D levelled selector.
#[cfg(test)]
pub(crate) fn with_v1_selector<R>(f: impl FnOnce() -> R) -> R {
    V1_SELECTOR.with(|c| c.set(true));
    let r = f();
    V1_SELECTOR.with(|c| c.set(false));
    r
}

impl LevelShape {
    pub fn of(manifest: &Manifest, policy: &CompactionPolicy) -> Self {
        let cap = policy.max_merged_segment_bytes;
        let s_cap = if cap == 0 { u64::MAX / 4 } else { cap };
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
            .unwrap_or_else(|| s_cap.saturating_mul(t as u64 + 2));
        // Phase E: T is clamped to >= 4, so with a small scratch share
        // (prod: 5.0 GB per job, 5 GiB cap) (T + 2) x S_cap exceeds the job
        // bound and no segment with any overlap below could ever be pushed
        // down. Size the segments of the levels to the job instead.
        let s_target = if v1() {
            s_cap
        } else {
            s_cap.min(job_max / (t as u64 + 2)).max(1)
        };
        Self {
            t,
            s_target,
            job_max,
            k_milli: l0_overlap_ratio_milli(),
        }
    }

    /// Capacity of level `i >= 1`: S x T^i (static levels: level 1 holds
    /// T segments, each deeper level T times more). Phase E: level 1 is
    /// also capped at `job_max x K / (K + 1)`, so a full L1 still leaves
    /// room for an L0 batch of at least 1/K of it in one job.
    pub fn capacity(&self, level: u8) -> u64 {
        let mut c = self.s_target;
        for _ in 0..level {
            c = c.saturating_mul(self.t as u64);
        }
        if level == 1 && !v1() {
            let room = (self.job_max as u128 * self.k_milli as u128 / (self.k_milli as u128 + 1000))
                as u64;
            c = c.min(room);
        }
        c
    }

    /// Largest output of an L0 -> L0 merge: what fits beside a full L1 in
    /// one L0 -> L1 job (at least one segment S).
    pub fn l0_merge_max(&self) -> u64 {
        self.job_max
            .saturating_sub(self.capacity(1))
            .max(self.s_target)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Placed<'a> {
    pub(crate) entry: &'a ManifestEntry,
    pub(crate) tag: &'a kosha_core::layout::LevelTag,
    pub(crate) bytes: u64,
}

pub(crate) fn overlapping<'a>(level: &[Placed<'a>], lo: &[u8], hi: &[u8]) -> Vec<Placed<'a>> {
    level
        .iter()
        .filter(|p| p.tag.overlaps_range(lo, hi))
        .cloned()
        .collect()
}

pub(crate) fn union_range(parts: &[Placed<'_>]) -> (Vec<u8>, Vec<u8>) {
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

pub(crate) fn merge_plan(
    inputs: Vec<ManifestEntry>,
    epoch: u32,
    level: u8,
    s_target: u64,
) -> MergePlan {
    MergePlan {
        inputs,
        layout: Some(PlanLayout {
            kind: PlanKind::Merge,
            epoch,
            target_level: level,
            target_bytes: s_target,
            bulk: None,
        }),
    }
}

/// Levelled selection for a clustered namespace (design §4.2), tiered
/// mode only, in priority order:
///
/// 1. a tombstone-heavy current-epoch segment is rewritten alone at its
///    level (its range only shrinks, so its level stays non-overlapping);
/// 2. **level 0**, once it holds `trigger_mergeable_segments`:
///    a. **L0 -> L1**: the oldest L0 segments (up to
///    `max_segments_per_merge`) plus every L1 segment overlapping their
///    union, dropping the newest L0 inputs until the job fits `job_max`
///    — but only when those L0 bytes are at least 1/K ([`L0_OVERLAP_RATIO_MILLI`])
///    of the L1 bytes rewritten (or nothing overlaps);
///    b. otherwise **L0 -> L0** (phase E): main's tiered rule over level 0
///    ([`l0_tier`]), outputs up to [`LevelShape::l0_merge_max`]; so a
///    key spread over every flush no longer rewrites all of L1 per
///    `max_segments_per_merge` flushes;
///    c. no tiered merge possible: the L0 -> L1 job of (a) anyway, unless
///    L1 is over capacity or no L0 segment fits beside its overlap; then
///    L1 is pushed down by (3) until the oldest L0 segment fits;
/// 3. **level i over capacity** (S x T^i, level 1 also <= job_max x K/(K+1)):
///    the segment of level i with the least overlap (bytes) in level i+1
///    per own byte, plus that overlap; segments with no overlap move down
///    without a rewrite (one plan moves every such segment needed to bring
///    the level under capacity);
/// 4. **rewrite** of legacy segments (written unclustered or under another
///    epoch), oldest first, within `rewrite_budget` and `job_max`. A
///    namespace with no current-epoch segment, rewritten whole in one job,
///    goes straight to level 1; otherwise outputs enter level 0;
/// 5. **never stall** (phase E): level 0 due and nothing above fits:
///    L0 -> L0 under main's tiered rule within `job_max` and the segment cap.
///
/// A job into a level >= 1 always takes every overlapping lower segment and
/// never consumes part of a segment; a lower segment that is not a
/// candidate (not local) blocks the job rather than being skipped. Every
/// non-candidate is also never an input.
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
    if policy.layout.mode == LayoutMode::Bulk {
        return crate::layout_bulk::select_bulk(manifest, opts, candidates, segment_bytes);
    }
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

    // 2. Level 0.
    let l0: Vec<Placed<'_>> = levels.get(&0).cloned().unwrap_or_default();
    let empty = Vec::new();
    let l1 = levels.get(&1).unwrap_or(&empty);
    let l0_due = l0.len() >= policy.trigger_mergeable_segments.max(2);
    if l0_due {
        let batch = (!blocked.contains(&0))
            .then(|| l0_to_l1_batch(&l0, l1, &shape, policy.max_segments_per_merge))
            .flatten();
        if v1() {
            if let Some(b) = batch {
                return Some(b.plan(spec.epoch, shape.s_target));
            }
        } else {
            let l1_bytes: u64 = l1.iter().map(|p| p.bytes).sum();
            match batch {
                // Cheap enough: the L1 it rewrites is at most K x the new
                // data it absorbs (or nothing overlaps).
                Some(b)
                    if b.lower_bytes == 0
                        || b.upper_bytes as u128 * shape.k_milli as u128
                            >= b.lower_bytes as u128 * 1000 =>
                {
                    return Some(b.plan(spec.epoch, shape.s_target));
                }
                batch => {
                    // Too little new data for the L1 it would rewrite:
                    // merge L0 with itself first (main's tiered rule).
                    if let Some(p) = l0_tier(manifest, opts, &l0, shape.l0_merge_max(), spec.epoch)
                    {
                        return Some(p);
                    }
                    match batch {
                        Some(b) if l1_bytes <= shape.capacity(1) => {
                            return Some(b.plan(spec.epoch, shape.s_target));
                        }
                        // L1 over capacity: step 3 pushes it down.
                        Some(_) => {}
                        // Not even the oldest L0 segment fits beside its L1
                        // overlap (or is itself over job_max): make room
                        // below it, or move it when nothing overlaps.
                        None => {
                            if let Some(p) =
                                push_down(&levels, &blocked, 0, &l0[..1], &shape, spec.epoch)
                            {
                                return Some(p);
                            }
                        }
                    }
                }
            }
        }
        // v1: the L1 overlap does not fit beside even one L0 segment:
        // push L1 down first (below) and come back.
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
                    bulk: None,
                }),
            });
        }
        if let Some(inputs) = least_overlap_fit(segs, next, shape.job_max) {
            return Some(merge_plan(inputs, spec.epoch, level + 1, shape.s_target));
        }
        // Phase E: no segment fits beside its overlap below (wide segments,
        // or the level below at capacity but not over it): make room below.
        if !v1() {
            if let Some(p) = push_down(&levels, &blocked, level, segs, &shape, spec.epoch) {
                return Some(p);
            }
        }
    }

    // 4. Rewrite legacy segments into the current layout (throttled).
    if let Some(p) = legacy_rewrite(policy, &shape, &legacy, &levels, spec.epoch) {
        return Some(p);
    }

    // 5. Never stall (phase E): level 0 is due but no levelled job fits the
    // job bound (L1 cannot be pushed down, or level 0 blocked from L1):
    // merge level 0 with itself under main's tiered rule, bounded by the
    // job and the segment cap. Level 0 then grows like main's tiers
    // instead of by one segment per flush.
    if l0_due && !v1() {
        return l0_tier(
            manifest,
            opts,
            &l0,
            shape.job_max.min(policy.max_merged_segment_bytes.max(1)),
            spec.epoch,
        );
    }
    None
}

/// Of `upper` (one level), the segment with the least overlap in `next`
/// per own byte (RocksDB kMinOverlappingRatio) whose job fits `job_max`:
/// that segment and its overlap.
fn least_overlap_fit(
    upper: &[Placed<'_>],
    next: &[Placed<'_>],
    job_max: u64,
) -> Option<Vec<ManifestEntry>> {
    let mut best: Option<(u128, Vec<ManifestEntry>)> = None;
    for p in upper {
        let lower = overlapping(next, &p.tag.lo, &p.tag.hi);
        let lower_bytes: u64 = lower.iter().map(|q| q.bytes).sum();
        if p.bytes.saturating_add(lower_bytes) > job_max {
            continue;
        }
        let ratio = (lower_bytes as u128) * 1_000_000 / (p.bytes.max(1) as u128);
        if best.as_ref().is_none_or(|(r, _)| ratio < *r) {
            let mut inputs = vec![p.entry.clone()];
            inputs.extend(lower.iter().map(|q| q.entry.clone()));
            best = Some((ratio, inputs));
        }
    }
    best.map(|(_, inputs)| inputs)
}

/// Phase E: a plan that pushes one of `upper` (segments of `level`) one
/// level down, or, when none can go, makes room for it below first. In
/// order: a segment with no overlap in `level + 1` moves down (whatever its
/// size: a move reads and writes nothing); else the least-overlap segment
/// whose job fits `job_max` merges down; else the segment with the fewest
/// overlapping bytes below has its overlap pushed down by the same rule one
/// level deeper. The recursion ends at the deepest level, whose segments
/// overlap nothing below and so always move. So a level that must shrink,
/// or an L0 segment that must reach L1, always yields a plan (unless a
/// non-local segment blocks the levels involved), and every plan moves
/// bytes strictly deeper.
fn push_down(
    levels: &std::collections::BTreeMap<u8, Vec<Placed<'_>>>,
    blocked: &std::collections::BTreeSet<u8>,
    level: u8,
    upper: &[Placed<'_>],
    shape: &LevelShape,
    epoch: u32,
) -> Option<MergePlan> {
    if upper.is_empty() || blocked.contains(&level) || blocked.contains(&(level + 1)) {
        return None;
    }
    let empty = Vec::new();
    let next = levels.get(&(level + 1)).unwrap_or(&empty);
    if let Some(p) = upper
        .iter()
        .find(|p| overlapping(next, &p.tag.lo, &p.tag.hi).is_empty())
    {
        return Some(MergePlan {
            inputs: vec![p.entry.clone()],
            layout: Some(PlanLayout {
                kind: PlanKind::Move,
                epoch,
                target_level: level + 1,
                target_bytes: shape.s_target,
                bulk: None,
            }),
        });
    }
    if let Some(inputs) = least_overlap_fit(upper, next, shape.job_max) {
        return Some(merge_plan(inputs, epoch, level + 1, shape.s_target));
    }
    let q = upper.iter().min_by_key(|p| {
        let lower: u64 = overlapping(next, &p.tag.lo, &p.tag.hi)
            .iter()
            .map(|x| x.bytes)
            .sum();
        (lower, p.bytes)
    })?;
    let lower = overlapping(next, &q.tag.lo, &q.tag.hi);
    push_down(levels, blocked, level + 1, &lower, shape, epoch)
}

/// The oldest L0 segments (up to `max_per_merge`) plus every L1 segment
/// overlapping their union, dropping the newest L0 inputs until the job
/// fits `job_max`. `None` when not even one L0 segment fits beside its
/// overlap.
struct L0Batch {
    inputs: Vec<ManifestEntry>,
    upper_bytes: u64,
    lower_bytes: u64,
}

impl L0Batch {
    fn plan(self, epoch: u32, s_target: u64) -> MergePlan {
        if self.inputs.len() == 1 {
            // One L0 run overlapping nothing in L1: relabel.
            return MergePlan {
                inputs: self.inputs,
                layout: Some(PlanLayout {
                    kind: PlanKind::Move,
                    epoch,
                    target_level: 1,
                    target_bytes: s_target,
                    bulk: None,
                }),
            };
        }
        merge_plan(self.inputs, epoch, 1, s_target)
    }
}

fn l0_to_l1_batch(
    l0: &[Placed<'_>],
    l1: &[Placed<'_>],
    shape: &LevelShape,
    max_per_merge: usize,
) -> Option<L0Batch> {
    let mut take = l0.len().min(max_per_merge.max(2));
    while take >= 1 {
        let chosen = &l0[..take];
        let (lo, hi) = union_range(chosen);
        let lower = overlapping(l1, &lo, &hi);
        let upper_bytes: u64 = chosen.iter().map(|p| p.bytes).sum();
        let lower_bytes: u64 = lower.iter().map(|p| p.bytes).sum();
        if upper_bytes.saturating_add(lower_bytes) <= shape.job_max {
            return Some(L0Batch {
                inputs: chosen
                    .iter()
                    .chain(&lower)
                    .map(|p| p.entry.clone())
                    .collect(),
                upper_bytes,
                lower_bytes,
            });
        }
        take -= 1;
    }
    None
}

/// Phase E: an L0 -> L0 merge chosen by main's tiered rule
/// ([`crate::compaction::select_unbucketed_inputs`]: smallest first, under
/// the doc ceiling, up to `max_segments_per_merge`, total under
/// `max_bytes`), once at least `trigger_mergeable_segments` L0 segments are
/// mergeable. The output is sorted and stays in level 0 with the union key
/// range (one output: `max_bytes` bounds the inputs). Level 0 may overlap,
/// so no other segment has to join.
pub(crate) fn l0_tier(
    manifest: &Manifest,
    opts: &CompactOptions,
    l0: &[Placed<'_>],
    max_bytes: u64,
    epoch: u32,
) -> Option<MergePlan> {
    let policy = &opts.policy;
    let mergeable = l0
        .iter()
        .filter(|p| crate::compaction::mergeable_by_docs(p.entry, policy) && p.bytes < max_bytes)
        .count();
    if mergeable < policy.trigger_mergeable_segments.max(2) {
        return None;
    }
    let tier = CompactOptions::tiered(CompactionPolicy {
        max_merged_segment_bytes: max_bytes.max(1),
        // Tombstone-heavy segments were step 1's.
        tombstone_ratio_bp: None,
        ..policy.clone()
    });
    let sizes: std::collections::HashMap<&SegmentId, u64> =
        l0.iter().map(|p| (&p.entry.segment_id, p.bytes)).collect();
    let candidates: Vec<ManifestEntry> = l0.iter().map(|p| p.entry.clone()).collect();
    let plan = crate::compaction::select_unbucketed_inputs(
        manifest,
        &tier,
        candidates,
        &mut |id: &SegmentId| sizes.get(id).copied(),
    )?;
    (plan.inputs.len() >= 2).then(|| merge_plan(plan.inputs, epoch, 0, max_bytes))
}

/// Step 4 of [`select_levelled`]: legacy segments (written unclustered or
/// under another epoch), oldest first, within `rewrite_budget` and
/// `job_max`.
fn legacy_rewrite(
    policy: &CompactionPolicy,
    shape: &LevelShape,
    legacy: &[(&ManifestEntry, Option<u64>)],
    levels: &std::collections::BTreeMap<u8, Vec<Placed<'_>>>,
    epoch: u32,
) -> Option<MergePlan> {
    let budget = policy.layout.rewrite_budget.unwrap_or(u64::MAX);
    if budget == 0 || legacy.is_empty() {
        return None;
    }
    let mut total = 0u64;
    let mut inputs = Vec::new();
    for (e, bytes) in legacy {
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
    Some(merge_plan(inputs, epoch, level, shape.s_target))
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
    /// Phase F: what a bulk-mode plan is and why it was planned (log line,
    /// metrics, output placement). `None` for every other selector.
    pub bulk: Option<crate::layout_bulk::BulkJob>,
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
        /// Phase F bulk sort-once: cold period (s) and θ (bytes).
        Bulk {
            cold_s: f64,
            theta: u64,
        },
    }

    pub struct Outcome {
        pub wa: f64,
        pub segments: usize,
        pub opens: f64,
        pub levels: usize,
        /// Rewriting jobs (merges) and trivial moves planned.
        pub jobs: u64,
        pub moves: u64,
        /// Bytes read and written by the merges; bytes flushed.
        pub read_bytes: u64,
        pub written_bytes: u64,
        pub ingested_bytes: u64,
        /// Most L0 segments left after compaction settled on a flush, and
        /// at the end.
        pub max_l0: usize,
        pub final_l0: usize,
        /// Largest single job's input bytes.
        pub max_job_bytes: u64,
        /// With `timing`: seconds from the last flush until compaction
        /// settled.
        pub settle_s: f64,
        /// GB read per target level.
        pub by_level: Vec<(u8, f64)>,
        /// Most segments right after a flush (every segment a search opens
        /// while ingest runs).
        pub peak_segments: usize,
    }

    /// One simulated namespace. Sizes in bytes; a flush holds
    /// `flush_docs` keys of `doc_bytes` each.
    #[derive(Clone, Debug)]
    pub struct SimCfg {
        pub policy: Policy,
        pub flushes: u64,
        pub flush_docs: u64,
        pub doc_bytes: u64,
        pub cap: u64,
        pub max_mergeable_docs: u32,
        pub max_segments_per_merge: usize,
        pub trigger: usize,
        /// `None` = unknown scratch (job_max = (T + 2) S); `Levelled(0)`
        /// derives T from it.
        pub scratch: Option<u64>,
        pub concurrency: usize,
        pub correlated: bool,
        /// Plan with the phase B-D selector.
        pub v1: bool,
        /// `Some((seconds between flushes, merge bytes per second))`: one
        /// compactor runs jobs back to back while flushes arrive (a job's
        /// inputs are planned at its start). `None`: compaction settles
        /// after every flush.
        pub timing: Option<(f64, f64)>,
        /// Phase G: `BulkPolicy::streamed_job_bytes` (inputs streamed,
        /// outputs uploaded before the publish). `None`: hydrated (P1).
        pub streamed: Option<u64>,
    }

    impl SimCfg {
        /// The design model's stream: flush = F keys of 1 byte, S = 5 flushes.
        pub fn model(policy: Policy, flushes: u64, correlated: bool) -> Self {
            Self {
                policy,
                flushes,
                flush_docs: F,
                doc_bytes: 1,
                cap: 5 * F,
                max_mergeable_docs: 0,
                max_segments_per_merge: 32,
                trigger: 8,
                scratch: None,
                concurrency: 1,
                correlated,
                v1: false,
                timing: None,
                streamed: None,
            }
        }

        /// The 1M-doc tester run of `diag-layout-convergence.md` (prod-shaped
        /// variant): ~5.3 MB flushes of 1K docs, 256 MiB cap, 50K mergeable
        /// docs, 4 GiB indexer cache, 1 job, key spread over every flush.
        /// `scale` divides the docs per flush (bytes per flush unchanged).
        pub fn tester_1m(policy: Policy, scale: u64) -> Self {
            Self {
                policy,
                flushes: 1000,
                flush_docs: 1000 / scale,
                doc_bytes: 5300 * scale,
                cap: 256 << 20,
                max_mergeable_docs: (50_000 / scale) as u32,
                max_segments_per_merge: 32,
                trigger: 8,
                scratch: Some(4 << 30),
                concurrency: 1,
                correlated: false,
                v1: false,
                // MEASURED (diag): ~9.1 flushes/s, ~43 MB/s per job.
                timing: Some((1.0 / 9.1, 43e6)),
                streamed: None,
            }
        }

        /// Prod indexer limits (`deployment-indexer-patch.yaml`): 20 GB
        /// scratch, 2 jobs, 128 per merge, 5 GiB cap; 30 s flushes of ~2K
        /// rows x 8 KB (~50 MB, diag ARITH), key spread over every flush.
        pub fn prod(policy: Policy, flushes: u64) -> Self {
            Self {
                policy,
                flushes,
                flush_docs: 200,
                doc_bytes: 250_000,
                cap: 5 << 30,
                max_mergeable_docs: 0,
                max_segments_per_merge: 128,
                trigger: 8,
                scratch: Some(20_000_000_000),
                concurrency: 2,
                correlated: false,
                v1: false,
                // 30 s flushes; prod merge rate unmeasured: the laptop's.
                timing: Some((30.0, 43e6)),
                streamed: None,
            }
        }

        /// [`Self::prod`] with the phase G streamed job bound of the
        /// default 24 h orphan grace (1.86 TB).
        pub fn prod_streamed(policy: Policy, flushes: u64) -> Self {
            Self {
                streamed: Some(crate::stream_merge::streamed_job_bytes(
                    std::time::Duration::from_secs(24 * 3600),
                )),
                ..Self::prod(policy, flushes)
            }
        }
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
        simulate(&SimCfg::model(policy, flushes, correlated))
    }

    pub fn simulate(cfg: &SimCfg) -> Outcome {
        if cfg.v1 {
            with_v1_selector(|| simulate_inner(cfg))
        } else {
            simulate_inner(cfg)
        }
    }

    #[derive(Default)]
    struct Stats {
        jobs: u64,
        moves: u64,
        docs_merged: u64,
        max_job: u64,
        /// Bytes read per target level (0 = L0 -> L0, 1 = L0 -> L1, ...).
        by_level: std::collections::BTreeMap<u8, u64>,
    }

    struct World {
        m: Manifest,
        keys: HashMap<SegmentId, Vec<u64>>,
        next_id: u64,
        bpd: u64,
        stats: Stats,
    }

    impl World {
        fn new_seg(&mut self, ks: Vec<u64>, level: Option<u8>, arrival: Option<[u64; 2]>) {
            self.next_id += 1;
            let id = SegmentId(format!("s{:08}", self.next_id));
            let mut e = ManifestEntry::new(id.clone(), ks.len() as u32);
            e.size_bytes = Some(ks.len() as u64 * self.bpd);
            e.arrival = arrival;
            e.level = level.map(|l| tag(0, l, &ks));
            self.m.segments.push(e);
            self.keys.insert(id, ks);
        }

        fn l0(&self) -> usize {
            self.m
                .segments
                .iter()
                .filter(|e| e.level.as_ref().is_some_and(|t| t.level == 0))
                .count()
        }

        fn plan(&self, opts: &CompactOptions) -> Option<MergePlan> {
            let sizes: HashMap<&SegmentId, u64> = self
                .m
                .segments
                .iter()
                .map(|e| (&e.segment_id, e.size_bytes.unwrap()))
                .collect();
            crate::compaction::plan_merge_group(&self.m, opts, |id| sizes.get(id).copied())
        }

        /// Apply `plan`; returns the bytes it read.
        fn apply(&mut self, plan: &MergePlan) -> u64 {
            let ids: Vec<SegmentId> = plan.input_ids();
            self.m.version += 1;
            match plan
                .layout
                .as_ref()
                .filter(|l| l.kind != PlanKind::Arrival)
                .map(|l| (l.kind, l.target_level, l.target_bytes))
            {
                Some((PlanKind::Move, level, _)) => {
                    self.stats.moves += 1;
                    for e in self
                        .m
                        .segments
                        .iter_mut()
                        .filter(|e| ids.contains(&e.segment_id))
                    {
                        e.level.as_mut().unwrap().level = level;
                    }
                    0
                }
                other => {
                    self.stats.jobs += 1;
                    let arrival = merged_arrival(&plan.inputs);
                    let mut all: Vec<u64> = ids
                        .iter()
                        .flat_map(|id| self.keys.remove(id).unwrap())
                        .collect();
                    self.m.segments.retain(|e| !ids.contains(&e.segment_id));
                    let bytes = all.len() as u64 * self.bpd;
                    self.stats.docs_merged += all.len() as u64;
                    self.stats.max_job = self.stats.max_job.max(bytes);
                    if let Some((_, level, _)) = other {
                        *self.stats.by_level.entry(level).or_default() += bytes;
                    }
                    all.sort_unstable();
                    match other {
                        Some((_, level, target)) => {
                            let per = (target / self.bpd).max(1) as usize;
                            for chunk in all.chunks(per) {
                                self.new_seg(chunk.to_vec(), Some(level), arrival);
                            }
                        }
                        // Input order; only min/max matter here.
                        None => self.new_seg(all, None, arrival),
                    }
                    bytes
                }
            }
        }
    }

    fn simulate_inner(cfg: &SimCfg) -> Outcome {
        let policy = cfg.policy;
        let (flushes, correlated, fd) = (cfg.flushes, cfg.correlated, cfg.flush_docs);
        let mut p = CompactionPolicy {
            max_mergeable_docs: cfg.max_mergeable_docs,
            max_segments_per_merge: cfg.max_segments_per_merge,
            min_mergeable_segments: 2,
            trigger_mergeable_segments: cfg.trigger,
            max_merged_segment_bytes: cfg.cap,
            tombstone_ratio_bp: None,
            layout: LayoutPolicy::off(),
        };
        let mut w = World {
            m: Manifest::default(),
            keys: HashMap::new(),
            next_id: 0,
            bpd: cfg.doc_bytes,
            stats: Stats::default(),
        };
        let bulk = match policy {
            Policy::Bulk { cold_s, theta } => Some((cold_s, theta)),
            _ => None,
        };
        if policy != Policy::Today {
            p.layout = if bulk.is_some() {
                LayoutPolicy::bulk_on()
            } else {
                LayoutPolicy::on()
            };
            p.layout.scratch_bytes = cfg.scratch;
            p.layout.concurrency = cfg.concurrency;
            if let Some((_, theta)) = bulk {
                p.layout.bulk.size_trigger_bytes = theta;
                p.layout.bulk.streamed_job_bytes = cfg.streamed;
            }
        }
        let size_ratio = match policy {
            Policy::Levelled(t) => Some((t > 0).then_some(t)),
            Policy::Bulk { .. } => Some(None),
            _ => None,
        };
        if let Some(size_ratio) = size_ratio {
            w.m.schema = Some(kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    key: vec!["k".into()],
                    size_ratio,
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        let mut opts = CompactOptions::tiered(p);
        // Bulk: (arrival version, time) of every flush, for the cold
        // trigger: versions below the returned one flushed >= cold_s ago.
        let mut flush_log: Vec<(u64, f64)> = Vec::new();
        let cold_before = |log: &[(u64, f64)], clock: f64| -> Option<u64> {
            let (cold_s, _) = bulk?;
            log.iter()
                .take_while(|(_, t)| *t <= clock - cold_s)
                .last()
                .map(|(v, _)| v + 1)
        };
        let mut peak_segments = 0usize;
        let mut rng = Rng(0x2545_F491_4F6C_DD1D);
        let mut max_l0 = 0;
        let mut clock = 0.0f64;
        let mut last_flush = 0.0f64;
        for f in 0..flushes {
            if let Some((dt, rate)) = cfg.timing {
                // One compactor: jobs start back to back until this flush.
                let due = f as f64 * dt;
                while clock <= due {
                    opts.policy.layout.bulk.cold_before_version = cold_before(&flush_log, clock);
                    let Some(plan) = w.plan(&opts) else {
                        break;
                    };
                    clock += w.apply(&plan) as f64 / rate;
                }
                clock = clock.max(due);
                last_flush = due;
            }
            let mut ks: Vec<u64> = (0..fd)
                .map(|i| if correlated { f * fd + i } else { rng.next() })
                .collect();
            ks.sort_unstable();
            w.m.version += 1;
            let level = matches!(policy, Policy::Levelled(_) | Policy::Bulk { .. }).then_some(0);
            let v = w.m.version;
            w.new_seg(ks, level, Some([v, v]));
            flush_log.push((v, f as f64 * cfg.timing.map_or(0.0, |t| t.0)));
            max_l0 = max_l0.max(w.l0());
            peak_segments = peak_segments.max(w.m.segments.len());
            if cfg.timing.is_none() {
                for _ in 0..1000 {
                    let Some(plan) = w.plan(&opts) else {
                        break;
                    };
                    w.apply(&plan);
                }
                max_l0 = max_l0.max(w.l0());
            }
        }
        // Settle (bulk: the cold trigger fires cold_s after the last flush).
        for _ in 0..100_000 {
            opts.policy.layout.bulk.cold_before_version = cold_before(&flush_log, clock);
            let mut plan = w.plan(&opts);
            if let (None, Some((cold_s, _))) = (&plan, bulk) {
                if clock < last_flush + cold_s {
                    clock = last_flush + cold_s;
                    opts.policy.layout.bulk.cold_before_version = cold_before(&flush_log, clock);
                    plan = w.plan(&opts);
                }
            }
            let Some(plan) = plan else {
                break;
            };
            let bytes = w.apply(&plan);
            if let Some((_, rate)) = cfg.timing {
                clock += bytes as f64 / rate;
            }
        }
        // Point-filter opens: segments whose [min, max] holds the key.
        let mut opens = 0u64;
        let probes = 200;
        for i in 0..probes {
            let k = if correlated {
                (rng.next() % (flushes * fd)).max(i)
            } else {
                rng.next()
            };
            opens += w
                .keys
                .values()
                .filter(|ks| ks[0] <= k && k <= ks[ks.len() - 1])
                .count() as u64;
        }
        let levels =
            w.m.segments
                .iter()
                .filter_map(|e| e.level.as_ref().map(|t| t.level))
                .collect::<std::collections::BTreeSet<_>>()
                .len();
        let ingested = flushes * fd;
        let written = w.stats.docs_merged;
        Outcome {
            wa: (ingested + written) as f64 / ingested as f64,
            segments: w.m.segments.len(),
            opens: opens as f64 / probes as f64,
            levels,
            jobs: w.stats.jobs,
            moves: w.stats.moves,
            read_bytes: written * cfg.doc_bytes,
            written_bytes: written * cfg.doc_bytes,
            ingested_bytes: ingested * cfg.doc_bytes,
            max_l0,
            final_l0: w.l0(),
            max_job_bytes: w.stats.max_job,
            settle_s: (clock - last_flush).max(0.0),
            by_level: w
                .stats
                .by_level
                .iter()
                .map(|(l, b)| (*l, *b as f64 / 1e9))
                .collect(),
            peak_segments,
        }
    }

    pub fn report(name: &str, o: &Outcome) {
        let gb = |b: u64| b as f64 / 1e9;
        println!(
            "{name}: jobs {} moves {} read {:.1} GB written {:.1} GB (ingested {:.1} GB) \
             WA {:.2} largest job {:.2} GB; segments {} levels {} L0 max {} end {}; \
             point opens {:.1}; merge time at 43 MB/s {:.0} s, settle after last flush {:.0} s; \
             peak segments {}; GB read by target level {:?}",
            o.jobs,
            o.moves,
            gb(o.read_bytes),
            gb(o.written_bytes),
            gb(o.ingested_bytes),
            o.wa,
            gb(o.max_job_bytes),
            o.segments,
            o.levels,
            o.max_l0,
            o.final_l0,
            o.opens,
            o.read_bytes as f64 / 43e6,
            o.settle_s,
            o.peak_segments,
            o.by_level,
        );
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

    /// Phase E (a): a key whose values spread over every flush (each flush
    /// spans the whole key range), the 1M-doc tester shape at 1/10 the
    /// docs per flush (same bytes). The phase B-D selector rewrote all of
    /// L1 for every 32 flushes; now level 0 merges with itself first.
    ///
    /// Not a proof, a regression guard on one stream. The model bound
    /// (ARITH, per flushed byte): 1 (flush) + log_b(L1 / (K F)) (L0 tiers,
    /// fan-in b = trigger) + (1 + K) (L0 -> L1) + sum over each deeper
    /// level i of (T_eff(i) + 1), T_eff(i) = cap(i + 1) / cap(i) (one push
    /// rewrites ~T_eff lower bytes per upper byte once level i + 1 is full).
    /// Here L2 is nearly empty at the end, so the per-level terms barely
    /// apply; at prod scale they do (prod sim: WA 12, see the handoff).
    #[test]
    fn spread_key_write_amplification_regression_guard() {
        let cfg = SimCfg::tester_1m(Policy::Levelled(0), 10);
        let new = simulate(&cfg);
        let old = simulate(&SimCfg {
            v1: true,
            ..cfg.clone()
        });
        let today = simulate(&SimCfg::tester_1m(Policy::Today, 10));
        report("today (tiered)", &today);
        report("levelled v1", &old);
        report("levelled phase E", &new);
        let job_max = (4u64 << 30) / 2;
        assert!(new.max_job_bytes <= job_max);
        // Model bound with the shape of this run.
        let m = Manifest {
            schema: Some(kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    key: vec!["k".into()],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut p = CompactionPolicy {
            max_merged_segment_bytes: cfg.cap,
            trigger_mergeable_segments: cfg.trigger,
            ..CompactionPolicy::default()
        };
        p.layout.scratch_bytes = cfg.scratch;
        p.layout.concurrency = cfg.concurrency;
        let shape = LevelShape::of(&m, &p);
        let k = shape.k_milli as f64 / 1000.0;
        let flush = (cfg.flush_docs * cfg.doc_bytes) as f64;
        let tiers =
            (shape.capacity(1) as f64 / (k * flush)).ln().max(0.0) / (cfg.trigger as f64).ln();
        let mut bound = 1.0 + tiers + 1.0 + k;
        let deepest = new.levels.saturating_sub(1); // levels counts L0
        for i in 1..deepest {
            let t_eff = shape.capacity(i as u8 + 1) as f64 / shape.capacity(i as u8) as f64;
            bound += t_eff + 1.0;
        }
        println!(
            "model bound {bound:.2} (K {k:.2}, tiers {tiers:.2}, levels {deepest}); measured WA {:.2}",
            new.wa
        );
        assert!(new.wa <= bound, "WA {} > model bound {bound}", new.wa);
        assert!(
            new.written_bytes * 3 < old.written_bytes,
            "phase E wrote {} vs v1 {}",
            new.written_bytes,
            old.written_bytes
        );
        assert!(new.final_l0 < 8, "level 0 settles below the trigger");
    }

    /// Phase E never-stall property: random level states at prod limits
    /// (20 GB scratch, 1/2/4 jobs -> job_max 10/5/2.5 GB, 5 GiB cap; levels
    /// 1-3 of key-partitioned segments of 25 MB - 7 GB, some over job_max;
    /// 0-30 L0 segments over the full range or part of it; flushes frozen
    /// or mergeable). Planning and applying until no plan is left must
    /// terminate, never run a merge over job_max (moves read nothing), and
    /// end with level 0 under the trigger and every level within capacity:
    /// whenever `needs_compaction` holds, a plan exists and the sequence
    /// makes progress.
    #[test]
    fn random_level_states_at_prod_limits_always_settle() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let bpd = 25_000_000u64;
        let (mut cases, mut plans_max) = (0, 0);
        for _case in 0..200 {
            let conc = [1usize, 2, 4][(rng.next() % 3) as usize];
            let frozen = rng.next().is_multiple_of(2);
            let mut layout = LayoutPolicy::on();
            layout.scratch_bytes = Some(20_000_000_000);
            layout.concurrency = conc;
            let policy = CompactionPolicy {
                max_mergeable_docs: if frozen { 1 } else { 0 },
                max_segments_per_merge: 128,
                min_mergeable_segments: 2,
                trigger_mergeable_segments: 8,
                max_merged_segment_bytes: 5 << 30,
                tombstone_ratio_bp: None,
                layout,
            };
            let opts = CompactOptions::tiered(policy.clone());
            let mut w = World {
                m: Manifest::default(),
                keys: HashMap::new(),
                next_id: 0,
                bpd,
                stats: Stats::default(),
            };
            w.m.schema = Some(kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    key: vec!["k".into()],
                    ..Default::default()
                }),
                ..Default::default()
            });
            let shape = LevelShape::of(&w.m, &policy);
            let seg_keys = |rng: &mut Rng, lo: u64, hi: u64| {
                let bytes = 25_000_000 + rng.next() % 7_000_000_000;
                let n = (bytes / bpd).max(1);
                let mut ks: Vec<u64> = (0..n).map(|_| lo + rng.next() % (hi - lo)).collect();
                ks.sort_unstable();
                ks
            };
            for level in 1..=(rng.next() % 4) as u8 {
                let n = rng.next() % 12;
                let mut cuts: Vec<u64> = (0..n.saturating_sub(1)).map(|_| rng.next()).collect();
                cuts.sort_unstable();
                cuts.dedup();
                let mut bounds = vec![0u64];
                bounds.extend(cuts);
                bounds.push(u64::MAX);
                for pair in bounds.windows(2).take(n as usize) {
                    if pair[1] > pair[0] + 1 {
                        let ks = seg_keys(&mut rng, pair[0], pair[1]);
                        w.new_seg(ks, Some(level), None);
                    }
                }
            }
            for _ in 0..rng.next() % 31 {
                let (lo, hi) = if rng.next().is_multiple_of(2) {
                    (0, u64::MAX)
                } else {
                    let a = rng.next() / 2;
                    (a, a + rng.next() / 2 + 2)
                };
                let ks = seg_keys(&mut rng, lo, hi);
                w.m.version += 1;
                let v = w.m.version;
                w.new_seg(ks, Some(0), Some([v, v]));
            }
            let mut plans = 0;
            while let Some(plan) = w.plan(&opts) {
                let read = w.apply(&plan);
                assert!(
                    read <= shape.job_max,
                    "job of {read} over {}",
                    shape.job_max
                );
                plans += 1;
                assert!(plans < 20_000, "no end: {plans} plans");
            }
            assert!(!crate::compaction::needs_compaction(&w.m, &policy));
            assert!(
                w.l0() < 8,
                "stalled with {} L0 (conc {conc}, frozen {frozen})",
                w.l0()
            );
            let mut by_level: std::collections::BTreeMap<u8, u64> = Default::default();
            for e in &w.m.segments {
                let l = e.level.as_ref().unwrap().level;
                *by_level.entry(l).or_default() += e.size_bytes.unwrap();
            }
            for (l, b) in by_level.into_iter().filter(|(l, _)| *l >= 1) {
                assert!(
                    b <= shape.capacity(l),
                    "level {l} holds {b} > {}",
                    shape.capacity(l)
                );
            }
            cases += 1;
            plans_max = plans_max.max(plans);
        }
        println!("{cases} random states settled; most plans {plans_max}");
    }

    /// K sweep on the 1M tester stream (full scale, release only):
    /// `cargo test --release -p kosha-write --lib k_sweep -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement; run in release with --ignored --nocapture"]
    fn k_sweep() {
        for k in [480, 700, 1000, 1400, 2000, 4000] {
            let (mut wa, mut settle, mut n) = (0.0, 0.0, 0.0);
            for flushes in [500, 1000, 1500, 2000] {
                let o = with_k(k, || {
                    simulate(&SimCfg {
                        flushes,
                        ..SimCfg::tester_1m(Policy::Levelled(0), 1)
                    })
                });
                wa += o.wa;
                settle += o.settle_s;
                n += 1.0;
            }
            let prod = with_k(k, || simulate(&SimCfg::prod(Policy::Levelled(0), 1500)));
            println!(
                "K={:.2}: tester 0.5-2M mean WA {:.2} settle {:.0} s; prod 1,500 flushes WA {:.2} L0 max {}",
                k as f64 / 1000.0,
                wa / n,
                settle / n,
                prod.wa,
                prod.max_l0
            );
        }
    }

    /// Phase E (b): prod limits (20 GB scratch, 2 jobs -> job_max 5.0 GB,
    /// T clamps to 4, 5 GiB cap). The phase B-D selector stopped
    /// compacting level 0 once L1 neared job_max (~5 GB = ~100 flushes);
    /// every later flush stayed in L0. Now level 0 settles after every
    /// flush and no job exceeds the bound.
    #[test]
    fn prod_limits_never_stall() {
        let flushes = 300; // 15 GB, three times job_max
        let new = simulate(&SimCfg::prod(Policy::Levelled(0), flushes));
        let old = simulate(&SimCfg {
            v1: true,
            ..SimCfg::prod(Policy::Levelled(0), flushes)
        });
        report("prod levelled v1", &old);
        report("prod levelled phase E", &new);
        assert!(old.final_l0 > 100, "v1 stalls: {} L0", old.final_l0);
        assert!(new.final_l0 < 8, "phase E settles: {} L0", new.final_l0);
        // Timed: flushes land while a job (up to 5 GB / 43 MB/s ~ 2 min,
        // four 30 s flushes) runs.
        assert!(new.max_l0 <= 16, "after every flush: {} L0", new.max_l0);
        assert!(new.max_job_bytes <= 5_000_000_000);
    }

    /// Phase F: bulk sort-once on the 1M tester stream (1/10 the docs per
    /// flush, same bytes), cold after 30 s, θ above the data (so the cold
    /// trigger sorts it), 4 GiB scratch / 1 job = 2 GiB job bound, against
    /// main's tiered selector. Model (design §3.1): WA = 1 flush + 1 tier
    /// pass (b = 32) + 1 bulk = 3.0; peak segments ~ main's; a key point
    /// filter at rest opens one segment per generation (5.3 GB / 2 GiB ->
    /// 3 generations, under the runs-merge rule of 4).
    #[test]
    fn bulk_sort_once_write_amplification_and_peak_guard() {
        let policy = Policy::Bulk {
            cold_s: 30.0,
            theta: crate::layout_bulk::DEFAULT_SIZE_TRIGGER_BYTES,
        };
        let bulk = simulate(&SimCfg::tester_1m(policy, 10));
        let today = simulate(&SimCfg::tester_1m(Policy::Today, 10));
        report("today (tiered)", &today);
        report("bulk sort-once", &bulk);
        assert!(bulk.wa <= 3.1, "WA {}", bulk.wa);
        assert_eq!(bulk.final_l0, 0, "cold level 0 drained");
        assert!(bulk.max_job_bytes <= 2 << 30);
        assert!(
            bulk.peak_segments as f64 <= today.peak_segments as f64 * 1.25,
            "peak {} vs main {}",
            bulk.peak_segments,
            today.peak_segments
        );
        assert!(
            bulk.opens * 4.0 < today.opens,
            "opens {} vs {}",
            bulk.opens,
            today.opens
        );
        assert!(bulk.levels <= 1 + crate::layout_bulk::RUNS_MERGE);
    }

    /// Phase F sim-vs-code check at full scale, through the real
    /// `plan_merge_group` (compare with `bulk_sort_sim.py`). Release only:
    /// `cargo test --release -p kosha-write --lib bulk_sim -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement; run in release with --ignored --nocapture"]
    fn bulk_sim_tester_1m_and_prod() {
        let bulk = |cold_s: f64| Policy::Bulk {
            cold_s,
            theta: crate::layout_bulk::DEFAULT_SIZE_TRIGGER_BYTES,
        };
        for (name, cfg) in [
            ("1M today (tiered)", SimCfg::tester_1m(Policy::Today, 1)),
            (
                "1M levelled phase E",
                SimCfg::tester_1m(Policy::Levelled(0), 1),
            ),
            ("1M bulk, cold 30 s", SimCfg::tester_1m(bulk(30.0), 1)),
            ("1M bulk, cold 600 s", SimCfg::tester_1m(bulk(600.0), 1)),
            (
                "1M bulk, cold 30 s, scratch unknown (no job bound)",
                SimCfg {
                    scratch: None,
                    ..SimCfg::tester_1m(bulk(30.0), 1)
                },
            ),
            (
                "1M bulk, cold 30 s, 16 GiB scratch (job bound 8 GiB)",
                SimCfg {
                    scratch: Some(16 << 30),
                    ..SimCfg::tester_1m(bulk(30.0), 1)
                },
            ),
            (
                "1M bulk, theta 1 GB (scaled size trigger), cold 600 s",
                SimCfg::tester_1m(
                    Policy::Bulk {
                        cold_s: 600.0,
                        theta: 1_000_000_000,
                    },
                    1,
                ),
            ),
            ("prod 3500 flushes today", SimCfg::prod(Policy::Today, 3500)),
            (
                "prod 3500 flushes bulk (job bound 5 GB: 5 GB generations, no runs-merge fits)",
                SimCfg::prod(bulk(600.0), 3500),
            ),
            (
                "prod 3500 flushes bulk, scratch unknown (theta 50 GB, P2-like)",
                SimCfg {
                    scratch: None,
                    ..SimCfg::prod(bulk(600.0), 3500)
                },
            ),
        ] {
            report(name, &simulate(&cfg));
        }
    }

    /// Phase G at prod limits, through the real `plan_merge_group`: the
    /// 175 GB prod stream and a Haven shard (472 GB = 9,440 x 50 MB
    /// flushes), main vs bulk with hydrated inputs (P1, 5 GB job bound) vs
    /// bulk with streamed inputs. Release only:
    /// `cargo test --release -p kosha-write --lib bulk_streamed_sim -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement; run in release with --ignored --nocapture"]
    fn bulk_streamed_sim_prod_and_haven() {
        let bulk = Policy::Bulk {
            cold_s: 600.0,
            theta: crate::layout_bulk::DEFAULT_SIZE_TRIGGER_BYTES,
        };
        for flushes in [3500, 9440] {
            let gb = flushes * 50 / 1000;
            for (name, cfg) in [
                ("main (tiered)", SimCfg::prod(Policy::Today, flushes)),
                (
                    "bulk P1 hydrated (5 GB job bound)",
                    SimCfg::prod(bulk, flushes),
                ),
                ("bulk P2 streamed", SimCfg::prod_streamed(bulk, flushes)),
            ] {
                report(&format!("{gb} GB {name}"), &simulate(&cfg));
            }
        }
        report(
            "1M bulk streamed, cold 30 s, 4 GiB scratch",
            &simulate(&SimCfg {
                streamed: SimCfg::prod_streamed(bulk, 1).streamed,
                ..SimCfg::tester_1m(
                    Policy::Bulk {
                        cold_s: 30.0,
                        theta: crate::layout_bulk::DEFAULT_SIZE_TRIGGER_BYTES,
                    },
                    1,
                )
            }),
        );
    }

    /// Phase H at prod limits, through the real `plan_merge_group`:
    /// streamed bulk (job bound θ = 50 GB) with runs-merges in bounded
    /// key-range units, at the Haven shard (472 GB) and 1 TB. Set
    /// `H_SIM_FLUSHES` to run one size. Release or debug:
    /// `cargo test -p kosha-write --lib bulk_units_sim -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement; run with --ignored --nocapture"]
    fn bulk_units_sim_haven_and_1tb() {
        let bulk = Policy::Bulk {
            cold_s: 600.0,
            theta: crate::layout_bulk::DEFAULT_SIZE_TRIGGER_BYTES,
        };
        let sizes: Vec<u64> = match std::env::var("H_SIM_FLUSHES") {
            Ok(v) => v.split(',').map(|x| x.parse().unwrap()).collect(),
            Err(_) => vec![9440, 20000],
        };
        for flushes in sizes {
            let gb = flushes * 50 / 1000;
            report(
                &format!("{gb} GB main (tiered)"),
                &simulate(&SimCfg::prod(Policy::Today, flushes)),
            );
            report(
                &format!("{gb} GB bulk P2 streamed, units"),
                &simulate(&SimCfg::prod_streamed(bulk, flushes)),
            );
        }
    }

    /// Phase G regression guard at prod limits (same bytes as the 175 GB
    /// prod stream, 10x fewer, larger rows so it runs in the normal suite):
    /// with hydrated inputs the 5 GB job bound leaves one generation per
    /// 5 GB (no runs-merge fits); with streamed inputs runs-merges fit and
    /// a point lookup opens at most `RUNS_MERGE + 1` segments at rest.
    #[test]
    fn streamed_inputs_let_runs_merge_fit_at_prod_limits() {
        let bulk = Policy::Bulk {
            cold_s: 600.0,
            theta: crate::layout_bulk::DEFAULT_SIZE_TRIGGER_BYTES,
        };
        let scaled = |cfg: SimCfg| SimCfg {
            flush_docs: 20,
            doc_bytes: 2_500_000,
            ..cfg
        };
        let p1 = simulate(&scaled(SimCfg::prod(bulk, 3500)));
        let p2 = simulate(&scaled(SimCfg::prod_streamed(bulk, 3500)));
        report("prod-shaped P1", &p1);
        report("prod-shaped P2 streamed", &p2);
        let gens_bound = crate::layout_bulk::RUNS_MERGE + 1;
        assert!(p1.levels > 2 * gens_bound, "P1 generations {}", p1.levels);
        assert!(p2.levels <= gens_bound, "P2 generations {}", p2.levels);
        assert!(p2.opens <= gens_bound as f64, "P2 opens {}", p2.opens);
        assert_eq!(p2.final_l0, 0);
        assert!(p2.max_job_bytes <= SimCfg::prod_streamed(bulk, 1).streamed.unwrap());
        // Sorting each byte about once: bounded WA, not main's.
        assert!(p2.wa < 5.0, "P2 WA {}", p2.wa);
    }

    /// Phase E before/after at full scale. Release only:
    /// `cargo test --release -p kosha-write --lib phase_e_sim -- --ignored --nocapture`
    #[test]
    #[ignore = "measurement; run in release with --ignored --nocapture"]
    fn phase_e_sim_tester_1m_and_prod() {
        for (name, cfg) in [
            ("1M today (tiered)", SimCfg::tester_1m(Policy::Today, 1)),
            (
                "1M levelled v1",
                SimCfg {
                    v1: true,
                    ..SimCfg::tester_1m(Policy::Levelled(0), 1)
                },
            ),
            (
                "1M levelled phase E",
                SimCfg::tester_1m(Policy::Levelled(0), 1),
            ),
            ("prod 3500 flushes today", SimCfg::prod(Policy::Today, 3500)),
            (
                "prod 3500 flushes levelled v1",
                SimCfg {
                    v1: true,
                    ..SimCfg::prod(Policy::Levelled(0), 3500)
                },
            ),
            (
                "prod 3500 flushes levelled phase E",
                SimCfg::prod(Policy::Levelled(0), 3500),
            ),
        ] {
            report(name, &simulate(&cfg));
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
                seg("f1", Some((0, 0, 11, 12)), 6),
                seg("f2", Some((0, 0, 12, 15)), 6),
                seg("f3", Some((0, 0, 13, 22)), 6),
                seg("f4", Some((0, 0, 14, 14)), 6),
            ],
            4,
        );
        // L0 24 bytes >= the 20 L1 bytes it rewrites (K = 1).
        let p = plan_of(&m, &opts(10, None), None).unwrap();
        let l = p.layout.as_ref().unwrap();
        assert_eq!((l.kind, l.target_level), (PlanKind::Merge, 1));
        assert_eq!(ids(&p), ["f1", "f2", "f3", "f4", "b", "c"]);
        // L1 segment `c` not local: no L0 -> L1 job may skip it. Phase E:
        // level 0 merges with itself instead of stalling (L1 untouched).
        let p = plan_of(
            &m,
            &opts(10, None),
            Some(&["a", "b", "f1", "f2", "f3", "f4"]),
        )
        .unwrap();
        let l = p.layout.as_ref().unwrap();
        assert_eq!((l.kind, l.target_level), (PlanKind::Merge, 0));
        assert_eq!(ids(&p), ["f1", "f2", "f3", "f4"]);
        // The phase B-D selector stalled here.
        assert!(with_v1_selector(|| plan_of(
            &m,
            &opts(10, None),
            Some(&["a", "b", "f1", "f2", "f3", "f4"])
        ))
        .is_none());
    }

    /// Phase E (a): flushes spanning the whole key range against a big L1.
    /// Too little new data for the L1 it would rewrite -> L0 merges with
    /// itself (main's tiered rule, output stays L0); enough -> L0 -> L1.
    #[test]
    fn l0_merges_with_itself_until_it_outweighs_the_l1_it_rewrites() {
        let mut segs = vec![
            seg("a", Some((0, 1, 0, 99)), 10),
            seg("b", Some((0, 1, 100, 199)), 10),
            seg("c", Some((0, 1, 200, 255)), 10),
        ];
        for i in 0..8 {
            segs.push(seg(&format!("f{i}"), Some((0, 0, 1, 250)), 1));
        }
        let m = clustered(segs, 4);
        let mut o = opts(10, None);
        o.policy.trigger_mergeable_segments = 8;
        let p = plan_of(&m, &o, None).unwrap();
        let l = p.layout.as_ref().unwrap();
        assert_eq!((l.kind, l.target_level), (PlanKind::Merge, 0));
        assert_eq!(ids(&p).len(), 8, "every flush, no L1 input");
        assert!(ids(&p).iter().all(|i| i.starts_with('f')));
        // phase B-D: 8 bytes of flushes rewrite all 30 bytes of L1.
        let v1 = with_v1_selector(|| plan_of(&m, &o, None)).unwrap();
        assert_eq!(ids(&v1).len(), 11);
        // L0 frozen (no tier merge possible) and L1 at capacity: L0 -> L1.
        let mut segs = m.segments.clone();
        segs.retain(|e| !e.segment_id.0.starts_with('f'));
        for i in 0..8 {
            segs.push(seg(&format!("g{i}"), Some((0, 0, 1, 250)), 4));
        }
        let m = clustered(segs, 4);
        o.policy.max_mergeable_docs = 4; // every g frozen: no L0 tier
        let p = plan_of(&m, &o, None).unwrap();
        assert_eq!(p.layout.as_ref().unwrap().target_level, 1);
        // job_max (T + 2) S = 60: the 7 oldest flushes (28) + all of L1.
        assert_eq!(ids(&p).len(), 10);
    }

    /// Phase E (b): prod limits (20 GB scratch, 2 jobs -> job_max 5.0 GB,
    /// T = 4, 5 GiB cap). L1 written by the phase B-D selector up to
    /// job_max (one 4.98 GB segment over the whole range): no L0 batch fits
    /// beside it, L1 is under its old 21.5 GB capacity and nothing is
    /// legacy, so the old selector returned no plan, forever. Now a plan
    /// always exists: L0 tier merge, then L1 pushed down.
    #[test]
    fn prod_limits_l1_over_the_job_bound_still_plans() {
        let gb = 1_000_000_000u64;
        let mb = 1_000_000u64;
        let mut segs = vec![seg("l1", Some((0, 1, 0, 255)), 4_980 * mb)];
        for i in 0..20 {
            segs.push(seg(&format!("f{i:02}"), Some((0, 0, 0, 255)), 50 * mb));
        }
        let m = Manifest {
            schema: Some(kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    key: vec!["k".into()],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..clustered(segs, 4)
        };
        let mut o = opts(5 << 30, None);
        o.policy.trigger_mergeable_segments = 8;
        o.policy.max_segments_per_merge = 128;
        o.policy.layout.scratch_bytes = Some(20 * gb);
        o.policy.layout.concurrency = 2;
        let shape = LevelShape::of(&m, &o.policy);
        assert_eq!((shape.t, shape.job_max), (4, 5 * gb));
        assert!(with_v1_selector(|| plan_of(&m, &o, None)).is_none());
        assert!(!with_v1_selector(|| crate::compaction::needs_compaction(
            &m, &o.policy
        )));
        let p = plan_of(&m, &o, None).unwrap();
        let l = p.layout.as_ref().unwrap();
        assert_eq!((l.kind, l.target_level), (PlanKind::Merge, 0));
        assert_eq!(ids(&p).len(), 20);
        assert!(crate::compaction::needs_compaction(&m, &o.policy));
        // Level 0 not mergeable with itself (every flush frozen): L1 moves
        // down, so the next L0 batch fits.
        o.policy.max_mergeable_docs = 1;
        let p = plan_of(&m, &o, None).unwrap();
        let l = p.layout.as_ref().unwrap();
        assert_eq!((l.kind, l.target_level), (PlanKind::Move, 2));
        assert_eq!(ids(&p), ["l1"]);
    }

    /// Prod limits: 20 GB scratch, `conc` jobs, 5 GiB cap, trigger 8, 128
    /// per merge; `frozen` = every segment at the doc ceiling.
    fn prod(conc: usize, frozen: bool) -> CompactOptions {
        let mut o = opts(5 << 30, None);
        o.policy.trigger_mergeable_segments = 8;
        o.policy.max_segments_per_merge = 128;
        o.policy.layout.scratch_bytes = Some(20_000_000_000);
        o.policy.layout.concurrency = conc;
        if frozen {
            o.policy.max_mergeable_docs = 1;
        }
        o
    }

    /// `bytes` with one doc per MB (doc counts stay in u32).
    fn segb(id: &str, level: u8, lo: u8, hi: u8, bytes: u64) -> ManifestEntry {
        let mut e = seg(id, Some((0, level, lo, hi)), 1);
        e.doc_count = (bytes / 1_000_000).max(1) as u32;
        e.size_bytes = Some(bytes);
        e
    }

    /// Review shape A: the oldest L0 segment is over job_max (written under
    /// a larger job_max, e.g. before concurrency 2 -> 4, or one huge
    /// flush). Every L0 -> L1 batch starts with it, so none fit; with the
    /// flushes frozen the previous phase E returned no plan. Now it moves
    /// to L1 when nothing overlaps (no bytes read), else its L1 overlap is
    /// pushed down first.
    #[test]
    fn oversized_oldest_l0_segment_moves_or_makes_room() {
        let (gb, mb) = (1_000_000_000u64, 1_000_000u64);
        let mut segs = vec![segb("big", 0, 0, 255, 6 * gb)];
        for i in 0..20 {
            segs.push(segb(&format!("f{i:02}"), 0, 0, 255, 50 * mb));
        }
        let m = clustered(segs.clone(), 0);
        let m = Manifest {
            schema: Some(kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    key: vec!["k".into()],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..m
        };
        for conc in [2, 4] {
            let o = prod(conc, true);
            let p = plan_of(&m, &o, None).expect("a plan");
            let l = p.layout.as_ref().unwrap();
            assert_eq!((l.kind, l.target_level), (PlanKind::Move, 1));
            assert_eq!(ids(&p), ["big"]);
            assert!(crate::compaction::needs_compaction(&m, &o.policy));
        }
        // With an L1 segment under it: that one goes down first.
        let mut with_l1 = m.clone();
        with_l1.segments.push(segb("l1", 1, 0, 255, gb));
        let p = plan_of(&with_l1, &prod(2, true), None).expect("a plan");
        let l = p.layout.as_ref().unwrap();
        assert_eq!((l.kind, l.target_level), (PlanKind::Move, 2));
        assert_eq!(ids(&p), ["l1"]);
    }

    /// Review shape C: L1 over capacity with 3 wide segments (each ~1/3 of
    /// the range), L2 exactly at capacity (16 x 833 MB), frozen flushes. No
    /// L1 segment fits beside its L2 overlap and L2 is not over capacity,
    /// so the previous phase E returned no plan (`needs_compaction` false)
    /// and levelling ended. Now room is made in L2 (a segment under the
    /// chosen L1 segment moves to L3).
    #[test]
    fn wide_l1_over_a_full_l2_makes_room_below() {
        let (gb, mb) = (1_000_000_000u64, 1_000_000u64);
        let mut segs = vec![
            segb("a", 1, 0, 84, 2_900 * mb),
            segb("b", 1, 85, 169, 2_900 * mb),
            segb("c", 1, 170, 255, 2_900 * mb),
        ];
        for i in 0..16u8 {
            segs.push(segb(&format!("x{i:02}"), 2, i * 16, i * 16 + 15, 833 * mb));
        }
        for i in 0..8 {
            segs.push(segb(&format!("f{i}"), 0, 0, 255, 50 * mb));
        }
        let m = Manifest {
            schema: Some(kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    key: vec!["k".into()],
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..clustered(segs, 0)
        };
        let o = prod(2, true);
        let shape = LevelShape::of(&m, &o.policy);
        assert_eq!(shape.capacity(2), 16 * 833_333_333);
        assert!(with_v1_selector(|| plan_of(&m, &o, None)).is_none());
        let p = plan_of(&m, &o, None).expect("a plan");
        let l = p.layout.as_ref().unwrap();
        assert_eq!((l.kind, l.target_level), (PlanKind::Move, 3));
        assert_eq!(p.inputs.len(), 1);
        assert!(p.inputs[0].segment_id.0.starts_with('x'));
        assert!(crate::compaction::needs_compaction(&m, &o.policy));
        let _ = gb;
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
        // Job bound (15 / 2 = 7) below any upper+overlap: no merge (never
        // partial, never over the bound). Phase E: level 1 must shrink but
        // nothing fits, so room is made below: b's overlap `z` moves to
        // L3 without a rewrite (then b moves down).
        o.policy.layout.scratch_bytes = Some(15);
        let p = plan_of(&m, &o, None).unwrap();
        let l = p.layout.as_ref().unwrap();
        assert_eq!((l.kind, l.target_level), (PlanKind::Move, 3));
        assert_eq!(ids(&p), ["z"]);
        assert!(with_v1_selector(|| plan_of(&m, &o, None)).is_none());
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
