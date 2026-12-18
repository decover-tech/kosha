//! G2/G3 phase F: bulk sort-once (`KOSHA_LAYOUT_COMPACTION=bulk`).
//!
//! Design: `design-g2g3-bulk-sort-once.md`. Off unless the switch says
//! `bulk`; the rollout scope (`KOSHA_LAYOUT_COMPACTION_NAMESPACES`) and a
//! schema's `layout.disabled` apply exactly as for the levelled selector
//! (a namespace they exclude plans like main). Only clustered namespaces
//! (a learned or declared key, no `time_partition`) use this selector;
//! arrival namespaces keep the arrival-neighbour selector.
//!
//! **Why.** Every clustered flush is already sorted by the key and tagged
//! with its key range (`flush_sort_order`, `place_flushed`), so each
//! level-0 segment is a sorted *run*. Sorting a key range is then one k-way
//! merge of its runs (the existing clustered kernel, which reads every
//! sorted input front to back once, O(k) records in flight). Levelling
//! (phase E) instead rewrites the sorted data every time new data overlaps
//! it (WA 12 at prod in the sim); this selector sorts each byte once, when
//! its key range has stopped changing, and keeps a few sorted generations
//! when it never does.
//!
//! **Plans, in priority order** (each a single all-or-nothing job):
//! 1. *purge*: a tombstone-heavy segment rewritten alone at its level.
//! 2. *small namespace* (D10): live bytes < 2 x the segment cap, where no
//!    manifest pruning can save an open: level 0 merges under main's tiered
//!    rule (outputs stay sorted level-0 runs), nothing else.
//! 3. *bulk*: per **key range** = overlap component of level-0 runs
//!    (closed under key-range overlap; pure manifest arithmetic): once its
//!    unsorted bytes reach the size trigger θ (`KOSHA_LAYOUT_BULK_SIZE_BYTES`)
//!    or no flush has landed in it for `KOSHA_LAYOUT_BULK_COLD_MS`, its runs
//!    (oldest first, at most the fan-in cap [`BulkShape::fan_in`] and the
//!    job bound) are merged
//!    into one new **sorted generation**: a level >= 1 whose segments do not
//!    overlap, cut at the segment cap. A single run is moved (relabelled,
//!    nothing read). The level is the lowest one where nothing overlaps the
//!    output range, so disjoint ranges (keys that follow arrival) share one
//!    level and are never revisited.
//! 4. *tier*: [`BulkShape::tier_fan_in`] (32) or more level-0 runs that are
//!    still single flushes: the oldest that many merge into one level-0 run (cheap
//!    tiering that keeps the peak segment count near main's). Tier outputs
//!    are not tiered again (they wait for the bulk): one tier pass per byte.
//!    Ahead of the runs-merge since phase H, so level 0 is tiered between
//!    units.
//! 5. *runs-merge* (phase H: bounded key-range units): where more than
//!    [`RUNS_MERGE`] generations cover a key, the [`RUNS_MERGE`] smallest of
//!    them there (fewer when they do not fit) merge into the lowest of them,
//!    one unit of whole segments at a time, each within the job bound and
//!    published in its own CAS (`runs_merge_unit`). Level 0 is served
//!    between units. Units rely on **one compaction at a time per
//!    namespace** (`handle.compact`, held across the job): the T-closure
//!    sees only published segments, so two in-flight units whose spans
//!    meet where T is still empty would both publish overlapping outputs
//!    to T. Running jobs of one namespace concurrently needs a reservation
//!    of the unit span on T first.
//! 6. *rewrite*: legacy segments (unclustered or another epoch) are sorted
//!    into a new generation, within the rewrite budget.
//!
//! **Never stall.** Level 0 always drains: a component past the size
//! trigger yields a plan whatever the job bound (a merge of the oldest runs
//! that fit, or a move of the oldest run, which reads nothing). The size
//! trigger is deliberately not clamped to the job bound (see
//! [`BulkShape::size_trigger`]): a range past the bound is sorted in several
//! jobs, one generation each. Generations never block level 0;
//! a runs-merge whose smallest unit (two segments plus the target segments
//! they overlap) does not fit the job bound waits.
//!
//! **Job bound (phase 1: inputs hydrated).** `scratch / (2 x concurrency)`
//! input bytes per job (the outputs stay local until the publish, about as
//! many bytes again), unbounded when the scratch size is unknown. A range
//! past the bound is sorted in several jobs, one generation each, so prod
//! (20 GB scratch, 2 jobs) sorts in 5 GB generations, which no runs-merge
//! fits, until the streaming reader lifts the bound.
//!
//! **Job bound (phase G: inputs streamed,** `BulkPolicy::streamed_job_bytes`
//! set by the server when it streams). Sorted inputs are read by range and
//! each output leaves the disk once uploaded, so a job holds one output plus
//! its windows: the bound becomes the size trigger θ (user decision 12-16:
//! a job reads at most what one bulk of a due range reads, ~19 min at
//! 43 MB/s for θ = 50 GB), within the time bound (the publish deadline at
//! the measured merge rate, [`crate::stream_merge::streamed_job_bytes`]) and
//! the fan-in cap. A longer job holds the namespace's one compactor while
//! flushes queue in level 0 (Haven-shard sim: a 200 GB runs-merge took the
//! peak to 269 segments). A runs-merge runs in units of at most θ (phase
//! H); level 0 always drains. It
//! applies only when a job's local need, `S + MAX_FAN_IN x 4 x W`, fits its
//! share of scratch; inputs read hydrated (legacy rewrite, a Z-order key's
//! quantile-sampling job) keep the phase-1 bound.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use kosha_core::{Manifest, ManifestEntry, SegmentId};

use crate::compaction::{
    is_fully_deleted, over_tombstone_ratio_pub, tombstone_ratio, CompactOptions, CompactionPolicy,
    MergePlan,
};
use crate::layout_compaction::{
    arrival_order, l0_tier, sort_spec, union_range, Placed, PlanKind, PlanLayout,
};

/// Default `KOSHA_LAYOUT_BULK_SIZE_BYTES`: θ = 50 GB of unsorted bytes in
/// one key range (user decision D2, 12-16). From the design's Haven-shard
/// simulation: WA 3.84 at θ 50 GB vs 5.29 at 20 GB, a 50 GB job = 19 min
/// at the measured 43 MB/s merge rate.
pub const DEFAULT_SIZE_TRIGGER_BYTES: u64 = 50_000_000_000;
/// Default `KOSHA_LAYOUT_BULK_COLD_MS`: a key range with no flush for 10 min
/// is sorted (D3). The backend's own definition of a quiet batch
/// (`COALESCE_WINDOW_MINUTES` = 10), not tuned.
pub const DEFAULT_COLD_MS: u64 = 600_000;
/// Level-0 tier fan-in b (D1): 32 flush runs merge into one, once. SIM:
/// peak segments at 1M 163 vs main's 162, +1.0 WA (b = 8: peak 225).
pub const TIER_FAN_IN: usize = 32;
/// Runs-merge rule (D2: Tg = g_max = 4): more than 4 sorted generations
/// merge 4 at a time.
pub const RUNS_MERGE: usize = 4;
/// Ceiling on the inputs of one bulk / runs-merge / rewrite job (S4: a
/// streamed reader's windows are 4 MiB each, 0.5 GB at 128; SIM, Haven
/// shard with no tiering: fan-in 64 -> WA 3.58, 128 -> 2.99). The
/// configured `KOSHA_COMPACT_MAX_SEGMENTS_PER_MERGE`
/// (`max_segments_per_merge`, default 32, prod 128) governs below it: the
/// cap is `min(MAX_FAN_IN, max_segments_per_merge)` ([`BulkShape::fan_in`]),
/// so prod gets 128 and every environment that leaves the knob unset 32.
pub const MAX_FAN_IN: usize = 128;

/// Phase F settings carried in [`crate::layout_compaction::LayoutPolicy`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BulkPolicy {
    /// θ: unsorted bytes in one key range that start its bulk sort
    /// (`KOSHA_LAYOUT_BULK_SIZE_BYTES`).
    pub size_trigger_bytes: u64,
    /// A key range with no flush for this long is sorted
    /// (`KOSHA_LAYOUT_BULK_COLD_MS`).
    pub cold_ms: u64,
    /// Set per pass by the scheduler ([`observe`]): every flush whose
    /// arrival version is below this landed at least `cold_ms` ago. `None`
    /// = nothing is known to be cold (no cold trigger).
    pub cold_before_version: Option<u64>,
    /// Phase G: set when the job streams its sorted inputs and uploads its
    /// outputs before the publish ([`crate::stream_merge`]): the most input
    /// bytes one such job may take. `None`: inputs are hydrated.
    pub streamed_job_bytes: Option<u64>,
}

impl Default for BulkPolicy {
    fn default() -> Self {
        let (size, cold) = *env_settings();
        Self {
            size_trigger_bytes: size,
            cold_ms: cold,
            cold_before_version: None,
            streamed_job_bytes: None,
        }
    }
}

fn env_settings() -> &'static (u64, u64) {
    static S: OnceLock<(u64, u64)> = OnceLock::new();
    S.get_or_init(|| {
        let read = |name: &str| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.trim().replace('_', "").parse::<u64>().ok())
                .filter(|v| *v > 0)
        };
        (
            read("KOSHA_LAYOUT_BULK_SIZE_BYTES").unwrap_or(DEFAULT_SIZE_TRIGGER_BYTES),
            read("KOSHA_LAYOUT_BULK_COLD_MS").unwrap_or(DEFAULT_COLD_MS),
        )
    })
}

/// What a bulk-mode job does (`kind=` of the compaction log line and the
/// `kind` label of the layout job metrics).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BulkKind {
    /// Level-0 runs merged into one level-0 run.
    Tier,
    /// A key range's runs merged into a new sorted generation.
    Bulk,
    /// Sorted generations merged into one.
    RunsMerge,
    /// A run relabelled into a generation (nothing read).
    Move,
    /// A tombstone-heavy segment rewritten alone.
    Purge,
    /// Legacy segments sorted into a generation.
    Rewrite,
}

impl BulkKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Tier => "tier",
            Self::Bulk => "bulk",
            Self::RunsMerge => "runs-merge",
            Self::Move => "move",
            Self::Purge => "purge",
            Self::Rewrite => "rewrite",
        }
    }
}

/// Why a bulk-mode job was planned (`trigger=` of the log line).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BulkTrigger {
    /// The key range's unsorted bytes reached θ.
    Size,
    /// No flush in the key range for the cold period.
    Cold,
    /// [`TIER_FAN_IN`] single-flush runs in level 0.
    TierCount,
    /// More than [`RUNS_MERGE`] generations.
    RunsCount,
    /// Tombstone ratio (#464).
    Tombstones,
    /// Legacy segments to re-sort.
    Legacy,
    /// Namespace under 2 x the segment cap: main's tiered rule (D10).
    SmallNamespace,
    /// A due range found no free level: main's tiered rule on level 0.
    NoLevel,
}

impl BulkTrigger {
    pub fn name(self) -> &'static str {
        match self {
            Self::Size => "size",
            Self::Cold => "cold",
            Self::TierCount => "tier_count",
            Self::RunsCount => "runs_count",
            Self::Tombstones => "tombstones",
            Self::Legacy => "legacy",
            Self::SmallNamespace => "small_namespace",
            Self::NoLevel => "no_level",
        }
    }
}

/// Carried in [`PlanLayout::bulk`] of every bulk-mode plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BulkJob {
    pub kind: BulkKind,
    pub trigger: BulkTrigger,
    /// Unsorted (level-0) bytes of the namespace when planned.
    pub unsorted_bytes: u64,
    /// Unsorted bytes of the planned key range (= `unsorted_bytes` for a
    /// job that is not a bulk).
    pub range_unsorted_bytes: u64,
    /// Sorted generations when planned.
    pub generations: usize,
    /// Phase G: the job streams its sorted inputs and uploads its outputs
    /// before the publish (`BulkShape::streamed`).
    pub streamed: bool,
}

/// The bounds of one bulk-mode job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BulkShape {
    /// Input bytes of one merge of sorted inputs: scratch / (2 x
    /// concurrency), unbounded when the scratch size is unknown; with
    /// streaming (phase G), θ within `BulkPolicy::streamed_job_bytes`.
    pub job_max: u64,
    /// Input bytes of one merge whose inputs are read hydrated (legacy
    /// rewrite, re-sorting for quantiles): the phase-1 bound.
    pub hydrated_max: u64,
    /// Phase G: `job_max` is the streamed bound, and the plans stream.
    pub streamed: bool,
    /// Output segment size: the segment cap (D5).
    pub s_cap: u64,
    /// Most inputs of a bulk, runs-merge or rewrite job:
    /// `min(MAX_FAN_IN, max_segments_per_merge)`, at least 2.
    pub fan_in: usize,
    /// Single-flush runs a tier merges (and the count that triggers it):
    /// `min(TIER_FAN_IN, fan_in)`.
    pub tier_fan_in: usize,
    /// θ. Not clamped to `job_max`: a range past θ is sorted in jobs of at
    /// most `job_max` (several generations); clamping would start large
    /// jobs during a load and hold the single compactor while flushes pile
    /// up in level 0 (1M sim: peak 489 segments vs main's 164).
    pub size_trigger: u64,
}

impl BulkShape {
    pub fn of(policy: &CompactionPolicy) -> Self {
        let cap = policy.max_merged_segment_bytes;
        let s_cap = if cap == 0 { u64::MAX / 4 } else { cap };
        let jobs = policy.layout.concurrency.max(1) as u64;
        let hydrated_max = policy
            .layout
            .scratch_bytes
            .map(|s| (s / (2 * jobs)).max(1))
            .unwrap_or(u64::MAX);
        let fan_in = policy.max_segments_per_merge.clamp(2, MAX_FAN_IN);
        // Phase G: a streamed job holds one output locally (and its read
        // windows in memory, counted here too: conservative).
        let streamed_need = s_cap.saturating_add(crate::stream_merge::stream_job_memory_bytes(
            fan_in,
            0,
            crate::stream_merge::STREAM_WINDOW_BYTES,
        ));
        let (job_max, streamed) = match policy.layout.bulk.streamed_job_bytes {
            Some(t)
                if policy
                    .layout
                    .scratch_bytes
                    .is_none_or(|s| s / jobs >= streamed_need) =>
            {
                (t.min(policy.layout.bulk.size_trigger_bytes.max(1)), true)
            }
            _ => (hydrated_max, false),
        };
        Self {
            job_max,
            hydrated_max,
            streamed,
            s_cap,
            fan_in,
            tier_fan_in: TIER_FAN_IN.min(fan_in),
            size_trigger: policy.layout.bulk.size_trigger_bytes.max(1),
        }
    }
}

/// One level-0 run as the component sweep sees it.
#[derive(Debug, Clone)]
pub(crate) struct Run<'a> {
    pub lo: &'a [u8],
    pub hi: &'a [u8],
    /// Newest arrival version of its rows (0 = unknown = old).
    pub newest: u64,
    /// Bytes known (manifest or listing).
    pub bytes: u64,
    /// Readable now (local candidate with a known size).
    pub placed: Option<Placed<'a>>,
}

/// An overlap component of level-0 runs: one key range.
#[derive(Debug, Clone)]
pub(crate) struct Component<'a> {
    pub runs: Vec<Run<'a>>,
    pub bytes: u64,
    pub newest: u64,
}

/// Level-0 runs grouped into overlap components (sorted by `lo`, a run
/// joins the current component when it starts at or before the
/// component's highest key so far).
pub(crate) fn components(mut runs: Vec<Run<'_>>) -> Vec<Component<'_>> {
    runs.sort_by(|a, b| a.lo.cmp(b.lo).then(a.hi.cmp(b.hi)));
    let mut out: Vec<Component<'_>> = Vec::new();
    let mut hi: &[u8] = &[];
    for r in runs {
        let joins = out.last().is_some() && r.lo <= hi;
        if !joins {
            out.push(Component {
                runs: Vec::new(),
                bytes: 0,
                newest: 0,
            });
            hi = r.hi;
        } else if r.hi > hi {
            hi = r.hi;
        }
        let c = out.last_mut().unwrap();
        c.bytes = c.bytes.saturating_add(r.bytes);
        c.newest = c.newest.max(r.newest);
        c.runs.push(r);
    }
    out
}

fn is_flush_run(e: &ManifestEntry) -> bool {
    e.arrival.is_none_or(|a| a[0] == a[1])
}

fn arrival_key(e: &ManifestEntry) -> (u64, &str) {
    (e.arrival.map_or(0, |a| a[0]), e.segment_id.0.as_str())
}

fn plan(
    inputs: Vec<ManifestEntry>,
    kind: PlanKind,
    epoch: u32,
    level: u8,
    target_bytes: u64,
    job: BulkJob,
) -> MergePlan {
    MergePlan {
        inputs,
        layout: Some(PlanLayout {
            kind,
            epoch,
            target_level: level,
            target_bytes,
            bulk: Some(job),
        }),
    }
}

/// Key ranges `[lo, hi]` of every current-epoch segment, per level.
type Occupied<'a> = BTreeMap<u8, Vec<(&'a [u8], &'a [u8])>>;

/// The lowest level >= 1 where no segment overlaps `[lo, hi]`.
fn first_fit(occupied: &Occupied<'_>, lo: &[u8], hi: &[u8]) -> Option<u8> {
    (1..=u8::MAX).find(|l| {
        occupied
            .get(l)
            .is_none_or(|v| v.iter().all(|(a, b)| !(*a <= hi && lo <= *b)))
    })
}

/// The lowest level >= 1 that holds no segment at all.
fn empty_level(occupied: &Occupied<'_>) -> Option<u8> {
    (1..=u8::MAX).find(|l| occupied.get(l).is_none_or(Vec::is_empty))
}

#[derive(Default)]
struct Gen<'a> {
    /// The level's segments readable now.
    segs: Vec<Placed<'a>>,
    /// Every live segment of the level, readable or not: `(hi, bytes)`
    /// (local size, else the manifest's). Ranks levels for the runs-merge:
    /// a level mostly not local must still rank by its real size.
    sized: Vec<(&'a [u8], u64)>,
}

/// Bulk sort-once selection for a clustered namespace (module docs).
pub(crate) fn select_bulk<G>(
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
    let epoch = spec.epoch;
    let mut shape = BulkShape::of(policy);
    if policy.layout.quantiles && spec.wants_quantiles() {
        // The first job of a Z-order key re-sorts its inputs from their
        // local copies (quantile sampling): nothing streams.
        shape.job_max = shape.hydrated_max;
        shape.streamed = false;
    }
    let candidate_ids: HashSet<&SegmentId> = candidates.iter().map(|c| &c.segment_id).collect();

    // Every current-epoch segment's range per level (readable or not): a
    // generation never receives an output that overlaps one of its own.
    let mut occupied: Occupied<'_> = BTreeMap::new();
    let mut runs: Vec<Run<'_>> = Vec::new();
    let mut gens: BTreeMap<u8, Gen<'_>> = BTreeMap::new();
    let mut legacy: Vec<(&ManifestEntry, Option<u64>)> = Vec::new();
    let mut total: u64 = 0;
    for e in arrival_order(manifest) {
        let tag = e.level.as_ref().filter(|t| t.epoch == epoch);
        if let Some(t) = tag {
            occupied
                .entry(t.level)
                .or_default()
                .push((t.lo.as_slice(), t.hi.as_slice()));
        }
        if is_fully_deleted(e, manifest.tombstones.get(&e.segment_id)) {
            continue;
        }
        let bytes = segment_bytes(&e.segment_id);
        total = total.saturating_add(bytes.or(e.size_bytes).unwrap_or(0));
        let usable = candidate_ids.contains(&e.segment_id) && bytes.is_some();
        match tag {
            Some(t) if t.level == 0 => runs.push(Run {
                lo: &t.lo,
                hi: &t.hi,
                newest: e.arrival.map_or(0, |a| a[1]),
                bytes: bytes.or(e.size_bytes).unwrap_or(0),
                placed: usable.then(|| Placed {
                    entry: e,
                    tag: t,
                    bytes: bytes.unwrap(),
                }),
            }),
            Some(t) => {
                // Readable segments only; depth and the T-closure check
                // the unreadable ones through `occupied`.
                let g = gens.entry(t.level).or_default();
                g.sized
                    .push((t.hi.as_slice(), bytes.or(e.size_bytes).unwrap_or(0)));
                if let Some(b) = bytes.filter(|_| usable) {
                    g.segs.push(Placed {
                        entry: e,
                        tag: t,
                        bytes: b,
                    });
                }
            }
            None => {
                if candidate_ids.contains(&e.segment_id) {
                    legacy.push((e, bytes));
                }
            }
        }
    }
    let l0: Vec<Placed<'_>> = runs.iter().filter_map(|r| r.placed.clone()).collect();
    let unsorted: u64 = runs.iter().map(|r| r.bytes).sum();
    let job = |kind, trigger, range_unsorted_bytes| BulkJob {
        kind,
        trigger,
        unsorted_bytes: unsorted,
        range_unsorted_bytes,
        generations: gens.len(),
        streamed: shape.streamed,
    };

    // 1. Purge: a tombstone-heavy segment rewritten alone at its level.
    let mut heavy: Vec<&Placed<'_>> = l0
        .iter()
        .chain(gens.values().flat_map(|g| g.segs.iter()))
        .filter(|p| over_tombstone_ratio_pub(manifest, policy, p.entry))
        .collect();
    heavy.sort_by(|a, b| {
        tombstone_ratio(manifest, b.entry)
            .total_cmp(&tombstone_ratio(manifest, a.entry))
            .then_with(|| a.entry.segment_id.0.cmp(&b.entry.segment_id.0))
    });
    if let Some(p) = heavy.first() {
        return Some(plan(
            vec![p.entry.clone()],
            PlanKind::Merge,
            epoch,
            p.tag.level,
            shape.s_cap,
            job(BulkKind::Purge, BulkTrigger::Tombstones, unsorted),
        ));
    }

    // 2. Small namespace (D10): no manifest pruning can save an open below
    // 2 x the segment cap, so the sort would cost bytes and buy nothing.
    if total < shape.s_cap.saturating_mul(2) {
        let bound = shape.job_max.min(shape.s_cap);
        if let Some(mut p) = l0_tier(manifest, opts, &l0, bound, epoch) {
            if let Some(l) = p.layout.as_mut() {
                l.bulk = Some(job(BulkKind::Tier, BulkTrigger::SmallNamespace, unsorted));
            }
            return Some(p);
        }
        return legacy_rewrite(policy, &shape, &legacy, Some(0), epoch).map(|(inputs, level)| {
            plan(
                inputs,
                PlanKind::Merge,
                epoch,
                level,
                shape.s_cap,
                job(BulkKind::Rewrite, BulkTrigger::Legacy, unsorted),
            )
        });
    }

    // 3. Bulk: one key range sorted once, when it is large or cold.
    let cold_before = policy.layout.bulk.cold_before_version;
    let mut due: Vec<(BulkTrigger, Component<'_>)> = components(runs)
        .into_iter()
        .filter_map(|c| {
            if c.bytes >= shape.size_trigger {
                Some((BulkTrigger::Size, c))
            } else if cold_before.is_some_and(|v| c.newest < v) {
                Some((BulkTrigger::Cold, c))
            } else {
                None
            }
        })
        .collect();
    // Size first (it bounds the unsorted bytes), then the longest cold.
    due.sort_by_key(|(t, c)| (*t != BulkTrigger::Size, c.newest));
    // A due range with no level left to take its generation (255 levels
    // overlap it): level 0 must not grow without bound, see step 7.
    let mut unplaced = false;
    for (trigger, comp) in due {
        let mut ready: Vec<&Placed<'_>> =
            comp.runs.iter().filter_map(|r| r.placed.as_ref()).collect();
        ready.sort_by(|a, b| arrival_key(a.entry).cmp(&arrival_key(b.entry)));
        let mut inputs: Vec<&Placed<'_>> = Vec::new();
        let mut bytes = 0u64;
        for p in ready {
            if inputs.len() >= shape.fan_in || bytes.saturating_add(p.bytes) > shape.job_max {
                break;
            }
            bytes += p.bytes;
            inputs.push(p);
        }
        if inputs.is_empty() {
            // The oldest run alone is over the job bound: a sorted run is
            // already a sorted generation, so move it (reads nothing).
            if let Some(p) = comp
                .runs
                .iter()
                .filter_map(|r| r.placed.as_ref())
                .min_by(|a, b| arrival_key(a.entry).cmp(&arrival_key(b.entry)))
            {
                inputs.push(p);
            }
        }
        if inputs.is_empty() {
            continue;
        }
        let owned: Vec<Placed<'_>> = inputs.iter().map(|p| (*p).clone()).collect();
        let (lo, hi) = union_range(&owned);
        let Some(level) = first_fit(&occupied, &lo, &hi) else {
            unplaced = true;
            continue;
        };
        let (kind, pk) = if inputs.len() == 1 {
            (BulkKind::Move, PlanKind::Move)
        } else {
            (BulkKind::Bulk, PlanKind::Merge)
        };
        return Some(plan(
            owned.into_iter().map(|p| p.entry.clone()).collect(),
            pk,
            epoch,
            level,
            shape.s_cap,
            job(kind, trigger, comp.bytes),
        ));
    }

    // 4. Tier: the oldest TIER_FAN_IN single-flush runs merge into one
    // level-0 run (never a tier output again: one tier pass per byte).
    // Before the runs-merge (phase H): a sweep is a sequence of units, and
    // level 0 must be tiered between them (Haven sim with tier after:
    // level 0 reached 252 runs, peak 319 segments).
    let mut flushes: Vec<&Placed<'_>> = l0.iter().filter(|p| is_flush_run(p.entry)).collect();
    if flushes.len() >= shape.tier_fan_in {
        flushes.sort_by(|a, b| arrival_key(a.entry).cmp(&arrival_key(b.entry)));
        let bound = shape.job_max.min(shape.s_cap);
        let mut inputs = Vec::new();
        let mut bytes = 0u64;
        for p in flushes {
            if inputs.len() >= shape.tier_fan_in || bytes.saturating_add(p.bytes) > bound {
                break;
            }
            bytes += p.bytes;
            inputs.push(p.entry.clone());
        }
        if inputs.len() >= 2 {
            return Some(plan(
                inputs,
                PlanKind::Merge,
                epoch,
                0,
                shape.s_cap,
                job(BulkKind::Tier, BulkTrigger::TierCount, unsorted),
            ));
        }
    }

    // 5. Runs-merge in bounded key-range units (phase H): where more than
    // RUNS_MERGE generations cover a key, the smallest of them there merge,
    // one bounded key range at a time, into the lowest of them.
    if let Some((inputs, level)) = runs_merge_unit(&occupied, &gens, &shape) {
        return Some(plan(
            inputs,
            PlanKind::Merge,
            epoch,
            level,
            shape.s_cap,
            job(BulkKind::RunsMerge, BulkTrigger::RunsCount, unsorted),
        ));
    }

    // 6. Legacy rewrite into a new generation (throttled).
    let level = empty_level(&occupied);
    if let Some((inputs, level)) = legacy_rewrite(policy, &shape, &legacy, level, epoch) {
        return Some(plan(
            inputs,
            PlanKind::Merge,
            epoch,
            level,
            shape.s_cap,
            job(BulkKind::Rewrite, BulkTrigger::Legacy, unsorted),
        ));
    }

    // 7. Never stall: a due range found no level for its generation (every
    // one of the 255 overlaps it, which needs > 255 generations that no
    // runs-merge fits). Level 0 then merges under main's tiered rule, as
    // main would, instead of growing by one run per flush.
    if unplaced {
        let bound = shape.job_max.min(shape.s_cap);
        if let Some(mut p) = l0_tier(manifest, opts, &l0, bound, epoch) {
            if let Some(l) = p.layout.as_mut() {
                l.bulk = Some(job(BulkKind::Tier, BulkTrigger::NoLevel, unsorted));
            }
            return Some(p);
        }
    }
    None
}

/// Phase H: one bounded unit of a runs-merge (handoff
/// `g2g3-phase-h-bounded-units.md` §2), or `None` when no key is covered by
/// more than [`RUNS_MERGE`] generations or no unit fits at any such key.
///
/// For each key k0 covered by more than `RUNS_MERGE` levels >= 1 (leftmost
/// first), the levels covering k0 are ranked by their readable bytes from k0
/// on, smallest first (the phase F rule, "the 4 smallest generations merge",
/// applied per key range; the largest is left alone, so a sweep does not
/// rewrite it). Up to `RUNS_MERGE` of them are taken whose minimal unit fits
/// the job bound and the fan-in: each one's segment covering k0, plus every
/// segment of the lowest of them (the target T) that overlaps the unit's
/// span. The unit then grows in key order over those levels' segments while
/// it fits. Inputs are whole segments, published in one CAS (design §7.2):
/// a unit is an ordinary clustered job. Outputs go to T, and every T
/// segment overlapping them is an input, so no level overlaps itself. Each
/// unit moves at least one non-empty segment to the strictly lower level T,
/// so with no new data the sequence ends.
///
/// Assumes no other job of the namespace is in flight (module docs).
fn runs_merge_unit<'g, 'p>(
    occupied: &Occupied<'_>,
    gens: &'g BTreeMap<u8, Gen<'p>>,
    shape: &BulkShape,
) -> Option<(Vec<ManifestEntry>, u8)> {
    // Every generation segment (readable or not), for depth.
    let all: Vec<(u8, &[u8], &[u8])> = occupied
        .iter()
        .filter(|(l, _)| **l >= 1)
        .flat_map(|(l, v)| v.iter().map(move |(lo, hi)| (*l, *lo, *hi)))
        .collect();
    // Depth only rises at a segment's lo: those are the candidate keys.
    let mut starts: Vec<&[u8]> = all.iter().map(|(_, lo, _)| *lo).collect();
    starts.sort_unstable();
    starts.dedup();
    for k0 in starts {
        let mut c: Vec<u8> = all
            .iter()
            .filter(|(_, lo, hi)| *lo <= k0 && k0 <= *hi)
            .map(|(l, _, _)| *l)
            .collect();
        c.sort_unstable();
        c.dedup();
        if c.len() <= RUNS_MERGE {
            continue;
        }
        if let Some(unit) = unit_at(k0, &c, occupied, gens, shape) {
            return Some(unit);
        }
    }
    None
}

/// The unit at the deep key `k0` covered by levels `c` (see
/// [`runs_merge_unit`]), or `None` when no two of them fit.
fn unit_at<'g, 'p>(
    k0: &[u8],
    c: &[u8],
    occupied: &Occupied<'_>,
    gens: &'g BTreeMap<u8, Gen<'p>>,
    shape: &BulkShape,
) -> Option<(Vec<ManifestEntry>, u8)> {
    // Each level's readable segment covering k0 (`None`: not readable now)
    // and its bytes from k0 on.
    let seed = |l: u8| -> Option<&'g Placed<'p>> {
        gens.get(&l)?
            .segs
            .iter()
            .find(|p| p.tag.lo.as_slice() <= k0 && k0 <= p.tag.hi.as_slice())
    };
    // Ranked by all of the level's bytes from k0 on, readable or not
    // (review S1): readable bytes alone would rank a mostly non-local large
    // level as small and rewrite it piece by piece.
    let right = |l: u8| -> u64 {
        gens.get(&l).map_or(0, |g| {
            g.sized
                .iter()
                .filter(|(hi, _)| *hi >= k0)
                .map(|(_, b)| *b)
                .sum()
        })
    };
    let mut ranked: Vec<u8> = c.iter().copied().filter(|l| seed(*l).is_some()).collect();
    ranked.sort_by_key(|l| (right(*l), *l));
    // The minimal unit of a set of levels: seeds + T-closure.
    let minimal = |set: &[u8]| -> Option<Vec<&'g Placed<'p>>> {
        let target = *set.iter().min()?;
        let seeds: Vec<&'g Placed<'p>> = set.iter().filter_map(|l| seed(*l)).collect();
        close_unit(&seeds, target, occupied, gens, shape)
    };
    // Greedy, smallest first: up to RUNS_MERGE levels whose minimal unit
    // fits; the anchor (first level) moves on when it pairs with none.
    let mut set: Vec<u8> = Vec::new();
    for (i, anchor) in ranked.iter().enumerate() {
        set = vec![*anchor];
        for l in &ranked[i + 1..] {
            if set.len() == RUNS_MERGE {
                break;
            }
            set.push(*l);
            if minimal(&set).is_none() {
                set.pop();
            }
        }
        if set.len() >= 2 {
            break;
        }
    }
    if set.len() < 2 {
        return None;
    }
    let target = *set.iter().min()?;
    let mut chosen: Vec<&'g Placed<'p>> = set.iter().filter_map(|l| seed(*l)).collect();
    let mut unit = minimal(&set)?;
    // Grow in key order over the chosen levels' segments from k0 on.
    let mut pool: Vec<&'g Placed<'p>> = set
        .iter()
        .filter_map(|l| gens.get(l))
        .flat_map(|g| g.segs.iter())
        .filter(|p| p.tag.hi.as_slice() >= k0)
        .collect();
    pool.sort_by(|a, b| a.tag.lo.cmp(&b.tag.lo).then(a.tag.level.cmp(&b.tag.level)));
    for p in pool {
        if unit
            .iter()
            .any(|q| q.entry.segment_id == p.entry.segment_id)
        {
            continue;
        }
        chosen.push(p);
        match close_unit(&chosen, target, occupied, gens, shape) {
            Some(u) => unit = u,
            None => break,
        }
    }
    Some((unit.into_iter().map(|p| p.entry.clone()).collect(), target))
}

/// `base` plus every segment of level `target` overlapping its key span
/// (the T-closure), if each of those is readable now and the unit fits the
/// job bound and the fan-in.
fn close_unit<'g, 'p>(
    base: &[&'g Placed<'p>],
    target: u8,
    occupied: &Occupied<'_>,
    gens: &'g BTreeMap<u8, Gen<'p>>,
    shape: &BulkShape,
) -> Option<Vec<&'g Placed<'p>>> {
    let lo = base.iter().map(|p| p.tag.lo.as_slice()).min()?;
    let hi = base.iter().map(|p| p.tag.hi.as_slice()).max()?;
    let overlap = |a: &[u8], b: &[u8]| a <= hi && lo <= b;
    let readable: Vec<&'g Placed<'p>> = gens
        .get(&target)
        .map(|g| {
            g.segs
                .iter()
                .filter(|p| overlap(&p.tag.lo, &p.tag.hi))
                .collect()
        })
        .unwrap_or_default();
    // A target segment overlapping the span that is not readable now
    // blocks the unit: left in place it would overlap the outputs.
    let all = occupied
        .get(&target)
        .map_or(0, |v| v.iter().filter(|(a, b)| overlap(a, b)).count());
    if readable.len() != all {
        return None;
    }
    let mut unit: Vec<&'g Placed<'p>> = base.to_vec();
    for p in readable {
        if !unit
            .iter()
            .any(|q| q.entry.segment_id == p.entry.segment_id)
        {
            unit.push(p);
        }
    }
    let bytes: u64 = unit.iter().map(|p| p.bytes).sum();
    (bytes <= shape.job_max && unit.len() <= shape.fan_in).then_some(unit)
}

/// Legacy segments, oldest first, within the rewrite budget, the job bound
/// and the fan-in cap, into `level` (`None`: no level free).
fn legacy_rewrite(
    policy: &CompactionPolicy,
    shape: &BulkShape,
    legacy: &[(&ManifestEntry, Option<u64>)],
    level: Option<u8>,
    _epoch: u32,
) -> Option<(Vec<ManifestEntry>, u8)> {
    let level = level?;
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
        // Legacy inputs are unsorted: read hydrated, never streamed.
        if inputs.len() >= shape.fan_in
            || total.saturating_add(*bytes) > shape.hydrated_max.min(budget)
        {
            break;
        }
        total += bytes;
        inputs.push((*e).clone());
    }
    (!inputs.is_empty()).then_some((inputs, level))
}

// ─── Observation: the cold clock, gauges and the flushed-bytes counter ───

/// Manifest versions of one namespace with the instant this process first
/// saw each, to tell which flushes are older than the cold period.
///
/// A flush's arrival version `a` is the manifest version it was written
/// under; the manifest it publishes has version `a + 1`, so any manifest
/// seen with version `v > a` already held it. With `(v, t)` recorded,
/// every flush with `a < v` landed before `t`. Restart forgets the clock:
/// the first observation then dates everything to the restart (late, never
/// early).
#[derive(Debug, Default, Clone)]
pub struct ColdClock {
    seen: VecDeque<(u64, Instant)>,
}

/// Most entries kept per namespace; beyond it the closest-spaced entry is
/// dropped. Spread over a cold window that dates a version at most ~2 x
/// cold / 256 late (4.7 s at 10 min), below the default 30 s scheduler
/// interval that already bounds it.
const CLOCK_MAX_ENTRIES: usize = 256;

impl ColdClock {
    /// Record `version` seen at `now`; return the version below which every
    /// flush is at least `cold` old.
    pub fn observe(&mut self, version: u64, now: Instant, cold: Duration) -> Option<u64> {
        match self.seen.back() {
            Some((v, _)) if version < *v => {
                // The namespace was recreated: start over.
                self.seen.clear();
                self.seen.push_back((version, now));
            }
            Some((v, _)) if version == *v => {}
            _ => self.seen.push_back((version, now)),
        }
        while self.seen.len() >= 2 && now.saturating_duration_since(self.seen[1].1) >= cold {
            self.seen.pop_front();
        }
        if self.seen.len() > CLOCK_MAX_ENTRIES {
            // Thin by time: drop the interior entry whose neighbours are
            // closest together, so the kept entries stay spread over the
            // window and the front keeps advancing at any observation rate.
            // The dropped entry's versions are then dated by its successor
            // (late, never early). One entry in, at most one out: O(n).
            let gap = |i: usize| {
                self.seen[i + 1]
                    .1
                    .saturating_duration_since(self.seen[i - 1].1)
            };
            if let Some(i) = (1..self.seen.len() - 1).min_by_key(|&i| gap(i)) {
                self.seen.remove(i);
            }
        }
        self.seen
            .front()
            .filter(|(_, t)| now.saturating_duration_since(*t) >= cold)
            .map(|(v, _)| *v)
    }

    pub fn len(&self) -> usize {
        self.seen.len()
    }

    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }
}

/// Per-namespace gauges of the last observation (`/metrics`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BulkGauges {
    /// Level-0 (unsorted) bytes.
    pub unsorted_bytes: u64,
    /// Unsorted bytes of the largest key range (overlap component).
    pub max_range_unsorted_bytes: u64,
    /// Key ranges (overlap components) of level 0.
    pub ranges: u64,
    /// Segments per level of the current epoch (level 0 = unsorted runs,
    /// >= 1 = sorted generations).
    pub segments_per_level: BTreeMap<u8, u64>,
    /// Sorted generations (levels >= 1 holding a segment).
    pub generations: u64,
}

struct NsState {
    clock: ColdClock,
    /// Highest flush arrival version counted into the flushed bytes.
    flushed_upto: Option<u64>,
    gauges: BulkGauges,
    updated: Instant,
}

fn registry() -> &'static Mutex<HashMap<String, NsState>> {
    static R: OnceLock<Mutex<HashMap<String, NsState>>> = OnceLock::new();
    R.get_or_init(Default::default)
}

static FLUSHED_BYTES: AtomicU64 = AtomicU64::new(0);

/// Gauges of a namespace not observed for this long are dropped (deleted
/// or moved namespaces).
const GAUGE_TTL: Duration = Duration::from_secs(3600);

/// The gauges of `manifest` under `epoch`.
pub fn gauges_of(manifest: &Manifest) -> BulkGauges {
    let Some(spec) = sort_spec(manifest) else {
        return BulkGauges::default();
    };
    let mut g = BulkGauges::default();
    let mut runs = Vec::new();
    for e in &manifest.segments {
        let Some(t) = e.level.as_ref().filter(|t| t.epoch == spec.epoch) else {
            continue;
        };
        *g.segments_per_level.entry(t.level).or_default() += 1;
        if t.level == 0 {
            let bytes = e.size_bytes.unwrap_or(0);
            g.unsorted_bytes += bytes;
            runs.push(Run {
                lo: &t.lo,
                hi: &t.hi,
                newest: 0,
                bytes,
                placed: None,
            });
        }
    }
    let comps = components(runs);
    g.ranges = comps.len() as u64;
    g.max_range_unsorted_bytes = comps.iter().map(|c| c.bytes).max().unwrap_or(0);
    g.generations = g.segments_per_level.keys().filter(|l| **l >= 1).count() as u64;
    g
}

/// The scheduler's per-namespace observation in bulk mode (every tick and
/// pass): dates the manifest version for the cold trigger, counts newly
/// seen flush bytes (the WA denominator), refreshes the gauges, and
/// returns the `cold_before_version` for the policy.
///
/// Memory: per observed namespace one clock (<= [`CLOCK_MAX_ENTRIES`] x
/// 24 B, in practice cold / tick + 2 entries) and one gauge set (a few
/// levels); dropped after [`GAUGE_TTL`] unobserved.
pub fn observe(
    namespace: &str,
    manifest: &Manifest,
    policy: &BulkPolicy,
    now: Instant,
) -> Option<u64> {
    let gauges = gauges_of(manifest);
    let mut reg = registry().lock().unwrap();
    reg.retain(|_, s| now.saturating_duration_since(s.updated) < GAUGE_TTL);
    let st = reg.entry(namespace.to_string()).or_insert_with(|| NsState {
        clock: ColdClock::default(),
        flushed_upto: None,
        gauges: BulkGauges::default(),
        updated: now,
    });
    let mut newest = st.flushed_upto;
    let mut added = 0u64;
    for e in &manifest.segments {
        if let Some([a, b]) = e.arrival {
            if a == b && st.flushed_upto.is_none_or(|u| a > u) {
                added += e.size_bytes.unwrap_or(0);
                newest = Some(newest.map_or(a, |n| n.max(a)));
            }
        }
    }
    st.flushed_upto = newest;
    FLUSHED_BYTES.fetch_add(added, Ordering::Relaxed);
    st.gauges = gauges;
    st.updated = now;
    st.clock
        .observe(manifest.version, now, Duration::from_millis(policy.cold_ms))
}

/// Flush bytes this process has seen arrive in bulk-mode namespaces (each
/// flush counted once, when first observed).
pub fn flushed_bytes_total() -> u64 {
    FLUSHED_BYTES.load(Ordering::Relaxed)
}

/// The last gauges of every observed namespace, by name.
pub fn gauges_snapshot() -> Vec<(String, BulkGauges)> {
    let reg = registry().lock().unwrap();
    let mut v: Vec<(String, BulkGauges)> = reg
        .iter()
        .map(|(k, s)| (k.clone(), s.gauges.clone()))
        .collect();
    v.sort_by(|a, b| a.0.cmp(&b.0));
    v
}

#[cfg(test)]
mod tests;
