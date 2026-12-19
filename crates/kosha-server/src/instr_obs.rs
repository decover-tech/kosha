//! Test-branch observability for the staging load test (perf/latency-instrumentation
//! only; never PR'd to main). Adds what `instr_metrics` and `metrics` did not
//! already export, so every load-test sample can be explained:
//!
//! - memory PEAKS between scrapes (a background sampler keeps a max since the
//!   last `/metrics` and a high-water mark since start),
//! - cache figures not exported before (W-TinyLFU admission, filter-set cache,
//!   term-maxima sidecar cache, warm-up coverage),
//! - segment layout per namespace (levels, L0, key-range overlap, backlog) for
//!   namespaces under `KOSHA_INSTR_NAMESPACE_PREFIX` only, plus pod totals,
//! - latency histograms by search kind and consistency, time-to-searchable,
//!   compaction / layout rewrite / G4 build durations and bytes,
//! - work-in-progress gauges (flushes, merges, rewrites, G4 builds),
//! - S3 GET/PUT counts and bytes by purpose,
//! - structured `instr: event=compaction_job` / `layout_rewrite` / `g4_build` lines.
//!
//! Recording is relaxed atomics; everything that walks state runs at scrape
//! time or on the sampler thread. Nothing here changes behaviour or a default.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeMetric};
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::metrics::gauge::ConstGauge;
use prometheus_client::metrics::MetricType;

use crate::metrics::AtomicHistogram;

// ─── encode helpers ─────────────────────────────────────────────────────────

fn counter(e: &mut DescriptorEncoder, name: &str, help: &str, v: u64) -> std::fmt::Result {
    let m = ConstCounter::new(v);
    m.encode(e.encode_descriptor(name, help, None, m.metric_type())?)
}

fn gauge(e: &mut DescriptorEncoder, name: &str, help: &str, v: i64) -> std::fmt::Result {
    let m = ConstGauge::new(v);
    m.encode(e.encode_descriptor(name, help, None, m.metric_type())?)
}

fn counters(
    e: &mut DescriptorEncoder,
    name: &str,
    help: &str,
    label: &str,
    values: &[(&str, u64)],
) -> std::fmt::Result {
    let mut f = e.encode_descriptor(name, help, None, MetricType::Counter)?;
    for (value, v) in values {
        ConstCounter::new(*v).encode(f.encode_family(&[(label, *value)])?)?;
    }
    Ok(())
}

fn gauges(
    e: &mut DescriptorEncoder,
    name: &str,
    help: &str,
    label: &str,
    values: &[(&str, i64)],
) -> std::fmt::Result {
    let mut f = e.encode_descriptor(name, help, None, MetricType::Gauge)?;
    for (value, v) in values {
        ConstGauge::new(*v).encode(f.encode_family(&[(label, *value)])?)?;
    }
    Ok(())
}

fn histograms(
    e: &mut DescriptorEncoder,
    name: &str,
    help: &str,
    label: &str,
    values: &[(&str, &AtomicHistogram)],
) -> std::fmt::Result {
    let mut f = e.encode_descriptor(name, help, None, MetricType::Histogram)?;
    for (value, h) in values {
        h.encode(f.encode_family(&[(label, *value)])?)?;
    }
    Ok(())
}

fn histogram(
    e: &mut DescriptorEncoder,
    name: &str,
    help: &str,
    h: &AtomicHistogram,
) -> std::fmt::Result {
    h.encode(e.encode_descriptor(name, help, None, MetricType::Histogram)?)
}

fn load(a: &AtomicU64) -> u64 {
    a.load(Ordering::Relaxed)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(default)
}

// ─── (2) memory peaks ───────────────────────────────────────────────────────

/// What the peak sampler tracks, in [`Peak::ALL`] order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Peak {
    ProcessResident,
    ProcessResidentAnon,
    AllocatorAllocated,
    AllocatorResident,
    LedgerLive,
    LedgerReserved,
    LedgerCommitted,
    SegmentCache,
    LedgerPinnedUncached,
    CompactionReserved,
}

impl Peak {
    pub(crate) const ALL: [Peak; 10] = [
        Peak::ProcessResident,
        Peak::ProcessResidentAnon,
        Peak::AllocatorAllocated,
        Peak::AllocatorResident,
        Peak::LedgerLive,
        Peak::LedgerReserved,
        Peak::LedgerCommitted,
        Peak::SegmentCache,
        Peak::LedgerPinnedUncached,
        Peak::CompactionReserved,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Peak::ProcessResident => "process_resident",
            Peak::ProcessResidentAnon => "process_resident_anon",
            Peak::AllocatorAllocated => "allocator_allocated",
            Peak::AllocatorResident => "allocator_resident",
            Peak::LedgerLive => "ledger_live",
            Peak::LedgerReserved => "ledger_reserved",
            Peak::LedgerCommitted => "ledger_live_plus_reserved",
            Peak::SegmentCache => "segment_cache",
            Peak::LedgerPinnedUncached => "ledger_pinned_uncached",
            Peak::CompactionReserved => "compaction_reserved",
        }
    }
}

const N_PEAKS: usize = Peak::ALL.len();

/// Max since the last scrape (swapped to 0 by the scrape) and since start.
pub(crate) struct Peaks {
    window: [AtomicU64; N_PEAKS],
    high_water: [AtomicU64; N_PEAKS],
    samples: AtomicU64,
}

impl Peaks {
    const fn new() -> Self {
        Self {
            window: [const { AtomicU64::new(0) }; N_PEAKS],
            high_water: [const { AtomicU64::new(0) }; N_PEAKS],
            samples: AtomicU64::new(0),
        }
    }

    pub(crate) fn observe(&self, values: &[u64; N_PEAKS]) {
        for (i, v) in values.iter().enumerate() {
            self.window[i].fetch_max(*v, Ordering::Relaxed);
            self.high_water[i].fetch_max(*v, Ordering::Relaxed);
        }
        self.samples.fetch_add(1, Ordering::Relaxed);
    }

    /// The window maxima, reset to 0 for the next window.
    pub(crate) fn take_window(&self) -> [u64; N_PEAKS] {
        std::array::from_fn(|i| self.window[i].swap(0, Ordering::Relaxed))
    }

    fn high_water(&self) -> [u64; N_PEAKS] {
        std::array::from_fn(|i| load(&self.high_water[i]))
    }
}

static PEAKS: Peaks = Peaks::new();
/// The last window taken by a scrape, encoded by the collector.
static LAST_WINDOW: Mutex<[u64; N_PEAKS]> = Mutex::new([0; N_PEAKS]);

fn sample_values(state: &crate::AppState) -> [u64; N_PEAKS] {
    let mem = crate::memory::stats();
    let ledger = state.searcher.ledger_figures();
    let cache = state.searcher.segment_cache_bytes();
    let mut v = [0u64; N_PEAKS];
    v[Peak::ProcessResident as usize] = mem.process_resident;
    v[Peak::ProcessResidentAnon as usize] = mem.process_resident_anon;
    v[Peak::AllocatorAllocated as usize] = mem.allocated;
    v[Peak::AllocatorResident as usize] = mem.allocator_resident;
    v[Peak::LedgerLive as usize] = ledger.live;
    v[Peak::LedgerReserved as usize] = ledger.reserved;
    v[Peak::LedgerCommitted as usize] = ledger.live.saturating_add(ledger.reserved);
    v[Peak::SegmentCache as usize] = cache;
    v[Peak::LedgerPinnedUncached as usize] = ledger.live.saturating_sub(cache);
    v[Peak::CompactionReserved as usize] = state.compaction_memory.reserved_now();
    v
}

/// `KOSHA_INSTR_PEAK_SAMPLE_MS` (default 250, 0 = off): sample memory this
/// often so a 15-30 s scrape still sees short spikes.
pub(crate) fn spawn_peak_sampler(state: &Arc<crate::AppState>) {
    let ms = env_u64("KOSHA_INSTR_PEAK_SAMPLE_MS", 250);
    if ms == 0 {
        return;
    }
    let weak = Arc::downgrade(state);
    let _ = std::thread::Builder::new()
        .name("kosha-instr-peaks".into())
        .spawn(move || loop {
            std::thread::sleep(Duration::from_millis(ms));
            let Some(state) = weak.upgrade() else {
                return;
            };
            PEAKS.observe(&sample_values(&state));
        });
}

// ─── (1) caches read at scrape time ─────────────────────────────────────────

/// Scrape-time figures the collector cannot reach without `AppState`.
#[derive(Debug, Default, Clone)]
struct ScrapeState {
    policy: kosha_query::SegmentCachePolicyStats,
    policy_name: &'static str,
    segment_cache_entries: u64,
    layout: Vec<LayoutRow>,
    layout_totals: LayoutTotals,
}

static SCRAPE: LazyLock<Mutex<ScrapeState>> = LazyLock::new(Default::default);

/// Called by `GET /metrics` before rendering: takes the peak window (one
/// fresh sample first, so a window is never empty) and reads the figures that
/// need `AppState`.
pub(crate) fn on_scrape(state: &crate::AppState) {
    PEAKS.observe(&sample_values(state));
    *LAST_WINDOW.lock().unwrap() = PEAKS.take_window();
    let layout = layout_rows(state);
    let mut s = SCRAPE.lock().unwrap();
    s.policy = state.searcher.segment_cache_policy_stats();
    s.policy_name = match state.searcher.segment_cache_policy() {
        kosha_query::SegmentCachePolicy::Lru => "lru",
        kosha_query::SegmentCachePolicy::WTinyLfu => "wtinylfu",
    };
    s.segment_cache_entries = state.searcher.segment_cache_len() as u64;
    *TERM_MAXIMA_SCRAPE.lock().unwrap() = Some(state.searcher.term_maxima_cache_stats());
    s.layout_totals = layout.1;
    s.layout = layout.0;
}

// ─── (3) segment layout ─────────────────────────────────────────────────────

/// One namespace's layout gauges (only under the prefix filter).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct LayoutRow {
    pub namespace: String,
    pub segments: u64,
    /// Segments per [`level_index`] slot: 0 = legacy (no level tag, every
    /// segment with layout compaction off), 1 + n = level n (slot 1 = L0).
    pub per_level: Vec<u64>,
    /// Pairs of sorted-run (level >= 1) segments whose key ranges overlap.
    pub overlapping_pairs: u64,
    /// Mergeable segments when the namespace needs compaction now
    /// (`kosha_write::needs_compaction`), else 0.
    pub backlog: u64,
}

/// Pod-wide sums over every namespace (always exported, no namespace label).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LayoutTotals {
    pub namespaces: u64,
    pub l0_segments: u64,
    pub l0_max: u64,
    pub overlapping_pairs: u64,
    pub backlog: u64,
}

/// `KOSHA_INSTR_NAMESPACE_PREFIX` (unset/empty = no per-namespace series):
/// namespaces whose internal `tenant/namespace` id starts with it get
/// namespace-labelled layout gauges, capped at `KOSHA_INSTR_NAMESPACE_MAX`
/// (default 20, largest first).
fn namespace_prefix() -> Option<String> {
    std::env::var("KOSHA_INSTR_NAMESPACE_PREFIX")
        .ok()
        .filter(|p| !p.is_empty())
}

fn layout_rows(state: &crate::AppState) -> (Vec<LayoutRow>, LayoutTotals) {
    let prefix = namespace_prefix();
    let cap = env_u64("KOSHA_INSTR_NAMESPACE_MAX", 20) as usize;
    let mut rows = Vec::new();
    let mut totals = LayoutTotals::default();
    let policy = state.indexer.compaction_policy();
    for ns in state.indexer.namespaces() {
        let Some(manifest) = state.indexer.manifest_shared(&ns) else {
            continue;
        };
        let mut row = layout_of(&ns.0, &manifest);
        // Phase D: the namespace's own scope (out of scope = main's selector).
        let policy = policy.scoped(&ns.0);
        if kosha_write::needs_compaction(&manifest, &policy) {
            row.backlog =
                kosha_write::compaction::mergeable_segment_count(&manifest, &policy) as u64;
        }
        let l0 = row.per_level.get(1).copied().unwrap_or(0);
        totals.namespaces += 1;
        totals.l0_segments += l0;
        totals.l0_max = totals.l0_max.max(l0);
        totals.overlapping_pairs += row.overlapping_pairs;
        totals.backlog += row.backlog;
        if prefix.as_deref().is_some_and(|p| ns.0.starts_with(p)) {
            rows.push(row);
        }
    }
    rows.sort_by(|a, b| {
        b.segments
            .cmp(&a.segments)
            .then_with(|| a.namespace.cmp(&b.namespace))
    });
    rows.truncate(cap);
    (rows, totals)
}

/// Layout of one manifest: segments per [`level_index`] slot, and pairs of
/// segments in the same sorted run (same epoch and level >= 1) whose key
/// ranges overlap (0 when the planner keeps runs disjoint). `backlog` is
/// filled by the caller, which has the compaction policy.
/// Sorted runs keyed by `(epoch, level)`, each as its segments' `(lo, hi)`.
type Runs<'a> = std::collections::BTreeMap<(u32, u8), Vec<(&'a [u8], &'a [u8])>>;

pub(crate) fn layout_of(namespace: &str, manifest: &kosha_core::Manifest) -> LayoutRow {
    let mut per_level: Vec<u64> = Vec::new();
    // Sorted runs (level >= 1), keyed by (epoch, level), as (lo, hi).
    let mut runs: Runs<'_> = Default::default();
    for e in &manifest.segments {
        let idx = level_index(e.level.as_ref());
        if per_level.len() <= idx {
            per_level.resize(idx + 1, 0);
        }
        per_level[idx] += 1;
        if let Some(tag) = e.level.as_ref().filter(|t| t.level >= 1) {
            runs.entry((tag.epoch, tag.level))
                .or_default()
                .push((tag.lo.as_slice(), tag.hi.as_slice()));
        }
    }
    let overlapping_pairs = runs.values_mut().map(|r| overlapping_pairs(r)).sum();
    LayoutRow {
        namespace: namespace.to_string(),
        segments: manifest.segments.len() as u64,
        per_level,
        overlapping_pairs,
        backlog: 0,
    }
}

/// Slot of a segment in [`LayoutRow::per_level`]: 0 = legacy (no level tag),
/// 1 + level otherwise (so L0 is slot 1).
pub(crate) fn level_index(tag: Option<&kosha_core::layout::LevelTag>) -> usize {
    tag.map_or(0, |t| 1 + t.level as usize)
}

/// Label of a [`level_index`] slot.
fn level_label(idx: usize) -> String {
    if idx == 0 {
        "legacy".to_string()
    } else {
        format!("L{}", idx - 1)
    }
}

/// Pairs of inclusive ranges that intersect (a sorted run should have none).
/// Sort by `lo`, then each range overlaps every later range whose `lo` is
/// within its `hi`: O(n log n + pairs).
pub(crate) fn overlapping_pairs(ranges: &mut [(&[u8], &[u8])]) -> u64 {
    ranges.sort();
    let mut pairs = 0u64;
    for i in 0..ranges.len() {
        let hi = ranges[i].1;
        for r in &ranges[i + 1..] {
            if r.0 <= hi {
                pairs += 1;
            } else {
                break;
            }
        }
    }
    pairs
}

// ─── (4)(5)(7) compaction, layout rewrite, G4, flush ────────────────────────

/// Work in progress, `[flush, merge, rewrite, g4_build, publish]`.
static IN_PROGRESS: [AtomicI64; 5] = [const { AtomicI64::new(0) }; 5];
const IN_PROGRESS_NAMES: [&str; 5] = ["flush", "merge", "rewrite", "g4_build", "publish"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Work {
    Flush = 0,
    Merge = 1,
    Rewrite = 2,
    G4Build = 3,
    Publish = 4,
}

/// Counts one unit of `work` in progress until dropped.
pub(crate) struct InProgress(Work);

impl InProgress {
    pub(crate) fn start(work: Work) -> Self {
        IN_PROGRESS[work as usize].fetch_add(1, Ordering::Relaxed);
        Self(work)
    }
}

impl Drop for InProgress {
    fn drop(&mut self) {
        IN_PROGRESS[self.0 as usize].fetch_sub(1, Ordering::Relaxed);
    }
}

/// Compaction group kinds (`layout_learner::job_kind`, `plain` when layout
/// compaction is off).
const KINDS: [&str; 4] = ["plain", "move", "merge", "rewrite"];

fn kind_index(kind: &str) -> usize {
    KINDS.iter().position(|k| *k == kind).unwrap_or(0)
}

struct CompactionFigures {
    /// Per kind: groups, input segments, input bytes, output segments, output bytes.
    groups: [AtomicU64; 4],
    inputs: [AtomicU64; 4],
    input_bytes: [AtomicU64; 4],
    outputs: [AtomicU64; 4],
    output_bytes: [AtomicU64; 4],
    failed: AtomicU64,
    /// Merge wall time per group, by kind.
    duration: [LazyLock<AtomicHistogram>; 4],
    /// One whole `run_compaction_job` (all groups of a pass).
    job_duration: LazyLock<AtomicHistogram>,
    jobs: [AtomicU64; 2],
    /// Layout rewrite: groups, legacy bytes rewritten, duration.
    rewrite_groups: AtomicU64,
    rewrite_legacy_bytes: AtomicU64,
    rewrite_duration: LazyLock<AtomicHistogram>,
}

static COMPACTION: CompactionFigures = CompactionFigures {
    groups: [const { AtomicU64::new(0) }; 4],
    inputs: [const { AtomicU64::new(0) }; 4],
    input_bytes: [const { AtomicU64::new(0) }; 4],
    outputs: [const { AtomicU64::new(0) }; 4],
    output_bytes: [const { AtomicU64::new(0) }; 4],
    failed: AtomicU64::new(0),
    duration: [const { LazyLock::new(AtomicHistogram::default) }; 4],
    job_duration: LazyLock::new(AtomicHistogram::default),
    jobs: [const { AtomicU64::new(0) }; 2],
    rewrite_groups: AtomicU64::new(0),
    rewrite_legacy_bytes: AtomicU64::new(0),
    rewrite_duration: LazyLock::new(AtomicHistogram::default),
};

/// One compaction group (merge job) that finished, for the counters and the
/// `instr: event=compaction_job` line.
#[derive(Debug, Default, Clone)]
pub(crate) struct CompactionGroup<'a> {
    pub namespace: &'a str,
    pub job: &'a str,
    pub kind: &'a str,
    pub level: Option<u8>,
    pub layout_mode: &'a str,
    /// One of [`COMPACTION_MODES`]: `plain` (no layout plan: main's
    /// levelled compaction), `arrival`, `clustered` (layout merge),
    /// `bulk` (layout merge planned by the bulk sort-once selector), `move`.
    pub mode: &'a str,
    pub planned_inputs: usize,
    pub inputs: usize,
    pub input_bytes: u64,
    pub outputs: usize,
    pub output_bytes: u64,
    pub legacy_bytes: u64,
    pub memory_reserved: u64,
    pub memory_budget: u64,
    pub admission_wait_ms: f64,
    pub hydrate_ms: f64,
    pub merge_ms: f64,
    pub publish_ms: f64,
    pub outcome: &'a str,
}

impl CompactionGroup<'_> {
    pub(crate) fn line(&self) -> String {
        format!(
            "instr: event=compaction_job ns={} job={} kind={} level={} layout_mode={} outcome={} \
             planned_inputs={} inputs={} input_bytes={} outputs={} output_bytes={} legacy_bytes={} \
             memory_reserved={} memory_budget={} admission_wait_ms={:.1} hydrate_ms={:.1} \
             merge_ms={:.1} publish_ms={:.1} write_amp_group={:.3} mode={}",
            self.namespace,
            self.job,
            self.kind,
            self.level
                .map_or_else(|| "-".to_string(), |l| l.to_string()),
            self.layout_mode,
            self.outcome,
            self.planned_inputs,
            self.inputs,
            self.input_bytes,
            self.outputs,
            self.output_bytes,
            self.legacy_bytes,
            self.memory_reserved,
            self.memory_budget,
            self.admission_wait_ms,
            self.hydrate_ms,
            self.merge_ms,
            self.publish_ms,
            if self.input_bytes == 0 {
                0.0
            } else {
                self.output_bytes as f64 / self.input_bytes as f64
            },
            self.mode,
        )
    }

    pub(crate) fn rewrite_line(&self) -> String {
        let secs = (self.merge_ms / 1e3).max(1e-9);
        format!(
            "instr: event=layout_rewrite ns={} job={} level={} legacy_bytes={} input_bytes={} \
             output_bytes={} merge_ms={:.1} mb_per_s={:.1} outcome={}",
            self.namespace,
            self.job,
            self.level
                .map_or_else(|| "-".to_string(), |l| l.to_string()),
            self.legacy_bytes,
            self.input_bytes,
            self.output_bytes,
            self.merge_ms,
            self.input_bytes as f64 / (1024.0 * 1024.0) / secs,
            self.outcome,
        )
    }
}

thread_local! {
    /// The compaction job this thread runs (for the group lines).
    static JOB: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}

/// Name the compaction job this thread is about to run.
pub(crate) fn set_compaction_job(job: &str) {
    JOB.with(|j| {
        let mut j = j.borrow_mut();
        j.clear();
        j.push_str(job);
    });
}

pub(crate) fn compaction_job() -> String {
    JOB.with(|j| {
        let j = j.borrow();
        if j.is_empty() {
            "-".to_string()
        } else {
            j.clone()
        }
    })
}

/// Compaction modes (`CompactionGroup::mode`): the job's real kind. No
/// layout plan: `plain` (main's levelled / tiered compaction). A layout plan
/// outside bulk mode: `arrival`, `clustered`, `move`. A bulk-mode plan
/// (`KOSHA_LAYOUT_COMPACTION=bulk`) by its [`BulkKind`] and trigger:
/// `tier` (level-0 fan-in), `tiered` (main's tiered rule: small namespace or
/// no free level), `bulk-size` / `bulk-cold` / `bulk-other` (a key range
/// sorted into a generation on θ, on the cold timer, or on another
/// trigger), `runs-merge`, `bulk-move`, `purge`, `rewrite`.
///
/// [`BulkKind`]: kosha_write::layout_bulk::BulkKind
pub(crate) const COMPACTION_MODES: [&str; 13] = [
    "plain",
    "arrival",
    "clustered",
    "move",
    "tier",
    "tiered",
    "bulk-size",
    "bulk-cold",
    "bulk-other",
    "runs-merge",
    "bulk-move",
    "purge",
    "rewrite",
];

/// The [`COMPACTION_MODES`] name of a bulk-mode job.
pub(crate) fn bulk_job_mode(job: &kosha_write::layout_bulk::BulkJob) -> &'static str {
    use kosha_write::layout_bulk::{BulkKind, BulkTrigger};
    match (job.kind, job.trigger) {
        (BulkKind::Tier, BulkTrigger::SmallNamespace | BulkTrigger::NoLevel) => "tiered",
        (BulkKind::Tier, _) => "tier",
        (BulkKind::Bulk, BulkTrigger::Size) => "bulk-size",
        (BulkKind::Bulk, BulkTrigger::Cold) => "bulk-cold",
        (BulkKind::Bulk, _) => "bulk-other",
        (BulkKind::RunsMerge, _) => "runs-merge",
        (BulkKind::Move, _) => "bulk-move",
        (BulkKind::Purge, _) => "purge",
        (BulkKind::Rewrite, _) => "rewrite",
    }
}

const N_MODES: usize = COMPACTION_MODES.len();

/// Per mode: `[groups, input segments, input bytes, output segments,
/// output bytes, admission wait us, memory reserved bytes, hydrate us,
/// merge us, publish us, failed]`.
static MODE_FIGURES: [[AtomicU64; 11]; N_MODES] =
    [const { [const { AtomicU64::new(0) }; 11] }; N_MODES];
static MODE_DURATION: LazyLock<[AtomicHistogram; N_MODES]> =
    LazyLock::new(|| std::array::from_fn(|_| AtomicHistogram::default()));

fn record_compaction_mode(g: &CompactionGroup<'_>) {
    let m = COMPACTION_MODES
        .iter()
        .position(|x| *x == g.mode)
        .unwrap_or(0);
    let f = &MODE_FIGURES[m];
    if g.outcome != "ok" {
        f[10].fetch_add(1, Ordering::Relaxed);
        return;
    }
    let us = |ms: f64| (ms.max(0.0) * 1e3) as u64;
    for (i, v) in [
        1,
        g.inputs as u64,
        g.input_bytes,
        g.outputs as u64,
        g.output_bytes,
        us(g.admission_wait_ms),
        g.memory_reserved,
        us(g.hydrate_ms),
        us(g.merge_ms),
        us(g.publish_ms),
    ]
    .into_iter()
    .enumerate()
    {
        f[i].fetch_add(v, Ordering::Relaxed);
    }
    MODE_DURATION[m].observe_ms(g.merge_ms);
    kosha_write::instr::record_namespace_compaction(g.namespace, g.input_bytes, g.output_bytes);
}

/// Record one finished compaction group and print its line (and a
/// `layout_rewrite` line when it rewrote legacy segments).
pub(crate) fn record_compaction_group(g: &CompactionGroup<'_>) {
    record_compaction_mode(g);
    let k = kind_index(g.kind);
    if g.outcome == "ok" {
        COMPACTION.groups[k].fetch_add(1, Ordering::Relaxed);
        COMPACTION.inputs[k].fetch_add(g.inputs as u64, Ordering::Relaxed);
        COMPACTION.input_bytes[k].fetch_add(g.input_bytes, Ordering::Relaxed);
        COMPACTION.outputs[k].fetch_add(g.outputs as u64, Ordering::Relaxed);
        COMPACTION.output_bytes[k].fetch_add(g.output_bytes, Ordering::Relaxed);
        COMPACTION.duration[k].observe_ms(g.merge_ms);
        if g.legacy_bytes > 0 {
            COMPACTION.rewrite_groups.fetch_add(1, Ordering::Relaxed);
            COMPACTION
                .rewrite_legacy_bytes
                .fetch_add(g.legacy_bytes, Ordering::Relaxed);
            COMPACTION.rewrite_duration.observe_ms(g.merge_ms);
        }
    } else {
        COMPACTION.failed.fetch_add(1, Ordering::Relaxed);
    }
    println!("{}", g.line());
    if g.legacy_bytes > 0 {
        println!("{}", g.rewrite_line());
    }
}

/// One whole compaction job (pass) ended.
pub(crate) fn record_compaction_job(elapsed: Duration, ok: bool) {
    COMPACTION.job_duration.observe_secs(elapsed.as_secs_f64());
    COMPACTION.jobs[usize::from(!ok)].fetch_add(1, Ordering::Relaxed);
}

// G4 namespace IVF builds.
static G4_DURATION: LazyLock<AtomicHistogram> = LazyLock::new(AtomicHistogram::default);
/// `[builds, peak spill bytes (sum), bytes written, fetched vector bytes, rss delta bytes]`.
static G4: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];
/// Largest spill and largest RSS of a single build since start.
static G4_MAX_SPILL: AtomicU64 = AtomicU64::new(0);
static G4_MAX_RSS: AtomicU64 = AtomicU64::new(0);

/// One finished G4 build: duration, spill high-water, bytes written,
/// vector bytes fetched, and process RSS at the end.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct G4Build {
    pub elapsed: Duration,
    pub peak_spill_bytes: u64,
    pub bytes: u64,
    pub fetched_bytes: u64,
    pub rss_start: u64,
    pub rss_peak: u64,
}

pub(crate) fn record_g4_build(b: &G4Build) {
    G4_DURATION.observe_secs(b.elapsed.as_secs_f64());
    G4[0].fetch_add(1, Ordering::Relaxed);
    G4[1].fetch_add(b.peak_spill_bytes, Ordering::Relaxed);
    G4[2].fetch_add(b.bytes, Ordering::Relaxed);
    G4[3].fetch_add(b.fetched_bytes, Ordering::Relaxed);
    G4[4].fetch_add(b.rss_peak.saturating_sub(b.rss_start), Ordering::Relaxed);
    G4_MAX_SPILL.fetch_max(b.peak_spill_bytes, Ordering::Relaxed);
    G4_MAX_RSS.fetch_max(b.rss_peak, Ordering::Relaxed);
}

/// Samples the process RSS while a G4 build runs (every 250 ms) so the
/// build line and gauges carry its peak, not just its end.
pub(crate) struct RssWatch {
    start: u64,
    peak: Arc<AtomicU64>,
    stop: Arc<std::sync::atomic::AtomicBool>,
}

impl RssWatch {
    pub(crate) fn start() -> Self {
        let start = crate::memory::stats().process_resident;
        let peak = Arc::new(AtomicU64::new(start));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (p, s) = (Arc::clone(&peak), Arc::clone(&stop));
        let _ = std::thread::Builder::new()
            .name("kosha-instr-g4-rss".into())
            .spawn(move || {
                while !s.load(Ordering::Relaxed) {
                    p.fetch_max(crate::memory::stats().process_resident, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(250));
                }
            });
        Self { start, peak, stop }
    }

    /// `(start, end, peak)` process RSS; stops the sampler.
    pub(crate) fn finish(&self) -> (u64, u64, u64) {
        self.stop.store(true, Ordering::Relaxed);
        let end = crate::memory::stats().process_resident;
        self.peak.fetch_max(end, Ordering::Relaxed);
        (self.start, end, load(&self.peak))
    }
}

impl Drop for RssWatch {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

// ─── (6) S3 by purpose ──────────────────────────────────────────────────────

/// Why an S3 transfer happened. Set by callers with [`s3_purpose`] on the
/// thread that calls the storage wrapper (the SDK's interceptor runs on
/// tokio workers, so it cannot see it); the wrapper records the logical
/// transfer when it returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum S3Purpose {
    /// Search scoring-set hydration (whole files).
    Hydrate = 0,
    /// `doc_store.offsets` sidecar fetches and re-fetches.
    Sidecar = 1,
    /// Term-maxima sidecars (G5c).
    TermMaxima = 2,
    /// Ranged page / doc-store span reads.
    Page = 3,
    /// Ranged dictionary / posting span reads.
    PostingsSpan = 4,
    /// Compaction reading its inputs.
    CompactionInput = 5,
    /// Compaction uploading its outputs.
    CompactionOutput = 6,
    /// Flush / publication uploads (segments, deletion vectors).
    FlushUpload = 7,
    /// The object-store WAL.
    Wal = 8,
    /// Warm-up passes.
    Warm = 9,
    /// G4 namespace IVF build.
    G4Build = 10,
    /// Anything not scoped.
    Other = 11,
}

pub(crate) const PURPOSES: [&str; 12] = [
    "hydrate",
    "sidecar",
    "term_maxima",
    "page",
    "postings_span",
    "compaction_input",
    "compaction_output",
    "flush_upload",
    "wal",
    "warm",
    "g4_build",
    "other",
];

thread_local! {
    static PURPOSE: std::cell::Cell<Option<S3Purpose>> = const { std::cell::Cell::new(None) };
}

/// Restores the thread's previous purpose when dropped.
pub(crate) struct PurposeScope(Option<S3Purpose>);

impl Drop for PurposeScope {
    fn drop(&mut self) {
        PURPOSE.with(|p| p.set(self.0));
        kosha_cache::instr::set_purpose(cache_slot(self.0));
    }
}

/// The disk cache's admission slot for `purpose` (instr: bytes the cache
/// admits on this thread count under it; 0 = untagged).
fn cache_slot(purpose: Option<S3Purpose>) -> u8 {
    purpose.map_or(0, |p| p as u8 + 1)
}

/// Tag S3 transfers on this thread with `purpose` until the guard drops.
pub(crate) fn s3_purpose(purpose: S3Purpose) -> PurposeScope {
    kosha_cache::instr::set_purpose(cache_slot(Some(purpose)));
    PurposeScope(PURPOSE.with(|p| p.replace(Some(purpose))))
}

/// [`s3_purpose`] unless an enclosing scope already set one (so a compaction
/// scope wins over the generic publish scope it calls into).
pub(crate) fn s3_purpose_if_unset(purpose: S3Purpose) -> PurposeScope {
    PurposeScope(PURPOSE.with(|p| {
        let prev = p.get();
        if prev.is_none() {
            p.set(Some(purpose));
            kosha_cache::instr::set_purpose(cache_slot(Some(purpose)));
        }
        prev
    }))
}

/// `[op: get, put][purpose]` objects and bytes.
static S3_OBJECTS: [[AtomicU64; 12]; 2] = [const { [const { AtomicU64::new(0) }; 12] }; 2];
static S3_BYTES: [[AtomicU64; 12]; 2] = [const { [const { AtomicU64::new(0) }; 12] }; 2];

/// One logical transfer batch finished: `objects` objects (or ranges) moved
/// `bytes`, under the thread's purpose, else `default`.
pub(crate) fn record_s3(put: bool, default: S3Purpose, objects: u64, bytes: u64) {
    if objects == 0 && bytes == 0 {
        return;
    }
    let purpose = PURPOSE.with(|p| p.get()).unwrap_or(default);
    let op = usize::from(put);
    S3_OBJECTS[op][purpose as usize].fetch_add(objects, Ordering::Relaxed);
    S3_BYTES[op][purpose as usize].fetch_add(bytes, Ordering::Relaxed);
}

// ─── (4) search latency by kind and consistency ─────────────────────────────

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SearchKind {
    Keyword = 0,
    FilterOnly = 1,
    Knn = 2,
    Hybrid = 3,
    IdPage = 4,
    Get = 5,
}

const KINDS_SEARCH: [&str; 6] = ["keyword", "filter_only", "knn", "hybrid", "id_page", "get"];

impl SearchKind {
    pub(crate) fn as_str(self) -> &'static str {
        KINDS_SEARCH[self as usize]
    }
}

fn is_id_field(f: &str) -> bool {
    matches!(f, "id" | "_id")
}

/// Classify a parsed query by shape: kNN + text = hybrid; an `ids` filter
/// or a `term(s)` filter on `id`/`_id` alone = get; a leading sort on
/// `id`/`_id` with no text = id page.
pub(crate) fn classify(q: &kosha_core::SearchQuery) -> SearchKind {
    let text = !q.query_text.trim().is_empty()
        || q.wildcard.is_some()
        || q.fuzzy.is_some()
        || q.match_phrase.is_some()
        || q.match_bool_prefix.is_some();
    let knn = q.knn.is_some() || q.sparse_knn.is_some();
    match (knn, text) {
        (true, true) => return SearchKind::Hybrid,
        (true, false) => return SearchKind::Knn,
        (false, true) => return SearchKind::Keyword,
        _ => {}
    }
    use kosha_core::FilterClause as F;
    let get = match &q.filter {
        Some(F::Ids { .. }) => true,
        Some(F::Term { term }) => term.len() == 1 && term.keys().all(|k| is_id_field(k)),
        Some(F::Terms { terms }) => terms.len() == 1 && terms.keys().all(|k| is_id_field(k)),
        _ => false,
    };
    if get {
        return SearchKind::Get;
    }
    let id_sorted = q
        .sort
        .first()
        .is_some_and(|s| s.fields.len() == 1 && s.fields.keys().all(|k| is_id_field(k)));
    if id_sorted {
        SearchKind::IdPage
    } else {
        SearchKind::FilterOnly
    }
}

thread_local! {
    /// The search this handler thread is serving: `(kind, strong)`.
    static CURRENT: std::cell::Cell<Option<(SearchKind, bool)>> = const { std::cell::Cell::new(None) };
}

/// The handler classified its search (`strong`: consistency strong).
pub(crate) fn set_current_search(kind: SearchKind, strong: bool) {
    CURRENT.with(|c| c.set(Some((kind, strong))));
}

pub(crate) fn take_current_search() -> Option<(SearchKind, bool)> {
    CURRENT.with(|c| c.take())
}

fn current_search() -> Option<(SearchKind, bool)> {
    CURRENT.with(|c| c.get())
}

/// The kind of the search this thread serves (instr_attr's stage label).
pub(crate) fn current_search_kind() -> Option<SearchKind> {
    current_search().map(|(k, _)| k)
}

/// `[kind][eventual, strong]`; searches never classified (errors before
/// parsing, msearch envelopes) are not observed.
static SEARCH_DURATION: LazyLock<[[AtomicHistogram; 2]; 6]> =
    LazyLock::new(|| std::array::from_fn(|_| std::array::from_fn(|_| AtomicHistogram::default())));

/// A search that answered 200 in `secs`.
pub(crate) fn record_search_latency(kind: SearchKind, strong: bool, secs: f64) {
    SEARCH_DURATION[kind as usize][usize::from(strong)].observe_secs(secs);
}

// ─── (3) per-search segment outcomes ────────────────────────────────────────

const SEGMENT_OUTCOMES: [&str; 12] = [
    "opened_cold",
    "opened_cached",
    "pruned_by_time",
    "pruned_by_key",
    "pruned_by_bloom",
    "pruned_knn",
    "skipped_topk",
    "skipped_unopened",
    "no_filter_match",
    "id_order",
    "id_lookup",
    "page",
];
static SEGMENTS: [AtomicU64; 12] = [const { AtomicU64::new(0) }; 12];

pub(crate) fn record_search_segments(p: &kosha_query::SearchPhaseStats) {
    let v = [
        p.open_cold,
        p.open_cached,
        p.segments_pruned_by_time,
        p.segments_pruned_by_key,
        p.segments_pruned_by_bloom,
        p.knn_segments_pruned,
        p.wand_segments_skipped,
        p.wand_segments_skipped_unopened,
        p.segments_opened_no_filter_match,
        p.id_order_segments,
        p.id_lookup_segments,
        p.page_segments.len(),
    ];
    for (c, n) in SEGMENTS.iter().zip(v) {
        if n > 0 {
            c.fetch_add(n as u64, Ordering::Relaxed);
        }
    }
}

/// Fields appended to the `search timing:` line: the search's kind and
/// consistency, the segment outcomes the line did not carry (or carried
/// only when non-zero), and the pod's work in progress at log time.
pub(crate) fn timing_suffix(p: &kosha_query::SearchPhaseStats) -> String {
    let (kind, consistency) = match current_search() {
        Some((k, strong)) => (k.as_str(), if strong { "strong" } else { "eventual" }),
        None => ("-", "-"),
    };
    let wip = |w: Work| IN_PROGRESS[w as usize].load(Ordering::Relaxed);
    let flushes = kosha_write::instr::flush_figures().0;
    format!(
        " kind={kind} consistency={consistency} pruned_by_time={} pruned_by_key={} \
         pruned_by_bloom={} wand_skipped_unopened={} wand_ceiling_summaries={} \
         id_order_segments={} id_lookup_segments={} page_segments={} \
         wip_flushes={flushes} wip_merges={} wip_rewrites={} wip_g4_builds={} wip_publishes={}",
        p.segments_pruned_by_time,
        p.segments_pruned_by_key,
        p.segments_pruned_by_bloom,
        p.wand_segments_skipped_unopened,
        p.wand_ceiling_summaries,
        p.id_order_segments,
        p.id_lookup_segments,
        p.page_segments.len(),
        wip(Work::Merge),
        wip(Work::Rewrite),
        wip(Work::G4Build),
        wip(Work::Publish),
    )
}

// ─── (1) warm-up coverage ───────────────────────────────────────────────────

/// Segment-cache warm: `[opened, already_cached, opened_bytes, incomplete,
/// failed, backed_off]`; file warm passes: `[passes, warmed_items,
/// warmed_bytes, skipped_items, skipped_bytes, fetched_files, fetched_bytes]`.
static WARM_SEGMENTS: [AtomicU64; 6] = [const { AtomicU64::new(0) }; 6];
static WARM_PASSES: [AtomicU64; 7] = [const { AtomicU64::new(0) }; 7];

pub(crate) fn record_warm_segments(
    opened: usize,
    already_cached: usize,
    bytes: u64,
    incomplete: usize,
    failed: usize,
    backed_off: usize,
) {
    for (c, v) in WARM_SEGMENTS.iter().zip([
        opened as u64,
        already_cached as u64,
        bytes,
        incomplete as u64,
        failed as u64,
        backed_off as u64,
    ]) {
        c.fetch_add(v, Ordering::Relaxed);
    }
}

pub(crate) fn record_warm_pass(r: &crate::warm::WarmReport) {
    for (c, v) in WARM_PASSES.iter().zip([
        1,
        r.warmed_items as u64,
        r.warmed_bytes,
        r.skipped_items as u64,
        r.skipped_bytes,
        r.fetched_files,
        r.fetched_bytes,
    ]) {
        c.fetch_add(v, Ordering::Relaxed);
    }
}

// ─── (4) time to searchable ─────────────────────────────────────────────────

/// Per namespace on this process: the oldest acknowledged (or, on a WAL
/// indexer, applied) change not yet in a flushed segment, the oldest one
/// flushed but not yet published, and the newest ack.
#[derive(Debug, Default, Clone, Copy)]
struct Visibility {
    unflushed: Option<std::time::Instant>,
    unpublished: Option<std::time::Instant>,
    newest: Option<std::time::Instant>,
    wal_apply: bool,
}

static VISIBILITY: LazyLock<Mutex<std::collections::HashMap<String, Visibility>>> =
    LazyLock::new(Default::default);
/// `[write ack, wal apply]`.
static TIME_TO_SEARCHABLE: LazyLock<[AtomicHistogram; 2]> =
    LazyLock::new(|| std::array::from_fn(|_| AtomicHistogram::default()));
/// Bound on tracked namespaces (one small entry each).
const VISIBILITY_MAX: usize = 100_000;

/// A write to `ns` was acknowledged (or WAL records were applied to its
/// buffer on an indexer: `wal_apply`).
pub(crate) fn note_ack(ns: &str, wal_apply: bool) {
    let now = std::time::Instant::now();
    let mut map = VISIBILITY.lock().unwrap_or_else(|e| e.into_inner());
    if map.len() >= VISIBILITY_MAX && !map.contains_key(ns) {
        return;
    }
    let v = map.entry(ns.to_string()).or_default();
    v.unflushed.get_or_insert(now);
    v.newest = Some(now);
    v.wal_apply = wal_apply;
}

/// A flush pass of `ns` that started at `started` wrote segments: changes
/// acknowledged before it are now flushed. Changes acknowledged during it
/// may or may not be in it; the oldest of those is taken as `started`
/// (an upper bound on its age).
pub(crate) fn note_flushed(ns: &str, started: std::time::Instant) {
    let mut map = VISIBILITY.lock().unwrap_or_else(|e| e.into_inner());
    let Some(v) = map.get_mut(ns) else {
        return;
    };
    if let Some(first) = v.unflushed.filter(|t| *t <= started) {
        v.unpublished = Some(v.unpublished.map_or(first, |u| u.min(first)));
        v.unflushed = v.newest.filter(|n| *n > started).map(|_| started);
    }
}

/// A publication of `ns` that snapshotted the manifest at `snapshot_at`
/// committed: what was flushed before then is now visible to eventual reads.
pub(crate) fn note_published(ns: &str, snapshot_at: std::time::Instant) {
    let now = std::time::Instant::now();
    let mut map = VISIBILITY.lock().unwrap_or_else(|e| e.into_inner());
    let Some(v) = map.get_mut(ns) else {
        return;
    };
    if let Some(first) = v.unpublished.filter(|t| *t <= snapshot_at) {
        TIME_TO_SEARCHABLE[usize::from(v.wal_apply)]
            .observe_secs(now.saturating_duration_since(first).as_secs_f64());
        v.unpublished = None;
    }
    if v.unflushed.is_none() && v.unpublished.is_none() {
        map.remove(ns);
    }
}

// ─── collector ──────────────────────────────────────────────────────────────

/// Encodes every `instr_obs` series. Registered on every pod.
#[derive(Debug)]
pub(crate) struct ObsCollector;

impl Collector for ObsCollector {
    fn encode(&self, mut e: DescriptorEncoder) -> std::fmt::Result {
        // (2) memory peaks.
        let window = *LAST_WINDOW.lock().unwrap();
        let hw = PEAKS.high_water();
        let names: Vec<&str> = Peak::ALL.iter().map(|p| p.as_str()).collect();
        let pairs = |v: &[u64; N_PEAKS]| -> Vec<(&str, i64)> {
            names
                .iter()
                .copied()
                .zip(v.iter().map(|x| *x as i64))
                .collect()
        };
        gauges(
            &mut e,
            "kosha_instr_memory_peak_bytes",
            "instr: highest value sampled (every KOSHA_INSTR_PEAK_SAMPLE_MS, default 250 ms) \
             between the previous /metrics scrape and this one, by what. Each scrape starts a \
             new window, so with two scrapers each sees part of the peaks.",
            "what",
            &pairs(&window),
        )?;
        gauges(
            &mut e,
            "kosha_instr_memory_high_water_bytes",
            "instr: highest value sampled since the process started, by what.",
            "what",
            &pairs(&hw),
        )?;
        counter(
            &mut e,
            "kosha_instr_memory_peak_samples",
            "instr: memory samples taken by the peak sampler (and scrapes).",
            load(&PEAKS.samples),
        )?;

        // (1) caches.
        let s = SCRAPE.lock().unwrap().clone();
        gauge(
            &mut e,
            "kosha_instr_segment_cache_entries",
            "instr: parsed segments held in the segment cache at the scrape.",
            s.segment_cache_entries as i64,
        )?;
        {
            let mut f = e.encode_descriptor(
                "kosha_instr_segment_cache_policy_info",
                "instr: the segment cache's replacement policy (value 1).",
                None,
                MetricType::Gauge,
            )?;
            ConstGauge::new(1i64).encode(f.encode_family(&[("policy", s.policy_name)])?)?;
        }
        counters(
            &mut e,
            "kosha_instr_segment_cache_admissions",
            "instr: W-TinyLFU window candidates by admission outcome (all 0 under LRU).",
            "outcome",
            &[
                ("admitted", s.policy.admitted),
                ("rejected", s.policy.rejected),
            ],
        )?;
        gauge(
            &mut e,
            "kosha_instr_segment_cache_rejected_in_use",
            "instr: W-TinyLFU rejected candidates still read by a search at the last walk, \
             kept outside the byte budget until it ends.",
            s.policy.rejected_in_use as i64,
        )?;
        gauge(
            &mut e,
            "kosha_instr_segment_cache_rejected_in_use_bytes",
            "instr: bytes of those rejected-in-use entries.",
            s.policy.rejected_in_use_bytes as i64,
        )?;

        let fs = kosha_query::instr::filter_set_cache_stats();
        counters(
            &mut e,
            "kosha_instr_filter_set_cache_lookups",
            "instr: per-segment filter-set cache lookups (TrackedSegment::filter_sets), hit or \
             miss (a miss evaluates the filter over the segment).",
            "result",
            &[("hit", fs.hits), ("miss", fs.misses)],
        )?;
        counter(
            &mut e,
            "kosha_instr_filter_set_cache_inserted_bytes",
            "instr: bytes of filter sets inserted (bit words + key).",
            fs.inserted_bytes,
        )?;
        counter(
            &mut e,
            "kosha_instr_filter_set_cache_clears",
            "instr: whole-map clears of a segment's filter-set cache at its 64-entry cap.",
            fs.clears,
        )?;
        counter(
            &mut e,
            "kosha_instr_filter_set_cache_evicted_entries",
            "instr: filter sets dropped by those clears.",
            fs.cleared_entries,
        )?;
        counter(
            &mut e,
            "kosha_instr_filter_set_cache_evicted_bytes",
            "instr: bytes dropped by those clears.",
            fs.cleared_bytes,
        )?;
        gauge(
            &mut e,
            "kosha_instr_filter_set_cache_bytes",
            "instr: bytes of filter sets held by open segment readers now (not charged to the \
             memory ledger).",
            fs.resident_bytes as i64,
        )?;
        gauge(
            &mut e,
            "kosha_instr_filter_set_cache_entries",
            "instr: filter sets held by open segment readers now.",
            fs.resident_entries as i64,
        )?;

        let tm = TERM_MAXIMA_SCRAPE.lock().unwrap().unwrap_or_default();
        counters(
            &mut e,
            "kosha_instr_term_maxima_cache_lookups",
            "instr: term-maxima sidecar cache lookups: hit, miss (sidecar read from local \
             disk), absent (no usable local sidecar).",
            "result",
            &[("hit", tm.hits), ("miss", tm.misses), ("absent", tm.absent)],
        )?;
        counter(
            &mut e,
            "kosha_instr_term_maxima_cache_evictions",
            "instr: term-maxima sidecars evicted to stay within KOSHA_TERM_MAXIMA_CACHE_BYTES.",
            tm.evictions,
        )?;
        counter(
            &mut e,
            "kosha_instr_term_maxima_cache_evicted_bytes",
            "instr: accounted bytes of those evictions.",
            tm.evicted_bytes,
        )?;
        counter(
            &mut e,
            "kosha_instr_term_maxima_cache_rejected_too_large",
            "instr: sidecars larger than the whole cache budget, not cached.",
            tm.rejected_too_large,
        )?;
        gauge(
            &mut e,
            "kosha_instr_term_maxima_cache_bytes",
            "instr: accounted bytes in the term-maxima cache now.",
            tm.bytes as i64,
        )?;
        gauge(
            &mut e,
            "kosha_instr_term_maxima_cache_entries",
            "instr: sidecars in the term-maxima cache now.",
            tm.entries as i64,
        )?;
        gauge(
            &mut e,
            "kosha_instr_term_maxima_cache_max_bytes",
            "instr: the term-maxima cache's byte budget.",
            tm.max_bytes as i64,
        )?;

        let ws = |i: usize| load(&WARM_SEGMENTS[i]);
        counters(
            &mut e,
            "kosha_instr_warm_segments",
            "instr: segments the segment-cache warm-up considered, by outcome: opened, \
             already_cached, incomplete (local copy incomplete), failed (corrupt or I/O \
             error), backed_off (an earlier failure is backing off).",
            "outcome",
            &[
                ("opened", ws(0)),
                ("already_cached", ws(1)),
                ("incomplete", ws(3)),
                ("failed", ws(4)),
                ("backed_off", ws(5)),
            ],
        )?;
        counter(
            &mut e,
            "kosha_instr_warm_segment_bytes",
            "instr: bytes charged by segments the warm-up opened.",
            ws(2),
        )?;
        let wp = |i: usize| load(&WARM_PASSES[i]);
        counter(
            &mut e,
            "kosha_instr_warm_passes",
            "instr: file warm-up passes run (boot and re-warm).",
            wp(0),
        )?;
        counters(
            &mut e,
            "kosha_instr_warm_items",
            "instr: planned warm-up items by outcome: warmed (within budget) or skipped (over it).",
            "outcome",
            &[("warmed", wp(1)), ("skipped", wp(3))],
        )?;
        counters(
            &mut e,
            "kosha_instr_warm_item_bytes",
            "instr: bytes of those items.",
            "outcome",
            &[("warmed", wp(2)), ("skipped", wp(4))],
        )?;
        counter(
            &mut e,
            "kosha_instr_warm_fetched_files",
            "instr: files the warm-up passes downloaded (the rest were already local).",
            wp(5),
        )?;
        counter(
            &mut e,
            "kosha_instr_warm_fetched_bytes",
            "instr: bytes those downloads moved.",
            wp(6),
        )?;

        // (3) layout.
        let t = s.layout_totals;
        gauge(
            &mut e,
            "kosha_instr_layout_namespaces",
            "instr: namespaces with a manifest on this pod.",
            t.namespaces as i64,
        )?;
        gauge(
            &mut e,
            "kosha_instr_layout_l0_segments",
            "instr: level-0 (flushed, overlapping) segments over every namespace; 0 with layout \
             compaction off (every segment is legacy).",
            t.l0_segments as i64,
        )?;
        gauge(
            &mut e,
            "kosha_instr_layout_l0_segments_max",
            "instr: level-0 segments of the namespace with the most.",
            t.l0_max as i64,
        )?;
        gauge(
            &mut e,
            "kosha_instr_layout_overlapping_pairs",
            "instr: pairs of segments in the same sorted run (epoch, level >= 1) whose key \
             ranges overlap, over every namespace (expected 0).",
            t.overlapping_pairs as i64,
        )?;
        gauge(
            &mut e,
            "kosha_instr_compaction_backlog_segments",
            "instr: mergeable segments of namespaces that need compaction now \
             (needs_compaction), over every namespace.",
            t.backlog as i64,
        )?;
        {
            let mut f = e.encode_descriptor(
                "kosha_instr_namespace_segments",
                "instr: segments per level of namespaces matching KOSHA_INSTR_NAMESPACE_PREFIX \
                 (at most KOSHA_INSTR_NAMESPACE_MAX, largest first). level: legacy (no level \
                 tag) or L0, L1, ...",
                None,
                MetricType::Gauge,
            )?;
            for r in &s.layout {
                for (i, n) in r.per_level.iter().enumerate() {
                    if *n == 0 {
                        continue;
                    }
                    let level = level_label(i);
                    ConstGauge::new(*n as i64).encode(f.encode_family(&[
                        ("namespace", r.namespace.as_str()),
                        ("level", level.as_str()),
                    ])?)?;
                }
            }
        }
        {
            let mut f = e.encode_descriptor(
                "kosha_instr_namespace_overlapping_pairs",
                "instr: overlapping sorted-run pairs of namespaces under the prefix filter.",
                None,
                MetricType::Gauge,
            )?;
            for r in &s.layout {
                ConstGauge::new(r.overlapping_pairs as i64)
                    .encode(f.encode_family(&[("namespace", r.namespace.as_str())])?)?;
            }
        }
        {
            let mut f = e.encode_descriptor(
                "kosha_instr_namespace_compaction_backlog_segments",
                "instr: compaction backlog of namespaces under the prefix filter.",
                None,
                MetricType::Gauge,
            )?;
            for r in &s.layout {
                ConstGauge::new(r.backlog as i64)
                    .encode(f.encode_family(&[("namespace", r.namespace.as_str())])?)?;
            }
        }

        // (3) per-search segment outcomes.
        let seg: Vec<(&str, u64)> = SEGMENT_OUTCOMES
            .iter()
            .copied()
            .zip(SEGMENTS.iter().map(load))
            .collect();
        counters(
            &mut e,
            "kosha_instr_search_segments",
            "instr: segments of scored searches by outcome (sums of the per-search fields on \
             the search timing line).",
            "outcome",
            &seg,
        )?;

        // (4) latency.
        {
            let mut f = e.encode_descriptor(
                "kosha_instr_search_duration_seconds",
                "instr: wall time of searches answered 200, by query kind (keyword, \
                 filter_only, knn, hybrid, id_page, get) and consistency.",
                None,
                MetricType::Histogram,
            )?;
            for (k, kind) in KINDS_SEARCH.iter().enumerate() {
                for (c, cons) in ["eventual", "strong"].iter().enumerate() {
                    SEARCH_DURATION[k][c]
                        .encode(f.encode_family(&[("kind", *kind), ("consistency", *cons)])?)?;
                }
            }
        }
        histograms(
            &mut e,
            "kosha_instr_time_to_searchable_seconds",
            "instr: from the oldest change acknowledged on this pod (path=write_ack) or applied \
             from the WAL on an indexer (path=wal_apply) to the commit of the manifest that \
             publishes its flushed segment (visible to eventual reads). One observation per \
             publication that made changes visible.",
            "path",
            &[
                ("write_ack", &TIME_TO_SEARCHABLE[0]),
                ("wal_apply", &TIME_TO_SEARCHABLE[1]),
            ],
        )?;
        let kinds = |a: &[AtomicU64; 4]| -> Vec<(&str, u64)> {
            KINDS.iter().copied().zip(a.iter().map(load)).collect()
        };
        histograms(
            &mut e,
            "kosha_instr_compaction_group_duration_seconds",
            "instr: merge wall time of one compaction group, by kind (plain, move, merge, rewrite).",
            "kind",
            &KINDS
                .iter()
                .copied()
                .zip(COMPACTION.duration.iter().map(|h| &**h))
                .collect::<Vec<_>>(),
        )?;
        counters(
            &mut e,
            "kosha_instr_compaction_groups",
            "instr: compaction groups that published, by kind.",
            "kind",
            &kinds(&COMPACTION.groups),
        )?;
        counter(
            &mut e,
            "kosha_instr_compaction_groups_failed",
            "instr: compaction groups that failed (merge or publish).",
            load(&COMPACTION.failed),
        )?;
        counters(
            &mut e,
            "kosha_instr_compaction_input_segments",
            "instr: input segments of published compaction groups, by kind.",
            "kind",
            &kinds(&COMPACTION.inputs),
        )?;
        counters(
            &mut e,
            "kosha_instr_compaction_input_bytes",
            "instr: input bytes of published compaction groups, by kind.",
            "kind",
            &kinds(&COMPACTION.input_bytes),
        )?;
        counters(
            &mut e,
            "kosha_instr_compaction_output_segments",
            "instr: output segments of published compaction groups, by kind.",
            "kind",
            &kinds(&COMPACTION.outputs),
        )?;
        counters(
            &mut e,
            "kosha_instr_compaction_output_bytes",
            "instr: output bytes of published compaction groups, by kind. \
             sum / kosha_instr_flushed_segment_bytes_total = write amplification.",
            "kind",
            &kinds(&COMPACTION.output_bytes),
        )?;
        histogram(
            &mut e,
            "kosha_instr_compaction_job_duration_seconds",
            "instr: wall time of one compaction job (a whole pass over a namespace).",
            &COMPACTION.job_duration,
        )?;
        counters(
            &mut e,
            "kosha_instr_compaction_jobs",
            "instr: compaction jobs by outcome.",
            "outcome",
            &[
                ("ok", load(&COMPACTION.jobs[0])),
                ("error", load(&COMPACTION.jobs[1])),
            ],
        )?;
        {
            let names = [
                ("kosha_instr_compaction_mode_groups", "instr: compaction groups published, by mode (plain, arrival, clustered, move; bulk mode by job: tier, tiered, bulk-size, bulk-cold, bulk-other, runs-merge, bulk-move, purge, rewrite)."),
                ("kosha_instr_compaction_mode_input_segments", "instr: input segments (runs) of published groups, by mode."),
                ("kosha_instr_compaction_mode_input_bytes", "instr: input bytes of published groups, by mode."),
                ("kosha_instr_compaction_mode_output_segments", "instr: output segments of published groups, by mode."),
                ("kosha_instr_compaction_mode_output_bytes", "instr: output bytes of published groups, by mode."),
                ("kosha_instr_compaction_mode_admission_wait_microseconds", "instr: C3 memory admission wait of published groups, by mode."),
                ("kosha_instr_compaction_mode_memory_reserved_bytes", "instr: sum of C3 reservations (estimated peak) of published groups, by mode."),
                ("kosha_instr_compaction_mode_hydrate_microseconds", "instr: input hydration time of published groups, by mode."),
                ("kosha_instr_compaction_mode_merge_microseconds", "instr: merge time of published groups, by mode."),
                ("kosha_instr_compaction_mode_publish_microseconds", "instr: publish time of published groups, by mode."),
                ("kosha_instr_compaction_mode_failed_groups", "instr: groups that failed or merged nothing, by mode."),
            ];
            for (i, (name, help)) in names.iter().enumerate() {
                let values: Vec<(&str, u64)> = COMPACTION_MODES
                    .iter()
                    .zip(&MODE_FIGURES)
                    .map(|(m, f)| (*m, load(&f[i])))
                    .collect();
                counters(&mut e, name, help, "mode", &values)?;
            }
            let hs: Vec<(&str, &AtomicHistogram)> = COMPACTION_MODES
                .iter()
                .copied()
                .zip(MODE_DURATION.iter())
                .collect();
            histograms(
                &mut e,
                "kosha_instr_compaction_mode_duration_seconds",
                "instr: merge wall time per published group, by mode.",
                "mode",
                &hs,
            )?;
        }
        {
            let rows = kosha_write::instr::flushes_by_trigger();
            for (i, (name, help)) in [
                (
                    "kosha_instr_flush_passes_by_trigger",
                    "instr: flush passes that wrote segments, by trigger (threshold, age, \
                     wal_round, delete_by_filter, recovery, quiesce, explicit, other).",
                ),
                (
                    "kosha_instr_flushed_segments_by_trigger",
                    "instr: segments those passes wrote, by trigger.",
                ),
                (
                    "kosha_instr_flushed_documents_by_trigger",
                    "instr: documents those passes wrote, by trigger.",
                ),
            ]
            .into_iter()
            .enumerate()
            {
                let values: Vec<(&str, u64)> =
                    rows.iter().map(|r| (r.0, [r.1, r.2, r.3][i])).collect();
                counters(&mut e, name, help, "trigger", &values)?;
            }
        }
        let (flushing, flushed_segments, flushed_bytes) = kosha_write::instr::flush_figures();
        counter(
            &mut e,
            "kosha_instr_flushed_segment_bytes",
            "instr: bytes of segments finalized by flushes on this pod (the write-amplification \
             denominator).",
            flushed_bytes,
        )?;
        counter(
            &mut e,
            "kosha_instr_flushed_segments",
            "instr: segments finalized by flushes on this pod.",
            flushed_segments,
        )?;
        counter(
            &mut e,
            "kosha_instr_layout_rewrite_groups",
            "instr: compaction groups that rewrote legacy segments into the layout epoch.",
            load(&COMPACTION.rewrite_groups),
        )?;
        counter(
            &mut e,
            "kosha_instr_layout_rewrite_legacy_bytes",
            "instr: legacy input bytes those groups rewrote.",
            load(&COMPACTION.rewrite_legacy_bytes),
        )?;
        histogram(
            &mut e,
            "kosha_instr_layout_rewrite_duration_seconds",
            "instr: merge wall time of layout rewrite groups.",
            &COMPACTION.rewrite_duration,
        )?;
        histogram(
            &mut e,
            "kosha_instr_g4_build_duration_seconds",
            "instr: wall time of one namespace IVF (G4) build, ok or not.",
            &G4_DURATION,
        )?;
        counter(
            &mut e,
            "kosha_instr_g4_builds",
            "instr: G4 builds observed.",
            load(&G4[0]),
        )?;
        counter(
            &mut e,
            "kosha_instr_g4_build_spill_bytes",
            "instr: sum over G4 builds of each build's peak spill bytes on scratch disk.",
            load(&G4[1]),
        )?;
        counter(
            &mut e,
            "kosha_instr_g4_build_written_bytes",
            "instr: index bytes G4 builds wrote.",
            load(&G4[2]),
        )?;
        counter(
            &mut e,
            "kosha_instr_g4_build_fetched_bytes",
            "instr: vector bytes G4 builds fetched.",
            load(&G4[3]),
        )?;
        counter(
            &mut e,
            "kosha_instr_g4_build_rss_growth_bytes",
            "instr: sum over G4 builds of (peak RSS during the build - RSS at its start).",
            load(&G4[4]),
        )?;
        gauge(
            &mut e,
            "kosha_instr_g4_build_max_spill_bytes",
            "instr: largest single-build peak spill since start.",
            load(&G4_MAX_SPILL) as i64,
        )?;
        gauge(
            &mut e,
            "kosha_instr_g4_build_max_rss_bytes",
            "instr: highest process RSS sampled during any G4 build since start.",
            load(&G4_MAX_RSS) as i64,
        )?;

        // (5) work in progress.
        let mut wip: Vec<(&str, i64)> = IN_PROGRESS_NAMES
            .iter()
            .copied()
            .zip(IN_PROGRESS.iter().map(|a| a.load(Ordering::Relaxed)))
            .collect();
        wip[Work::Flush as usize].1 = flushing as i64;
        gauges(
            &mut e,
            "kosha_instr_in_progress",
            "instr: work running now: flush passes, compaction merges, layout rewrites (merges \
             with legacy inputs), G4 builds, manifest publications.",
            "work",
            &wip,
        )?;

        // (6) S3 by purpose.
        for (name, help, table) in [
            (
                "kosha_instr_s3_objects",
                "instr: objects (or byte ranges) moved by storage-wrapper calls, by op and \
                 purpose. Logical transfers, not SDK attempts (see kosha_s3_requests_total).",
                &S3_OBJECTS,
            ),
            (
                "kosha_instr_s3_bytes",
                "instr: bytes moved by storage-wrapper calls, by op and purpose.",
                &S3_BYTES,
            ),
        ] {
            let mut f = e.encode_descriptor(name, help, None, MetricType::Counter)?;
            for (o, op) in ["get", "put"].iter().enumerate() {
                for (p, purpose) in PURPOSES.iter().enumerate() {
                    let v = load(&table[o][p]);
                    ConstCounter::new(v)
                        .encode(f.encode_family(&[("op", *op), ("purpose", *purpose)])?)?;
                }
            }
        }
        Ok(())
    }
}

static TERM_MAXIMA_SCRAPE: Mutex<Option<kosha_query::instr::TermMaximaCacheStats>> =
    Mutex::new(None);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_pairs_counts_intersecting_ranges_only() {
        let mut none: Vec<(&[u8], &[u8])> = vec![(b"a", b"b"), (b"c", b"d"), (b"e", b"f")];
        assert_eq!(overlapping_pairs(&mut none), 0);
        // [a,d] overlaps [c,e] and [d,f]; [c,e] overlaps [d,f]; [g,h] none.
        let mut some: Vec<(&[u8], &[u8])> =
            vec![(b"d", b"f"), (b"a", b"d"), (b"g", b"h"), (b"c", b"e")];
        assert_eq!(overlapping_pairs(&mut some), 3);
        assert_eq!(level_label(level_index(None)), "legacy");
        let tag = kosha_core::layout::LevelTag {
            epoch: 1,
            level: 0,
            lo: vec![],
            hi: vec![],
        };
        assert_eq!(level_label(level_index(Some(&tag))), "L0");
    }

    fn query(json: serde_json::Value) -> kosha_core::SearchQuery {
        serde_json::from_value(json).expect("query")
    }

    #[test]
    fn classify_search_kinds() {
        use serde_json::json;
        assert_eq!(
            classify(&query(json!({"query_text": "a b"}))),
            SearchKind::Keyword
        );
        assert_eq!(
            classify(&query(
                json!({"query_text": "", "filter": {"term": {"m": "x"}}})
            )),
            SearchKind::FilterOnly
        );
        assert_eq!(
            classify(&query(
                json!({"query_text": "", "filter": {"terms": {"id": ["1", "2"]}}})
            )),
            SearchKind::Get
        );
        assert_eq!(
            classify(&query(
                json!({"query_text": "", "filter": {"term": {"m": "x"}},
                                   "sort": [{"id": {"order": "asc"}}]})
            )),
            SearchKind::IdPage
        );
        let knn = json!({"field": "v", "vector": [0.1, 0.2], "k": 3});
        assert_eq!(
            classify(&query(json!({"query_text": "", "knn": knn.clone()}))),
            SearchKind::Knn
        );
        assert_eq!(
            classify(&query(json!({"query_text": "x", "knn": knn}))),
            SearchKind::Hybrid
        );
    }

    #[test]
    fn purpose_scopes_nest_and_restore() {
        assert_eq!(PURPOSE.with(|p| p.get()), None);
        {
            let _a = s3_purpose(S3Purpose::CompactionOutput);
            {
                // An inner "if unset" scope keeps the outer purpose.
                let _b = s3_purpose_if_unset(S3Purpose::FlushUpload);
                assert_eq!(PURPOSE.with(|p| p.get()), Some(S3Purpose::CompactionOutput));
                let before = load(&S3_BYTES[1][S3Purpose::CompactionOutput as usize]);
                record_s3(true, S3Purpose::FlushUpload, 1, 10);
                assert!(load(&S3_BYTES[1][S3Purpose::CompactionOutput as usize]) >= before + 10);
            }
            assert_eq!(PURPOSE.with(|p| p.get()), Some(S3Purpose::CompactionOutput));
        }
        assert_eq!(PURPOSE.with(|p| p.get()), None);
        let before = load(&S3_OBJECTS[0][S3Purpose::Page as usize]);
        record_s3(false, S3Purpose::Page, 2, 5);
        assert!(load(&S3_OBJECTS[0][S3Purpose::Page as usize]) >= before + 2);
    }

    #[test]
    fn peak_window_resets_high_water_does_not() {
        let p = Peaks::new();
        let mut v = [0u64; N_PEAKS];
        v[0] = 100;
        p.observe(&v);
        v[0] = 40;
        p.observe(&v);
        assert_eq!(p.take_window()[0], 100);
        assert_eq!(p.take_window()[0], 0);
        p.observe(&v);
        assert_eq!(p.take_window()[0], 40);
        assert_eq!(p.high_water()[0], 100);
    }

    #[test]
    fn time_to_searchable_needs_flush_then_publish() {
        let ns = "instr-test/tts";
        let count = || {
            let mut out = String::new();
            let mut r = prometheus_client::registry::Registry::default();
            r.register_collector(Box::new(ObsCollector));
            prometheus_client::encoding::prometheus_text::encode(&mut out, &r).unwrap();
            crate::metrics::tests::value(
                &crate::metrics::tests::parse_exposition(&out).unwrap(),
                "kosha_instr_time_to_searchable_seconds_count",
                &[("path", "write_ack")],
            )
            .unwrap_or(0.0)
        };
        let before = count();
        note_ack(ns, false);
        // Published before any flush: nothing visible yet.
        note_published(ns, std::time::Instant::now());
        assert_eq!(count(), before);
        note_flushed(ns, std::time::Instant::now());
        note_published(ns, std::time::Instant::now());
        assert!(count() >= before + 1.0);
        assert!(VISIBILITY.lock().unwrap().get(ns).is_none());
    }

    #[test]
    fn in_progress_guard_and_timing_suffix() {
        let g = InProgress::start(Work::Rewrite);
        assert!(IN_PROGRESS[Work::Rewrite as usize].load(Ordering::Relaxed) >= 1);
        set_current_search(SearchKind::Get, true);
        let p = kosha_query::SearchPhaseStats {
            segments_pruned_by_time: 4,
            id_lookup_segments: 2,
            ..Default::default()
        };
        let line = timing_suffix(&p);
        assert!(
            line.starts_with(" kind=get consistency=strong pruned_by_time=4 "),
            "{line}"
        );
        assert!(line.contains(" id_lookup_segments=2 "), "{line}");
        assert!(line.contains(" wip_rewrites="), "{line}");
        assert_eq!(take_current_search(), Some((SearchKind::Get, true)));
        drop(g);
    }

    #[test]
    fn compaction_group_line_and_counters() {
        let before = load(&COMPACTION.groups[kind_index("rewrite")]);
        let g = CompactionGroup {
            namespace: "t/n",
            job: "j1",
            kind: "rewrite",
            level: Some(1),
            layout_mode: "levelled",
            planned_inputs: 4,
            inputs: 3,
            input_bytes: 300,
            outputs: 2,
            output_bytes: 290,
            legacy_bytes: 100,
            outcome: "ok",
            ..Default::default()
        };
        assert!(g.line().starts_with(
            "instr: event=compaction_job ns=t/n job=j1 kind=rewrite level=1 \
             layout_mode=levelled outcome=ok planned_inputs=4 inputs=3 input_bytes=300 \
             outputs=2 output_bytes=290 legacy_bytes=100 "
        ));
        assert!(g
            .rewrite_line()
            .starts_with("instr: event=layout_rewrite ns=t/n job=j1 level=1"));
        record_compaction_group(&g);
        assert!(load(&COMPACTION.groups[kind_index("rewrite")]) > before);
    }

    /// Every family renders, parses, and is listed in docs/metrics.md.
    #[test]
    fn collector_families_render_and_are_documented() {
        let mut r = prometheus_client::registry::Registry::default();
        r.register_collector(Box::new(ObsCollector));
        let mut out = String::new();
        prometheus_client::encoding::prometheus_text::encode(&mut out, &r).unwrap();
        let samples = crate::metrics::tests::parse_exposition(&out).unwrap();
        let doc = include_str!("../../../docs/metrics.md");
        for line in out.lines().filter(|l| l.starts_with("# TYPE ")) {
            let name = line.split_whitespace().nth(2).unwrap();
            assert!(doc.contains(name), "{name} is not in docs/metrics.md");
        }
        let names: std::collections::HashSet<_> = samples.iter().map(|s| s.name.as_str()).collect();
        for name in [
            "kosha_instr_memory_peak_bytes",
            "kosha_instr_memory_high_water_bytes",
            "kosha_instr_segment_cache_admissions_total",
            "kosha_instr_filter_set_cache_lookups_total",
            "kosha_instr_term_maxima_cache_lookups_total",
            "kosha_instr_warm_segments_total",
            "kosha_instr_search_segments_total",
            "kosha_instr_search_duration_seconds_count",
            "kosha_instr_time_to_searchable_seconds_count",
            "kosha_instr_compaction_group_duration_seconds_count",
            "kosha_instr_in_progress",
            "kosha_instr_s3_bytes_total",
            "kosha_instr_g4_build_duration_seconds_count",
        ] {
            assert!(names.contains(name), "missing {name}");
        }
    }
}
