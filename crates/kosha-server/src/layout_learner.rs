//! G2/G3 phase B steps 3-4 and phase C (server side): learned clustering
//! keys applied automatically, the throttle of the background rewrite, and
//! the explain endpoint `GET /v1/namespaces/{ns}/layout`.
//!
//! Everything here is inert unless `KOSHA_LAYOUT_COMPACTION` is on, and,
//! per namespace (phase D), unless the namespace is inside
//! `KOSHA_LAYOUT_COMPACTION_NAMESPACES` and not `layout.disabled`: no
//! evidence, no evaluation, no apply, no shard push for any other.
//!
//! - **Evidence** ([`observe`], fed from every filtered or sorted search):
//!   per-namespace day buckets of *deltas*
//!   ([`kosha_core::layout_learner::NamespaceEvidence`]) in [`LayoutPod`]'s
//!   pending map, sharded by namespace hash ([`PENDING_SHARDS`] mutexes, so
//!   concurrent searches rarely meet on one lock) and bounded at
//!   [`MAX_PENDING_NAMESPACES`] (a namespace first seen while its shard is
//!   full is dropped until the next flush: O(1), no LRU scan). Every
//!   `KOSHA_LAYOUT_EVIDENCE_FLUSH_SECS` (default 300) [`flush`] swaps the
//!   map out and writes it to the control store with one additive upsert
//!   transaction (`kosha_control::layout_evidence`); a failed flush puts
//!   the deltas back. The evaluating pod reads the window from there
//!   ([`evidence`]), so query pods learn and indexer pods apply.
//! - **Costs**: ms per open from the evidence window (open wall time only,
//!   not scoring), compaction ms per written
//!   byte (indexer EWMA), freshly flushed bytes entering compaction per day
//!   (persisted with the evidence, priced as the recurring WA).
//! - **Evaluation** ([`spawn`]): every `KOSHA_LAYOUT_LEARN_TICK_SECS`, each
//!   namespace with evidence in the window is evaluated by exactly one pod
//!   (the learner lease), at most once per learner day, with its learner
//!   state loaded from and saved to the control store. An `Apply` goes
//!   through `Indexer::apply_learned_layout` and is published. A sharded
//!   root is evaluated on its own evidence (searches see one merged view)
//!   with costs summed over its shards; its key is then pushed to every
//!   shard ([`sync_shards`], idempotent, re-run every tick, so a crash
//!   between root and shards heals).
//! - **Rewrite throttle**: one cluster-wide token bucket
//!   (`KOSHA_LAYOUT_REWRITE_BYTES_PER_SEC`) and a per-namespace interval in
//!   the control store. A pass reserves before it plans ([`reserve`]) and
//!   settles after ([`Reservation`]'s drop); the scheduler's "is there
//!   work" scan uses a cached snapshot ([`rewrite_budget`]).

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use kosha_control::layout_evidence::{
    evidence_from_rows, rows_by_namespace, rows_from_evidence, EvidenceRead, LayoutEvidenceStore,
    MemLayoutEvidenceStore, RewriteSnapshot, Throttle,
};
use kosha_core::layout_learner::{
    evaluate, levelled_rewrite_wa, Costs, Evaluation, LearnerConfig, LearnerState,
    NamespaceEvidence, Outcome, SearchObservation,
};
use kosha_core::{NamespaceId, SearchQuery};

use crate::AppState;

/// Pending-delta shards (one mutex each).
pub(crate) const PENDING_SHARDS: usize = 16;
/// Namespaces with unflushed deltas a pod keeps (design §6.1: <= 10,000).
/// One flush interval holds ~1 day bucket per namespace (<= ~5 KB), so
/// <= ~50 MB worst case, typically far less.
pub(crate) const MAX_PENDING_NAMESPACES: usize = 10_000;
/// Namespaces one evaluation round considers; the next round continues
/// after the last (a cursor), so every namespace gets its turn.
const NAMESPACES_PER_ROUND: usize = 10_000;
/// The learner-state key the pod-measured compaction cost is persisted
/// under (namespaces are `tenant/name`, never this).
const COSTS_KEY: &str = "__kosha_layout_costs__";
/// Local "evaluated on day d" cache entries before it is cleared.
const MAX_EVAL_CACHE: usize = 100_000;
/// How long the throttle snapshot the scheduler scan uses is reused.
const HINT_TTL: Duration = Duration::from_secs(15);

/// EWMA weight of the compaction cost: passes are few (1/5).
const REWRITE_ALPHA: f64 = 0.2;

/// Pod-wide measurements and counters (process-global, like metrics).
#[derive(Default)]
struct Registry {
    rewrite_ms_per_byte: Option<f64>,
    applied: u64,
    evaluations: HashMap<&'static str, u64>,
    rewrite_bytes: u64,
    flushed_rows: u64,
    flush_failures: u64,
    dropped_rows: u64,
    dropped_observations: u64,
    /// Layout compaction jobs and bytes written, by kind.
    jobs: HashMap<&'static str, (u64, u64)>,
}

static REGISTRY: Mutex<Option<Registry>> = Mutex::new(None);

fn with<R>(f: impl FnOnce(&mut Registry) -> R) -> R {
    let mut guard = REGISTRY.lock().unwrap();
    f(guard.get_or_insert_with(Registry::default))
}

#[derive(Default)]
struct PendingShard {
    map: HashMap<String, NamespaceEvidence>,
}

/// One pod's learner plumbing: the shared store, the unflushed deltas, the
/// throttle snapshot and the evaluation cache.
pub(crate) struct LayoutPod {
    store: Arc<dyn LayoutEvidenceStore>,
    pending: Vec<Mutex<PendingShard>>,
    hint: Mutex<Option<(Instant, RewriteSnapshot)>>,
    /// ns -> learner day it was last evaluated (by any pod), to skip the
    /// lease + state round trips until it is due again.
    evaluated: Mutex<HashMap<String, i64>>,
    last_prune: Mutex<Option<Instant>>,
    /// Where the next evaluation round's namespace page starts (rounds
    /// page through every namespace, bytewise).
    cursor: Mutex<String>,
}

impl LayoutPod {
    pub(crate) fn new(store: Arc<dyn LayoutEvidenceStore>) -> Self {
        Self {
            store,
            pending: (0..PENDING_SHARDS).map(|_| Mutex::default()).collect(),
            hint: Mutex::new(None),
            evaluated: Mutex::new(HashMap::new()),
            last_prune: Mutex::new(None),
            cursor: Mutex::new(String::new()),
        }
    }

    /// In-process store (single node, tests).
    pub(crate) fn in_memory() -> Self {
        Self::new(Arc::new(MemLayoutEvidenceStore::new()))
    }

    /// The store this process uses: Postgres when the control plane is
    /// Postgres and the switch is on, else in memory.
    #[cfg_attr(not(feature = "postgres"), allow(unused_variables))]
    pub(crate) fn for_process(postgres_control_plane: bool, enabled: bool) -> Self {
        #[cfg(feature = "postgres")]
        if postgres_control_plane && enabled {
            if let Ok(url) = std::env::var("DATABASE_URL") {
                match kosha_control::layout_evidence::PgLayoutEvidenceStore::new(&url) {
                    Ok(store) => return Self::new(Arc::new(store)),
                    Err(e) => eprintln!(
                        "WARN: layout learner: no Postgres evidence store ({e}); evidence stays \
                         in this process"
                    ),
                }
            }
        }
        Self::in_memory()
    }

    pub(crate) fn store(&self) -> &Arc<dyn LayoutEvidenceStore> {
        &self.store
    }

    fn shard(&self, ns: &str) -> &Mutex<PendingShard> {
        let mut h = DefaultHasher::new();
        ns.hash(&mut h);
        &self.pending[(h.finish() as usize) % PENDING_SHARDS]
    }

    /// Run `f` on `ns`'s pending deltas; `false` (dropped) when `ns` is new
    /// and its shard is full.
    fn with_pending(&self, ns: &str, f: impl FnOnce(&mut NamespaceEvidence)) -> bool {
        let mut shard = self.shard(ns).lock().unwrap();
        if let Some(ev) = shard.map.get_mut(ns) {
            f(ev);
            return true;
        }
        if shard.map.len() >= MAX_PENDING_NAMESPACES / PENDING_SHARDS {
            return false;
        }
        f(shard.map.entry(ns.to_string()).or_default());
        true
    }

    /// Unflushed namespaces (tests, explain).
    pub(crate) fn pending_namespaces(&self) -> usize {
        self.pending
            .iter()
            .map(|s| s.lock().unwrap().map.len())
            .sum()
    }
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok())
}

fn env_f64(name: &str) -> Option<f64> {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok())
}

#[cfg(test)]
thread_local! {
    /// Tests: this thread's clock (unix ms) and learner config, so a test
    /// drives compressed days deterministically without touching the
    /// process environment other tests share.
    pub(crate) static TEST_CLOCK: std::cell::Cell<Option<i64>> = const { std::cell::Cell::new(None) };
    pub(crate) static TEST_CONFIG: std::cell::Cell<Option<&'static LearnerConfig>> = const { std::cell::Cell::new(None) };
}

/// The learner's windows and thresholds: design §6.2 defaults, each
/// overridable (`KOSHA_LAYOUT_LEARN_*`) so a test can compress a "day".
pub(crate) fn config() -> &'static LearnerConfig {
    #[cfg(test)]
    if let Some(cfg) = TEST_CONFIG.with(|c| c.get()) {
        return cfg;
    }
    static CFG: OnceLock<LearnerConfig> = OnceLock::new();
    CFG.get_or_init(|| {
        let d = LearnerConfig::default();
        LearnerConfig {
            day_ms: env_u64("KOSHA_LAYOUT_LEARN_DAY_SECS")
                .map_or(d.day_ms, |s| (s.max(1) * 1000) as i64),
            score_window_days: env_u64("KOSHA_LAYOUT_LEARN_WINDOW_DAYS")
                .map_or(d.score_window_days, |v| v as u32),
            min_evidence_days: env_u64("KOSHA_LAYOUT_LEARN_MIN_DAYS")
                .map_or(d.min_evidence_days, |v| v as u32),
            min_filtered_queries: env_u64("KOSHA_LAYOUT_LEARN_MIN_QUERIES")
                .unwrap_or(d.min_filtered_queries),
            margin: env_f64("KOSHA_LAYOUT_LEARN_MARGIN").unwrap_or(d.margin),
            consecutive: env_u64("KOSHA_LAYOUT_LEARN_CONSECUTIVE")
                .map_or(d.consecutive, |v| v as u32),
            payback_days: env_u64("KOSHA_LAYOUT_LEARN_PAYBACK_DAYS")
                .map_or(d.payback_days, |v| v as u32),
            dwell_days: env_u64("KOSHA_LAYOUT_LEARN_DWELL_DAYS").map_or(d.dwell_days, |v| v as u32),
            cooccur: env_f64("KOSHA_LAYOUT_LEARN_COOCCUR").unwrap_or(d.cooccur),
            eval_every_days: d.eval_every_days,
        }
    })
}

/// `KOSHA_LAYOUT_LEARN_RETENTION_DAYS` (default 30, design §6.1): learner
/// days of evidence kept in the control store; at least the window + 1.
pub(crate) fn retention_days(cfg: &LearnerConfig) -> i64 {
    let floor = cfg.score_window_days.max(cfg.min_evidence_days) as i64 + 1;
    env_u64("KOSHA_LAYOUT_LEARN_RETENTION_DAYS")
        .map_or(30, |v| v as i64)
        .max(floor)
}

/// `KOSHA_LAYOUT_EVIDENCE_FLUSH_SECS` (default 300): how often a pod
/// flushes its evidence deltas.
fn flush_interval() -> Duration {
    Duration::from_secs(
        env_u64("KOSHA_LAYOUT_EVIDENCE_FLUSH_SECS")
            .unwrap_or(300)
            .max(1),
    )
}

fn enabled(state: &AppState) -> bool {
    state.indexer.compaction_policy().layout.enabled
}

/// Switch on and `ns` inside `KOSHA_LAYOUT_COMPACTION_NAMESPACES` (phase D).
fn in_scope(state: &AppState, ns: &NamespaceId) -> bool {
    state.indexer.compaction_policy().layout.in_scope(&ns.0)
}

fn now_ms() -> i64 {
    #[cfg(test)]
    if let Some(t) = TEST_CLOCK.with(|c| c.get()) {
        return t;
    }
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

fn today(cfg: &LearnerConfig) -> i64 {
    now_ms().div_euclid(cfg.day_ms.max(1))
}

/// The fields a search sorts by first (its primary sort key, base name);
/// `_score`/`_id`/`_doc` are not stored fields.
fn sort_fields(query: &SearchQuery) -> Vec<String> {
    let Some(first) = query.sort.first() else {
        return Vec::new();
    };
    let mut out: Vec<String> = first
        .fields
        .keys()
        .filter(|f| !f.starts_with('_'))
        .map(|f| kosha_core::base_field_name(f).to_string())
        .collect();
    out.sort();
    out.dedup();
    out
}

/// One search on this pod (called next to `filter_field_stats::record`,
/// for every search, filtered or not: a sorted search is evidence too).
pub(crate) fn observe(
    state: &AppState,
    ns: &NamespaceId,
    manifest: &kosha_core::Manifest,
    query: &SearchQuery,
    phases: &kosha_query::SearchPhaseStats,
    total_hits: usize,
) {
    // Phase D: no evidence for a namespace outside the rollout scope or
    // with `layout.disabled` (nothing could ever be applied to it).
    if !state
        .indexer
        .compaction_policy()
        .layout
        .active(&ns.0, manifest)
    {
        return;
    }
    let fields = kosha_query::filter_field_stats::prunable_filter_fields(query);
    let sorts = sort_fields(query);
    if fields.is_empty() && sorts.is_empty() {
        return;
    }
    // No pod-wide state here (review a): one pending shard's mutex is the
    // only lock a search takes. Ms per open comes from the evidence window.
    let opened = (phases.open_cold + phases.open_cached) as u64;
    let total: u64 = manifest
        .segments
        .iter()
        .map(|e| u64::from(e.doc_count))
        .sum();
    let obs = SearchObservation {
        fields: &fields,
        sort_fields: &sorts,
        opened,
        wasted: phases.segments_opened_no_filter_match as u64,
        matched: total_hits as u64,
        total,
        k: (query.from + query.max_results) as u64,
        open_ms: phases.open_total_ms,
    };
    let now = now_ms();
    let cfg = config();
    if !state
        .layout
        .with_pending(&ns.0, |ev| ev.observe_search(now, cfg, &obs))
    {
        with(|r| r.dropped_observations += 1);
    }
}

/// One compaction group's cost (wall time of the merge, bytes written).
pub(crate) fn record_compaction(written_bytes: u64, elapsed: Duration) {
    if written_bytes == 0 {
        return;
    }
    let sample = elapsed.as_secs_f64() * 1000.0 / written_bytes as f64;
    with(|r| {
        r.rewrite_ms_per_byte = Some(match r.rewrite_ms_per_byte {
            Some(v) => v + REWRITE_ALPHA * (sample - v),
            None => sample,
        });
    });
}

/// Freshly flushed bytes of `ns` that a compaction group just consumed:
/// inputs whose arrival interval is one flush (`av` = `[v, v]`). Persisted
/// with the evidence (flushed by this pod's flusher), it is the ingest rate
/// the learner prices the recurring write amplification on. Trivial moves
/// (relabels) count too: their flushes entered the levels without a write.
pub(crate) fn record_ingest(
    state: &AppState,
    ns: &NamespaceId,
    plan: &kosha_write::MergePlan,
    sizes: &HashMap<kosha_core::SegmentId, u64>,
) {
    let bytes: u64 = plan
        .inputs
        .iter()
        .filter(|e| e.arrival.is_some_and(|a| a[0] == a[1]))
        .map(|e| {
            sizes
                .get(&e.segment_id)
                .copied()
                .or(e.size_bytes)
                .unwrap_or(0)
        })
        .sum();
    if bytes == 0 {
        return;
    }
    let (now, cfg) = (now_ms(), config());
    if !state
        .layout
        .with_pending(&ns.0, |ev| ev.record_ingest(now, cfg, bytes))
    {
        with(|r| r.dropped_observations += 1);
    }
}

/// Write every pending delta to the store, in bounded transactions
/// (`kosha_control::layout_evidence::DEFAULT_TX_ROWS` rows each). Rows of
/// a transaction that failed transiently go back into the pending map
/// (re-merged under the same bounds) for the next flush; rows the store can
/// never take are dropped and counted. A transaction that committed but
/// timed out on the way back is the only case that can count a delta twice.
/// `Ok(rows stored)`; `Err` when some rows were kept for a retry.
pub(crate) fn flush(state: &AppState) -> Result<usize, String> {
    let pod = &state.layout;
    let mut taken: Vec<(String, NamespaceEvidence)> = Vec::new();
    for shard in &pod.pending {
        let map = std::mem::take(&mut shard.lock().unwrap().map);
        taken.extend(map);
    }
    if taken.is_empty() {
        return Ok(0);
    }
    let rows: Vec<_> = taken
        .iter()
        .flat_map(|(ns, ev)| rows_from_evidence(ns, ev))
        .collect();
    drop(taken);
    let out = pod.store().add(&rows);
    drop(rows);
    with(|r| {
        r.flushed_rows += out.stored as u64;
        r.dropped_rows += out.dropped as u64;
    });
    if out.retry.is_empty() {
        return Ok(out.stored);
    }
    with(|r| r.flush_failures += 1);
    let cfg = config();
    for (ns, rows) in rows_by_namespace(out.retry) {
        let ev = evidence_from_rows(
            &EvidenceRead {
                rows,
                first_day: None,
            },
            cfg,
        );
        pod.with_pending(&ns, |p| p.merge(cfg, &ev));
    }
    Err(out
        .error
        .unwrap_or_else(|| "evidence flush incomplete".into()))
}

/// Forget `subject` (a namespace, or a tenant) and everything under
/// `subject/` in this pod's pending evidence: called wherever a pod purges
/// a deleted namespace from memory.
pub(crate) fn forget_pending(state: &AppState, subject: &str) {
    let below = format!("{subject}/");
    for shard in &state.layout.pending {
        shard
            .lock()
            .unwrap()
            .map
            .retain(|ns, _| ns != subject && !ns.starts_with(&below));
    }
    state
        .layout
        .evaluated
        .lock()
        .unwrap()
        .retain(|ns, _| ns != subject && !ns.starts_with(&below));
}

/// A namespace (or tenant) was deleted: its evidence and learner state go
/// from the store too, so a namespace recreated under the name starts
/// from nothing (no evidence, no streak). Run by the pod that deletes.
/// Another pod's unflushed deltas of the old namespace can still arrive
/// within one flush interval (at most `KOSHA_LAYOUT_EVIDENCE_FLUSH_SECS` of
/// searches, never a streak).
pub(crate) fn forget_deleted(state: &AppState, subject: &str) {
    forget_pending(state, subject);
    if !enabled(state) {
        return;
    }
    if let Err(e) = state.layout.store().forget(subject) {
        eprintln!("WARN: layout learner: evidence of deleted {subject} not removed ({e})");
    }
}

/// The flusher: on every pod with the switch on (query pods carry the
/// search evidence, indexers the ingest bytes). Flushes once more when the
/// pod starts draining, then stops.
pub(crate) fn spawn_flusher(state: Arc<AppState>) {
    if !enabled(&state) {
        return;
    }
    let every = flush_interval();
    println!(
        "layout learner: evidence store {}, flushing every {} s",
        state.layout.store().kind(),
        every.as_secs()
    );
    let weak = Arc::downgrade(&state);
    drop(state);
    let _ = std::thread::Builder::new()
        .name("kosha-layout-evidence".into())
        .spawn(move || {
            let mut last = Instant::now();
            loop {
                std::thread::sleep(Duration::from_secs(1).min(every));
                let Some(state) = weak.upgrade() else {
                    return;
                };
                let draining = state.shutdown.draining();
                if draining || last.elapsed() >= every {
                    last = Instant::now();
                    if let Err(e) = flush(&state) {
                        eprintln!(
                            "WARN: layout learner: evidence flush failed ({e}); kept for the \
                             next flush"
                        );
                    }
                }
                if draining {
                    return;
                }
            }
        });
}

/// The evidence the scorer reads: `ns`'s window, from the shared store.
pub(crate) fn evidence(state: &AppState, ns: &NamespaceId) -> Result<NamespaceEvidence, String> {
    let cfg = config();
    let keep = cfg.score_window_days.max(cfg.min_evidence_days).max(1) as i64;
    let read = state.layout.store().read(&ns.0, today(cfg) - keep + 1)?;
    Ok(evidence_from_rows(&read, cfg))
}

/// `KOSHA_LAYOUT_REWRITE_BYTES_PER_SEC`: cluster-wide rate of the
/// background rewrite (one bucket in the control store shared by every
/// indexer; per process without Postgres). Default 32 MiB/s: a proposal.
fn rewrite_rate() -> f64 {
    static R: OnceLock<f64> = OnceLock::new();
    *R.get_or_init(|| env_u64("KOSHA_LAYOUT_REWRITE_BYTES_PER_SEC").unwrap_or(32 << 20) as f64)
}

/// `KOSHA_LAYOUT_REWRITE_INTERVAL_SECS`: at most one rewrite job per
/// namespace per this interval (default 600 s, proposal), cluster-wide.
fn rewrite_interval() -> Duration {
    static D: OnceLock<Duration> = OnceLock::new();
    *D.get_or_init(|| {
        Duration::from_secs(env_u64("KOSHA_LAYOUT_REWRITE_INTERVAL_SECS").unwrap_or(600))
    })
}

/// The throttle: capacity 10 minutes of the rate, at least one segment cap
/// so a single job can ever run.
pub(crate) fn throttle(segment_cap: u64) -> Throttle {
    let rate = rewrite_rate();
    Throttle {
        rate,
        capacity: (rate * 600.0).max(segment_cap as f64),
        interval: rewrite_interval(),
    }
}

/// Bytes the scheduler's "needs compaction" scan may assume a rewrite of
/// `ns` gets: from a snapshot of the shared bucket refreshed at most every
/// [`HINT_TTL`] (one store round trip per pod, not per namespace). 0 while
/// `ns` is inside its interval or the store is unreachable (fail safe). The
/// pass itself reserves for real ([`reserve`]).
pub(crate) fn rewrite_budget(state: &AppState, ns: &NamespaceId, segment_cap: u64) -> u64 {
    let t = throttle(segment_cap);
    let mut hint = state.layout.hint.lock().unwrap();
    if hint.as_ref().is_none_or(|(at, _)| at.elapsed() >= HINT_TTL) {
        match state.layout.store().rewrite_snapshot(&t) {
            Ok(snap) => *hint = Some((Instant::now(), snap)),
            Err(e) => {
                eprintln!("WARN: layout learner: rewrite throttle unreadable ({e}); no rewrite");
                *hint = Some((Instant::now(), RewriteSnapshot::default()));
            }
        }
    }
    let (_, snap) = hint.as_ref().expect("set above");
    if snap.recent.binary_search(&ns.0).is_ok() {
        0
    } else {
        snap.tokens.max(0.0) as u64
    }
}

/// A rewrite reservation of one pass: what the bucket granted, what the
/// pass's groups used. Dropping it settles (refund + interval stamp), so
/// every exit of the pass returns unused bytes; a crash loses at most one
/// grant, which the bucket refills.
pub(crate) struct Reservation {
    store: Arc<dyn LayoutEvidenceStore>,
    ns: String,
    throttle: Throttle,
    granted: u64,
    used: u64,
}

impl Reservation {
    pub(crate) fn remaining(&self) -> u64 {
        self.granted.saturating_sub(self.used)
    }

    /// A group of this pass rewrote `bytes` legacy bytes.
    pub(crate) fn used(&mut self, bytes: u64) {
        self.used = self.used.saturating_add(bytes);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.granted == 0 && self.used == 0 {
            return;
        }
        if let Err(e) = self
            .store
            .settle_rewrite(&self.ns, self.granted, self.used, &self.throttle)
        {
            eprintln!(
                "WARN: layout learner: rewrite settle for {} failed ({e}); the bucket refills",
                self.ns
            );
        }
    }
}

/// Reserve up to `want` rewrite bytes for one pass on `ns`, before it
/// plans: at least `want_min` (its smallest legacy segment) whenever the
/// shared bucket is not in debt, so a namespace with large segments is not
/// starved by others' small jobs.
pub(crate) fn reserve(
    state: &AppState,
    ns: &NamespaceId,
    want_min: u64,
    want: u64,
    segment_cap: u64,
) -> Reservation {
    let throttle = throttle(segment_cap);
    let store = Arc::clone(state.layout.store());
    let granted = if want == 0 {
        0
    } else {
        store
            .reserve_rewrite(&ns.0, want_min, want, &throttle)
            .unwrap_or_else(|e| {
                eprintln!(
                    "WARN: layout learner: rewrite reserve for {} failed ({e})",
                    ns.0
                );
                0
            })
    };
    // The next scan sees the bucket as it is now.
    *state.layout.hint.lock().unwrap() = None;
    Reservation {
        store,
        ns: ns.0.clone(),
        throttle,
        granted,
        used: 0,
    }
}

/// Count `bytes` of legacy input rewritten (metrics).
pub(crate) fn record_rewrite(bytes: u64) {
    if bytes > 0 {
        with(|r| r.rewrite_bytes += bytes);
    }
}

/// The rewrite's work in `manifest`: `None` when no segment is outside the
/// current layout epoch, else the smallest such segment's known size (0
/// when no size is known).
pub(crate) fn smallest_legacy(manifest: &kosha_core::Manifest) -> Option<u64> {
    let epoch = current_epoch(manifest)?;
    let mut legacy = manifest
        .segments
        .iter()
        .filter(|e| e.level.as_ref().is_none_or(|t| t.epoch != epoch))
        .peekable();
    legacy.peek()?;
    Some(legacy.filter_map(|e| e.size_bytes).min().unwrap_or(0))
}

fn current_epoch(manifest: &kosha_core::Manifest) -> Option<u32> {
    manifest
        .schema
        .as_ref()
        .and_then(|s| s.layout.as_ref())
        .filter(|l| !l.key_columns().is_empty())
        .map(|l| l.epoch)
}

/// Legacy input bytes of a planned merge (segments not in the namespace's
/// current layout epoch), from the pass's size map.
pub(crate) fn legacy_input_bytes(
    plan: &kosha_write::MergePlan,
    sizes: &HashMap<kosha_core::SegmentId, u64>,
) -> u64 {
    let Some(epoch) = plan.layout.as_ref().map(|l| l.epoch) else {
        return 0;
    };
    plan.inputs
        .iter()
        .filter(|e| e.level.as_ref().is_none_or(|t| t.epoch != epoch))
        .map(|e| {
            sizes
                .get(&e.segment_id)
                .copied()
                .or(e.size_bytes)
                .unwrap_or(0)
        })
        .sum()
}

/// The manifests whose segments a search of `ns` reads: `ns`'s own, or
/// every shard's for a sharded root.
fn data_manifests(state: &AppState, ns: &NamespaceId) -> Option<Vec<kosha_core::Manifest>> {
    let root = state.indexer.manifest_cloned(ns)?;
    match root.shards {
        None => Some(vec![root]),
        Some(n) => Some(
            kosha_core::sharding::shard_namespaces(ns, n)
                .iter()
                .filter_map(|s| state.indexer.manifest_cloned(s))
                .collect(),
        ),
    }
}

fn costs(state: &AppState, manifests: &[kosha_core::Manifest]) -> Costs {
    let policy = state.indexer.compaction_policy();
    let mut c = Costs::default();
    let mut wa: f64 = 0.0;
    for m in manifests {
        let shape = kosha_write::layout_compaction::LevelShape::of(m, policy);
        let bytes: u64 = m.segments.iter().filter_map(|e| e.size_bytes).sum();
        c.namespace_bytes += bytes;
        c.segments += m.segments.len() as u64;
        // Phase F: in bulk mode a re-key is one pass of the data (legacy
        // segments sorted straight into a generation, design case 9).
        let m_wa = if policy.layout.bulk_mode() {
            1.0
        } else {
            levelled_rewrite_wa(bytes, shape.s_target, shape.t)
        };
        wa = wa.max(m_wa);
        if let Some(epoch) = current_epoch(m) {
            c.legacy_bytes += m
                .segments
                .iter()
                .filter(|e| e.level.as_ref().is_none_or(|t| t.epoch != epoch))
                .filter_map(|e| e.size_bytes)
                .sum::<u64>();
        }
    }
    c.rewrite_wa = wa;
    // Ms per open: from the evidence window (measured where the searches
    // ran); no pod-local fallback, so an unmeasured cost means no change.
    c.rewrite_ms_per_byte = with(|r| r.rewrite_ms_per_byte);
    c
}

fn outcome_name(o: Outcome) -> &'static str {
    match o {
        Outcome::Override => "override",
        Outcome::NotDue => "not_due",
        Outcome::NoEvidence => "no_evidence",
        Outcome::Keep => "keep",
        Outcome::NoMargin => "no_margin",
        Outcome::Pending => "pending",
        Outcome::Dwell => "dwell",
        Outcome::Debt => "debt",
        Outcome::NoCost => "no_cost",
        Outcome::NoPayback => "no_payback",
        Outcome::Apply => "apply",
    }
}

fn load_state(state: &AppState, ns: &NamespaceId) -> Result<LearnerState, String> {
    Ok(state
        .layout
        .store()
        .load_state(&ns.0)?
        .and_then(|json| serde_json::from_str(&json).ok())
        .unwrap_or_default())
}

fn save_state(state: &AppState, ns: &NamespaceId, learner: &LearnerState) {
    let json = serde_json::to_string(learner).unwrap_or_default();
    if let Err(e) = state.layout.store().save_state(&ns.0, &json) {
        eprintln!("WARN: layout learner: state of {} not saved ({e})", ns.0);
    }
}

/// Publish `ns` the way this role publishes: unfenced on an indexer.
fn publish(state: &AppState, ns: &NamespaceId) -> Result<(), kosha_core::KoshaError> {
    if state.role == crate::role::Role::Indexer {
        state.publish_namespace_unfenced(ns)
    } else {
        state.publish_namespace(ns)
    }
}

/// Whether this pod may write `ns`'s manifest: an indexer always
/// (unfenced CAS + rebase, like its compaction), a writer when leases are
/// off or it holds `ns`'s lease.
fn may_write(state: &AppState, ns: &NamespaceId) -> bool {
    state.role == crate::role::Role::Indexer
        || !state.writer_leases.enabled()
        || state.writer_leases.holds_live(ns)
}

/// Evaluate `ns` now (an unsharded namespace or a sharded root) under its
/// learner lease; apply and publish the key when the rule says so. `None`
/// when skipped (switch off, unknown, a shard, another pod's turn, not due,
/// or the store unreachable).
pub(crate) fn evaluate_namespace(state: &AppState, ns: &NamespaceId) -> Option<Evaluation> {
    if !in_scope(state, ns) || kosha_core::sharding::shard_index_of(ns).is_some() {
        return None;
    }
    let cfg = config();
    let day = today(cfg);
    let due_in = cfg.eval_every_days.max(1) as i64;
    if state
        .layout
        .evaluated
        .lock()
        .unwrap()
        .get(&ns.0)
        .is_some_and(|d| day - d < due_in)
    {
        return None;
    }
    let root = state.indexer.manifest_cloned(ns)?;
    // Phase D: a disabled namespace is never evaluated (no learner state
    // is written for it either).
    if kosha_write::layout_compaction::layout_disabled(&root) {
        return None;
    }
    if root.shards.is_none() && !may_write(state, ns) {
        return None;
    }
    if !state
        .writer_leases
        .try_acquire_learner_lease(ns, &state.controller)
    {
        return None;
    }
    let result = evaluate_leased(state, ns, &root, day);
    state
        .writer_leases
        .release_learner_lease(ns, &state.controller);
    // The shard push runs after the lease is released: it may publish many
    // shards (minutes), and it is idempotent and safe to run on any pod.
    if root.shards.is_some() && result.as_ref().is_some_and(|e| e.outcome == Outcome::Apply) {
        sync_root(state, ns);
    }
    result
}

fn evaluate_leased(
    state: &AppState,
    ns: &NamespaceId,
    root: &kosha_core::Manifest,
    day: i64,
) -> Option<Evaluation> {
    let cfg = config();
    let mut learner = match load_state(state, ns) {
        Ok(l) => l,
        Err(e) => {
            eprintln!(
                "WARN: layout learner: state of {} unreadable ({e}); skipped",
                ns.0
            );
            return None;
        }
    };
    let remember = |d: i64| {
        let mut cache = state.layout.evaluated.lock().unwrap();
        if cache.len() >= MAX_EVAL_CACHE {
            cache.clear();
        }
        cache.insert(ns.0.clone(), d);
    };
    if let Some(d) = learner
        .last_eval_day
        .filter(|d| day - d < cfg.eval_every_days.max(1) as i64)
    {
        remember(d);
        return None;
    }
    let manifests = data_manifests(state, ns)?;
    let layout = root.schema.as_ref().and_then(|s| s.layout.clone());
    let costs = costs(state, &manifests);
    let evidence = match evidence(state, ns) {
        Ok(ev) => ev,
        Err(e) => {
            eprintln!(
                "WARN: layout learner: evidence of {} unreadable ({e}); skipped",
                ns.0
            );
            return None;
        }
    };
    let now = now_ms();
    let eval = evaluate(&mut learner, &evidence, layout.as_ref(), &costs, now, cfg);
    if eval.outcome != Outcome::NotDue {
        with(|r| *r.evaluations.entry(outcome_name(eval.outcome)).or_default() += 1);
    }
    if eval.outcome == Outcome::Apply && apply(state, ns, &eval) {
        learner.applied(&eval);
        with(|r| r.applied += 1);
    }
    save_state(state, ns, &learner);
    remember(day);
    Some(eval)
}

/// Apply `eval`'s key to `ns` (and every shard of a root). `true` when the
/// key is now `ns`'s.
fn apply(state: &AppState, ns: &NamespaceId, eval: &Evaluation) -> bool {
    let evidence = format!(
        "wasted_opens={} queries={} days={} incumbent={}",
        eval.candidate_score,
        eval.filtered_queries,
        eval.evidence_days,
        eval.incumbent.join("+")
    );
    match state
        .indexer
        .apply_learned_layout(ns, eval.candidate.clone(), Some(evidence))
    {
        Ok(true) => {
            if let Err(e) = publish(state, ns) {
                eprintln!(
                    "WARN: layout learner: applied key {:?} to {} but the publish failed ({e}); \
                     the next publish carries it",
                    eval.candidate, ns.0
                );
            }
            println!(
                "layout learner: ns={} applied learned key {:?} (score {} vs incumbent {:?} {})",
                ns.0, eval.candidate, eval.candidate_score, eval.incumbent, eval.incumbent_score
            );
            true
        }
        Ok(false) => false,
        Err(e) => {
            eprintln!(
                "WARN: layout learner: could not apply key {:?} to {}: {e}",
                eval.candidate, ns.0
            );
            false
        }
    }
}

/// Push a sharded root's learned key to each of its shards this pod may
/// write (all of them on an indexer). Idempotent: a shard already on the
/// key, or with a declared key / `disabled` of its own, is left alone.
/// Returns the shards changed.
pub(crate) fn sync_root(state: &AppState, root: &NamespaceId) -> usize {
    if !in_scope(state, root) {
        return 0;
    }
    let Some(manifest) = state.indexer.manifest_cloned(root) else {
        return 0;
    };
    let (Some(n), Some(layout)) = (
        manifest.shards,
        manifest.schema.as_ref().and_then(|s| s.layout.clone()),
    ) else {
        return 0;
    };
    let kosha_core::KeySource::Learned { evidence, .. } = &layout.source else {
        return 0;
    };
    let key = layout.key_columns();
    if key.is_empty() || layout.disabled {
        return 0;
    }
    let mut changed = 0;
    for shard in kosha_core::sharding::shard_namespaces(root, n) {
        if !may_write(state, &shard) {
            continue;
        }
        let Some(m) = state.indexer.manifest_cloned(&shard) else {
            continue;
        };
        let current = m.schema.as_ref().and_then(|s| s.layout.as_ref());
        if current.is_some_and(|l| l.is_override() || l.key_columns() == key) {
            continue;
        }
        match state
            .indexer
            .apply_learned_layout(&shard, key.clone(), evidence.clone())
        {
            Ok(true) => {
                changed += 1;
                if let Err(e) = publish(state, &shard) {
                    eprintln!(
                        "WARN: layout learner: shard {} took the root's key but the publish \
                         failed ({e}); the next publish carries it",
                        shard.0
                    );
                }
            }
            Ok(false) => {}
            Err(e) => eprintln!(
                "WARN: layout learner: could not push key {key:?} to shard {}: {e}",
                shard.0
            ),
        }
    }
    changed
}

/// Every sharded root this pod knows: push learned keys to their shards.
pub(crate) fn sync_shards(state: &AppState) -> usize {
    state
        .indexer
        .namespaces()
        .into_iter()
        .filter(|ns| state.indexer.shard_count(ns).is_some())
        .map(|root| sync_root(state, &root))
        .sum()
}

/// Retention, at most once per learner tick per pod (bounded batches).
fn prune(state: &AppState) {
    let cfg = config();
    let mut last = state.layout.last_prune.lock().unwrap();
    if last.is_some_and(|t| t.elapsed() < Duration::from_secs(600)) {
        return;
    }
    *last = Some(Instant::now());
    drop(last);
    let keep = retention_days(cfg);
    let idle = Duration::from_millis((keep * cfg.day_ms).max(0) as u64);
    // Today and yesterday are trimmed back to the per-day caps; older days
    // were trimmed when they were recent.
    let day = today(cfg);
    if let Err(e) = state.layout.store().prune(day - keep, day - 1, idle) {
        eprintln!("WARN: layout learner: retention failed ({e})");
    }
}

/// The pod-measured compaction cost survives restarts: saved to the store
/// when measured here, loaded when not (a restarted indexer would
/// otherwise answer `no_cost` until its first compaction).
fn sync_costs(state: &AppState) {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct Saved {
        rewrite_ms_per_byte: f64,
    }
    let store = state.layout.store();
    match with(|r| r.rewrite_ms_per_byte) {
        Some(v) => {
            let json = serde_json::to_string(&Saved {
                rewrite_ms_per_byte: v,
            })
            .unwrap_or_default();
            if let Err(e) = store.save_state(COSTS_KEY, &json) {
                eprintln!("WARN: layout learner: compaction cost not saved ({e})");
            }
        }
        None => {
            if let Ok(Some(json)) = store.load_state(COSTS_KEY) {
                if let Ok(saved) = serde_json::from_str::<Saved>(&json) {
                    with(|r| {
                        r.rewrite_ms_per_byte
                            .get_or_insert(saved.rewrite_ms_per_byte);
                    });
                }
            }
        }
    }
}

/// One evaluation round: retention, the persisted compaction cost, the
/// next page of namespaces with evidence in the window (one pod each,
/// through the learner lease; the page cursor wraps), then the shard push.
pub(crate) fn evaluate_all(state: &AppState) {
    prune(state);
    sync_costs(state);
    let cfg = config();
    let from = today(cfg) - cfg.score_window_days.max(1) as i64 + 1;
    let after = state.layout.cursor.lock().unwrap().clone();
    match state
        .layout
        .store()
        .namespaces(from, &after, NAMESPACES_PER_ROUND)
    {
        Ok(names) => {
            *state.layout.cursor.lock().unwrap() = if names.len() < NAMESPACES_PER_ROUND {
                String::new()
            } else {
                names.last().cloned().unwrap_or_default()
            };
            for name in names {
                evaluate_namespace(state, &NamespaceId(name));
            }
        }
        Err(e) => eprintln!("WARN: layout learner: namespaces unreadable ({e})"),
    }
    sync_shards(state);
}

/// `KOSHA_LAYOUT_LEARN_TICK_SECS` (default 3600): how often the evaluation
/// round runs; each namespace is still evaluated at most once per day.
pub(crate) fn spawn(state: std::sync::Arc<AppState>) {
    if !enabled(&state) {
        return;
    }
    let tick = Duration::from_secs(
        env_u64("KOSHA_LAYOUT_LEARN_TICK_SECS")
            .unwrap_or(3600)
            .max(1),
    );
    println!(
        "layout learner: on (KOSHA_LAYOUT_COMPACTION), evaluating every {} s, day = {} s",
        tick.as_secs(),
        config().day_ms / 1000
    );
    let weak = std::sync::Arc::downgrade(&state);
    drop(state);
    let _ = std::thread::Builder::new()
        .name("kosha-layout-learner".into())
        .spawn(move || loop {
            std::thread::sleep(tick);
            let Some(state) = weak.upgrade() else {
                return;
            };
            if state.shutdown.draining() {
                return;
            }
            evaluate_all(&state);
        });
}

/// `GET /v1/namespaces/{ns}/layout`: the current key and its provenance,
/// the level shape, the learner's evidence and last evaluation (with its
/// predicted saving), the measured costs and the rewrite throttle.
pub(crate) fn explain(state: &AppState, ns: &NamespaceId) -> Option<serde_json::Value> {
    let manifest = state.indexer.manifest_cloned(ns)?;
    let layout = manifest.schema.as_ref().and_then(|s| s.layout.clone());
    let policy = state.indexer.compaction_policy();
    let shape = kosha_write::layout_compaction::LevelShape::of(&manifest, policy);
    let epoch = layout.as_ref().map(|l| l.epoch);
    let mut levels: std::collections::BTreeMap<String, (u64, u64)> = Default::default();
    for e in &manifest.segments {
        let name = match (&e.level, epoch) {
            (Some(t), Some(ep)) if t.epoch == ep => format!("L{}", t.level),
            _ => "legacy".to_string(),
        };
        let slot = levels.entry(name).or_default();
        slot.0 += 1;
        slot.1 += e.size_bytes.unwrap_or(0);
    }
    let levels: serde_json::Map<String, serde_json::Value> = levels
        .into_iter()
        .map(|(k, (n, b))| (k, serde_json::json!({"segments": n, "bytes": b})))
        .collect();
    let cfg = config();
    let now = now_ms();
    let totals = evidence(state, ns).ok().map(|ev| ev.totals(now, cfg));
    let ms_per_open = totals.as_ref().and_then(|t| t.ms_per_open());
    let last = load_state(state, ns).ok().and_then(|l| l.last);
    let throttle = throttle(policy.max_merged_segment_bytes);
    let snapshot = state.layout.store().rewrite_snapshot(&throttle).ok();
    let (rewrite_ms_per_byte, applied, evaluations, rewrite_bytes, flush) = with(|r| {
        (
            r.rewrite_ms_per_byte,
            r.applied,
            r.evaluations.clone(),
            r.rewrite_bytes,
            serde_json::json!({
                "rows": r.flushed_rows,
                "failures": r.flush_failures,
                "dropped_observations": r.dropped_observations,
                "dropped_rows": r.dropped_rows,
            }),
        )
    });
    Some(serde_json::json!({
        "namespace": ns.0,
        "enabled": policy.layout.enabled,
        "in_scope": policy.layout.in_scope(&ns.0),
        "layout": layout,
        "mode": match (policy.layout.active(&ns.0, &manifest), kosha_write::layout_compaction::sort_spec(&manifest)) {
            (false, _) => "off",
            (true, Some(_)) => "clustered",
            (true, None) => "arrival",
        },
        "shape": {"size_ratio": shape.t, "segment_bytes": shape.s_target, "job_max_bytes": shape.job_max},
        "selector": if policy.layout.bulk_mode() { "bulk" } else { "levelled" },
        "bulk": policy.layout.bulk_mode().then(|| {
            // Phase G: the streamed job bound when this pod streams.
            let mut streamed = policy.clone();
            crate::merge_streams::bulk_policy(state, ns, &mut streamed);
            let b = kosha_write::layout_bulk::BulkShape::of(&streamed);
            let g = kosha_write::layout_bulk::gauges_of(&manifest);
            serde_json::json!({
                "size_trigger_bytes": b.size_trigger,
                "cold_ms": policy.layout.bulk.cold_ms,
                "job_max_bytes": b.job_max,
                "streamed_inputs": streamed.layout.bulk.streamed_job_bytes.is_some(),
                "segment_bytes": b.s_cap,
                "unsorted_bytes": g.unsorted_bytes,
                "range_unsorted_bytes_max": g.max_range_unsorted_bytes,
                "ranges": g.ranges,
                "generations": g.generations,
            })
        }),
        "levels": levels,
        "evidence": totals,
        "evidence_store": state.layout.store().kind(),
        "last_evaluation": last,
        "learner": cfg,
        "costs": {
            "ms_per_open": ms_per_open,
            "rewrite_ms_per_byte": rewrite_ms_per_byte,
        },
        "rewrite_throttle": {
            "bytes_per_sec": throttle.rate,
            "capacity_bytes": throttle.capacity,
            "interval_secs": throttle.interval.as_secs(),
            "tokens": snapshot.as_ref().map(|s| s.tokens),
            "namespace_waiting": snapshot.as_ref().map(|s| s.recent.contains(&ns.0)),
        },
        "pod": {
            "keys_applied": applied,
            "evaluations": evaluations,
            "rewrite_bytes": rewrite_bytes,
            "pending_namespaces": state.layout.pending_namespaces(),
            "evidence_flush": flush,
        },
    }))
}

/// Count one layout compaction group: `kind` is `plain` (arrival or today's merge), `move`,
/// `merge` (levels) or `rewrite` (legacy inputs re-sorted).
pub(crate) fn record_job(kind: &'static str, written_bytes: u64) {
    with(|r| {
        let slot = r.jobs.entry(kind).or_default();
        slot.0 += 1;
        slot.1 += written_bytes;
    });
}

/// The kind of a planned group for [`record_job`].
pub(crate) fn job_kind(plan: &kosha_write::MergePlan, legacy_bytes: u64) -> &'static str {
    // Phase F: a bulk-mode plan names itself (tier, bulk, runs-merge, move,
    // purge, rewrite).
    if let Some(job) = plan.layout.as_ref().and_then(|l| l.bulk.as_ref()) {
        return job.kind.name();
    }
    match plan.layout.as_ref().map(|l| l.kind) {
        None => "plain",
        Some(kosha_write::layout_compaction::PlanKind::Move) => "move",
        Some(_) if legacy_bytes > 0 => "rewrite",
        Some(_) => "merge",
    }
}

/// `/metrics` families of the layout learner and layout compaction,
/// registered only with `KOSHA_LAYOUT_COMPACTION` on.
#[derive(Debug)]
pub(crate) struct LayoutCollector;

impl prometheus_client::collector::Collector for LayoutCollector {
    fn encode(
        &self,
        mut encoder: prometheus_client::encoding::DescriptorEncoder,
    ) -> Result<(), std::fmt::Error> {
        use prometheus_client::encoding::EncodeMetric;
        use prometheus_client::metrics::counter::ConstCounter;
        use prometheus_client::metrics::gauge::ConstGauge;
        use prometheus_client::metrics::MetricType;
        let (applied, rewrite, mut evals, mut jobs, flushed, failures, dropped, dropped_rows) =
            with(|r| {
                (
                    r.applied,
                    r.rewrite_bytes,
                    r.evaluations
                        .iter()
                        .map(|(k, v)| (*k, *v))
                        .collect::<Vec<_>>(),
                    r.jobs.iter().map(|(k, v)| (*k, *v)).collect::<Vec<_>>(),
                    r.flushed_rows,
                    r.flush_failures,
                    r.dropped_observations,
                    r.dropped_rows,
                )
            });
        for (name, help, v) in [
            (
                "kosha_layout_evidence_flushed_rows",
                "Learner evidence rows this pod flushed to the control store.",
                flushed,
            ),
            (
                "kosha_layout_evidence_flush_failures",
                "Learner evidence flushes that failed (deltas kept for the next flush).",
                failures,
            ),
            (
                "kosha_layout_evidence_dropped_observations",
                "Searches not recorded because the pending evidence map was full.",
                dropped,
            ),
            (
                "kosha_layout_evidence_dropped_rows",
                "Evidence rows the store cannot take (bounds, refused values), dropped.",
                dropped_rows,
            ),
        ] {
            let c = ConstCounter::new(v);
            c.encode(encoder.encode_descriptor(name, help, None, c.metric_type())?)?;
        }
        evals.sort();
        jobs.sort();
        let c = ConstCounter::new(applied);
        c.encode(encoder.encode_descriptor(
            "kosha_layout_keys_applied",
            "Learned clustering keys this pod applied.",
            None,
            c.metric_type(),
        )?)?;
        let c = ConstCounter::new(rewrite);
        c.encode(encoder.encode_descriptor(
            "kosha_layout_rewrite_bytes",
            "Legacy segment bytes rewritten into the current layout epoch.",
            None,
            c.metric_type(),
        )?)?;
        let mut family = encoder.encode_descriptor(
            "kosha_layout_evaluations",
            "Learned-key evaluations, by outcome.",
            None,
            MetricType::Counter,
        )?;
        for (outcome, n) in &evals {
            ConstCounter::new(*n).encode(family.encode_family(&[("outcome", *outcome)])?)?;
        }
        let mut family = encoder.encode_descriptor(
            "kosha_layout_compaction_jobs",
            "Layout compaction groups published, by kind (plain, move, merge, rewrite; bulk mode: tier, bulk, runs-merge, move, purge, rewrite).",
            None,
            MetricType::Counter,
        )?;
        for (kind, (n, _)) in &jobs {
            ConstCounter::new(*n).encode(family.encode_family(&[("kind", *kind)])?)?;
        }
        let mut family = encoder.encode_descriptor(
            "kosha_layout_compaction_written_bytes",
            "Bytes written by layout compaction groups, by kind (write amplification = this / flushed bytes).",
            None,
            MetricType::Counter,
        )?;
        for (kind, (_, b)) in &jobs {
            ConstCounter::new(*b).encode(family.encode_family(&[("kind", *kind)])?)?;
        }
        // Phase F (bulk mode): flushed bytes (the WA denominator), the
        // pod's WA, and per-namespace unsorted bytes / ranges / levels.
        let policy_bulk = kosha_write::layout_compaction::LayoutPolicy::default().bulk_mode();
        if policy_bulk {
            let flushed = kosha_write::layout_bulk::flushed_bytes_total();
            let written: u64 = jobs.iter().map(|(_, (_, b))| *b).sum();
            let c = ConstCounter::new(flushed);
            c.encode(encoder.encode_descriptor(
                "kosha_layout_bulk_flushed_bytes",
                "Flush bytes this pod saw arrive in bulk-mode namespaces (each flush once): the write-amplification denominator.",
                None,
                c.metric_type(),
            )?)?;
            let wa = if flushed == 0 {
                0.0
            } else {
                (flushed + written) as f64 / flushed as f64
            };
            let g = ConstGauge::new(wa);
            g.encode(encoder.encode_descriptor(
                "kosha_layout_bulk_write_amplification",
                "(flushed + layout-compaction written bytes) / flushed bytes, since this pod started (0 before any flush).",
                None,
                g.metric_type(),
            )?)?;
            let snap = kosha_write::layout_bulk::gauges_snapshot();
            for (name, help, get) in [
                (
                    "kosha_layout_bulk_unsorted_bytes",
                    "Level-0 (unsorted) bytes of a bulk-mode namespace.",
                    (|g: &kosha_write::layout_bulk::BulkGauges| g.unsorted_bytes)
                        as fn(&kosha_write::layout_bulk::BulkGauges) -> u64,
                ),
                (
                    "kosha_layout_bulk_range_unsorted_bytes_max",
                    "Unsorted bytes of the namespace's largest key range (level-0 overlap component).",
                    |g| g.max_range_unsorted_bytes,
                ),
                (
                    "kosha_layout_bulk_ranges",
                    "Key ranges (level-0 overlap components) waiting to be sorted.",
                    |g| g.ranges,
                ),
                (
                    "kosha_layout_bulk_generations",
                    "Sorted generations (levels >= 1 holding a segment).",
                    |g| g.generations,
                ),
            ] {
                let mut family =
                    encoder.encode_descriptor(name, help, None, MetricType::Gauge)?;
                for (ns, g) in &snap {
                    ConstGauge::new(get(g) as i64)
                        .encode(family.encode_family(&[("namespace", ns.as_str())])?)?;
                }
            }
            let mut family = encoder.encode_descriptor(
                "kosha_layout_bulk_segments",
                "Segments per level of a bulk-mode namespace (level 0 = unsorted runs).",
                None,
                MetricType::Gauge,
            )?;
            for (ns, g) in &snap {
                for (level, n) in &g.segments_per_level {
                    let level = level.to_string();
                    ConstGauge::new(*n as i64).encode(family.encode_family(&[
                        ("namespace", ns.as_str()),
                        ("level", level.as_str()),
                    ])?)?;
                }
            }
        }
        Ok(())
    }
}
