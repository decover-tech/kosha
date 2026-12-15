//! G2/G3 phase B steps 3-4 (server side): learned clustering keys applied
//! automatically, the throttle of the background rewrite, and the explain
//! endpoint `GET /v1/namespaces/{ns}/layout`.
//!
//! Everything here is inert unless `KOSHA_LAYOUT_COMPACTION` is on.
//!
//! - **Evidence** ([`observe`], fed from every filtered search, and read
//!   through the one function [`evidence`]): day buckets per namespace
//!   ([`kosha_core::layout_learner::NamespaceEvidence`]), in memory on the
//!   pod that served the search, at most [`MAX_NAMESPACES`] namespaces
//!   (least recently observed evicted). Not persisted: a restart starts the
//!   evidence window again, and with split query / indexer pods the
//!   indexer sees no searches, so it never applies a key there (fails
//!   safe; a Postgres table of daily aggregates, design §6.1, is what
//!   split mode needs).
//! - **Costs**: an EWMA of search wall ms per opened segment and of
//!   compaction wall ms per written byte, both measured in-process.
//! - **Evaluation** ([`spawn`]): every `KOSHA_LAYOUT_LEARN_TICK_SECS`, each
//!   observed namespace this pod writes is evaluated (at most once per
//!   learner day). An `Apply` goes through `Indexer::apply_learned_layout`
//!   (the schema path, provenance recorded; never over a declared key or
//!   `disabled`) and is published like any schema change. Its epoch bump
//!   makes every existing segment legacy, which the levelled selector
//!   rewrites within [`rewrite_budget`].

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use kosha_core::layout_learner::{
    evaluate, levelled_rewrite_wa, Costs, Evaluation, LearnerConfig, LearnerState,
    NamespaceEvidence, Outcome,
};
use kosha_core::{NamespaceId, SearchQuery};

use crate::AppState;

/// Namespaces whose evidence this pod keeps (each <= ~75 KB, see
/// `kosha_core::layout_learner`): <= ~75 MB worst case.
pub(crate) const MAX_NAMESPACES: usize = 1_000;

/// EWMA weights: searches are many and noisy (1/20); compaction passes are
/// few (1/5).
const OPEN_ALPHA: f64 = 0.05;
const REWRITE_ALPHA: f64 = 0.2;

struct Entry {
    evidence: NamespaceEvidence,
    state: LearnerState,
    last_touch: u64,
}

#[derive(Default)]
struct Registry {
    tick: u64,
    namespaces: HashMap<String, Entry>,
    open_ms: Option<f64>,
    rewrite_ms_per_byte: Option<f64>,
    applied: u64,
    evaluations: HashMap<&'static str, u64>,
    /// Rewrite throttle: pod-wide token bucket + per-namespace last rewrite.
    tokens: f64,
    refilled_at: Option<Instant>,
    last_rewrite: HashMap<String, Instant>,
    rewrite_bytes: u64,
    /// Layout compaction jobs and bytes written, by kind.
    jobs: HashMap<&'static str, (u64, u64)>,
}

static REGISTRY: Mutex<Option<Registry>> = Mutex::new(None);

fn with<R>(f: impl FnOnce(&mut Registry) -> R) -> R {
    let mut guard = REGISTRY.lock().unwrap();
    f(guard.get_or_insert_with(Registry::default))
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok())
}

fn env_f64(name: &str) -> Option<f64> {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok())
}

/// The learner's windows and thresholds: design §6.2 defaults, each
/// overridable (`KOSHA_LAYOUT_LEARN_*`) so a test can compress a "day".
pub(crate) fn config() -> &'static LearnerConfig {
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

fn enabled(state: &AppState) -> bool {
    state.indexer.compaction_policy().layout.enabled
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// One filtered search on this pod (called next to
/// `filter_field_stats::record`).
pub(crate) fn observe(
    state: &AppState,
    ns: &NamespaceId,
    query: &SearchQuery,
    phases: &kosha_query::SearchPhaseStats,
    total_hits: usize,
) {
    if !enabled(state) {
        return;
    }
    let fields = kosha_query::filter_field_stats::prunable_filter_fields(query);
    if fields.is_empty() {
        return;
    }
    let opened = (phases.open_cold + phases.open_cached) as u64;
    let wasted = phases.segments_opened_no_filter_match as u64;
    let cfg = config();
    let now = now_ms();
    with(|r| {
        if opened > 0 {
            let sample = (phases.open_total_ms + phases.score_wall_ms) / opened as f64;
            r.open_ms = Some(match r.open_ms {
                Some(v) => v + OPEN_ALPHA * (sample - v),
                None => sample,
            });
        }
        r.tick += 1;
        let tick = r.tick;
        if !r.namespaces.contains_key(&ns.0) && r.namespaces.len() >= MAX_NAMESPACES {
            if let Some(oldest) = r
                .namespaces
                .iter()
                .min_by_key(|(_, e)| e.last_touch)
                .map(|(k, _)| k.clone())
            {
                r.namespaces.remove(&oldest);
            }
        }
        let entry = r.namespaces.entry(ns.0.clone()).or_insert_with(|| Entry {
            evidence: NamespaceEvidence::default(),
            state: LearnerState::default(),
            last_touch: tick,
        });
        entry.last_touch = tick;
        entry
            .evidence
            .observe(now, cfg, &fields, opened, wasted, total_hits as u64);
    });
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

/// The evidence the scorer reads: the one place the learner reads its
/// inputs, so a change of how they are counted stays here.
pub(crate) fn evidence(ns: &NamespaceId) -> Option<NamespaceEvidence> {
    with(|r| r.namespaces.get(&ns.0).map(|e| e.evidence.clone()))
}

/// `KOSHA_LAYOUT_REWRITE_BYTES_PER_SEC`: pod-wide rate of the background
/// rewrite. Default 32 MiB/s: a proposal (rollout is the user's decision),
/// about a quarter of one core's merge rate on the laptop runs.
fn rewrite_rate() -> f64 {
    static R: OnceLock<f64> = OnceLock::new();
    *R.get_or_init(|| env_u64("KOSHA_LAYOUT_REWRITE_BYTES_PER_SEC").unwrap_or(32 << 20) as f64)
}

/// `KOSHA_LAYOUT_REWRITE_INTERVAL_SECS`: at most one rewrite job per
/// namespace per this interval (default 600 s, proposal).
fn rewrite_interval() -> Duration {
    static D: OnceLock<Duration> = OnceLock::new();
    *D.get_or_init(|| {
        Duration::from_secs(env_u64("KOSHA_LAYOUT_REWRITE_INTERVAL_SECS").unwrap_or(600))
    })
}

/// Bytes of legacy segments the next pass on `ns` may rewrite: the
/// pod-wide bucket's tokens (capacity: 10 minutes of the rate, and at least
/// one segment cap so a single job can ever run), or 0 while `ns` rewrote
/// within the interval.
pub(crate) fn rewrite_budget(ns: &NamespaceId, segment_cap: u64) -> u64 {
    let now = Instant::now();
    let rate = rewrite_rate();
    let capacity = (rate * 600.0).max(segment_cap as f64);
    with(|r| {
        let elapsed = r
            .refilled_at
            .map_or(capacity / rate.max(1.0), |t| (now - t).as_secs_f64());
        r.tokens = (r.tokens + elapsed * rate).min(capacity);
        r.refilled_at = Some(now);
        if r.last_rewrite
            .get(&ns.0)
            .is_some_and(|t| now - *t < rewrite_interval())
        {
            return 0;
        }
        r.tokens as u64
    })
}

/// Debit a rewrite pass of `bytes` legacy input bytes on `ns`.
pub(crate) fn debit_rewrite(ns: &NamespaceId, bytes: u64) {
    if bytes == 0 {
        return;
    }
    with(|r| {
        r.tokens = (r.tokens - bytes as f64).max(0.0);
        r.last_rewrite.insert(ns.0.clone(), Instant::now());
        r.rewrite_bytes += bytes;
        if r.last_rewrite.len() > MAX_NAMESPACES * 4 {
            let cutoff = Instant::now() - rewrite_interval();
            r.last_rewrite.retain(|_, t| *t >= cutoff);
        }
    });
}

/// Legacy input bytes of a planned merge (segments not in the namespace's
/// current layout epoch), from the pass's size map.
pub(crate) fn legacy_input_bytes(
    manifest: &kosha_core::Manifest,
    plan: &kosha_write::MergePlan,
    sizes: &HashMap<kosha_core::SegmentId, u64>,
) -> u64 {
    let Some(epoch) = plan.layout.as_ref().map(|l| l.epoch) else {
        return 0;
    };
    let _ = manifest;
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

fn costs(state: &AppState, manifest: &kosha_core::Manifest) -> Costs {
    let policy = state.indexer.compaction_policy();
    let shape = kosha_write::layout_compaction::LevelShape::of(manifest, policy);
    let bytes: u64 = manifest.segments.iter().filter_map(|e| e.size_bytes).sum();
    let epoch = manifest
        .schema
        .as_ref()
        .and_then(|s| s.layout.as_ref())
        .filter(|l| !l.key_columns().is_empty())
        .map(|l| l.epoch);
    let legacy_bytes = match epoch {
        Some(epoch) => manifest
            .segments
            .iter()
            .filter(|e| e.level.as_ref().is_none_or(|t| t.epoch != epoch))
            .filter_map(|e| e.size_bytes)
            .sum(),
        None => 0,
    };
    let (open_ms, rewrite_ms_per_byte) = with(|r| (r.open_ms, r.rewrite_ms_per_byte));
    Costs {
        open_ms,
        rewrite_ms_per_byte,
        namespace_bytes: bytes,
        rewrite_wa: levelled_rewrite_wa(bytes, shape.s_target, shape.t),
        legacy_bytes,
        segments: manifest.segments.len() as u64,
    }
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

/// Evaluate `ns` now; apply and publish the key when the rule says so.
pub(crate) fn evaluate_namespace(state: &AppState, ns: &NamespaceId) -> Option<Evaluation> {
    if !enabled(state) {
        return None;
    }
    let manifest = state.indexer.manifest_cloned(ns)?;
    // A sharded root holds no segments; its shards learn on their own.
    if manifest.shards.is_some() {
        return None;
    }
    let layout = manifest.schema.as_ref().and_then(|s| s.layout.clone());
    let costs = costs(state, &manifest);
    let now = now_ms();
    let evidence = evidence(ns)?;
    let mut learner = with(|r| r.namespaces.get(&ns.0).map(|e| e.state.clone()))?;
    let eval = evaluate(
        &mut learner,
        &evidence,
        layout.as_ref(),
        &costs,
        now,
        config(),
    );
    with(|r| {
        if let Some(entry) = r.namespaces.get_mut(&ns.0) {
            entry.state = learner;
        }
        if eval.outcome != Outcome::NotDue {
            *r.evaluations.entry(outcome_name(eval.outcome)).or_default() += 1;
        }
    });
    if eval.outcome != Outcome::Apply {
        return Some(eval);
    }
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
            let publish = if state.role == crate::role::Role::Indexer {
                state.publish_namespace_unfenced(ns)
            } else {
                state.publish_namespace(ns)
            };
            if let Err(e) = publish {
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
            with(|r| {
                r.applied += 1;
                if let Some(entry) = r.namespaces.get_mut(&ns.0) {
                    entry.state.applied(&eval);
                }
            });
        }
        Ok(false) => {}
        Err(e) => eprintln!(
            "WARN: layout learner: could not apply key {:?} to {}: {e}",
            eval.candidate, ns.0
        ),
    }
    Some(eval)
}

/// One evaluation round over every observed namespace this pod writes.
pub(crate) fn evaluate_all(state: &AppState) {
    let names: Vec<String> = with(|r| r.namespaces.keys().cloned().collect());
    for name in names {
        evaluate_namespace(state, &NamespaceId(name));
    }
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
    let (totals, last, open_ms, rewrite_ms_per_byte, applied, evaluations, rewrite_bytes) =
        with(|r| {
            let entry = r.namespaces.get(&ns.0);
            (
                entry.map(|e| e.evidence.totals(now, cfg)),
                entry.and_then(|e| e.state.last.clone()),
                r.open_ms,
                r.rewrite_ms_per_byte,
                r.applied,
                r.evaluations.clone(),
                r.rewrite_bytes,
            )
        });
    Some(serde_json::json!({
        "namespace": ns.0,
        "enabled": policy.layout.enabled,
        "layout": layout,
        "mode": match (policy.layout.enabled, kosha_write::layout_compaction::sort_spec(&manifest)) {
            (false, _) => "off",
            (true, Some(_)) => "clustered",
            (true, None) => "arrival",
        },
        "shape": {"size_ratio": shape.t, "segment_bytes": shape.s_target, "job_max_bytes": shape.job_max},
        "levels": levels,
        "evidence": totals,
        "last_evaluation": last,
        "learner": cfg,
        "costs": {"open_ms": open_ms, "rewrite_ms_per_byte": rewrite_ms_per_byte},
        "pod": {"keys_applied": applied, "evaluations": evaluations, "rewrite_bytes": rewrite_bytes},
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
        use prometheus_client::metrics::MetricType;
        let (applied, rewrite, mut evals, mut jobs) = with(|r| {
            (
                r.applied,
                r.rewrite_bytes,
                r.evaluations
                    .iter()
                    .map(|(k, v)| (*k, *v))
                    .collect::<Vec<_>>(),
                r.jobs.iter().map(|(k, v)| (*k, *v)).collect::<Vec<_>>(),
            )
        });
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
            "Layout compaction groups published, by kind (plain, move, merge, rewrite).",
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
        Ok(())
    }
}
