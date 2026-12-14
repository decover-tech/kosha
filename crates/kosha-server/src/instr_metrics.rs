//! Test-branch instrumentation (perf/latency-instrumentation only; never PR'd
//! to main). Cheap, low-cardinality series and structured `instr:` log lines
//! for the open staging questions:
//!
//! - compaction / publish rebase aborts (`kosha_compaction_rebase_aborts_total{reason}`),
//! - segment open-state charge by component
//!   (`kosha_segment_open_charged_bytes_total{component}`, `kosha_segment_opens_total`)
//!   plus a periodic top-N namespaces log of resident segment-cache bytes,
//! - the query memory ledger (`kosha_query_ledger_*`), anti-starvation lone
//!   admits and lazy loads on a cache hit,
//! - `/v1/admin/gc` run summaries (log only),
//! - strong-read publication wait (`kosha_strong_read_publication_wait_seconds`,
//!   `kosha_strong_read_publication_outcomes_total{outcome}`).
//!
//! Every value is a process-wide atomic read at scrape time; recording never
//! takes a lock and nothing here changes behaviour or a default.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeMetric};
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::metrics::gauge::ConstGauge;
use prometheus_client::metrics::MetricType;

use kosha_core::NamespaceId;
use kosha_write::instr::RebaseAbortReason;

use crate::metrics::AtomicHistogram;

// ─── (a) rebase aborts ──────────────────────────────────────────────────────

/// Which publish path: a writer's (fenced) or a compaction's (unfenced).
pub(crate) fn publisher(fenced: bool) -> &'static str {
    if fenced {
        "write"
    } else {
        "compaction"
    }
}

/// Count and log a publish loop that gave up rebasing.
pub(crate) fn rebase_abort(
    ns: &NamespaceId,
    fenced: bool,
    attempt: u32,
    reason: RebaseAbortReason,
) {
    kosha_write::instr::record_rebase_abort(reason);
    eprintln!(
        "WARN: instr: event=rebase_abort namespace={} publisher={} attempt={attempt} reason={}",
        ns.0,
        publisher(fenced),
        reason.as_str()
    );
}

// ─── RC7 hydration sheds ────────────────────────────────────────────────────

/// `[search_hydration_limit, query_exceeds_hydration_ceiling]`.
static HYDRATION_SHEDS: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
/// `[registered, deduped]`.
static SHED_ACCESS: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];

/// One hydration-shed 429 answered (`over_ceiling`: the non-retryable form).
pub(crate) fn record_hydration_shed(over_ceiling: bool) {
    HYDRATION_SHEDS[usize::from(over_ceiling)].fetch_add(1, Ordering::Relaxed);
}

/// A shed search offered as warm-set demand: `registered` (counted for its
/// namespace) or deduped within `KOSHA_WARM_HINT_TTL_SECS`.
pub(crate) fn record_shed_access(registered: bool) {
    SHED_ACCESS[usize::from(!registered)].fetch_add(1, Ordering::Relaxed);
}

// ─── OS2 evicted doc-store sidecars ─────────────────────────────────────────

/// `[re-fetch passes, segments wanted, bytes fetched]`.
static SIDECAR_REFETCH: [AtomicU64; 3] = [const { AtomicU64::new(0) }; 3];

/// One `ensure_doc_index_sidecars_local` pass that found `wanted` cached
/// readers whose `doc_store.offsets` the disk cache had evicted.
pub(crate) fn record_sidecar_refetch(wanted: usize, bytes: u64) {
    SIDECAR_REFETCH[0].fetch_add(1, Ordering::Relaxed);
    SIDECAR_REFETCH[1].fetch_add(wanted as u64, Ordering::Relaxed);
    SIDECAR_REFETCH[2].fetch_add(bytes, Ordering::Relaxed);
}

// ─── (c) ledger gauges ──────────────────────────────────────────────────────

static LEDGER: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];

/// Store the ledger's figures for the next encode (called by `/metrics`).
pub(crate) fn set_ledger(f: kosha_query::instr::LedgerFigures) {
    for (slot, v) in LEDGER
        .iter()
        .zip([f.live, f.reserved, f.active, f.max_live])
    {
        slot.store(v, Ordering::Relaxed);
    }
}

// ─── (e) strong-read publication wait ───────────────────────────────────────

static STRONG_WAIT: LazyLock<AtomicHistogram> = LazyLock::new(AtomicHistogram::default);

/// How a strong read's wait for the writer's tail and this node's manifest
/// to agree ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StrongWaitOutcome {
    /// Agreed on the first attempt: no wait.
    Immediate,
    /// Agreed after at least one retry.
    CaughtUp,
    /// Gave up; the writer is at a newer manifest version than this node.
    GaveUpWriterAhead,
    /// Gave up; the writer is at an older version (restarting / behind).
    GaveUpWriterBehind,
    /// Gave up with equal versions (a stale tail, or a read token not covered).
    GaveUpOther,
    /// Left the loop with an error (tail fetch, refresh, bad request).
    Error,
}

impl StrongWaitOutcome {
    const ALL: [StrongWaitOutcome; 6] = [
        Self::Immediate,
        Self::CaughtUp,
        Self::GaveUpWriterAhead,
        Self::GaveUpWriterBehind,
        Self::GaveUpOther,
        Self::Error,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Immediate => "immediate",
            Self::CaughtUp => "caught_up",
            Self::GaveUpWriterAhead => "gave_up_writer_ahead",
            Self::GaveUpWriterBehind => "gave_up_writer_behind",
            Self::GaveUpOther => "gave_up_other",
            Self::Error => "error",
        }
    }

    /// The give-up outcome for the last `(writer, local)` mismatch seen.
    pub(crate) fn gave_up(writer: u64, local: u64) -> Self {
        match writer.cmp(&local) {
            std::cmp::Ordering::Greater => Self::GaveUpWriterAhead,
            std::cmp::Ordering::Less => Self::GaveUpWriterBehind,
            std::cmp::Ordering::Equal => Self::GaveUpOther,
        }
    }
}

static STRONG_OUTCOMES: [AtomicU64; StrongWaitOutcome::ALL.len()] =
    [const { AtomicU64::new(0) }; StrongWaitOutcome::ALL.len()];

/// Records one strong read's publication wait when dropped. The caller sets
/// `attempts` each loop iteration and `outcome` where it knows it; a return
/// that sets neither counts as [`StrongWaitOutcome::Error`] (or `Immediate`
/// / `CaughtUp` once [`Self::ok`] is called).
pub(crate) struct StrongWait {
    started: Instant,
    pub attempts: u32,
    outcome: Option<StrongWaitOutcome>,
}

impl StrongWait {
    pub(crate) fn start() -> Self {
        Self {
            started: Instant::now(),
            attempts: 0,
            outcome: None,
        }
    }

    pub(crate) fn set(&mut self, outcome: StrongWaitOutcome) {
        self.outcome = Some(outcome);
    }

    /// A successful exit from inside the retry loop.
    pub(crate) fn ok(&mut self) {
        self.outcome = Some(if self.attempts <= 1 {
            StrongWaitOutcome::Immediate
        } else {
            StrongWaitOutcome::CaughtUp
        });
    }

    pub(crate) fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }
}

impl Drop for StrongWait {
    fn drop(&mut self) {
        let outcome = self.outcome.unwrap_or(StrongWaitOutcome::Error);
        STRONG_OUTCOMES[outcome as usize].fetch_add(1, Ordering::Relaxed);
        STRONG_WAIT.observe_secs(self.started.elapsed().as_secs_f64());
    }
}

// ─── (d) GC summary ─────────────────────────────────────────────────────────

/// A stable, low-cardinality code for a `NamespaceGcReport::aborted` message.
pub(crate) fn gc_abort_reason(message: &str) -> &'static str {
    let m = message;
    if m.contains("no committed manifest") {
        "no_manifest"
    } else if m.contains("manifest version changed") {
        "manifest_moved"
    } else if m.contains("_COMMIT marker") {
        "commit_delete_failed"
    } else if m.contains("batch delete of") {
        "object_delete_failed"
    } else if m.contains("shared segments") {
        "shared_segments_unreadable"
    } else if m.contains("branch references") {
        "branch_refs_unresolved"
    } else if m.starts_with("GC failed") {
        "gc_failed"
    } else {
        "other"
    }
}

/// `reason:count,...` sorted by reason, for the summary line.
pub(crate) fn gc_abort_summary<'a>(aborted: impl Iterator<Item = &'a str>) -> String {
    let mut counts = std::collections::BTreeMap::<&'static str, u64>::new();
    for m in aborted {
        *counts.entry(gc_abort_reason(m)).or_default() += 1;
    }
    if counts.is_empty() {
        return "none".into();
    }
    counts
        .iter()
        .map(|(r, n)| format!("{r}:{n}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// The HTTP status code of a raw response (`"HTTP/1.1 200 OK..."`).
pub(crate) fn status_of(response: &str) -> &str {
    response.get(9..12).unwrap_or("???")
}

// ─── (b) periodic open-state report ─────────────────────────────────────────

/// `KOSHA_INSTR_OPEN_STATE_LOG_SECS` (default 60, 0 = off): every so often,
/// log the ledger and the top namespaces by resident segment-cache bytes.
pub(crate) fn spawn_open_state_reporter(state: &Arc<crate::AppState>) {
    let secs = std::env::var("KOSHA_INSTR_OPEN_STATE_LOG_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(60);
    if secs == 0 {
        return;
    }
    let weak = Arc::downgrade(state);
    let _ = std::thread::Builder::new()
        .name("kosha-instr-open-state".into())
        .spawn(move || loop {
            std::thread::sleep(Duration::from_secs(secs));
            let Some(state) = weak.upgrade() else {
                return;
            };
            if state.searcher.segment_cache_bytes() == 0 {
                continue;
            }
            println!("{}", open_state_line(&state));
        });
}

fn open_state_line(state: &crate::AppState) -> String {
    let ledger = state.searcher.ledger_figures();
    let mem = crate::memory::stats();
    let q = kosha_query::instr::stats();
    let top = state
        .searcher
        .top_namespaces_by_segment_bytes(5)
        .into_iter()
        .map(|(ns, bytes, n)| format!("{ns}:{bytes}:{n}"))
        .collect::<Vec<_>>()
        .join(",");
    let charged = kosha_query::SegmentBytesBreakdown::COMPONENTS
        .iter()
        .zip(q.open_charged)
        .map(|(c, b)| format!("{c}={b}"))
        .collect::<Vec<_>>()
        .join(" ");
    format!(
        "instr: event=segment_open_state ledger_live_bytes={} ledger_reserved_bytes={} \
         ledger_active={} ledger_max_bytes={} segment_cache_bytes={} rss_bytes={} \
         rss_anon_bytes={} opens_total={} charged_total[{charged}] \
         top_namespaces(ns:bytes:entries)=[{top}]",
        ledger.live,
        ledger.reserved,
        ledger.active,
        ledger.max_live,
        state.searcher.segment_cache_bytes(),
        mem.process_resident,
        mem.process_resident_anon,
        q.opens,
    )
}

// ─── Collector ──────────────────────────────────────────────────────────────

fn counter(e: &mut DescriptorEncoder, name: &str, help: &str, v: u64) -> std::fmt::Result {
    let m = ConstCounter::new(v);
    m.encode(e.encode_descriptor(name, help, None, m.metric_type())?)
}

fn gauge(e: &mut DescriptorEncoder, name: &str, help: &str, v: u64) -> std::fmt::Result {
    let m = ConstGauge::new(v as i64);
    m.encode(e.encode_descriptor(name, help, None, m.metric_type())?)
}

fn labelled_counter(
    e: &mut DescriptorEncoder,
    name: &str,
    help: &str,
    label: &str,
    values: &[(&str, u64)],
) -> std::fmt::Result {
    let mut family = e.encode_descriptor(name, help, None, MetricType::Counter)?;
    for (value_label, v) in values {
        ConstCounter::new(*v).encode(family.encode_family(&[(label, *value_label)])?)?;
    }
    Ok(())
}

/// Encodes every `instr:` series. Registered on every pod.
#[derive(Debug)]
pub(crate) struct InstrCollector;

impl Collector for InstrCollector {
    fn encode(&self, mut e: DescriptorEncoder) -> std::fmt::Result {
        labelled_counter(
            &mut e,
            "kosha_compaction_rebase_aborts",
            "instr: manifest publishes (write or compaction) that gave up rebasing onto a \
             newer remote manifest, by reason.",
            "reason",
            &kosha_write::instr::rebase_aborts(),
        )?;

        let (carries, carried) = kosha_write::instr::rebase_carries();
        counter(
            &mut e,
            "kosha_compaction_rebase_carries",
            "instr: rebases that carried remote deletes on locally compacted segments onto \
             their merge outputs instead of aborting.",
            carries,
        )?;
        counter(
            &mut e,
            "kosha_compaction_rebase_carried_deletes",
            "instr: remote deletes carried onto merge outputs by rebases.",
            carried,
        )?;

        let load_shed = |a: &[AtomicU64; 2], i: usize| a[i].load(Ordering::Relaxed);
        let refetch = |i: usize| SIDECAR_REFETCH[i].load(Ordering::Relaxed);
        counter(
            &mut e,
            "kosha_doc_sidecar_refetches",
            "instr: hydration passes that re-fetched doc_store.offsets a cached reader lost to a \
             disk-cache eviction (OS2).",
            refetch(0),
        )?;
        counter(
            &mut e,
            "kosha_doc_sidecar_refetched_segments",
            "instr: segments whose evicted doc_store.offsets those passes re-fetched.",
            refetch(1),
        )?;
        counter(
            &mut e,
            "kosha_doc_sidecar_refetched_bytes",
            "instr: bytes those re-fetches downloaded.",
            refetch(2),
        )?;
        counter(
            &mut e,
            "kosha_doc_span_read_failures",
            "instr: record-span reads of a doc_store.offsets sidecar that failed (OS2; the page \
             falls back or the request answers 503).",
            kosha_segment::doc_span_read_failures(),
        )?;
        labelled_counter(
            &mut e,
            "kosha_search_hydration_sheds",
            "instr: searches answered 429 for hydration, by reason (search_hydration_limit \
             is retryable; query_exceeds_hydration_ceiling is not).",
            "reason",
            &[
                ("search_hydration_limit", load_shed(&HYDRATION_SHEDS, 0)),
                (
                    "query_exceeds_hydration_ceiling",
                    load_shed(&HYDRATION_SHEDS, 1),
                ),
            ],
        )?;
        labelled_counter(
            &mut e,
            "kosha_shed_namespace_registrations",
            "instr: shed searches offered as warm-set demand: registered for their namespace, \
             or deduped within KOSHA_WARM_HINT_TTL_SECS.",
            "outcome",
            &[
                ("registered", load_shed(&SHED_ACCESS, 0)),
                ("deduped", load_shed(&SHED_ACCESS, 1)),
            ],
        )?;

        let q = kosha_query::instr::stats();
        counter(
            &mut e,
            "kosha_segment_opens",
            "instr: cold parsed-segment opens charged to the memory ledger.",
            q.opens,
        )?;
        let charged: Vec<(&str, u64)> = kosha_query::SegmentBytesBreakdown::COMPONENTS
            .iter()
            .copied()
            .zip(q.open_charged)
            .collect();
        labelled_counter(
            &mut e,
            "kosha_segment_open_charged_bytes",
            "instr: bytes approx_segment_bytes charged at segment open, by component.",
            "component",
            &charged,
        )?;

        let load = |i: usize| LEDGER[i].load(Ordering::Relaxed);
        gauge(
            &mut e,
            "kosha_query_ledger_live_bytes",
            "instr: memory ledger live bytes (open segments + decoded postings) at the last scrape.",
            load(0),
        )?;
        gauge(
            &mut e,
            "kosha_query_ledger_reserved_bytes",
            "instr: memory ledger bytes reserved by admitted, still-loading searches. Compare \
             live + reserved with kosha_process_resident_anon_bytes.",
            load(1),
        )?;
        gauge(
            &mut e,
            "kosha_query_ledger_active_searches",
            "instr: searches holding a ledger admission permit.",
            load(2),
        )?;
        gauge(
            &mut e,
            "kosha_query_ledger_max_bytes",
            "instr: the ledger's live-bytes watermark.",
            load(3),
        )?;
        counter(
            &mut e,
            "kosha_query_ledger_lone_admits",
            "instr: searches admitted by the anti-starvation rule (alone, after eviction).",
            q.lone_admits,
        )?;
        counter(
            &mut e,
            "kosha_query_ledger_lone_admits_over_watermark",
            "instr: lone admits whose estimate did not fit under the watermark.",
            q.lone_admits_over,
        )?;
        counter(
            &mut e,
            "kosha_query_ledger_lone_admit_bytes",
            "instr: sum of the estimates of lone admits.",
            q.lone_admit_bytes,
        )?;
        counter(
            &mut e,
            "kosha_query_ledger_lone_admits_unpinned",
            "instr: over-watermark lone admits that pinned nothing (RC4: their cached readers stay \
             evictable, as on main).",
            q.lone_admits_unpinned,
        )?;
        counter(
            &mut e,
            "kosha_query_ledger_lone_admits_unpinned_readers",
            "instr: cached readers those lone admits counted as resident but left unpinned.",
            q.lone_admits_unpinned_readers,
        )?;
        counter(
            &mut e,
            "kosha_query_ledger_repins",
            "instr: searches admitted after a wait that re-pinned their cached readers (RC4).",
            q.repins,
        )?;
        counter(
            &mut e,
            "kosha_query_ledger_repin_rereserved_bytes",
            "instr: bytes of readers evicted during an admission wait that the search re-reserved.",
            q.repin_reserved_bytes,
        )?;
        counter(
            &mut e,
            "kosha_query_ledger_repin_timeouts",
            "instr: re-reserves that hit the admission deadline (the re-opened bytes then count as \
             live, unreserved).",
            q.repin_timeouts,
        )?;
        counter(
            &mut e,
            "kosha_query_segment_vector_upgrades",
            "instr: kNN opens that enabled vectors on a cached lexical reader instead of opening the \
             segment again (OS1).",
            q.vector_upgrades,
        )?;
        counter(
            &mut e,
            "kosha_query_segment_vector_upgrade_bytes",
            "instr: vector bytes those upgrades charged to the ledger.",
            q.vector_upgrade_bytes,
        )?;
        counter(
            &mut e,
            "kosha_query_segment_lazy_load_charged_bytes",
            "instr: bytes cache-hit lazy loads added to the ledger (RC4 recharge).",
            q.lazy_load_charged_bytes,
        )?;
        labelled_counter(
            &mut e,
            "kosha_query_segment_lazy_loads",
            "instr: files a cached segment loaded on a cache hit after skipping them at open \
             (RC4 charges the growth: kosha_query_segment_lazy_load_charged_bytes).",
            "file",
            &[
                ("inverted", q.lazy_loads[0]),
                ("doc_store", q.lazy_loads[1]),
            ],
        )?;

        let outcomes: Vec<(&str, u64)> = StrongWaitOutcome::ALL
            .iter()
            .map(|o| {
                (
                    o.as_str(),
                    STRONG_OUTCOMES[*o as usize].load(Ordering::Relaxed),
                )
            })
            .collect();
        labelled_counter(
            &mut e,
            "kosha_strong_read_publication_outcomes",
            "instr: how strong reads' wait for the writer's tail and this node's manifest to \
             agree ended.",
            "outcome",
            &outcomes,
        )?;
        STRONG_WAIT.encode(e.encode_descriptor(
            "kosha_strong_read_publication_wait_seconds",
            "instr: time a strong read spent resolving its view (waiting for publication to \
             agree), including the first attempt.",
            None,
            MetricType::Histogram,
        )?)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gc_abort_messages_map_to_stable_reasons() {
        let cases = [
            ("namespace has no committed manifest", "no_manifest"),
            (
                "manifest version changed from 3 to Some(4) during the run; nothing deleted",
                "manifest_moved",
            ),
            (
                "batch delete of 2 _COMMIT marker(s) failed: x",
                "commit_delete_failed",
            ),
            (
                "batch delete of 9 object(s) failed: x",
                "object_delete_failed",
            ),
            (
                "GC skipped: cannot read every manifest to find shared segments (e)",
                "shared_segments_unreadable",
            ),
            (
                "GC skipped: cannot resolve branch references: e",
                "branch_refs_unresolved",
            ),
            ("GC failed: boom", "gc_failed"),
            ("something new", "other"),
        ];
        for (m, want) in cases {
            assert_eq!(gc_abort_reason(m), want, "{m}");
        }
        assert_eq!(gc_abort_summary(std::iter::empty()), "none");
        assert_eq!(
            gc_abort_summary(["GC failed: a", "x", "GC failed: b"].into_iter()),
            "gc_failed:2,other:1"
        );
    }

    #[test]
    fn strong_wait_outcomes() {
        assert_eq!(
            StrongWaitOutcome::gave_up(5, 4),
            StrongWaitOutcome::GaveUpWriterAhead
        );
        assert_eq!(
            StrongWaitOutcome::gave_up(3, 4),
            StrongWaitOutcome::GaveUpWriterBehind
        );
        assert_eq!(
            StrongWaitOutcome::gave_up(4, 4),
            StrongWaitOutcome::GaveUpOther
        );
        let mut w = StrongWait::start();
        w.attempts = 1;
        w.ok();
        assert_eq!(w.outcome, Some(StrongWaitOutcome::Immediate));
        w.attempts = 3;
        w.ok();
        assert_eq!(w.outcome, Some(StrongWaitOutcome::CaughtUp));
        assert_eq!(status_of("HTTP/1.1 409 Conflict\r\n"), "409");
        assert_eq!(status_of(""), "???");
    }

    #[test]
    fn collector_output_parses_as_prometheus_text() {
        let mut registry = prometheus_client::registry::Registry::default();
        registry.register_collector(Box::new(InstrCollector));
        let mut out = String::new();
        prometheus_client::encoding::prometheus_text::encode(&mut out, &registry).unwrap();
        let samples = crate::metrics::tests::parse_exposition(&out).unwrap();
        let names: std::collections::HashSet<_> = samples.iter().map(|s| s.name.as_str()).collect();
        for name in [
            "kosha_compaction_rebase_aborts_total",
            "kosha_compaction_rebase_carries_total",
            "kosha_compaction_rebase_carried_deletes_total",
            "kosha_segment_open_charged_bytes_total",
            "kosha_search_hydration_sheds_total",
            "kosha_doc_sidecar_refetches_total",
            "kosha_doc_span_read_failures_total",
            "kosha_shed_namespace_registrations_total",
            "kosha_query_ledger_reserved_bytes",
            "kosha_query_ledger_lone_admits_total",
            "kosha_query_segment_lazy_loads_total",
            "kosha_query_ledger_lone_admits_unpinned_total",
            "kosha_query_ledger_repin_timeouts_total",
            "kosha_query_segment_lazy_load_charged_bytes_total",
            "kosha_query_segment_vector_upgrades_total",
            "kosha_strong_read_publication_outcomes_total",
            "kosha_strong_read_publication_wait_seconds_count",
        ] {
            assert!(names.contains(name), "missing {name} in\n{out}");
        }
    }
}
