//! Write-path observability (#785): where a write's time goes, how big WAL
//! group commits are, how often namespaces flush and publish, and how many
//! segments they hold.
//!
//! [`WriteMetrics`] holds the Prometheus handles (registered by
//! [`Metrics`](crate::metrics::Metrics)); [`IngestStats`] is the
//! [`WriteObserver`] installed on the indexer, recording into those handles
//! and keeping a small per-namespace summary for `GET
//! /v1/namespaces/{ns}/stats`. Documented in `docs/metrics.md`.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use kosha_core::{KoshaError, NamespaceId};
use kosha_write::write_stats::{
    FlushPass, HoldStage, WalGroup, WriteKind, WriteObserver, WriteStage, WriteTrace,
};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::registry::Registry;

use crate::metrics::AtomicHistogram;

/// Stages of `index_into` timed in the server, around the indexer's own
/// ([`WriteStage`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ServerStage {
    /// Making every segment of the manifest local before the write.
    Hydrate,
    /// Publishing the manifest after the write (upload + CAS).
    Publish,
    /// The whole write, from `index_into` to its answer.
    Total,
}

impl ServerStage {
    const ALL: [ServerStage; 3] = [Self::Hydrate, Self::Publish, Self::Total];

    fn as_str(self) -> &'static str {
        match self {
            Self::Hydrate => "hydrate",
            Self::Publish => "publish",
            Self::Total => "total",
        }
    }
}

/// Prometheus handles of the write path. Clones share their series.
#[derive(Clone, Debug)]
pub(crate) struct WriteMetrics {
    lib_stages: [AtomicHistogram; WriteStage::ALL.len()],
    server_stages: [AtomicHistogram; ServerStage::ALL.len()],
    wal_persist: AtomicHistogram,
    wal_groups: [Counter; 2],
    wal_records: Counter,
    wal_bytes: Counter,
    flush_pass: AtomicHistogram,
    flushed_segments: Counter,
    flushed_documents: Counter,
    publish_phases: [AtomicHistogram; 4],
    manifest_cas: [AtomicHistogram; CasOutcome::ALL.len()],
    requests: RequestMetrics,
}

/// Per write request, by [`WriteKind`] ([`WriteTrace`]): its namespace
/// write locks and its fetches from storage.
#[derive(Clone, Debug)]
struct RequestMetrics {
    total: [AtomicHistogram; WriteKind::ALL.len()],
    lock_wait: [AtomicHistogram; WriteKind::ALL.len()],
    lock_hold: [AtomicHistogram; WriteKind::ALL.len()],
    /// `[kind][locked as usize]`.
    fetch: [[AtomicHistogram; 2]; WriteKind::ALL.len()],
    fetch_bytes: [[Counter; 2]; WriteKind::ALL.len()],
    fetches_locked: [Counter; WriteKind::ALL.len()],
    segments_hydrated: [Counter; WriteKind::ALL.len()],
    resolve_retries: [Counter; WriteKind::ALL.len()],
    /// instr: `[kind][stage]`, the stages of [`HoldStage`] then `other`
    /// (the rest of the hold).
    hold_stages: [[AtomicHistogram; HoldStage::ALL.len() + 1]; WriteKind::ALL.len()],
    hold_segments: [Counter; WriteKind::ALL.len()],
    /// A request whose total, lock wait, lock hold or fetch time reaches
    /// this, or that fetched under a lock, is logged on one line
    /// (`KOSHA_WRITE_TRACE_MS`, default 1000; `0` logs every request).
    trace_threshold: Duration,
}

/// Default of `KOSHA_WRITE_TRACE_MS`.
const DEFAULT_WRITE_TRACE_MS: u64 = 1000;

impl RequestMetrics {
    fn register(registry: &mut Registry) -> Self {
        type Histograms = Family<Vec<(&'static str, String)>, AtomicHistogram>;
        type Counters = Family<Vec<(&'static str, String)>, Counter>;
        let histogram = |registry: &mut Registry, name: &str, help: &str| {
            let family = Histograms::default();
            registry.register(name, help, family.clone());
            WriteKind::ALL.map(|k| family.get_or_create(&label("kind", k.as_str())).clone())
        };
        let counter = |registry: &mut Registry, name: &str, help: &str| {
            let family = Counters::default();
            registry.register(name, help, family.clone());
            WriteKind::ALL.map(|k| family.get_or_create(&label("kind", k.as_str())).clone())
        };
        let total = histogram(
            registry,
            "kosha_write_request_seconds",
            "Write requests by kind (upsert, conditional_upsert, patch, delete, \
             delete_by_filter): the whole request as the write path saw it",
        );
        let lock_wait = histogram(
            registry,
            "kosha_write_lock_wait_seconds",
            "Time a write request waited for its namespace's write locks (writes, compact, \
             mutation, the conditional-write lock), by kind",
        );
        let lock_hold = histogram(
            registry,
            "kosha_write_lock_hold_seconds",
            "Time a write request held at least one of its namespace's write locks, by kind",
        );
        let fetch_family = Histograms::default();
        registry.register(
            "kosha_write_fetch_seconds",
            "Time a write request spent fetching from storage, by kind and by whether a \
             namespace write lock was held (locked=\"true\" stalls every other write to the \
             namespace; it should stay empty). Requests that fetched nothing are not observed",
            fetch_family.clone(),
        );
        let bytes_family = Counters::default();
        registry.register(
            "kosha_write_fetch_bytes",
            "Bytes write requests fetched from storage, by kind and locked",
            bytes_family.clone(),
        );
        let locked_labels = |k: WriteKind, locked: bool| {
            vec![
                ("kind", k.as_str().to_string()),
                ("locked", locked.to_string()),
            ]
        };
        let fetch = WriteKind::ALL.map(|k| {
            [false, true].map(|l| fetch_family.get_or_create(&locked_labels(k, l)).clone())
        });
        let fetch_bytes = WriteKind::ALL.map(|k| {
            [false, true].map(|l| bytes_family.get_or_create(&locked_labels(k, l)).clone())
        });
        let fetches_locked = counter(
            registry,
            "kosha_write_fetches_under_lock",
            "Fetches from storage a write request made while holding a namespace write lock, \
             by kind (should stay 0)",
        );
        let segments_hydrated = counter(
            registry,
            "kosha_write_segments_hydrated",
            "Segments some of whose bytes a write request fetched, by kind",
        );
        let resolve_retries = counter(
            registry,
            "kosha_write_resolve_retries",
            "Times a write request let go of its locks to fetch what a flush, compaction or \
             rebase moved since its lookup, and resolved again, by kind",
        );
        let stage_family = Histograms::default();
        registry.register(
            "kosha_write_lock_hold_stage_seconds",
            "instr: what a write request did while it held a namespace write lock, by kind and \
             stage (id_lookup, segment_scan, wal_append, apply, publish, segment_write, other = \
             the rest of kosha_write_lock_hold_seconds). Exclusive; they sum to the hold",
            stage_family.clone(),
        );
        let stage_names: Vec<&'static str> = HoldStage::ALL
            .iter()
            .map(|s| s.as_str())
            .chain(["other"])
            .collect();
        let hold_stages = WriteKind::ALL.map(|k| {
            std::array::from_fn(|i| {
                stage_family
                    .get_or_create(&vec![
                        ("kind", k.as_str().to_string()),
                        ("stage", stage_names[i].to_string()),
                    ])
                    .clone()
            })
        });
        let hold_segments = counter(
            registry,
            "kosha_write_lock_hold_segments",
            "instr: segments a write request opened or scanned while it held a namespace write \
             lock, by kind",
        );
        let trace_ms = std::env::var("KOSHA_WRITE_TRACE_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_WRITE_TRACE_MS);
        Self {
            total,
            lock_wait,
            lock_hold,
            fetch,
            fetch_bytes,
            fetches_locked,
            segments_hydrated,
            resolve_retries,
            hold_stages,
            hold_segments,
            trace_threshold: Duration::from_millis(trace_ms),
        }
    }

    fn record(&self, namespace: &NamespaceId, kind: WriteKind, trace: &WriteTrace) {
        let k = kind.index();
        self.total[k].observe_secs(trace.elapsed.as_secs_f64());
        self.lock_wait[k].observe_secs(trace.lock_wait.as_secs_f64());
        self.lock_hold[k].observe_secs(trace.lock_hold.as_secs_f64());
        for (locked, time, bytes) in [
            (false, trace.fetch_unlocked, trace.fetch_unlocked_bytes),
            (true, trace.fetch_locked, trace.fetch_locked_bytes),
        ] {
            if bytes > 0 {
                self.fetch[k][usize::from(locked)].observe_secs(time.as_secs_f64());
                self.fetch_bytes[k][usize::from(locked)].inc_by(bytes);
            }
        }
        self.fetches_locked[k].inc_by(u64::from(trace.fetches_locked));
        self.segments_hydrated[k].inc_by(u64::from(trace.segments_hydrated));
        self.resolve_retries[k].inc_by(u64::from(trace.resolve_retries));
        if !trace.lock_hold.is_zero() {
            let staged: Duration = trace.hold_stages.iter().sum();
            for (h, d) in self.hold_stages[k].iter().zip(
                trace
                    .hold_stages
                    .iter()
                    .copied()
                    .chain([trace.lock_hold.saturating_sub(staged)]),
            ) {
                h.observe_secs(d.as_secs_f64());
            }
        }
        self.hold_segments[k].inc_by(u64::from(trace.hold_segments));
        let threshold = self.trace_threshold;
        if trace.fetches_locked > 0
            || trace.elapsed >= threshold
            || trace.lock_wait >= threshold
            || trace.lock_hold >= threshold
            || trace.fetch() >= threshold
        {
            eprintln!("{}", trace_line(namespace, kind, trace));
        }
    }
}

/// The per-request line [`RequestMetrics::record`] logs.
fn trace_line(namespace: &NamespaceId, kind: WriteKind, trace: &WriteTrace) -> String {
    let ms = |d: Duration| d.as_millis();
    format!(
        "write-trace ns={} kind={} total_ms={} lock_wait_ms={} lock_hold_ms={} fetch_ms={} \
         fetch_bytes={} fetch_locked_ms={} fetch_locked_bytes={} fetches_locked={} \
         segments_hydrated={} resolve_retries={} hold_id_lookup_ms={} hold_segment_scan_ms={} \
         hold_wal_append_ms={} hold_apply_ms={} hold_publish_ms={} hold_segment_write_ms={} \
         hold_other_ms={} hold_segments={}{}",
        namespace.0,
        kind.as_str(),
        ms(trace.elapsed),
        ms(trace.lock_wait),
        ms(trace.lock_hold),
        ms(trace.fetch_unlocked),
        trace.fetch_unlocked_bytes,
        ms(trace.fetch_locked),
        trace.fetch_locked_bytes,
        trace.fetches_locked,
        trace.segments_hydrated,
        trace.resolve_retries,
        ms(trace.hold_stages[0]),
        ms(trace.hold_stages[1]),
        ms(trace.hold_stages[2]),
        ms(trace.hold_stages[3]),
        ms(trace.hold_stages[4]),
        ms(trace.hold_stages[5]),
        ms(trace
            .lock_hold
            .saturating_sub(trace.hold_stages.iter().sum())),
        trace.hold_segments,
        crate::api_error::log_rid(),
    )
}

fn label(name: &'static str, value: &str) -> Vec<(&'static str, String)> {
    vec![(name, value.to_string())]
}

impl WriteMetrics {
    pub(crate) fn register(registry: &mut Registry) -> Self {
        let stages = Family::<Vec<(&'static str, String)>, AtomicHistogram>::default();
        registry.register(
            "kosha_write_stage_seconds",
            "Time index requests spent in each stage of the write path: hydrate, \
             id_index, lock_wait, wal_append, flush and publish, plus the total",
            stages.clone(),
        );
        let lib_stages =
            WriteStage::ALL.map(|s| stages.get_or_create(&label("stage", s.as_str())).clone());
        let server_stages =
            ServerStage::ALL.map(|s| stages.get_or_create(&label("stage", s.as_str())).clone());

        let wal_persist = AtomicHistogram::default();
        registry.register(
            "kosha_wal_group_persist_seconds",
            "Time to persist one WAL group commit (an S3 PUT, or a local fsync)",
            wal_persist.clone(),
        );
        let groups = Family::<Vec<(&'static str, String)>, Counter>::default();
        registry.register(
            "kosha_wal_groups",
            "WAL group commits, by outcome",
            groups.clone(),
        );
        let wal_groups =
            ["ok", "failed"].map(|o| groups.get_or_create(&label("outcome", o)).clone());
        let wal_records = Counter::default();
        registry.register(
            "kosha_wal_group_records",
            "Records in WAL group commits (divide by kosha_wal_groups_total for the mean group size)",
            wal_records.clone(),
        );
        let wal_bytes = Counter::default();
        registry.register(
            "kosha_wal_group_bytes",
            "Encoded bytes of WAL group commits",
            wal_bytes.clone(),
        );

        let flush_pass = AtomicHistogram::default();
        registry.register(
            "kosha_flush_pass_seconds",
            "Time of one namespace flush pass that wrote segments (before publication)",
            flush_pass.clone(),
        );
        let flushed_segments = Counter::default();
        registry.register(
            "kosha_flushed_segments",
            "Segments written by flush passes",
            flushed_segments.clone(),
        );
        let flushed_documents = Counter::default();
        registry.register(
            "kosha_flushed_documents",
            "Documents written by flush passes",
            flushed_documents.clone(),
        );

        let phases = Family::<Vec<(&'static str, String)>, AtomicHistogram>::default();
        registry.register(
            "kosha_publish_phase_seconds",
            "Time of manifest publications that committed, by phase: upload_ahead, upload, cas, \
             total",
            phases.clone(),
        );
        let publish_phases = ["upload_ahead", "upload", "cas", "total"]
            .map(|p| phases.get_or_create(&label("phase", p)).clone());

        let cas = Family::<Vec<(&'static str, String)>, AtomicHistogram>::default();
        registry.register(
            "kosha_manifest_cas_seconds",
            "Time of every manifest compare-and-swap attempt of a publication, the control-store \
             call alone, by outcome: committed, conflict, fenced, error \
             (kosha_publish_phase_seconds{phase=\"cas\"} counts committed ones only, and \
             includes the wait for the control store)",
            cas.clone(),
        );
        let manifest_cas =
            CasOutcome::ALL.map(|o| cas.get_or_create(&label("outcome", o.as_str())).clone());
        let requests = RequestMetrics::register(registry);

        Self {
            lib_stages,
            server_stages,
            wal_persist,
            wal_groups,
            wal_records,
            wal_bytes,
            flush_pass,
            flushed_segments,
            flushed_documents,
            publish_phases,
            manifest_cas,
            requests,
        }
    }

    pub(crate) fn server_stage(&self, stage: ServerStage, elapsed: Duration) {
        self.server_stages[stage as usize].observe_secs(elapsed.as_secs_f64());
    }
}

/// How one manifest compare-and-swap attempt of a publication ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CasOutcome {
    Committed,
    /// Another writer committed first (rebased and retried, or 409).
    Conflict,
    /// Another writer holds the namespace's lease.
    Fenced,
    /// Anything else (the control plane failed).
    Error,
}

impl CasOutcome {
    pub(crate) const ALL: [CasOutcome; 4] =
        [Self::Committed, Self::Conflict, Self::Fenced, Self::Error];

    pub(crate) fn of(result: &Result<(), KoshaError>) -> Self {
        match result {
            Ok(()) => Self::Committed,
            Err(KoshaError::ManifestConflict { .. }) => Self::Conflict,
            Err(KoshaError::Fenced { .. }) => Self::Fenced,
            Err(_) => Self::Error,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Committed => "committed",
            Self::Conflict => "conflict",
            Self::Fenced => "fenced",
            Self::Error => "error",
        }
    }
}

/// One namespace's write-path figures since this process started.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize)]
pub(crate) struct NamespaceIngest {
    pub flushes: u64,
    pub flushed_segments: u64,
    pub flushed_documents: u64,
    pub last_flush_ms: f64,
    pub publishes: u64,
    pub last_publish_ms: f64,
    pub max_publish_ms: f64,
    /// Segments in the manifest the last publication committed.
    pub last_publish_segments: u64,
}

/// The observer the server installs on its indexer.
#[derive(Debug)]
pub(crate) struct IngestStats {
    metrics: WriteMetrics,
    namespaces: Mutex<HashMap<NamespaceId, NamespaceIngest>>,
    /// Every write request's trace, for tests to assert on.
    #[cfg(test)]
    traces: Mutex<Vec<(NamespaceId, WriteKind, WriteTrace)>>,
}

impl IngestStats {
    pub(crate) fn new(metrics: WriteMetrics) -> Self {
        Self {
            metrics,
            namespaces: Mutex::new(HashMap::new()),
            #[cfg(test)]
            traces: Mutex::new(Vec::new()),
        }
    }

    /// The write requests traced since the last call.
    #[cfg(test)]
    pub(crate) fn take_traces(&self) -> Vec<(NamespaceId, WriteKind, WriteTrace)> {
        std::mem::take(&mut *self.traces.lock().unwrap())
    }

    pub(crate) fn metrics(&self) -> &WriteMetrics {
        &self.metrics
    }

    /// A publication of `namespace` committed a manifest of `segments`
    /// segments: `ahead` uploading before the publication lock, `upload`
    /// uploading the rest under it, `cas` committing.
    pub(crate) fn published(
        &self,
        namespace: &NamespaceId,
        ahead: Duration,
        upload: Duration,
        cas: Duration,
        segments: usize,
    ) {
        let total = ahead + upload + cas;
        for (hist, d) in self
            .metrics
            .publish_phases
            .iter()
            .zip([ahead, upload, cas, total])
        {
            hist.observe_secs(d.as_secs_f64());
        }
        let ms = total.as_secs_f64() * 1e3;
        self.update(namespace, |ns| {
            ns.publishes += 1;
            ns.last_publish_ms = ms;
            ns.max_publish_ms = ns.max_publish_ms.max(ms);
            ns.last_publish_segments = segments as u64;
        });
    }

    /// One manifest CAS attempt of a publication ended with `outcome`
    /// after `elapsed`: the control-store call alone, without the wait for
    /// the controller mutex (which `kosha_publish_phase_seconds{phase="cas"}`
    /// includes).
    pub(crate) fn cas_attempt(&self, outcome: CasOutcome, elapsed: Duration) {
        self.metrics.manifest_cas[outcome as usize].observe_secs(elapsed.as_secs_f64());
    }

    /// This process's figures for `namespace`, if it wrote any.
    pub(crate) fn namespace(&self, namespace: &NamespaceId) -> Option<NamespaceIngest> {
        self.lock().get(namespace).cloned()
    }

    /// How long flushing and publishing `namespace` takes on this pod, as
    /// last measured: its last flush pass plus its last publication. The
    /// last ones, not the slowest: they reflect the namespace's present
    /// size and the store's present latency, and one slow publication (an
    /// S3 brownout) is replaced by the next instead of standing for the
    /// life of the process. For a namespace with neither yet, the longest
    /// such figure of any namespace; `None` while nothing has been
    /// measured.
    pub(crate) fn flush_and_publish_estimate(&self, namespace: &NamespaceId) -> Option<Duration> {
        let took = |ns: &NamespaceIngest| ns.last_flush_ms + ns.last_publish_ms;
        let map = self.lock();
        let ms = match map.get(namespace).map(took) {
            Some(ms) if ms > 0.0 => ms,
            _ => map.values().map(took).reduce(f64::max)?,
        };
        Some(Duration::from_micros((ms.max(0.0) * 1e3).round() as u64))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<NamespaceId, NamespaceIngest>> {
        self.namespaces.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn update(&self, namespace: &NamespaceId, f: impl FnOnce(&mut NamespaceIngest)) {
        let mut map = self.lock();
        match map.get_mut(namespace) {
            Some(ns) => f(ns),
            None => f(map.entry(namespace.clone()).or_default()),
        }
    }
}

impl WriteObserver for IngestStats {
    fn stage(&self, _namespace: &NamespaceId, stage: WriteStage, elapsed: Duration) {
        let idx = WriteStage::ALL
            .iter()
            .position(|s| *s == stage)
            .unwrap_or(0);
        self.metrics.lib_stages[idx].observe_secs(elapsed.as_secs_f64());
    }

    fn wal_group(&self, group: &WalGroup) {
        self.metrics
            .wal_persist
            .observe_secs(group.persist.as_secs_f64());
        self.metrics.wal_groups[usize::from(!group.ok)].inc();
        if group.ok {
            self.metrics.wal_records.inc_by(group.records as u64);
            self.metrics.wal_bytes.inc_by(group.bytes as u64);
        }
    }

    fn write_request(&self, namespace: &NamespaceId, kind: WriteKind, trace: &WriteTrace) {
        self.metrics.requests.record(namespace, kind, trace);
        #[cfg(test)]
        self.traces
            .lock()
            .unwrap()
            .push((namespace.clone(), kind, trace.clone()));
    }

    fn flush_pass(&self, namespace: &NamespaceId, pass: &FlushPass) {
        crate::instr_obs::note_flushed(
            &namespace.0,
            std::time::Instant::now()
                .checked_sub(pass.elapsed)
                .unwrap_or_else(std::time::Instant::now),
        );
        let m = &self.metrics;
        m.flush_pass.observe_secs(pass.elapsed.as_secs_f64());
        m.flushed_segments.inc_by(pass.segments as u64);
        m.flushed_documents.inc_by(pass.documents as u64);
        let ms = pass.elapsed.as_secs_f64() * 1e3;
        self.update(namespace, |ns| {
            ns.flushes += 1;
            ns.flushed_segments += pass.segments as u64;
            ns.flushed_documents += pass.documents as u64;
            ns.last_flush_ms = ms;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats() -> (IngestStats, Registry) {
        let mut registry = Registry::default();
        let metrics = WriteMetrics::register(&mut registry);
        (IngestStats::new(metrics), registry)
    }

    fn render(registry: &Registry) -> String {
        let mut out = String::new();
        prometheus_client::encoding::text::encode(&mut out, registry).unwrap();
        out
    }

    #[test]
    fn flushes_and_publications_add_up_per_namespace() {
        let (stats, _) = stats();
        let ns = NamespaceId("a".into());
        let pass = FlushPass {
            segments: 2,
            documents: 1500,
            elapsed: Duration::from_millis(40),
        };
        stats.flush_pass(&ns, &pass);
        stats.flush_pass(&ns, &pass);
        let ms = Duration::from_millis;
        stats.published(&ns, ms(40), ms(30), ms(20), 7);
        stats.published(&ns, ms(0), ms(5), ms(5), 9);
        let got = stats.namespace(&ns).unwrap();
        assert_eq!(got.flushes, 2);
        assert_eq!(got.flushed_segments, 4);
        assert_eq!(got.flushed_documents, 3000);
        assert_eq!(got.publishes, 2);
        assert_eq!(got.last_publish_segments, 9);
        assert!((got.last_publish_ms - 10.0).abs() < 1e-6);
        assert!(
            (got.max_publish_ms - 90.0).abs() < 1e-6,
            "upload ahead counts"
        );
        assert!(stats.namespace(&NamespaceId("b".into())).is_none());
    }

    #[test]
    fn the_flush_estimate_is_the_namespaces_own_else_the_longest_measured() {
        let (stats, _) = stats();
        let (a, b) = (NamespaceId("a".into()), NamespaceId("b".into()));
        assert_eq!(stats.flush_and_publish_estimate(&a), None);
        let ms = Duration::from_millis;
        let pass = |elapsed| FlushPass {
            segments: 1,
            documents: 1,
            elapsed,
        };
        stats.flush_pass(&a, &pass(ms(40)));
        stats.published(&a, ms(0), ms(500), ms(100), 1);
        stats.published(&a, ms(0), ms(10), ms(10), 1);
        stats.flush_pass(&b, &pass(ms(5)));
        stats.published(&b, ms(0), ms(10), ms(5), 1);
        // Its last flush plus its last publication: the slow 600 ms one is
        // superseded by the 20 ms one after it.
        assert_eq!(stats.flush_and_publish_estimate(&a), Some(ms(60)));
        assert_eq!(stats.flush_and_publish_estimate(&b), Some(ms(20)));
        let c = NamespaceId("c".into());
        assert_eq!(stats.flush_and_publish_estimate(&c), Some(ms(60)));
    }

    #[test]
    fn every_series_is_exported_and_counts_land() {
        let (stats, registry) = stats();
        let ns = NamespaceId("a".into());
        stats.stage(&ns, WriteStage::WalAppend, Duration::from_millis(120));
        stats
            .metrics()
            .server_stage(ServerStage::Total, Duration::from_millis(900));
        stats.wal_group(&WalGroup {
            records: 3,
            bytes: 4096,
            persist: Duration::from_millis(80),
            ok: true,
        });
        stats.wal_group(&WalGroup {
            records: 1,
            bytes: 10,
            persist: Duration::from_millis(5),
            ok: false,
        });
        let text = render(&registry);
        for stage in [
            "hydrate",
            "lock_wait",
            "wal_append",
            "flush",
            "publish",
            "total",
        ] {
            assert!(
                text.contains(&format!(
                    "kosha_write_stage_seconds_count{{stage=\"{stage}\"}}"
                )),
                "missing stage {stage}:\n{text}"
            );
        }
        assert!(text.contains("kosha_write_stage_seconds_count{stage=\"wal_append\"} 1"));
        assert!(text.contains("kosha_wal_groups_total{outcome=\"ok\"} 1"));
        assert!(text.contains("kosha_wal_groups_total{outcome=\"failed\"} 1"));
        assert!(text.contains("kosha_wal_group_records_total 3"));
        assert!(text.contains("kosha_wal_group_bytes_total 4096"));
        assert!(text.contains("kosha_wal_group_persist_seconds_count 2"));
        for phase in ["upload_ahead", "upload", "cas", "total"] {
            assert!(text.contains(&format!(
                "kosha_publish_phase_seconds_count{{phase=\"{phase}\"}}"
            )));
        }
    }

    /// Every CAS attempt is timed by outcome, failed ones included; the
    /// publish phases still count committed publications only.
    #[test]
    fn cas_attempts_are_timed_by_outcome() {
        let mut registry = Registry::default();
        let stats = IngestStats::new(WriteMetrics::register(&mut registry));
        let conflict = Err(KoshaError::ManifestConflict {
            namespace: NamespaceId("ns".into()),
            expected: 1,
            actual: Some(2),
        });
        assert_eq!(CasOutcome::of(&Ok(())), CasOutcome::Committed);
        assert_eq!(CasOutcome::of(&conflict), CasOutcome::Conflict);
        assert_eq!(
            CasOutcome::of(&Err(KoshaError::ControlPlane("down".into()))),
            CasOutcome::Error
        );
        stats.cas_attempt(CasOutcome::of(&conflict), Duration::from_secs(12));
        stats.cas_attempt(CasOutcome::Fenced, Duration::from_millis(3));
        let text = render(&registry);
        assert!(
            text.contains("kosha_manifest_cas_seconds_count{outcome=\"conflict\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("kosha_manifest_cas_seconds_sum{outcome=\"conflict\"} 12"),
            "{text}"
        );
        assert!(text.contains("kosha_manifest_cas_seconds_count{outcome=\"fenced\"} 1"));
        assert!(text.contains("kosha_manifest_cas_seconds_count{outcome=\"committed\"} 0"));
        assert!(text.contains("kosha_publish_phase_seconds_count{phase=\"cas\"} 0"));
    }
}
