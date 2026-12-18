//! Prometheus metrics for `GET /metrics` (#223).
//!
//! One [`Metrics`] lives on `AppState`. It owns a `prometheus_client`
//! [`Registry`] and typed handles for every series the request path
//! updates. Every handle the search path touches is resolved once, here,
//! at construction, so recording a sample is an atomic add: no family
//! lookup, no lock. The histogram is our own [`AtomicHistogram`] because
//! `prometheus_client`'s histogram takes a mutex per observation.
//!
//! Values the server already keeps as atomics elsewhere (cache bytes, NVMe
//! evictions, checksum failures, the search queue's waiters) are not
//! double-counted: the scrape handler reads them into a [`Scrape`] and the
//! registered [`ScrapeCollector`] encodes that snapshot.
//!
//! The metric set and its labels are documented in `docs/metrics.md`; keep
//! the two in step.

// Hydration and lease recording is reached only from the S3 and Postgres
// code paths; builds without them still export those series, at zero.
#![cfg_attr(not(all(feature = "s3", feature = "postgres")), allow(dead_code))]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeMetric, MetricEncoder, NoLabelSet};
use prometheus_client::metrics::counter::{ConstCounter, Counter};
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::{ConstGauge, Gauge};
use prometheus_client::metrics::{MetricType, TypedMetric};
use prometheus_client::registry::Registry;

/// `content-type` of the Prometheus text exposition format, version 0.0.4.
pub(crate) const CONTENT_TYPE: &str = prometheus_client::encoding::prometheus_text::CONTENT_TYPE;

/// Histogram upper bounds, in seconds. Chosen for this service's range: a
/// warm search answers in well under a millisecond, a cold one that
/// hydrates from S3 takes hundreds of milliseconds to minutes. The
/// Prometheus defaults (5 ms .. 10 s) lose both ends.
pub(crate) const LATENCY_BUCKETS: [f64; 17] = [
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
    60.0, 300.0,
];

/// Who may read `GET /metrics` (`KOSHA_METRICS`, `KOSHA_METRICS_AUTH`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Exposure {
    /// `KOSHA_METRICS=off`: the route answers 404.
    Off,
    /// The default: no credential, like `/healthz` and `/readyz`.
    Open,
    /// `KOSHA_METRICS_AUTH=admin`: the admin credential is required.
    Admin,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct MetricsConfig {
    pub exposure: Exposure,
    /// `KOSHA_METRICS_NAMESPACE_LABELS=on`: label
    /// `kosha_search_requests_total` by namespace as well as outcome.
    pub namespace_labels: bool,
    /// `KOSHA_METRICS_TENANT_LABELS=on`: label
    /// `kosha_tenant_rejections_total` by tenant as well as reason (#341),
    /// and the `kosha_cache_*` families by tenant as well as cache (#342).
    pub tenant_labels: bool,
}

impl MetricsConfig {
    pub(crate) fn from_env() -> Self {
        let var = |name: &str| std::env::var(name).ok();
        Self {
            tenant_labels: flag_on(var("KOSHA_METRICS_TENANT_LABELS").as_deref()),
            ..Self::parse(
                var("KOSHA_METRICS").as_deref(),
                var("KOSHA_METRICS_AUTH").as_deref(),
                var("KOSHA_METRICS_NAMESPACE_LABELS").as_deref(),
            )
        }
    }

    fn parse(enabled: Option<&str>, auth: Option<&str>, namespace_labels: Option<&str>) -> Self {
        let is = |v: Option<&str>, words: &[&str]| {
            v.map(|v| v.trim().to_ascii_lowercase())
                .is_some_and(|v| words.contains(&v.as_str()))
        };
        let exposure = if is(enabled, &["off", "false", "0"]) {
            Exposure::Off
        } else {
            match auth.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
                None | Some("") | Some("none") | Some("off") => Exposure::Open,
                Some("admin") => Exposure::Admin,
                Some(other) => {
                    // Fail closed: a typo must not publish what the operator
                    // meant to protect.
                    eprintln!(
                        "WARN: KOSHA_METRICS_AUTH={other:?} is not `none` or `admin`; \
                         requiring the admin credential for /metrics"
                    );
                    Exposure::Admin
                }
            }
        };
        Self {
            exposure,
            namespace_labels: flag_on(namespace_labels),
            tenant_labels: false,
        }
    }
}

/// `on`, `true` or `1`, in any case.
fn flag_on(value: Option<&str>) -> bool {
    value
        .map(|v| v.trim().to_ascii_lowercase())
        .is_some_and(|v| ["on", "true", "1"].contains(&v.as_str()))
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            exposure: Exposure::Open,
            namespace_labels: false,
            tenant_labels: false,
        }
    }
}

// ─── Atomic histogram ───────────────────────────────────────────────────────

/// A fixed-bucket histogram over [`LATENCY_BUCKETS`] whose `observe` is two
/// relaxed atomic adds. Clones share their counts.
#[derive(Clone, Debug, Default)]
pub(crate) struct AtomicHistogram {
    inner: Arc<HistogramInner>,
}

#[derive(Debug, Default)]
struct HistogramInner {
    /// Per-bucket (not cumulative) counts; the last slot is `+Inf`.
    buckets: [AtomicU64; LATENCY_BUCKETS.len() + 1],
    /// Sum of observations in nanoseconds, so it can be an integer atomic.
    sum_nanos: AtomicU64,
}

impl AtomicHistogram {
    pub(crate) fn observe_secs(&self, secs: f64) {
        let secs = if secs.is_finite() { secs.max(0.0) } else { 0.0 };
        let idx = LATENCY_BUCKETS
            .iter()
            .position(|bound| secs <= *bound)
            .unwrap_or(LATENCY_BUCKETS.len());
        self.inner.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.inner
            .sum_nanos
            .fetch_add((secs * 1e9) as u64, Ordering::Relaxed);
    }

    pub(crate) fn observe_ms(&self, ms: f64) {
        self.observe_secs(ms / 1e3);
    }
}

impl TypedMetric for AtomicHistogram {
    const TYPE: MetricType = MetricType::Histogram;
}

impl EncodeMetric for AtomicHistogram {
    fn encode(&self, mut encoder: MetricEncoder) -> Result<(), std::fmt::Error> {
        let counts: Vec<u64> = self
            .inner
            .buckets
            .iter()
            .map(|b| b.load(Ordering::Relaxed))
            .collect();
        let buckets: Vec<(f64, u64)> = LATENCY_BUCKETS
            .iter()
            .copied()
            .chain(std::iter::once(f64::INFINITY))
            .zip(counts.iter().copied())
            .collect();
        // `_count` is the bucket total, so it always equals the `+Inf`
        // bucket even while observations land mid-scrape.
        let count = counts.iter().sum();
        let sum = self.inner.sum_nanos.load(Ordering::Relaxed) as f64 / 1e9;
        encoder.encode_histogram::<NoLabelSet>(sum, count, &buckets, None)
    }

    fn metric_type(&self) -> MetricType {
        Self::TYPE
    }
}

// ─── Typed handles ──────────────────────────────────────────────────────────

type Labels = Vec<(&'static str, String)>;

fn labels(pairs: &[(&'static str, &str)]) -> Labels {
    pairs.iter().map(|(k, v)| (*k, (*v).to_string())).collect()
}

/// `kosha_search_requests_total{outcome}`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SearchOutcome {
    Ok,
    /// Shed with HTTP 429: the scoring queue was full, or the request hit a
    /// hydration or memory ceiling.
    Rejected,
    /// Shed with HTTP 429 after waiting `KOSHA_SEARCH_QUEUE_TIMEOUT_MS` for
    /// a scoring slot.
    Timeout,
    /// Any other non-200 answer (bad request, missing namespace, storage
    /// failure).
    Error,
}

impl SearchOutcome {
    const ALL: [SearchOutcome; 4] = [Self::Ok, Self::Rejected, Self::Timeout, Self::Error];

    fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Rejected => "rejected",
            Self::Timeout => "timeout",
            Self::Error => "error",
        }
    }

    /// Classify a finished search from its response and why, if at all, the
    /// scoring queue shed it.
    pub(crate) fn classify(response: &str, shed: Option<QueueShed>) -> Self {
        match (response.get(9..12).unwrap_or(""), shed) {
            (_, Some(QueueShed::Timeout)) => Self::Timeout,
            (_, Some(QueueShed::Full | QueueShed::TenantFull)) => Self::Rejected,
            ("200", None) => Self::Ok,
            ("429", None) => Self::Rejected,
            _ => Self::Error,
        }
    }
}

/// Why the search scoring queue shed a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum QueueShed {
    /// `KOSHA_SEARCH_QUEUE_DEPTH` requests were already waiting.
    Full,
    /// The request's tenant already had
    /// `KOSHA_SEARCH_QUEUE_DEPTH_PER_TENANT` requests waiting.
    TenantFull,
    /// The request waited `KOSHA_SEARCH_QUEUE_TIMEOUT_MS` without a slot.
    Timeout,
}

/// Where a hydrated segment file came from.
#[derive(Clone, Copy, Debug)]
pub(crate) enum HydrationSource {
    S3,
    Peer,
    /// Already in the local cache when the fetch ran.
    Local,
}

/// Result of one cross-replica hydration lease claim.
#[derive(Clone, Copy, Debug)]
pub(crate) enum LeaseOutcome {
    /// This replica owns the fetch.
    Won,
    /// Another replica owned it and served the bytes.
    StreamedFromPeer,
    /// Another replica owned it but did not serve the bytes within the
    /// peer-fetch budget (or the fetch failed); the file came from S3.
    Timeout,
}

/// `kosha_knn_failed_searches_total{cause}`: why a kNN search was answered
/// 503 `knn_segments_unavailable` (#488).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KnnFailure {
    /// A segment's vector postings could not be read when scored (evicted,
    /// a dropped span write, a failed ranged fetch). A retry can succeed.
    SegmentError,
    /// At least one failed segment's vector index loaded corrupt: the
    /// request also runs the self-heal ([`KnnSelfHeal`]).
    CorruptIndex,
}

impl KnnFailure {
    const ALL: [KnnFailure; 2] = [Self::SegmentError, Self::CorruptIndex];

    fn as_str(self) -> &'static str {
        match self {
            Self::SegmentError => "segment_error",
            Self::CorruptIndex => "corrupt_index",
        }
    }
}

/// `kosha_knn_self_heals_total{outcome}`: what the self-heal did for one
/// segment whose vector index loaded corrupt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KnnSelfHeal {
    /// Evicted the fetched vector index files; the next search downloads
    /// them again.
    Evicted,
    /// No fetched vector index file to evict; the reader was reopened.
    Reopened,
    /// Healed less than `KNN_SELF_HEAL_INTERVAL` ago and still corrupt
    /// (corrupt in S3?): not fetched again yet.
    RateLimited,
    /// Another search holds the segment; left for a later 503.
    InUse,
    /// Evicting the files failed.
    Failed,
}

impl KnnSelfHeal {
    const ALL: [KnnSelfHeal; 5] = [
        Self::Evicted,
        Self::Reopened,
        Self::RateLimited,
        Self::InUse,
        Self::Failed,
    ];

    fn as_str(self) -> &'static str {
        match self {
            Self::Evicted => "evicted",
            Self::Reopened => "reopened",
            Self::RateLimited => "rate_limited",
            Self::InUse => "in_use",
            Self::Failed => "failed",
        }
    }
}

/// One tenant's figures in one cache (one of [`CACHES`]).
#[derive(Clone, Debug)]
pub(crate) struct CacheTenantSample {
    pub cache: &'static str,
    pub stats: kosha_core::tenancy::TenantCacheStats,
}

/// The caches `kosha_cache_*` reports, in exposition order.
const CACHES: [&str; 6] = [
    "nvme",
    "segment",
    "result",
    "corpus_stats",
    "ceiling",
    "posting_blob_presence",
];

/// Caches bounded by entry count, whose bytes are not tracked: they report
/// hits, misses and evictions but no `kosha_cache_bytes` series.
const ENTRY_BOUNDED_CACHES: [&str; 2] = ["corpus_stats", "ceiling"];

/// The decoded-postings caches, process-wide and not split by tenant: their
/// `kosha_cache_*` series carry only the `cache` label (#197).
const DECODED_CACHES: [&str; 2] = ["postings", "vector_postings"];

/// Caches that report only hits and misses: the posting-blob presence
/// cache holds one entry per namespace, replaced rather than evicted when
/// the manifest version or eviction generation moves, and its bytes are
/// not tracked.
const LOOKUP_ONLY_CACHES: [&str; 1] = ["posting_blob_presence"];

/// Point-in-time values read from the server's own atomics at scrape time.
#[derive(Clone, Debug, Default)]
pub(crate) struct Scrape {
    pub search_queue_depth: u64,
    pub nvme_cache_bytes: u64,
    pub segment_cache_bytes: u64,
    pub nvme_evictions: u64,
    pub segment_checksum_failures: u64,
    /// Per-tenant bytes, hits, misses and evictions of every cache (#342).
    pub cache_tenants: Vec<CacheTenantSample>,
    /// Estimated live bytes and bypass count of the optional object pool.
    pub object_cache: Option<(usize, u64)>,
    /// Totals of each of [`DECODED_CACHES`], in that order.
    pub decoded_caches: [kosha_segment::PostingsCacheStats; 2],
    /// The background span writer's totals (`span_writes`).
    pub span_writes: crate::span_writes::SpanWriteStats,
    /// Live segments of each namespace this pod holds a manifest for (#785).
    pub namespace_segments: Vec<(String, u64)>,
    /// Allocator and process memory (#785).
    pub memory: crate::memory::MemoryStats,
    /// Namespaces waiting for a background flush worker (#785).
    pub flush_queue_depth: u64,
    /// Seconds each namespace's publication trails this writer's
    /// acknowledged writes (0 when caught up). See `publish_lag`.
    pub publication_lag: Vec<(String, f64)>,
}

/// Encodes the latest [`Scrape`]. Counters only move forward (`fetch_max`)
/// so two overlapping scrapes can never publish a decrease.
#[derive(Debug, Default)]
struct ScrapeCollector {
    queue_depth: AtomicU64,
    nvme_bytes: AtomicU64,
    segment_bytes: AtomicU64,
    nvme_evictions: AtomicU64,
    checksum_failures: AtomicU64,
    /// `kosha_span_writes` by outcome: written, dropped, inline, failed.
    span_writes: [AtomicU64; 4],
    span_dropped_bytes: AtomicU64,
    span_queued_bytes: AtomicU64,
    span_held_bytes: AtomicU64,
    memory: Mutex<crate::memory::MemoryStats>,
    cache_tenants: Mutex<Vec<CacheTenantSample>>,
    object_bytes: AtomicU64,
    object_bypasses: AtomicU64,
    /// Bytes, evictions, hits and misses of each of [`DECODED_CACHES`].
    decoded_caches: [[AtomicU64; 4]; 2],
    /// Label the `kosha_cache_*` families by tenant (#342).
    tenant_labels: bool,
    /// Per-namespace segment counts (#785).
    namespace_segments: Mutex<Vec<(String, u64)>>,
    /// Export `kosha_namespace_segments` by namespace.
    namespace_labels: bool,
    flush_queue_depth: AtomicU64,
    publication_lag: Mutex<Vec<(String, f64)>>,
}

impl ScrapeCollector {
    fn store(&self, s: &Scrape) {
        *self.cache_tenants.lock().unwrap_or_else(|e| e.into_inner()) = s.cache_tenants.clone();
        *self
            .namespace_segments
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = s.namespace_segments.clone();
        *self
            .publication_lag
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = s.publication_lag.clone();
        *self.memory.lock().unwrap_or_else(|e| e.into_inner()) = s.memory;
        self.queue_depth
            .store(s.search_queue_depth, Ordering::Relaxed);
        self.flush_queue_depth
            .store(s.flush_queue_depth, Ordering::Relaxed);
        self.nvme_bytes.store(s.nvme_cache_bytes, Ordering::Relaxed);
        self.segment_bytes
            .store(s.segment_cache_bytes, Ordering::Relaxed);
        self.nvme_evictions
            .fetch_max(s.nvme_evictions, Ordering::Relaxed);
        self.checksum_failures
            .fetch_max(s.segment_checksum_failures, Ordering::Relaxed);
        let (bytes, bypasses) = s.object_cache.unwrap_or_default();
        self.object_bytes.store(bytes as u64, Ordering::Relaxed);
        self.object_bypasses.fetch_max(bypasses, Ordering::Relaxed);
        for (figures, stats) in self.decoded_caches.iter().zip(&s.decoded_caches) {
            figures[0].store(stats.bytes, Ordering::Relaxed);
            for (counter, value) in
                figures[1..]
                    .iter()
                    .zip([stats.evictions, stats.hits, stats.misses])
            {
                counter.fetch_max(value, Ordering::Relaxed);
            }
        }
        let w = &s.span_writes;
        for (counter, value) in self
            .span_writes
            .iter()
            .zip([w.written, w.dropped, w.inline, w.failed])
        {
            counter.fetch_max(value, Ordering::Relaxed);
        }
        self.span_dropped_bytes
            .fetch_max(w.dropped_bytes, Ordering::Relaxed);
        self.span_queued_bytes
            .store(w.queued_bytes, Ordering::Relaxed);
        self.span_held_bytes.store(w.held_bytes, Ordering::Relaxed);
    }
}

impl Collector for ScrapeCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);

        let depth = ConstGauge::new(load(&self.queue_depth));
        depth.encode(encoder.encode_descriptor(
            "kosha_search_queue_depth",
            "Searches waiting for a scoring slot.",
            None,
            depth.metric_type(),
        )?)?;

        let tenants = self
            .cache_tenants
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        // One family per figure. With tenant labels, one series per cache
        // and tenant; without, one per cache, summed over tenants — except
        // the NVMe and segment bytes and NVMe evictions, which come from the
        // caches' own totals as they did before #342.
        type Pick = fn(&kosha_core::tenancy::TenantCacheStats) -> u64;
        let families: [(&str, &str, MetricType, Pick); 4] = [
            (
                "kosha_cache_bytes",
                "Bytes held by each cache.",
                MetricType::Gauge,
                |s| s.bytes,
            ),
            (
                "kosha_cache_evictions",
                "Entries evicted from each cache (files or directories for nvme).",
                MetricType::Counter,
                |s| s.evictions,
            ),
            (
                "kosha_cache_hits",
                "Cache lookups that found their entry.",
                MetricType::Counter,
                |s| s.hits,
            ),
            (
                "kosha_cache_misses",
                "Cache lookups that did not find their entry.",
                MetricType::Counter,
                |s| s.misses,
            ),
        ];
        for (name, help, metric_type, pick) in families {
            let mut family = encoder.encode_descriptor(name, help, None, metric_type)?;
            for cache in CACHES {
                if name == "kosha_cache_bytes" && ENTRY_BOUNDED_CACHES.contains(&cache) {
                    continue;
                }
                if matches!(name, "kosha_cache_bytes" | "kosha_cache_evictions")
                    && LOOKUP_ONLY_CACHES.contains(&cache)
                {
                    continue;
                }
                if self.tenant_labels {
                    for t in tenants.iter().filter(|t| t.cache == cache) {
                        let set = [("cache", cache), ("tenant", t.stats.tenant.as_str())];
                        encode_value(&mut family, &set, metric_type, pick(&t.stats))?;
                    }
                    continue;
                }
                let value = match (name, cache) {
                    ("kosha_cache_bytes", "nvme") => load(&self.nvme_bytes),
                    ("kosha_cache_bytes", "segment") => load(&self.segment_bytes),
                    ("kosha_cache_evictions", "nvme") => load(&self.nvme_evictions),
                    _ => tenants
                        .iter()
                        .filter(|t| t.cache == cache)
                        .map(|t| pick(&t.stats))
                        .sum(),
                };
                encode_value(&mut family, &[("cache", cache)], metric_type, value)?;
            }
            let figure = match name {
                "kosha_cache_bytes" => 0,
                "kosha_cache_evictions" => 1,
                "kosha_cache_hits" => 2,
                _ => 3,
            };
            for (cache, figures) in DECODED_CACHES.iter().zip(&self.decoded_caches) {
                let value = load(&figures[figure]);
                encode_value(&mut family, &[("cache", cache)], metric_type, value)?;
            }
        }

        let bytes = ConstGauge::new(load(&self.object_bytes));
        bytes.encode(encoder.encode_descriptor(
            "kosha_object_cache_live_bytes",
            "Estimated bytes charged to the shared object cache, including retired leases.",
            None,
            bytes.metric_type(),
        )?)?;
        let bypasses = ConstCounter::new(load(&self.object_bypasses));
        bypasses.encode(encoder.encode_descriptor(
            "kosha_object_cache_bypasses",
            "Optional object fills bypassed due to contention or memory limits.",
            None,
            bypasses.metric_type(),
        )?)?;
        let failures = ConstCounter::new(load(&self.checksum_failures));
        failures.encode(encoder.encode_descriptor(
            "kosha_segment_checksum_failures",
            "Hydrated segment files that failed their _COMMIT size or CRC check.",
            None,
            failures.metric_type(),
        )?)?;

        let mut family = encoder.encode_descriptor(
            "kosha_span_writes",
            "Fetched spans by what became of their write: written by the background \
             writer, dropped (queue full; held by the fetching request), written inline \
             (queue and held cap full), or failed.",
            None,
            MetricType::Counter,
        )?;
        for (outcome, value) in ["written", "dropped", "inline", "failed"]
            .into_iter()
            .zip(&self.span_writes)
        {
            encode_value(
                &mut family,
                &[("outcome", outcome)],
                MetricType::Counter,
                load(value),
            )?;
        }
        let dropped = ConstCounter::new(load(&self.span_dropped_bytes));
        dropped.encode(encoder.encode_descriptor(
            "kosha_span_writes_dropped_bytes",
            "Bytes of span writes dropped because the write queue was full.",
            None,
            dropped.metric_type(),
        )?)?;
        for (name, help, value) in [
            (
                "kosha_span_write_queue_bytes",
                "Span bytes queued for the background writer.",
                &self.span_queued_bytes,
            ),
            (
                "kosha_span_held_bytes",
                "Bytes of dropped span writes held in memory by the requests that fetched them.",
                &self.span_held_bytes,
            ),
        ] {
            let gauge = ConstGauge::new(load(value));
            gauge.encode(encoder.encode_descriptor(name, help, None, gauge.metric_type())?)?;
        }

        let memory = *self.memory.lock().unwrap_or_else(|e| e.into_inner());
        let segments = self
            .namespace_segments
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        for (name, help, value) in [
            (
                "kosha_segments",
                "Live segments over every namespace this pod holds a manifest for.",
                segments.iter().map(|(_, n)| n).sum::<u64>(),
            ),
            (
                "kosha_namespace_segments_max",
                "Live segments of the namespace with the most.",
                segments.iter().map(|(_, n)| *n).max().unwrap_or(0),
            ),
            (
                "kosha_flush_queue_depth",
                "Namespaces waiting for a background flush worker.",
                load(&self.flush_queue_depth),
            ),
            (
                "kosha_process_resident_bytes",
                "Resident set size of the server process (VmRSS; Linux only, else 0).",
                memory.process_resident,
            ),
            (
                "kosha_process_resident_anon_bytes",
                "Anonymous part of the resident set (RssAnon: heap and stacks, not file \
                 mappings; Linux only, else 0).",
                memory.process_resident_anon,
            ),
            (
                "kosha_doc_ids_mapped_bytes",
                "Bytes of doc_store.offsets mapped by open readers (KOSHA_DOC_IDS_MMAP=1): \
                 page cache, not heap; 0 with the flag off.",
                kosha_segment::doc_ids_mapped_bytes(),
            ),
            (
                "kosha_doc_ids_evicted_mapped_bytes",
                "Of those, bytes the disk cache removed while still mapped: disk still in \
                 use until the readers drop, counted against the disk cache's budget.",
                kosha_segment::doc_ids_evicted_mapped_bytes(),
            ),
        ] {
            let gauge = ConstGauge::new(value);
            gauge.encode(encoder.encode_descriptor(name, help, None, gauge.metric_type())?)?;
        }
        if self.namespace_labels {
            let mut family = encoder.encode_descriptor(
                "kosha_namespace_segments",
                "Live segments of each namespace.",
                None,
                MetricType::Gauge,
            )?;
            for (namespace, n) in &segments {
                encode_value(
                    &mut family,
                    &[("namespace", namespace.as_str())],
                    MetricType::Gauge,
                    *n,
                )?;
            }
        }
        let lag = self
            .publication_lag
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let max_lag = ConstGauge::new(lag.iter().map(|(_, s)| *s).fold(0.0, f64::max));
        max_lag.encode(encoder.encode_descriptor(
            "kosha_publication_lag_seconds_max",
            "Age of the oldest change this writer acknowledged but has not published, over \
             its namespaces (0 when every namespace is caught up).",
            None,
            max_lag.metric_type(),
        )?)?;
        if self.namespace_labels {
            let mut family = encoder.encode_descriptor(
                "kosha_namespace_publication_lag_seconds",
                "Age of the oldest change of each namespace this writer acknowledged but has \
                 not published.",
                None,
                MetricType::Gauge,
            )?;
            for (namespace, seconds) in &lag {
                let labels = [("namespace", namespace.as_str())];
                ConstGauge::new(*seconds).encode(family.encode_family(&labels)?)?;
            }
        }
        let mut family = encoder.encode_descriptor(
            "kosha_allocator_bytes",
            "Heap allocator figures: allocated (live allocations), active (pages holding \
             them), resident (allocator memory in RAM, including freed pages not yet \
             returned to the OS) and retained (returned to the OS, still mapped).",
            None,
            MetricType::Gauge,
        )?;
        for (state, value) in [
            ("allocated", memory.allocated),
            ("active", memory.active),
            ("resident", memory.allocator_resident),
            ("retained", memory.retained),
        ] {
            encode_value(&mut family, &[("state", state)], MetricType::Gauge, value)?;
        }
        Ok(())
    }
}

/// One sample of a gauge or counter family under `labels`.
fn encode_value(
    family: &mut prometheus_client::encoding::MetricEncoder<'_>,
    labels: &[(&str, &str)],
    metric_type: MetricType,
    value: u64,
) -> Result<(), std::fmt::Error> {
    let labels = labels.to_vec();
    let encoder = family.encode_family(&labels)?;
    match metric_type {
        MetricType::Counter => ConstCounter::new(value).encode(encoder),
        _ => ConstGauge::new(value).encode(encoder),
    }
}

/// The server's metrics: a registry plus a resolved handle for every series
/// the request path updates.
#[derive(Debug)]
pub(crate) struct Metrics {
    pub config: MetricsConfig,
    registry: Registry,
    scrape: Arc<ScrapeCollector>,
    /// Serializes `render` so one scrape's snapshot is the one it encodes.
    render_lock: Mutex<()>,

    search_requests: Family<Labels, Counter>,
    search_outcomes: [Counter; 4],
    search_duration: AtomicHistogram,
    phase_queue: AtomicHistogram,
    phase_hydrate: AtomicHistogram,
    phase_score: AtomicHistogram,
    /// `kosha_strong_publication_wait_seconds` (see
    /// [`Metrics::record_publication_wait`]).
    publication_wait: AtomicHistogram,
    /// `kosha_strong_read_fallbacks_total`.
    consistency_fallbacks: Counter,
    /// `kosha_strong_read_unavailable_total`.
    read_after_unavailable: Counter,
    queue_rejections: Counter,
    memory_wait_rejections: Counter,
    recall_samples: Counter,
    pinned_fallbacks: Counter,
    recall_found: Counter,
    recall_expected: Counter,
    index_documents: Counter,
    flushes: Counter,
    writer_fenced: Counter,
    hydrations: [Counter; 3],
    lease_outcomes: [Counter; 3],
    /// `[snapshot, object]` (#858).
    deletion_vectors_loaded: [Counter; 2],
    namespace_loads: Counter,
    knn_degraded_segments: Counter,
    /// The namespace-wide top-k floor (#248), in segments:
    /// `[considered, scored, skipped, no_terms, ceiling_opens]`.
    topk_segments: [Counter; 5],
    /// G5c: segments a search left unhydrated and never fetched (skipped
    /// below the top-k floor on their term-maxima sidecar), and the
    /// whole-file scoring GETs that saved.
    segments_skipped_unhydrated: Counter,
    scoring_files_not_fetched: Counter,
    knn_failed_searches: [Counter; KnnFailure::ALL.len()],
    knn_self_heals: [Counter; KnnSelfHeal::ALL.len()],
    tenant_rejections: Family<Labels, Counter>,
    tenant_rejection_reasons: [Counter; crate::tenant_limits::RejectReason::ALL.len()],
    legacy_requests: Family<Labels, Counter>,
    /// Whole-segment retention metrics (#708).
    retention_segments_expired: Counter,
    retention_bytes_expired: Counter,
    retention_oldest_retained_timestamp_seconds: Gauge,
    /// Filtered searches' segments `[opened, opened with no filter match,
    /// pruned before opening]` (G3 learned-key evidence).
    filtered_segments: [Counter; 3],
    /// The write path's series (#785).
    pub(crate) write: crate::ingest_stats::WriteMetrics,
    /// Compaction memory admission (`compaction_memory`).
    pub(crate) compaction_memory: crate::compaction_memory::AdmissionMetrics,
    /// Namespace vector index (G4 step 1): builds and shadow reads.
    ivf: IvfMetrics,
}

/// `kosha_ivf_*` (G4 step 1). Shadow sums divide into per-query means and
/// a recall ratio (`hits / served`).
#[derive(Debug, Default)]
struct IvfMetrics {
    builds: [Counter; 2],
    /// `[ok, error, dropped, skipped, unsampled]`.
    shadow_queries: [Counter; 5],
    /// By [`crate::namespace_ivf::SkipReason::ALL`].
    shadow_skips: [Counter; 5],
    shadow_exact: Counter,
    shadow_exact_hits: Counter,
    shadow_exact_served: Counter,
    shadow_warmed_bytes: Counter,
    shadow_evicted_bytes: Counter,
    shadow_hits: Counter,
    shadow_served: Counter,
    shadow_entries: Counter,
    shadow_bytes: Counter,
    shadow_clusters: Counter,
    shadow_cells: Counter,
    shadow_centroids: Counter,
    shadow_fetched_bytes: Counter,
    shadow_micros: Counter,
    served_micros: Counter,
    served_vectors: Counter,
    uncovered_docs: Gauge,
}

impl IvfMetrics {
    fn register(registry: &mut Registry) -> Self {
        let builds_family = Family::<Labels, Counter>::default();
        registry.register(
            "kosha_ivf_builds",
            "Namespace vector index builds, by outcome",
            builds_family.clone(),
        );
        let builds = ["ok", "error"].map(|o| {
            builds_family
                .get_or_create(&labels(&[("outcome", o)]))
                .clone()
        });
        let shadow_family = Family::<Labels, Counter>::default();
        registry.register(
            "kosha_ivf_shadow_queries",
            "kNN searches replayed on the namespace vector index, by outcome (dropped: queue full \
             or pod busy; skipped: over an I/O budget, see kosha_ivf_shadow_skips; unsampled: \
             not picked by KOSHA_IVF_SHADOW_SAMPLE_RATE)",
            shadow_family.clone(),
        );
        let shadow_queries = ["ok", "error", "dropped", "skipped", "unsampled"].map(|o| {
            shadow_family
                .get_or_create(&labels(&[("outcome", o)]))
                .clone()
        });
        let skips_family = Family::<Labels, Counter>::default();
        registry.register(
            "kosha_ivf_shadow_skips",
            "Shadow samples skipped whole, by reason (index_too_large, query_budget, rate, disk, \
             not_local)",
            skips_family.clone(),
        );
        let shadow_skips = crate::namespace_ivf::SkipReason::ALL.map(|r| {
            skips_family
                .get_or_create(&labels(&[("reason", r.as_str())]))
                .clone()
        });
        let mut c = |name: &str, help: &str| {
            let metric = Counter::default();
            registry.register(name, help, metric.clone());
            metric
        };
        let shadow_hits = c(
            "kosha_ivf_shadow_hits",
            "Served kNN hits the shadow index probe also returned (probe samples only: the IVF recall)",
        );
        let shadow_served = c(
            "kosha_ivf_shadow_served",
            "Served kNN hits compared by shadow index probes (probe samples only)",
        );
        let shadow_exact_hits = c(
            "kosha_ivf_shadow_exact_hits",
            "Served kNN hits the exact-scored shadow samples also returned",
        );
        let shadow_exact_served = c(
            "kosha_ivf_shadow_exact_served",
            "Served kNN hits compared by exact-scored shadow samples",
        );
        let shadow_entries = c(
            "kosha_ivf_shadow_entries_scanned",
            "Index entries shadow probes scanned",
        );
        let shadow_bytes = c(
            "kosha_ivf_shadow_bytes_scanned",
            "Index bytes shadow probes read (i8 entries + f32 rescore)",
        );
        let shadow_clusters = c(
            "kosha_ivf_shadow_clusters_probed",
            "Fine clusters shadow probes scanned",
        );
        let shadow_cells = c(
            "kosha_ivf_shadow_cells_probed",
            "L1 cells shadow probes opened",
        );
        let shadow_centroids = c(
            "kosha_ivf_shadow_centroids_scored",
            "Centroids shadow probes scored (L1 + fine)",
        );
        let shadow_fetched_bytes = c(
            "kosha_ivf_shadow_fetched_bytes",
            "Index object bytes shadow probes made local",
        );
        let shadow_exact = c(
            "kosha_ivf_shadow_exact_queries",
            "Shadow samples whose filter matched fewer documents than the probe would read, \
             scored exactly instead",
        );
        let shadow_warmed_bytes = c(
            "kosha_ivf_shadow_warmed_bytes",
            "Index object bytes fetched after a skipped shadow probe, within the budgets",
        );
        let shadow_evicted_bytes = c(
            "kosha_ivf_shadow_evicted_bytes",
            "Local index bytes deleted to make room (unpinned files of unloaded indexes only)",
        );
        let shadow_micros = c(
            "kosha_ivf_shadow_microseconds",
            "Wall time of shadow probes, summed",
        );
        let served_micros = c(
            "kosha_ivf_served_microseconds",
            "Wall time of the served kNN searches that were shadowed, summed",
        );
        let served_vectors = c(
            "kosha_ivf_served_vectors_scored",
            "Posting entries the shadowed served searches scored",
        );
        let uncovered_docs = Gauge::default();
        registry.register(
            "kosha_ivf_uncovered_docs",
            "Live documents of the last shadowed namespace the index does not cover",
            uncovered_docs.clone(),
        );
        Self {
            builds,
            shadow_queries,
            shadow_skips,
            shadow_exact,
            shadow_exact_hits,
            shadow_exact_served,
            shadow_warmed_bytes,
            shadow_evicted_bytes,
            shadow_hits,
            shadow_served,
            shadow_entries,
            shadow_bytes,
            shadow_clusters,
            shadow_cells,
            shadow_centroids,
            shadow_fetched_bytes,
            shadow_micros,
            served_micros,
            served_vectors,
            uncovered_docs,
        }
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new(MetricsConfig::default())
    }
}

impl Metrics {
    pub(crate) fn from_env() -> Self {
        Self::new(MetricsConfig::from_env())
    }

    pub(crate) fn new(config: MetricsConfig) -> Self {
        let mut registry = Registry::default();

        let search_requests = Family::<Labels, Counter>::default();
        registry.register(
            "kosha_search_requests",
            "Search requests by outcome",
            search_requests.clone(),
        );
        // Resolved once so recording is an atomic add. With namespace
        // labels on these unlabelled series are never created; each request
        // resolves its `{namespace, outcome}` series instead.
        let search_outcomes = SearchOutcome::ALL.map(|o| {
            if config.namespace_labels {
                Counter::default()
            } else {
                search_requests
                    .get_or_create(&labels(&[("outcome", o.as_str())]))
                    .clone()
            }
        });

        let search_duration = AtomicHistogram::default();
        registry.register(
            "kosha_search_duration_seconds",
            "Wall-clock time of successful search requests",
            search_duration.clone(),
        );

        let phases = Family::<Labels, AtomicHistogram>::default();
        registry.register(
            "kosha_search_phase_seconds",
            "Time successful searches spent in each phase",
            phases.clone(),
        );
        let phase = |name: &str| phases.get_or_create(&labels(&[("phase", name)])).clone();
        let (phase_queue, phase_hydrate, phase_score) =
            (phase("queue"), phase("hydrate"), phase("score"));

        let publication_wait = AtomicHistogram::default();
        registry.register(
            "kosha_strong_publication_wait_seconds",
            "Time each strong read (per namespace or shard view) waited for the writer's \
             unindexed tail and this node's manifest to agree on a version; 0 when they agreed \
             at once. Includes read_after reads that timed out with 503",
            publication_wait.clone(),
        );

        let counter = |registry: &mut Registry, name: &str, help: &str| {
            let c = Counter::default();
            registry.register(name, help, c.clone());
            c
        };
        let consistency_fallbacks = counter(
            &mut registry,
            "kosha_strong_read_fallbacks",
            "Strong namespace (or shard) views served from the published manifest without the \
             writer's unindexed tail after KOSHA_STRONG_PUBLICATION_WAIT_MS \
             (diagnostics.consistency_fallback); a sharded search counts once per shard that \
             fell back",
        );
        let read_after_unavailable = counter(
            &mut registry,
            "kosha_strong_read_unavailable",
            "read_after searches answered 503 read_snapshot_unavailable because the token was \
             not covered within KOSHA_STRONG_PUBLICATION_WAIT_MS",
        );
        let queue_rejections = counter(
            &mut registry,
            "kosha_search_queue_rejections",
            "Searches the scoring queue shed, because it was full or the wait timed out",
        );
        let memory_wait_rejections = counter(
            &mut registry,
            "kosha_search_memory_wait_rejections",
            "Searches shed because no live segment memory freed within KOSHA_ADMISSION_TIMEOUT_MS",
        );
        let recall_samples = counter(
            &mut registry,
            "kosha_knn_recall_samples",
            "kNN searches re-run exactly in the background to measure recall (KOSHA_RECALL_SAMPLE_RATE)",
        );
        let pinned_fallbacks = counter(
            &mut registry,
            "kosha_pinned_fallback",
            "Searches of a pinned namespace served by the shared pool because the pinned pool was unreachable",
        );
        let recall_found = counter(
            &mut registry,
            "kosha_knn_recall_found",
            "Exact top-k neighbours the sampled indexed searches also returned",
        );
        let recall_expected = counter(
            &mut registry,
            "kosha_knn_recall_expected",
            "Exact top-k neighbours of the sampled searches; found / expected is the recall",
        );
        let index_documents = counter(
            &mut registry,
            "kosha_index_documents",
            "Documents accepted by index and replace requests",
        );
        let flushes = counter(&mut registry, "kosha_flush", "Successful flush requests");
        let writer_fenced = counter(
            &mut registry,
            "kosha_writer_fenced",
            "Namespaces this writer was fenced from after losing its writer lease",
        );

        let hydration_family = Family::<Labels, Counter>::default();
        registry.register(
            "kosha_hydrations",
            "Segment files made local for a request, by source",
            hydration_family.clone(),
        );
        let hydrations = ["s3", "peer", "local"].map(|s| {
            hydration_family
                .get_or_create(&labels(&[("source", s)]))
                .clone()
        });

        let lease_family = Family::<Labels, Counter>::default();
        registry.register(
            "kosha_hydration_lease_outcome",
            "Cross-replica hydration lease claims, by outcome",
            lease_family.clone(),
        );
        let lease_outcomes = ["won", "streamed_from_peer", "timeout"].map(|o| {
            lease_family
                .get_or_create(&labels(&[("outcome", o)]))
                .clone()
        });

        let deletion_family = Family::<Labels, Counter>::default();
        registry.register(
            "kosha_deletion_vectors_loaded",
            "Deletion bitmaps resolved while loading a namespace's deletes, by source",
            deletion_family.clone(),
        );
        let deletion_vectors_loaded = ["snapshot", "object"].map(|s| {
            deletion_family
                .get_or_create(&labels(&[("source", s)]))
                .clone()
        });
        let namespace_loads = counter(
            &mut registry,
            "kosha_namespace_loads",
            "Namespaces whose deletes were loaded after boot: first use of one restored unloaded, or one this process did not hold",
        );

        let ivf = IvfMetrics::register(&mut registry);
        let knn_degraded_segments = counter(
            &mut registry,
            "kosha_knn_degraded_segments",
            "Segments a kNN search could not search by vector and skipped",
        );
        let segments_skipped_unhydrated = counter(
            &mut registry,
            "kosha_search_segments_skipped_unhydrated",
            "Segments a search skipped below its top-k floor on their term-maxima sidecar without fetching their scoring files (KOSHA_TERM_MAXIMA_PLAN)",
        );
        let scoring_files_not_fetched = counter(
            &mut registry,
            "kosha_search_scoring_files_not_fetched",
            "Whole-file scoring-set GETs not issued because their segment was skipped unhydrated (KOSHA_TERM_MAXIMA_PLAN)",
        );

        let topk_segments = [
            (
                "kosha_search_segments_considered_by_topk",
                "Segments searches visited under the namespace-wide top-k floor",
            ),
            (
                "kosha_search_segments_scored_by_topk",
                "Segments under the top-k floor whose blocks were scored",
            ),
            (
                "kosha_search_segments_skipped_by_topk",
                "Segments under the top-k floor skipped whole because their score ceiling was below it",
            ),
            (
                "kosha_search_segments_without_terms_by_topk",
                "Segments under the top-k floor opened but holding none of the query's terms to score",
            ),
            (
                "kosha_search_topk_ceiling_opens",
                "Segment opens the top-k ceiling pass made for query terms not yet cached",
            ),
        ]
        .map(|(name, help)| counter(&mut registry, name, help));

        // Each label value resolved once (and so exported at 0 from the
        // start): recording is an atomic add.
        let knn_failed_family = Family::<Labels, Counter>::default();
        registry.register(
            "kosha_knn_failed_searches",
            "kNN searches answered 503 because segments were lost to errors, by cause",
            knn_failed_family.clone(),
        );
        let knn_failed_searches = KnnFailure::ALL.map(|c| {
            knn_failed_family
                .get_or_create(&labels(&[("cause", c.as_str())]))
                .clone()
        });
        let knn_heal_family = Family::<Labels, Counter>::default();
        registry.register(
            "kosha_knn_self_heals",
            "Corrupt vector index self-heals, per segment, by outcome",
            knn_heal_family.clone(),
        );
        let knn_self_heals = KnnSelfHeal::ALL.map(|o| {
            knn_heal_family
                .get_or_create(&labels(&[("outcome", o.as_str())]))
                .clone()
        });

        let tenant_rejections = Family::<Labels, Counter>::default();
        registry.register(
            "kosha_tenant_rejections",
            "Requests refused by a per-tenant limit or quota, by reason",
            tenant_rejections.clone(),
        );
        // Like the search outcomes: resolved once unless tenant labels are
        // on, in which case each rejection resolves its `{reason, tenant}`.
        let tenant_rejection_reasons = crate::tenant_limits::RejectReason::ALL.map(|r| {
            if config.tenant_labels {
                Counter::default()
            } else {
                tenant_rejections
                    .get_or_create(&labels(&[("reason", r.as_str())]))
                    .clone()
            }
        });

        let legacy_requests = Family::<Labels, Counter>::default();
        registry.register(
            "kosha_legacy_requests",
            "Requests served on a deprecated unversioned route, by route (#350)",
            legacy_requests.clone(),
        );

        let write = crate::ingest_stats::WriteMetrics::register(&mut registry);
        let compaction_memory = crate::compaction_memory::AdmissionMetrics::register(&mut registry);

        let scrape = Arc::new(ScrapeCollector {
            tenant_labels: config.tenant_labels,
            namespace_labels: config.namespace_labels,
            ..ScrapeCollector::default()
        });
        registry.register_collector(Box::new(Arc::clone(&scrape)));

        let retention_segments_expired = Counter::default();
        registry.register(
            "kosha_retention_segments_expired",
            "Segments dropped from manifests by whole-segment retention policies",
            retention_segments_expired.clone(),
        );
        let retention_bytes_expired = Counter::default();
        registry.register(
            "kosha_retention_bytes_expired",
            "Approximate segment bytes expired by whole-segment retention policies",
            retention_bytes_expired.clone(),
        );
        let retention_oldest_retained_timestamp_seconds = Gauge::default();
        registry.register(
            "kosha_retention_oldest_retained_timestamp_seconds",
            "Oldest retained segment timestamp (epoch seconds) across namespaces with a retention policy",
            retention_oldest_retained_timestamp_seconds.clone(),
        );

        let filtered_segments: [Counter; 3] = Default::default();
        for (counter, (name, help)) in filtered_segments.iter().zip([
            (
                "kosha_search_filtered_segments_opened",
                "Segments opened by searches with a filter",
            ),
            (
                "kosha_search_filtered_segments_wasted",
                "Segments opened by searches with a filter where the filter matched no live document",
            ),
            (
                "kosha_search_filtered_segments_pruned",
                "Segments ruled out before opening by manifest bounds or footer stats, in searches with a filter",
            ),
        ]) {
            registry.register(name, help, counter.clone());
        }

        Self {
            config,
            registry,
            scrape,
            filtered_segments,
            render_lock: Mutex::new(()),
            search_requests,
            search_outcomes,
            search_duration,
            phase_queue,
            phase_hydrate,
            phase_score,
            publication_wait,
            consistency_fallbacks,
            read_after_unavailable,
            queue_rejections,
            memory_wait_rejections,
            recall_samples,
            pinned_fallbacks,
            recall_found,
            recall_expected,
            index_documents,
            flushes,
            writer_fenced,
            hydrations,
            lease_outcomes,
            deletion_vectors_loaded,
            namespace_loads,
            knn_degraded_segments,
            topk_segments,
            segments_skipped_unhydrated,
            scoring_files_not_fetched,
            knn_failed_searches,
            knn_self_heals,
            tenant_rejections,
            tenant_rejection_reasons,
            legacy_requests,
            retention_segments_expired,
            retention_bytes_expired,
            retention_oldest_retained_timestamp_seconds,
            write,
            compaction_memory,
            ivf,
        }
    }

    /// One filtered search's segment counts (G3 learned-key evidence).
    pub(crate) fn record_filtered_search(&self, opened: u64, wasted: u64, pruned: u64) {
        for (counter, n) in self.filtered_segments.iter().zip([opened, wasted, pruned]) {
            if n > 0 {
                counter.inc_by(n);
            }
        }
    }

    pub(crate) fn record_ivf_build(&self, ok: bool) {
        self.ivf.builds[usize::from(!ok)].inc();
    }

    pub(crate) fn record_ivf_shadow(
        &self,
        out: &crate::namespace_ivf::ShadowOutcome,
        served_ms: f64,
        served_vectors: usize,
    ) {
        let m = &self.ivf;
        m.shadow_queries[0].inc();
        // Recall by plan: exact samples score every match (recall ~1 by
        // construction) and must not inflate the index probe's ratio.
        match out.plan {
            "probe" => {
                m.shadow_hits.inc_by(out.hits as u64);
                m.shadow_served.inc_by(out.served as u64);
            }
            "exact" => {
                m.shadow_exact_hits.inc_by(out.hits as u64);
                m.shadow_exact_served.inc_by(out.served as u64);
            }
            _ => {}
        }
        m.shadow_entries.inc_by(out.stats.entries_scanned as u64);
        m.shadow_bytes.inc_by(out.stats.bytes_scanned);
        m.shadow_clusters.inc_by(out.stats.clusters_probed as u64);
        m.shadow_cells.inc_by(out.stats.cells_probed as u64);
        m.shadow_centroids.inc_by(out.stats.centroids_scored as u64);
        m.shadow_fetched_bytes.inc_by(out.fetched_bytes);
        if out.plan == "exact" {
            m.shadow_exact.inc();
        }
        m.shadow_micros.inc_by((out.total_ms * 1e3) as u64);
        m.served_micros.inc_by((served_ms * 1e3) as u64);
        m.served_vectors.inc_by(served_vectors as u64);
        m.uncovered_docs.set(out.uncovered_docs as i64);
    }

    pub(crate) fn record_ivf_shadow_error(&self) {
        self.ivf.shadow_queries[1].inc();
    }

    pub(crate) fn record_ivf_shadow_dropped(&self) {
        self.ivf.shadow_queries[2].inc();
    }

    pub(crate) fn record_ivf_shadow_skipped(&self, out: &crate::namespace_ivf::ShadowOutcome) {
        let m = &self.ivf;
        m.shadow_queries[3].inc();
        if let Some(why) = out.skipped {
            let at = crate::namespace_ivf::SkipReason::ALL
                .iter()
                .position(|r| *r == why)
                .unwrap_or(0);
            m.shadow_skips[at].inc();
        }
        m.shadow_warmed_bytes.inc_by(out.warmed_bytes);
    }

    pub(crate) fn record_ivf_shadow_unsampled(&self) {
        self.ivf.shadow_queries[4].inc();
    }

    pub(crate) fn record_ivf_shadow_evicted(&self, bytes: u64) {
        self.ivf.shadow_evicted_bytes.inc_by(bytes);
    }

    #[cfg(test)]
    pub(crate) fn ivf_shadow_counts_for_tests(&self) -> ([u64; 5], [u64; 5], u64) {
        let m = &self.ivf;
        (
            m.shadow_queries.each_ref().map(|c| c.get()),
            m.shadow_skips.each_ref().map(|c| c.get()),
            m.shadow_evicted_bytes.get(),
        )
    }

    pub(crate) fn record_retention_expiry(&self, segments: u64, bytes: u64) {
        self.retention_segments_expired.inc_by(segments);
        self.retention_bytes_expired.inc_by(bytes);
    }

    pub(crate) fn set_retention_oldest_timestamp_seconds(&self, epoch_seconds: i64) {
        self.retention_oldest_retained_timestamp_seconds
            .set(epoch_seconds);
    }

    /// One request served on a legacy unversioned route (#350), so the
    /// cutover to `/v1` can be watched until it reads zero. `tenant`
    /// labels the series only with `KOSHA_METRICS_TENANT_LABELS=on`.
    pub(crate) fn record_legacy_request(&self, route: &str, tenant: &str) {
        let series = if self.config.tenant_labels {
            labels(&[("route", route), ("tenant", tenant)])
        } else {
            labels(&[("route", route)])
        };
        self.legacy_requests.get_or_create(&series).inc();
    }

    /// One request refused by a per-tenant limit (#341). `tenant` labels
    /// the series only with `KOSHA_METRICS_TENANT_LABELS=on`.
    pub(crate) fn record_tenant_rejection(
        &self,
        reason: crate::tenant_limits::RejectReason,
        tenant: &str,
    ) {
        if self.config.tenant_labels {
            self.tenant_rejections
                .get_or_create(&labels(&[("reason", reason.as_str()), ("tenant", tenant)]))
                .inc();
        } else {
            self.tenant_rejection_reasons[reason as usize].inc();
        }
    }

    /// One sampled recall check: the indexed search returned `found` of
    /// the exact top `expected`.
    pub(crate) fn record_pinned_fallback(&self) {
        self.pinned_fallbacks.inc();
    }

    pub(crate) fn record_recall_sample(&self, found: usize, expected: usize) {
        self.recall_samples.inc();
        self.recall_found.inc_by(found as u64);
        self.recall_expected.inc_by(expected as u64);
    }

    /// Record one finished search request. `namespace` is consulted only
    /// with `KOSHA_METRICS_NAMESPACE_LABELS=on`.
    pub(crate) fn record_search(
        &self,
        outcome: SearchOutcome,
        elapsed_secs: f64,
        namespace: Option<&str>,
    ) {
        if self.config.namespace_labels {
            self.search_requests
                .get_or_create(&labels(&[
                    ("namespace", namespace.unwrap_or("")),
                    ("outcome", outcome.as_str()),
                ]))
                .inc();
        } else {
            self.search_outcomes[outcome as usize].inc();
        }
        if outcome == SearchOutcome::Ok {
            self.search_duration.observe_secs(elapsed_secs);
        }
    }

    /// Phase timings and degraded kNN segments of one scored search.
    pub(crate) fn record_search_phases(
        &self,
        hydrate_ms: f64,
        queue_ms: f64,
        score_ms: f64,
        knn_degraded_segments: u32,
    ) {
        self.phase_hydrate.observe_ms(hydrate_ms);
        self.phase_queue.observe_ms(queue_ms);
        self.phase_score.observe_ms(score_ms);
        if knn_degraded_segments > 0 {
            self.knn_degraded_segments
                .inc_by(u64::from(knn_degraded_segments));
        }
    }

    /// The namespace-wide top-k floor's segment counts for one scored
    /// search (#248); all zero, and nothing recorded, when it did not run.
    pub(crate) fn record_topk_segments(&self, phases: &kosha_query::SearchPhaseStats) {
        let [considered, scored, skipped, no_terms, ceiling_opens] = &self.topk_segments;
        for (counter, n) in [
            (considered, phases.wand_segments_considered),
            (scored, phases.wand_segments_scored),
            (skipped, phases.wand_segments_skipped),
            (no_terms, phases.wand_segments_no_terms),
            (ceiling_opens, phases.wand_ceiling_opens),
        ] {
            if n > 0 {
                counter.inc_by(n as u64);
            }
        }
    }

    /// How long one strong namespace (or shard) view waited for the
    /// writer and this node to agree on a manifest version, 0 included.
    pub(crate) fn record_publication_wait(&self, secs: f64) {
        self.publication_wait.observe_secs(secs);
    }

    /// One strong namespace (or shard) view served as eventual
    /// (`consistency_fallback`).
    pub(crate) fn record_consistency_fallback(&self) {
        self.consistency_fallbacks.inc();
    }

    /// One `read_after` search refused with 503 `read_snapshot_unavailable`
    /// after the publication wait.
    pub(crate) fn record_read_after_unavailable(&self) {
        self.read_after_unavailable.inc();
    }

    /// G5c: one search's segments skipped without hydration and the
    /// scoring-file GETs that saved.
    pub(crate) fn record_unhydrated_skips(&self, segments: u64, files: u64) {
        if segments > 0 {
            self.segments_skipped_unhydrated.inc_by(segments);
        }
        if files > 0 {
            self.scoring_files_not_fetched.inc_by(files);
        }
    }

    /// One kNN search answered 503 `knn_segments_unavailable`.
    pub(crate) fn record_knn_failed(&self, cause: KnnFailure) {
        self.knn_failed_searches[cause as usize].inc();
    }

    /// One segment's corrupt-vector-index self-heal.
    pub(crate) fn record_knn_self_heal(&self, outcome: KnnSelfHeal) {
        self.knn_self_heals[outcome as usize].inc();
    }

    pub(crate) fn record_queue_shed(&self) {
        self.queue_rejections.inc();
    }

    pub(crate) fn record_memory_wait_shed(&self) {
        self.memory_wait_rejections.inc();
    }

    pub(crate) fn record_indexed(&self, documents: u64) {
        self.index_documents.inc_by(documents);
    }

    pub(crate) fn record_flush(&self) {
        self.flushes.inc();
    }

    /// This writer lost a namespace's writer lease and fenced it (#254).
    pub(crate) fn record_writer_fenced(&self) {
        self.writer_fenced.inc();
    }

    /// `kosha_writer_fenced_total` so far.
    #[cfg(test)]
    pub(crate) fn writer_fenced_count(&self) -> u64 {
        self.writer_fenced.get()
    }

    pub(crate) fn record_hydrations(&self, source: HydrationSource, files: u64) {
        if files > 0 {
            self.hydrations[source as usize].inc_by(files);
        }
    }

    /// Deletion bitmaps one load took from the namespace's deletion
    /// snapshot and read from their own objects (#858).
    pub(crate) fn record_deletion_vectors(&self, from_snapshot: usize, read: usize) {
        self.deletion_vectors_loaded[0].inc_by(from_snapshot as u64);
        self.deletion_vectors_loaded[1].inc_by(read as u64);
    }

    /// A namespace's deletes were loaded after boot (#858).
    pub(crate) fn record_namespace_load(&self) {
        self.namespace_loads.inc();
    }

    /// `(from snapshot, read on their own, namespace loads)` so far.
    #[cfg(test)]
    pub(crate) fn deletion_load_counts(&self) -> (u64, u64, u64) {
        (
            self.deletion_vectors_loaded[0].get(),
            self.deletion_vectors_loaded[1].get(),
            self.namespace_loads.get(),
        )
    }

    pub(crate) fn record_lease(&self, outcome: LeaseOutcome) {
        self.lease_outcomes[outcome as usize].inc();
    }

    /// Add a collector read at scrape time: the usage pipeline's and
    /// billing's families (`pipeline_metrics.rs`, #348/#349).
    pub(crate) fn register_collector(&mut self, collector: Box<dyn Collector>) {
        self.registry.register_collector(collector);
    }

    /// The registry in Prometheus text format (0.0.4), with `scrape` as
    /// the current value of every scrape-time series.
    pub(crate) fn render(&self, scrape: &Scrape) -> String {
        let _guard = self.render_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.scrape.store(scrape);
        let mut out = String::new();
        // Writing into a `String` cannot fail.
        let _ = prometheus_client::encoding::prometheus_text::encode(&mut out, &self.registry);
        out
    }
}

// ─── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::{BTreeMap, HashMap, HashSet};

    /// One parsed exposition sample.
    #[derive(Debug, Clone)]
    pub(crate) struct Sample {
        pub name: String,
        pub labels: BTreeMap<String, String>,
        pub value: f64,
    }

    /// A minimal Prometheus text-format (0.0.4) parser, strict enough to
    /// catch what `promtool check metrics` would: every sample belongs to a
    /// family announced by `# HELP` and `# TYPE` before it, no family is
    /// announced twice, label syntax is well formed and values parse.
    pub(crate) fn parse_exposition(text: &str) -> Result<Vec<Sample>, String> {
        let mut help: HashSet<String> = HashSet::new();
        let mut types: HashMap<String, String> = HashMap::new();
        let mut samples = Vec::new();
        for (n, line) in text.lines().enumerate() {
            let at = |msg: String| format!("line {}: {msg}: {line:?}", n + 1);
            if line.is_empty() {
                continue;
            }
            if let Some(rest) = line.strip_prefix("# HELP ") {
                let name = rest.split(' ').next().unwrap_or("");
                if !help.insert(name.to_string()) {
                    return Err(at(format!("duplicate HELP for {name}")));
                }
                continue;
            }
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let mut parts = rest.split(' ');
                let (name, kind) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
                if !["counter", "gauge", "histogram", "summary", "untyped"].contains(&kind) {
                    return Err(at(format!("unknown type {kind:?}")));
                }
                if !help.contains(name) {
                    return Err(at(format!("TYPE before HELP for {name}")));
                }
                if types.insert(name.to_string(), kind.to_string()).is_some() {
                    return Err(at(format!("duplicate TYPE for {name}")));
                }
                continue;
            }
            if line.starts_with('#') {
                continue;
            }
            let (series, value) = line.rsplit_once(' ').ok_or_else(|| at("no value".into()))?;
            let value: f64 = match value {
                "+Inf" => f64::INFINITY,
                "-Inf" => f64::NEG_INFINITY,
                v => v.parse().map_err(|_| at(format!("bad value {v:?}")))?,
            };
            let (name, labels) = match series.split_once('{') {
                None => (series.to_string(), BTreeMap::new()),
                Some((name, rest)) => {
                    let body = rest
                        .strip_suffix('}')
                        .ok_or_else(|| at("unterminated labels".into()))?;
                    let mut labels = BTreeMap::new();
                    for pair in body.split(',').filter(|p| !p.is_empty()) {
                        let (k, v) = pair
                            .split_once('=')
                            .ok_or_else(|| at(format!("bad label {pair:?}")))?;
                        let v = v
                            .strip_prefix('"')
                            .and_then(|v| v.strip_suffix('"'))
                            .ok_or_else(|| at(format!("unquoted label value {v:?}")))?;
                        labels.insert(k.to_string(), v.to_string());
                    }
                    (name.to_string(), labels)
                }
            };
            if !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
            {
                return Err(at(format!("bad metric name {name:?}")));
            }
            // The family a sample belongs to: itself, or for a histogram
            // its name without the `_bucket`/`_sum`/`_count` suffix.
            let family = ["_bucket", "_sum", "_count"]
                .iter()
                .find_map(|s| {
                    name.strip_suffix(s)
                        .filter(|base| types.get(*base).is_some_and(|t| t == "histogram"))
                })
                .unwrap_or(&name);
            if !types.contains_key(family) || !help.contains(family) {
                return Err(at(format!("sample {name} has no HELP/TYPE header")));
            }
            samples.push(Sample {
                name,
                labels,
                value,
            });
        }
        Ok(samples)
    }

    /// The value of the sample named `name` whose labels include `labels`.
    pub(crate) fn value(samples: &[Sample], name: &str, labels: &[(&str, &str)]) -> Option<f64> {
        samples
            .iter()
            .find(|s| {
                s.name == name
                    && labels
                        .iter()
                        .all(|(k, v)| s.labels.get(*k).map(String::as_str) == Some(*v))
            })
            .map(|s| s.value)
    }

    fn rendered(metrics: &Metrics) -> Vec<Sample> {
        let text = metrics.render(&Scrape {
            search_queue_depth: 3,
            nvme_cache_bytes: 4096,
            segment_cache_bytes: 1024,
            nvme_evictions: 7,
            segment_checksum_failures: 2,
            cache_tenants: vec![
                cache_sample("nvme", "acme", 4000, 5, 1, 4),
                cache_sample("nvme", "beta", 96, 1, 0, 3),
                cache_sample("result", "beta", 100, 2, 3, 1),
                cache_sample("corpus_stats", "acme", 0, 8, 2, 1),
                cache_sample("ceiling", "beta", 0, 4, 1, 0),
                cache_sample("posting_blob_presence", "acme", 0, 6, 2, 0),
                cache_sample("posting_blob_presence", "beta", 0, 3, 1, 0),
            ],
            object_cache: Some((123, 7)),
            decoded_caches: [
                kosha_segment::PostingsCacheStats {
                    hits: 11,
                    misses: 3,
                    evictions: 2,
                    bytes: 512,
                },
                kosha_segment::PostingsCacheStats {
                    hits: 6,
                    misses: 4,
                    evictions: 0,
                    bytes: 2048,
                },
            ],
            span_writes: crate::span_writes::SpanWriteStats {
                written: 9,
                dropped: 2,
                dropped_bytes: 4096,
                held_bytes: 1024,
                ..Default::default()
            },
            namespace_segments: vec![("t/a".into(), 3), ("t/b".into(), 7)],
            publication_lag: vec![("t/a".into(), 0.0), ("t/b".into(), 2.5)],
            memory: crate::memory::MemoryStats {
                allocated: 100,
                active: 200,
                allocator_resident: 300,
                retained: 400,
                process_resident: 500,
                process_resident_anon: 450,
            },
            flush_queue_depth: 2,
        });
        parse_exposition(&text).unwrap_or_else(|e| panic!("{e}\n{text}"))
    }

    fn cache_sample(
        cache: &'static str,
        tenant: &str,
        bytes: u64,
        hits: u64,
        misses: u64,
        evictions: u64,
    ) -> CacheTenantSample {
        CacheTenantSample {
            cache,
            stats: kosha_core::tenancy::TenantCacheStats {
                tenant: tenant.into(),
                bytes,
                hits,
                misses,
                evictions,
            },
        }
    }

    #[test]
    fn cache_figures_by_cache_and_gated_tenant_label() {
        // #342. Without tenant labels: one series per cache, summed over
        // tenants (NVMe/segment bytes and NVMe evictions from the caches'
        // own totals).
        let samples = rendered(&Metrics::default());
        let get = |samples: &[Sample], name: &str, labels: &[(&str, &str)]| {
            value(samples, name, labels).unwrap_or_else(|| panic!("{name} {labels:?}"))
        };
        assert_eq!(
            get(&samples, "kosha_cache_hits_total", &[("cache", "nvme")]),
            6.0
        );
        assert_eq!(
            get(&samples, "kosha_cache_misses_total", &[("cache", "nvme")]),
            1.0
        );
        assert_eq!(
            get(&samples, "kosha_cache_hits_total", &[("cache", "segment")]),
            0.0
        );
        assert_eq!(
            get(&samples, "kosha_cache_bytes", &[("cache", "result")]),
            100.0
        );
        assert_eq!(
            get(
                &samples,
                "kosha_cache_evictions_total",
                &[("cache", "result")]
            ),
            1.0
        );
        assert_eq!(
            get(
                &samples,
                "kosha_cache_evictions_total",
                &[("cache", "nvme")]
            ),
            7.0
        );
        assert!(samples.iter().all(|s| !s.labels.contains_key("tenant")));
        // The entry-bounded manifest caches report traffic, not bytes.
        assert_eq!(
            get(
                &samples,
                "kosha_cache_hits_total",
                &[("cache", "corpus_stats")]
            ),
            8.0
        );
        assert_eq!(
            get(
                &samples,
                "kosha_cache_evictions_total",
                &[("cache", "corpus_stats")]
            ),
            1.0
        );
        assert_eq!(
            get(
                &samples,
                "kosha_cache_misses_total",
                &[("cache", "ceiling")]
            ),
            1.0
        );
        assert!(value(&samples, "kosha_cache_bytes", &[("cache", "ceiling")]).is_none());
        // #197: the decoded-postings caches, process-wide.
        let postings = [("cache", "postings")];
        assert_eq!(get(&samples, "kosha_cache_hits_total", &postings), 11.0);
        assert_eq!(get(&samples, "kosha_cache_misses_total", &postings), 3.0);
        assert_eq!(get(&samples, "kosha_cache_evictions_total", &postings), 2.0);
        assert_eq!(get(&samples, "kosha_object_cache_live_bytes", &[]), 123.0);
        assert_eq!(get(&samples, "kosha_object_cache_bypasses_total", &[]), 7.0);
        assert_eq!(get(&samples, "kosha_cache_bytes", &postings), 512.0);
        let vectors = [("cache", "vector_postings")];
        assert_eq!(get(&samples, "kosha_cache_hits_total", &vectors), 6.0);
        assert_eq!(get(&samples, "kosha_cache_misses_total", &vectors), 4.0);
        assert_eq!(get(&samples, "kosha_cache_bytes", &vectors), 2048.0);
        let presence = [("cache", "posting_blob_presence")];
        assert_eq!(get(&samples, "kosha_cache_hits_total", &presence), 9.0);
        assert_eq!(get(&samples, "kosha_cache_misses_total", &presence), 3.0);
        assert!(value(&samples, "kosha_cache_bytes", &presence).is_none());
        assert!(value(&samples, "kosha_cache_evictions_total", &presence).is_none());

        let labelled = Metrics::new(MetricsConfig {
            tenant_labels: true,
            ..MetricsConfig::default()
        });
        let samples = rendered(&labelled);
        let acme = [("cache", "nvme"), ("tenant", "acme")];
        assert_eq!(get(&samples, "kosha_cache_bytes", &acme), 4000.0);
        assert_eq!(get(&samples, "kosha_cache_hits_total", &acme), 5.0);
        assert_eq!(get(&samples, "kosha_cache_misses_total", &acme), 1.0);
        assert_eq!(get(&samples, "kosha_cache_evictions_total", &acme), 4.0);
        let beta = [("cache", "result"), ("tenant", "beta")];
        assert_eq!(get(&samples, "kosha_cache_misses_total", &beta), 3.0);
        let presence = [("cache", "posting_blob_presence"), ("tenant", "beta")];
        assert_eq!(get(&samples, "kosha_cache_hits_total", &presence), 3.0);
        assert_eq!(get(&samples, "kosha_cache_misses_total", &presence), 1.0);
        assert!(samples
            .iter()
            .filter(|s| s.name.starts_with("kosha_cache_"))
            .filter(|s| !DECODED_CACHES.contains(&s.labels["cache"].as_str()))
            .all(|s| s.labels.contains_key("tenant")));
        assert_eq!(get(&samples, "kosha_cache_hits_total", &vectors), 6.0);
        assert!(samples
            .iter()
            .filter(|s| s.labels.get("cache").map(String::as_str) == Some("postings"))
            .all(|s| !s.labels.contains_key("tenant")));
    }

    #[test]
    fn every_documented_metric_renders_with_headers() {
        let metrics = Metrics::default();
        metrics.record_search(SearchOutcome::Ok, 0.002, None);
        metrics.record_search_phases(1.0, 0.1, 0.7, 2);
        let samples = rendered(&metrics);
        let names: HashSet<&str> = samples.iter().map(|s| s.name.as_str()).collect();
        for name in [
            "kosha_search_requests_total",
            "kosha_search_duration_seconds_bucket",
            "kosha_search_duration_seconds_sum",
            "kosha_search_duration_seconds_count",
            "kosha_search_phase_seconds_bucket",
            "kosha_search_queue_depth",
            "kosha_search_queue_rejections_total",
            "kosha_search_memory_wait_rejections_total",
            "kosha_index_documents_total",
            "kosha_flush_total",
            "kosha_writer_fenced_total",
            "kosha_cache_bytes",
            "kosha_cache_evictions_total",
            "kosha_hydrations_total",
            "kosha_hydration_lease_outcome_total",
            "kosha_knn_degraded_segments_total",
            "kosha_search_segments_considered_by_topk_total",
            "kosha_search_segments_scored_by_topk_total",
            "kosha_search_segments_skipped_by_topk_total",
            "kosha_search_segments_without_terms_by_topk_total",
            "kosha_search_topk_ceiling_opens_total",
            "kosha_search_segments_skipped_unhydrated_total",
            "kosha_search_scoring_files_not_fetched_total",
            "kosha_knn_failed_searches_total",
            "kosha_knn_self_heals_total",
            "kosha_segment_checksum_failures_total",
            "kosha_span_writes_total",
            "kosha_span_writes_dropped_bytes_total",
            "kosha_span_write_queue_bytes",
            "kosha_span_held_bytes",
            "kosha_tenant_rejections_total",
            "kosha_process_resident_bytes",
            "kosha_process_resident_anon_bytes",
            "kosha_doc_ids_mapped_bytes",
            "kosha_doc_ids_evicted_mapped_bytes",
            "kosha_allocator_bytes",
        ] {
            assert!(names.contains(name), "{name} missing from {names:?}");
        }
        // Every name the exposition uses is listed in docs/metrics.md.
        let doc = include_str!("../../../docs/metrics.md");
        for s in &samples {
            let family = ["_bucket", "_sum", "_count"]
                .iter()
                .find_map(|x| s.name.strip_suffix(x))
                .unwrap_or(&s.name);
            assert!(doc.contains(family), "{family} is not in docs/metrics.md");
        }
        assert_eq!(value(&samples, "kosha_search_queue_depth", &[]), Some(3.0));
        assert_eq!(
            value(
                &samples,
                "kosha_span_writes_total",
                &[("outcome", "dropped")]
            ),
            Some(2.0)
        );
        assert_eq!(
            value(&samples, "kosha_span_writes_dropped_bytes_total", &[]),
            Some(4096.0)
        );
        assert_eq!(value(&samples, "kosha_span_held_bytes", &[]), Some(1024.0));
        assert_eq!(
            value(&samples, "kosha_process_resident_bytes", &[]),
            Some(500.0)
        );
        assert_eq!(
            value(&samples, "kosha_process_resident_anon_bytes", &[]),
            Some(450.0)
        );
        for (state, expected) in [
            ("allocated", 100.0),
            ("active", 200.0),
            ("resident", 300.0),
            ("retained", 400.0),
        ] {
            assert_eq!(
                value(&samples, "kosha_allocator_bytes", &[("state", state)]),
                Some(expected),
                "{state}"
            );
        }
        assert_eq!(
            value(&samples, "kosha_cache_bytes", &[("cache", "nvme")]),
            Some(4096.0)
        );
        assert_eq!(
            value(&samples, "kosha_cache_bytes", &[("cache", "segment")]),
            Some(1024.0)
        );
        assert_eq!(
            value(
                &samples,
                "kosha_cache_evictions_total",
                &[("cache", "nvme")]
            ),
            Some(7.0)
        );
        assert_eq!(
            value(&samples, "kosha_knn_degraded_segments_total", &[]),
            Some(2.0)
        );
        // Every fixed label value is exported from the start, at zero.
        for outcome in ["ok", "rejected", "timeout", "error"] {
            assert!(value(
                &samples,
                "kosha_search_requests_total",
                &[("outcome", outcome)]
            )
            .is_some());
        }
        for phase in ["queue", "hydrate", "score"] {
            assert!(value(
                &samples,
                "kosha_search_phase_seconds_count",
                &[("phase", phase)]
            )
            .is_some());
        }
    }

    #[test]
    fn histogram_has_every_bucket_and_inf() {
        let metrics = Metrics::default();
        for secs in [0.0001, 0.0007, 0.3, 400.0] {
            metrics.record_search(SearchOutcome::Ok, secs, None);
        }
        let samples = rendered(&metrics);
        let buckets: Vec<&Sample> = samples
            .iter()
            .filter(|s| s.name == "kosha_search_duration_seconds_bucket")
            .collect();
        assert_eq!(buckets.len(), LATENCY_BUCKETS.len() + 1);
        assert_eq!(buckets.last().unwrap().labels["le"], "+Inf");
        // Cumulative and non-decreasing, ending at `_count`.
        let counts: Vec<f64> = buckets.iter().map(|s| s.value).collect();
        assert!(counts.windows(2).all(|w| w[0] <= w[1]), "{counts:?}");
        assert_eq!(counts[0], 1.0, "0.1 ms lands in le=0.0005");
        assert_eq!(counts[1], 2.0, "0.7 ms lands in le=0.001");
        assert_eq!(*counts.last().unwrap(), 4.0);
        assert_eq!(
            value(&samples, "kosha_search_duration_seconds_count", &[]),
            Some(4.0)
        );
        let sum = value(&samples, "kosha_search_duration_seconds_sum", &[]).unwrap();
        assert!((sum - 400.3008).abs() < 1e-6, "{sum}");
        // The `le` values are exactly the documented buckets.
        for (s, bound) in buckets.iter().zip(LATENCY_BUCKETS) {
            assert_eq!(s.labels["le"].parse::<f64>().unwrap(), bound);
        }
    }

    #[test]
    fn scrape_counters_never_go_backwards() {
        let metrics = Metrics::default();
        let mut scrape = Scrape {
            nvme_evictions: 10,
            ..Scrape::default()
        };
        metrics.render(&scrape);
        scrape.nvme_evictions = 4;
        let samples = parse_exposition(&metrics.render(&scrape)).unwrap();
        assert_eq!(
            value(
                &samples,
                "kosha_cache_evictions_total",
                &[("cache", "nvme")]
            ),
            Some(10.0)
        );
    }

    #[test]
    fn namespace_labels_apply_to_search_requests_only() {
        let metrics = Metrics::new(MetricsConfig {
            namespace_labels: true,
            ..MetricsConfig::default()
        });
        metrics.record_search(SearchOutcome::Ok, 0.01, Some("t/a"));
        metrics.record_search(SearchOutcome::Error, 0.01, Some("t/b"));
        let samples = rendered(&metrics);
        assert_eq!(
            value(
                &samples,
                "kosha_search_requests_total",
                &[("namespace", "t/a"), ("outcome", "ok")]
            ),
            Some(1.0)
        );
        assert!(samples
            .iter()
            .filter(|s| s.name.starts_with("kosha_search_requests"))
            .all(|s| s.labels.contains_key("namespace")));
        assert!(samples
            .iter()
            .filter(|s| !s.name.starts_with("kosha_search_requests")
                && s.name != "kosha_namespace_segments"
                && s.name != "kosha_namespace_publication_lag_seconds")
            .all(|s| !s.labels.contains_key("namespace")));
        assert_eq!(
            value(
                &samples,
                "kosha_namespace_segments",
                &[("namespace", "t/b")]
            ),
            Some(7.0)
        );
        assert_eq!(
            value(
                &samples,
                "kosha_namespace_publication_lag_seconds",
                &[("namespace", "t/b")]
            ),
            Some(2.5)
        );
    }

    #[test]
    fn segment_gauges_sum_and_max_without_namespace_labels() {
        let samples = rendered(&Metrics::default());
        assert_eq!(value(&samples, "kosha_segments", &[]), Some(10.0));
        assert_eq!(
            value(&samples, "kosha_namespace_segments_max", &[]),
            Some(7.0)
        );
        assert!(samples.iter().all(|s| s.name != "kosha_namespace_segments"));
        assert_eq!(
            value(&samples, "kosha_publication_lag_seconds_max", &[]),
            Some(2.5)
        );
        assert!(samples
            .iter()
            .all(|s| s.name != "kosha_namespace_publication_lag_seconds"));
    }

    #[test]
    fn tenant_rejections_by_reason_and_gated_tenant_label() {
        use crate::tenant_limits::RejectReason;
        let metrics = Metrics::default();
        metrics.record_tenant_rejection(RejectReason::TenantQps, "acme");
        let samples = rendered(&metrics);
        // Every reason is exported from the start; no tenant label.
        for reason in RejectReason::ALL {
            assert!(value(
                &samples,
                "kosha_tenant_rejections_total",
                &[("reason", reason.as_str())]
            )
            .is_some());
        }
        assert_eq!(
            value(
                &samples,
                "kosha_tenant_rejections_total",
                &[("reason", "tenant_qps_exceeded")]
            ),
            Some(1.0)
        );
        assert!(samples.iter().all(|s| !s.labels.contains_key("tenant")));

        let labelled = Metrics::new(MetricsConfig {
            tenant_labels: true,
            ..MetricsConfig::default()
        });
        labelled.record_tenant_rejection(RejectReason::DocQuota, "acme");
        let samples = rendered(&labelled);
        assert_eq!(
            value(
                &samples,
                "kosha_tenant_rejections_total",
                &[("reason", "doc_quota_exceeded"), ("tenant", "acme")]
            ),
            Some(1.0)
        );
        assert!(samples
            .iter()
            .filter(|s| s.name.starts_with("kosha_tenant_rejections"))
            .all(|s| s.labels.contains_key("tenant")));
    }

    #[test]
    fn outcome_classification() {
        let ok = "HTTP/1.1 200 OK\r\n\r\n{}";
        let shed = "HTTP/1.1 429 Too Many Requests\r\n\r\n{}";
        let bad = "HTTP/1.1 400 Bad Request\r\n\r\n{}";
        let failed = "HTTP/1.1 503 Service Unavailable\r\n\r\n{}";
        assert_eq!(SearchOutcome::classify(ok, None), SearchOutcome::Ok);
        assert_eq!(SearchOutcome::classify(shed, None), SearchOutcome::Rejected);
        assert_eq!(
            SearchOutcome::classify(shed, Some(QueueShed::Full)),
            SearchOutcome::Rejected
        );
        assert_eq!(
            SearchOutcome::classify(shed, Some(QueueShed::TenantFull)),
            SearchOutcome::Rejected
        );
        assert_eq!(
            SearchOutcome::classify(shed, Some(QueueShed::Timeout)),
            SearchOutcome::Timeout
        );
        assert_eq!(SearchOutcome::classify(bad, None), SearchOutcome::Error);
        assert_eq!(SearchOutcome::classify(failed, None), SearchOutcome::Error);
    }

    #[test]
    fn config_parsing() {
        let c = MetricsConfig::parse(None, None, None);
        assert_eq!(c.exposure, Exposure::Open);
        assert!(!c.namespace_labels);
        assert_eq!(
            MetricsConfig::parse(Some("off"), Some("admin"), None).exposure,
            Exposure::Off
        );
        assert_eq!(
            MetricsConfig::parse(Some("on"), Some("admin"), None).exposure,
            Exposure::Admin
        );
        assert_eq!(
            MetricsConfig::parse(None, Some("bogus"), None).exposure,
            Exposure::Admin,
            "an unknown auth mode fails closed"
        );
        assert!(MetricsConfig::parse(None, None, Some("on")).namespace_labels);
    }

    /// `PROMTOOL_METRICS_DUMP=<path>`: write a sample exposition for CI's
    /// `promtool check metrics` step. A no-op otherwise.
    #[test]
    fn dump_exposition_for_promtool() {
        let Ok(path) = std::env::var("PROMTOOL_METRICS_DUMP") else {
            return;
        };
        let metrics = Metrics::default();
        metrics.record_search(SearchOutcome::Ok, 0.004, None);
        metrics.record_search_phases(2.0, 0.0, 1.5, 1);
        metrics.record_hydrations(HydrationSource::S3, 3);
        metrics.record_lease(LeaseOutcome::Won);
        std::fs::write(path, metrics.render(&Scrape::default())).unwrap();
    }
}
