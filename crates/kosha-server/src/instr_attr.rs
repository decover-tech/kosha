//! Attribution instrumentation (perf/latency-instrumentation only; never PR'd
//! to main). Lets a main-vs-perf test attribute every latency, recall and
//! write-amplification difference to a mechanism by reading `/metrics` and
//! the trace log:
//!
//! - per-search stage histograms by search kind
//!   (`kosha_instr_query_stage_seconds{kind,stage}`),
//! - the per-segment paths of filter-only / count searches, key prunes by
//!   source, global kNN rescore outcome, kNN widening, bytes fetched by what
//!   and how,
//! - feature counters from the other crates (vector build path and reason,
//!   G1 doc-index parses by backing, per-namespace write amplification),
//!   and process page faults,
//! - `KOSHA_QUERY_TRACE_MS`: one `instr: event=query_trace {json}` line per
//!   search at least that slow (unset = off; `0` = every search),
//! - an `instr` object inside the `"explain": true` plan.
//!
//! Recording is relaxed atomic adds and fixed-bucket histograms on the
//! request thread after the search answered; the trace line is formatted
//! only when `KOSHA_QUERY_TRACE_MS` is set and the search crossed it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::LazyLock;

use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeMetric};
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::metrics::gauge::ConstGauge;
use prometheus_client::metrics::MetricType;

use crate::instr_obs::SearchKind;
use crate::metrics::AtomicHistogram;

/// Search kinds (instr_obs's six, plus `other` for an unclassified search).
const KINDS: [&str; 7] = [
    "keyword",
    "filter_only",
    "knn",
    "hybrid",
    "id_page",
    "get",
    "other",
];

/// Stages, in `kosha_instr_query_stage_seconds{stage}` order. `wall` and the
/// view/queue/admit/pool/hydrate/bm25_stats/knn_plan/score/materialize/
/// knn_rescore stages are wall-clock and disjoint (hybrid plan and stats
/// overlap); the `segment_*` / `filter_eval` / `lexical` / `knn` stages are
/// summed over scoring threads (inside `score`); the `hydrate_*` stages are
/// the request thread's share of `hydrate` (see [`HydrateSplit`]).
pub(crate) const STAGES: [&str; 22] = [
    "wall",
    "view",
    "publication_wait",
    "queue",
    "query_pool_wait",
    "admit",
    "hydrate",
    "bm25_stats",
    "knn_plan",
    "score",
    "materialize",
    "knn_rescore",
    // summed over scoring threads
    "segment_open_cold",
    "segment_open_cached",
    "segment_cache_lookup",
    "filter_eval",
    "lexical",
    "knn",
    // inside `hydrate`, on the request thread (disjoint; the rest of
    // `hydrate` is local checks and bookkeeping)
    "hydrate_s3",
    "hydrate_wait",
    "hydrate_cache_lock",
    "hydrate_evict",
];

static STAGE_HIST: LazyLock<Vec<AtomicHistogram>> = LazyLock::new(|| {
    (0..KINDS.len() * STAGES.len())
        .map(|_| AtomicHistogram::default())
        .collect()
});

static SEGMENT_PATHS: [AtomicU64; 8] = [const { AtomicU64::new(0) }; 8];
/// `[manifest_key_bounds (G3 layout), footer_stats]`.
static KEY_PRUNES: [AtomicU64; 2] = [const { AtomicU64::new(0) }; 2];
static RESCORE: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];
static LAZY_LOADS: AtomicU64 = AtomicU64::new(0);
/// `[what][how]`: what = hydrate, postings, vectors, page; how = ranged,
/// whole. Bytes and GETs (whole = files).
const FETCH_WHAT: [&str; 4] = ["hydrate", "postings", "vectors", "page"];
const FETCH_HOW: [&str; 2] = ["ranged", "whole"];
static FETCH_BYTES: [[AtomicU64; 2]; 4] = [const { [const { AtomicU64::new(0) }; 2] }; 4];
static FETCH_GETS: [[AtomicU64; 2]; 4] = [const { [const { AtomicU64::new(0) }; 2] }; 4];
/// Searches fully warm (no S3 byte) vs not, by kind.
static WARM: [[AtomicU64; 2]; 7] = [const { [const { AtomicU64::new(0) }; 2] }; 7];
static TRACED: AtomicU64 = AtomicU64::new(0);

/// What a search fetched, from the server's `HydrationOutcome`.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct QueryFetch {
    /// Whole files hydrated before scoring (scaffolding, postings shards).
    pub hydrate_files: u64,
    pub hydrate_bytes: u64,
    pub postings: [u64; 4],
    pub vectors: [u64; 4],
    pub page: [u64; 4],
    pub s3_rounds: u64,
    pub s3_bytes: u64,
}

impl QueryFetch {
    /// `[ranged_gets, ranged_bytes, whole_files, whole_bytes]`.
    pub(crate) fn split(
        ranged_gets: u64,
        ranged_bytes: u64,
        whole_files: u64,
        whole_bytes: u64,
    ) -> [u64; 4] {
        [ranged_gets, ranged_bytes, whole_files, whole_bytes]
    }
}

// ─── hydrate split (request thread) ─────────────────────────────────────────

thread_local! {
    /// Nanoseconds this thread spent inside S3 calls (outermost only).
    static S3_NS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static S3_DEPTH: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    /// Nanoseconds this thread waited on another request's fetch of the
    /// same segments (single flight) or for a hydration slot.
    static WAIT_NS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Times one S3 storage call on this thread; nested calls (a listing that
/// calls another) count once, in the outermost.
pub(crate) struct S3Timer(Option<std::time::Instant>);

impl S3Timer {
    pub(crate) fn start() -> Self {
        let outermost = S3_DEPTH.with(|d| {
            let n = d.get();
            d.set(n + 1);
            n == 0
        });
        Self(outermost.then(std::time::Instant::now))
    }
}

impl Drop for S3Timer {
    fn drop(&mut self) {
        S3_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
        if let Some(t) = self.0 {
            let ns = t.elapsed().as_nanos() as u64;
            S3_NS.with(|c| c.set(c.get().wrapping_add(ns)));
        }
    }
}

/// A hydration on this thread waited `d` behind another request's fetch of
/// the same segments, or for a slot of `KOSHA_MAX_CONCURRENT_HYDRATIONS`.
pub(crate) fn add_hydrate_wait(d: std::time::Duration) {
    let ns = d.as_nanos() as u64;
    WAIT_NS.with(|c| c.set(c.get().wrapping_add(ns)));
}

/// What a search's `hydrate` stage spent, on its own thread: S3 calls
/// (GET / list wall time, the per-request byte-budget wait inside them
/// included), waits on another request's in-flight fetch of the same
/// segments (a warmer's or another search's) and on a hydration slot, the
/// disk cache's contended locks (pins, accounting, LRU), and disk-cache
/// eviction passes run inline. Disjoint; `hydrate` minus their sum is local
/// existence checks and bookkeeping.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct HydrateSplit {
    pub s3_ms: f64,
    pub wait_ms: f64,
    pub cache_lock_ms: f64,
    pub evict_ms: f64,
}

/// This thread's clocks at the start of a search's `hydrate` stage.
pub(crate) struct HydrateClock([u64; 4]);

impl HydrateClock {
    fn now() -> [u64; 4] {
        let (lock, evict) = kosha_cache::instr::thread_clock();
        [
            S3_NS.with(|c| c.get()),
            WAIT_NS.with(|c| c.get()),
            lock,
            evict,
        ]
    }

    pub(crate) fn start() -> Self {
        Self(Self::now())
    }

    pub(crate) fn finish(&self) -> HydrateSplit {
        let now = Self::now();
        let ms = |i: usize| now[i].wrapping_sub(self.0[i]) as f64 / 1e6;
        HydrateSplit {
            s3_ms: ms(0),
            wait_ms: ms(1),
            cache_lock_ms: ms(2),
            evict_ms: ms(3),
        }
    }
}

/// One answered (or shed after scoring) search.
pub(crate) struct QueryRecord<'a> {
    pub ns: &'a str,
    pub view_ms: f64,
    pub publication_wait_ms: f64,
    pub hydrate_ms: f64,
    pub queue_ms: f64,
    pub phases: &'a kosha_query::SearchPhaseStats,
    pub total_hits: usize,
    pub wall_ms: f64,
    pub total_ms: f64,
    pub fetch: QueryFetch,
    pub hydrate_split: HydrateSplit,
}

/// `KOSHA_QUERY_TRACE_MS`: unset (default) = no trace line; a number = log
/// searches whose wall or phase sum is at least that many ms.
fn trace_ms() -> Option<f64> {
    static MS: std::sync::OnceLock<Option<f64>> = std::sync::OnceLock::new();
    *MS.get_or_init(|| {
        std::env::var("KOSHA_QUERY_TRACE_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(|v| v as f64)
    })
}

fn kind_index(kind: Option<SearchKind>) -> usize {
    kind.map_or(KINDS.len() - 1, |k| k as usize)
}

/// Record one search: stage histograms, path and fetch counters, and the
/// trace line when `KOSHA_QUERY_TRACE_MS` is crossed.
pub(crate) fn record_query(r: &QueryRecord<'_>) {
    let kind = crate::instr_obs::current_search_kind();
    let k = kind_index(kind);
    let p = r.phases;
    let i = &p.instr;
    let stages = stage_values(r);
    let row = &STAGE_HIST[k * STAGES.len()..(k + 1) * STAGES.len()];
    for (h, ms) in row.iter().zip(stages) {
        h.observe_ms(ms);
    }
    for (c, n) in SEGMENT_PATHS.iter().zip(i.segment_paths) {
        if n > 0 {
            c.fetch_add(n as u64, Ordering::Relaxed);
        }
    }
    let footer = i.pruned_by_footer_stats.min(p.segments_pruned_by_key);
    if p.segments_pruned_by_key > footer {
        KEY_PRUNES[0].fetch_add(
            (p.segments_pruned_by_key - footer) as u64,
            Ordering::Relaxed,
        );
    }
    if footer > 0 {
        KEY_PRUNES[1].fetch_add(footer as u64, Ordering::Relaxed);
    }
    if let Some(o) = i.knn_global_rescore {
        RESCORE[o].fetch_add(1, Ordering::Relaxed);
    }
    if i.lazy_loads > 0 {
        LAZY_LOADS.fetch_add(i.lazy_loads as u64, Ordering::Relaxed);
    }
    let f = &r.fetch;
    let add = |what: usize, s: [u64; 4]| {
        for (how, (gets, bytes)) in [(s[0], s[1]), (s[2], s[3])].into_iter().enumerate() {
            if gets > 0 {
                FETCH_GETS[what][how].fetch_add(gets, Ordering::Relaxed);
            }
            if bytes > 0 {
                FETCH_BYTES[what][how].fetch_add(bytes, Ordering::Relaxed);
            }
        }
    };
    add(0, [0, 0, f.hydrate_files, f.hydrate_bytes]);
    add(1, f.postings);
    add(2, f.vectors);
    add(3, f.page);
    WARM[k][usize::from(f.s3_bytes > 0)].fetch_add(1, Ordering::Relaxed);
    if let Some(ms) = trace_ms() {
        if r.total_ms.max(r.wall_ms) >= ms {
            TRACED.fetch_add(1, Ordering::Relaxed);
            println!(
                "instr: event=query_trace {}",
                trace_json(r, KINDS[k], &stages)
            );
        }
    }
}

fn stage_values(r: &QueryRecord<'_>) -> [f64; 22] {
    let p = r.phases;
    let i = &p.instr;
    [
        r.wall_ms,
        r.view_ms,
        r.publication_wait_ms,
        r.queue_ms,
        p.query_pool_wait_ms,
        p.admit_wall_ms,
        r.hydrate_ms,
        p.bm25_stats_ms,
        p.knn_plan_ms,
        p.score_wall_ms,
        p.materialize_wall_ms,
        p.knn_rescore_ms,
        p.open_total_ms,
        i.cached_open_ms,
        i.cache_lookup_ms,
        i.filter_eval_ms,
        i.lexical_ms,
        i.knn_ms,
        r.hydrate_split.s3_ms,
        r.hydrate_split.wait_ms,
        r.hydrate_split.cache_lock_ms,
        r.hydrate_split.evict_ms,
    ]
}

/// The `instr` object of an `"explain": true` plan: the searcher-side
/// stages and counts (server-side stages are on the trace line).
pub(crate) fn plan_json(p: &kosha_query::SearchPhaseStats) -> serde_json::Value {
    let i = &p.instr;
    let paths: serde_json::Map<String, serde_json::Value> = kosha_query::instr::SEGMENT_PATHS
        .iter()
        .zip(i.segment_paths)
        .filter(|(_, n)| *n > 0)
        .map(|(k, n)| ((*k).to_string(), serde_json::json!(n)))
        .collect();
    serde_json::json!({
        "admit_ms": p.admit_wall_ms,
        "query_pool_wait_ms": p.query_pool_wait_ms,
        "bm25_stats_ms": p.bm25_stats_ms,
        "knn_plan_ms": p.knn_plan_ms,
        "score_ms": p.score_wall_ms,
        "materialize_ms": p.materialize_wall_ms,
        "knn_rescore_ms": p.knn_rescore_ms,
        "segment_open_cold_ms": p.open_total_ms,
        "segment_open_cached_ms": i.cached_open_ms,
        "segment_cache_lookup_ms": i.cache_lookup_ms,
        "filter_eval_ms": i.filter_eval_ms,
        "lexical_ms": i.lexical_ms,
        "knn_ms": i.knn_ms,
        "opens_cold": p.open_cold,
        "opens_cached": p.open_cached,
        "lazy_loads": i.lazy_loads,
        "segment_paths": paths,
        "pruned_by_time": p.segments_pruned_by_time,
        "pruned_by_manifest_key": p.segments_pruned_by_key.saturating_sub(i.pruned_by_footer_stats),
        "pruned_by_footer_stats": i.pruned_by_footer_stats.min(p.segments_pruned_by_key),
        "pruned_by_bloom": p.segments_pruned_by_bloom,
        "pruned_knn": p.knn_segments_pruned,
        "skipped_topk": p.wand_segments_skipped,
        "skipped_unopened": p.wand_segments_skipped_unopened,
        "no_filter_match": p.segments_opened_no_filter_match,
        "knn_global_rescore": i
            .knn_global_rescore
            .map(|o| kosha_query::instr::KNN_GLOBAL_RESCORE_OUTCOMES[o]),
    })
}

fn trace_json(r: &QueryRecord<'_>, kind: &str, stages: &[f64; 22]) -> String {
    let p = r.phases;
    let stage_map: serde_json::Map<String, serde_json::Value> = STAGES
        .iter()
        .zip(stages)
        .map(|(k, v)| {
            (
                format!("{k}_ms"),
                serde_json::json!((v * 1000.0).round() / 1000.0),
            )
        })
        .collect();
    let f = &r.fetch;
    let mut v = serde_json::json!({
        "ns": r.ns,
        "kind": kind,
        "request_id": crate::api_error::log_rid().trim_start_matches(" rid=").to_string(),
        "hits": r.total_hits,
        "total_ms": r.total_ms,
        "stages": stage_map,
        "searcher": plan_json(p),
        "fetch": {
            "hydrate_files": f.hydrate_files,
            "hydrate_bytes": f.hydrate_bytes,
            "postings": f.postings,
            "vectors": f.vectors,
            "page": f.page,
            "s3_rounds": f.s3_rounds,
            "s3_bytes": f.s3_bytes,
        },
        "knn": {
            "mode": p.knn_mode.map(|m| m.as_str()),
            "segments_probed": p.knn_segments_probed,
            "postings_probed": p.knn_postings_probed,
            "vectors_scored": p.knn_vectors_scored,
            "exact_vectors": p.knn_exact_vectors,
            "filtered_candidates": p.knn_filtered_candidates,
            "rescore_candidates": p.knn_rescore_candidates,
            "rescored": p.knn_rescored,
        },
        "wand": {
            "docs_scored": p.wand_docs_scored,
            "segments_considered": p.wand_segments_considered,
            "segments_scored": p.wand_segments_scored,
            "ceiling_opens": p.wand_ceiling_opens,
        },
    });
    if let Some(o) = v.as_object_mut() {
        o.insert(
            "memory".into(),
            serde_json::json!({
                "rss": crate::memory::stats().process_resident,
                "allocated": crate::memory::stats().allocated,
            }),
        );
    }
    v.to_string()
}

// ─── disk (nvme) cache by caller, kind and purpose ──────────────────────────

static NVME: std::sync::Mutex<Option<kosha_cache::instr::CacheInstrSnapshot>> =
    std::sync::Mutex::new(None);

/// The disk cache's instr figures, read at scrape time (`handle_metrics`).
pub(crate) fn set_nvme(snapshot: kosha_cache::instr::CacheInstrSnapshot) {
    *NVME.lock().unwrap_or_else(|e| e.into_inner()) = Some(snapshot);
}

/// Admission purpose slot names: 0 = untagged, then the S3 purposes.
fn purpose_slot_name(slot: usize) -> Option<&'static str> {
    match slot {
        0 => Some("untagged"),
        s => crate::instr_obs::PURPOSES.get(s - 1).copied(),
    }
}

fn encode_nvme(
    e: &mut DescriptorEncoder,
    n: &kosha_cache::instr::CacheInstrSnapshot,
) -> std::fmt::Result {
    use kosha_cache::instr::{CALLERS, EVICTION_PATHS, FILE_KINDS};
    {
        let mut f = e.encode_descriptor(
            "kosha_instr_nvme_evictions",
            "instr: disk-cache (nvme) files or directories evicted, by path (pass = a budget \
             eviction pass chose it; explicit = removed by name), caller (the thread's tag: \
             search, warmer, evictor = background pass, writer, other) and file kind. Only \
             non-zero series. Sums to kosha_cache_evictions_total{cache=\"nvme\"}.",
            None,
            MetricType::Counter,
        )?;
        for (p, path) in EVICTION_PATHS.iter().enumerate() {
            for (c, caller) in CALLERS.iter().enumerate() {
                for (k, kind) in FILE_KINDS.iter().enumerate() {
                    let v = n.evictions[p][c][k];
                    if v > 0 {
                        ConstCounter::new(v).encode(f.encode_family(&[
                            ("path", *path),
                            ("caller", *caller),
                            ("kind", *kind),
                        ])?)?;
                    }
                }
            }
        }
    }
    {
        let mut f = e.encode_descriptor(
            "kosha_instr_nvme_resident_bytes",
            "instr: bytes the disk cache tracks now, by file kind.",
            None,
            MetricType::Gauge,
        )?;
        for (k, kind) in FILE_KINDS.iter().enumerate() {
            ConstGauge::new(n.resident[k] as i64).encode(f.encode_family(&[("kind", *kind)])?)?;
        }
    }
    {
        let mut f = e.encode_descriptor(
            "kosha_instr_nvme_admitted_bytes",
            "instr: bytes the disk cache counted in (new files and growth), by the S3 purpose \
             of the thread that reported them (untagged = none set).",
            None,
            MetricType::Counter,
        )?;
        for (slot, v) in n.admitted.iter().enumerate() {
            if let Some(name) = purpose_slot_name(slot) {
                ConstCounter::new(*v).encode(f.encode_family(&[("purpose", name)])?)?;
            }
        }
    }
    let by_caller =
        |e: &mut DescriptorEncoder, name: &str, help: &str, values: [f64; 5]| -> std::fmt::Result {
            let mut f = e.encode_descriptor(name, help, None, MetricType::Counter)?;
            for (caller, v) in CALLERS.iter().zip(values) {
                ConstCounter::new(v).encode(f.encode_family(&[("caller", *caller)])?)?;
            }
            Ok(())
        };
    by_caller(
        e,
        "kosha_instr_nvme_eviction_passes",
        "instr: disk-cache eviction passes that removed or forgot something, by the caller \
         whose thread ran them (evictor = the background loop; writer = a write releasing its \
         holds; search would be a search's own thread).",
        n.passes.map(|v| v as f64),
    )?;
    by_caller(
        e,
        "kosha_instr_nvme_eviction_pass_seconds",
        "instr: time in those passes, by caller.",
        n.pass_ns.map(|v| v as f64 / 1e9),
    )?;
    by_caller(
        e,
        "kosha_instr_nvme_lock_waits",
        "instr: contended disk-cache lock acquisitions (recency, pinned, tracked, policy \
         state, eviction log), by caller.",
        n.lock_waits.map(|(c, _)| c as f64),
    )?;
    by_caller(
        e,
        "kosha_instr_nvme_lock_wait_seconds",
        "instr: time waiting for those locks, by caller.",
        n.lock_waits.map(|(_, ns)| ns as f64 / 1e9),
    )?;
    Ok(())
}

// ─── page faults (/proc/self/stat) ──────────────────────────────────────────

/// `(minor, major)` page faults of this process since it started, from
/// `/proc/self/stat` (fields 10 and 12). `None` where there is no `/proc`
/// (macOS): the family is then not exported.
fn page_faults() -> Option<(u64, u64)> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    parse_stat_faults(&stat)
}

fn parse_stat_faults(stat: &str) -> Option<(u64, u64)> {
    // `comm` (field 2) is parenthesised and may hold spaces: split after it.
    let rest = &stat[stat.rfind(')')? + 1..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    // rest[0] is field 3 (state): minflt = field 10, majflt = field 12.
    Some((f.get(7)?.parse().ok()?, f.get(9)?.parse().ok()?))
}

// ─── exposition ─────────────────────────────────────────────────────────────

#[derive(Debug)]
pub(crate) struct AttrCollector;

fn counters2(
    e: &mut DescriptorEncoder,
    name: &str,
    help: &str,
    rows: &[(&[(&str, &str)], u64)],
) -> std::fmt::Result {
    let mut f = e.encode_descriptor(name, help, None, MetricType::Counter)?;
    for (labels, v) in rows {
        ConstCounter::new(*v).encode(f.encode_family(labels)?)?;
    }
    Ok(())
}

impl Collector for AttrCollector {
    fn encode(&self, mut e: DescriptorEncoder) -> std::fmt::Result {
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        {
            let mut f = e.encode_descriptor(
                "kosha_instr_query_stage_seconds",
                "instr: time per search stage, by search kind. Wall-clock stages (wall, view, \
                 queue, query_pool_wait, admit, hydrate, bm25_stats, knn_plan, score, \
                 materialize, knn_rescore) are disjoint; segment_open_*, segment_cache_lookup, \
                 filter_eval, lexical and knn are summed over scoring threads; hydrate_s3, \
                 hydrate_wait, hydrate_cache_lock and hydrate_evict are the request thread's \
                 share of hydrate.",
                None,
                MetricType::Histogram,
            )?;
            for (k, kind) in KINDS.iter().enumerate() {
                for (s, stage) in STAGES.iter().enumerate() {
                    let h = &STAGE_HIST[k * STAGES.len() + s];
                    h.encode(f.encode_family(&[("kind", *kind), ("stage", *stage)])?)?;
                }
            }
        }
        {
            let mut f = e.encode_descriptor(
                "kosha_instr_query_segment_paths",
                "instr: how segments answered filter-only and count searches, and how their \
                 filter set was resolved.",
                None,
                MetricType::Counter,
            )?;
            for (name, c) in kosha_query::instr::SEGMENT_PATHS.iter().zip(&SEGMENT_PATHS) {
                ConstCounter::new(load(c)).encode(f.encode_family(&[("path", *name)])?)?;
            }
        }
        counters2(
            &mut e,
            "kosha_instr_query_key_prunes",
            "instr: segments pruned on clustering-key bounds, by source: manifest key bounds \
             (G3 layout) or footer column stats.",
            &[
                (&[("source", "manifest_key_bounds")], load(&KEY_PRUNES[0])),
                (&[("source", "footer_stats")], load(&KEY_PRUNES[1])),
            ],
        )?;
        {
            let mut f = e.encode_descriptor(
                "kosha_instr_knn_global_rescore",
                "instr: kNN searches by what global rescoring (#381) did: taken, off, shape \
                 (not eligible), empty (nothing to decide).",
                None,
                MetricType::Counter,
            )?;
            for (name, c) in kosha_query::instr::KNN_GLOBAL_RESCORE_OUTCOMES
                .iter()
                .zip(&RESCORE)
            {
                ConstCounter::new(load(c)).encode(f.encode_family(&[("outcome", *name)])?)?;
            }
        }
        {
            let mut f = e.encode_descriptor(
                "kosha_instr_knn_widen",
                "instr: filtered kNN selectivity decisions (KOSHA_KNN_PRUNED_SELECTIVITY_MAX_WIDEN): \
                 off (max_widen <= 1), widened, not_widened.",
                None,
                MetricType::Counter,
            )?;
            for (name, v) in kosha_query::instr::knn_widen_counts() {
                ConstCounter::new(v).encode(f.encode_family(&[("outcome", name)])?)?;
            }
        }
        {
            let c = ConstCounter::new(load(&LAZY_LOADS));
            c.encode(e.encode_descriptor(
                "kosha_instr_query_lazy_loads",
                "instr: segment-cache hits by searches that loaded a part the open had skipped.",
                None,
                c.metric_type(),
            )?)?;
        }
        {
            let mut b = e.encode_descriptor(
                "kosha_instr_query_fetch_bytes",
                "instr: bytes searches fetched from object storage, by what (hydrate, postings, \
                 vectors, page) and how (ranged spans, whole files).",
                None,
                MetricType::Counter,
            )?;
            for (w, what) in FETCH_WHAT.iter().enumerate() {
                for (h, how) in FETCH_HOW.iter().enumerate() {
                    ConstCounter::new(load(&FETCH_BYTES[w][h]))
                        .encode(b.encode_family(&[("what", *what), ("how", *how)])?)?;
                }
            }
        }
        {
            let mut g = e.encode_descriptor(
                "kosha_instr_query_fetch_requests",
                "instr: ranged GETs / whole files searches fetched, by what and how.",
                None,
                MetricType::Counter,
            )?;
            for (w, what) in FETCH_WHAT.iter().enumerate() {
                for (h, how) in FETCH_HOW.iter().enumerate() {
                    ConstCounter::new(load(&FETCH_GETS[w][h]))
                        .encode(g.encode_family(&[("what", *what), ("how", *how)])?)?;
                }
            }
        }
        {
            let mut f = e.encode_descriptor(
                "kosha_instr_query_searches",
                "instr: searches by kind and whether they fetched anything from object \
                 storage (warm = 0 bytes).",
                None,
                MetricType::Counter,
            )?;
            for (k, kind) in KINDS.iter().enumerate() {
                for (s, state) in ["warm", "fetched"].iter().enumerate() {
                    ConstCounter::new(load(&WARM[k][s]))
                        .encode(f.encode_family(&[("kind", *kind), ("storage", *state)])?)?;
                }
            }
        }
        {
            let c = ConstCounter::new(load(&TRACED));
            c.encode(e.encode_descriptor(
                "kosha_instr_query_traces",
                "instr: query_trace lines written (KOSHA_QUERY_TRACE_MS).",
                None,
                c.metric_type(),
            )?)?;
        }
        {
            let mut f = e.encode_descriptor(
                "kosha_instr_vector_builds",
                "instr: vector column index builds by origin (flush, merge), path (centroids, \
                 lire, rebuild, scratch) and reason.",
                None,
                MetricType::Counter,
            )?;
            for (origin, path, reason, v) in kosha_segment::instr::vector_builds() {
                ConstCounter::new(v).encode(f.encode_family(&[
                    ("origin", origin),
                    ("path", path),
                    ("reason", reason),
                ])?)?;
            }
        }
        {
            let parses = kosha_segment::instr::doc_index_parses();
            let mut f = e.encode_descriptor(
                "kosha_instr_doc_index_parses",
                "instr: doc_store.offsets parses by backing (mapped = KOSHA_DOC_IDS_MMAP, file, \
                 heap).",
                None,
                MetricType::Counter,
            )?;
            for (mode, n, ..) in parses {
                ConstCounter::new(n).encode(f.encode_family(&[("mode", mode)])?)?;
            }
            let mut f = e.encode_descriptor(
                "kosha_instr_doc_index_parse_bytes",
                "instr: doc_store.offsets bytes parsed, by backing.",
                None,
                MetricType::Counter,
            )?;
            for (mode, _, b, _) in parses {
                ConstCounter::new(b).encode(f.encode_family(&[("mode", mode)])?)?;
            }
            let mut f = e.encode_descriptor(
                "kosha_instr_doc_index_parse_seconds",
                "instr: time spent parsing doc_store.offsets, by backing.",
                None,
                MetricType::Counter,
            )?;
            for (mode, _, _, ns) in parses {
                ConstCounter::new(ns as f64 / 1e9).encode(f.encode_family(&[("mode", mode)])?)?;
            }
        }
        let nvme = *NVME.lock().unwrap_or_else(|e| e.into_inner());
        encode_nvme(&mut e, &nvme.unwrap_or_default())?;
        if let Some((minor, major)) = page_faults() {
            let mut f = e.encode_descriptor(
                "kosha_instr_process_page_faults",
                "instr: page faults of this process since start (getrusage): minor (page cache \
                 or zero fill) and major (read from disk). Mapped doc ids fault here.",
                None,
                MetricType::Counter,
            )?;
            ConstCounter::new(minor).encode(f.encode_family(&[("kind", "minor")])?)?;
            ConstCounter::new(major).encode(f.encode_family(&[("kind", "major")])?)?;
        }
        {
            let rows = kosha_write::instr::namespace_bytes();
            if !rows.is_empty() {
                let mut f = e.encode_descriptor(
                    "kosha_instr_namespace_bytes",
                    "instr: per prefix-matched namespace (KOSHA_INSTR_NAMESPACE_PREFIX): flushed \
                     segment bytes and compaction input / output bytes on this pod.",
                    None,
                    MetricType::Counter,
                )?;
                for (ns, v) in &rows {
                    for (what, x) in ["flushed", "compaction_input", "compaction_output"]
                        .iter()
                        .zip(v)
                    {
                        ConstCounter::new(*x).encode(
                            f.encode_family(&[("namespace", ns.as_str()), ("what", *what)])?,
                        )?;
                    }
                }
                let mut f = e.encode_descriptor(
                    "kosha_instr_namespace_write_amplification",
                    "instr: (flushed + compaction output) / flushed per namespace, where this \
                     pod both flushed and compacted it (standalone); else compute it across \
                     pods from kosha_instr_namespace_bytes.",
                    None,
                    MetricType::Gauge,
                )?;
                for (ns, v) in &rows {
                    if v[0] > 0 && v[2] > 0 {
                        let wa = (v[0] + v[2]) as f64 / v[0] as f64;
                        ConstGauge::new(wa)
                            .encode(f.encode_family(&[("namespace", ns.as_str())])?)?;
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_faults_parse_proc_stat() {
        let stat = "1234 (kosha server) S 1 2 3 4 5 6 777 8 999 10 11 12";
        assert_eq!(parse_stat_faults(stat), Some((777, 999)));
        assert_eq!(parse_stat_faults("garbage"), None);
    }

    #[test]
    fn record_query_counts_paths_prunes_and_stages() {
        let mut phases = kosha_query::SearchPhaseStats {
            segments_pruned_by_key: 3,
            ..Default::default()
        };
        phases.instr.pruned_by_footer_stats = 1;
        phases.instr.segment_paths[1] = 2;
        phases.instr.knn_global_rescore = Some(1);
        let before = (
            load_all(&SEGMENT_PATHS),
            load_all(&KEY_PRUNES),
            load_all(&RESCORE),
        );
        record_query(&QueryRecord {
            ns: "t/ns",
            view_ms: 0.0,
            publication_wait_ms: 0.0,
            hydrate_ms: 1.0,
            queue_ms: 0.0,
            phases: &phases,
            total_hits: 0,
            wall_ms: 2.0,
            total_ms: 1.0,
            fetch: QueryFetch::default(),
            hydrate_split: HydrateSplit {
                s3_ms: 0.5,
                ..Default::default()
            },
        });
        assert!(load_all(&SEGMENT_PATHS)[1] >= before.0[1] + 2);
        assert!(load_all(&KEY_PRUNES)[0] >= before.1[0] + 2);
        assert!(load_all(&KEY_PRUNES)[1] > before.1[1]);
        assert!(load_all(&RESCORE)[1] > before.2[1]);
        let mut out = String::new();
        let mut registry = prometheus_client::registry::Registry::default();
        registry.register_collector(Box::new(AttrCollector));
        prometheus_client::encoding::prometheus_text::encode(&mut out, &registry).unwrap();
        assert!(out.contains("kosha_instr_query_stage_seconds_bucket{"));
        assert!(out.contains("kosha_instr_query_segment_paths_total{path=\"filter_scan\"}"));
        assert!(out.contains("kosha_instr_vector_builds_total{origin=\"merge\",path=\"centroids\""));
    }

    /// Every family renders, parses, and is listed in docs/metrics.md.
    #[test]
    fn collector_families_render_and_are_documented() {
        let mut r = prometheus_client::registry::Registry::default();
        r.register_collector(Box::new(AttrCollector));
        let mut out = String::new();
        prometheus_client::encoding::prometheus_text::encode(&mut out, &r).unwrap();
        crate::metrics::tests::parse_exposition(&out).unwrap();
        let doc = include_str!("../../../docs/metrics.md");
        for line in out.lines().filter(|l| l.starts_with("# TYPE ")) {
            let name = line.split_whitespace().nth(2).unwrap();
            assert!(doc.contains(name), "{name} is not in docs/metrics.md");
        }
    }

    #[test]
    fn plan_json_splits_key_prunes_and_names_rescore() {
        let mut p = kosha_query::SearchPhaseStats {
            segments_pruned_by_key: 5,
            ..Default::default()
        };
        p.instr.pruned_by_footer_stats = 2;
        p.instr.segment_paths[0] = 3;
        p.instr.knn_global_rescore = Some(0);
        let v = plan_json(&p);
        assert_eq!(v["pruned_by_manifest_key"], 3);
        assert_eq!(v["pruned_by_footer_stats"], 2);
        assert_eq!(v["segment_paths"]["filter_count"], 3);
        assert_eq!(v["knn_global_rescore"], "taken");
    }

    fn load_all<const N: usize>(a: &[AtomicU64; N]) -> [u64; N] {
        std::array::from_fn(|i| a[i].load(Ordering::Relaxed))
    }
}
