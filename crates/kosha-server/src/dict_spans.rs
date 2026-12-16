//! Ranged dictionary block reads from S3 for v9 blocked `inverted.idx` segments.
//!
//! When a segment is written with `KOSHA_INVERTED_PREFIX_INDEX=on`
//! (`Footer::inverted_prefix_index == true`), its `inverted.idx` holds
//! independently compressed ~32 KiB front-coded dictionary blocks indexed by the
//! tiny `inverted.prefix` sidecar (~10–40 KiB per 30 MiB dictionary).
//!
//! Instead of fetching whole 30 MiB `inverted.idx` files in Round 1, cold
//! point-lookup queries:
//!
//!   1. fetch only `inverted.prefix` in the scoring scaffolding round;
//!   2. map each query term to its single covering block `(offset, len)` via
//!      the resident prefix index (zero S3, ~100 ns in RAM);
//!   3. drop blocks already local (whole `inverted.idx` or cached in
//!      `inverted.idx.spans/`), coalesce adjacent blocks (`coalesce_gap`), and
//!      fetch all missing dictionary blocks across all segments in one
//!      concurrent batch of ranged GETs;
//!   4. persist each range into `inverted.idx.spans/` via [`SpanWriteQueue`]
//!      and promote hot segments to whole-file `inverted.idx` in the background.
//!
//! Full-dictionary queries (`wildcard`, `fuzzy`, prefix token filters) and
//! `KOSHA_INVERTED_DICT_READ_MODE=whole` hydrate whole `inverted.idx` directly.
#![cfg_attr(not(feature = "s3"), allow(dead_code))]

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use kosha_cache::Cache;
use kosha_core::KoshaError;
use kosha_segment::span_cache::{self, SpanHolds, SpanIndex};
use rayon::prelude::*;

use crate::cold_read_plan::RangeReadPlan;
use crate::doc_spans::{RangeFetcher, ReadMode, SpanConfig};
use crate::hydration_budget::{HydrationBudget, RequestHydration};
use crate::posting_spans::{self, PostingSpanHydrator, MAX_RANGE_BYTES};
use crate::s3_storage::S3Storage;
use crate::span_writes::SpanWriteQueue;

/// Default tuning: coalesce dictionary blocks within 64 KiB (a single 1 ms
/// range GET instead of two ~20 ms GETs) and promote whole `inverted.idx`
/// after 64 ranged GETs or 8 MiB on one segment.
pub fn default_config() -> SpanConfig {
    SpanConfig {
        coalesce_gap: 64 * 1024,
        promote_after_gets: 64,
        promote_after_bytes: 8 * 1024 * 1024,
    }
}

/// `KOSHA_DICT_SPAN_{COALESCE_GAP_BYTES,PROMOTE_GETS,PROMOTE_BYTES}`.
pub fn config_from_env() -> SpanConfig {
    SpanConfig::from_env_prefix("KOSHA_DICT_SPAN", default_config())
}

/// `KOSHA_INVERTED_DICT_READ_MODE=whole|ranged`, default `ranged`.
pub fn read_mode_from_env() -> ReadMode {
    ReadMode::from_env_var("KOSHA_INVERTED_DICT_READ_MODE")
}

/// What one query's dictionary-block fetch did.
#[derive(Debug, Default)]
pub struct DictSpanOutcome {
    /// Sequential batches of ranged GETs (0 or 1).
    pub rounds: u64,
    pub gets: u64,
    pub bytes: u64,
    /// Segments whose ranged block reads failed; caller falls back to whole
    /// `inverted.idx`.
    pub whole_fallback: Vec<PathBuf>,
    /// Why the first fallback segment could not be served by range.
    pub fallback_error: Option<String>,
    /// Segments whose `inverted.prefix` could not be read (`{rel}/inverted.prefix`).
    pub missing: Vec<String>,
    /// `{segment}/inverted.idx` paths that crossed a promotion threshold.
    pub promote: Vec<PathBuf>,
    /// A range was refused by the request byte ceiling or in-flight budget.
    pub shed: bool,
    /// Fetched spans the write queue could not take; held for this request.
    pub held: SpanHolds,
}

#[derive(Default)]
struct Heat {
    gets: u64,
    bytes: u64,
}

/// Fetches query terms' dictionary blocks into `inverted.idx.spans/` and tracks
/// per-segment heat for background whole-file promotion.
pub struct DictSpanHydrator {
    data_dir: PathBuf,
    cfg: SpanConfig,
    /// Keyed by `{segment}/inverted.idx`.
    heat: Mutex<HashMap<PathBuf, Heat>>,
    promoting: Mutex<HashSet<PathBuf>>,
}

/// Per-segment prefix resolver passed to [`DictSpanHydrator::hydrate_with`].
pub type DictBlockResolver<'a> =
    dyn Fn(&Path, &[String]) -> Result<Vec<kosha_segment::DictBlockSpan>, KoshaError> + Sync + 'a;

struct Pending {
    seg: usize,
}

impl DictSpanHydrator {
    pub fn new(data_dir: PathBuf, cfg: SpanConfig) -> Self {
        Self {
            data_dir,
            cfg,
            heat: Mutex::new(HashMap::new()),
            promoting: Mutex::new(HashSet::new()),
        }
    }

    pub fn coalesce_gap(&self) -> u64 {
        self.cfg.coalesce_gap
    }

    /// Record ranged GET heat for `{seg_dir}/inverted.idx` and return its path
    /// if it just crossed a whole-file promotion threshold.
    pub fn record_heat(&self, seg_dir: &Path, gets: u64, bytes: u64) -> Option<PathBuf> {
        if gets == 0 && bytes == 0 {
            return None;
        }
        let file_path = seg_dir.join("inverted.idx");
        let mut heat = self.heat.lock().unwrap();
        let mut promoting = self.promoting.lock().unwrap();
        let h = heat.entry(file_path.clone()).or_default();
        h.gets += gets;
        h.bytes += bytes;
        let hot = (self.cfg.promote_after_gets > 0 && h.gets >= self.cfg.promote_after_gets)
            || (self.cfg.promote_after_bytes > 0 && h.bytes >= self.cfg.promote_after_bytes);
        if hot && promoting.insert(file_path.clone()) {
            Some(file_path)
        } else {
            None
        }
    }

    fn rel(&self, segment_dir: &Path) -> Option<String> {
        segment_dir
            .strip_prefix(&self.data_dir)
            .ok()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
    }

    /// Make dictionary blocks covering `terms` readable locally in each of
    /// `segments` (blocked v9 segments whose `inverted.prefix` is local), with
    /// at most one concurrent batch of ranged GETs.
    pub fn hydrate_with(
        &self,
        segments: &[PathBuf],
        terms: &[String],
        fetcher: &dyn RangeFetcher,
        writes: &SpanWriteQueue,
        resolve: &DictBlockResolver<'_>,
    ) -> DictSpanOutcome {
        struct SegmentPlan {
            missing: Option<String>,
            reqs: Vec<(String, u64, u64)>,
            pending: Vec<Pending>,
        }

        let rels: Vec<Option<String>> = segments.iter().map(|s| self.rel(s)).collect();
        let coalesce_gap = self.cfg.coalesce_gap;
        let plan_segment = |(i, seg): (usize, &PathBuf)| -> SegmentPlan {
            let mut plan = SegmentPlan {
                missing: None,
                reqs: Vec::new(),
                pending: Vec::new(),
            };
            let Some(rel) = rels[i].as_deref() else {
                return plan;
            };
            // Whole local `inverted.idx` already covers every dictionary block.
            let whole_local = std::fs::metadata(seg.join("inverted.idx"))
                .is_ok_and(|m| m.is_file() && m.len() > 0);
            if whole_local {
                return plan;
            }
            let spans = match resolve(seg, terms) {
                Ok(spans) => spans,
                Err(e) => {
                    eprintln!("WARN: cannot plan dictionary blocks for {rel}: {e}");
                    plan.missing = Some(format!("{rel}/{}", kosha_segment::INVERTED_PREFIX_FILE));
                    return plan;
                }
            };
            if spans.is_empty() {
                return plan;
            }
            let index = SpanIndex::load(seg, "inverted.idx");
            let mut needed: Vec<(u64, u64)> = Vec::new();
            for span in spans {
                let Some(end) = span.offset.checked_add(span.len).filter(|_| span.len > 0) else {
                    plan.missing = Some(format!("{rel}/{}", kosha_segment::INVERTED_PREFIX_FILE));
                    return plan;
                };
                if !index.covers(span.offset, end) {
                    needed.push((span.offset, end));
                }
            }
            if needed.is_empty() {
                return plan;
            }
            for (s, e) in needed {
                plan.reqs.push((format!("{rel}/inverted.idx"), s, e - s));
                plan.pending.push(Pending { seg: i });
            }
            plan
        };

        let plans: Vec<SegmentPlan> = if crate::plan_in_parallel(segments.len()) {
            segments.par_iter().enumerate().map(plan_segment).collect()
        } else {
            segments.iter().enumerate().map(plan_segment).collect()
        };

        let mut out = DictSpanOutcome::default();
        let mut reqs: Vec<(String, u64, u64)> = Vec::new();
        let mut pending: Vec<Pending> = Vec::new();
        for plan in plans {
            if let Some(m) = plan.missing {
                out.missing.push(m);
            }
            reqs.extend(plan.reqs);
            pending.extend(plan.pending);
        }
        if reqs.is_empty() {
            return out;
        }

        out.rounds = 1;
        let results = RangeReadPlan::new(&reqs, coalesce_gap, MAX_RANGE_BYTES).execute(fetcher);
        let mut seg_gets: HashMap<usize, (u64, u64)> = HashMap::new();
        let mut failed: HashSet<usize> = HashSet::new();
        let mut shed_segments = HashSet::new();
        for fetched in results {
            let read = fetched.read;
            let p = &pending[read.consumers[0]];
            let affected = || read.consumers.iter().map(|&i| pending[i].seg);
            let attempted = u64::from(fetched.attempted);
            out.gets += attempted;
            let heat = seg_gets.entry(p.seg).or_default();
            heat.0 += attempted;
            match fetched.result {
                Ok(bytes) if bytes.len() as u64 == read.len => {
                    out.bytes += read.len;
                    heat.1 += read.len;
                    let hold = writes.persist(
                        &segments[p.seg],
                        rels[p.seg].as_deref().unwrap_or_default(),
                        "inverted.idx",
                        read.start,
                        bytes,
                    );
                    if let Some(hold) = hold {
                        out.held.extend([hold]);
                    }
                }
                Ok(bytes) => {
                    out.bytes += bytes.len() as u64;
                    out.fallback_error.get_or_insert_with(|| {
                        format!("returned {} bytes, expected {}", bytes.len(), read.len)
                    });
                    failed.extend(affected());
                }
                Err(KoshaError::Overloaded(_)) => {
                    out.shed = true;
                    shed_segments.insert(segments[p.seg].clone());
                }
                Err(e) => {
                    out.fallback_error.get_or_insert_with(|| e.to_string());
                    failed.extend(affected());
                }
            }
        }

        let mut failed: Vec<usize> = failed.into_iter().collect();
        failed.sort_unstable();
        let mut fallback_segments = HashSet::new();
        for i in failed {
            if !shed_segments.contains(&segments[i]) && fallback_segments.insert(&segments[i]) {
                out.whole_fallback.push(segments[i].clone());
            }
        }

        let mut heat = self.heat.lock().unwrap();
        let mut promoting = self.promoting.lock().unwrap();
        let mut segs: Vec<_> = seg_gets.into_iter().collect();
        segs.sort_by_key(|(i, _)| *i);
        for (i, (gets, bytes)) in segs {
            if shed_segments.contains(&segments[i]) {
                continue;
            }
            let file_path = segments[i].join("inverted.idx");
            let h = heat.entry(file_path.clone()).or_default();
            h.gets += gets;
            h.bytes += bytes;
            let hot = (self.cfg.promote_after_gets > 0 && h.gets >= self.cfg.promote_after_gets)
                || (self.cfg.promote_after_bytes > 0 && h.bytes >= self.cfg.promote_after_bytes);
            if hot && promoting.insert(file_path.clone()) {
                out.promote.push(file_path);
            }
        }
        out
    }

    /// Called after background whole-file hydration of `{segment}/inverted.idx`
    /// completes; drops superseded `inverted.idx.spans/` when it landed.
    pub fn finish_promotion(
        &self,
        cache: &Cache,
        writes: &SpanWriteQueue,
        file_path: &Path,
        landed: bool,
    ) {
        self.promoting.lock().unwrap().remove(file_path);
        self.heat.lock().unwrap().remove(file_path);
        if !landed {
            return;
        }
        let Some(rel) = self.rel(file_path) else {
            return;
        };
        let key = format!("{rel}{}", span_cache::SPANS_SUFFIX);
        if let Err(e) = writes.drop_superseded(cache, &key) {
            eprintln!("WARN: failed to drop span cache {key}: {e}");
        }
    }
}

/// One blocked v9 + raw-posting-shard segment fed into [`hydrate_pipelined`].
pub struct PipelineSegmentInput {
    pub seg: PathBuf,
    pub rel: String,
    /// Bloom-admitted, not-yet-confirmed inverted-index keys for this segment.
    pub terms: Vec<String>,
    /// Already-open cached segment reader (avoids reopening `inverted.prefix`
    /// or `inverted.idx` headers when the segment is warm in `SegmentCache`).
    pub cached_reader: Option<Arc<kosha_query::TrackedSegment>>,
}

/// Combined dictionary-block + posting-span outcome from [`hydrate_pipelined`].
#[derive(Debug, Default)]
pub struct PipelineOutcome {
    pub dict_rounds: u64,
    pub dict_gets: u64,
    pub dict_bytes: u64,
    pub dict_whole_fallback: Vec<PathBuf>,
    pub dict_fallback_error: Option<String>,
    pub dict_missing: Vec<String>,
    pub dict_promote: Vec<PathBuf>,

    pub posting_rounds: u64,
    pub posting_gets: u64,
    pub posting_bytes: u64,
    pub posting_whole_fallback: Vec<(PathBuf, String)>,
    pub posting_fallback_error: Option<String>,
    pub posting_missing: Vec<String>,
    pub posting_promote: Vec<PathBuf>,

    /// `(segment rel path, presence key)` durably cached (or confirmed absent)
    /// for both dictionary block and posting span.
    pub confirmed: Vec<(String, String)>,
    pub held: SpanHolds,
    pub shed: bool,
}

#[derive(Default)]
struct SegPipelineResult {
    seg_idx: usize,
    dict_gets: u64,
    dict_bytes: u64,
    dict_fallback: bool,
    dict_fallback_error: Option<String>,
    posting_gets: u64,
    posting_bytes: u64,
    shard_heat: Vec<(String, u64, u64)>,
    posting_failed: Vec<String>,
    posting_fallback_error: Option<String>,
    posting_missing: Option<String>,
    confirmed: Vec<(String, String)>,
    held: SpanHolds,
    shed: bool,
}

/// Hydrate dictionary blocks and posting spans for blocked v9 + raw-shard
/// segments in a single per-segment pipelined pass over S3.
///
/// Instead of waiting for every segment's dictionary block GET (Round 1) to
/// complete before starting any segment's posting-span GET (Round 2), each
/// segment runs as an independent async task sharing one `concurrency`
/// semaphore: as soon as a segment's covering dictionary block arrives, it
/// decodes the block off the Tokio I/O workers (`spawn_blocking`) and
/// immediately enqueues that segment's posting-span GET(s).
#[allow(clippy::too_many_arguments)]
pub fn hydrate_pipelined(
    s3: &S3Storage,
    dict_hydrator: &DictSpanHydrator,
    posting_hydrator: &PostingSpanHydrator,
    segments: Vec<PipelineSegmentInput>,
    concurrency: usize,
    budget: Arc<HydrationBudget>,
    request: Arc<RequestHydration>,
    writes: Arc<SpanWriteQueue>,
) -> PipelineOutcome {
    if segments.is_empty() {
        return PipelineOutcome::default();
    }

    struct PlannedSegment {
        seg_idx: usize,
        seg: PathBuf,
        rel: String,
        terms: Vec<String>,
        cached_reader: Option<Arc<kosha_query::TrackedSegment>>,
        dict_reqs: Vec<(u64, u64)>,
    }

    let dict_coalesce_gap = dict_hydrator.coalesce_gap();
    let posting_coalesce_gap = posting_hydrator.coalesce_gap();

    // Stage 0 (parallel on rayon): plan each segment's missing dictionary
    // block ranges using the resident prefix index and cached span listing.
    enum PlanStep {
        Ready(PlannedSegment),
        MissingPrefix(String),
    }

    let plan_one = |(seg_idx, input): (usize, PipelineSegmentInput)| -> PlanStep {
        let whole_dict = std::fs::metadata(input.seg.join("inverted.idx"))
            .is_ok_and(|m| m.is_file() && m.len() > 0);
        let dict_reqs = if whole_dict {
            Vec::new()
        } else {
            let spans = match input
                .cached_reader
                .as_ref()
                .and_then(|r| r.dict_block_spans(&input.terms))
            {
                Some(spans) => Ok(spans),
                None => kosha_segment::inverted_prefix_block_spans(&input.seg, &input.terms),
            };
            let spans = match spans {
                Ok(spans) => spans,
                Err(e) => {
                    eprintln!("WARN: cannot plan dictionary blocks for {}: {e}", input.rel);
                    return PlanStep::MissingPrefix(format!(
                        "{}/{}",
                        input.rel,
                        kosha_segment::INVERTED_PREFIX_FILE
                    ));
                }
            };
            if spans.is_empty() {
                Vec::new()
            } else {
                let index = SpanIndex::load(&input.seg, "inverted.idx");
                let mut needed: Vec<(u64, u64)> = Vec::new();
                for span in spans {
                    let Some(end) = span.offset.checked_add(span.len).filter(|_| span.len > 0)
                    else {
                        return PlanStep::MissingPrefix(format!(
                            "{}/{}",
                            input.rel,
                            kosha_segment::INVERTED_PREFIX_FILE
                        ));
                    };
                    if !index.covers(span.offset, end) {
                        needed.push((span.offset, end));
                    }
                }
                if needed.is_empty() {
                    Vec::new()
                } else {
                    let requests: Vec<_> = needed
                        .into_iter()
                        .map(|(s, e)| (format!("{}/inverted.idx", input.rel), s, e - s))
                        .collect();
                    RangeReadPlan::new(&requests, dict_coalesce_gap, MAX_RANGE_BYTES)
                        .reads()
                        .iter()
                        .map(|r| (r.start, r.len))
                        .collect()
                }
            }
        };
        PlanStep::Ready(PlannedSegment {
            seg_idx,
            seg: input.seg,
            rel: input.rel,
            terms: input.terms,
            cached_reader: input.cached_reader,
            dict_reqs,
        })
    };

    let steps: Vec<PlanStep> = if crate::plan_in_parallel(segments.len()) {
        segments.into_par_iter().enumerate().map(plan_one).collect()
    } else {
        segments.into_iter().enumerate().map(plan_one).collect()
    };

    let mut out = PipelineOutcome::default();
    let mut planned: Vec<PlannedSegment> = Vec::with_capacity(steps.len());
    let mut seg_paths: Vec<Option<PathBuf>> = Vec::with_capacity(steps.len());
    for step in steps {
        match step {
            PlanStep::MissingPrefix(m) => {
                out.dict_missing.push(m);
                seg_paths.push(None);
            }
            PlanStep::Ready(p) => {
                while seg_paths.len() < p.seg_idx {
                    seg_paths.push(None);
                }
                seg_paths.push(Some(p.seg.clone()));
                planned.push(p);
            }
        }
    }
    if planned.is_empty() {
        return out;
    }

    let range_client = s3.range_client();
    let max_concurrent = concurrency.max(1);

    let seg_results: Vec<SegPipelineResult> = s3.block_on(async move {
        let sem = Arc::new(tokio::sync::Semaphore::new(max_concurrent));
        let mut set = tokio::task::JoinSet::new();

        for p in planned {
            let sem = Arc::clone(&sem);
            let range_client = range_client.clone();
            let budget = Arc::clone(&budget);
            let request = Arc::clone(&request);
            let writes = Arc::clone(&writes);

            set.spawn(async move {
                let mut res = SegPipelineResult {
                    seg_idx: p.seg_idx,
                    ..Default::default()
                };
                let dict_failures_before = writes.failures();
                let mut dict_any_held = false;

                // Stage 1: fetch missing dictionary blocks for this segment.
                if !p.dict_reqs.is_empty() {
                    let dict_path = format!("{}/inverted.idx", p.rel);
                    let fetched: Vec<(u64, u64, Result<Vec<u8>, KoshaError>)> =
                        if p.dict_reqs.len() == 1 {
                            let (start, len) = p.dict_reqs[0];
                            let _slot = sem.clone().acquire_owned().await;
                            let r = range_client
                                .fetch_remote(
                                    &dict_path,
                                    start,
                                    len,
                                    Some(Arc::clone(&budget)),
                                    &request,
                                )
                                .await;
                            drop(_slot);
                            vec![(start, len, r)]
                        } else {
                            let mut sub = tokio::task::JoinSet::new();
                            for (start, len) in p.dict_reqs {
                                let sem = Arc::clone(&sem);
                                let rc = range_client.clone();
                                let budget = Arc::clone(&budget);
                                let request = Arc::clone(&request);
                                let path = dict_path.clone();
                                sub.spawn(async move {
                                    let _slot = sem.acquire_owned().await;
                                    let r = rc
                                        .fetch_remote(&path, start, len, Some(budget), &request)
                                        .await;
                                    (start, len, r)
                                });
                            }
                            let mut v = Vec::new();
                            while let Some(joined) = sub.join_next().await {
                                if let Ok(item) = joined {
                                    v.push(item);
                                }
                            }
                            v
                        };

                    for (start, len, r) in fetched {
                        res.dict_gets += 1;
                        match r {
                            Ok(bytes) if bytes.len() as u64 == len => {
                                res.dict_bytes += len;
                                if let Some(hold) =
                                    writes.persist(&p.seg, &p.rel, "inverted.idx", start, bytes)
                                {
                                    dict_any_held = true;
                                    res.held.extend([hold]);
                                }
                            }
                            Ok(bytes) => {
                                eprintln!(
                                    "WARN: ranged read of {}/inverted.idx at {start} returned {} \
                                     bytes, expected {len}; fetching whole inverted.idx",
                                    p.seg.display(),
                                    bytes.len(),
                                );
                                res.dict_bytes += bytes.len() as u64;
                                res.dict_fallback = true;
                                res.dict_fallback_error.get_or_insert_with(|| {
                                    format!("returned {} bytes", bytes.len())
                                });
                            }
                            Err(KoshaError::Overloaded(_)) => {
                                res.shed = true;
                            }
                            Err(e) => {
                                res.dict_fallback = true;
                                res.dict_fallback_error.get_or_insert_with(|| e.to_string());
                            }
                        }
                    }

                    if res.dict_fallback || res.shed {
                        return res;
                    }
                }

                let dict_durable = !dict_any_held && writes.failures() == dict_failures_before;

                // Stage 2: decode dictionary block(s) and plan missing posting
                // spans off the Tokio I/O workers.
                struct PostingPlan {
                    missing: Option<String>,
                    confirmed: Vec<(String, String)>,
                    reqs: Vec<(String, u64, u64)>,
                    waiting: Vec<kosha_segment::TermSpan>,
                }

                let seg_for_plan = p.seg.clone();
                let rel_for_plan = p.rel.clone();
                let terms_for_plan = p.terms;
                let reader_for_plan = p.cached_reader;

                let plan = tokio::task::spawn_blocking(move || -> PostingPlan {
                    let mut out = PostingPlan {
                        missing: None,
                        confirmed: Vec::new(),
                        reqs: Vec::new(),
                        waiting: Vec::new(),
                    };
                    let spans_res = reader_for_plan
                        .as_ref()
                        .and_then(|r| r.posting_term_spans(&terms_for_plan))
                        .unwrap_or_else(|| {
                            kosha_segment::posting_term_spans(&seg_for_plan, &terms_for_plan)
                        });
                    let spans = match spans_res {
                        Ok(spans) => spans,
                        Err(e) => {
                            eprintln!("WARN: cannot plan posting spans for {rel_for_plan}: {e}");
                            out.missing = Some(format!("{rel_for_plan}/inverted.idx"));
                            return out;
                        }
                    };
                    let present: HashSet<&str> = spans.iter().map(|s| s.term.as_str()).collect();
                    if dict_durable {
                        for term in &terms_for_plan {
                            if !present.contains(term.as_str()) {
                                out.confirmed.push((
                                    rel_for_plan.clone(),
                                    posting_spans::presence_key(term),
                                ));
                            }
                        }
                    }
                    let mut by_file: HashMap<String, Vec<(u64, u64)>> = HashMap::new();
                    let mut indexes: HashMap<String, SpanIndex> = HashMap::new();
                    for span in spans {
                        let Some(end) = span.start.checked_add(span.len).filter(|_| span.len > 0)
                        else {
                            out.missing = Some(format!("{rel_for_plan}/inverted.idx"));
                            return out;
                        };
                        let whole_local = std::fs::metadata(seg_for_plan.join(&span.file))
                            .is_ok_and(|m| m.is_file() && m.len() >= end && m.len() > 0);
                        let index = indexes
                            .entry(span.file.clone())
                            .or_insert_with(|| SpanIndex::load(&seg_for_plan, &span.file));
                        if whole_local || index.covers(span.start, end) {
                            if dict_durable {
                                out.confirmed.push((
                                    rel_for_plan.clone(),
                                    posting_spans::presence_key(&span.term),
                                ));
                            }
                        } else {
                            by_file
                                .entry(span.file.clone())
                                .or_default()
                                .push((span.start, end));
                            out.waiting.push(span);
                        }
                    }
                    let mut files: Vec<_> = by_file.into_iter().collect();
                    files.sort_by(|a, b| a.0.cmp(&b.0));
                    let mut requests = Vec::new();
                    for (file, ranges) in files {
                        requests.extend(ranges.into_iter().map(|(s, e)| (file.clone(), s, e - s)));
                    }
                    out.reqs = RangeReadPlan::new(&requests, posting_coalesce_gap, MAX_RANGE_BYTES)
                        .reads()
                        .iter()
                        .map(|r| (r.path.clone(), r.start, r.len))
                        .collect();
                    out
                })
                .await;

                let plan = match plan {
                    Ok(plan) => plan,
                    Err(e) => {
                        res.posting_missing = Some(format!("{}/inverted.idx", p.rel));
                        eprintln!("WARN: posting span plan task panicked for {}: {e}", p.rel);
                        return res;
                    }
                };
                if let Some(m) = plan.missing {
                    res.posting_missing = Some(m);
                    return res;
                }
                res.confirmed.extend(plan.confirmed);
                if plan.reqs.is_empty() {
                    return res;
                }

                // Stage 3: fetch missing posting spans using the SAME shared
                // concurrency semaphore as Stage 1.
                type FetchedPostingRange = (String, u64, u64, Result<Vec<u8>, KoshaError>);
                let fetched: Vec<FetchedPostingRange> = if plan.reqs.len() == 1 {
                    let (file, start, len) = plan.reqs.into_iter().next().unwrap();
                    let path = format!("{}/{file}", p.rel);
                    let _slot = sem.clone().acquire_owned().await;
                    let r = range_client
                        .fetch_remote(&path, start, len, Some(Arc::clone(&budget)), &request)
                        .await;
                    drop(_slot);
                    vec![(file, start, len, r)]
                } else {
                    let mut sub = tokio::task::JoinSet::new();
                    for (file, start, len) in plan.reqs {
                        let sem = Arc::clone(&sem);
                        let rc = range_client.clone();
                        let budget = Arc::clone(&budget);
                        let request = Arc::clone(&request);
                        let path = format!("{}/{file}", p.rel);
                        sub.spawn(async move {
                            let _slot = sem.acquire_owned().await;
                            let r = rc
                                .fetch_remote(&path, start, len, Some(budget), &request)
                                .await;
                            (file, start, len, r)
                        });
                    }
                    let mut v = Vec::new();
                    while let Some(joined) = sub.join_next().await {
                        if let Ok(item) = joined {
                            v.push(item);
                        }
                    }
                    v
                };

                let mut shard_heat: HashMap<String, (u64, u64)> = HashMap::new();
                let mut failed: HashSet<String> = HashSet::new();
                let mut cached_ranges: HashMap<String, Vec<(u64, u64)>> = HashMap::new();
                for (file, start, len, r) in fetched {
                    res.posting_gets += 1;
                    let h = shard_heat.entry(file.clone()).or_default();
                    h.0 += 1;
                    match r {
                        Ok(bytes) if bytes.len() as u64 == len => {
                            res.posting_bytes += len;
                            h.1 += len;
                            let failures_before = writes.failures();
                            let hold = writes.persist(&p.seg, &p.rel, &file, start, bytes);
                            if let Some(hold) = hold {
                                res.held.extend([hold]);
                            } else if writes.failures() == failures_before {
                                cached_ranges
                                    .entry(file)
                                    .or_default()
                                    .push((start, start + len));
                            }
                        }
                        Ok(bytes) => {
                            eprintln!(
                                "WARN: ranged read of {}/{file} at {start} returned {} bytes, \
                                 expected {len}; fetching the whole shard",
                                p.seg.display(),
                                bytes.len(),
                            );
                            res.posting_bytes += bytes.len() as u64;
                            res.posting_fallback_error
                                .get_or_insert_with(|| format!("returned {} bytes", bytes.len()));
                            failed.insert(file);
                        }
                        Err(KoshaError::Overloaded(_)) => {
                            res.shed = true;
                        }
                        Err(e) => {
                            res.posting_fallback_error
                                .get_or_insert_with(|| e.to_string());
                            failed.insert(file);
                        }
                    }
                }

                if dict_durable {
                    for span in &plan.waiting {
                        if failed.contains(&span.file) {
                            continue;
                        }
                        let end = span.start + span.len;
                        if cached_ranges.get(&span.file).is_some_and(|ranges| {
                            ranges.iter().any(|&(s, e)| s <= span.start && end <= e)
                        }) {
                            res.confirmed
                                .push((p.rel.clone(), posting_spans::presence_key(&span.term)));
                        }
                    }
                }

                let mut failed_vec: Vec<String> = failed.into_iter().collect();
                failed_vec.sort();
                res.posting_failed = failed_vec;
                let mut heat_vec: Vec<(String, u64, u64)> = shard_heat
                    .into_iter()
                    .map(|(f, (g, b))| (f, g, b))
                    .collect();
                heat_vec.sort_by(|a, b| a.0.cmp(&b.0));
                res.shard_heat = heat_vec;
                res
            });
        }

        let mut results = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok(r) = joined {
                results.push(r);
            }
        }
        results
    });

    let mut seg_results = seg_results;
    seg_results.sort_by_key(|r| r.seg_idx);
    for r in seg_results {
        let Some(seg) = seg_paths.get(r.seg_idx).and_then(|s| s.as_ref()) else {
            continue;
        };
        if r.dict_gets > 0 {
            out.dict_rounds = 1;
            out.dict_gets += r.dict_gets;
            out.dict_bytes += r.dict_bytes;
            if !r.shed {
                if let Some(promo) = dict_hydrator.record_heat(seg, r.dict_gets, r.dict_bytes) {
                    out.dict_promote.push(promo);
                }
            }
        }
        if r.dict_fallback && !r.shed {
            out.dict_whole_fallback.push(seg.clone());
            if out.dict_fallback_error.is_none() {
                out.dict_fallback_error = r.dict_fallback_error;
            }
        }
        if r.posting_gets > 0 {
            out.posting_rounds = 1;
            out.posting_gets += r.posting_gets;
            out.posting_bytes += r.posting_bytes;
        }
        if !r.shed {
            for (file, gets, bytes) in r.shard_heat {
                if let Some(promo) = posting_hydrator.record_heat(seg, &file, gets, bytes) {
                    out.posting_promote.push(promo);
                }
            }
            for file in r.posting_failed {
                out.posting_whole_fallback.push((seg.clone(), file));
            }
        }
        if out.posting_fallback_error.is_none() {
            out.posting_fallback_error = r.posting_fallback_error;
        }
        if let Some(m) = r.posting_missing {
            out.posting_missing.push(m);
        }
        out.confirmed.extend(r.confirmed);
        out.held.extend([r.held]);
        out.shed |= r.shed;
    }

    out
}

#[cfg(all(test, feature = "s3"))]
mod tests {
    use super::*;
    use crate::doc_store_fallback_tests::{cold_node, temp_dir, FakeS3, Fault};
    use crate::{handle_search_post, AppState, RequestHydration};
    use kosha_core::{Document, DocumentId, Field, NamespaceId};
    use std::fs;
    use std::sync::Arc;

    const TEST_NS: &str = "ipx-e2e";

    /// Build 2 multi-block v9 segments, rewrite them with small ~96-byte dict
    /// blocks so every segment spans many blocks, upload to `FakeS3`, and
    /// return `(FakeS3, manifest_without_footers, reference_writer_dir)`.
    fn blocked_namespace(tag: &str) -> (FakeS3, kosha_core::Manifest, PathBuf) {
        let writer_dir = temp_dir(&format!("ipx-writer-{tag}"));
        let state = AppState::new(writer_dir.clone());
        let ns = NamespaceId(TEST_NS.into());

        let vocab = [
            "aardvark",
            "albatross",
            "banana",
            "contract",
            "deliberation",
            "elephant",
            "falcon",
            "giraffe",
            "horizon",
            "indigo",
            "kangaroo",
            "lemon",
            "mango",
            "nectar",
            "orchid",
            "papaya",
            "quartz",
            "raspberry",
            "saffron",
            "tangerine",
            "umbrella",
            "velvet",
            "walrus",
            "xenon",
            "yarrow",
            "zebra",
        ];

        for seg_i in 0..2usize {
            let docs: Vec<Document> = (0..60usize)
                .map(|j| {
                    let w1 = vocab[(seg_i * 7 + j) % vocab.len()];
                    let w2 = vocab[(seg_i * 11 + j * 3) % vocab.len()];
                    let unique = format!("tok_{seg_i}_{j:03}");
                    Document {
                        id: DocumentId(format!("s{seg_i}-d{j:03}")),
                        fields: vec![
                            Field::text("title", format!("heading {w1} {unique}")),
                            Field::text(
                                "text",
                                format!("segment {seg_i} doc {j} covers {w1} and {w2} {unique}"),
                            ),
                        ],
                    }
                })
                .collect();
            state.indexer.index_documents(ns.clone(), docs).unwrap();
            state.indexer.flush_namespace(&ns).unwrap();
        }

        let mut manifest = state.indexer.manifest_cloned(&ns).unwrap();
        assert_eq!(manifest.segments.len(), 2);

        let bucket_root = temp_dir(&format!("ipx-bucket-{tag}"));
        for entry in &mut manifest.segments {
            let src = writer_dir.join(TEST_NS).join(&entry.segment_id.0);
            assert!(
                kosha_segment::rewrite_inverted_to_blocked(&src, Some(96)).unwrap(),
                "expected monolithic segment to convert to blocked v9"
            );
            let prefix = kosha_segment::read_local_inverted_prefix(&src).unwrap();
            assert!(
                prefix.block_count() >= 4,
                "expected multi-block v9 segment, got {} blocks",
                prefix.block_count()
            );
            entry.inverted_prefix_index = true;

            let dst = bucket_root.join(TEST_NS).join(&entry.segment_id.0);
            fs::create_dir_all(&dst).unwrap();
            for file in fs::read_dir(&src).unwrap().flatten() {
                if file.path().is_file() {
                    fs::copy(file.path(), dst.join(file.file_name())).unwrap();
                }
            }
            assert!(dst.join(kosha_segment::INVERTED_PREFIX_FILE).is_file());
        }
        // Simulate persisted manifests without inline footers (#241).
        manifest.segment_footers.clear();
        (FakeS3::start(bucket_root), manifest, writer_dir)
    }

    fn post_search(state: &AppState, body: serde_json::Value) -> (u16, serde_json::Value) {
        let response = handle_search_post(body.to_string().as_bytes(), state);
        let (head, raw_body) = response.split_once("\r\n\r\n").unwrap();
        let status: u16 = head
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap();
        (status, serde_json::from_str(raw_body).unwrap_or_default())
    }

    fn hit_ids(body: &serde_json::Value) -> Vec<String> {
        let mut ids: Vec<String> = body["results"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .filter_map(|h| h["doc_id"].as_str().map(str::to_string))
            .collect();
        ids.sort();
        ids
    }

    fn reference_ids(
        writer_dir: &Path,
        manifest: &kosha_core::Manifest,
        q: serde_json::Value,
    ) -> Vec<String> {
        let searcher = kosha_query::Searcher::new(writer_dir.to_path_buf());
        let query: kosha_core::SearchQuery = serde_json::from_value(q).unwrap();
        let mut ids: Vec<String> = searcher
            .search(&NamespaceId(TEST_NS.into()), manifest, &query, None)
            .unwrap()
            .results
            .into_iter()
            .map(|r| r.doc_id.0)
            .collect();
        ids.sort();
        ids
    }

    #[test]
    fn cold_bm25_and_composite_search_never_fetches_whole_inverted_idx() {
        let (s3, manifest, writer_dir) = blocked_namespace("cold-bm25");
        let state = cold_node(&s3, TEST_NS, manifest.clone());

        // 1) Cold plain BM25 search on stripped manifest.
        let q1 = serde_json::json!({
            "namespace": TEST_NS,
            "query_text": "horizon",
            "max_results": 20,
            "no_cache": true
        });
        let want1 = reference_ids(&writer_dir, &manifest, q1.clone());
        assert!(!want1.is_empty());

        let (status, body) = post_search(&state, q1.clone());
        state.span_writes.drain(&state.cache);
        assert_eq!(status, 200, "{body}");
        assert_eq!(hit_ids(&body), want1);

        assert!(
            s3.whole_gets_ending_with("/inverted.idx").is_empty(),
            "cold BM25 must NEVER fetch whole inverted.idx: {:?}",
            s3.whole_gets_ending_with("/inverted.idx")
        );
        assert_eq!(
            s3.gets_ending_with("/inverted.prefix").len(),
            2,
            "both segments must hydrate inverted.prefix"
        );
        assert!(
            s3.range_gets_ending_with("/inverted.idx").len() >= 2,
            "expected ranged dict block GETs, got {:?}",
            s3.range_gets_ending_with("/inverted.idx")
        );

        // Also verify no whole `inverted.idx` landed on local disk!
        for entry in &manifest.segments {
            let seg = manifest.segment_dir(
                &state.data_dir,
                &NamespaceId(TEST_NS.into()),
                &entry.segment_id,
            );
            assert!(!seg.join("inverted.idx").exists());
            assert!(seg.join(kosha_segment::INVERTED_PREFIX_FILE).is_file());
        }

        // 2) Warm repeat of exact same query (bypassing result cache) does 0 S3 GETs.
        let gets_before = s3.gets.lock().unwrap().len();
        let (status, body) = post_search(&state, q1);
        assert_eq!(status, 200, "{body}");
        assert_eq!(hit_ids(&body), want1);
        assert_eq!(
            s3.gets.lock().unwrap().len(),
            gets_before,
            "warm repeat must make zero S3 GETs"
        );

        // 3) Follow-up query with DIFFERENT terms on the cached-verdict fast path
        //    fetches only the new terms' dict blocks + posting spans (still 0 whole inverted.idx!).
        let q2 = serde_json::json!({
            "namespace": TEST_NS,
            "query_text": "zebra",
            "max_results": 20,
            "no_cache": true
        });
        let want2 = reference_ids(&writer_dir, &manifest, q2.clone());
        assert!(!want2.is_empty());

        let (status, body) = post_search(&state, q2);
        state.span_writes.drain(&state.cache);
        assert_eq!(status, 200, "{body}");
        assert_eq!(hit_ids(&body), want2);
        assert!(
            s3.whole_gets_ending_with("/inverted.idx").is_empty(),
            "cached-verdict follow-up must still never fetch whole inverted.idx"
        );

        // 4) Composite `rank_by` BM25 across title + text (exercises per-field keys & norms).
        let q3 = serde_json::json!({
            "namespace": TEST_NS,
            "query_text": "",
            "rank_by": {
                "sum": [
                    {"bm25": {"field": "title", "query": "quartz"}},
                    {"bm25": {"field": "text", "query": "quartz"}}
                ]
            },
            "max_results": 20,
            "no_cache": true
        });
        let want3 = reference_ids(&writer_dir, &manifest, q3.clone());
        assert!(!want3.is_empty());

        let (status, body) = post_search(&state, q3);
        state.span_writes.drain(&state.cache);
        assert_eq!(status, 200, "{body}");
        assert_eq!(hit_ids(&body), want3);
        assert!(
            s3.whole_gets_ending_with("/inverted.idx").is_empty(),
            "composite rank_by BM25 must never fetch whole inverted.idx"
        );
    }

    #[test]
    fn wildcard_and_fuzzy_queries_hydrate_whole_inverted_idx() {
        let (s3, manifest, writer_dir) = blocked_namespace("wildcard-fuzzy");
        let state = cold_node(&s3, TEST_NS, manifest.clone());

        // First warm the namespace with a plain BM25 search so only inverted.prefix lands
        // and the namespace hydration verdict is cached.
        let warm_q = serde_json::json!({
            "namespace": TEST_NS,
            "query_text": "banana",
            "max_results": 20,
            "no_cache": true
        });
        let (status, _) = post_search(&state, warm_q);
        state.span_writes.drain(&state.cache);
        assert_eq!(status, 200);
        assert!(s3.whole_gets_ending_with("/inverted.idx").is_empty());

        // Now run a fuzzy query on the cached-verdict fast path: it MUST hydrate whole
        // `inverted.idx` and return exact hits (and self-heal open BlockedToc readers).
        let fz_q = serde_json::json!({
            "namespace": TEST_NS,
            "query_text": "",
            "fuzzy": {"value": "horizn"},
            "max_results": 20,
            "no_cache": true
        });
        let want_fz = reference_ids(&writer_dir, &manifest, fz_q.clone());
        assert!(!want_fz.is_empty());

        let (status, body) = post_search(&state, fz_q);
        assert_eq!(status, 200, "{body}");
        assert_eq!(hit_ids(&body), want_fz);
        assert_eq!(
            s3.whole_gets_ending_with("/inverted.idx").len(),
            2,
            "fuzzy query must hydrate whole inverted.idx for both segments"
        );

        // Cold wildcard query on a fresh node fetches whole inverted.idx in Round 1 directly.
        let s3_wc = FakeS3::start(s3.root.clone());
        let state_wc = cold_node(&s3_wc, TEST_NS, manifest.clone());
        let wc_q = serde_json::json!({
            "namespace": TEST_NS,
            "query_text": "",
            "wildcard": {"field": "text", "pattern": "saff*"},
            "max_results": 20,
            "no_cache": true
        });
        let want_wc = reference_ids(&writer_dir, &manifest, wc_q.clone());
        assert!(!want_wc.is_empty());

        let (status, body) = post_search(&state_wc, wc_q);
        assert_eq!(status, 200, "{body}");
        assert_eq!(hit_ids(&body), want_wc);
        assert_eq!(s3_wc.whole_gets_ending_with("/inverted.idx").len(), 2);
        assert!(
            s3_wc.gets_ending_with("/inverted.prefix").is_empty(),
            "cold wildcard query should fetch whole inverted.idx directly, not inverted.prefix"
        );
    }

    #[test]
    fn whole_dict_read_mode_fetches_whole_inverted_idx() {
        let (s3, manifest, writer_dir) = blocked_namespace("whole-mode");
        let mut state = cold_node(&s3, TEST_NS, manifest.clone());
        state.dict_read_mode = ReadMode::Whole;

        let q = serde_json::json!({
            "namespace": TEST_NS,
            "query_text": "horizon",
            "max_results": 20,
            "no_cache": true
        });
        let want = reference_ids(&writer_dir, &manifest, q.clone());
        let (status, body) = post_search(&state, q);
        assert_eq!(status, 200, "{body}");
        assert_eq!(hit_ids(&body), want);
        assert_eq!(s3.whole_gets_ending_with("/inverted.idx").len(), 2);
        assert!(s3.gets_ending_with("/inverted.prefix").is_empty());
    }

    #[test]
    fn ranged_dict_block_failure_falls_back_to_whole_inverted_idx() {
        let (s3, manifest, writer_dir) = blocked_namespace("range-fallback");
        let mut state = cold_node(&s3, TEST_NS, manifest.clone());
        // Use fast retry so the injected 500 fails promptly without waiting 3s.
        state = s3.attach_fast_retry(state);
        // Fail all 8 attempts (4 read_ranges retries * 2 SDK attempts) against
        // segment 0's ranged GET, then allow the whole-file fallback to succeed.
        let seg0 = &manifest.segments[0].segment_id.0;
        s3.fail(
            "GET",
            &format!("{seg0}/inverted.idx"),
            Fault::Status("500 Internal Server Error", "InternalError"),
            8,
        );

        let q = serde_json::json!({
            "namespace": TEST_NS,
            "query_text": "horizon",
            "max_results": 20,
            "no_cache": true
        });
        let want = reference_ids(&writer_dir, &manifest, q.clone());
        let (status, body) = post_search(&state, q);
        state.span_writes.drain(&state.cache);
        assert_eq!(status, 200, "{body}");
        assert_eq!(hit_ids(&body), want);
        assert_eq!(
            s3.whole_gets_ending_with(&format!("{seg0}/inverted.idx"))
                .len(),
            1,
            "failed ranged dict GET must fall back to whole inverted.idx for seg0"
        );
    }

    #[test]
    fn hot_segment_promotes_whole_inverted_idx_and_drops_spans() {
        let (s3, manifest, _writer_dir) = blocked_namespace("promote");
        let mut state = cold_node(&s3, TEST_NS, manifest.clone());
        state.dict_span_hydrator = DictSpanHydrator::new(
            state.data_dir.clone(),
            SpanConfig {
                coalesce_gap: 64 * 1024,
                promote_after_gets: 1,
                promote_after_bytes: 0,
            },
        );
        let ns = NamespaceId(TEST_NS.into());
        let q: kosha_core::SearchQuery =
            serde_json::from_value(serde_json::json!({"query_text": "horizon", "max_results": 10}))
                .unwrap();
        let req = Arc::new(RequestHydration::new(u64::MAX));
        let outcome = state.hydrate_segments_for_search(&ns, &manifest, &q, &req, None);
        state.span_writes.drain(&state.cache);
        assert!(outcome.missing.is_empty());

        let seg0_idx = manifest
            .segment_dir(&state.data_dir, &ns, &manifest.segments[0].segment_id)
            .join("inverted.idx");
        let seg0_spans = seg0_idx
            .parent()
            .unwrap()
            .join(format!("inverted.idx{}", span_cache::SPANS_SUFFIX));
        assert!(!seg0_idx.exists());
        assert!(seg0_spans.is_dir());

        // Drain promotion queue inline (as `kosha-dict-promote` thread does).
        let mut promoted = 0usize;
        while let Some(path) = state
            .dict_promotions
            .pop_timeout(std::time::Duration::from_millis(10))
        {
            state.promote_inverted_dict(&path);
            promoted += 1;
        }
        assert_eq!(promoted, 2);
        assert!(seg0_idx.is_file(), "promoted whole inverted.idx must exist");
        assert!(
            !seg0_spans.exists(),
            "superseded inverted.idx.spans/ must be dropped after promotion"
        );
    }

    #[test]
    fn backfill_inverted_prefix_converts_legacy_v6_segments_online() {
        // Build 2 monolithic v6 segments and upload them to FakeS3.
        let writer_dir = temp_dir("ipx-backfill-writer");
        let writer_state = AppState::new(writer_dir.clone());
        let ns = NamespaceId(TEST_NS.into());
        for seg_i in 0..2usize {
            let docs: Vec<Document> = (0..40usize)
                .map(|j| Document {
                    id: DocumentId(format!("bf-s{seg_i}-d{j:03}")),
                    fields: vec![Field::text(
                        "text",
                        format!("horizon banana quartz word_{seg_i}_{j:03}"),
                    )],
                })
                .collect();
            writer_state
                .indexer
                .index_documents(ns.clone(), docs)
                .unwrap();
            writer_state.indexer.flush_namespace(&ns).unwrap();
        }
        let manifest = writer_state.indexer.manifest_cloned(&ns).unwrap();
        assert_eq!(manifest.segments.len(), 2);
        assert!(manifest.segments.iter().all(|e| !e.inverted_prefix_index));

        let bucket_root = temp_dir("ipx-backfill-bucket");
        for entry in &manifest.segments {
            let src = writer_dir.join(TEST_NS).join(&entry.segment_id.0);
            let dst = bucket_root.join(TEST_NS).join(&entry.segment_id.0);
            fs::create_dir_all(&dst).unwrap();
            for file in fs::read_dir(&src).unwrap().flatten() {
                if file.path().is_file() {
                    fs::copy(file.path(), dst.join(file.file_name())).unwrap();
                }
            }
            assert!(!dst.join(kosha_segment::INVERTED_PREFIX_FILE).exists());
        }
        let s3 = FakeS3::start(bucket_root.clone());

        // Run online backfill via `POST /v1/admin/backfill-inverted-prefix`
        // on a cold node backed by FakeS3.
        let admin_node = cold_node(&s3, TEST_NS, manifest.clone());
        admin_node.import_manifest(&ns, manifest.clone()).unwrap();
        let body = serde_json::json!({
            "namespace": TEST_NS,
            "concurrency": 2,
            "target_block_bytes": 96,
            "wait": true,
        });
        let resp = crate::handle_backfill_inverted_prefix_route(
            body.to_string().as_bytes(),
            crate::SERVICE_TENANT,
            &admin_node,
        );
        let (_, resp_body) = resp.split_once("\r\n\r\n").unwrap();
        let resp_json: serde_json::Value = serde_json::from_str(resp_body).unwrap();
        assert_eq!(resp_json["status"], "completed", "{resp_json}");
        assert_eq!(resp_json["converted"], 2, "{resp_json}");
        assert_eq!(resp_json["failed"], 0, "{resp_json}");
        assert_eq!(resp_json["published_shards"], 1, "{resp_json}");

        // Verify updated manifest has `ipx: true` and S3 bucket has `inverted.prefix`.
        let mut updated = admin_node.indexer.manifest_cloned(&ns).unwrap();
        assert!(updated.segments.iter().all(|e| e.inverted_prefix_index));
        for entry in &updated.segments {
            assert!(bucket_root
                .join(TEST_NS)
                .join(&entry.segment_id.0)
                .join(kosha_segment::INVERTED_PREFIX_FILE)
                .is_file());
        }

        // Brand-new cold query pod serving the stripped updated manifest now
        // fetches ONLY `inverted.prefix` + ranged blocks (0 whole inverted.idx!).
        updated.segment_footers.clear();
        let s3_query = FakeS3::start(bucket_root);
        let query_node = cold_node(&s3_query, TEST_NS, updated.clone());
        let q = serde_json::json!({
            "namespace": TEST_NS,
            "query_text": "quartz",
            "max_results": 100,
            "no_cache": true,
        });
        let (status, search_body) = post_search(&query_node, q);
        assert_eq!(status, 200, "{search_body}");
        assert_eq!(hit_ids(&search_body).len(), 80);
        assert!(
            s3_query.whole_gets_ending_with("/inverted.idx").is_empty(),
            "post-backfill cold search must never fetch whole inverted.idx"
        );
        assert_eq!(s3_query.gets_ending_with("/inverted.prefix").len(), 2);
    }

    #[test]
    fn backfill_filter_columns_converts_legacy_v1_segments_online() {
        // Build 2 legacy v1 (`filters.bin`) segments with several filter fields
        // and upload them to FakeS3.
        let writer_dir = temp_dir("fc-backfill-writer");
        let writer_state = AppState::new(writer_dir.clone());
        let ns = NamespaceId(TEST_NS.into());
        for seg_i in 0..2usize {
            let docs: Vec<Document> = (0..30usize)
                .map(|j| Document {
                    id: DocumentId(format!("fc-s{seg_i}-d{j:03}")),
                    fields: vec![
                        Field::text("text", format!("quartz contract word_{seg_i}_{j:03}")),
                        Field::keyword("matterId", if j % 2 == 0 { "m1" } else { "m2" }),
                        Field::keyword("custodian", format!("custodian_{seg_i}_{j:03}")),
                        Field::keyword("unused_heavy", format!("heavy_payload_{seg_i}_{j:03}")),
                    ],
                })
                .collect();
            writer_state
                .indexer
                .index_documents(ns.clone(), docs)
                .unwrap();
            writer_state.indexer.flush_namespace(&ns).unwrap();
        }
        let manifest = writer_state.indexer.manifest_cloned(&ns).unwrap();
        assert_eq!(manifest.segments.len(), 2);

        let bucket_root = temp_dir("fc-backfill-bucket");
        for entry in &manifest.segments {
            let src = writer_dir.join(TEST_NS).join(&entry.segment_id.0);
            let dst = bucket_root.join(TEST_NS).join(&entry.segment_id.0);
            fs::create_dir_all(&dst).unwrap();
            for file in fs::read_dir(&src).unwrap().flatten() {
                if file.path().is_file() {
                    fs::copy(file.path(), dst.join(file.file_name())).unwrap();
                }
            }
            assert!(dst.join(kosha_core::FILTERS_BIN_FILE).is_file());
            assert!(!dst.join(kosha_core::FILTERS_TOC_FILE).exists());
        }
        let s3 = FakeS3::start(bucket_root.clone());

        // Run online columnar filter backfill via
        // `POST /v1/admin/backfill-offset-tables` with `mode: "filter_columns"`.
        let admin_node = cold_node(&s3, TEST_NS, manifest.clone());
        admin_node.import_manifest(&ns, manifest.clone()).unwrap();
        let body = serde_json::json!({
            "namespace": TEST_NS,
            "mode": "filter_columns",
            "concurrency": 2,
            "wait": true,
        });
        let resp = crate::handle_backfill_offset_tables(
            body.to_string().as_bytes(),
            crate::SERVICE_TENANT,
            &admin_node,
        );
        let (_, resp_body) = resp.split_once("\r\n\r\n").unwrap();
        let resp_json: serde_json::Value = serde_json::from_str(resp_body).unwrap();
        assert_eq!(resp_json["status"], "completed", "{resp_json}");
        assert_eq!(resp_json["mode"], "filter_columns", "{resp_json}");
        assert_eq!(resp_json["converted"], 2, "{resp_json}");
        assert_eq!(resp_json["failed"], 0, "{resp_json}");
        assert_eq!(resp_json["published_shards"], 1, "{resp_json}");

        let mut updated = admin_node.indexer.manifest_cloned(&ns).unwrap();
        assert_eq!(updated.footer_crc32.len(), 2);
        for entry in &updated.segments {
            let seg_dir = bucket_root.join(TEST_NS).join(&entry.segment_id.0);
            assert!(seg_dir.join(kosha_core::FILTERS_TOC_FILE).is_file());
            assert!(
                seg_dir.join(kosha_core::FILTERS_BIN_FILE).is_file(),
                "legacy filters.bin stays intact for concurrent readers"
            );
        }

        // Re-running is idempotent.
        let resp2 = crate::handle_backfill_offset_tables(
            body.to_string().as_bytes(),
            crate::SERVICE_TENANT,
            &admin_node,
        );
        let (_, resp2_body) = resp2.split_once("\r\n\r\n").unwrap();
        let resp2_json: serde_json::Value = serde_json::from_str(resp2_body).unwrap();
        assert_eq!(resp2_json["converted"], 0, "{resp2_json}");
        assert_eq!(resp2_json["skipped"], 2, "{resp2_json}");

        // Brand-new cold query pod serving the stripped updated manifest
        // hydrates ONLY `filters.toc` + the `matterId` column (ZERO `filters.bin`
        // and ZERO `custodian`/`unused_heavy` column files).
        updated.segment_footers.clear();
        let s3_query = FakeS3::start(bucket_root);
        let query_node = cold_node(&s3_query, TEST_NS, updated);
        let q = serde_json::json!({
            "namespace": TEST_NS,
            "query_text": "quartz",
            "filter": {"term": {"matterId": "m1"}},
            "max_results": 100,
            "no_cache": true,
        });
        let (status, search_body) = post_search(&query_node, q);
        assert_eq!(status, 200, "{search_body}");
        assert_eq!(hit_ids(&search_body).len(), 30);
        assert!(
            s3_query.gets_ending_with("/filters.bin").is_empty(),
            "post-backfill cold search must never fetch monolithic filters.bin"
        );
        assert_eq!(s3_query.gets_ending_with("/filters.toc").len(), 2);
        assert_eq!(
            s3_query.gets_ending_with(".col").len(),
            2,
            "must fetch only the single filtered column per segment"
        );
    }

    #[test]
    fn pipelined_field_query_skips_unused_all_and_bloom_prunes_terms() {
        // Build 2 blocked v9 segments with distinct vocabulary so seg0 has
        // "indemnity" in content__t and seg1 has "subpoena" in content__t.
        let writer_dir = temp_dir("ipx-pipe-writer");
        let bucket_root = temp_dir("ipx-pipe-bucket");
        let ns = NamespaceId(TEST_NS.into());
        let writer_state = AppState::new(writer_dir.clone());

        let seg_docs = [
            ("s0", "indemnity clinical coverage", "policy title alpha"),
            ("s1", "subpoena deposition motion", "brief title beta"),
        ];
        for (tag, content, title) in seg_docs {
            let docs: Vec<Document> = (0..30usize)
                .map(|j| Document {
                    id: DocumentId(format!("{tag}-d{j:03}")),
                    fields: vec![
                        Field::text("content__t", format!("{content} unique_{tag}_{j:03}")),
                        Field::text("title__t", format!("{title} t_{tag}_{j:03}")),
                    ],
                })
                .collect();
            writer_state
                .indexer
                .index_documents(ns.clone(), docs)
                .unwrap();
            writer_state.indexer.flush_namespace(&ns).unwrap();
        }
        let mut manifest = writer_state.indexer.manifest_cloned(&ns).unwrap();
        assert_eq!(manifest.segments.len(), 2);
        // Convert both segments to v9 blocked inverted.idx + inverted.prefix
        // and mirror them into FakeS3.
        for entry in &mut manifest.segments {
            let src = writer_dir.join(TEST_NS).join(&entry.segment_id.0);
            assert!(kosha_segment::rewrite_inverted_to_blocked(&src, Some(96))
                .expect("rewrite blocked"));
            let footer = kosha_segment::SegmentReader::read_footer(&src).unwrap();
            assert!(footer.inverted_prefix_index);
            assert!(footer.field_index.is_some());
            entry.inverted_prefix_index = true;
            manifest
                .segment_footers
                .insert(entry.segment_id.clone(), Arc::new(footer));

            let dst = bucket_root.join(TEST_NS).join(&entry.segment_id.0);
            fs::create_dir_all(&dst).unwrap();
            for file in fs::read_dir(&src).unwrap().flatten() {
                if file.path().is_file() {
                    fs::copy(file.path(), dst.join(file.file_name())).unwrap();
                }
            }
        }

        let s3 = FakeS3::start(bucket_root);
        let node = cold_node(&s3, TEST_NS, manifest);

        // 1. Prime namespace scaffolding with a warm query so both segments are
        //    open with `inverted.prefix` + `footer.json` resident.
        let (st, _) = post_search(
            &node,
            serde_json::json!({
                "namespace": TEST_NS,
                "query_text": "alpha",
                "fields": ["title__t"],
                "max_results": 10,
                "no_cache": true,
                "source_includes": [],
            }),
        );
        assert_eq!(st, 200);

        // 2. Unseen 1-word field query ("indemnity" only exists in seg0):
        //    - seg1 must be bloom-pruned (0 dict GETs, 0 posting GETs on seg1)
        //    - seg0 must NOT fetch unused `_all` dict/posting spans!
        let gets_before = s3.gets.lock().unwrap().len();
        let (st, body) = post_search(
            &node,
            serde_json::json!({
                "namespace": TEST_NS,
                "query_text": "indemnity",
                "fields": ["content__t"],
                "max_results": 50,
                "no_cache": true,
                "source_includes": [],
            }),
        );
        assert_eq!(st, 200, "{body}");
        assert_eq!(hit_ids(&body).len(), 30);
        let new_gets: Vec<String> = s3.gets.lock().unwrap()[gets_before..].to_vec();
        let dict_gets: Vec<&String> = new_gets
            .iter()
            .filter(|k| k.ends_with("/inverted.idx"))
            .collect();
        let posting_gets: Vec<&String> = new_gets
            .iter()
            .filter(|k| k.contains("/postings-") && k.ends_with(".bin"))
            .collect();
        assert!(
            dict_gets.len() <= 2,
            "expected dict GETs only for seg0's content__t (+ norms on first content__t use), got: {dict_gets:?}"
        );
        assert!(
            posting_gets.len() <= 2,
            "expected posting GETs only for seg0's content__t (+ norms), NOT seg1 or _all, got: {posting_gets:?}"
        );

        // 3. Warm repeat of the same query must make ZERO S3 GETs (presence cache hit).
        let gets_before_warm = s3.gets.lock().unwrap().len();
        let (st, body) = post_search(
            &node,
            serde_json::json!({
                "namespace": TEST_NS,
                "query_text": "indemnity",
                "fields": ["content__t"],
                "max_results": 50,
                "no_cache": true,
                "source_includes": [],
            }),
        );
        assert_eq!(st, 200, "{body}");
        assert_eq!(hit_ids(&body).len(), 30);
        assert_eq!(
            s3.gets.lock().unwrap().len(),
            gets_before_warm,
            "warm repeat must hit posting_blob_presence with 0 S3 GETs"
        );

        // 4. Composite 2-word OR query ("clinical" in seg0 only, "deposition" in
        //    seg1 only): each segment must fetch postings ONLY for the term its
        //    term_bloom admits, and return all 60 hits.
        let gets_before_comp = s3.gets.lock().unwrap().len();
        let (st, body) = post_search(
            &node,
            serde_json::json!({
                "namespace": TEST_NS,
                "query_text": "",
                "rank_by": {
                    "sum": [
                        {"bm25": {"field": "content__t", "query": "clinical deposition"}},
                        {"bm25": {"field": "title__t", "query": "clinical deposition"}}
                    ]
                },
                "max_results": 100,
                "no_cache": true,
                "source_includes": [],
            }),
        );
        assert_eq!(st, 200, "{body}");
        assert_eq!(hit_ids(&body).len(), 60);
        // Verify warm repeat of the composite query hits presence cache with 0 S3 GETs.
        let gets_after_comp = s3.gets.lock().unwrap().len();
        assert!(gets_after_comp > gets_before_comp);
        let (st, body) = post_search(
            &node,
            serde_json::json!({
                "namespace": TEST_NS,
                "query_text": "",
                "rank_by": {
                    "sum": [
                        {"bm25": {"field": "content__t", "query": "clinical deposition"}},
                        {"bm25": {"field": "title__t", "query": "clinical deposition"}}
                    ]
                },
                "max_results": 100,
                "no_cache": true,
                "source_includes": [],
            }),
        );
        assert_eq!(st, 200, "{body}");
        assert_eq!(hit_ids(&body).len(), 60);
        assert_eq!(
            s3.gets.lock().unwrap().len(),
            gets_after_comp,
            "warm composite repeat must make 0 S3 GETs"
        );
    }
}
