//! Ranged page materialization from S3 (#245, "Option B").
//!
//! A cold search hydrates only the scoring set; the documents of the
//! returned page are fetched afterwards (see
//! `kosha_query::DocStoreHydrator`). Before #245 that meant the whole
//! `doc_store.bin` (+ `doc_vectors.bin`) of every segment holding a page
//! hit, hundreds of MB to return ten documents. This module fetches just
//! the page documents' byte ranges instead:
//!
//!   1. Spans come from the open segment: `doc_store.offsets` gives each
//!      record's `(offset, length)`; for a sidecar segment the
//!      `doc_vectors.bin` header (fetched once with a ranged read of its
//!      first [`DOC_VECTORS_HEADER_PROBE`] bytes, plus the remainder if the
//!      header is longer) gives each document's vector range.
//!   2. Spans of one file closer than `coalesce_gap` are merged into one
//!      GET, and every GET of the page goes out concurrently, so a cold
//!      page costs one round trip (two for a sidecar segment's first page).
//!   3. Every fetched range is persisted into the sparse span cache
//!      (`kosha_segment::span_cache`) under the disk cache's accounting, so
//!      it counts toward `KOSHA_CACHE_MAX_BYTES` and is LRU-evictable, and
//!      a warm repeat reads it locally with zero S3 requests — the property
//!      PR #84 established and that the earlier, non-persisting ranged path
//!      lacked.
//!   4. A segment that keeps getting ranged reads (`promote_after_gets`
//!      GETs or `promote_after_bytes` bytes) is promoted: the whole file is
//!      hydrated in the background, and once it lands its spans are
//!      dropped. The whole file always wins over spans when both exist.
//!
//! Segments the ranged path cannot serve fall back to the whole file:
//! legacy segments without `doc_store.offsets` (their records are parsed
//! eagerly, so they never ask), and any segment whose ranged fetch fails.
//!
//! `KOSHA_DOC_STORE_READ_MODE=whole` restores the pre-#245 whole-file path.
#![cfg_attr(not(feature = "s3"), allow(dead_code))]

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Condvar, Mutex};

use crate::cold_read_plan::RangeReadPlan;
use crate::span_writes::SpanWriteQueue;

use kosha_cache::Cache;
use kosha_core::KoshaError;
use kosha_query::PageSegment;
use kosha_segment::span_cache::{self, SpanHolds, SpanIndex};
use kosha_segment::{
    doc_vectors_header_len, DOC_STORE_FILE, DOC_VECTORS_FILE, DOC_VECTORS_HEADER_PROBE,
};

/// How page documents are fetched (`KOSHA_DOC_STORE_READ_MODE`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ReadMode {
    /// Whole `doc_store.bin` (+ `doc_vectors.bin`) per page segment — the
    /// pre-#245 path, kept for rollback.
    Whole,
    /// Ranged GETs into the sparse span cache (#245).
    #[default]
    Ranged,
}

impl ReadMode {
    pub fn from_env() -> Self {
        Self::from_env_var("KOSHA_DOC_STORE_READ_MODE")
    }

    /// The same `whole|ranged` switch under another variable (postings use
    /// `KOSHA_POSTINGS_READ_MODE`).
    pub fn from_env_var(var: &str) -> Self {
        Self::parse_var(var, std::env::var(var).ok().as_deref())
    }

    #[cfg(test)]
    pub(crate) fn parse(raw: Option<&str>) -> Self {
        Self::parse_var("KOSHA_DOC_STORE_READ_MODE", raw)
    }

    fn parse_var(var: &str, raw: Option<&str>) -> Self {
        match raw.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
            None | Some("") | Some("ranged") => Self::Ranged,
            Some("whole") => Self::Whole,
            Some(other) => {
                eprintln!("WARN: {var}={other} not whole|ranged — using ranged");
                Self::Ranged
            }
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Whole => "whole",
            Self::Ranged => "ranged",
        }
    }
}

/// Tuning for the ranged path. A zero promotion threshold disables that
/// trigger; both zero disables promotion.
#[derive(Clone, Debug)]
pub struct SpanConfig {
    /// Spans of one file at most this far apart share a GET
    /// (`KOSHA_DOC_SPAN_COALESCE_GAP_BYTES`, default 64 KiB).
    pub coalesce_gap: u64,
    /// Promote a segment to whole-file hydration after this many ranged
    /// GETs (`KOSHA_DOC_SPAN_PROMOTE_GETS`, default 64).
    pub promote_after_gets: u64,
    /// ... or after this many ranged bytes
    /// (`KOSHA_DOC_SPAN_PROMOTE_BYTES`, default 16 MiB).
    pub promote_after_bytes: u64,
}

impl Default for SpanConfig {
    fn default() -> Self {
        Self {
            coalesce_gap: 64 * 1024,
            promote_after_gets: 64,
            promote_after_bytes: 16 * 1024 * 1024,
        }
    }
}

impl SpanConfig {
    pub fn from_env() -> Self {
        Self::from_env_prefix("KOSHA_DOC_SPAN", Self::default())
    }

    /// `{prefix}_COALESCE_GAP_BYTES`, `{prefix}_PROMOTE_GETS` and
    /// `{prefix}_PROMOTE_BYTES`, each falling back to `defaults`.
    pub fn from_env_prefix(prefix: &str, defaults: Self) -> Self {
        let get = |key: &str, default: u64| {
            std::env::var(format!("{prefix}_{key}"))
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .unwrap_or(default)
        };
        Self {
            coalesce_gap: get("COALESCE_GAP_BYTES", defaults.coalesce_gap),
            promote_after_gets: get("PROMOTE_GETS", defaults.promote_after_gets),
            promote_after_bytes: get("PROMOTE_BYTES", defaults.promote_after_bytes),
        }
    }
}

pub use crate::cold_read_plan::RangeFetcher;

/// What one query's page hydration fetched. Logged on the `search timing:`
/// line and summed into [`DocStoreReadCounters`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PageFetchStats {
    /// Sequential S3 round trips (batches of concurrent GETs) the page cost.
    pub rounds: u64,
    pub ranged_gets: u64,
    pub ranged_bytes: u64,
    pub whole_files: u64,
    pub whole_bytes: u64,
}

impl PageFetchStats {
    pub fn add(&mut self, other: &Self) {
        self.rounds += other.rounds;
        self.ranged_gets += other.ranged_gets;
        self.ranged_bytes += other.ranged_bytes;
        self.whole_files += other.whole_files;
        self.whole_bytes += other.whole_bytes;
    }
}

/// Process-lifetime totals, reported by `GET /stats` (there is no
/// `/metrics` endpoint yet, #223).
#[derive(Default)]
pub struct DocStoreReadCounters {
    ranged_gets: AtomicU64,
    ranged_bytes: AtomicU64,
    whole_files: AtomicU64,
    whole_bytes: AtomicU64,
    promotions_queued: AtomicU64,
    promotions_done: AtomicU64,
}

impl DocStoreReadCounters {
    pub fn record(&self, stats: &PageFetchStats) {
        self.ranged_gets
            .fetch_add(stats.ranged_gets, Ordering::Relaxed);
        self.ranged_bytes
            .fetch_add(stats.ranged_bytes, Ordering::Relaxed);
        self.whole_files
            .fetch_add(stats.whole_files, Ordering::Relaxed);
        self.whole_bytes
            .fetch_add(stats.whole_bytes, Ordering::Relaxed);
    }

    pub fn promotion_queued(&self) {
        self.promotions_queued.fetch_add(1, Ordering::Relaxed);
    }

    pub fn promotion_done(&self) {
        self.promotions_done.fetch_add(1, Ordering::Relaxed);
    }

    pub fn to_json(&self, mode: ReadMode) -> serde_json::Value {
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        serde_json::json!({
            "mode": mode.as_str(),
            "ranged_gets": get(&self.ranged_gets),
            "ranged_bytes": get(&self.ranged_bytes),
            "whole_files": get(&self.whole_files),
            "whole_bytes": get(&self.whole_bytes),
            "promotions_queued": get(&self.promotions_queued),
            "promotions_done": get(&self.promotions_done),
        })
    }
}

/// Result of [`SpanHydrator::hydrate`].
#[derive(Debug, Default)]
pub struct SpanOutcome {
    /// Sequential batches of ranged GETs (S3 round trips).
    pub rounds: u64,
    /// Ranged GETs issued and bytes they returned.
    pub gets: u64,
    pub bytes: u64,
    /// Segments the ranged path could not serve; the caller fetches their
    /// whole files instead.
    pub whole_fallback: Vec<PathBuf>,
    /// Why the first `whole_fallback` segment could not be served by range,
    /// for the fallback's log line. Set on the failure path only.
    pub fallback_error: Option<String>,
    /// Segments that just crossed a promotion threshold; the caller queues
    /// a background whole-file hydration and then calls
    /// [`SpanHydrator::finish_promotion`].
    pub promote: Vec<PathBuf>,
    /// A range was refused by the request's byte ceiling or the in-flight
    /// budget. Not retried as a whole-file fetch (that would be larger).
    pub shed: bool,
    /// Fetched spans the write queue could not take: readable only while
    /// held, so the caller keeps them until the page is read.
    pub held: SpanHolds,
}

#[derive(Default)]
struct Heat {
    gets: u64,
    bytes: u64,
}

/// Fetches page documents' spans into the sparse span cache and decides
/// when a segment is hot enough to promote. One per process.
pub struct SpanHydrator {
    data_dir: PathBuf,
    cfg: SpanConfig,
    heat: Mutex<HashMap<PathBuf, Heat>>,
    /// Segments with a promotion queued or running.
    promoting: Mutex<HashSet<PathBuf>>,
}

/// Where one fetched range goes once it arrives.
struct Pending {
    seg: usize,
    file: &'static str,
}

impl SpanHydrator {
    pub fn new(data_dir: PathBuf, cfg: SpanConfig) -> Self {
        Self {
            data_dir,
            cfg,
            heat: Mutex::new(HashMap::new()),
            promoting: Mutex::new(HashSet::new()),
        }
    }

    pub fn config(&self) -> &SpanConfig {
        &self.cfg
    }

    /// Ranged GETs and bytes `segment_dir` has drawn since its heat last
    /// reset — what put it over a promotion threshold, for the promotion's
    /// start line.
    pub fn heat(&self, segment_dir: &Path) -> Option<(u64, u64)> {
        let heat = self.heat.lock().unwrap();
        heat.get(segment_dir).map(|h| (h.gets, h.bytes))
    }

    fn rel(&self, segment_dir: &Path) -> Option<String> {
        segment_dir
            .strip_prefix(&self.data_dir)
            .ok()
            .map(|p| p.to_string_lossy().replace('\\', "/"))
    }

    /// Make every listed page document readable locally by fetching its
    /// spans. Two rounds at most: sidecar headers that are not local yet,
    /// then all record and vector spans of the page in one concurrent
    /// batch.
    pub fn hydrate(
        &self,
        pages: &[PageSegment<'_>],
        fetcher: &dyn RangeFetcher,
        writes: &SpanWriteQueue,
        promote_hot: bool,
    ) -> SpanOutcome {
        let mut out = SpanOutcome::default();
        let mut fallback = vec![false; pages.len()];
        let mut shed = HashSet::new();
        let mut seg_gets = vec![0u64; pages.len()];
        let mut seg_bytes = vec![0u64; pages.len()];
        let rels: Vec<Option<String>> = pages.iter().map(|p| self.rel(p.segment_dir)).collect();

        for (i, page) in pages.iter().enumerate() {
            // No offsets sidecar (legacy segment) or a segment outside the
            // data dir: nothing to range over.
            if rels[i].is_none() || page.reader.doc_store_len().is_none() {
                fallback[i] = true;
            }
        }

        // ── Round 1: sidecar headers ─────────────────────────────────────
        let header_segs: Vec<usize> = (0..pages.len())
            .filter(|&i| {
                !fallback[i] && pages[i].vectors && !pages[i].reader.has_local_doc_vectors_header()
            })
            .collect();
        if !header_segs.is_empty() {
            let targets: Vec<(&Path, &str)> = header_segs
                .iter()
                .map(|&i| (pages[i].segment_dir, rels[i].as_deref().unwrap()))
                .collect();
            let fetched = fetch_doc_vectors_headers(&targets, fetcher, writes);
            out.rounds += fetched.rounds;
            out.shed |= fetched.shed;
            for (&i, seg) in header_segs.iter().zip(fetched.segments) {
                out.gets += seg.gets;
                out.bytes += seg.bytes;
                seg_gets[i] += seg.gets;
                seg_bytes[i] += seg.bytes;
                // A shed fetch is not retried as a whole file (larger).
                fallback[i] = seg.status == HeaderStatus::Failed;
                if seg.status == HeaderStatus::Shed {
                    shed.insert(pages[i].segment_dir);
                }
            }
        }

        // ── Round 2: record + vector spans ───────────────────────────────
        let mut reqs: Vec<(String, u64, u64)> = Vec::new();
        let mut pending: Vec<Pending> = Vec::new();
        for (i, page) in pages.iter().enumerate() {
            if fallback[i] || shed.contains(page.segment_dir) {
                continue;
            }
            let reader = page.reader;
            let dir = page.segment_dir;
            let ds_whole = reader.doc_store_len().is_some_and(|len| {
                std::fs::metadata(dir.join(DOC_STORE_FILE))
                    .is_ok_and(|m| m.len() > 0 && m.len() >= len)
            });
            let dv_whole = std::fs::metadata(dir.join(DOC_VECTORS_FILE)).is_ok_and(|m| m.len() > 0);
            let ds_idx = SpanIndex::load(dir, DOC_STORE_FILE);
            let dv_idx = SpanIndex::load(dir, DOC_VECTORS_FILE);
            let mut ds_ranges = Vec::new();
            let mut dv_ranges = Vec::new();
            for &doc_seq in &page.doc_seqs {
                match reader.try_doc_span(doc_seq) {
                    Ok(Some((off, len))) => {
                        let end = off + len as u64;
                        if !ds_whole && !ds_idx.covers(off, end) {
                            ds_ranges.push((off, end));
                        }
                    }
                    // Out of range: `doc_record_full` returns `None` for it
                    // and the page skips it; nothing to fetch.
                    Ok(None) => continue,
                    Err(e) => {
                        out.fallback_error
                            .get_or_insert_with(|| format!("doc_store span: {e}"));
                        fallback[i] = true;
                        break;
                    }
                }
                // A page whose `_source` returns no sidecar field needs
                // none of its vector bytes.
                if page.vectors && reader.uses_doc_vectors() {
                    match reader.doc_vectors_span(doc_seq) {
                        Ok(Some((s, e))) => {
                            if !dv_whole && !dv_idx.covers(s, e) {
                                dv_ranges.push((s, e));
                            }
                        }
                        Ok(None) => {}
                        Err(e) => {
                            out.fallback_error
                                .get_or_insert_with(|| format!("doc_vectors span: {e}"));
                            fallback[i] = true;
                            break;
                        }
                    }
                }
            }
            if fallback[i] {
                continue;
            }
            let rel = rels[i].as_deref().unwrap();
            for (file, ranges) in [(DOC_STORE_FILE, ds_ranges), (DOC_VECTORS_FILE, dv_ranges)] {
                for (s, e) in ranges {
                    reqs.push((format!("{rel}/{file}"), s, e - s));
                    pending.push(Pending { seg: i, file });
                }
            }
        }
        if !reqs.is_empty() {
            let plan = RangeReadPlan::new(
                &reqs,
                self.cfg.coalesce_gap,
                crate::posting_spans::MAX_RANGE_BYTES,
            );
            let fetched = plan.execute(fetcher);
            out.rounds += u64::from(fetched.iter().any(|result| result.attempted));
            for fetched in fetched {
                let read = fetched.read;
                let owner = &pending[read.consumers[0]];
                out.gets += u64::from(fetched.attempted);
                seg_gets[owner.seg] += u64::from(fetched.attempted);
                match fetched.result {
                    Ok(bytes) => {
                        out.bytes += bytes.len() as u64;
                        seg_bytes[owner.seg] += bytes.len() as u64;
                        if bytes.len() as u64 == read.len {
                            if let Some(rel) = rels[owner.seg].as_deref() {
                                let dir = pages[owner.seg].segment_dir;
                                out.held.extend(
                                    writes.persist(dir, rel, owner.file, read.start, bytes),
                                );
                            }
                        } else {
                            out.fallback_error.get_or_insert_with(|| {
                                format!(
                                    "{} returned {} bytes, expected {}",
                                    owner.file,
                                    bytes.len(),
                                    read.len
                                )
                            });
                            for consumer in read.consumers {
                                fallback[pending[consumer].seg] = true;
                            }
                        }
                    }
                    Err(KoshaError::Overloaded(_)) => {
                        out.shed = true;
                        for consumer in read.consumers {
                            shed.insert(pages[pending[consumer].seg].segment_dir);
                        }
                    }
                    Err(error) => {
                        out.fallback_error
                            .get_or_insert_with(|| format!("{}: {error}", owner.file));
                        for consumer in read.consumers {
                            fallback[pending[consumer].seg] = true;
                        }
                    }
                }
            }
        }

        // ── Promotion bookkeeping ────────────────────────────────────────
        let mut heat = self.heat.lock().unwrap();
        let mut promoting = self.promoting.lock().unwrap();
        let mut whole_fallback = HashSet::new();
        for (i, page) in pages.iter().enumerate() {
            // Admission failures must not retry as larger whole-file reads.
            if shed.contains(page.segment_dir) {
                continue;
            }
            if fallback[i] {
                if whole_fallback.insert(page.segment_dir) {
                    out.whole_fallback.push(page.segment_dir.to_path_buf());
                }
                continue;
            }
            // Heat counts toward a promotion only while one would fetch
            // something: an f32 segment whose `doc_store.bin` is already
            // whole keeps reading its page vectors by range, and
            // re-promoting it would fetch nothing and drop nothing.
            if !promote_hot
                || seg_gets[i] == 0
                || !promotion_would_fetch(page.segment_dir, page.reader)
            {
                continue;
            }
            let h = heat.entry(page.segment_dir.to_path_buf()).or_default();
            h.gets += seg_gets[i];
            h.bytes += seg_bytes[i];
            let hot = (self.cfg.promote_after_gets > 0 && h.gets >= self.cfg.promote_after_gets)
                || (self.cfg.promote_after_bytes > 0 && h.bytes >= self.cfg.promote_after_bytes);
            if hot && promoting.insert(page.segment_dir.to_path_buf()) {
                out.promote.push(page.segment_dir.to_path_buf());
            }
        }
        out
    }

    /// A background whole-file hydration for `segment_dir` finished. When
    /// the whole files `landed`, the spans of each file now whole are
    /// redundant (the whole file wins every read) and are dropped from disk
    /// and from the cache's accounting — not as an eviction, so posting
    /// presence verdicts survive
    /// ([`Cache::drop_superseded_dir_unless_pinned`]). A `doc_vectors.bin`
    /// kept remote (f32 columns, see
    /// [`kosha_segment::doc_vectors_kept_whole`]) keeps its spans: they are
    /// still how its vectors are read. Either way the
    /// segment's heat resets, so a failed promotion may be retried after
    /// another threshold's worth of reads.
    pub fn finish_promotion(
        &self,
        cache: &Cache,
        writes: &SpanWriteQueue,
        segment_dir: &Path,
        landed: bool,
    ) {
        self.promoting.lock().unwrap().remove(segment_dir);
        self.heat.lock().unwrap().remove(segment_dir);
        if !landed {
            return;
        }
        let Some(rel) = self.rel(segment_dir) else {
            return;
        };
        for file in [DOC_STORE_FILE, DOC_VECTORS_FILE] {
            if !std::fs::metadata(segment_dir.join(file)).is_ok_and(|m| m.len() > 0) {
                continue;
            }
            let key = format!("{rel}/{file}{}", span_cache::SPANS_SUFFIX);
            if let Err(e) = writes.drop_superseded(cache, &key) {
                eprintln!("WARN: failed to drop span cache {key}: {e}");
            }
        }
    }
}

/// Whether promoting `segment_dir` would fetch anything: its
/// `doc_store.bin` is not whole yet, or its `doc_vectors.bin` is kept whole
/// ([`kosha_segment::doc_vectors_kept_whole`]) and is not local yet.
fn promotion_would_fetch(segment_dir: &Path, reader: &kosha_segment::SegmentReader) -> bool {
    let whole = |file: &str, len: Option<u64>| {
        std::fs::metadata(segment_dir.join(file))
            .is_ok_and(|m| m.len() > 0 && len.is_none_or(|len| m.len() >= len))
    };
    !whole(DOC_STORE_FILE, reader.doc_store_len())
        || (kosha_segment::doc_vectors_kept_whole(reader.footer())
            && !whole(DOC_VECTORS_FILE, None))
}

/// How fetching one segment's `doc_vectors.bin` header went — see
/// [`fetch_doc_vectors_headers`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeaderStatus {
    /// The header is now in the span cache.
    Cached,
    /// The object is missing, short or corrupt.
    Failed,
    /// Refused by the request's byte ceiling or the in-flight budget.
    Shed,
}

/// One segment's share of a [`fetch_doc_vectors_headers`] call.
#[derive(Debug, Clone, Copy)]
pub struct HeaderFetch {
    pub status: HeaderStatus,
    pub gets: u64,
    pub bytes: u64,
}

/// The result of [`fetch_doc_vectors_headers`]: one entry per target, in
/// order, plus the sequential rounds it took.
#[derive(Debug, Default)]
pub struct HeadersFetched {
    pub segments: Vec<HeaderFetch>,
    pub rounds: u64,
    pub shed: bool,
}

/// Whether `doc_vectors.bin`'s header is readable locally: the whole file,
/// or a span from offset 0 in the sparse span cache (only ever persisted
/// once it parsed as a complete header).
pub fn doc_vectors_header_local(segment_dir: &Path) -> bool {
    std::fs::metadata(segment_dir.join(DOC_VECTORS_FILE)).is_ok_and(|m| m.len() > 0)
        || SpanIndex::load(segment_dir, DOC_VECTORS_FILE)
            .spans()
            .iter()
            .any(|&(start, _)| start == 0)
}

/// Fetch the `doc_vectors.bin` header of each `(segment_dir, rel)` target
/// by range into the span cache — never the whole file. Two rounds at
/// most: a [`DOC_VECTORS_HEADER_PROBE`]-byte probe, then the rest of any
/// header longer than that.
pub fn fetch_doc_vectors_headers(
    targets: &[(&Path, &str)],
    fetcher: &dyn RangeFetcher,
    writes: &SpanWriteQueue,
) -> HeadersFetched {
    fetch_doc_vectors_headers_probing(targets, |_| DOC_VECTORS_HEADER_PROBE, fetcher, writes)
}

/// [`fetch_doc_vectors_headers`] with the first read of target `i` sized
/// `probe(i)` bytes: a caller that knows the header's likely length (see
/// [`kosha_segment::doc_vectors_header_estimate`]) fetches it in one round
/// instead of a probe plus the rest.
pub fn fetch_doc_vectors_headers_probing(
    targets: &[(&Path, &str)],
    probe: impl Fn(usize) -> u64,
    fetcher: &dyn RangeFetcher,
    writes: &SpanWriteQueue,
) -> HeadersFetched {
    let mut out = HeadersFetched {
        segments: vec![
            HeaderFetch {
                status: HeaderStatus::Failed,
                gets: 0,
                bytes: 0,
            };
            targets.len()
        ],
        ..Default::default()
    };
    if targets.is_empty() {
        return out;
    }
    let key = |rel: &str| format!("{rel}/{DOC_VECTORS_FILE}");
    let probe_len: Vec<u64> = (0..targets.len()).map(&probe).collect();
    let probes: Vec<(String, u64, u64)> = targets
        .iter()
        .zip(&probe_len)
        .map(|((_, rel), &len)| (key(rel), 0, len))
        .collect();
    let mut rest: Vec<(Vec<usize>, Vec<u8>, u64)> = Vec::new();
    let fetched =
        RangeReadPlan::new(&probes, 0, crate::posting_spans::MAX_RANGE_BYTES).execute(fetcher);
    out.rounds += u64::from(fetched.iter().any(|result| result.attempted));
    for fetched in fetched {
        let read = fetched.read;
        let first = read.consumers[0];
        out.segments[first].gets += u64::from(fetched.attempted);
        let prefix = match fetched.result {
            Ok(bytes) => bytes,
            Err(error) => {
                if matches!(error, KoshaError::Overloaded(_)) {
                    for &i in &read.consumers {
                        out.segments[i].status = HeaderStatus::Shed;
                    }
                    out.shed = true;
                }
                continue;
            }
        };
        out.segments[first].bytes += prefix.len() as u64;
        match doc_vectors_header_len(&prefix) {
            Ok(Ok(_)) => {
                let (dir, rel) = targets[first];
                // Publish only a validated header; all consumers of this
                // physical object now see the same cached bytes.
                writes.persist_required(dir, rel, DOC_VECTORS_FILE, 0, prefix);
                for &i in &read.consumers {
                    out.segments[i].status = HeaderStatus::Cached;
                }
            }
            // A full physical probe ending inside the header needs a second
            // round. A short probe reached EOF and is therefore corrupt.
            Ok(Err(need)) if prefix.len() as u64 == read.len => {
                rest.push((read.consumers, prefix, need));
            }
            _ => {}
        }
    }
    if rest.is_empty() {
        return out;
    }
    let reqs: Vec<(String, u64, u64)> = rest
        .iter()
        .map(|(consumers, prefix, need)| {
            (
                key(targets[consumers[0]].1),
                prefix.len() as u64,
                need - prefix.len() as u64,
            )
        })
        .collect();
    let fetched =
        RangeReadPlan::new(&reqs, 0, crate::posting_spans::MAX_RANGE_BYTES).execute(fetcher);
    out.rounds += u64::from(fetched.iter().any(|result| result.attempted));
    for fetched in fetched {
        let read = fetched.read;
        let first = rest[read.consumers[0]].0[0];
        out.segments[first].gets += u64::from(fetched.attempted);
        match fetched.result {
            Ok(bytes) => {
                out.segments[first].bytes += bytes.len() as u64;
                for consumer in read.consumers {
                    let (targets_for_read, prefix, need) = &rest[consumer];
                    let start = prefix.len() as u64;
                    // Plans can merge ranges, but each header consumes only
                    // its requested suffix, never a neighbour's bytes.
                    let offset = (start - read.start) as usize;
                    let length = (need - start) as usize;
                    let Some(suffix) = bytes.get(offset..offset.saturating_add(length)) else {
                        continue;
                    };
                    let mut complete = prefix.clone();
                    complete.extend_from_slice(suffix);
                    if matches!(doc_vectors_header_len(&complete), Ok(Ok(_))) {
                        let (dir, rel) = targets[targets_for_read[0]];
                        writes.persist_required(dir, rel, DOC_VECTORS_FILE, 0, complete);
                        for &i in targets_for_read {
                            out.segments[i].status = HeaderStatus::Cached;
                        }
                    }
                }
            }
            Err(error) => {
                if matches!(error, KoshaError::Overloaded(_)) {
                    for consumer in read.consumers {
                        for &i in &rest[consumer].0 {
                            out.segments[i].status = HeaderStatus::Shed;
                        }
                    }
                    out.shed = true;
                }
            }
        }
    }
    out
}

/// The kNN path's span fetch (`hydrate_query_spans`):
/// [`crate::posting_spans::fetch_file_spans`], except that a
/// `doc_vectors.bin` range starting at 0 — exact kNN fetching a quantized
/// column's header on demand, sized by
/// [`kosha_segment::doc_vectors_header_estimate`] — goes through
/// [`fetch_doc_vectors_headers_probing`] with that size as its probe. That
/// path persists the span only once it parses as a complete header, reads
/// the rest when the estimate falls short, and accepts a short read at EOF
/// (a file smaller than the estimate). [`doc_vectors_header_local`] takes
/// any span from 0 as the header, so an unvalidated short one would stop
/// every later header fetch for the segment.
pub fn fetch_query_file_spans(
    files: &[crate::posting_spans::FileSpans<'_>],
    coalesce_gap: u64,
    fetcher: &dyn RangeFetcher,
    writes: &SpanWriteQueue,
    shared: Option<&crate::shared_vector_reads::SharedVectorReads>,
    deadline: Option<std::time::Instant>,
) -> (Vec<crate::posting_spans::FileSpanOutcome>, u64) {
    use crate::posting_spans::{fetch_file_spans, FileSpans};
    let mut targets = Vec::new();
    let mut probes = Vec::new();
    for (idx, f) in files.iter().enumerate() {
        if f.file == DOC_VECTORS_FILE {
            if let Some(end) = f
                .ranges
                .iter()
                .filter(|&&(s, e)| s == 0 && e > 0)
                .map(|&(_, e)| e)
                .max()
            {
                targets.push((f.segment_dir, f.rel.as_str()));
                probes.push((idx, end));
            }
        }
    }
    if targets.is_empty() {
        return fetch_file_spans(files, coalesce_gap, fetcher, writes, shared, deadline);
    }

    // Keep the original file order so the two batches share outcome indices.
    let mut ranges: Vec<_> = files
        .iter()
        .map(|f| std::borrow::Cow::Borrowed(f.ranges))
        .collect();
    for &(idx, _) in &probes {
        ranges[idx].to_mut().retain(|r| r.0 != 0);
    }
    let rest: Vec<_> = files
        .iter()
        .zip(&ranges)
        .map(|(f, ranges)| FileSpans {
            rel: f.rel.clone(),
            segment_dir: f.segment_dir,
            file: f.file,
            ranges,
        })
        .collect();
    let (mut outcomes, dispatches) =
        fetch_file_spans(&rest, coalesce_gap, fetcher, writes, shared, deadline);
    let headers = fetch_doc_vectors_headers_probing(&targets, |i| probes[i].1, fetcher, writes);
    for ((idx, _), fetched) in probes.into_iter().zip(headers.segments) {
        let out = &mut outcomes[idx];
        out.gets += fetched.gets;
        out.bytes += fetched.bytes;
        match fetched.status {
            HeaderStatus::Cached => {}
            HeaderStatus::Shed => out.shed = true,
            HeaderStatus::Failed => {
                out.failed = true;
                out.error.get_or_insert_with(|| {
                    format!("{DOC_VECTORS_FILE} header missing, short or corrupt")
                });
            }
        }
    }
    (outcomes, dispatches + headers.rounds)
}

/// Segments waiting for a background whole-file promotion. FIFO; the
/// [`SpanHydrator`] already dedups, so a segment is queued at most once at
/// a time.
#[derive(Default)]
pub struct PromotionQueue {
    queue: Mutex<VecDeque<PathBuf>>,
    cv: Condvar,
}

impl PromotionQueue {
    pub fn push(&self, segment_dir: PathBuf) {
        self.queue.lock().unwrap().push_back(segment_dir);
        self.cv.notify_one();
    }

    /// The next queued segment, waiting up to `timeout` for one.
    pub fn pop_timeout(&self, timeout: std::time::Duration) -> Option<PathBuf> {
        let q = self.queue.lock().unwrap();
        let (mut q, _) = self
            .cv
            .wait_timeout_while(q, timeout, |q| q.is_empty())
            .unwrap();
        q.pop_front()
    }

    pub fn len(&self) -> usize {
        self.queue.lock().unwrap().len()
    }
}

/// [`RangeFetcher`] over S3 ranged GETs, charged to one request's
/// accountant and the process-wide in-flight byte budget.
#[cfg(feature = "s3")]
pub struct S3RangeFetcher<'a> {
    pub s3: &'a crate::s3_storage::S3Storage,
    pub concurrency: usize,
    pub budget: &'a std::sync::Arc<crate::hydration_budget::HydrationBudget>,
    pub request: &'a std::sync::Arc<crate::hydration_budget::RequestHydration>,
}

#[cfg(feature = "s3")]
impl RangeFetcher for S3RangeFetcher<'_> {
    fn fetch(&self, ranges: &[(String, u64, u64)]) -> Vec<Result<Vec<u8>, KoshaError>> {
        self.s3
            .read_ranges(ranges, self.concurrency, Some(self.budget), self.request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use kosha_core::{
        Bm25Params, DocumentId, Field, Manifest, ManifestEntry, NamespaceId, SearchQuery, SegmentId,
    };
    use kosha_query::Searcher;
    use kosha_segment::{SegmentReader, SegmentWriter};

    /// A fake object store over a local copy of the segments, counting
    /// every GET and the bytes it returns — the "counting fake S3" #245
    /// asks for. Ranges past EOF come back short, like S3.
    struct CountingStore {
        root: PathBuf,
        gets: AtomicU64,
        bytes: AtomicU64,
        fail: bool,
    }

    impl CountingStore {
        fn new(root: PathBuf) -> Self {
            Self {
                root,
                gets: AtomicU64::new(0),
                bytes: AtomicU64::new(0),
                fail: false,
            }
        }
        fn gets(&self) -> u64 {
            self.gets.load(Ordering::SeqCst)
        }
        fn bytes(&self) -> u64 {
            self.bytes.load(Ordering::SeqCst)
        }
    }

    impl RangeFetcher for CountingStore {
        fn fetch(&self, ranges: &[(String, u64, u64)]) -> Vec<Result<Vec<u8>, KoshaError>> {
            ranges
                .iter()
                .map(|(key, off, len)| {
                    self.gets.fetch_add(1, Ordering::SeqCst);
                    if self.fail {
                        return Err(KoshaError::NotFound("injected".into()));
                    }
                    let all = std::fs::read(self.root.join(key))?;
                    let start = (*off as usize).min(all.len());
                    let end = (*off + *len).min(all.len() as u64) as usize;
                    self.bytes.fetch_add((end - start) as u64, Ordering::SeqCst);
                    Ok(all[start..end].to_vec())
                })
                .collect()
        }
    }

    struct Fixture {
        root: PathBuf,
        data: PathBuf,
        remote: PathBuf,
        ns: NamespaceId,
        manifest: Manifest,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    fn scratch(name: &str) -> PathBuf {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "kosha-doc-spans-{name}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// `segs` segments of `docs` documents with ~1 KB of text each. Docs
    /// whose index satisfies `needle(i)` contain the word "needle". With
    /// `vectors`, every doc also carries a 64-dim sidecar vector. The
    /// "remote" copy keeps everything; the local data dir keeps only the
    /// scoring set (no `doc_store.bin` / `doc_vectors.bin`), the state a
    /// cold query leaves.
    fn fixture(
        name: &str,
        segs: usize,
        docs: usize,
        vectors: bool,
        needle: impl Fn(usize) -> bool,
    ) -> Fixture {
        fixture_with(name, segs, docs, vectors, |_| false, needle)
    }

    /// [`fixture`] where segment `s` gets a zstd doc store (research #388)
    /// when `zstd(s)`.
    fn fixture_with(
        name: &str,
        segs: usize,
        docs: usize,
        vectors: bool,
        zstd: impl Fn(usize) -> bool,
        needle: impl Fn(usize) -> bool,
    ) -> Fixture {
        let root = scratch(name);
        let data = root.join("data");
        let remote = root.join("remote");
        let ns = NamespaceId("ns".into());
        let mut entries = Vec::new();
        for s in 0..segs {
            let id = SegmentId(format!("s{s}"));
            let remote_dir = remote.join(&ns.0).join(&id.0);
            let mut w = SegmentWriter::new(id.clone(), remote_dir.clone())
                .with_doc_store_zstd(zstd(s).then(kosha_segment::DocStoreZstdConfig::default));
            for i in 0..docs {
                let word = if needle(i) { "needle" } else { "hay" };
                let filler = format!(" filler{s}x{i}").repeat(60);
                let mut fields = vec![Field::text("t", format!("{word} {i}{filler}"))];
                if vectors {
                    fields.push(Field::vector(
                        "emb",
                        (0..64).map(|d| (i * 64 + d) as f32 * 0.5).collect(),
                    ));
                }
                w.add_document(DocumentId(format!("s{s}-d{i}")), fields);
            }
            w.finalize(Bm25Params::default()).unwrap();
            let local_dir = data.join(&ns.0).join(&id.0);
            std::fs::create_dir_all(&local_dir).unwrap();
            for entry in std::fs::read_dir(&remote_dir).unwrap().flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if name == DOC_STORE_FILE || name == DOC_VECTORS_FILE || entry.path().is_dir() {
                    continue;
                }
                std::fs::copy(entry.path(), local_dir.join(&name)).unwrap();
            }
            entries.push(ManifestEntry {
                segment_id: id,
                doc_count: docs as u32,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
                key_bounds: None,
                arrival: None,
                level: None,
                row_ids: None,
            });
        }
        Fixture {
            root,
            data,
            remote,
            ns,
            manifest: Manifest {
                version: 1,
                segments: entries,
                segment_footers: Default::default(),
                footer_crc32: Default::default(),
                wal_checkpoint: 0,
                wal_origin: None,
                tombstones: Default::default(),
                deletion_vectors: Default::default(),
                deletion_snapshot: None,
                schema: None,
                retired: Default::default(),
                shards: None,
                branch: None,
                ..Default::default()
            },
        }
    }

    fn query(text: &str, k: usize) -> SearchQuery {
        serde_json::from_value(serde_json::json!({"query_text": text, "max_results": k})).unwrap()
    }

    /// [`SpanHydrator::hydrate`] with its span writes done before it
    /// returns, as the background writer would do them.
    fn hydrate_now(
        hydrator: &SpanHydrator,
        pages: &[PageSegment<'_>],
        store: &dyn RangeFetcher,
        cache: &Cache,
    ) -> SpanOutcome {
        let writes = SpanWriteQueue::new(
            crate::span_writes::SPAN_WRITE_QUEUE_BYTES,
            crate::span_writes::SPAN_HELD_BYTES,
        );
        let o = hydrator.hydrate(pages, store, &writes, true);
        writes.drain(cache);
        o
    }

    /// [`fetch_doc_vectors_headers_probing`], likewise.
    fn headers_probing_now(
        targets: &[(&Path, &str)],
        probe: impl Fn(usize) -> u64,
        store: &dyn RangeFetcher,
        cache: &Cache,
    ) -> HeadersFetched {
        let writes = SpanWriteQueue::new(
            crate::span_writes::SPAN_WRITE_QUEUE_BYTES,
            crate::span_writes::SPAN_HELD_BYTES,
        );
        let o = fetch_doc_vectors_headers_probing(targets, probe, store, &writes);
        writes.drain(cache);
        o
    }

    /// [`fetch_query_file_spans`] with its span writes done before it
    /// returns.
    fn query_spans_now(
        seg: &Path,
        rel: &str,
        ranges: &[(u64, u64)],
        store: &dyn RangeFetcher,
        cache: &Cache,
    ) -> crate::posting_spans::FileSpanOutcome {
        let writes = SpanWriteQueue::new(
            crate::span_writes::SPAN_WRITE_QUEUE_BYTES,
            crate::span_writes::SPAN_HELD_BYTES,
        );
        let (mut outcomes, _) = fetch_query_file_spans(
            &[crate::posting_spans::FileSpans {
                rel: rel.into(),
                segment_dir: seg,
                file: DOC_VECTORS_FILE,
                ranges,
            }],
            64 * 1024,
            store,
            &writes,
            None,
            None,
        );
        writes.drain(cache);
        outcomes.remove(0)
    }

    /// Every span from offset 0 of `seg`'s `doc_vectors.bin` parses as a
    /// complete header (what [`doc_vectors_header_local`] assumes).
    fn every_header_span_is_complete(seg: &Path) -> bool {
        let index = SpanIndex::load(seg, DOC_VECTORS_FILE);
        let starts: Vec<(u64, u64)> = index
            .spans()
            .iter()
            .copied()
            .filter(|&(s, _)| s == 0)
            .collect();
        !starts.is_empty()
            && starts.iter().all(|&(s, e)| {
                let bytes = index.read(s, e).unwrap();
                matches!(doc_vectors_header_len(&bytes), Ok(Ok(_)))
            })
    }

    /// An on-demand header fetch whose estimate falls short of the header
    /// (#F1: a document repeating a vector field gives more entries than
    /// the footer bound) must not persist the partial prefix: it reads the
    /// rest and persists only the complete header.
    #[test]
    fn on_demand_header_fetch_never_persists_a_partial_header() {
        let f = fixture("hdr-short", 1, 6000, true, |_| false);
        let rel = format!("{}/s0", f.ns.0);
        let seg = f.data.join(&rel);
        let remote = std::fs::read(f.remote.join(&rel).join(DOC_VECTORS_FILE)).unwrap();
        let header_len = doc_vectors_header_len(&remote).unwrap().unwrap();
        let short = header_len / 2;
        let store = CountingStore::new(f.remote.clone());
        let cache = Cache::new(f.data.clone());
        let o = query_spans_now(&seg, &rel, &[(0, short)], &store, &cache);
        assert!(!o.failed && !o.shed, "{:?}", o.error);
        assert_eq!(store.gets(), 2, "probe + the rest of the header");
        assert!(doc_vectors_header_local(&seg));
        assert!(
            every_header_span_is_complete(&seg),
            "a partial header was persisted"
        );
    }

    /// An estimate past the end of a small `doc_vectors.bin` (the 64 KiB
    /// floor): the short read at EOF is the whole header, and it is cached.
    #[test]
    fn on_demand_header_fetch_accepts_a_file_smaller_than_the_estimate() {
        let f = fixture("hdr-small", 1, 5, true, |_| false);
        let rel = format!("{}/s0", f.ns.0);
        let seg = f.data.join(&rel);
        let dv_len = std::fs::metadata(f.remote.join(&rel).join(DOC_VECTORS_FILE))
            .unwrap()
            .len();
        assert!(dv_len < DOC_VECTORS_HEADER_PROBE);
        let store = CountingStore::new(f.remote.clone());
        let cache = Cache::new(f.data.clone());
        let o = query_spans_now(&seg, &rel, &[(0, DOC_VECTORS_HEADER_PROBE)], &store, &cache);
        assert!(!o.failed && !o.shed, "{:?}", o.error);
        assert!(every_header_span_is_complete(&seg));
    }

    #[test]
    fn on_demand_header_fetch_preserves_mixed_batch_order() {
        use crate::posting_spans::FileSpans;
        let f = fixture("hdr-mixed", 1, 5, true, |_| false);
        let rel = format!("{}/s0", f.ns.0);
        let seg = f.data.join(&rel);
        let store = CountingStore::new(f.remote.clone());
        let writes = SpanWriteQueue::new(
            crate::span_writes::SPAN_WRITE_QUEUE_BYTES,
            crate::span_writes::SPAN_HELD_BYTES,
        );
        let files = [
            FileSpans {
                rel: rel.clone(),
                segment_dir: &seg,
                file: "missing.idx",
                ranges: &[(0, 32)],
            },
            FileSpans {
                rel,
                segment_dir: &seg,
                file: DOC_VECTORS_FILE,
                ranges: &[(0, DOC_VECTORS_HEADER_PROBE)],
            },
        ];
        let (out, dispatches) = fetch_query_file_spans(&files, 0, &store, &writes, None, None);
        writes.drain(&Cache::new(f.data.clone()));
        assert_eq!(dispatches, 2);
        assert!(out[0].failed);
        assert!(!out[1].failed && !out[1].shed);
        assert_eq!(out[1].gets, 1);
        assert!(every_header_span_is_complete(&seg));
    }

    fn headers_now(
        targets: &[(&Path, &str)],
        store: &dyn RangeFetcher,
        cache: &Cache,
    ) -> HeadersFetched {
        headers_probing_now(targets, |_| DOC_VECTORS_HEADER_PROBE, store, cache)
    }

    /// Run one search whose page hydration goes through `hydrator`,
    /// returning the result and the summed outcome.
    fn search(
        f: &Fixture,
        searcher: &Searcher,
        hydrator: &SpanHydrator,
        store: &CountingStore,
        cache: &Cache,
        q: &SearchQuery,
    ) -> (kosha_core::SearchResult, SpanOutcome, usize) {
        let outcome = Mutex::new(SpanOutcome::default());
        let calls = Mutex::new(0usize);
        let ensure = |pages: &[PageSegment<'_>]| {
            *calls.lock().unwrap() += 1;
            let o = hydrate_now(hydrator, pages, store, cache);
            let mut acc = outcome.lock().unwrap();
            acc.gets += o.gets;
            acc.bytes += o.bytes;
            acc.whole_fallback.extend(o.whole_fallback);
            acc.promote.extend(o.promote);
        };
        let (result, _) = searcher
            .search_with_doc_store_hydrator(&f.ns, &f.manifest, q, None, Some(&ensure))
            .expect("search must materialize its page");
        (
            result,
            outcome.into_inner().unwrap(),
            calls.into_inner().unwrap(),
        )
    }

    fn doc_store_size(f: &Fixture, seg: usize) -> u64 {
        std::fs::metadata(
            f.remote
                .join(&f.ns.0)
                .join(format!("s{seg}"))
                .join(DOC_STORE_FILE),
        )
        .unwrap()
        .len()
    }

    #[test]
    fn read_mode_parses_with_ranged_default() {
        assert_eq!(ReadMode::parse(None), ReadMode::Ranged);
        assert_eq!(ReadMode::parse(Some("WHOLE")), ReadMode::Whole);
        assert_eq!(ReadMode::parse(Some(" ranged ")), ReadMode::Ranged);
        assert_eq!(ReadMode::parse(Some("bogus")), ReadMode::Ranged);
    }

    /// Acceptance (#245): a cold top-10 query makes about one GET per page
    /// segment and fetches a small fraction of the doc store; the warm
    /// repeat makes zero GETs (the PR #84 regression guard).
    #[test]
    fn cold_page_is_one_get_per_segment_and_warm_repeat_is_free() {
        // Hits cluster in docs 1000..1004 of each segment, ~5 KB apart.
        let f = fixture("cold", 3, 2000, false, |i| (1000..1004).contains(&i));
        let store = CountingStore::new(f.remote.clone());
        let cache = Cache::new(f.data.clone());
        let scoring_set = cache.total_size();
        let hydrator = SpanHydrator::new(f.data.clone(), SpanConfig::default());
        let searcher = Searcher::new(f.data.clone());
        let q = query("needle", 10);

        let (r, o, calls) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(r.results.len(), 10);
        for doc in &r.results {
            let (seg, i) = doc.doc_id.0.split_once("-d").unwrap();
            assert!(doc.fields[0]
                .value
                .starts_with(&format!("needle {i} filler{}", &seg[1..])));
        }
        assert_eq!(calls, 1);
        let page_segments = 3;
        assert_eq!(
            store.gets(),
            page_segments,
            "one coalesced GET per page segment"
        );
        assert_eq!(o.gets, store.gets());
        assert_eq!(o.bytes, store.bytes());
        let total: u64 = (0..3).map(|s| doc_store_size(&f, s)).sum();
        println!(
            "cold top-10: {} GETs, {} bytes ranged vs {total} bytes of doc_store.bin",
            store.gets(),
            store.bytes()
        );
        assert!(
            store.bytes() * 50 < total,
            "fetched {} of {total} doc-store bytes",
            store.bytes()
        );
        assert!(o.whole_fallback.is_empty());
        // Never a partial file at the real path; spans are counted by the
        // disk cache.
        for s in 0..3 {
            let seg = f.data.join(&f.ns.0).join(format!("s{s}"));
            assert!(!seg.join(DOC_STORE_FILE).exists());
            assert!(!SpanIndex::load(&seg, DOC_STORE_FILE).is_empty());
        }
        assert_eq!(cache.total_size() - scoring_set, store.bytes());

        // Warm repeat, same process and a fresh one (spans are on disk).
        let (r2, _, calls2) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(r2.results.len(), 10);
        assert_eq!(calls2, 0, "every page document is local");
        assert_eq!(store.gets(), page_segments, "warm repeat makes zero GETs");
        let restarted = Searcher::new(f.data.clone());
        let (r3, _, calls3) = search(&f, &restarted, &hydrator, &store, &cache, &q);
        assert_eq!(r3.results.len(), 10);
        assert_eq!(calls3, 0);
        assert_eq!(store.gets(), page_segments);
    }

    #[test]
    fn duplicate_pages_share_record_and_vector_reads() {
        let f = fixture("shared-page-plan", 1, 1000, true, |_| true);
        let store = CountingStore::new(f.remote.clone());
        let cache = Cache::new(f.data.clone());
        let hydrator = SpanHydrator::new(f.data.clone(), SpanConfig::default());
        let seg = f.data.join(&f.ns.0).join("s0");
        let reader = SegmentReader::open(seg.clone()).unwrap();
        let pages = [
            PageSegment {
                segment_dir: &seg,
                reader: &reader,
                doc_seqs: vec![900, 901],
                vectors: true,
            },
            PageSegment {
                segment_dir: &seg,
                reader: &reader,
                doc_seqs: vec![901, 902],
                vectors: true,
            },
        ];
        let out = hydrate_now(&hydrator, &pages, &store, &cache);
        assert!(out.whole_fallback.is_empty());
        assert_eq!(
            out.rounds, 2,
            "header dependency, then records and vectors together"
        );
        assert_eq!(
            store.gets(),
            3,
            "one header, one record range and one vector range per object"
        );
        assert_eq!(out.gets, store.gets(), "charge physical reads once");
        assert_eq!(out.bytes, store.bytes());
        for seq in 900..903 {
            let record = reader.doc_record_full(seq).unwrap().unwrap();
            assert_eq!(record.doc_id.0, format!("s0-d{seq}"));
            let embedding = record
                .fields
                .iter()
                .find(|field| field.name == "emb")
                .unwrap();
            let actual: Vec<f32> = serde_json::from_str(&embedding.value).unwrap();
            let expected: Vec<f32> = (0..64).map(|d| (seq * 64 + d) as f32 * 0.5).collect();
            assert_eq!(actual, expected);
        }
        let before = store.gets();
        let warm = hydrate_now(&hydrator, &pages, &store, &cache);
        assert_eq!(warm.gets, 0);
        assert_eq!(
            store.gets(),
            before,
            "overlapping consumers reuse persisted spans"
        );
    }

    #[test]
    fn one_failed_shared_page_read_has_one_whole_file_fallback() {
        let f = fixture("failed-shared-page-plan", 1, 20, false, |_| true);
        let mut store = CountingStore::new(f.remote.clone());
        store.fail = true;
        let cache = Cache::new(f.data.clone());
        let hydrator = SpanHydrator::new(f.data.clone(), SpanConfig::default());
        let seg = f.data.join(&f.ns.0).join("s0");
        let reader = SegmentReader::open(seg.clone()).unwrap();
        let pages = [
            PageSegment {
                segment_dir: &seg,
                reader: &reader,
                doc_seqs: vec![0, 1],
                vectors: false,
            },
            PageSegment {
                segment_dir: &seg,
                reader: &reader,
                doc_seqs: vec![1, 2],
                vectors: false,
            },
        ];
        let out = hydrate_now(&hydrator, &pages, &store, &cache);
        assert_eq!(store.gets(), 1);
        assert_eq!(out.gets, 1);
        assert_eq!(out.whole_fallback, vec![seg.clone()]);
        assert!(out.fallback_error.is_some());
        assert!(out.promote.is_empty());
        assert!(SpanIndex::load(&seg, DOC_STORE_FILE).is_empty());
    }

    #[test]
    fn shared_shed_header_does_not_fetch_data_or_fall_back() {
        struct ShedStore(AtomicU64);
        impl RangeFetcher for ShedStore {
            fn fetch(&self, ranges: &[(String, u64, u64)]) -> Vec<Result<Vec<u8>, KoshaError>> {
                ranges
                    .iter()
                    .map(|_| {
                        self.0.fetch_add(1, Ordering::SeqCst);
                        Err(KoshaError::Overloaded("injected admission failure".into()))
                    })
                    .collect()
            }
        }
        let f = fixture("shed-shared-page-plan", 1, 20, true, |_| true);
        let store = ShedStore(AtomicU64::new(0));
        let cache = Cache::new(f.data.clone());
        let hydrator = SpanHydrator::new(f.data.clone(), SpanConfig::default());
        let seg = f.data.join(&f.ns.0).join("s0");
        let reader = SegmentReader::open(seg.clone()).unwrap();
        let pages: Vec<_> = (0..2)
            .map(|i| PageSegment {
                segment_dir: &seg,
                reader: &reader,
                doc_seqs: vec![0, 1],
                vectors: i == 0,
            })
            .collect();
        let out = hydrate_now(&hydrator, &pages, &store, &cache);
        assert!(out.shed);
        assert_eq!(out.rounds, 1);
        assert_eq!(out.gets, 1);
        assert_eq!(store.0.load(Ordering::SeqCst), 1);
        assert!(out.whole_fallback.is_empty());
        assert!(out.promote.is_empty());
        assert!(SpanIndex::load(&seg, DOC_STORE_FILE).is_empty());
    }

    #[test]
    fn shed_page_blocks_sibling_fallback_and_promotion() {
        struct PartialShedStore {
            inner: CountingStore,
            fail_sibling: bool,
        }
        impl RangeFetcher for PartialShedStore {
            fn fetch(&self, ranges: &[(String, u64, u64)]) -> Vec<Result<Vec<u8>, KoshaError>> {
                let mut results = self.inner.fetch(ranges);
                assert_eq!(results.len(), 2, "disjoint page reads remain separate");
                results[0] = Err(KoshaError::Overloaded("injected admission failure".into()));
                if self.fail_sibling {
                    results[1] = Err(KoshaError::NotFound("injected sibling failure".into()));
                }
                results
            }
        }
        for fail_sibling in [false, true] {
            let f = fixture("shed-sibling-page", 1, 20, false, |_| true);
            let store = PartialShedStore {
                inner: CountingStore::new(f.remote.clone()),
                fail_sibling,
            };
            let cache = Cache::new(f.data.clone());
            let hydrator = SpanHydrator::new(
                f.data.clone(),
                SpanConfig {
                    coalesce_gap: 0,
                    promote_after_gets: 1,
                    ..SpanConfig::default()
                },
            );
            let seg = f.data.join(&f.ns.0).join("s0");
            let reader = SegmentReader::open(seg.clone()).unwrap();
            let pages: Vec<_> = [0, 19]
                .into_iter()
                .map(|seq| PageSegment {
                    segment_dir: &seg,
                    reader: &reader,
                    doc_seqs: vec![seq],
                    vectors: false,
                })
                .collect();
            let out = hydrate_now(&hydrator, &pages, &store, &cache);
            assert!(out.shed);
            assert_eq!(out.gets, 2);
            assert!(out.whole_fallback.is_empty());
            assert!(out.promote.is_empty());
            if !fail_sibling {
                assert_eq!(
                    reader.doc_record_full(19).unwrap().unwrap().doc_id.0,
                    "s0-d19"
                );
            }
        }
    }

    #[test]
    fn coalescing_gap_controls_gets_per_segment() {
        // Four hits spread ~250 KB apart in one segment.
        let f = fixture("gap", 1, 1000, false, |i| i % 250 == 3);
        let q = query("needle", 10);
        for (gap, want) in [(0u64, 4u64), (u64::MAX / 4, 1)] {
            let data = f.data.join(&f.ns.0).join("s0");
            let _ = std::fs::remove_dir_all(span_cache::spans_dir(&data, DOC_STORE_FILE));
            let store = CountingStore::new(f.remote.clone());
            let cache = Cache::new(f.data.clone());
            let cfg = SpanConfig {
                coalesce_gap: gap,
                ..SpanConfig::default()
            };
            let hydrator = SpanHydrator::new(f.data.clone(), cfg);
            let searcher = Searcher::new(f.data.clone());
            let (r, _, _) = search(&f, &searcher, &hydrator, &store, &cache, &q);
            assert_eq!(r.results.len(), 4);
            assert_eq!(store.gets(), want, "gap {gap}");
        }
    }

    /// Sidecar segments (#243): the vectors header is fetched by a ranged
    /// read, then each page doc's vectors along with its record; vectors
    /// come back intact, and the warm repeat is free.
    #[test]
    fn sidecar_vectors_are_served_from_spans() {
        let f = fixture("sidecar", 2, 6000, true, |i| i == 5500 || i == 5501);
        let seg0 = f.remote.join(&f.ns.0).join("s0");
        assert!(
            seg0.join(DOC_VECTORS_FILE).exists(),
            "fixture must write a sidecar"
        );
        let dv_size = std::fs::metadata(seg0.join(DOC_VECTORS_FILE))
            .unwrap()
            .len();
        // 6000 entries x 12 B: a header longer than one probe.
        const { assert!(6000 * 12 > DOC_VECTORS_HEADER_PROBE) };
        let store = CountingStore::new(f.remote.clone());
        let cache = Cache::new(f.data.clone());
        let hydrator = SpanHydrator::new(f.data.clone(), SpanConfig::default());
        let searcher = Searcher::new(f.data.clone());
        let q = query("needle", 10);

        let (r, o, _) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(r.results.len(), 4);
        for doc in &r.results {
            let i: usize = doc.doc_id.0.split_once("-d").unwrap().1.parse().unwrap();
            let emb = doc.fields.iter().find(|fl| fl.name == "emb").unwrap();
            let v: Vec<f32> = serde_json::from_str(&emb.value).unwrap();
            assert_eq!(
                v,
                (0..64)
                    .map(|d| (i * 64 + d) as f32 * 0.5)
                    .collect::<Vec<_>>()
            );
        }
        // Per segment: header probe + header rest + one record GET + one
        // vector GET.
        assert_eq!(store.gets(), 2 * 4);
        let ds_size = doc_store_size(&f, 0) + doc_store_size(&f, 1);
        println!(
            "cold sidecar page: {} GETs, {} bytes ranged vs {} bytes of doc_store.bin + \
             doc_vectors.bin",
            store.gets(),
            store.bytes(),
            ds_size + 2 * dv_size
        );
        assert!(o.whole_fallback.is_empty());
        assert!(
            store.bytes() * 5 < 2 * dv_size,
            "fetched {} bytes",
            store.bytes()
        );
        for s in 0..2 {
            let seg = f.data.join(&f.ns.0).join(format!("s{s}"));
            assert!(!seg.join(DOC_VECTORS_FILE).exists());
        }

        let before = store.gets();
        let (r2, _, calls) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(r2.results.len(), 4);
        assert_eq!(calls, 0);
        assert_eq!(store.gets(), before);
    }

    /// A `doc_vectors.bin` header is never dropped, even with a span write
    /// queue that can take nothing: completeness checks
    /// (`doc_vectors_header_local`) and single-flight waiters read it after
    /// the fetching request is done, so it must count as local until it
    /// lands on disk.
    #[test]
    fn a_full_write_queue_never_drops_a_header() {
        let f = fixture("dv-required", 1, 40, true, |_| false);
        let seg = f.data.join(&f.ns.0).join("s0");
        let store = CountingStore::new(f.remote.clone());
        let full = SpanWriteQueue::new(0, 0);
        let fetched = fetch_doc_vectors_headers(&[(&seg, "ns/s0")], &store, &full);
        assert_eq!(fetched.segments[0].status, HeaderStatus::Cached);
        assert!(doc_vectors_header_local(&seg), "local while queued");
        assert!(full.queued_bytes() > 0);
        assert_eq!(full.stats().dropped, 0);
        let cache = Cache::new(f.data.clone());
        full.drain(&cache);
        assert!(doc_vectors_header_local(&seg), "and on disk after");
    }

    /// A header longer than the fixed probe takes two rounds; sized from
    /// the footer (`doc_vectors_header_estimate`) it takes one, and an
    /// estimate past the end of a small file still lands the header.
    #[test]
    fn footer_sized_header_probe_is_one_round() {
        for (docs, fixed_rounds) in [(6000, 2), (40, 1)] {
            let f = fixture("dv-probe", 1, docs, true, |_| false);
            let seg = f.data.join(&f.ns.0).join("s0");
            let footer = SegmentReader::read_footer(&seg).unwrap();
            let estimate = kosha_segment::doc_vectors_header_estimate(&footer);
            let cache = Cache::new(f.data.clone());

            let store = CountingStore::new(f.remote.clone());
            let fixed = headers_now(&[(&seg, "ns/s0")], &store, &cache);
            assert_eq!(fixed.rounds, fixed_rounds, "{docs} docs");
            std::fs::remove_dir_all(span_cache::spans_dir(&seg, DOC_VECTORS_FILE)).unwrap();
            assert!(!doc_vectors_header_local(&seg));

            let store = CountingStore::new(f.remote.clone());
            let sized = headers_probing_now(&[(&seg, "ns/s0")], |_| estimate, &store, &cache);
            assert_eq!(sized.segments[0].status, HeaderStatus::Cached);
            assert_eq!(sized.rounds, 1, "{docs} docs");
            assert_eq!(store.gets(), 1);
            assert!(doc_vectors_header_local(&seg));
            assert!(!seg.join(DOC_VECTORS_FILE).exists());
        }
    }

    /// A page whose `_source` excludes the embedding (as every Decover
    /// search does) needs no sidecar bytes: no header probe, no vector
    /// span, one record GET per segment — and the warm repeat is free.
    #[test]
    fn page_excluding_the_vector_fetches_nothing_of_doc_vectors() {
        let f = fixture("sidecar-excluded", 2, 6000, true, |i| {
            i == 5500 || i == 5501
        });
        let store = CountingStore::new(f.remote.clone());
        let cache = Cache::new(f.data.clone());
        let hydrator = SpanHydrator::new(f.data.clone(), SpanConfig::default());
        let searcher = Searcher::new(f.data.clone());
        let mut q = query("needle", 10);
        q.source_excludes = Some(vec!["emb".into()]);

        let (r, o, _) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(r.results.len(), 4);
        for doc in &r.results {
            assert!(doc.fields.iter().all(|fl| fl.name != "emb"));
            assert!(doc.fields.iter().any(|fl| fl.name == "t"));
        }
        assert!(o.whole_fallback.is_empty());
        assert_eq!(store.gets(), 2, "one record GET per segment, nothing else");
        for s in 0..2 {
            let seg = f.data.join(&f.ns.0).join(format!("s{s}"));
            assert!(!seg.join(DOC_VECTORS_FILE).exists());
            assert!(
                !span_cache::spans_dir(&seg, DOC_VECTORS_FILE).exists(),
                "no doc_vectors.bin header or span fetched"
            );
        }

        let before = store.gets();
        let (r2, _, calls) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(r2.results.len(), 4);
        assert_eq!(calls, 0);
        assert_eq!(store.gets(), before);

        // The same page returning the vector then fetches just its spans.
        q.source_excludes = None;
        let (r3, _, calls) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(calls, 1);
        assert!(r3
            .results
            .iter()
            .all(|d| d.fields.iter().any(|fl| fl.name == "emb")));
    }

    /// Research #388: in a namespace mixing a zstd doc store (s0) with a
    /// raw one (s1), a cold page still costs one ranged GET per segment for
    /// the records (plus the vector header and spans), fetches exactly the
    /// page documents' stored spans, which are smaller in the compressed
    /// segment, and materializes every field and vector intact; the warm
    /// repeat is free.
    #[test]
    fn mixed_format_namespace_serves_compressed_spans() {
        let f = fixture_with(
            "zstd-mixed",
            2,
            3000,
            true,
            |s| s == 0,
            |i| (1500..1503).contains(&i),
        );
        let readers: Vec<SegmentReader> = (0..2)
            .map(|s| SegmentReader::open(f.remote.join(&f.ns.0).join(format!("s{s}"))).unwrap())
            .collect();
        assert!(readers[0].doc_store_compressed());
        assert!(!readers[1].doc_store_compressed());
        let page_span = |r: &SegmentReader| -> u64 {
            (1500..1503u32)
                .map(|i| r.doc_span(i).unwrap().1 as u64)
                .sum()
        };
        let (z_span, raw_span) = (page_span(&readers[0]), page_span(&readers[1]));
        assert!(
            z_span < raw_span,
            "compressed spans {z_span} vs raw {raw_span}"
        );

        let store = CountingStore::new(f.remote.clone());
        let cache = Cache::new(f.data.clone());
        let hydrator = SpanHydrator::new(f.data.clone(), SpanConfig::default());
        let searcher = Searcher::new(f.data.clone());
        let q = query("needle", 10);
        let (r, o, _) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(r.results.len(), 6);
        for doc in &r.results {
            let (seg, i) = doc.doc_id.0.split_once("-d").unwrap();
            let i: usize = i.parse().unwrap();
            let t = doc.fields.iter().find(|fl| fl.name == "t").unwrap();
            assert!(t
                .value
                .starts_with(&format!("needle {i} filler{}", &seg[1..])));
            let emb = doc.fields.iter().find(|fl| fl.name == "emb").unwrap();
            let v: Vec<f32> = serde_json::from_str(&emb.value).unwrap();
            assert_eq!(
                v,
                (0..64)
                    .map(|d| (i * 64 + d) as f32 * 0.5)
                    .collect::<Vec<_>>()
            );
        }
        assert!(o.whole_fallback.is_empty());
        // Per segment: vector header probe, one coalesced record GET, one
        // coalesced vector GET (3000 x 12 B header fits one probe).
        assert_eq!(store.gets(), 2 * 3);
        let ds_bytes = |s: usize| {
            let seg = f.data.join(&f.ns.0).join(format!("s{s}"));
            assert!(!seg.join(DOC_STORE_FILE).exists());
            SpanIndex::load(&seg, DOC_STORE_FILE).total_bytes()
        };
        // Only the page's own stored records were fetched (they are
        // adjacent, so one span each, coalesced exactly).
        assert_eq!(ds_bytes(0), z_span);
        assert_eq!(ds_bytes(1), raw_span);
        println!(
            "mixed cold page: record bytes zstd {z_span} vs raw {raw_span}; doc_store.bin \
             {} (zstd) vs {} (raw)",
            doc_store_size(&f, 0),
            doc_store_size(&f, 1)
        );

        let before = store.gets();
        let (r2, _, calls) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(r2.results.len(), 6);
        assert_eq!(calls, 0);
        assert_eq!(store.gets(), before);
    }

    /// Promotion: after N ranged GETs the segment is handed back once for
    /// whole-file hydration; when that lands its spans are dropped (and
    /// un-counted) and reads come from the whole file.
    #[test]
    fn hot_segment_is_promoted_and_its_spans_dropped() {
        let f = fixture("promote", 1, 1000, false, |i| i % 100 == 0);
        let store = CountingStore::new(f.remote.clone());
        let cache = Cache::new(f.data.clone());
        let scoring_set = cache.total_size();
        let cfg = SpanConfig {
            coalesce_gap: 0,
            promote_after_gets: 3,
            promote_after_bytes: 0,
        };
        let hydrator = SpanHydrator::new(f.data.clone(), cfg);
        let searcher = Searcher::new(f.data.clone());
        let seg = f.data.join(&f.ns.0).join("s0");

        // Page 1 (2 docs → 2 GETs): below the threshold.
        let mut q = query("needle", 2);
        let (_, o1, _) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(o1.gets, 2);
        assert!(o1.promote.is_empty());
        // Page 2 (next 2 docs): crosses 3 GETs → promoted exactly once.
        q.from = 2;
        let (_, o2, _) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(o2.promote, vec![seg.clone()]);
        // Still hot while the promotion is pending: not queued again.
        q.from = 4;
        let (_, o3, _) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert!(o3.gets > 0);
        assert!(o3.promote.is_empty());

        // The background hydration lands the whole file.
        let spans_before = SpanIndex::load(&seg, DOC_STORE_FILE).total_bytes();
        assert!(spans_before > 0);
        assert_eq!(cache.total_size() - scoring_set, spans_before);
        std::fs::copy(
            f.remote.join(&f.ns.0).join("s0").join(DOC_STORE_FILE),
            seg.join(DOC_STORE_FILE),
        )
        .unwrap();
        hydrator.finish_promotion(&cache, &SpanWriteQueue::new(0, 0), &seg, true);
        assert!(!span_cache::spans_dir(&seg, DOC_STORE_FILE).exists());
        assert_eq!(
            cache.total_size(),
            scoring_set,
            "dropped spans leave the cache total"
        );

        // Every page now reads from the whole file: no hydrator call.
        let gets = store.gets();
        q.from = 0;
        q.max_results = 10;
        let (r, _, calls) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(r.results.len(), 10);
        assert_eq!(calls, 0);
        assert_eq!(store.gets(), gets);
    }

    /// An f32 sidecar segment's promotion lands `doc_store.bin` alone:
    /// `doc_vectors.bin` stays remote (`doc_vectors_kept_whole`), so its
    /// spans are kept — page vectors are still read from them, with no GET
    /// — and the vector-only ranged reads that follow never queue the
    /// segment for a promotion that would fetch nothing.
    #[test]
    fn f32_sidecar_promotion_keeps_vector_spans_and_does_not_requeue() {
        let f = fixture("promote-f32", 1, 1000, true, |i| i % 50 == 0);
        let store = CountingStore::new(f.remote.clone());
        let cache = Cache::new(f.data.clone());
        let cfg = SpanConfig {
            coalesce_gap: 0,
            promote_after_gets: 3,
            promote_after_bytes: 0,
        };
        let hydrator = SpanHydrator::new(f.data.clone(), cfg);
        let searcher = Searcher::new(f.data.clone());
        let seg = f.data.join(&f.ns.0).join("s0");
        assert!(!kosha_segment::segment_keeps_doc_vectors_whole(&seg));

        let mut q = query("needle", 4);
        let (_, o, _) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(o.promote, vec![seg.clone()]);
        let dv_spans = SpanIndex::load(&seg, DOC_VECTORS_FILE).total_bytes();
        assert!(dv_spans > 0);

        // What `promote_doc_store` fetches for this segment: the doc store.
        std::fs::copy(
            f.remote.join(&f.ns.0).join("s0").join(DOC_STORE_FILE),
            seg.join(DOC_STORE_FILE),
        )
        .unwrap();
        let before = cache.total_size();
        hydrator.finish_promotion(&cache, &SpanWriteQueue::new(0, 0), &seg, true);
        assert!(!span_cache::spans_dir(&seg, DOC_STORE_FILE).exists());
        assert_eq!(
            SpanIndex::load(&seg, DOC_VECTORS_FILE).total_bytes(),
            dv_spans,
            "vector spans are still how this segment's vectors are read"
        );
        assert!(cache.total_size() < before);
        assert!(!seg.join(DOC_VECTORS_FILE).exists());

        // The same page again: records from the whole file, vectors from
        // the kept spans — no GET.
        let gets = store.gets();
        let (r, _, calls) = search(&f, &searcher, &hydrator, &store, &cache, &q);
        assert_eq!(r.results.len(), 4);
        assert!(r
            .results
            .iter()
            .all(|d| d.fields.iter().any(|fl| fl.name == "emb")));
        assert_eq!(calls, 0);
        assert_eq!(store.gets(), gets);

        // New pages read only vector spans: past the GET threshold, but
        // never re-queued (a promotion would fetch nothing).
        for from in [4, 8, 12] {
            q.from = from;
            let (r, o, _) = search(&f, &searcher, &hydrator, &store, &cache, &q);
            assert_eq!(r.results.len(), 4);
            assert!(o.gets > 0);
            assert!(o.promote.is_empty(), "re-queued at from={from}");
        }
    }

    #[test]
    fn failed_ranges_and_legacy_segments_fall_back_to_whole_files() {
        let f = fixture("fallback", 1, 50, false, |i| i < 3);
        let mut store = CountingStore::new(f.remote.clone());
        store.fail = true;
        let cache = Cache::new(f.data.clone());
        let hydrator = SpanHydrator::new(f.data.clone(), SpanConfig::default());
        let seg = f.data.join(&f.ns.0).join("s0");
        let reader = SegmentReader::open(seg.clone()).unwrap();
        let pages = [PageSegment {
            segment_dir: &seg,
            reader: &reader,
            doc_seqs: vec![0, 1, 2],
            vectors: true,
        }];
        let o = hydrate_now(&hydrator, &pages, &store, &cache);
        assert_eq!(o.whole_fallback, vec![seg.clone()]);
        assert!(o.promote.is_empty());

        // Legacy: no `doc_store.offsets` → eager records, no spans to range
        // over (whole-file path, no GET).
        let legacy = f.root.join("legacy").join("ns").join("s0");
        std::fs::create_dir_all(&legacy).unwrap();
        let remote_seg = f.remote.join(&f.ns.0).join("s0");
        for entry in std::fs::read_dir(&remote_seg).unwrap().flatten() {
            if entry.path().is_file() && entry.file_name() != "doc_store.offsets" {
                std::fs::copy(entry.path(), legacy.join(entry.file_name())).unwrap();
            }
        }
        let legacy_reader = SegmentReader::open(legacy.clone()).unwrap();
        assert_eq!(legacy_reader.doc_store_len(), None);
        let store = CountingStore::new(f.remote.clone());
        let hydrator = SpanHydrator::new(f.root.join("legacy"), SpanConfig::default());
        let pages = [PageSegment {
            segment_dir: &legacy,
            reader: &legacy_reader,
            doc_seqs: vec![0],
            vectors: true,
        }];
        let o = hydrate_now(&hydrator, &pages, &store, &cache);
        assert_eq!(o.whole_fallback, vec![legacy]);
        assert_eq!(store.gets(), 0);
    }

    #[test]
    fn promotion_queue_pops_in_order_and_times_out_empty() {
        let q = PromotionQueue::default();
        assert_eq!(q.pop_timeout(std::time::Duration::from_millis(1)), None);
        q.push(PathBuf::from("a"));
        q.push(PathBuf::from("b"));
        assert_eq!(q.len(), 2);
        assert_eq!(
            q.pop_timeout(std::time::Duration::ZERO),
            Some(PathBuf::from("a"))
        );
        assert_eq!(
            q.pop_timeout(std::time::Duration::ZERO),
            Some(PathBuf::from("b"))
        );
    }

    /// A legacy segment's `doc_vectors.bin` binds its unnamed vector index
    /// to a field: a kNN needs only that header, fetched by range into the
    /// span cache, never the whole file (as large as the index itself).
    #[test]
    fn legacy_doc_vectors_header_is_fetched_by_range_and_binds_the_index() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../kosha-segment/tests/fixtures/legacy-vector-seg");
        let root = std::env::temp_dir().join(format!(
            "kosha-dv-header-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let (remote, data) = (root.join("remote"), root.join("data"));
        let (remote_seg, seg) = (remote.join("ns/legacy-vec"), data.join("ns/legacy-vec"));
        std::fs::create_dir_all(&remote_seg).unwrap();
        std::fs::create_dir_all(&seg).unwrap();
        for entry in std::fs::read_dir(&fixture).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap();
            std::fs::copy(&path, remote_seg.join(name)).unwrap();
            if name != DOC_VECTORS_FILE {
                std::fs::copy(&path, seg.join(name)).unwrap();
            }
        }
        assert!(!doc_vectors_header_local(&seg));

        let store = CountingStore::new(remote.clone());
        let cache = Cache::new(data.clone());
        let fetched = headers_now(&[(&seg, "ns/legacy-vec")], &store, &cache);
        assert_eq!(fetched.segments[0].status, HeaderStatus::Cached);
        assert_eq!(fetched.rounds, 1);
        assert!(doc_vectors_header_local(&seg));
        assert!(!seg.join(DOC_VECTORS_FILE).exists(), "whole file fetched");
        let header_len = {
            let all = std::fs::read(remote_seg.join(DOC_VECTORS_FILE)).unwrap();
            doc_vectors_header_len(&all).unwrap().unwrap()
        };
        assert!(
            header_len
                < std::fs::metadata(remote_seg.join(DOC_VECTORS_FILE))
                    .unwrap()
                    .len()
        );

        // The header alone binds the unnamed index to `emb`.
        let reader = SegmentReader::open_with_options(seg.clone(), true).unwrap();
        assert_eq!(
            reader.vector_field_status("emb"),
            kosha_segment::VectorFieldStatus::Legacy { dim: Some(4) }
        );
        assert_eq!(
            reader.vector_field_status("title_emb"),
            kosha_segment::VectorFieldStatus::Absent
        );

        // A missing object fails the segment, without a whole-file fetch.
        let missing = data.join("ns/gone");
        std::fs::create_dir_all(&missing).unwrap();
        let fetched = headers_now(&[(&missing, "ns/gone")], &store, &cache);
        assert_eq!(fetched.segments[0].status, HeaderStatus::Failed);
        std::fs::remove_dir_all(&root).ok();
    }
}
