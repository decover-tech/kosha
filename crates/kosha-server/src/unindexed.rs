//! Read-your-writes (#255): searching acknowledged-but-unindexed writes.
//!
//! A write is acknowledged once it is in the ingest pod's WAL and write
//! buffer; it reaches a segment only when the buffer is flushed and the
//! manifest published. Under `consistency: "strong"` a search also scores
//! that *unindexed tail* exhaustively, so a document is searchable the
//! moment `/index` returns, from the ingest pod and from every query pod.
//!
//! How a strong search runs:
//!
//! 1. It takes its manifest snapshot (version `V`) as before.
//! 2. It gets the namespace's [`UnindexedTail`] relative to `V`: from the
//!    local indexer on the ingest pod, or from the ingest pod's
//!    `GET /internal/namespaces/{ns}/unindexed?manifest_version=V` on a
//!    query pod. A tail is always relative to one manifest version; when the
//!    writer is at another one (a flush published between the snapshot and
//!    the fetch), the query pod refreshes its manifest and asks again, a few
//!    times, then fails the search rather than serve a result that misses or
//!    double-counts the flushed documents. Equal numbers are not enough on
//!    their own: a writer's unpublished local version can share its number
//!    with a different manifest another pod published (a compaction), so the
//!    internal route answers `stale` for an unpublished local version
//!    (`UnindexedTail::base_published`).
//! 3. The tail's documents are built into a transient segment with the
//!    normal segment writer, the analysis chains of `V`'s schema and the
//!    writer's BM25 parameters, and appended to a copy of the manifest. The
//!    indexed copies the tail supersedes (`masked`) are added to that copy's
//!    tombstones. The normal search then runs over it, so scoring, filters,
//!    kNN, aggregations, `search_after`, capped `total_hits` and namespace
//!    BM25 statistics (which include the tail documents) are exactly those
//!    of a flushed segment.
//! 4. The transient segment is kept per namespace while the tail's
//!    fingerprint is unchanged, so repeated strong searches over an
//!    unchanged tail neither refetch nor rebuild it (`if_none_match`).
//!
//! `consistency: "eventual"` skips all of this and searches the manifest
//! alone, as every search did before.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kosha_core::snapshot::{ReadSnapshot, ReadToken};
use kosha_core::{KoshaError, Manifest, ManifestEntry, NamespaceId, SegmentId};
use kosha_write::UnindexedTail;

use crate::AppState;

/// Prefix of transient tail segment ids (and directories). Never published.
pub const TAIL_SEGMENT_PREFIX: &str = kosha_core::TAIL_SEGMENT_PREFIX;

/// `KOSHA_STRONG_PUBLICATION_WAIT_MS` default: how long a strong search
/// waits for the writer's tail and this node's manifest to agree on a
/// version (each retry refreshes a query pod's manifest) before it serves
/// the published manifest with `diagnostics.consistency_fallback` (#690).
/// A normal publication (an S3 upload plus one control-store CAS) settles
/// well within it.
const DEFAULT_PUBLICATION_WAIT: Duration = Duration::from_millis(2_000);

fn publication_wait() -> Duration {
    static WAIT: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *WAIT.get_or_init(|| {
        std::env::var("KOSHA_STRONG_PUBLICATION_WAIT_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(Duration::from_millis)
            .unwrap_or(if cfg!(test) {
                Duration::from_millis(200)
            } else {
                DEFAULT_PUBLICATION_WAIT
            })
    })
}

/// The pause before strong-search attempt `attempt` (1-based retries):
/// 5, 10, 20, 40, 80, then 100 ms.
fn tail_retry_delay(attempt: u32) -> Duration {
    Duration::from_millis((5u64 << (attempt - 1).min(4)).min(100))
}

/// `KOSHA_MAX_UNINDEXED_BYTES` default: turbopuffer's 2 GB unindexed cap.
pub const DEFAULT_MAX_UNINDEXED_BYTES: u64 = 2 * 1024 * 1024 * 1024;

/// Seconds a backpressured writer is told to wait (`retry-after`).
const BACKPRESSURE_RETRY_AFTER_SECS: u64 = 1;

/// Request option `consistency`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consistency {
    /// Search the manifest plus the unindexed tail: every acknowledged
    /// write is visible.
    Strong,
    /// Search the manifest only: writes become visible once flushed and
    /// published (about `KOSHA_FLUSH_MAX_AGE_MS`).
    Eventual,
}

impl Consistency {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "strong" => Some(Self::Strong),
            "eventual" => Some(Self::Eventual),
            _ => None,
        }
    }

    /// The `consistency` field of a search body (`None` when absent).
    pub fn from_json(value: Option<&serde_json::Value>) -> Result<Option<Self>, String> {
        match value {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::String(s)) => Self::parse(s).map(Some).ok_or_else(|| {
                format!("'consistency' must be \"strong\" or \"eventual\", got {s:?}")
            }),
            Some(other) => Err(format!(
                "'consistency' must be \"strong\" or \"eventual\", got {other}"
            )),
        }
    }

    /// `KOSHA_DEFAULT_CONSISTENCY`. `None` when unset (the built-in default
    /// applies — see [`AppState::default_consistency`]).
    pub fn from_env() -> Option<Self> {
        let raw = std::env::var("KOSHA_DEFAULT_CONSISTENCY").ok()?;
        if raw.trim().is_empty() {
            return None;
        }
        let parsed = Self::parse(&raw);
        if parsed.is_none() {
            eprintln!(
                "WARN: KOSHA_DEFAULT_CONSISTENCY={raw} is not \"strong\" or \"eventual\" — \
                 using the built-in default"
            );
        }
        parsed
    }
}

/// Caps on a namespace's unindexed backlog (`KOSHA_MAX_UNINDEXED_BYTES`,
/// `KOSHA_MAX_UNINDEXED_DOCS`). Past either, `/index` and `/replace` answer
/// 429 until the flushes catch up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnindexedCap {
    /// `0` disables the byte cap.
    pub max_bytes: u64,
    /// `None` disables the document cap (the default).
    pub max_docs: Option<usize>,
}

impl UnindexedCap {
    pub fn from_env() -> Self {
        let max_bytes = std::env::var("KOSHA_MAX_UNINDEXED_BYTES")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(DEFAULT_MAX_UNINDEXED_BYTES);
        let max_docs = std::env::var("KOSHA_MAX_UNINDEXED_DOCS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| *n > 0);
        Self {
            max_bytes,
            max_docs,
        }
    }

    /// Whether a backlog of `docs` documents / `bytes` bytes is at the cap.
    pub fn exceeded(&self, docs: usize, bytes: u64) -> bool {
        (self.max_bytes > 0 && bytes >= self.max_bytes)
            || self.max_docs.is_some_and(|max| docs >= max)
    }
}

/// Why a strong read's last tail attempt did not match its manifest.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mismatch {
    /// Different versions (a publication in flight, a restarting writer).
    Skew,
    /// Equal numbers, but the writer's version is unpublished.
    WriterUnpublished,
    /// Equal numbers, but this node's own version is unpublished.
    ReaderUnpublished,
}

/// A test hook standing in for the HTTP fetch of the ingest pod's tail:
/// `(namespace, manifest_version, if_none_match)`.
pub type TailFetcher =
    Box<dyn Fn(&NamespaceId, u64, Option<&str>) -> Result<UnindexedTail, KoshaError> + Send + Sync>;

/// `KOSHA_INLINE_TAIL_SCAN_MAX_DOCS` default (#703): max unindexed tail size
/// eligible for zero-disk inline in-memory scanning on filter-only / `match_all`
/// / `ids` / `sort` strong queries. `0` disables inline scanning and always
/// builds a transient segment.
pub const DEFAULT_INLINE_TAIL_SCAN_MAX_DOCS: usize = 50_000;

pub fn inline_tail_scan_max_docs() -> usize {
    static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("KOSHA_INLINE_TAIL_SCAN_MAX_DOCS")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(DEFAULT_INLINE_TAIL_SCAN_MAX_DOCS)
    })
}

/// Whether `clause` can be evaluated directly over an in-memory `FilterStore` +
/// document slice without building a transient inverted index (#703).
fn filter_can_inline(clause: &kosha_core::FilterClause) -> bool {
    use kosha_core::FilterClause;
    match clause {
        FilterClause::Term { .. }
        | FilterClause::Terms { .. }
        | FilterClause::Range { .. }
        | FilterClause::MatchAll { .. }
        | FilterClause::Ids { .. }
        | FilterClause::Exists { .. }
        | FilterClause::GeoDistance { .. }
        | FilterClause::GeoBoundingBox { .. }
        | FilterClause::GeoPolygon { .. }
        | FilterClause::Prefix { .. }
        | FilterClause::Glob { .. }
        | FilterClause::Regex { .. } => true,
        FilterClause::Bool { bool } => {
            bool.must.iter().all(filter_can_inline)
                && bool.must_not.iter().all(filter_can_inline)
                && bool.should.iter().all(filter_can_inline)
        }
        FilterClause::ContainsTokens { .. }
        | FilterClause::ContainsTokenSequence { .. }
        | FilterClause::Spans { .. }
        | FilterClause::Nested { .. } => false,
    }
}

/// Whether `query` can scan the unindexed tail in memory without writing a
/// transient segment to disk (#703). Covers filter-only, `match_all`, `ids`,
/// and sorted log queries (e.g. Grafana Logs panels, `_mget`, `_doc`).
pub fn query_can_inline_tail(query: &kosha_core::SearchQuery) -> bool {
    // If sorting is requested alongside explicit `_source` field filtering,
    // verify every sort field stays present on the materialized hits so
    // `merge_inline_tail` can compare flushed and tail hits accurately.
    let field_kept = |f: &str| {
        if f == "_score" || f == "_id" {
            return true;
        }
        let base = kosha_core::base_field_name(f);
        let inc = query
            .source_includes
            .as_deref()
            .is_none_or(|list| list.iter().any(|p| p == f || p == base));
        let exc = query
            .source_excludes
            .as_deref()
            .is_some_and(|list| list.iter().any(|p| p == f || p == base));
        inc && !exc
    };
    let sort_fields_available = query.sort.iter().all(|spec| {
        spec.geo_distance
            .as_ref()
            .is_none_or(|geo| field_kept(&geo.field))
            && spec.fields.keys().all(|f| field_kept(f))
    });
    sort_fields_available
        && query.query_text.trim().is_empty()
        && query.wildcard.is_none()
        && query.fuzzy.is_none()
        && query.match_bool_prefix.is_none()
        && query.match_phrase.is_none()
        && query.knn.is_none()
        && query.sparse_knn.is_none()
        && query.aggs.is_empty()
        && query.highlight.is_none()
        && query.rank_by.is_none()
        && query.collapse.is_none()
        && query.limit_per.is_none()
        && query.search_after.is_none()
        && query.rerank.is_none()
        && query.filter.as_ref().is_none_or(filter_can_inline)
}

/// Build an in-memory `FilterStore` over `docs`, populating only fields referenced
/// by `needed` (or all filterable fields when `needed` is empty / `None`).
fn build_inline_filter_store(
    docs: &[kosha_core::Document],
    needed: Option<&std::collections::BTreeSet<String>>,
) -> kosha_core::FilterStore {
    use kosha_core::FieldType;
    let mut store = kosha_core::FilterStore::default();
    let ignore_above = kosha_segment::text_filter_ignore_above();
    for (idx, doc) in docs.iter().enumerate() {
        let doc_seq = idx as u32;
        for field in &doc.fields {
            if let Some(fields) = needed {
                let base = kosha_core::base_field_name(&field.name);
                if !fields.contains(&field.name) && !fields.contains(base) {
                    continue;
                }
            }
            match field.field_type {
                FieldType::Keyword | FieldType::Uuid | FieldType::Boolean | FieldType::Date => {
                    store
                        .string_fields
                        .entry(field.name.clone())
                        .or_default()
                        .push((doc_seq, field.value.clone()));
                }
                FieldType::GeoPoint => {
                    if let Some((lat, lon)) = kosha_core::rank::parse_geo_str(&field.value) {
                        store
                            .string_fields
                            .entry(field.name.clone())
                            .or_default()
                            .push((doc_seq, kosha_core::rank::canonical_geo(lat, lon)));
                    }
                }
                // As in `kosha_segment::SegmentWriter` (#825).
                FieldType::Integer | FieldType::Uint => {
                    if let Ok(v) = field.value.parse::<i64>() {
                        store
                            .integer_fields
                            .entry(field.name.clone())
                            .or_default()
                            .push((doc_seq, v));
                    }
                }
                FieldType::Float => {
                    if let Ok(v) = field.value.parse::<f64>() {
                        store
                            .float_fields
                            .entry(field.name.clone())
                            .or_default()
                            .push((doc_seq, v));
                    }
                }
                FieldType::Text => {
                    let within =
                        ignore_above.is_none_or(|cap| field.value.chars().count() <= cap as usize);
                    if within {
                        store
                            .string_fields
                            .entry(field.name.clone())
                            .or_default()
                            .push((doc_seq, field.value.clone()));
                    }
                }
                // `Bytes` is stored only (#825): no filter column here either.
                FieldType::Vector | FieldType::SparseVector | FieldType::Bytes => {}
            }
        }
    }
    store
}

fn check_inline_filter(
    clause: &kosha_core::FilterClause,
    store: &kosha_core::FilterStore,
) -> Result<(), KoshaError> {
    use kosha_core::FilterClause;
    match clause {
        FilterClause::Ids { .. } => Ok(()),
        FilterClause::Bool { bool } => {
            for c in &bool.must {
                check_inline_filter(c, store)?;
            }
            for c in &bool.must_not {
                check_inline_filter(c, store)?;
            }
            for c in &bool.should {
                check_inline_filter(c, store)?;
            }
            Ok(())
        }
        other => kosha_core::check_filter(other, store).map_err(KoshaError::InvalidQuery),
    }
}

fn evaluate_inline_filter(
    clause: &kosha_core::FilterClause,
    docs: &[kosha_core::Document],
    store: &kosha_core::FilterStore,
) -> kosha_core::DocSet {
    use kosha_core::{DocSet, FilterClause};
    let doc_count = docs.len() as u32;
    match clause {
        FilterClause::Ids { ids } => {
            let wanted: std::collections::HashSet<&str> =
                ids.values.iter().map(String::as_str).collect();
            let mut set = DocSet::empty(doc_count);
            for (idx, doc) in docs.iter().enumerate() {
                if wanted.contains(doc.id.0.as_str()) {
                    set.insert(idx as u32);
                }
            }
            set
        }
        FilterClause::Bool { bool } => {
            let mut set = DocSet::full(doc_count);
            for c in &bool.must {
                set.intersect_with(&evaluate_inline_filter(c, docs, store));
            }
            for c in &bool.must_not {
                set.subtract(&evaluate_inline_filter(c, docs, store));
            }
            if !bool.should.is_empty() {
                let min_match = bool.minimum_should_match.max(1);
                if min_match == 1 {
                    let mut any = DocSet::empty(doc_count);
                    for c in &bool.should {
                        any.union_with(&evaluate_inline_filter(c, docs, store));
                    }
                    set.intersect_with(&any);
                } else {
                    let mut counts: HashMap<u32, usize> = HashMap::new();
                    for c in &bool.should {
                        for d in evaluate_inline_filter(c, docs, store).iter() {
                            *counts.entry(d).or_insert(0) += 1;
                        }
                    }
                    let mut matched = DocSet::empty(doc_count);
                    for (d, cnt) in counts {
                        if cnt >= min_match {
                            matched.insert(d);
                        }
                    }
                    set.intersect_with(&matched);
                }
            }
            set
        }
        other => kosha_core::evaluate_filter(other, store, doc_count),
    }
}

fn filter_fields_for_source(
    fields: &[kosha_core::Field],
    includes: Option<&[String]>,
    excludes: Option<&[String]>,
) -> Vec<kosha_core::Field> {
    fields
        .iter()
        .filter(|f| {
            let inc = includes.is_none_or(|list| list.iter().any(|p| p == &f.name));
            let exc = excludes.is_some_and(|list| list.iter().any(|p| p == &f.name));
            inc && !exc
        })
        .cloned()
        .collect()
}

#[derive(Debug, Clone)]
enum InlineSortVal {
    Missing,
    Num(f64),
    Str(String),
}

impl InlineSortVal {
    fn cmp_raw(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering as Ord;
        match (self, other) {
            (Self::Missing, Self::Missing) => Ord::Equal,
            (Self::Missing, _) => Ord::Less,
            (_, Self::Missing) => Ord::Greater,
            (Self::Num(x), Self::Num(y)) => x.total_cmp(y),
            (Self::Str(x), Self::Str(y)) => x.cmp(y),
            (Self::Num(_), Self::Str(_)) => Ord::Less,
            (Self::Str(_), Self::Num(_)) => Ord::Greater,
        }
    }
}

fn inline_sort_val(hit: &kosha_core::ScoredDocument, field: &str, desc: bool) -> InlineSortVal {
    if field == "_score" {
        return InlineSortVal::Num(hit.score);
    }
    if field == "_id" {
        return InlineSortVal::Str(hit.doc_id.0.clone());
    }
    let base = kosha_core::base_field_name(field);
    let mut best: Option<InlineSortVal> = None;
    let mut offer = |cand: InlineSortVal| {
        best = match best.take() {
            None => Some(cand),
            Some(cur) => {
                let ord = cand.cmp_raw(&cur);
                let better = if desc {
                    ord == std::cmp::Ordering::Greater
                } else {
                    ord == std::cmp::Ordering::Less
                };
                if better {
                    Some(cand)
                } else {
                    Some(cur)
                }
            }
        };
    };
    for f in &hit.fields {
        if f.name != field && f.name != base {
            continue;
        }
        match f.field_type {
            kosha_core::FieldType::Integer
            | kosha_core::FieldType::Uint
            | kosha_core::FieldType::Float => {
                let val = f
                    .value
                    .parse::<f64>()
                    .ok()
                    .filter(|v| v.is_finite())
                    .map(InlineSortVal::Num)
                    .unwrap_or_else(|| InlineSortVal::Str(f.value.clone()));
                offer(val);
            }
            // Segments give `Bytes` (#825) no column, so nothing sorts by it.
            kosha_core::FieldType::Vector
            | kosha_core::FieldType::SparseVector
            | kosha_core::FieldType::Bytes => {}
            _ => {
                if f.value.starts_with('[') {
                    if let Some(elements) = kosha_core::list_elements(&f.value) {
                        // An empty list is no value: the document sorts as missing
                        // (matches `kosha-query`'s sort extraction).
                        for elem in elements {
                            offer(InlineSortVal::Str(elem));
                        }
                        continue;
                    }
                }
                offer(InlineSortVal::Str(f.value.clone()));
            }
        }
    }
    best.unwrap_or(InlineSortVal::Missing)
}

fn inline_geo_distance(
    fields: &[kosha_core::Field],
    geo: &kosha_core::GeoDistanceSort,
) -> Option<f64> {
    let base = kosha_core::base_field_name(&geo.field);
    let pick_max = geo.pick_max();
    let mut best: Option<f64> = None;
    for f in fields {
        if f.name != geo.field && f.name != base {
            continue;
        }
        if let Some((lat, lon)) = kosha_core::rank::parse_geo_str(&f.value) {
            let d = geo.distance(lat, lon);
            best = Some(match best {
                None => d,
                Some(cur) if pick_max => cur.max(d),
                Some(cur) => cur.min(d),
            });
        }
    }
    best
}

fn inline_hit_sort_values(
    hit: &kosha_core::ScoredDocument,
    sort: &[kosha_core::SortSpec],
) -> Option<Vec<serde_json::Value>> {
    if sort.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(sort.len());
    for spec in sort {
        if let Some(ref geo) = spec.geo_distance {
            out.push(match inline_geo_distance(&hit.fields, geo) {
                Some(d) if d.is_finite() => serde_json::json!(d),
                _ => serde_json::Value::Null,
            });
            continue;
        }
        for (field, order) in &spec.fields {
            let desc = order.order.eq_ignore_ascii_case("desc");
            let v = match inline_sort_val(hit, field, desc) {
                InlineSortVal::Missing => serde_json::Value::Null,
                InlineSortVal::Num(n) if n.is_finite() => serde_json::json!(n),
                InlineSortVal::Num(_) => serde_json::Value::Null,
                InlineSortVal::Str(s) => serde_json::Value::String(s),
            };
            out.push(v);
        }
    }
    Some(out)
}

fn cmp_inline_hits(
    a: &kosha_core::ScoredDocument,
    b: &kosha_core::ScoredDocument,
    sort: &[kosha_core::SortSpec],
) -> std::cmp::Ordering {
    use std::cmp::Ordering as Ord;
    for spec in sort {
        if let Some(ref geo) = spec.geo_distance {
            let desc = geo.is_descending();
            let missing_first = geo.missing_first();
            let va = inline_geo_distance(&a.fields, geo);
            let vb = inline_geo_distance(&b.fields, geo);
            let ord = match (va, vb) {
                (None, None) => Ord::Equal,
                (None, Some(_)) => {
                    if missing_first {
                        Ord::Less
                    } else {
                        Ord::Greater
                    }
                }
                (Some(_), None) => {
                    if missing_first {
                        Ord::Greater
                    } else {
                        Ord::Less
                    }
                }
                (Some(x), Some(y)) => {
                    let c = x.total_cmp(&y);
                    if desc {
                        c.reverse()
                    } else {
                        c
                    }
                }
            };
            if ord != Ord::Equal {
                return ord;
            }
            continue;
        }
        for (field, order) in &spec.fields {
            let desc = order.order.eq_ignore_ascii_case("desc");
            let missing_first = order.missing_first().unwrap_or(!desc);
            let va = inline_sort_val(a, field, desc);
            let vb = inline_sort_val(b, field, desc);
            let ord = match (&va, &vb) {
                (InlineSortVal::Missing, InlineSortVal::Missing) => Ord::Equal,
                (InlineSortVal::Missing, _) => {
                    if missing_first {
                        Ord::Less
                    } else {
                        Ord::Greater
                    }
                }
                (_, InlineSortVal::Missing) => {
                    if missing_first {
                        Ord::Greater
                    } else {
                        Ord::Less
                    }
                }
                _ => {
                    let c = va.cmp_raw(&vb);
                    if desc {
                        c.reverse()
                    } else {
                        c
                    }
                }
            };
            if ord != Ord::Equal {
                return ord;
            }
        }
    }
    // Default tie-break: score descending, then doc_id ascending.
    b.score
        .total_cmp(&a.score)
        .then_with(|| a.doc_id.0.cmp(&b.doc_id.0))
}

/// Evaluate `query` over in-memory `tail_docs` and merge into `result` (#703).
/// Assumes `result` was fetched with `from = 0, max_results = orig_from + orig_limit`
/// when `orig_from > 0` so cross-boundary pagination is exact.
pub fn merge_inline_tail(
    result: &mut kosha_core::SearchResult,
    tail_docs: &[Arc<Vec<kosha_core::Document>>],
    query: &kosha_core::SearchQuery,
    orig_from: usize,
    orig_limit: usize,
) -> Result<(), KoshaError> {
    let needed = query.filter_column_fields();
    let needed_opt = (!needed.is_empty()).then_some(&needed);
    let mut tail_matched = 0usize;
    let mut tail_hits: Vec<kosha_core::ScoredDocument> = Vec::new();
    for docs in tail_docs {
        if docs.is_empty() {
            continue;
        }
        let matching = match &query.filter {
            None => kosha_core::DocSet::full(docs.len() as u32),
            Some(clause) => {
                let store = build_inline_filter_store(docs, needed_opt);
                check_inline_filter(clause, &store)?;
                evaluate_inline_filter(clause, docs, &store)
            }
        };
        let count = matching.count();
        tail_matched += count;
        if orig_limit == 0 || count == 0 {
            continue;
        }
        for doc_seq in matching.iter() {
            let doc = &docs[doc_seq as usize];
            let fields = filter_fields_for_source(
                &doc.fields,
                query.source_includes.as_deref(),
                query.source_excludes.as_deref(),
            );
            let mut hit = kosha_core::ScoredDocument {
                doc_id: doc.id.clone(),
                score: 1.0,
                fields,
                highlights: None,
                highlight: None,
                rank_details: None,
                fused_score: None,
                rerank_score: None,
                sort: None,
                distance: None,
            };
            hit.sort = inline_hit_sort_values(&hit, &query.sort);
            tail_hits.push(hit);
        }
    }
    result.total_hits = result.total_hits.saturating_add(tail_matched);
    if orig_limit == 0 {
        result.results.clear();
        return Ok(());
    }
    if !tail_hits.is_empty() {
        result.results.extend(tail_hits);
        if !query.sort.is_empty() {
            result
                .results
                .sort_by(|a, b| cmp_inline_hits(a, b, &query.sort));
        }
    }
    if orig_from > 0 {
        if orig_from >= result.results.len() {
            result.results.clear();
        } else {
            result.results.drain(..orig_from);
        }
    }
    result.results.truncate(orig_limit);
    Ok(())
}

/// A namespace's unindexed tail, built for searching: the transient
/// segment (if materialized), or raw in-memory documents (`inline_docs`) for
/// zero-disk inline filter/sort scans (#703), plus the masks. Its directory
/// (when materialized) is removed when the last search holding it finishes.
pub struct TailSegment {
    pub fingerprint: String,
    /// The manifest version the tail is relative to.
    pub base_version: u64,
    /// Documents in the tail: `exhaustive_search_count`.
    pub docs: u64,
    segment: Option<(SegmentId, Arc<kosha_core::Footer>)>,
    /// Unindexed documents kept directly in memory when scanning inline (#703).
    inline_docs: Option<Arc<Vec<kosha_core::Document>>>,
    masked: HashMap<SegmentId, Vec<u32>>,
    dir: Option<PathBuf>,
    /// The last manifest built from this tail, with the base snapshot it
    /// was built on: rebuilt only when the base snapshot changes.
    augmented: Mutex<Option<(Arc<Manifest>, Arc<Manifest>)>>,
}

impl Drop for TailSegment {
    fn drop(&mut self) {
        if let Some(dir) = &self.dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

impl TailSegment {
    /// `base` plus the tail: the transient segment appended and the
    /// superseded indexed copies tombstoned.
    fn manifest_over(
        &self,
        base: &Arc<Manifest>,
        data_dir: &Path,
        namespace: &NamespaceId,
    ) -> Result<Arc<Manifest>, KoshaError> {
        let mut memo = self.augmented.lock().unwrap();
        if let Some((built_on, manifest)) = memo.as_ref() {
            if Arc::ptr_eq(built_on, base) {
                return Ok(Arc::clone(manifest));
            }
        }
        let mut manifest = Manifest::clone(base);
        // Masks go into `tombstones`; a segment whose deletion vector was
        // never expanded into it would otherwise lose those deletes (the
        // searcher only expands vectors with no tombstone entry).
        if manifest
            .deletion_vectors
            .keys()
            .any(|segment| !manifest.tombstones.contains_key(segment))
        {
            kosha_core::deletes::hydrate(&mut manifest, |segment, vector| {
                Ok(std::fs::read(
                    data_dir.join(vector.path(namespace, segment)?),
                )?)
            })?;
        }
        for (segment, seqs) in &self.masked {
            if manifest
                .segments
                .iter()
                .any(|entry| &entry.segment_id == segment)
            {
                manifest
                    .tombstones
                    .entry(segment.clone())
                    .or_default()
                    .extend(seqs.iter().copied());
                manifest.tombstone_bitmaps.remove(segment);
            }
        }
        if let Some((segment_id, footer)) = &self.segment {
            let mut entry = ManifestEntry::from_footer(footer, manifest.effective_time_field())
                .with_key_bounds(footer, &manifest.layout_key_columns());
            entry.segment_id = segment_id.clone();
            manifest.segments.push(entry);
            manifest.remember_segment_footer(Arc::clone(footer));
        }
        let manifest = Arc::new(manifest);
        *memo = Some((Arc::clone(base), Arc::clone(&manifest)));
        Ok(manifest)
    }
}

/// What one search runs over.
pub struct PinnedSnapshot {
    pub coverage: ReadSnapshot,
    // Keep each original shard manifest alive, not just the merged manifest:
    // indexer reclamation tracks these original Arcs through weak references.
    pub _manifest: Arc<Manifest>,
}

impl PinnedSnapshot {
    fn new(namespace: &NamespaceId, manifest: &Arc<Manifest>) -> Self {
        Self {
            coverage: ReadSnapshot::from_manifest(namespace.clone(), manifest),
            _manifest: Arc::clone(manifest),
        }
    }
}

pub struct SearchView {
    pub snapshots: Vec<PinnedSnapshot>,
    /// The manifest snapshot: hydration, caches and the result-cache key.
    pub base: Arc<Manifest>,
    /// What the searcher scores: `base`, or `base` plus the tail.
    pub search: Arc<Manifest>,
    /// Keeps the transient segments' directories alive during the search:
    /// one tail, or one per shard of a sharded namespace (#207).
    pub tails: Vec<Arc<TailSegment>>,
    /// A strong search served as eventual, and why — see
    /// [`kosha_core::SearchResult::consistency_fallback`].
    pub fallback: Option<String>,
    /// How long a strong search waited for the writer's tail and this
    /// node's manifest to agree on a version (`KOSHA_STRONG_PUBLICATION_WAIT_MS`):
    /// from the first attempt that found them apart until the view was
    /// settled or served as a fallback. Zero when the first attempt agreed,
    /// and under `eventual`. Summed across the shards of a sharded
    /// namespace, which are resolved one after another.
    pub publication_wait: Duration,
}

impl SearchView {
    pub fn exhaustive_search_count(&self) -> u64 {
        self.tails.iter().map(|tail| tail.docs).sum()
    }

    /// Whether the result depends only on `base` (and may be cached under
    /// its version).
    pub fn is_plain(&self) -> bool {
        self.tails.is_empty()
    }

    /// Whether any tail in this view holds raw in-memory documents to be
    /// merged inline rather than via a materialized transient segment (#703).
    pub fn has_inline_docs(&self) -> bool {
        self.tails.iter().any(|t| t.inline_docs.is_some())
    }

    /// Collect all inline document buffers attached to this view (#703).
    pub fn inline_docs(&self) -> Vec<Arc<Vec<kosha_core::Document>>> {
        self.tails
            .iter()
            .filter_map(|t| t.inline_docs.as_ref().map(Arc::clone))
            .collect()
    }
}

/// Per-process state of the strong-consistency path.
pub struct UnindexedState {
    /// Process-unique part of transient segment ids.
    instance: String,
    next_segment: AtomicU64,
    /// The last materialized tail segment built per namespace.
    tails: Mutex<HashMap<NamespaceId, Arc<TailSegment>>>,
    /// The last zero-disk inline tail snapshot per namespace (#703).
    inline_tails: Mutex<HashMap<NamespaceId, Arc<TailSegment>>>,
    /// Per-namespace tail build lock (#703): concurrent strong searches on
    /// different namespaces never block each other, while concurrent searches
    /// on the same namespace share one build.
    builds: Mutex<HashMap<NamespaceId, Arc<Mutex<()>>>>,
    /// HTTP client for the ingest pod's tail route (query pods only).
    http: Option<reqwest::blocking::Client>,
    /// Replaces the HTTP fetch in tests.
    pub fetcher: Option<TailFetcher>,
}

impl UnindexedState {
    pub fn new(query_role: bool) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let http = query_role.then(|| {
            // The ingest pod's tail route: internal traffic, so it trusts
            // the internal CA when `KOSHA_INTERNAL_TLS` is on (#343).
            crate::internal_tls::global()
                .client_builder()
                .timeout(Duration::from_millis(
                    std::env::var("KOSHA_TAIL_FETCH_TIMEOUT_MS")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .filter(|n| *n > 0)
                        .unwrap_or(10_000),
                ))
                .build()
                .expect("failed to build unindexed-tail HTTP client")
        });
        Self {
            instance: format!("{:x}{:x}", std::process::id(), nanos & 0xffff_ffff_ffff),
            next_segment: AtomicU64::new(0),
            tails: Mutex::new(HashMap::new()),
            inline_tails: Mutex::new(HashMap::new()),
            builds: Mutex::new(HashMap::new()),
            http,
            fetcher: None,
        }
    }

    fn build_lock(&self, namespace: &NamespaceId) -> Arc<Mutex<()>> {
        self.builds
            .lock()
            .unwrap()
            .entry(namespace.clone())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }
}

/// Remove transient tail segments a previous process left behind (they are
/// rebuilt on demand and never published). Namespaces are `tenant/name`,
/// so segment directories sit two or three levels down.
pub fn remove_stale_tail_segments(data_dir: &Path) {
    fn walk(dir: &Path, depth: usize) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_dir() || path.file_name().is_some_and(|n| n == "_wal") {
                continue;
            }
            let is_tail = path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with(TAIL_SEGMENT_PREFIX));
            if is_tail {
                let _ = std::fs::remove_dir_all(&path);
            } else if depth > 0 {
                walk(&path, depth - 1);
            }
        }
    }
    walk(data_dir, 3);
}

/// The namespace as a backpressure message names it: without its tenant
/// prefix (ADR-350 §b).
fn backpressure_name(namespace: &NamespaceId) -> &str {
    match kosha_core::tenancy::tenant_of_namespace(&namespace.0) {
        kosha_core::tenancy::LEGACY_TENANT => namespace.0.as_str(),
        _ => namespace
            .0
            .trim_start_matches('/')
            .split_once('/')
            .map_or(namespace.0.as_str(), |(_, rest)| rest),
    }
}

/// Percent-encode one path segment (namespaces contain `/`).
pub(crate) fn encode_path_segment(raw: &str) -> String {
    raw.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

impl AppState {
    /// The consistency of a search that did not ask for one:
    /// `KOSHA_DEFAULT_CONSISTENCY`, else `strong` — except on a query pod
    /// that cannot read the ingest pod's tail (no `KOSHA_INTERNAL_API_KEY`),
    /// which defaults to `eventual` rather than fail every search. An
    /// explicit `strong` there still fails, with a message saying why.
    pub fn default_consistency(&self) -> Consistency {
        if let Some(configured) = self.default_consistency {
            return configured;
        }
        let can_fetch = self.ingest_host.is_none()
            || self.unindexed.fetcher.is_some()
            || self.internal_service_key.is_some();
        if can_fetch {
            Consistency::Strong
        } else {
            Consistency::Eventual
        }
    }

    /// 429 for a write to a namespace whose unindexed backlog is at the cap
    /// (#255), or whose publication is too far behind
    /// ([`Self::publication_backpressure`]), with a `retry-after` hint.
    /// `None` when the write may proceed.
    pub fn unindexed_backpressure(&self, namespace: &NamespaceId) -> Option<String> {
        let (docs, bytes) = self.indexer.unindexed_usage(namespace);
        if !self.unindexed_cap.exceeded(docs, bytes) {
            return self.publication_backpressure(namespace);
        }
        let name = backpressure_name(namespace);
        let response = crate::ApiError::new(
            crate::ErrorCode::Overloaded,
            format!(
                "write backpressure: namespace '{name}' has {docs} unindexed document(s) \
                 (~{bytes} bytes), at the cap (KOSHA_MAX_UNINDEXED_DOCS={}, \
                 KOSHA_MAX_UNINDEXED_BYTES={}); indexing is behind — retry after \
                 {BACKPRESSURE_RETRY_AFTER_SECS}s with backoff",
                self.unindexed_cap
                    .max_docs
                    .map_or("unset".to_string(), |n| n.to_string()),
                self.unindexed_cap.max_bytes,
            ),
        )
        .detail("reason", "unindexed_backlog")
        .retry_after(Duration::from_secs(BACKPRESSURE_RETRY_AFTER_SECS))
        .into_raw();
        Some(response)
    }

    /// 429 for a write to a namespace whose publication trails this
    /// writer's acknowledged writes by more than
    /// `KOSHA_MAX_PUBLICATION_LAG_MS` ([`crate::publish_lag`]), the same
    /// retryable answer as the unindexed cap. Acknowledging more would only
    /// lengthen the gap: in the 12-03 publish wedge every write was
    /// acknowledged while query pods stayed 26 min behind. A refused
    /// namespace is queued for publication, so it catches up whatever else
    /// happens. `None` when the write may proceed.
    ///
    /// Cost when caught up: two version reads and one map lookup. Behind,
    /// the not-yet-uploaded segments are counted once per manifest version.
    fn publication_backpressure(&self, namespace: &NamespaceId) -> Option<String> {
        let bound = self.publication_lag.bound()?;
        let (local, published, why) = self.publication_over_bound(namespace, true)?;
        let now = std::time::Instant::now();
        if self.flush_queue.active() {
            self.flush_queue.push_publish(namespace);
        } else if let Err(error) = self.try_publish_namespace(namespace) {
            eprintln!(
                "WARN: publication of namespace {} after a lag refusal failed: {error}",
                namespace.0
            );
        }
        let name = backpressure_name(namespace);
        let failure = self.publication_lag.last_error(namespace);
        let failing = failure
            .as_ref()
            .map(|f| format!("; its last publication failed: {}", f.public))
            .unwrap_or_default();
        self.publication_refusals.record(now, || {
            format!(
                "namespace {} (manifest version {local}, published {published}): {why}{}",
                namespace.0,
                failure
                    .as_ref()
                    .map(|f| format!("; last publication error: {}", f.detail))
                    .unwrap_or_default()
            )
        });
        let public = format!(
            "write backpressure: namespace '{name}' is not published fast enough: {why}, over \
             the bound (KOSHA_MAX_PUBLICATION_LAG_MS={}){failing}; retry after \
             {BACKPRESSURE_RETRY_AFTER_SECS}s with backoff",
            bound.as_millis()
        );
        let mut response = crate::ApiError::new(
            crate::ErrorCode::Overloaded,
            match &failure {
                Some(f) => format!("{public} (last publication error: {})", f.detail),
                None => public.clone(),
            },
        );
        if let Some(f) = &failure {
            response = response
                .redact(public)
                .detail("last_publication_error", f.public);
        }
        let response = response
            .detail("reason", "publication_backlog")
            .retry_after(Duration::from_secs(BACKPRESSURE_RETRY_AFTER_SECS))
            .into_raw();
        Some(response)
    }

    /// Whether [`Self::unindexed_backpressure`] would refuse a write to
    /// `namespace` now, without what refusing does: no gap age recorded, no
    /// publication queued, no refusal logged (only the unsynced-segment
    /// count is memoized, as the real check does). A sharded write asks it of
    /// every shard it touches before any shard applies its part.
    pub fn write_backlogged(&self, namespace: &NamespaceId) -> bool {
        let (docs, bytes) = self.indexer.unindexed_usage(namespace);
        self.unindexed_cap.exceeded(docs, bytes)
            || self.publication_over_bound(namespace, false).is_some()
    }

    /// `(local version, published version, why)` when `namespace`'s
    /// publication is past `KOSHA_MAX_PUBLICATION_LAG_MS`. `record`: track
    /// the gap's age ([`crate::publish_lag::PublicationLag::observe`]);
    /// otherwise only read it.
    fn publication_over_bound(
        &self,
        namespace: &NamespaceId,
        record: bool,
    ) -> Option<(u64, u64, crate::publish_lag::Behind)> {
        let bound = self.publication_lag.bound()?;
        let (Some(published), Some(local)) = (
            self.indexer.published_version(namespace),
            self.indexer.manifest_version(namespace),
        ) else {
            return None;
        };
        let behind = local > published;
        let now = std::time::Instant::now();
        let age = if record {
            self.publication_lag.observe(namespace, behind, now)
        } else {
            self.publication_lag.peek(namespace, behind, now)
        };
        if !behind {
            return None;
        }
        let unsynced = self.unsynced_segments(namespace, local);
        let rate = self.publication_lag.rate(namespace);
        let why = crate::publish_lag::over_limit(Some(bound), age, unsynced, rate)?;
        Some((local, published, why))
    }

    /// Segments of `namespace`'s local manifest (at `version`) not yet
    /// durable in S3; `0` without S3, where publishing uploads nothing.
    fn unsynced_segments(&self, namespace: &NamespaceId, version: u64) -> usize {
        #[cfg(feature = "s3")]
        if self.s3_storage.is_some() {
            return self.publication_lag.unsynced(namespace, version, || {
                self.indexer
                    .manifest_shared(namespace)
                    .map_or(0, |manifest| self.count_unsynced(namespace, &manifest))
            });
        }
        let _ = (namespace, version);
        0
    }

    /// The manifest (and, under `Strong`, the unindexed tail) a search of
    /// `namespace` runs over. `Ok(None)`: the namespace does not exist.
    /// `Err`: a ready-to-send error response — under `Strong` a tail that
    /// cannot be fetched fails the search (503) instead of silently
    /// degrading to `eventual`. A tail whose manifest version still
    /// disagrees with this node's after `KOSHA_STRONG_PUBLICATION_WAIT_MS`
    /// is served as the published manifest with a `fallback` reason.
    ///
    /// On a query replica each manifest involved is first brought within
    /// `max_staleness` of the control store. A sharded namespace (#207) is
    /// searched through one merged view of its shards; under `Strong` each
    /// shard contributes its own tail, relative to its own manifest.
    pub fn search_view(
        &self,
        namespace: &NamespaceId,
        consistency: Consistency,
        max_staleness: Option<Duration>,
    ) -> Result<Option<SearchView>, String> {
        self.search_view_for_query(namespace, consistency, max_staleness, None)
    }

    /// Like [`Self::search_view`], but when `query` is eligible for zero-disk
    /// inline tail scanning (#703) and the tail is within
    /// `KOSHA_INLINE_TAIL_SCAN_MAX_DOCS`, keeps tail documents in memory
    /// instead of building a transient segment on disk.
    pub fn search_view_for_query(
        &self,
        namespace: &NamespaceId,
        consistency: Consistency,
        max_staleness: Option<Duration>,
        query: Option<&kosha_core::SearchQuery>,
    ) -> Result<Option<SearchView>, String> {
        let allow_inline =
            inline_tail_scan_max_docs() > 0 && query.is_some_and(query_can_inline_tail);
        self.ensure_query_manifest_fresh(namespace, max_staleness)
            .map_err(|e| crate::search_error_response(&e))?;
        let Some(root) = self.indexer.manifest_shared(namespace) else {
            return Ok(None);
        };
        let Some(shards) = root.shards.filter(|&n| n > 1) else {
            return self.namespace_view(namespace, consistency, allow_inline, None);
        };
        let shard_ids = kosha_core::sharding::shard_namespaces(namespace, shards);
        for shard in &shard_ids {
            self.ensure_query_manifest_fresh(shard, max_staleness)
                .map_err(|e| crate::search_error_response(&e))?;
        }
        if consistency == Consistency::Eventual {
            let bases: Vec<_> = shard_ids
                .iter()
                .map(|ns| self.indexer.manifest_shared(ns))
                .collect();
            let snapshots = shard_ids
                .iter()
                .zip(&bases)
                .filter_map(|(ns, base)| base.as_ref().map(|base| PinnedSnapshot::new(ns, base)))
                .collect();
            let merged = self.sharded_view_from(namespace, root, bases);
            return Ok(Some(SearchView {
                snapshots,
                search: Arc::clone(&merged),
                base: merged,
                tails: Vec::new(),
                fallback: None,
                publication_wait: Duration::ZERO,
            }));
        }
        // Each shard's snapshot and tail, then one merged view over the
        // snapshots (hydration, caches) and one over the snapshots plus
        // tails (scoring). A shard never written has neither.
        let mut bases: Vec<Option<Arc<Manifest>>> = Vec::with_capacity(shard_ids.len());
        let mut searched: Vec<Option<Arc<Manifest>>> = Vec::with_capacity(shard_ids.len());
        let mut tails = Vec::new();
        let mut fallback = None;
        let mut publication_wait = Duration::ZERO;
        let mut snapshots = Vec::new();
        for shard in &shard_ids {
            match self.namespace_view(shard, consistency, allow_inline, None)? {
                Some(view) => {
                    publication_wait += view.publication_wait;
                    snapshots.extend(view.snapshots);
                    bases.push(Some(view.base));
                    searched.push(Some(view.search));
                    tails.extend(view.tails);
                    fallback = fallback.or(view.fallback);
                }
                None => {
                    bases.push(None);
                    searched.push(None);
                }
            }
        }
        let base = Arc::new(kosha_core::sharding::merge_shard_manifests_for(
            Some(namespace),
            &root,
            &bases,
        ));
        let search = if tails.is_empty() {
            Arc::clone(&base)
        } else {
            Arc::new(kosha_core::sharding::merge_shard_manifests_for(
                Some(namespace),
                &root,
                &searched,
            ))
        };
        Ok(Some(SearchView {
            snapshots,
            base,
            search,
            tails,
            fallback,
            publication_wait,
        }))
    }

    /// Read at least the acknowledged position in `token`. Unlike legacy
    /// strong reads, this path cannot return a publication fallback.
    pub fn search_view_after(
        &self,
        namespace: &NamespaceId,
        token: &ReadToken,
        query: Option<&kosha_core::SearchQuery>,
    ) -> Result<Option<SearchView>, String> {
        token
            .validate_for(namespace)
            .map_err(|msg| crate::api_error(crate::ErrorCode::InvalidArgument, msg))?;
        self.validate_read_token_incarnation(token)?;
        self.ensure_query_manifest_fresh(namespace, Some(Duration::ZERO))
            .map_err(|e| crate::search_error_response(&e))?;
        let allow_inline =
            inline_tail_scan_max_docs() > 0 && query.is_some_and(query_can_inline_tail);
        let view =
            self.namespace_view(namespace, Consistency::Strong, allow_inline, Some(token))?;
        // Also fence a remote delete/recreate that raced acquisition.
        self.validate_read_token_incarnation(token)?;
        Ok(view)
    }

    fn validate_read_token_incarnation(&self, token: &ReadToken) -> Result<(), String> {
        let retired = self
            .controller
            .lock()
            .unwrap()
            .retired_version(&token.namespace)
            .map_err(|e| crate::search_error_response(&e))?;
        if token.is_retired(retired) {
            return Err(crate::api_error(
                crate::ErrorCode::Conflict,
                "read token refers to a deleted namespace incarnation",
            ));
        }
        Ok(())
    }

    /// [`Self::search_view`] of one ordinary (or shard) namespace, whose
    /// manifest is already fresh enough.
    fn namespace_view(
        &self,
        namespace: &NamespaceId,
        consistency: Consistency,
        allow_inline: bool,
        required: Option<&ReadToken>,
    ) -> Result<Option<SearchView>, String> {
        let plain = |base: Arc<Manifest>| SearchView {
            snapshots: vec![PinnedSnapshot::new(namespace, &base)],
            search: Arc::clone(&base),
            base,
            tails: Vec::new(),
            fallback: None,
            publication_wait: Duration::ZERO,
        };
        if consistency == Consistency::Eventual {
            return Ok(self.indexer.manifest_shared(namespace).map(plain));
        }
        let view = self.strong_namespace_view(namespace, allow_inline, required, &plain);
        if let Ok(Some(view)) = &view {
            self.metrics
                .record_publication_wait(view.publication_wait.as_secs_f64());
        }
        view
    }

    /// The `Strong` half of [`Self::namespace_view`]: retries until the
    /// writer's tail and this node's manifest agree on a version, and
    /// stamps the time that took on the view
    /// ([`SearchView::publication_wait`]).
    fn strong_namespace_view(
        &self,
        namespace: &NamespaceId,
        allow_inline: bool,
        required: Option<&ReadToken>,
        plain: &dyn Fn(Arc<Manifest>) -> SearchView,
    ) -> Result<Option<SearchView>, String> {
        // Set by the first attempt that found the two versions apart.
        let mut waiting_since: Option<std::time::Instant> = None;
        let waited =
            |since: Option<std::time::Instant>| since.map_or(Duration::ZERO, |t| t.elapsed());
        let stamp = |view: Result<SearchView, String>, since: Option<std::time::Instant>| {
            view.map(|mut view| {
                view.publication_wait = waited(since);
                Some(view)
            })
        };
        let mut wait = crate::instr_metrics::StrongWait::start();
        let mut last_mismatch = None;
        let mut mismatch = Mismatch::Skew;
        let deadline = std::time::Instant::now() + publication_wait();
        let mut attempt = 0u32;
        loop {
            if attempt > 0 {
                let now = std::time::Instant::now();
                if now >= deadline {
                    break;
                }
                std::thread::sleep(tail_retry_delay(attempt).min(deadline - now));
            }
            attempt += 1;
            wait.attempts = attempt;
            let Some(base) = self.indexer.manifest_shared(namespace) else {
                wait.ok();
                return Ok(None);
            };
            if let Some(token) = required {
                if base.shards.is_some_and(|n| n > 1) {
                    return Err(crate::api_error(
                        crate::ErrorCode::InvalidArgument,
                        "read_after currently requires an unsharded namespace",
                    ));
                }
                if ReadSnapshot::from_manifest(namespace.clone(), &base).covers(token) {
                    wait.ok();
                    return stamp(Ok(plain(base)), waiting_since);
                }
            }
            let cached = if allow_inline {
                self.unindexed
                    .inline_tails
                    .lock()
                    .unwrap()
                    .get(namespace)
                    .filter(|tail| tail.base_version == base.version)
                    .cloned()
                    .or_else(|| {
                        self.unindexed
                            .tails
                            .lock()
                            .unwrap()
                            .get(namespace)
                            .filter(|tail| tail.base_version == base.version)
                            .cloned()
                    })
            } else {
                self.unindexed
                    .tails
                    .lock()
                    .unwrap()
                    .get(namespace)
                    .filter(|tail| tail.base_version == base.version)
                    .cloned()
            };
            let known = cached.as_ref().map(|tail| tail.fingerprint.as_str());
            let (tail, remote) = self
                .fetch_unindexed_tail(namespace, base.version, known)
                .map_err(|e| {
                    crate::ApiError::new(crate::ErrorCode::Unavailable, e.to_string())
                        .redact(format!(
                            "strong consistency: cannot read the unindexed tail of '{}' \
                             — retry, or search with \"consistency\": \"eventual\"",
                            crate::tenant_relative(&namespace.0)
                        ))
                        .into_raw()
                })?;
            // A tail from another process is relative to a stored manifest
            // (its writer refuses an unpublished version), so this node's
            // base must be the stored one too: an ingest pod that lost the
            // namespace's lease still searches its own unpublished local
            // version until it is fenced, which can share its number with
            // the new holder's published one.
            let reader_unpublished =
                remote && self.indexer.published_version(namespace) != Some(base.version);
            if tail.stale || tail.manifest_version != base.version || reader_unpublished {
                waiting_since.get_or_insert_with(std::time::Instant::now);
                last_mismatch = Some((tail.manifest_version, base.version));
                // Same number, but one side's version is not the stored one
                // the other holds (another pod published its own under it):
                // a different reason to wait than a version skew.
                mismatch = if tail.manifest_version != base.version {
                    Mismatch::Skew
                } else if tail.base_published == Some(false) {
                    Mismatch::WriterUnpublished
                } else if reader_unpublished {
                    Mismatch::ReaderUnpublished
                } else {
                    Mismatch::Skew
                };
                if self.ingest_host.is_some() {
                    // The writer is ahead (a flush or delete published) or
                    // behind (restarting): re-read the stored manifest.
                    if let Err(e) = self.refresh_query_namespace(namespace, false) {
                        return Err(crate::search_error_response(&e));
                    }
                } else if self.shard_forward.enabled || self.placement.is_rendezvous() {
                    let _ = self.refresh_write_manifest(namespace);
                }
                continue;
            }
            let mut snapshot = ReadSnapshot::from_manifest(namespace.clone(), &base);
            if let Some(frontier) = &tail.wal_frontier {
                for (origin, sequence) in frontier {
                    let covered = snapshot.wal_checkpoints.entry(origin.clone()).or_default();
                    *covered = (*covered).max(*sequence);
                }
            }
            snapshot.tail_fingerprint = Some(tail.fingerprint.clone());
            if required.is_some_and(|token| !snapshot.covers(token)) {
                waiting_since.get_or_insert_with(std::time::Instant::now);
                last_mismatch = Some((tail.manifest_version, base.version));
                mismatch = Mismatch::Skew;
                // Publication can advance without changing the cached tail's
                // data. Refresh both sides before retrying its coverage proof.
                if self.ingest_host.is_some() {
                    self.refresh_query_namespace(namespace, false)
                        .map_err(|e| crate::search_error_response(&e))?;
                }
                continue;
            }
            if tail.not_modified {
                match cached {
                    Some(cached) if cached.fingerprint == tail.fingerprint => {
                        wait.ok();
                        return stamp(
                            self.view_with_tail(namespace, base, cached, snapshot),
                            waiting_since,
                        );
                    }
                    // Evicted meanwhile: ask again for the full tail.
                    _ => continue,
                }
            }
            if tail.is_empty() {
                self.drop_cached_tail(namespace);
                let mut view = plain(base);
                view.snapshots[0].coverage = snapshot;
                wait.ok();
                return stamp(Ok(view), waiting_since);
            }
            if allow_inline && tail.documents.len() <= inline_tail_scan_max_docs() {
                let inline = self.install_inline_tail(namespace, tail);
                wait.ok();
                return stamp(
                    self.view_with_tail(namespace, base, inline, snapshot),
                    waiting_since,
                );
            }
            let built = self.install_tail(namespace, &base, tail).map_err(|e| {
                crate::server_error(
                    &format!(
                        "strong consistency: cannot build the unindexed tail of '{}'",
                        crate::tenant_relative(&namespace.0)
                    ),
                    &e,
                )
            })?;
            wait.ok();
            return stamp(
                self.view_with_tail(namespace, base, built, snapshot),
                waiting_since,
            );
        }
        let (gave_writer, gave_local) = last_mismatch.unwrap_or_default();
        wait.set(crate::instr_metrics::StrongWaitOutcome::gave_up(
            gave_writer,
            gave_local,
        ));
        let instr_detail = format!(
            "[instr: event=strong_read_gave_up namespace={} attempts={} waited_ms={} \
             writer_version={gave_writer} local_version={gave_local} read_after={}]",
            namespace.0,
            wait.attempts,
            wait.elapsed().as_millis(),
            required.is_some()
        );
        if required.is_some() {
            // The slowest strong read of all: it waited out the whole limit
            // and answers 503, so `namespace_view` (which records settled
            // views) and the `search timing:` line (which needs a response)
            // never see it. Record the wait here.
            let waited = waited(waiting_since);
            self.metrics.record_publication_wait(waited.as_secs_f64());
            self.metrics.record_read_after_unavailable();
            println!(
                "strong read unavailable: ns={} publication_wait_ms={:.1} reason=read_after{}",
                namespace.0,
                waited.as_secs_f64() * 1e3,
                crate::request_id()
            );
            return Err(crate::ApiError::new(
                crate::ErrorCode::Unavailable,
                "read_after coverage is not available before the publication wait deadline",
            )
            .detail("reason", "read_snapshot_unavailable")
            .into_raw());
        }
        let (writer, local) = last_mismatch.unwrap_or_default();
        // The writer and this node still disagree on the manifest version:
        // the writer flushed (or compacted, or deleted) and has not
        // published yet, it is behind (restarting), or publication is
        // failing. Its tail is relative to a version this node cannot
        // search, so serve the published manifest instead, as every search
        // did before #255, and say so in `diagnostics.consistency_fallback`
        // rather than failing a normal publication with a 503 (#690).
        let Some(base) = self.indexer.manifest_shared(namespace) else {
            return Ok(None);
        };
        let why = match mismatch {
            Mismatch::Skew => None,
            Mismatch::WriterUnpublished => Some(format!(
                "the writer's manifest version {writer} is unpublished and shares only its \
                 number with the stored version this node searches"
            )),
            Mismatch::ReaderUnpublished => Some(format!(
                "this node's manifest version {local} is unpublished (it no longer writes the \
                 namespace and has not been fenced yet) and shares only its number with the \
                 writer's stored version"
            )),
        };
        self.consistency_fallbacks
            .record(std::time::Instant::now(), || match &why {
                Some(why) => format!("namespace {}: {why} {instr_detail}", namespace.0),
                None => format!(
                    "namespace {}: the writer is at manifest version {writer}, this node at \
                     {local} {instr_detail}",
                    namespace.0
                ),
            });
        self.metrics.record_consistency_fallback();
        let mut view = plain(base);
        view.publication_wait = waited(waiting_since);
        view.fallback = Some(match why {
            Some(why) => format!(
                "eventual: namespace '{}': {why} (another pod published under that number \
                 and the unpublished side has not rebased and published yet); searched \
                 version {} without the unindexed tail",
                crate::tenant_relative(&namespace.0),
                view.base.version
            ),
            None => format!(
                "eventual: the writer of '{}' is at manifest version {writer} and this node \
                 searches version {local} (a publication is in progress or failing); \
                 searched published version {} without the unindexed tail",
                crate::tenant_relative(&namespace.0),
                view.base.version
            ),
        });
        Ok(Some(view))
    }

    fn view_with_tail(
        &self,
        namespace: &NamespaceId,
        base: Arc<Manifest>,
        tail: Arc<TailSegment>,
        snapshot: ReadSnapshot,
    ) -> Result<SearchView, String> {
        let search = tail
            .manifest_over(&base, &self.data_dir, namespace)
            .map_err(|e| crate::search_error_response(&e))?;
        Ok(SearchView {
            snapshots: vec![PinnedSnapshot {
                coverage: snapshot,
                _manifest: Arc::clone(&base),
            }],
            base,
            search,
            tails: vec![tail],
            fallback: None,
            publication_wait: Duration::ZERO,
        })
    }

    /// The tail relative to `version`, from the local writer (ingest pod) or
    /// the namespace's current leaseholder / ingest pod's internal route
    /// (query pods and multi-pod ingest, sharding v2 P2-3).
    fn fetch_unindexed_tail(
        &self,
        namespace: &NamespaceId,
        version: u64,
        known: Option<&str>,
    ) -> Result<(UnindexedTail, bool), String> {
        if let Some(fetch) = &self.unindexed.fetcher {
            // Stands in for the HTTP hop: a remote writer.
            return fetch(namespace, version, known)
                .map(|tail| (tail, true))
                .map_err(|e| e.to_string());
        }
        // When multi-pod ingest records `holder_address` on the writer lease
        // row, route strong-read tail fetches straight to that shard's
        // leaseholder instead of a load-balanced `KOSHA_INGEST_HOST`.
        let leaseholder_host = if self.ingest_host.is_some()
            || self.shard_forward.enabled
            || self.placement.is_rendezvous()
        {
            self.writer_leases
                .lease_info(namespace, &self.controller)
                .ok()
                .flatten()
                .and_then(|info| {
                    let addr = info.holder_address?;
                    let trimmed = addr.trim().trim_end_matches('/').to_string();
                    if trimmed.is_empty() {
                        return None;
                    }
                    let is_self = self.ingest_host.is_none()
                        && (info.holder == self.writer_leases.holder()
                            || self
                                .writer_leases
                                .holder_address()
                                .is_some_and(|own| own.trim_end_matches('/') == trimmed.as_str()));
                    (!is_self).then_some(trimmed)
                })
        } else {
            None
        };
        let target_host = leaseholder_host.as_deref().or(self.ingest_host.as_deref());
        let Some(host) = target_host else {
            return self
                .indexer
                .unindexed_tail(namespace, Some(version), known)
                .map_err(|e| e.to_string())?
                .map(|tail| (tail, false))
                .ok_or_else(|| "the namespace is unknown to the writer".to_string());
        };
        let Some(key) = self.internal_service_key.as_deref() else {
            return Err("KOSHA_INTERNAL_API_KEY is not set on this pod; it \
                        authenticates the read of the ingest pod's unindexed tail"
                .to_string());
        };
        let Some(client) = self
            .unindexed
            .http
            .as_ref()
            .or(self.shard_forward.http.as_ref())
        else {
            return Err("no HTTP client for the ingest pod".to_string());
        };
        let mut url = format!(
            "{}/internal/namespaces/{}/unindexed?manifest_version={version}",
            host.trim_end_matches('/'),
            encode_path_segment(&namespace.0)
        );
        if let Some(known) = known {
            url.push_str("&if_none_match=");
            url.push_str(&encode_path_segment(known));
        }
        let response = client
            .get(&url)
            .header("authorization", format!("Bearer {key}"))
            .send()
            .map_err(|e| format!("ingest pod ({host}) unreachable: {e}"))?;
        let status = response.status();
        let body = response
            .text()
            .map_err(|e| format!("reading the ingest pod's answer: {e}"))?;
        if !status.is_success() {
            return Err(format!("ingest pod answered {status}: {body}"));
        }
        serde_json::from_str(&body)
            .map(|tail| (tail, true))
            .map_err(|e| format!("malformed tail from the ingest pod: {e}"))
    }

    /// Cache `tail` directly in memory for zero-disk inline scanning (#703).
    fn install_inline_tail(
        &self,
        namespace: &NamespaceId,
        tail: UnindexedTail,
    ) -> Arc<TailSegment> {
        let docs = tail.documents.len() as u64;
        let inline_docs = (!tail.documents.is_empty()).then(|| Arc::new(tail.documents));
        let built = Arc::new(TailSegment {
            fingerprint: tail.fingerprint,
            base_version: tail.manifest_version,
            docs,
            segment: None,
            inline_docs,
            masked: tail.masked,
            dir: None,
            augmented: Mutex::new(None),
        });
        self.unindexed
            .inline_tails
            .lock()
            .unwrap()
            .insert(namespace.clone(), Arc::clone(&built));
        built
    }

    /// Build `tail` into a transient single-shard segment and make it the
    /// namespace's cached tail (replacing, and forgetting, the previous one).
    fn install_tail(
        &self,
        namespace: &NamespaceId,
        base: &Manifest,
        tail: UnindexedTail,
    ) -> Result<Arc<TailSegment>, KoshaError> {
        let build_lock = self.unindexed.build_lock(namespace);
        let _build = build_lock.lock().unwrap();
        if let Some(existing) = self.unindexed.tails.lock().unwrap().get(namespace) {
            if existing.fingerprint == tail.fingerprint {
                return Ok(Arc::clone(existing));
            }
        }
        let docs = tail.documents.len() as u64;
        let (segment, dir) = if tail.documents.is_empty() {
            (None, None)
        } else {
            let id = SegmentId(format!(
                "{TAIL_SEGMENT_PREFIX}{}-{}",
                self.unindexed.instance,
                self.unindexed.next_segment.fetch_add(1, Ordering::Relaxed)
            ));
            let dir = self.data_dir.join(&namespace.0).join(&id.0);
            let _ = std::fs::remove_dir_all(&dir);
            // Transient tail segments live briefly on local disk only: force a
            // single posting shard + single `filters.bin` (6 files instead of
            // 265+) so continuous writes don't thrash directory creation (#703).
            let mut writer = kosha_segment::SegmentWriter::new(id.clone(), dir.clone())
                .with_analysis(&base.analysis_config())
                .with_time_field(base.effective_time_field())
                .with_single_posting_shard()
                .with_filters_write_version(1);
            for doc in tail.documents {
                writer.add_document(doc.id, doc.fields);
            }
            let footer = match writer.finalize(self.indexer.bm25_params().clone()) {
                Ok(footer) => footer,
                Err(e) => {
                    let _ = std::fs::remove_dir_all(&dir);
                    return Err(e);
                }
            };
            (Some((id, Arc::new(footer))), Some(dir))
        };
        let built = Arc::new(TailSegment {
            fingerprint: tail.fingerprint,
            base_version: tail.manifest_version,
            docs,
            segment,
            inline_docs: None,
            masked: tail.masked,
            dir,
            augmented: Mutex::new(None),
        });
        let previous = self
            .unindexed
            .tails
            .lock()
            .unwrap()
            .insert(namespace.clone(), Arc::clone(&built));
        if let Some(previous) = previous {
            self.forget_tail(namespace, &previous);
        }
        Ok(built)
    }

    pub(crate) fn drop_cached_tail(&self, namespace: &NamespaceId) {
        self.unindexed
            .inline_tails
            .lock()
            .unwrap()
            .remove(namespace);
        let previous = self.unindexed.tails.lock().unwrap().remove(namespace);
        if let Some(previous) = previous {
            self.forget_tail(namespace, &previous);
        }
    }

    fn forget_tail(&self, namespace: &NamespaceId, tail: &TailSegment) {
        if let Some((segment_id, _)) = &tail.segment {
            self.searcher.forget_segment(namespace, segment_id);
            // A shard's tail (#207) is searched, and cached, through the
            // sharded root's merged view.
            if let Some((root, merged)) = crate::merged_view_alias(namespace, segment_id) {
                self.searcher.forget_segment(&root, &merged);
            }
        }
    }
}

// ─── GET /internal/namespaces/{ns}/unindexed ────────────────────────────────

/// The ingest pod's unindexed tail of a namespace, for a query pod's strong
/// search. Internal-credential only (checked by `route`). Query parameters:
/// `manifest_version` (the reader's version: on a mismatch only a `stale`
/// marker is returned) and `if_none_match` (a fingerprint the reader holds:
/// if still current only a `not_modified` marker is returned).
///
/// The reader holds only stored manifests, so a local version this writer
/// has not published is answered `stale` even when its number matches
/// ([`kosha_write::Indexer::published_unindexed_tail`]).
pub fn handle_internal_unindexed(namespace: &str, query: &str, state: &AppState) -> String {
    if state.ingest_host.is_some() {
        return crate::api_error(
            crate::ErrorCode::NotFound,
            "not a writer: this pod holds no unindexed writes",
        );
    }
    let mut manifest_version = None;
    let mut if_none_match = None;
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        match key {
            "manifest_version" => match value.parse::<u64>() {
                Ok(v) => manifest_version = Some(v),
                Err(_) => {
                    return crate::api_error(
                        crate::ErrorCode::InvalidArgument,
                        "'manifest_version' must be an integer",
                    );
                }
            },
            "if_none_match" => if_none_match = Some(crate::url_decode(value)),
            _ => {}
        }
    }
    let namespace = NamespaceId(namespace.to_string());
    let first = state.indexer.published_unindexed_tail(
        &namespace,
        manifest_version,
        if_none_match.as_deref(),
    );
    // #756 / Phase V.1: if an indexer published a newer manifest ahead of this
    // ingest pod (`requested > local`), rebase the write manifest on demand so
    // strong reads succeed immediately instead of stalling 2 s and falling back
    // to eventual consistency.
    let result = match first {
        Ok(Some(ref tail))
            if tail.stale
                && manifest_version.is_some_and(|wanted| wanted > tail.manifest_version) =>
        {
            let _ = state.refresh_write_manifest(&namespace);
            state.indexer.published_unindexed_tail(
                &namespace,
                manifest_version,
                if_none_match.as_deref(),
            )
        }
        other => other,
    };
    // Refused because this writer's version is unpublished although its
    // number matches: the reader waits for a publication, so make sure one
    // is coming. Not every version bump queues one (a delete, a schema
    // change), and a publication that conflicts with the version another
    // pod published rebases onto it and publishes the next one.
    if let Ok(Some(tail)) = &result {
        if tail.stale
            && tail.base_published == Some(false)
            && manifest_version == Some(tail.manifest_version)
        {
            state.kick_publication(&namespace);
        }
    }
    match result {
        Ok(Some(tail)) => crate::json_ok(&tail),
        Ok(None) => crate::api_error(
            crate::ErrorCode::NotFound,
            &format!("namespace '{}' not found", namespace.0),
        ),
        Err(e) => crate::server_error("unindexed tail error", &e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consistency_parses_strictly() {
        assert_eq!(Consistency::parse("STRONG"), Some(Consistency::Strong));
        assert_eq!(Consistency::parse("eventual"), Some(Consistency::Eventual));
        assert_eq!(Consistency::parse("session"), None);
        assert_eq!(Consistency::from_json(None), Ok(None));
        assert!(Consistency::from_json(Some(&serde_json::json!(1))).is_err());
        assert!(Consistency::from_json(Some(&serde_json::json!("weak"))).is_err());
    }

    #[test]
    fn unindexed_cap_checks_both_limits() {
        let cap = UnindexedCap {
            max_bytes: 100,
            max_docs: Some(3),
        };
        assert!(!cap.exceeded(2, 99));
        assert!(cap.exceeded(3, 0));
        assert!(cap.exceeded(0, 100));
        let off = UnindexedCap {
            max_bytes: 0,
            max_docs: None,
        };
        assert!(!off.exceeded(usize::MAX, u64::MAX));
    }

    #[test]
    fn namespaces_are_encoded_as_one_path_segment() {
        assert_eq!(encode_path_segment("tenant/ns a"), "tenant%2Fns%20a");
        assert_eq!(crate::path_decode(&encode_path_segment("t/x-1")), "t/x-1");
        assert_eq!(
            crate::path_decode(&encode_path_segment("c++ café")),
            "c++ café"
        );
    }

    #[test]
    fn inline_tail_merges_filter_ids_sort_and_pagination() {
        use kosha_core::{
            Document, DocumentId, Field, FilterClause, ScoredDocument, SearchQuery, SearchResult,
            SortOrder, SortSpec, TotalHitsRelation,
        };
        let mut q: SearchQuery = serde_json::from_value(serde_json::json!({
            "query_text": "",
            "filter": {
                "bool": {
                    "must": [
                        {"term": {"service": "api"}},
                        {"range": {"@timestamp": {"gte": "2026-12-01T00:00:02Z"}}}
                    ]
                }
            },
            "sort": [{"@timestamp": {"order": "desc"}}],
            "from": 1,
            "max_results": 2
        }))
        .unwrap();
        assert!(query_can_inline_tail(&q));

        // Base flushed result (fetched from=0, limit=from+max_results=3).
        let mut base = SearchResult {
            results: vec![ScoredDocument {
                doc_id: DocumentId("flushed-1".into()),
                score: 1.0,
                fields: vec![
                    Field::date_val("@timestamp", "2026-12-01T00:00:03Z"),
                    Field::keyword("service", "api"),
                ],
                highlights: None,
                highlight: None,
                rank_details: None,
                fused_score: None,
                rerank_score: None,
                sort: None,
                distance: None,
            }],
            total_hits: 1,
            total_hits_relation: TotalHitsRelation::Eq,
            aggregations: None,
            knn_degraded_segments: None,
            rerank_degraded: None,
            rerank_degraded_reason: None,
            knn_mode: None,
            knn_filtered_candidates: None,
            exhaustive_search_count: 0,
            consistency_fallback: None,
            prefix_expansions_truncated: None,
        };

        let tail = Arc::new(vec![
            Document {
                id: DocumentId("tail-old".into()),
                fields: vec![
                    Field::date_val("@timestamp", "2026-12-01T00:00:01Z"),
                    Field::keyword("service", "api"),
                ],
            },
            Document {
                id: DocumentId("tail-mid".into()),
                fields: vec![
                    Field::date_val("@timestamp", "2026-12-01T00:00:02Z"),
                    Field::keyword("service", "api"),
                ],
            },
            Document {
                id: DocumentId("tail-new".into()),
                fields: vec![
                    Field::date_val("@timestamp", "2026-12-01T00:00:05Z"),
                    Field::keyword("service", "api"),
                ],
            },
            Document {
                id: DocumentId("tail-other-svc".into()),
                fields: vec![
                    Field::date_val("@timestamp", "2026-12-01T00:00:06Z"),
                    Field::keyword("service", "billing"),
                ],
            },
        ]);

        merge_inline_tail(&mut base, &[Arc::clone(&tail)], &q, 1, 2).unwrap();
        // Matching docs in desc order: tail-new (05Z), flushed-1 (03Z), tail-mid (02Z).
        // Total = 3; page from=1, limit=2 => [flushed-1, tail-mid].
        assert_eq!(base.total_hits, 3);
        let ids: Vec<&str> = base.results.iter().map(|h| h.doc_id.0.as_str()).collect();
        assert_eq!(ids, vec!["flushed-1", "tail-mid"]);

        // Ids filter also evaluates inline without building a segment.
        q.filter = Some(FilterClause::Ids {
            ids: kosha_core::IdsFilter {
                values: vec!["tail-old".into(), "tail-new".into()],
            },
        });
        q.sort = vec![SortSpec {
            fields: HashMap::from([(
                "_id".into(),
                SortOrder {
                    order: "asc".into(),
                    missing: None,
                },
            )]),
            geo_distance: None,
        }];
        assert!(query_can_inline_tail(&q));
        let mut empty = SearchResult {
            results: Vec::new(),
            total_hits: 0,
            total_hits_relation: TotalHitsRelation::Eq,
            aggregations: None,
            knn_degraded_segments: None,
            rerank_degraded: None,
            rerank_degraded_reason: None,
            knn_mode: None,
            knn_filtered_candidates: None,
            exhaustive_search_count: 0,
            consistency_fallback: None,
            prefix_expansions_truncated: None,
        };
        merge_inline_tail(&mut empty, &[tail], &q, 0, 10).unwrap();
        assert_eq!(empty.total_hits, 2);
        let ids: Vec<&str> = empty.results.iter().map(|h| h.doc_id.0.as_str()).collect();
        assert_eq!(ids, vec!["tail-new", "tail-old"]);

        // Lexical query falls back to transient segment build.
        q.query_text = "timeout".into();
        assert!(!query_can_inline_tail(&q));
    }

    #[test]
    fn inline_tail_sorts_list_valued_keyword_by_min_asc_and_max_desc() {
        use kosha_core::{
            Document, DocumentId, Field, SearchQuery, SearchResult, TotalHitsRelation,
        };

        let tail = Arc::new(vec![
            Document {
                id: DocumentId("d0".into()),
                fields: vec![Field::keyword("tags", r#"["k0","j2"]"#)],
            },
            Document {
                id: DocumentId("d1".into()),
                fields: vec![Field::keyword("tags", r#"["k4","j0"]"#)],
            },
            Document {
                id: DocumentId("d2".into()),
                fields: vec![Field::keyword("tags", r#"["k2","j1"]"#)],
            },
            Document {
                id: DocumentId("d3".into()),
                fields: vec![Field::keyword("tags", "[]")],
            },
        ]);

        let run = |order: &str| {
            let q: SearchQuery = serde_json::from_value(serde_json::json!({
                "query_text": "",
                "sort": [
                    { "tags": { "order": order } },
                    { "_id": { "order": "asc" } }
                ],
                "max_results": 10
            }))
            .unwrap();
            assert!(query_can_inline_tail(&q));
            let mut res = SearchResult {
                results: Vec::new(),
                total_hits: 0,
                total_hits_relation: TotalHitsRelation::Eq,
                aggregations: None,
                knn_degraded_segments: None,
                rerank_degraded: None,
                rerank_degraded_reason: None,
                knn_mode: None,
                knn_filtered_candidates: None,
                exhaustive_search_count: 0,
                consistency_fallback: None,
                prefix_expansions_truncated: None,
            };
            merge_inline_tail(&mut res, &[Arc::clone(&tail)], &q, 0, 10).unwrap();
            res.results
                .into_iter()
                .map(|h| h.doc_id.0)
                .collect::<Vec<_>>()
        };

        // Ascending uses smallest element per list; empty list `d3` sorts as missing (first for asc).
        // d3: missing, d1: j0, d2: j1, d0: j2.
        assert_eq!(run("asc"), vec!["d3", "d1", "d2", "d0"]);
        // Descending uses largest element per list; empty list `d3` sorts as missing (last for desc).
        // d1: k4, d2: k2, d0: k0, d3: missing.
        assert_eq!(run("desc"), vec!["d1", "d2", "d0", "d3"]);
    }
}
