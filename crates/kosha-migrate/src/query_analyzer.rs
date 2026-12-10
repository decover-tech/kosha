//! Query-log compatibility analyzer (`kosha migrate analyze-queries`, #963).
//!
//! Reads a JSONL file of captured Elasticsearch / OpenSearch `_search` request
//! bodies (from slow logs, reverse-proxy logs, or application logs), evaluates
//! each against `crates/kosha-opensearch` (`translate_search`) and the
//! compatibility semantics documented in `docs/compat/opensearch.json`, and
//! emits a report grouped by canonical query shape with `% fully supported`,
//! `% partial`, `% unsupported`, and concrete rewrite hints.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::connector::MigrateError;

/// Compatibility classification for a single query or query shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryCompatibility {
    Supported,
    Partial,
    Unsupported,
}

impl QueryCompatibility {
    pub fn as_str(self) -> &'static str {
        match self {
            QueryCompatibility::Supported => "supported",
            QueryCompatibility::Partial => "partial",
            QueryCompatibility::Unsupported => "unsupported",
        }
    }
}

/// One compatibility finding (partial semantic difference or unsupported
/// construct) with a concrete rewrite hint.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CompatibilityFinding {
    pub level: QueryCompatibility,
    pub construct: String,
    pub detail: String,
    pub rewrite_hint: String,
}

/// Aggregated report entry for one canonical query shape.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryShapeSummary {
    pub shape: String,
    pub count: u64,
    pub pct: f64,
    pub status: QueryCompatibility,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub findings: Vec<CompatibilityFinding>,
    pub example_line: usize,
}

/// Full query-log analysis summary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryAnalysisReport {
    pub source_kind: String,
    pub total_queries: u64,
    pub parse_errors: u64,
    pub fully_supported_count: u64,
    pub fully_supported_pct: f64,
    pub partial_count: u64,
    pub partial_pct: f64,
    pub unsupported_count: u64,
    pub unsupported_pct: f64,
    pub shapes: Vec<QueryShapeSummary>,
}

/// Optional compatibility-matrix notes loaded from `docs/compat/opensearch.json`.
#[derive(Debug, Default)]
pub struct CompatMatrixNotes {
    notes_by_id: BTreeMap<String, String>,
}

impl CompatMatrixNotes {
    pub fn from_file(path: &Path) -> Result<Self, MigrateError> {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            MigrateError::Config(format!(
                "failed to read compat matrix {}: {e}",
                path.display()
            ))
        })?;
        let val: Value = serde_json::from_str(&raw).map_err(|e| {
            MigrateError::Config(format!(
                "invalid JSON in compat matrix {}: {e}",
                path.display()
            ))
        })?;
        let mut notes_by_id = BTreeMap::new();
        if let Some(cases) = val.get("cases").and_then(Value::as_array) {
            for case in cases {
                if let (Some(id), Some(note)) = (
                    case.get("id").and_then(Value::as_str),
                    case.get("note").and_then(Value::as_str),
                ) {
                    notes_by_id.insert(id.to_string(), note.to_string());
                }
            }
        }
        Ok(Self { notes_by_id })
    }

    fn note(&self, id: &str, fallback: &str) -> String {
        self.notes_by_id
            .get(id)
            .cloned()
            .unwrap_or_else(|| fallback.to_string())
    }
}

/// Analyze a JSONL file of captured ES/OS `_search` request bodies.
pub fn analyze_query_log_file(
    path: &Path,
    source_kind: &str,
    compat_matrix: Option<&Path>,
) -> Result<QueryAnalysisReport, MigrateError> {
    let file = File::open(path).map_err(|e| {
        MigrateError::Io(format!("failed to open query log {}: {e}", path.display()))
    })?;
    let matrix = match compat_matrix {
        Some(p) => CompatMatrixNotes::from_file(p)?,
        None => CompatMatrixNotes::default(),
    };
    analyze_query_log_reader(BufReader::new(file), source_kind, &matrix)
}

/// Analyze a JSONL reader of captured ES/OS `_search` request bodies.
pub fn analyze_query_log_reader<R: BufRead>(
    reader: R,
    source_kind: &str,
    matrix: &CompatMatrixNotes,
) -> Result<QueryAnalysisReport, MigrateError> {
    struct ShapeAcc {
        count: u64,
        status: QueryCompatibility,
        findings: BTreeSet<CompatibilityFinding>,
        example_line: usize,
    }

    let mut total_queries = 0u64;
    let mut parse_errors = 0u64;
    let mut supported = 0u64;
    let mut partial = 0u64;
    let mut unsupported = 0u64;
    let mut shapes_map: BTreeMap<String, ShapeAcc> = BTreeMap::new();

    for (idx, line_res) in reader.lines().enumerate() {
        let line_no = idx + 1;
        let line = line_res?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(raw_val) = serde_json::from_str::<Value>(trimmed) else {
            parse_errors += 1;
            continue;
        };
        let Some(body_obj) = unwrap_search_body(&raw_val) else {
            parse_errors += 1;
            continue;
        };

        total_queries += 1;
        let (status, findings) = evaluate_search_body(&body_obj, matrix);
        match status {
            QueryCompatibility::Supported => supported += 1,
            QueryCompatibility::Partial => partial += 1,
            QueryCompatibility::Unsupported => unsupported += 1,
        }

        let shape = canonical_query_shape(&body_obj);
        let entry = shapes_map.entry(shape).or_insert_with(|| ShapeAcc {
            count: 0,
            status,
            findings: BTreeSet::new(),
            example_line: line_no,
        });
        entry.count += 1;
        // Escalate shape status if any instance in the shape is worse.
        if status > entry.status {
            entry.status = status;
        }
        for f in findings {
            entry.findings.insert(f);
        }
    }

    let denom = total_queries.max(1) as f64;
    let mut shapes: Vec<QueryShapeSummary> = shapes_map
        .into_iter()
        .map(|(shape, acc)| QueryShapeSummary {
            shape,
            count: acc.count,
            pct: (acc.count as f64 / denom) * 100.0,
            status: acc.status,
            findings: acc.findings.into_iter().collect(),
            example_line: acc.example_line,
        })
        .collect();

    shapes.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.shape.cmp(&b.shape)));

    Ok(QueryAnalysisReport {
        source_kind: source_kind.to_string(),
        total_queries,
        parse_errors,
        fully_supported_count: supported,
        fully_supported_pct: if total_queries > 0 {
            (supported as f64 / denom) * 100.0
        } else {
            0.0
        },
        partial_count: partial,
        partial_pct: if total_queries > 0 {
            (partial as f64 / denom) * 100.0
        } else {
            0.0
        },
        unsupported_count: unsupported,
        unsupported_pct: if total_queries > 0 {
            (unsupported as f64 / denom) * 100.0
        } else {
            0.0
        },
        shapes,
    })
}

/// Evaluate a single ES/OS `_search` request body against `kosha-opensearch`
/// and the documented partial-support rules.
pub fn evaluate_search_body(
    body: &Map<String, Value>,
    matrix: &CompatMatrixNotes,
) -> (QueryCompatibility, Vec<CompatibilityFinding>) {
    let mut findings = Vec::new();
    let empty_params = Map::new();

    match kosha_opensearch::search::translate_search(body, &empty_params) {
        Ok(_) => {
            collect_partial_findings(body, matrix, &mut findings);
            let status = if findings.is_empty() {
                QueryCompatibility::Supported
            } else {
                QueryCompatibility::Partial
            };
            (status, findings)
        }
        Err(err) => {
            let reason = err.to_string();
            let (construct, hint) = rewrite_hint_for_unsupported(&reason, body);
            findings.push(CompatibilityFinding {
                level: QueryCompatibility::Unsupported,
                construct,
                detail: reason,
                rewrite_hint: hint,
            });
            // Also surface any partial findings so the user sees all issues on the query.
            collect_partial_findings(body, matrix, &mut findings);
            (QueryCompatibility::Unsupported, findings)
        }
    }
}

/// Extract the `_search` body object from either a raw `_search` JSON line or
/// common log wrappers (`{"body": {...}}`, `{"request": {...}}`, `{"source": "..."}`).
fn unwrap_search_body(val: &Value) -> Option<Map<String, Value>> {
    let obj = val.as_object()?;
    const SEARCH_KEYS: &[&str] = &[
        "query",
        "aggs",
        "aggregations",
        "sort",
        "size",
        "from",
        "knn",
        "post_filter",
        "highlight",
        "collapse",
        "search_after",
        "_source",
    ];
    if SEARCH_KEYS.iter().any(|k| obj.contains_key(*k)) || obj.is_empty() {
        return Some(obj.clone());
    }
    for wrapper_key in ["body", "request", "source", "search_body"] {
        if let Some(inner) = obj.get(wrapper_key) {
            match inner {
                Value::Object(m) => return Some(m.clone()),
                Value::String(s) => {
                    if let Ok(Value::Object(m)) = serde_json::from_str::<Value>(s) {
                        return Some(m);
                    }
                }
                _ => {}
            }
        }
    }
    Some(obj.clone())
}

/// Collect partial-support / semantic-difference findings for constructs that
/// `kosha-opensearch` accepts but handles with documented differences.
fn collect_partial_findings(
    body: &Map<String, Value>,
    matrix: &CompatMatrixNotes,
    out: &mut Vec<CompatibilityFinding>,
) {
    // 1. Top-level body keys with partial or ignored behavior.
    if body.get("post_filter").is_some_and(|v| !v.is_null()) {
        out.push(CompatibilityFinding {
            level: QueryCompatibility::Partial,
            construct: "post_filter".to_string(),
            detail: matrix.note(
                "body_key.post_filter",
                "post_filter also narrows aggregations in Kosha",
            ),
            rewrite_hint: "Run a separate unfiltered aggregation query if facet counts must ignore post_filter.".to_string(),
        });
    }
    if body.get("min_score").is_some_and(|v| !v.is_null()) {
        out.push(CompatibilityFinding {
            level: QueryCompatibility::Partial,
            construct: "min_score".to_string(),
            detail: matrix.note(
                "body_key.min_score",
                "Hits scoring below min_score are dropped from the returned page",
            ),
            rewrite_hint: "Expect fewer than `size` hits when min_score filters out page results; over-fetch if a fixed page size is required.".to_string(),
        });
    }
    const IGNORED_BODY_KEYS: &[&str] = &[
        "suggest",
        "rescore",
        "script_fields",
        "terminate_after",
        "timeout",
        "explain",
        "profile",
        "stored_fields",
        "docvalue_fields",
        "runtime_mappings",
        "indices_boost",
        "seq_no_primary_term",
        "version",
        "stats",
    ];
    let ignored_present: Vec<&str> = IGNORED_BODY_KEYS
        .iter()
        .copied()
        .filter(|k| body.contains_key(*k))
        .collect();
    if !ignored_present.is_empty() {
        out.push(CompatibilityFinding {
            level: QueryCompatibility::Partial,
            construct: format!("body_key:{}", ignored_present.join(",")),
            detail: format!(
                "Ignored top-level body key(s): {}",
                ignored_present.join(", ")
            ),
            rewrite_hint: "Remove ignored keys or replace `suggest` with `/v1/namespaces/{ns}/complete` and `rescore` with Kosha `rerank`.".to_string(),
        });
    }

    // 2. Sort options with partial semantics.
    if let Some(sort) = body.get("sort") {
        inspect_sort_partial(sort, matrix, out);
    }

    // 3. Query tree partial constructs.
    if let Some(query) = body.get("query") {
        inspect_query_partial(query, false, matrix, out);
    }

    // 4. Aggregations partial constructs.
    if let Some(Value::Object(aggs)) = body.get("aggs").or_else(|| body.get("aggregations")) {
        inspect_aggs_partial(aggs, matrix, out);
    }
}

fn inspect_sort_partial(
    sort: &Value,
    matrix: &CompatMatrixNotes,
    out: &mut Vec<CompatibilityFinding>,
) {
    let items: Vec<&Value> = match sort {
        Value::Array(arr) => arr.iter().collect(),
        other => vec![other],
    };
    for item in items {
        match item {
            Value::String(s) if s == "_doc" => {
                out.push(CompatibilityFinding {
                    level: QueryCompatibility::Partial,
                    construct: "sort._doc".to_string(),
                    detail: matrix.note("sort.doc", "sort by _doc uses stable internal order"),
                    rewrite_hint: "For deterministic pagination, sort by `_id` or a timestamp + `_id` tiebreak.".to_string(),
                });
            }
            Value::Object(map) => {
                for (field, spec) in map {
                    if field == "_doc" {
                        out.push(CompatibilityFinding {
                            level: QueryCompatibility::Partial,
                            construct: "sort._doc".to_string(),
                            detail: matrix.note("sort.doc", "sort by _doc uses stable internal order"),
                            rewrite_hint: "For deterministic pagination, sort by `_id` or a timestamp + `_id` tiebreak.".to_string(),
                        });
                    }
                    if let Some(spec_obj) = spec.as_object() {
                        let extra: Vec<&str> = ["mode", "nested", "nested_path", "nested_filter"]
                            .into_iter()
                            .filter(|k| spec_obj.contains_key(*k))
                            .collect();
                        if !extra.is_empty() {
                            out.push(CompatibilityFinding {
                                level: QueryCompatibility::Partial,
                                construct: format!("sort.options({})", extra.join(",")),
                                detail: matrix.note(
                                    "sort.options",
                                    "Sort `mode` / `nested` options are not applied",
                                ),
                                rewrite_hint: "Pre-compute a single sortable scalar field at index time if multi-value sort mode matters.".to_string(),
                            });
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

fn inspect_query_partial(
    node: &Value,
    in_filter: bool,
    matrix: &CompatMatrixNotes,
    out: &mut Vec<CompatibilityFinding>,
) {
    let Some(map) = node.as_object() else {
        return;
    };
    for (kind, spec) in map {
        match kind.as_str() {
            "bool" => {
                if let Some(b) = spec.as_object() {
                    for (clause_key, child) in b {
                        let child_filter =
                            in_filter || matches!(clause_key.as_str(), "filter" | "must_not");
                        match child {
                            Value::Array(arr) => {
                                for c in arr {
                                    inspect_query_partial(c, child_filter, matrix, out);
                                }
                            }
                            other => inspect_query_partial(other, child_filter, matrix, out),
                        }
                    }
                }
            }
            "multi_match" => {
                if let Some(m) = spec.as_object() {
                    let mm_type = m
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("best_fields");
                    if matches!(mm_type, "best_fields" | "cross_fields" | "most_fields") {
                        out.push(CompatibilityFinding {
                            level: QueryCompatibility::Partial,
                            construct: format!("multi_match({mm_type})"),
                            detail: matrix.note(
                                "query.multi_match",
                                "multi_match scores every type as most_fields (field boosts are kept)",
                            ),
                            rewrite_hint: "Tune per-field boosts (`title^3`) if best_fields/cross_fields tie-breaking is critical.".to_string(),
                        });
                    }
                }
            }
            "wildcard" => {
                out.push(CompatibilityFinding {
                    level: QueryCompatibility::Partial,
                    construct: "wildcard".to_string(),
                    detail: matrix.note(
                        "query.wildcard",
                        "One wildcard per query, with `*` and `?`",
                    ),
                    rewrite_hint: "Prefer `prefix` or an `edge_ngram` analyzer for high-QPS prefix/type-ahead matching.".to_string(),
                });
            }
            "function_score" => {
                out.push(CompatibilityFinding {
                    level: QueryCompatibility::Partial,
                    construct: "function_score".to_string(),
                    detail: matrix.note(
                        "query.function_score",
                        "field_value_factor and gauss/exp/linear decays translate to Kosha rank_by",
                    ),
                    rewrite_hint: "Validate score magnitudes against Kosha `rank_by` weights on a sample of real queries.".to_string(),
                });
                if let Some(inner) = spec.get("query") {
                    inspect_query_partial(inner, in_filter, matrix, out);
                }
            }
            "script_score" => {
                out.push(CompatibilityFinding {
                    level: QueryCompatibility::Partial,
                    construct: "script_score.cosine".to_string(),
                    detail: matrix.note(
                        "query.script_score.cosine",
                        "cosineSimilarity script_score translates to a filtered kNN search",
                    ),
                    rewrite_hint: "Rewrite as a native top-level `knn` clause for clearer control over `k` and `num_candidates`.".to_string(),
                });
                if let Some(inner) = spec.get("query") {
                    inspect_query_partial(inner, true, matrix, out);
                }
            }
            "range" => {
                if let Some(fields) = spec.as_object() {
                    for fspec in fields.values() {
                        if let Some(fobj) = fspec.as_object() {
                            if fobj.contains_key("format") || fobj.contains_key("relation") {
                                out.push(CompatibilityFinding {
                                    level: QueryCompatibility::Partial,
                                    construct: "range.options".to_string(),
                                    detail: matrix.note(
                                        "filter.range.options",
                                        "range `format` and `relation` options are ignored; `time_zone` shifts zone-less dates to UTC",
                                    ),
                                    rewrite_hint: "Pass ISO-8601 / RFC 3339 UTC timestamps in range bounds.".to_string(),
                                });
                            }
                        }
                    }
                }
            }
            "term" | "terms" | "exists" | "prefix" if !in_filter => {
                out.push(CompatibilityFinding {
                    level: QueryCompatibility::Partial,
                    construct: format!("query.{kind}"),
                    detail: matrix.note(
                        "query.term_level",
                        "Term-level clause in query context runs as a Kosha filter (matches same docs without BM25 score)",
                    ),
                    rewrite_hint: format!("Move `{kind}` into `bool.filter` explicitly if constant scoring is intended."),
                });
            }
            _ => {}
        }
    }
}

fn inspect_aggs_partial(
    aggs: &Map<String, Value>,
    matrix: &CompatMatrixNotes,
    out: &mut Vec<CompatibilityFinding>,
) {
    for agg_body in aggs.values() {
        let Some(obj) = agg_body.as_object() else {
            continue;
        };
        if obj.contains_key("composite") {
            out.push(CompatibilityFinding {
                level: QueryCompatibility::Partial,
                construct: "aggregation.composite".to_string(),
                detail: matrix.note(
                    "aggregation.composite",
                    "Composite aggregation supports pagination via `after`",
                ),
                rewrite_hint: "Verify `sources` types and `after` cursor handling against Kosha's composite agg response.".to_string(),
            });
        }
        if let Some(Value::Object(sub)) = obj.get("aggs").or_else(|| obj.get("aggregations")) {
            inspect_aggs_partial(sub, matrix, out);
        }
    }
}

/// Produce a construct label and concrete rewrite hint for a `kosha-opensearch`
/// `Unsupported` error message.
fn rewrite_hint_for_unsupported(reason: &str, body: &Map<String, Value>) -> (String, String) {
    let lower = reason.to_ascii_lowercase();
    if lower.contains("has_child") || lower.contains("has_parent") {
        return (
            "join(has_child/has_parent)".to_string(),
            "Denormalize parent/child fields into a single document at migration time (Kosha has no parent/child joins).".to_string(),
        );
    }
    if lower.contains("nested") {
        return (
            "nested".to_string(),
            "Flatten nested fields at migration time (`--es-object-mode flatten-all`) or restrict `nested` queries to filter clauses only.".to_string(),
        );
    }
    if lower.contains("constant_score") || lower.contains("dis_max") || lower.contains("boosting") {
        return (
            "constant_score/dis_max/boosting".to_string(),
            "Rewrite `constant_score` as `bool.filter`, `dis_max` as `bool.should` with field boosts, or `boosting` as `bool.should` + `rank_by`.".to_string(),
        );
    }
    if lower.contains("script") {
        return (
            "script/script_score".to_string(),
            "Replace `script_score` with native `function_score` (`field_value_factor`/decay) or `knn`, and replace script filters with pre-computed fields.".to_string(),
        );
    }
    if lower.contains("geo_shape") {
        return (
            "geo_shape".to_string(),
            "Rewrite `geo_shape` using `geo_bounding_box`, `geo_polygon`, or `geo_distance` on a `geo_point` field.".to_string(),
        );
    }
    if lower.contains("more_like_this") {
        return (
            "more_like_this".to_string(),
            "Replace `more_like_this` with a vector `knn` similarity search or a `match` query over extracted key terms.".to_string(),
        );
    }
    if lower.contains("span_") || lower.contains("intervals") {
        return (
            "span/intervals".to_string(),
            "Rewrite proximity/span queries using `match_phrase` with `slop`.".to_string(),
        );
    }
    if lower.contains("regexp") {
        return (
            "regexp".to_string(),
            "Move `regexp` into a `bool.filter` (`regex` filter) or rewrite as `prefix` / `wildcard`.".to_string(),
        );
    }
    if lower.contains("multi_match") && lower.contains("phrase") {
        return (
            "multi_match(phrase)".to_string(),
            "Rewrite `multi_match` with `type: phrase` as a `bool.should` of per-field `match_phrase` clauses.".to_string(),
        );
    }
    if lower.contains("minimum_should_match") {
        return (
            "minimum_should_match".to_string(),
            "Use an integer `minimum_should_match` count (percentages and conditional expressions are not supported).".to_string(),
        );
    }
    if lower.contains("aggregation")
        || body.contains_key("aggs")
        || body.contains_key("aggregations")
    {
        return (
            "aggregation".to_string(),
            "Use supported aggregations: terms, composite, histogram, date_histogram, filters, cardinality, top_hits, min, max, sum, avg, value_count, stats, extended_stats, percentiles.".to_string(),
        );
    }
    (
        "dsl_clause".to_string(),
        "Rewrite using supported bool/match/match_phrase/term/terms/range/prefix/exists/geo/knn clauses (see docs/compat/opensearch.md).".to_string(),
    )
}

/// Build a canonical structural query-shape signature so similar queries from a
/// log group together regardless of literal values or field names.
pub fn canonical_query_shape(body: &Map<String, Value>) -> String {
    let mut parts = Vec::new();
    if let Some(q) = body.get("query") {
        parts.push(format!("query:{}", query_shape(q)));
    } else {
        parts.push("query:<none>".to_string());
    }
    if body.contains_key("knn") {
        parts.push("knn".to_string());
    }
    if let Some(pf) = body.get("post_filter") {
        parts.push(format!("post_filter:{}", query_shape(pf)));
    }
    if let Some(Value::Object(aggs)) = body.get("aggs").or_else(|| body.get("aggregations")) {
        let mut agg_kinds: Vec<String> = aggs.values().filter_map(agg_shape).collect();
        agg_kinds.sort();
        agg_kinds.dedup();
        if !agg_kinds.is_empty() {
            parts.push(format!("aggs:[{}]", agg_kinds.join(",")));
        }
    }
    if let Some(sort) = body.get("sort") {
        let s = sort_shape(sort);
        if !s.is_empty() {
            parts.push(format!("sort:[{s}]"));
        }
    }
    if body.contains_key("highlight") {
        parts.push("highlight".to_string());
    }
    if body.contains_key("collapse") {
        parts.push("collapse".to_string());
    }
    if body.contains_key("min_score") {
        parts.push("min_score".to_string());
    }
    parts.join(" + ")
}

fn query_shape(node: &Value) -> String {
    let Some(map) = node.as_object() else {
        return "?".to_string();
    };
    if map.is_empty() {
        return "empty".to_string();
    }
    let mut keys: Vec<&String> = map.keys().collect();
    keys.sort();
    let mut out = Vec::with_capacity(keys.len());
    for k in keys {
        let v = &map[k];
        match k.as_str() {
            "bool" => {
                if let Some(b) = v.as_object() {
                    let mut sub = Vec::new();
                    for clause in ["must", "filter", "should", "must_not"] {
                        if let Some(cv) = b.get(clause) {
                            let shapes: Vec<String> = match cv {
                                Value::Array(arr) => arr.iter().map(query_shape).collect(),
                                other => vec![query_shape(other)],
                            };
                            let mut uniq = shapes;
                            uniq.sort();
                            uniq.dedup();
                            if !uniq.is_empty() {
                                sub.push(format!("{clause}:[{}]", uniq.join(",")));
                            }
                        }
                    }
                    out.push(format!("bool({})", sub.join(",")));
                } else {
                    out.push("bool".to_string());
                }
            }
            "multi_match" => {
                let t = v
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("best_fields");
                out.push(format!("multi_match({t})"));
            }
            "nested" | "has_child" | "has_parent" | "constant_score" | "function_score"
            | "script_score" => {
                if let Some(inner) = v.get("query").or_else(|| v.get("filter")) {
                    out.push(format!("{k}({})", query_shape(inner)));
                } else {
                    out.push(k.clone());
                }
            }
            other => out.push(other.to_string()),
        }
    }
    out.join(",")
}

fn agg_shape(agg: &Value) -> Option<String> {
    let map = agg.as_object()?;
    let kind = map
        .keys()
        .find(|k| !matches!(k.as_str(), "aggs" | "aggregations" | "meta"))?;
    let sub_val = map.get("aggs").or_else(|| map.get("aggregations"));
    if let Some(Value::Object(sub_map)) = sub_val {
        let mut sub_kinds: Vec<String> = sub_map.values().filter_map(agg_shape).collect();
        sub_kinds.sort();
        sub_kinds.dedup();
        if !sub_kinds.is_empty() {
            return Some(format!("{kind}>[{}]", sub_kinds.join(",")));
        }
    }
    Some(kind.clone())
}

fn sort_shape(sort: &Value) -> String {
    let items: Vec<&Value> = match sort {
        Value::Array(arr) => arr.iter().collect(),
        other => vec![other],
    };
    let mut kinds = Vec::new();
    for item in items {
        match item {
            Value::String(s) => {
                if s == "_score" || s == "_doc" || s == "_id" {
                    kinds.push(s.as_str());
                } else {
                    kinds.push("field");
                }
            }
            Value::Object(m) => {
                for k in m.keys() {
                    if k == "_score" || k == "_doc" || k == "_id" || k == "_geo_distance" {
                        kinds.push(k.as_str());
                    } else {
                        kinds.push("field");
                    }
                }
            }
            _ => {}
        }
    }
    kinds.dedup();
    kinds.join(",")
}

/// Format a [`QueryAnalysisReport`] as a concise human-readable terminal table.
pub fn format_human_report(report: &QueryAnalysisReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "Query compatibility analysis ({}): {} queries ({} parse errors)\n",
        report.source_kind, report.total_queries, report.parse_errors
    ));
    out.push_str(&format!(
        "  Fully supported: {:>6} ({:5.1}%)\n",
        report.fully_supported_count, report.fully_supported_pct
    ));
    out.push_str(&format!(
        "  Partial:         {:>6} ({:5.1}%)\n",
        report.partial_count, report.partial_pct
    ));
    out.push_str(&format!(
        "  Unsupported:     {:>6} ({:5.1}%)\n",
        report.unsupported_count, report.unsupported_pct
    ));

    if !report.shapes.is_empty() {
        out.push_str("\nQuery shapes:\n");
        for s in &report.shapes {
            out.push_str(&format!(
                "  [{:<11}] {:>5} ({:5.1}%)  {}  (line {})\n",
                s.status.as_str().to_ascii_uppercase(),
                s.count,
                s.pct,
                s.shape,
                s.example_line
            ));
            for f in &s.findings {
                out.push_str(&format!(
                    "      - [{}] {}: {}\n        hint: {}\n",
                    f.level.as_str(),
                    f.construct,
                    f.detail,
                    f.rewrite_hint
                ));
            }
        }
    }
    out
}
