//! Cross-namespace index-pattern search, whole-namespace pruning, and
//! lossless hit/aggregation merging (#707).
//!
//! When an OpenSearch `_search`, `_count`, or `_msearch` targets an index
//! pattern (`logs-*`, `logs-2026-01,logs-2026-02`, `logs-*,-logs-debug`,
//! `_all`, `*`) or an alias pointing to multiple namespaces, this module:
//!
//! 1. Resolves the expression strictly inside the caller's tenant and
//!    `authz::may_see_namespace` allow-list.
//! 2. Prunes entire namespaces before segment hydration/opening when every
//!    segment footer proves the namespace cannot satisfy the query's filter
//!    (e.g. `@timestamp` range bounds).
//! 3. Runs `Searcher::search_partial` per surviving namespace, collecting
//!    tagged hits and raw `AggregationState` partials.
//! 4. Merges hits globally (respecting `sort`, `from`, `size`, and per-hit
//!    source `_index`) and merges `AggregationState` losslessly (DDSketch
//!    percentiles, HLL++ cardinality, histograms, stats, nested buckets)
//!    before finalizing once via `kosha_query::finish_aggregations`.

use std::cmp::Ordering;
use std::collections::HashMap;

use kosha_core::pattern::{is_pattern_expr, resolve_index_expression};
use kosha_core::{
    NamespaceId, ScoredDocument, SearchQuery, SortOrder, SortSpec, TotalHitsRelation,
};
use kosha_opensearch::response::build_search_response;
use kosha_opensearch::search::{translate_search, Context};
use kosha_query::{finish_aggregations, AggregationState};
use serde_json::{json, Map, Value};

use crate::opensearch_indices::visible_tenant_namespaces;
use crate::opensearch_routes::{bad_request, refuse_url_query, OsError};
use crate::unindexed::Consistency;
use crate::AppState;

/// Resolve an index expression (concrete name, alias, glob, comma list,
/// exclusion, or `_all`) against the caller's visible namespaces and aliases.
pub(crate) fn resolve_targets(expr: &str, tenant: &str, state: &AppState) -> Vec<String> {
    let visible = visible_tenant_namespaces(tenant, state);
    let aliases = state
        .controller
        .lock()
        .unwrap()
        .list_aliases(tenant)
        .unwrap_or_default();
    resolve_index_expression(expr, &visible, &aliases)
}

/// Whether `expr` should route through multi-target/alias resolution instead
/// of direct single-namespace dispatch.
///
/// Returns `Some(targets)` when `expr` is a pattern expression (`*`, `?`, `,`,
/// `-`, `_all`) OR matches an alias for `tenant`; returns `None` for a plain
/// concrete namespace name (preserving existing single-index error behavior).
pub(crate) fn resolve_pattern_or_alias(
    expr: &str,
    tenant: &str,
    state: &AppState,
) -> Option<Vec<String>> {
    if expr.is_empty() {
        return None;
    }
    let aliases = state
        .controller
        .lock()
        .unwrap()
        .list_aliases(tenant)
        .unwrap_or_default();
    let is_pattern = is_pattern_expr(expr);
    let is_alias = aliases.contains_key(expr);
    if !is_pattern && !is_alias {
        return None;
    }
    let visible = visible_tenant_namespaces(tenant, state);
    Some(resolve_index_expression(expr, &visible, &aliases))
}

/// Whole-namespace pre-hydration pruning: returns `false` only when we can
/// prove from locally available metadata that zero documents in `index` can
/// satisfy `filter` (empty namespace with no pending docs, or every segment's
/// local footer fails `footer_may_match`).
pub(crate) fn namespace_may_match(
    index: &str,
    query: &SearchQuery,
    tenant: &str,
    state: &AppState,
) -> bool {
    let root_id = NamespaceId(crate::tenant_namespace(tenant, index));
    if state.indexer.pending_doc_count(&root_id) > 0 {
        return true;
    }
    let Some(base_manifest) = state.indexer.manifest_shared(&root_id) else {
        return true;
    };
    let manifest = match state.indexer.shard_count(&root_id) {
        Some(_) => state.sharded_view(&root_id, base_manifest),
        None => base_manifest,
    };
    if manifest.segments.is_empty() {
        return false;
    }
    let Some(filter) = query.filter.as_ref() else {
        return true;
    };
    let time_field = manifest.effective_time_field();
    for entry in &manifest.segments {
        // #702 + #707: prune on manifest `time_bounds` before touching any footer.
        if query.has_prunable_filter() && query.manifest_entry_pruned_by_range(time_field, entry) {
            continue;
        }
        let dir = manifest.segment_dir(&state.data_dir, &root_id, &entry.segment_id);
        let footer = manifest.footer_or_read(&entry.segment_id, || {
            kosha_segment::SegmentReader::read_footer(&dir).ok()
        });
        match footer {
            Some(f) => {
                if kosha_core::footer_may_match(filter, &f) {
                    return true;
                }
            }
            // Unknown footer (unhydrated remote segment): keep conservatively.
            None => return true,
        }
    }
    false
}

/// Execute an OpenSearch `_search` over zero or more concrete namespaces
/// resolved from an index pattern or alias (#707).
pub(crate) fn search_multi(
    targets: &[String],
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    realtime: bool,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    let started = std::time::Instant::now();
    refuse_url_query(params)?;
    let (mut request, context) = translate_search(body, params)?;
    if realtime {
        request.insert("consistency".into(), json!("strong"));
    }
    let consistency = match Consistency::from_json(request.get("consistency")) {
        Ok(c) => c.unwrap_or_else(|| state.default_consistency()),
        Err(e) => return Err(bad_request(e)),
    };
    let mut orig_query: SearchQuery = serde_json::from_value(Value::Object(request.clone()))
        .map_err(|e| bad_request(format!("invalid search query: {e}")))?;
    orig_query
        .validate()
        .map_err(|e| bad_request(e.to_string()))?;
    if let Some(principal) = crate::authz::current_principal() {
        orig_query
            .apply_dls_fls(
                principal.mandatory_filter.as_deref(),
                principal.excluded_fields.as_deref(),
            )
            .map_err(|msg| OsError {
                status: 403,
                kind: "security_exception",
                reason: msg,
            })?;
    }
    let orig_query = orig_query;

    if targets.is_empty() {
        let aggs = finish_aggregations(&orig_query, HashMap::new())
            .map_err(|e| bad_request(e.to_string()))?;
        let mut resp = empty_search_response(started.elapsed().as_millis() as u64, 0, 0);
        if let Some(aggs) = aggs {
            resp["aggregations"] = serde_json::to_value(aggs).unwrap_or_else(|_| json!({}));
        }
        return Ok(resp);
    }

    let orig_from = orig_query.from;
    let orig_size = orig_query.max_results;
    let fetch_depth = orig_from.saturating_add(orig_size);

    let mut sub_query = orig_query.clone();
    sub_query.from = 0;
    sub_query.max_results = fetch_depth;

    let mut tagged_hits: Vec<(String, ScoredDocument)> = Vec::new();
    let mut merged_aggs: HashMap<String, AggregationState> = HashMap::new();
    let mut total_hits: usize = 0;
    let mut any_gte = false;
    let mut any_prefix_truncated = false;
    let mut skipped: usize = 0;
    let mut searched_count: usize = 0;

    for target in targets {
        if !namespace_may_match(target, &orig_query, tenant, state) {
            skipped += 1;
            continue;
        }
        let ns = NamespaceId(crate::tenant_namespace(tenant, target));
        let view = match state.search_view(&ns, consistency, None) {
            Ok(Some(v)) => v,
            Ok(None) => {
                skipped += 1;
                continue;
            }
            Err(_) => {
                skipped += 1;
                continue;
            }
        };
        let manifest = &view.search;
        let tombstones = Some(&manifest.tombstones);
        let resolved_synonyms = crate::synonyms::resolve_for_schema(
            state,
            &ns,
            manifest.schema.as_ref(),
            consistency == crate::unindexed::Consistency::Strong,
        )
        .unwrap_or_default();
        let (partial_result, partial_aggs) = state
            .searcher
            .search_partial_with_synonyms(&ns, manifest, &sub_query, tombstones, &resolved_synonyms)
            .map_err(|e| bad_request(e.to_string()))?;
        searched_count += 1;
        total_hits = total_hits.saturating_add(partial_result.total_hits);
        if partial_result.total_hits_relation == TotalHitsRelation::Gte {
            any_gte = true;
        }
        if partial_result.prefix_expansions_truncated == Some(true) {
            any_prefix_truncated = true;
        }
        for doc in partial_result.results {
            tagged_hits.push((target.clone(), doc));
        }
        for (agg_name, agg_state) in partial_aggs {
            merged_aggs.entry(agg_name).or_default().merge(agg_state);
        }
    }

    sort_tagged_hits(
        &mut tagged_hits,
        (!orig_query.sort.is_empty()).then_some(orig_query.sort.as_slice()),
    );
    let start = orig_from.min(tagged_hits.len());
    let end = fetch_depth.min(tagged_hits.len());
    let page: Vec<(String, ScoredDocument)> = tagged_hits.drain(start..end).collect();

    let final_aggs =
        finish_aggregations(&orig_query, merged_aggs).map_err(|e| bad_request(e.to_string()))?;

    let relation = if any_gte { "gte" } else { "eq" };
    let mut response = build_multi_search_response(
        &page,
        total_hits,
        relation,
        final_aggs.as_ref(),
        &context,
        started.elapsed().as_millis() as u64,
        searched_count,
        skipped,
    );
    response["took"] = json!(started.elapsed().as_millis() as u64);
    if orig_query.has_prefix_expansion() {
        response["kosha"] = json!({"prefix_expansions_truncated": any_prefix_truncated});
    }
    Ok(response)
}

/// Execute an OpenSearch `_count` over zero or more concrete namespaces
/// resolved from an index pattern or alias (#707).
pub(crate) fn count_multi(
    targets: &[String],
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    refuse_url_query(params)?;
    if let Some(extra) = body.keys().find(|k| *k != "query") {
        return Err(bad_request(format!("request does not support [{extra}]")));
    }
    let mut search_body = body.clone();
    search_body.insert("size".into(), json!(0));
    search_body.insert("track_total_hits".into(), json!(true));
    let res = search_multi(targets, &search_body, &Map::new(), false, tenant, state)?;
    let count = res
        .pointer("/hits/total/value")
        .cloned()
        .unwrap_or_else(|| json!(0));
    Ok(json!({
        "count": count,
        "_shards": res["_shards"].clone(),
    }))
}

fn empty_search_response(took_ms: u64, total_shards: usize, skipped: usize) -> Value {
    json!({
        "took": took_ms,
        "timed_out": false,
        "_shards": {
            "total": total_shards,
            "successful": total_shards.saturating_sub(skipped),
            "skipped": skipped,
            "failed": 0,
        },
        "hits": {
            "total": {"value": 0, "relation": "eq"},
            "max_score": 0.0,
            "hits": [],
        },
    })
}

#[allow(clippy::too_many_arguments)]
fn build_multi_search_response(
    page: &[(String, ScoredDocument)],
    total_hits: usize,
    relation: &str,
    aggs: Option<&kosha_core::AggregationResults>,
    context: &Context,
    took_ms: u64,
    searched_count: usize,
    skipped: usize,
) -> Value {
    // Shape each hit using `build_search_response` for its exact source `_index`
    // so sort values, `_source` decoding, highlight, and collapse formatting stay
    // 100% consistent with single-index OpenSearch responses.
    let mut hits = Vec::with_capacity(page.len());
    for (source_index, doc) in page {
        let single_native = json!({
            "results": [doc],
            "total_hits": 1,
            "total_hits_relation": "eq",
        });
        let built = build_search_response(source_index, &single_native, 0, context);
        if let Some(arr) = built.pointer("/hits/hits").and_then(Value::as_array) {
            hits.extend(arr.iter().cloned());
        }
    }
    let max_score = hits
        .iter()
        .filter_map(|h| h["_score"].as_f64())
        .fold(None, |m: Option<f64>, s| Some(m.map_or(s, |m| m.max(s))))
        .unwrap_or(0.0);
    let total_shards = searched_count.saturating_add(skipped);
    let mut response = json!({
        "took": took_ms,
        "timed_out": false,
        "_shards": {
            "total": total_shards,
            "successful": searched_count,
            "skipped": skipped,
            "failed": 0,
        },
        "hits": {
            "total": {"value": total_hits, "relation": relation},
            "max_score": max_score,
            "hits": hits,
        },
    });
    if let Some(aggs) = aggs {
        response["aggregations"] = serde_json::to_value(aggs).unwrap_or_else(|_| json!({}));
    }
    response
}

fn sort_tagged_hits(hits: &mut [(String, ScoredDocument)], sort_specs: Option<&[SortSpec]>) {
    let Some(specs) = sort_specs.filter(|s| !s.is_empty()) else {
        hits.sort_by(|(idx_a, a), (idx_b, b)| {
            b.score
                .partial_cmp(&a.score)
                .unwrap_or(Ordering::Equal)
                .then_with(|| a.doc_id.0.cmp(&b.doc_id.0))
                .then_with(|| idx_a.cmp(idx_b))
        });
        return;
    };
    hits.sort_by(|(idx_a, a), (idx_b, b)| {
        let mut val_idx = 0usize;
        for spec in specs {
            if let Some(ref geo) = spec.geo_distance {
                let va = a
                    .sort
                    .as_ref()
                    .and_then(|s| s.get(val_idx))
                    .and_then(serde_json::Value::as_f64);
                let vb = b
                    .sort
                    .as_ref()
                    .and_then(|s| s.get(val_idx))
                    .and_then(serde_json::Value::as_f64);
                let ord = match (va, vb) {
                    (None, None) => Ordering::Equal,
                    (None, Some(_)) => {
                        if geo.missing_first() {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        }
                    }
                    (Some(_), None) => {
                        if geo.missing_first() {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        }
                    }
                    (Some(x), Some(y)) => {
                        let c = x.total_cmp(&y);
                        if geo.is_descending() {
                            c.reverse()
                        } else {
                            c
                        }
                    }
                };
                if ord != Ordering::Equal {
                    return ord;
                }
                val_idx += 1;
                continue;
            }
            for (field, opts) in &spec.fields {
                let ord = compare_sort_field(a, b, field, opts);
                if ord != Ordering::Equal {
                    return ord;
                }
                val_idx += 1;
            }
        }
        a.doc_id.0.cmp(&b.doc_id.0).then_with(|| idx_a.cmp(idx_b))
    });
}

fn extract_multi_sort_str(doc: &ScoredDocument, field: &str, desc: bool) -> Option<String> {
    let base = kosha_core::base_field_name(field);
    let mut best: Option<String> = None;
    let mut offer = |cand: String| {
        best = match best.take() {
            None => Some(cand),
            Some(cur) => {
                let ord = compare_sort_strs(&cand, &cur);
                let better = if desc {
                    ord == Ordering::Greater
                } else {
                    ord == Ordering::Less
                };
                if better {
                    Some(cand)
                } else {
                    Some(cur)
                }
            }
        };
    };
    for f in &doc.fields {
        if f.name != field && f.name != base {
            continue;
        }
        if f.value.starts_with('[') {
            if let Some(elements) = kosha_core::list_elements(&f.value) {
                for elem in elements {
                    offer(elem);
                }
                continue;
            }
        }
        offer(f.value.clone());
    }
    best
}

fn compare_sort_strs(sa: &str, sb: &str) -> Ordering {
    if let (Ok(na), Ok(nb)) = (sa.parse::<f64>(), sb.parse::<f64>()) {
        na.partial_cmp(&nb).unwrap_or(Ordering::Equal)
    } else if let (Some(ta), Some(tb)) = (
        kosha_core::datetime::parse_epoch_millis(sa),
        kosha_core::datetime::parse_epoch_millis(sb),
    ) {
        ta.cmp(&tb)
    } else {
        sa.cmp(sb)
    }
}

fn compare_sort_field(
    a: &ScoredDocument,
    b: &ScoredDocument,
    field: &str,
    opts: &SortOrder,
) -> Ordering {
    let desc = opts.order.eq_ignore_ascii_case("desc");
    if field == "_score" {
        let ord = a.score.partial_cmp(&b.score).unwrap_or(Ordering::Equal);
        return if desc { ord.reverse() } else { ord };
    }
    if field == "_id" {
        let ord = a.doc_id.0.cmp(&b.doc_id.0);
        return if desc { ord.reverse() } else { ord };
    }
    let missing_first = opts.missing_first().unwrap_or(!desc);
    let va = extract_multi_sort_str(a, field, desc);
    let vb = extract_multi_sort_str(b, field, desc);
    match (va.as_deref(), vb.as_deref()) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if missing_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if missing_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(sa), Some(sb)) => {
            let ord = compare_sort_strs(sa, sb);
            if desc {
                ord.reverse()
            } else {
                ord
            }
        }
    }
}
