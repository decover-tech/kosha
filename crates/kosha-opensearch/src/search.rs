//! An OpenSearch search body → Kosha's `/v1` search request plus the context
//! needed to shape the response. Mirrors `KoshaClient._translate_search`,
//! `_extract_sort`, `_translate_aggs` and `_split_top_hits`.

use serde_json::{json, Map, Value};

use crate::query::{plan_or_tree, rank_clauses, resolve_text, to_filter, tree_filter};
use crate::scoring::knn;
use crate::util::{as_list, obj, py_float, py_int, repr, scalar, unknown_keys, unsupported, Res};

const BUCKET_AGG_TYPES: &[&str] = &[
    "terms",
    "composite",
    "histogram",
    "date_histogram",
    "filters",
];
const METRIC_AGG_TYPES: &[&str] = &[
    "min",
    "max",
    "sum",
    "avg",
    "value_count",
    "percentiles",
    "stats",
    "extended_stats",
];
const OTHER_AGG_TYPES: &[&str] = &["cardinality", "top_hits", "nested", "reverse_nested"];
const SUB_AGG_EXTRA: &[&str] = &["cardinality", "top_hits", "reverse_nested"];
/// Maximum nested bucket aggregation depth (matches `kosha-core`).
const MAX_AGG_DEPTH: usize = 4;
/// Documents the `top_hits` searches of one request may fetch in total.
pub const TOP_HITS_FETCH_BUDGET: i64 = 10_000;
const TOP_HITS_KEYS: &[&str] = &["size", "from", "sort", "_source"];
const RERANK_KEYS: &[&str] = &["provider", "model", "field", "top_n", "timeout_ms", "query"];
const FRAGMENT_KEYS: &[&str] = &["number_of_fragments", "fragment_size", "no_match_size"];

/// Parent bucket kind for a nested `top_hits` aggregation.
#[derive(Debug, Clone, PartialEq)]
pub enum TopHitsParentKind {
    Terms,
    Histogram { interval: f64 },
    DateHistogram { spec: Map<String, Value> },
}

/// Parent bucket aggregation of a `top_hits` sub-aggregation.
#[derive(Debug, Clone, PartialEq)]
pub struct TopHitsParent {
    pub name: String,
    pub field: String,
    pub kind: TopHitsParentKind,
}

/// One `top_hits` aggregation, run as its own search (per bucket when under
/// a `terms`, `histogram`, or `date_histogram`).
#[derive(Debug, Clone, PartialEq)]
pub struct TopHits {
    pub name: String,
    /// The parent bucket aggregation it sits under, if any.
    pub parent: Option<TopHitsParent>,
    pub spec: Map<String, Value>,
}

/// What shaping the response needs from the request.
#[derive(Debug, Clone, Default)]
pub struct Context {
    pub size: i64,
    pub sort: Vec<Value>,
    pub collapse_field: Option<String>,
    pub min_score: Option<f64>,
    pub highlight_options: Map<String, Value>,
    pub top_hits: Vec<TopHits>,
}

fn is_agg_type(kind: &str) -> bool {
    BUCKET_AGG_TYPES.contains(&kind)
        || METRIC_AGG_TYPES.contains(&kind)
        || OTHER_AGG_TYPES.contains(&kind)
}

/// Translate (validate) a search body's aggregations; `None` when it has
/// none.
pub fn extract_aggs(body: &Map<String, Value>) -> Res<Option<Map<String, Value>>> {
    let aggs = body
        .get("aggs")
        .filter(|a| crate::util::truthy(a))
        .or_else(|| body.get("aggregations"));
    match aggs {
        Some(Value::Object(a)) if !a.is_empty() => Ok(Some(translate_aggs(a, None, false, 0)?)),
        Some(v) if crate::util::truthy(v) => unsupported(format!("aggregations {}", repr(v))),
        _ => Ok(None),
    }
}

/// Translate the filter clauses inside a `filters` bucket aggregation (#706).
fn translate_filters_agg(name: &str, body: &Value) -> Res<Value> {
    let Value::Object(map) = body else {
        return unsupported(format!("filters aggregation {} (in '{name}')", repr(body)));
    };
    if let Some(extra) = unknown_keys(map, &["filters", "other_bucket", "other_bucket_key"]) {
        return unsupported(format!(
            "filters aggregation option(s) {extra} (in '{name}')"
        ));
    }
    let Some(raw_filters) = map.get("filters") else {
        return unsupported(format!(
            "filters aggregation without 'filters' (in '{name}')"
        ));
    };
    let mut out = Map::new();
    match raw_filters {
        Value::Object(keyed) => {
            let mut translated = Map::new();
            for (bucket_name, clause) in keyed {
                translated.insert(bucket_name.clone(), tree_filter(clause)?);
            }
            out.insert("filters".into(), Value::Object(translated));
        }
        Value::Array(list) => {
            let mut translated = Vec::with_capacity(list.len());
            for clause in list {
                translated.push(tree_filter(clause)?);
            }
            out.insert("filters".into(), Value::Array(translated));
        }
        other => {
            return unsupported(format!(
                "filters aggregation 'filters' {} (in '{name}')",
                repr(other)
            ));
        }
    }
    if let Some(ob) = map.get("other_bucket") {
        out.insert("other_bucket".into(), ob.clone());
    }
    if let Some(obk) = map.get("other_bucket_key") {
        out.insert("other_bucket_key".into(), obk.clone());
    }
    Ok(Value::Object(out))
}

/// `in_nested`: under a `nested` aggregation (#717), where any aggregation
/// but `top_hits` may sit directly, and `reverse_nested` also under a
/// bucket.
fn translate_aggs(
    aggs: &Map<String, Value>,
    parent: Option<&str>,
    in_nested: bool,
    depth: usize,
) -> Res<Map<String, Value>> {
    let mut out = Map::new();
    for (name, spec) in aggs {
        let Value::Object(spec) = spec else {
            return unsupported(format!("aggregation '{name}': {}", repr(spec)));
        };
        let subs = spec
            .get("aggs")
            .filter(|a| crate::util::truthy(a))
            .or_else(|| spec.get("aggregations"))
            .filter(|a| crate::util::truthy(a))
            .map(obj);
        let kinds: Vec<&String> = spec
            .keys()
            .filter(|k| !matches!(k.as_str(), "meta" | "aggs" | "aggregations"))
            .collect();
        if kinds.len() != 1 || !is_agg_type(kinds[0]) {
            let list = kinds
                .iter()
                .map(|k| format!("'{k}'"))
                .collect::<Vec<_>>()
                .join(", ");
            return unsupported(format!("aggregation type(s) [{list}] (in '{name}')"));
        }
        let kind = kinds[0].as_str();
        if kind == "nested" {
            let body = &spec["nested"];
            let path = body.get("path").and_then(Value::as_str).unwrap_or("");
            if obj(body).len() != 1 || path.is_empty() {
                return unsupported(format!("nested aggregation {} (in '{name}')", repr(body)));
            }
            if let Some(p) = parent {
                return unsupported(format!("a nested aggregation under '{p}' ('{name}')"));
            }
            let mut translated = json!({"nested": {"path": path}});
            if let Some(subs) = subs {
                if subs.values().any(|s| s.get("top_hits").is_some()) {
                    return unsupported(format!("top_hits under a nested aggregation ('{name}')"));
                }
                translated["aggs"] = Value::Object(translate_aggs(&subs, None, true, depth)?);
            }
            out.insert(name.clone(), translated);
            continue;
        }
        if kind == "reverse_nested" {
            if !in_nested || crate::util::truthy(&spec["reverse_nested"]) || subs.is_some() {
                return unsupported(format!(
                    "reverse_nested '{name}': only inside a nested aggregation, without a path or sub-aggregations"
                ));
            }
            out.insert(name.clone(), json!({"reverse_nested": {}}));
            continue;
        }
        if let Some(p) = parent {
            let nested_bucket = BUCKET_AGG_TYPES.contains(&kind) && kind != "composite";
            if !METRIC_AGG_TYPES.contains(&kind) && !SUB_AGG_EXTRA.contains(&kind) && !nested_bucket
            {
                let allowed: Vec<&str> = METRIC_AGG_TYPES
                    .iter()
                    .chain(SUB_AGG_EXTRA)
                    .copied()
                    .collect();
                return unsupported(format!(
                    "sub-aggregations other than {} (in '{p}': '{name}' is '{kind}')",
                    allowed.join(", ")
                ));
            }
            if nested_bucket && depth >= MAX_AGG_DEPTH {
                return unsupported(format!(
                    "nested bucket aggregation '{name}' under '{p}' exceeds maximum depth {MAX_AGG_DEPTH}"
                ));
            }
        }
        let mut translated = Map::new();
        let body = if kind == "filters" {
            translate_filters_agg(name, &spec[kind])?
        } else {
            spec[kind].clone()
        };
        translated.insert(kind.to_string(), body);
        if let Some(subs) = subs {
            if !BUCKET_AGG_TYPES.contains(&kind) {
                return unsupported(format!("sub-aggregations under '{kind}' (in '{name}')"));
            }
            translated.insert(
                "aggs".into(),
                Value::Object(translate_aggs(&subs, Some(name), in_nested, depth + 1)?),
            );
        }
        out.insert(name.clone(), Value::Object(translated));
    }
    Ok(out)
}

fn top_hits_spec(name: &str, spec: &Map<String, Value>) -> Res<Map<String, Value>> {
    let th = &spec["top_hits"];
    let th = match th {
        Value::Null => Map::new(),
        Value::Object(m) => m.clone(),
        other => return unsupported(format!("top_hits options {} (in '{name}')", repr(other))),
    };
    if let Some(extra) = unknown_keys(&th, TOP_HITS_KEYS) {
        return unsupported(format!("top_hits options {extra} (in '{name}')"));
    }
    if spec.get("aggs").is_some_and(crate::util::truthy) {
        return unsupported(format!("sub-aggregations under 'top_hits' (in '{name}')"));
    }
    Ok(th)
}

/// Take the `top_hits` aggregations out of the native `aggs`.
/// The native `aggs` left after [`split_top_hits`], and the `top_hits` taken out.
pub type SplitAggs = (Option<Map<String, Value>>, Vec<TopHits>);

pub fn split_top_hits(aggs: Option<Map<String, Value>>) -> Res<SplitAggs> {
    let Some(aggs) = aggs else {
        return Ok((None, Vec::new()));
    };
    let mut out = Map::new();
    let mut found = Vec::new();
    for (name, spec) in aggs {
        let mut spec = obj(&spec);
        if spec.contains_key("top_hits") {
            found.push(TopHits {
                name: name.clone(),
                parent: None,
                spec: top_hits_spec(&name, &spec)?,
            });
            continue;
        }
        let subs = spec.get("aggs").map(obj).unwrap_or_default();
        let tops: Vec<(&String, &Value)> = subs
            .iter()
            .filter(|(_, s)| s.get("top_hits").is_some())
            .collect();
        if !tops.is_empty() {
            let (parent_info, static_buckets) = if let Some(terms) = spec.get("terms") {
                let buckets = py_int(terms.get("size").unwrap_or(&json!(10)), "size")?;
                let field = crate::util::py_str(terms.get("field").unwrap_or(&Value::Null));
                (
                    TopHitsParent {
                        name: name.clone(),
                        field,
                        kind: TopHitsParentKind::Terms,
                    },
                    Some(buckets),
                )
            } else if let Some(hist) = spec.get("histogram") {
                let field = crate::util::py_str(hist.get("field").unwrap_or(&Value::Null));
                let interval = py_float(hist.get("interval").unwrap_or(&json!(0)), "interval")?;
                (
                    TopHitsParent {
                        name: name.clone(),
                        field,
                        kind: TopHitsParentKind::Histogram { interval },
                    },
                    None,
                )
            } else if let Some(dh) = spec.get("date_histogram") {
                let field = crate::util::py_str(dh.get("field").unwrap_or(&Value::Null));
                (
                    TopHitsParent {
                        name: name.clone(),
                        field,
                        kind: TopHitsParentKind::DateHistogram { spec: obj(dh) },
                    },
                    None,
                )
            } else {
                let first = spec
                    .keys()
                    .find(|k| !matches!(k.as_str(), "meta" | "aggs" | "aggregations"))
                    .cloned()
                    .unwrap_or_default();
                return unsupported(format!("top_hits under '{first}' (in '{name}')"));
            };
            for (sub_name, sub) in &tops {
                let th = top_hits_spec(sub_name, &obj(sub))?;
                let from = py_int(th.get("from").unwrap_or(&json!(0)), "from")?;
                let size = py_int(th.get("size").unwrap_or(&json!(3)), "size")?;
                let per_bucket = from + size;
                if let Some(buckets) = static_buckets {
                    let docs = buckets * per_bucket;
                    if docs > TOP_HITS_FETCH_BUDGET {
                        return unsupported(format!(
                            "top_hits '{sub_name}' under '{name}': {docs} documents (terms size x top_hits from+size) exceeds the fetch budget of {TOP_HITS_FETCH_BUDGET}"
                        ));
                    }
                } else if per_bucket > TOP_HITS_FETCH_BUDGET {
                    return unsupported(format!(
                        "top_hits '{sub_name}' under '{name}': {per_bucket} documents exceeds the fetch budget of {TOP_HITS_FETCH_BUDGET}"
                    ));
                }
                found.push(TopHits {
                    name: (*sub_name).clone(),
                    parent: Some(parent_info.clone()),
                    spec: th,
                });
            }
            let rest: Map<String, Value> = subs
                .iter()
                .filter(|(_, s)| s.get("top_hits").is_none())
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            if rest.is_empty() {
                spec.remove("aggs");
            } else {
                spec.insert("aggs".into(), Value::Object(rest));
            }
        }
        out.insert(name, Value::Object(spec));
    }
    Ok(((!out.is_empty()).then_some(out), found))
}

/// OpenSearch `sort` → Kosha `SortSpec`s. `_doc` becomes `_id` ascending;
/// `missing` is `_last` unless the request says `_first`.
pub fn extract_sort(body: &Map<String, Value>) -> Res<Vec<Value>> {
    let raw = match body.get("sort") {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(v @ (Value::String(_) | Value::Object(_))) => vec![v.clone()],
        Some(Value::Array(a)) => a.clone(),
        Some(_) => return Ok(Vec::new()),
    };
    let mut out = Vec::new();
    for entry in raw {
        let entry = match entry {
            Value::String(s) => Map::from_iter([(s, json!("asc"))]),
            Value::Object(m) => m,
            _ => continue,
        };
        if entry.contains_key("_geo_distance") {
            if entry.len() != 1 {
                return unsupported(format!(
                    "_geo_distance sort with sibling fields {}",
                    repr(&Value::Object(entry))
                ));
            }
            out.push(crate::geo::translate_geo_distance_sort(
                &entry["_geo_distance"],
            )?);
            continue;
        }
        let mut spec = Map::new();
        for (field, val) in entry {
            let field = if field == "_doc" {
                "_id".to_string()
            } else {
                field
            };
            let order = match &val {
                Value::String(s) => s.clone(),
                Value::Object(m) => crate::util::py_str(m.get("order").unwrap_or(&json!("asc"))),
                _ => "asc".into(),
            };
            let mut s = json!({"order": order});
            if field != "_id" && field != "_score" {
                let missing = val.get("missing").cloned().unwrap_or(json!("_last"));
                if !matches!(missing.as_str(), Some("_first" | "_last")) {
                    return unsupported(format!("sort missing value {}", repr(&missing)));
                }
                s["missing"] = missing;
            }
            spec.insert(field, s);
        }
        if !spec.is_empty() {
            out.push(Value::Object(spec));
        }
    }
    Ok(out)
}

fn rerank(spec: &Value) -> Res<Value> {
    let Value::Object(spec) = spec else {
        return unsupported(format!("rerank {}", repr(spec)));
    };
    let mut spec = spec.clone();
    if let Some(rank_fields) = spec.remove("rank_fields").filter(|v| !v.is_null()) {
        let fields = as_list(Some(&rank_fields));
        if fields.len() != 1 || spec.contains_key("field") {
            return unsupported("rerank over more than one field");
        }
        spec.insert("field".into(), fields[0].clone());
    }
    if let Some(extra) = unknown_keys(&spec, RERANK_KEYS) {
        return unsupported(format!("rerank option(s) {extra}"));
    }
    if !spec.get("provider").is_some_and(crate::util::truthy)
        || !spec.get("field").is_some_and(crate::util::truthy)
    {
        return unsupported("rerank without provider and field");
    }
    Ok(Value::Object(spec))
}

fn highlight_entries(raw: Option<&Value>) -> Res<Vec<(String, Value)>> {
    match raw {
        Some(Value::Object(m)) => Ok(m.iter().map(|(k, v)| (k.clone(), v.clone())).collect()),
        Some(Value::Array(a)) if a.iter().all(Value::is_object) => {
            Ok(a.iter().flat_map(|e| obj(e).into_iter()).collect())
        }
        _ => unsupported("highlight without a `fields` object"),
    }
}

fn tags(v: Option<&Value>) -> Vec<Value> {
    as_list(v)
}

/// ES `highlight` → Kosha's: every field, with its tags.
fn translate_highlight(highlight: &Value) -> Res<Value> {
    let Value::Object(h) = highlight else {
        return unsupported("highlight that is not an object");
    };
    let entries = highlight_entries(h.get("fields"))?;
    let mut spec = Map::new();
    for key in ["pre_tags", "post_tags"] {
        let t = tags(h.get(key));
        if !t.is_empty() {
            spec.insert(key.into(), json!(t));
        }
    }
    let mut fields = Map::new();
    for (name, options) in entries {
        let mut field = Map::new();
        for key in ["pre_tags", "post_tags"] {
            let t = tags(options.get(key));
            if !t.is_empty() {
                field.insert(key.into(), json!(t));
            }
        }
        fields.insert(name, Value::Object(field));
    }
    spec.insert("fields".into(), Value::Object(fields));
    Ok(Value::Object(spec))
}

/// Per field, the fragment options Kosha does not apply itself and the tags
/// its fragments carry.
fn highlight_options(highlight: &Map<String, Value>, spec: &Value) -> Res<Map<String, Value>> {
    let mut out = Map::new();
    for (name, options) in highlight_entries(highlight.get("fields"))? {
        let mut merged = Map::new();
        for k in FRAGMENT_KEYS {
            let v = options
                .get(*k)
                .filter(|v| !v.is_null())
                .or_else(|| highlight.get(*k))
                .filter(|v| !v.is_null());
            if let Some(v) = v {
                if !v.as_i64().is_some_and(|n| n >= 0) {
                    return unsupported(format!("highlight {k} {}", repr(v)));
                }
                merged.insert((*k).into(), v.clone());
            }
        }
        if merged.is_empty() {
            continue;
        }
        let field = &spec["fields"][&name];
        let pick = |key: &str, default: &str| {
            field
                .get(key)
                .and_then(|t| t.get(0))
                .or_else(|| spec.get(key).and_then(|t| t.get(0)))
                .map(crate::util::py_str)
                .unwrap_or_else(|| default.to_string())
        };
        merged.insert("pre".into(), json!(pick("pre_tags", "<b>")));
        merged.insert("post".into(), json!(pick("post_tags", "</b>")));
        out.insert(name, Value::Object(merged));
    }
    Ok(out)
}

fn num_or(v: Option<&Value>, default: i64, what: &str) -> Res<i64> {
    match v {
        None | Some(Value::Null) => Ok(default),
        Some(v) => py_int(v, what),
    }
}

/// OpenSearch search body (and URL `params`) → `(kosha request, context)`.
const BOOL_CLAUSES: [&str; 4] = ["must", "should", "filter", "must_not"];

/// `query` with each `function_score` without `min_score` (at any `bool`
/// depth) replaced by its inner query, after validating its functions: it
/// changes the order of the matches, not which documents match.
pub fn unscored(query: &Value) -> Res<Value> {
    let Some((kind, Value::Object(spec))) = query
        .as_object()
        .filter(|q| q.len() == 1)
        .and_then(|q| q.iter().next())
    else {
        return Ok(query.clone());
    };
    if kind == "function_score" && !spec.contains_key("min_score") {
        crate::scoring::function_score(spec)?;
        return match spec.get("query") {
            Some(inner) => unscored(inner),
            None => Ok(json!({"match_all": {}})),
        };
    }
    if kind != "bool" {
        return Ok(query.clone());
    }
    let mut out = Map::new();
    for (k, v) in spec {
        let v = match v {
            _ if !BOOL_CLAUSES.contains(&k.as_str()) => v.clone(),
            Value::Array(items) => Value::Array(items.iter().map(unscored).collect::<Res<_>>()?),
            other => unscored(other)?,
        };
        out.insert(k.clone(), v);
    }
    Ok(json!({ "bool": out }))
}

pub fn translate_search(
    body: &Map<String, Value>,
    params: &Map<String, Value>,
) -> Res<(Map<String, Value>, Context)> {
    let size = num_or(body.get("size").or_else(|| params.get("size")), 10, "size")?;
    let from = num_or(body.get("from").or_else(|| params.get("from")), 0, "from")?;
    let null = Value::Null;
    let query = body.get("query").unwrap_or(&null);
    let sort = extract_sort(body)?;
    // An `_id asc` tiebreak (scroll and point in time add it) keeps the ranking.
    let score_ranked = sort.is_empty()
        || (sort[0] == json!({"_score": {"order": "desc"}})
            && (sort.len() == 1 || sort[1..] == [json!({"_id": {"order": "asc"}})]));
    let top_knn = body.get("knn").filter(|k| crate::util::truthy(k));
    let (mut plan, tree) = plan_or_tree(query, score_ranked && top_knn.is_none())?;
    if let Some(k) = top_knn {
        let k = knn(k)?;
        if plan.knn.as_ref().is_some_and(|p| *p != k) {
            return unsupported("more than one knn clause in a query");
        }
        plan.knn = Some(k);
    }
    if let Some(pf) = body.get("post_filter").filter(|f| crate::util::truthy(f)) {
        plan.must.push(to_filter(pf)?);
    }
    let (text, operator, fields) = resolve_text(&plan)?;
    if plan.phrase.is_some() && !text.is_empty() {
        return unsupported("a phrase and separate query text in one query");
    }
    if plan.match_bool_prefix.is_some()
        && (!text.is_empty()
            || plan.phrase.is_some()
            || plan.wildcard.is_some()
            || plan.fuzzy.is_some())
    {
        return unsupported("match_bool_prefix combined with another lexical query");
    }
    let search_after = body.get("search_after").filter(|s| crate::util::truthy(s));
    let mut k = Map::new();
    k.insert("query_text".into(), json!(text));
    k.insert("max_results".into(), json!(size));
    k.insert(
        "from".into(),
        json!(if search_after.is_some() { 0 } else { from }),
    );
    if let Some(op) = operator.filter(|_| !text.is_empty()) {
        k.insert("operator".into(), json!(op));
    }
    if !fields.is_empty() && !text.is_empty() {
        k.insert("fields".into(), json!(fields));
    }
    if let Some(tree) = &tree {
        if *tree != json!({"match_all": {}}) {
            plan.must.push(tree.clone());
        }
    }
    if !plan.must_not.is_empty() || plan.must.len() > 1 {
        let mut node = Map::new();
        if !plan.must.is_empty() {
            node.insert("must".into(), json!(plan.must));
        }
        if !plan.must_not.is_empty() {
            node.insert("must_not".into(), json!(plan.must_not));
        }
        k.insert("filter".into(), json!({"bool": node}));
    } else if let Some(m) = plan.must.first() {
        k.insert("filter".into(), m.clone());
    }
    if let Some(p) = &plan.phrase {
        k.insert("match_phrase".into(), Value::Object(p.clone()));
    }
    if let Some(w) = &plan.wildcard {
        k.insert("wildcard".into(), Value::Object(w.clone()));
    }
    if let Some(kn) = &plan.knn {
        k.insert("knn".into(), kn.clone());
    }
    if let Some((fz, op)) = &plan.fuzzy {
        k.insert("fuzzy".into(), fz.clone());
        k.insert("operator".into(), json!(op));
    }
    if let Some(mbp) = &plan.match_bool_prefix {
        k.insert("match_bool_prefix".into(), Value::Object(mbp.clone()));
    }
    if plan.script_score {
        let depth = num_or(
            body.get("size").filter(|v| crate::util::truthy(v)),
            10,
            "size",
        )? + num_or(
            body.get("from").filter(|v| crate::util::truthy(v)),
            0,
            "from",
        )?;
        let kn = k.get_mut("knn").unwrap();
        for key in ["k", "num_candidates"] {
            let cur = kn[key].as_i64().unwrap_or(0);
            kn[key] = json!(cur.max(depth));
        }
    }
    if plan.match_none {
        k.insert(
            "filter".into(),
            json!({"bool": {"must_not": [{"match_all": {}}]}}),
        );
    }
    let has = |k: &Map<String, Value>, key: &str| k.get(key).is_some_and(crate::util::truthy);
    if ![
        "query_text",
        "filter",
        "match_phrase",
        "match_bool_prefix",
        "wildcard",
        "knn",
        "fuzzy",
    ]
    .iter()
    .any(|key| has(&k, key))
    {
        k.insert("filter".into(), json!({"match_all": {}}));
    }
    if tree.is_some() && score_ranked && plan.knn.is_none() {
        let mut rank = Vec::new();
        rank_clauses(query, 1.0, &mut rank)?;
        if !rank.is_empty() {
            rank.push(json!({"filter": {"match_all": {}}, "weight": 0}));
            if rank.len() > 64 {
                return unsupported("a boolean text query with more than 63 scoring clauses");
            }
            k.insert("rank_by".into(), json!({"sum": rank}));
        }
    }
    if let Some(fs) = &plan.function_score {
        if k.contains_key("rank_by") {
            return unsupported("function_score inside a scored boolean query");
        }
        k.insert("rank_by".into(), fs.clone());
    }
    let (aggs, top_hits) = split_top_hits(extract_aggs(body)?)?;
    if let Some(aggs) = aggs {
        k.insert("aggs".into(), Value::Object(aggs));
    }
    if !sort.is_empty() {
        k.insert("sort".into(), json!(sort));
    }
    if let Some(sa) = search_after {
        let values = as_list(Some(sa))
            .iter()
            .map(|v| {
                if v.is_null() {
                    Ok(String::new())
                } else {
                    scalar(v)
                }
            })
            .collect::<Res<Vec<_>>>()?;
        k.insert("search_after".into(), json!(values));
    }
    match body
        .get("track_total_hits")
        .or_else(|| params.get("track_total_hits"))
    {
        Some(Value::Bool(true)) => {
            k.insert("exact_total_hits".into(), json!(true));
        }
        Some(Value::String(s)) if s == "true" => {
            k.insert("exact_total_hits".into(), json!(true));
        }
        Some(v) => {
            let n = v
                .as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()));
            if let Some(n) = n.filter(|n| *n > 0) {
                k.insert("total_hits_cap".into(), json!(n));
            }
        }
        None => {}
    }
    if let Some(r) = body.get("rerank").filter(|r| !r.is_null()) {
        k.insert("rerank".into(), rerank(r)?);
    }
    let cache = body
        .get("request_cache")
        .or_else(|| params.get("request_cache"));
    if matches!(cache, Some(Value::Bool(false))) || cache.and_then(Value::as_str) == Some("false") {
        k.insert("no_cache".into(), json!(true));
    }
    let collapse = body
        .get("collapse")
        .filter(|c| crate::util::truthy(c))
        .map(obj);
    if let Some(c) = &collapse {
        if let Some(extra) = unknown_keys(c, &["field"]) {
            return unsupported(format!("collapse option(s) {extra}"));
        }
        k.insert(
            "collapse".into(),
            json!({"field": c.get("field").cloned().unwrap_or(Value::Null)}),
        );
    }
    match body.get("_source").or_else(|| params.get("_source")) {
        Some(Value::Bool(false)) => {
            k.insert("source_includes".into(), json!([]));
        }
        Some(Value::Array(a)) => {
            k.insert("source_includes".into(), json!(a));
        }
        Some(Value::String(s)) if s == "false" => {
            k.insert("source_includes".into(), json!([]));
        }
        Some(Value::String(s)) if s != "true" => {
            let list: Vec<&str> = s
                .split(',')
                .map(str::trim)
                .filter(|x| !x.is_empty())
                .collect();
            k.insert("source_includes".into(), json!(list));
        }
        Some(Value::Object(src)) => {
            let includes = as_list(src.get("includes").or_else(|| src.get("include")));
            let excludes = as_list(src.get("excludes").or_else(|| src.get("exclude")));
            if !includes.is_empty() {
                k.insert("source_includes".into(), json!(includes));
            }
            if !excludes.is_empty() {
                k.insert("source_excludes".into(), json!(excludes));
            }
        }
        _ => {}
    }
    let mut highlight_opts = Map::new();
    if let Some(h) = body.get("highlight").filter(|h| crate::util::truthy(h)) {
        let spec = translate_highlight(h)?;
        highlight_opts = highlight_options(&obj(h), &spec)?;
        k.insert("highlight".into(), spec);
    }
    let min_score = match body.get("min_score") {
        None | Some(Value::Null) => None,
        Some(v) => Some(crate::util::py_float(v, "min_score")?),
    };
    let context = Context {
        size,
        sort,
        collapse_field: collapse
            .and_then(|c| c.get("field").and_then(Value::as_str).map(String::from)),
        min_score,
        highlight_options: highlight_opts,
        top_hits,
    };
    Ok((k, context))
}

#[cfg(test)]
mod unscored_tests {
    use super::*;

    #[test]
    fn unscored_drops_function_score_but_keeps_min_score() {
        let q = json!({"bool": {"must": [{"function_score": {
            "query": {"term": {"s": "a"}},
            "functions": [{"field_value_factor": {"field": "n"}}]
        }}], "filter": {"term": {"t": 1}}}});
        assert_eq!(
            unscored(&q).unwrap(),
            json!({"bool": {"must": [{"term": {"s": "a"}}], "filter": {"term": {"t": 1}}}})
        );
        let gated = json!({"function_score": {"query": {"match_all": {}}, "min_score": 1}});
        assert_eq!(unscored(&gated).unwrap(), gated);
    }
}
