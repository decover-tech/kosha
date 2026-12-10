//! A Kosha `/v1` search result → an OpenSearch search response. Mirrors
//! `KoshaClient._build_search_response` and `_shape_highlight`.

use serde_json::{json, Map, Value};

use crate::search::Context;
use crate::util::py_str;

/// Native correctness signals OpenSearch has no slot for (#594), returned
/// under `kosha`.
pub const DIAGNOSTIC_KEYS: &[&str] = &[
    "consistency_fallback",
    "exhaustive_search_count",
    "knn_degraded_segments",
    "knn_filtered_candidates",
    "knn_mode",
    "prefix_expansions_truncated",
    "rerank_degraded",
    "rerank_degraded_reason",
    "timings",
];

/// A stored field value as the type it was indexed from: Kosha returns
/// every value as a string; lists and objects are JSON.
pub fn decode_field_value(value: &Value, field_type: Option<&str>) -> Value {
    let Some(s) = value.as_str() else {
        return value.clone();
    };
    match field_type {
        Some("Integer") => s
            .parse::<i64>()
            .ok()
            .map(|i| Value::Number(i.into()))
            .unwrap_or_else(|| value.clone()),
        Some("Float") => s
            .parse::<f64>()
            .ok()
            .and_then(|f| serde_json::Number::from_f64(f).map(Value::Number))
            .unwrap_or_else(|| value.clone()),
        Some("Boolean") => Value::Bool(s == "true"),
        Some("Vector") => serde_json::from_str(s).unwrap_or_else(|_| value.clone()),
        Some("Keyword") => {
            // Only parse JSON arrays/objects stored as Keyword; keep plain
            // keyword strings like `"200"` or `"true"` as JSON strings (#704).
            if s.starts_with('[') || s.starts_with('{') {
                serde_json::from_str(s).unwrap_or_else(|_| value.clone())
            } else {
                value.clone()
            }
        }
        _ => value.clone(),
    }
}

/// `_source` of a native hit's `fields`.
pub fn source_of(fields: &[Value]) -> Map<String, Value> {
    let mut source = Map::new();
    for field in fields {
        let name = py_str(field.get("name").unwrap_or(&Value::Null));
        let kind = field.get("field_type").and_then(Value::as_str);
        source.insert(
            name,
            decode_field_value(field.get("value").unwrap_or(&json!("")), kind),
        );
    }
    source
}

/// Build an OpenSearch search response from a native result.
pub fn build_search_response(
    index: &str,
    result: &Value,
    took_ms: u64,
    context: &Context,
) -> Value {
    let empty = Vec::new();
    let mut hits = Vec::new();
    for k_hit in result
        .get("results")
        .and_then(Value::as_array)
        .unwrap_or(&empty)
    {
        let doc_id = k_hit.get("doc_id").cloned().unwrap_or(json!(""));
        let score = k_hit.get("score").cloned().unwrap_or(json!(0.0));
        let source = source_of(
            k_hit
                .get("fields")
                .and_then(Value::as_array)
                .unwrap_or(&empty),
        );
        let mut hit = json!({"_index": index, "_id": doc_id, "_score": score});
        for (native, key) in [
            ("distance", "_distance"),
            ("fused_score", "_fused_score"),
            ("rerank_score", "_rerank_score"),
            ("rank_details", "_rank_details"),
        ] {
            if let Some(v) = k_hit.get(native).filter(|v| !v.is_null()) {
                hit[key] = v.clone();
            }
        }
        if let Some(Value::Object(h)) = k_hit.get("highlight") {
            if !h.is_empty() {
                hit["highlight"] = Value::Object(shape_highlight(h, &context.highlight_options));
            }
        }
        if !context.sort.is_empty() {
            if let Some(native_sort) = k_hit.get("sort").and_then(Value::as_array) {
                hit["sort"] = Value::Array(native_sort.clone());
            } else {
                let mut values = Vec::new();
                for spec in &context.sort {
                    for field in spec.as_object().into_iter().flat_map(|m| m.keys()) {
                        values.push(match field.as_str() {
                            "_id" => doc_id.clone(),
                            "_score" => score.clone(),
                            f => source.get(f).cloned().unwrap_or(Value::Null),
                        });
                    }
                }
                hit["sort"] = json!(values);
            }
        }
        if let Some(cf) = &context.collapse_field {
            let mut base = cf.as_str();
            for suffix in [".keyword", ".raw"] {
                if !source.contains_key(base) && base.ends_with(suffix) {
                    base = &base[..base.len() - suffix.len()];
                }
            }
            hit["fields"] = json!({cf.clone(): [source.get(base).cloned().unwrap_or(Value::Null)]});
        }
        hit["_source"] = Value::Object(source);
        if let Some(min) = context.min_score {
            // Applied to the returned page: `hits.total` still counts them.
            if score.as_f64().is_none_or(|s| s < min) {
                continue;
            }
        }
        hits.push(hit);
    }
    let max_score = hits
        .iter()
        .filter_map(|h| h["_score"].as_f64())
        .fold(None, |m: Option<f64>, s| Some(m.map_or(s, |m| m.max(s))))
        .unwrap_or(0.0);
    let total = result
        .get("total_hits")
        .cloned()
        .unwrap_or(json!(hits.len()));
    let relation = result
        .get("total_hits_relation")
        .cloned()
        .unwrap_or(json!("eq"));
    let mut response = json!({
        "took": took_ms,
        "timed_out": false,
        "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
        "hits": {"total": {"value": total, "relation": relation}, "max_score": max_score, "hits": hits},
    });
    if let Some(aggs) = result.get("aggregations").filter(|a| !a.is_null()) {
        response["aggregations"] = aggs.clone();
    }
    if let Some(d) = result.get("rerank_degraded") {
        response["rerank"] = json!({"degraded": crate::util::truthy(d)});
        if let Some(r) = result
            .get("rerank_degraded_reason")
            .filter(|r| crate::util::truthy(r))
        {
            response["rerank"]["reason"] = r.clone();
        }
    }
    let diagnostics: Map<String, Value> = DIAGNOSTIC_KEYS
        .iter()
        .filter_map(|k| {
            result
                .get(*k)
                .filter(|v| !v.is_null())
                .map(|v| (k.to_string(), v.clone()))
        })
        .collect();
    if !diagnostics.is_empty() {
        response["kosha"] = Value::Object(diagnostics);
    }
    response
}

fn shape_highlight(
    highlight: &Map<String, Value>,
    options: &Map<String, Value>,
) -> Map<String, Value> {
    let mut out = Map::new();
    for (name, fragments) in highlight {
        let mut list: Vec<String> = fragments
            .as_array()
            .into_iter()
            .flatten()
            .map(py_str)
            .collect();
        if let Some(Value::Object(opts)) = options.get(name) {
            list = shape_fragments(&list, opts);
        }
        if !list.is_empty() {
            out.insert(name.clone(), json!(list));
        }
    }
    out
}

/// Byte offset of the char boundary at or before `i`.
fn floor(text: &str, mut i: usize) -> usize {
    i = i.min(text.len());
    while !text.is_char_boundary(i) {
        i -= 1;
    }
    i
}

fn shape_fragments(values: &[String], opts: &Map<String, Value>) -> Vec<String> {
    let pre = opts["pre"].as_str().unwrap_or("<b>");
    let post = opts["post"].as_str().unwrap_or("</b>");
    let get = |k: &str, d: usize| {
        opts.get(k)
            .and_then(Value::as_u64)
            .map_or(d, |v| v as usize)
    };
    let count = get("number_of_fragments", 5);
    let size = get("fragment_size", 100);
    let matched: Vec<&String> = values.iter().filter(|v| v.contains(pre)).collect();
    if matched.is_empty() {
        let keep = get("no_match_size", 0);
        return match values.first() {
            Some(v) if keep > 0 => vec![v.chars().take(keep).collect()],
            _ => Vec::new(),
        };
    }
    if count == 0 {
        return matched.into_iter().cloned().collect();
    }
    let count_in = |t: &str, tag: &str| t.matches(tag).count();
    let mut out = Vec::new();
    for text in matched.into_iter().take(count) {
        let text = text.as_str();
        let first = text.find(pre).unwrap();
        let close = text[first..]
            .find(post)
            .map_or(text.len(), |c| first + c + post.len());
        let marked = close.saturating_sub(first + pre.len() + post.len());
        let pad = size.saturating_sub(marked) / 2;
        let mut start = floor(text, first.saturating_sub(pad));
        if start > 0 {
            start = text[..start].rfind(' ').map_or(0, |s| s + 1);
        }
        let mut end = floor(text, close + pad);
        for tag in [pre, post] {
            if let Some(at) = text[..end].rfind(tag) {
                if at < end && end < at + tag.len() {
                    end = at + tag.len();
                }
            }
        }
        if count_in(&text[start..end], pre) > count_in(&text[start..end], post) {
            end = text[end..]
                .find(post)
                .map_or(text.len(), |n| end + n + post.len());
        }
        if end < text.len() {
            end = text[end..].find(' ').map_or(text.len(), |s| end + s);
        }
        out.push(text[start..end].trim().to_string());
    }
    out
}
