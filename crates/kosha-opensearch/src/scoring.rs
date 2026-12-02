//! `function_score`, `script_score` and `knn` → Kosha's `rank_by` and
//! `knn` (#212). Mirrors `KoshaClient._function_score`, `_script_score_knn`
//! and `_knn`.

use regex::Regex;
use serde_json::{json, Map, Value};
use std::sync::OnceLock;

use crate::query::to_filter;
use crate::util::{obj, py_float, py_int, py_str, repr, truthy, unknown_keys, unsupported, Res};

const DECAYS: &[&str] = &["gauss", "exp", "linear"];

/// `rank_by` modifiers for a `function_score`: `field_value_factor` and
/// decays, each with a `weight`, combined by `score_mode` and applied by
/// `boost_mode`. `None` when there are no functions.
pub fn function_score(spec: &Map<String, Value>) -> Res<Option<Value>> {
    let allowed = [
        "query",
        "functions",
        "score_mode",
        "boost_mode",
        "boost",
        "field_value_factor",
        "weight",
        "gauss",
        "exp",
        "linear",
    ];
    if let Some(extra) = unknown_keys(spec, &allowed) {
        return unsupported(format!("function_score option(s) {extra}"));
    }
    let mut functions: Vec<Value> = match spec.get("functions") {
        Some(Value::Array(f)) => f.clone(),
        _ => Vec::new(),
    };
    let inline: Map<String, Value> = spec
        .iter()
        .filter(|(k, _)| {
            matches!(k.as_str(), "field_value_factor" | "weight") || DECAYS.contains(&k.as_str())
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if !inline.is_empty() {
        functions.push(Value::Object(inline));
    }
    let mut out = Vec::new();
    for f in functions {
        let mut f = obj(&f);
        if matches!(f.get("filter"), Some(v) if *v == json!({}) || *v == json!({"match_all": {}})) {
            f.remove("filter");
        }
        let weight = f.remove("weight");
        if f.len() != 1 {
            return unsupported(format!(
                "function_score function {}",
                repr(&Value::Object(f))
            ));
        }
        let (kind, body) = f.into_iter().next().unwrap();
        let mut native = if kind == "field_value_factor" {
            let body = obj(&body);
            if let Some(extra) = unknown_keys(&body, &["field", "factor", "modifier", "missing"]) {
                return unsupported(format!("field_value_factor option(s) {extra}"));
            }
            json!({"field_value": body})
        } else if DECAYS.contains(&kind.as_str()) {
            let mut body = obj(&body);
            body.remove("multi_value_mode");
            if body.len() != 1 {
                return unsupported(format!("{kind} decay {}", repr(&Value::Object(body))));
            }
            let (field, params) = body.into_iter().next().unwrap();
            let params = obj(&params);
            if unknown_keys(&params, &["origin", "scale", "offset", "decay"]).is_some() {
                return unsupported(format!(
                    "{kind} decay option(s) {}",
                    unknown_keys(&params, &[]).unwrap_or_default()
                ));
            }
            let mut decay = params;
            decay.insert("field".into(), json!(field));
            decay.insert("function".into(), json!(kind));
            decay.entry("origin").or_insert(json!("now"));
            json!({"decay": decay})
        } else {
            return unsupported(format!("function_score function '{kind}'"));
        };
        if let Some(w) = weight.filter(|w| !w.is_null()) {
            native["weight"] = json!(py_float(&w, "weight")?);
        }
        out.push(native);
    }
    if out.is_empty() {
        return Ok(None);
    }
    let mut rank_by = json!({"functions": out});
    if let Some(mode) = spec.get("score_mode").filter(|v| !v.is_null()) {
        if !matches!(
            mode.as_str(),
            Some("sum" | "multiply" | "avg" | "max" | "min")
        ) {
            return unsupported(format!("function_score score_mode {}", repr(mode)));
        }
        rank_by["score_mode"] = mode.clone();
    }
    if let Some(mode) = spec.get("boost_mode").filter(|v| !v.is_null()) {
        if !matches!(mode.as_str(), Some("multiply" | "sum" | "replace")) {
            return unsupported(format!("function_score boost_mode {}", repr(mode)));
        }
        rank_by["boost_mode"] = mode.clone();
    }
    Ok(Some(rank_by))
}

fn cosine_script() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r#"^\s*cosineSimilarity\(\s*params\.(\w+)\s*,\s*(?:doc\[)?['"]([\w.]+)['"]\]?\s*\)\s*(?:\+\s*[\d.]+\s*)?$"#)
            .unwrap()
    })
}

/// `script_score` whose script is `cosineSimilarity(params.v, 'field')
/// [+ c]` → a kNN search filtered by the inner query.
pub fn script_score_knn(spec: &Map<String, Value>) -> Res<Value> {
    if unknown_keys(spec, &["query", "script", "boost"]).is_some() {
        return unsupported(format!(
            "script_score option(s) {}",
            unknown_keys(spec, &["query", "script", "boost"]).unwrap()
        ));
    }
    let script = spec.get("script").cloned().unwrap_or(Value::Null);
    let source = match &script {
        Value::Object(s) => s
            .get("source")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string(),
        Value::String(s) => s.clone(),
        _ => String::new(),
    };
    let caps = cosine_script().captures(&source);
    let vector = caps.as_ref().and_then(|c| {
        script
            .get("params")
            .and_then(|p| p.get(&c[1]))
            .filter(|v| v.is_array())
            .cloned()
    });
    let (Some(caps), Some(vector)) = (caps, vector) else {
        return unsupported(format!(
            "script_score script {}",
            crate::util::repr_str(&source)
        ));
    };
    let mut options = json!({"vector": vector, "k": 10});
    if let Some(inner) = spec
        .get("query")
        .filter(|q| truthy(q) && q.get("match_all").is_none())
    {
        options["filter"] = inner.clone();
    }
    knn(&json!({ caps[2].to_string(): options }))
}

/// `{field: {vector | vectors | query_text, k, filter}}` → Kosha's kNN, the
/// filter carried into the vector search itself.
pub fn knn(spec: &Value) -> Res<Value> {
    for (field, options) in obj(spec) {
        let Value::Object(options) = options else {
            continue;
        };
        let allowed = [
            "vector",
            "vectors",
            "scoring",
            "query_text",
            "k",
            "filter",
            "num_candidates",
            "boost",
        ];
        if let Some(extra) = unknown_keys(&options, &allowed) {
            return unsupported(format!("knn option(s) {extra}"));
        }
        let k = py_int(options.get("k").unwrap_or(&json!(10)), "k")?;
        let mut out = json!({"field": field});
        let vectors = options.get("vectors").filter(|v| !v.is_null());
        let has_vector = options.get("vector").is_some_and(truthy);
        if let Some(text) = options.get("query_text").filter(|v| !v.is_null()) {
            if has_vector || vectors.is_some() {
                return unsupported("knn with both vector(s) and query_text");
            }
            out["query_text"] = json!(py_str(text));
        } else if let Some(vectors) = vectors {
            if has_vector {
                return unsupported("knn with both vector and vectors");
            }
            out["vectors"] = vectors.clone();
        } else {
            out["vector"] = options.get("vector").cloned().unwrap_or(json!([]));
        }
        if let Some(s) = options.get("scoring").filter(|v| !v.is_null()) {
            out["scoring"] = json!(py_str(s));
        }
        out["k"] = json!(k);
        out["num_candidates"] = json!(match options.get("num_candidates") {
            Some(n) => py_int(n, "num_candidates")?,
            None => k.max(100),
        });
        if let Some(filter) = options.get("filter").filter(|f| truthy(f)) {
            let translated = to_filter(filter)?;
            if translated != json!({"match_all": {}}) {
                out["filter"] = translated;
            }
        }
        return Ok(out);
    }
    unsupported(format!("knn clause {}", repr(spec)))
}
