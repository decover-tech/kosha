//! OpenSearch query clauses → Kosha's search request parts: filters, the
//! one-text-query plan, and the filter tree plus composite `rank_by` for
//! boolean text queries (#715). Mirrors `KoshaClient._to_filter`,
//! `_plan_query`, `_tree_filter` and `_rank_clauses`.

use serde_json::{json, Map, Value};

use crate::dates::date_bound_with_format;
use crate::lucene::{translate_query_string, translate_simple_query_string};
use crate::scoring::{function_score, knn, script_score_knn};
use crate::util::{
    as_list, fmt_g, obj, one, py_float, py_int, py_str, repr, scalar, truthy, unknown_keys,
    unsupported, Res, Unsupported,
};

/// Clauses [`to_filter`] translates, in filter or query context.
pub const FILTER_KINDS: &[&str] = &[
    "match_all",
    "match_none",
    "term",
    "terms",
    "range",
    "exists",
    "prefix",
    "bool",
    "ids",
    "nested",
    "geo_distance",
    "geo_bounding_box",
    "geo_polygon",
    "query_string",
    "simple_query_string",
];
/// Full-text leaves [`text_leaf`] translates.
pub const TEXT_QUERY_KINDS: &[&str] = &[
    "match",
    "multi_match",
    "match_phrase",
    "match_phrase_prefix",
    "match_bool_prefix",
    "wildcard",
];
/// Positional queries [`span_filter`] translates to a `spans` filter (#716).
pub const SPAN_QUERY_KINDS: &[&str] = &[
    "span_term",
    "span_near",
    "span_or",
    "span_multi",
    "span_not",
    "span_first",
    "intervals",
];

const BOUND_KEYS: &[&str] = &["gte", "gt", "lte", "lt"];
const IGNORED_RANGE_KEYS: &[&str] = &["format", "time_zone", "boost", "relation"];
const BOOL_KEYS: &[&str] = &[
    "must",
    "filter",
    "must_not",
    "should",
    "minimum_should_match",
    "boost",
    "adjust_pure_negative",
];

fn match_all() -> Value {
    json!({"match_all": {}})
}

fn is_match_all(v: &Value) -> bool {
    *v == match_all()
}

/// Translate an OpenSearch filter clause into a Kosha filter.
///
/// `bool` follows OpenSearch's rules for `should`: with no
/// `minimum_should_match`, the clauses are required (at least one) when the
/// bool has no `must`/`filter`, and optional when it has. Optional clauses
/// cannot change which documents a filter matches, so they are left out.
pub fn to_filter(clause: &Value) -> Res<Value> {
    let Some((kind, spec)) = one(clause) else {
        return unsupported(format!("filter clause {}", repr(clause)));
    };
    let kind = kind.as_str();
    if SPAN_QUERY_KINDS.contains(&kind) {
        let (field, query, _) = span_filter(clause)?;
        return Ok(json!({"spans": {"field": field, "query": query}}));
    }
    if !FILTER_KINDS.contains(&kind) {
        return unsupported(format!("'{kind}' as a filter"));
    }
    let spec_map = obj(spec);
    match kind {
        "match_all" => Ok(match_all()),
        "match_none" => Ok(json!({"bool": {"must_not": [{"match_all": {}}]}})),
        "query_string" => tree_filter(&translate_query_string(spec)?),
        "simple_query_string" => tree_filter(&translate_simple_query_string(spec)?),
        "ids" => {
            let values = as_list(spec_map.get("values"))
                .iter()
                .map(scalar)
                .collect::<Res<Vec<_>>>()?;
            Ok(json!({"ids": {"values": values}}))
        }
        "term" | "terms" if spec_map.contains_key("_id") => {
            if unknown_keys(&spec_map, &["_id", "boost"]).is_some() {
                return unsupported(format!("a {kind} filter on _id and other fields"));
            }
            let value = &spec_map["_id"];
            let values = if kind == "term" {
                let v = match value {
                    Value::Object(m) => {
                        if let Some(extra) =
                            unknown_keys(m, &["value", "boost", "_name", "case_insensitive"])
                        {
                            return unsupported(format!("term option(s) {extra}"));
                        }
                        if let Some(ci) = m.get("case_insensitive") {
                            if ci != &json!(false) {
                                return unsupported(format!("term case_insensitive={}", repr(ci)));
                            }
                        }
                        m.get("value").cloned().unwrap_or(Value::Null)
                    }
                    v => v.clone(),
                };
                vec![v]
            } else {
                as_list(Some(value))
            };
            let values = values.iter().map(scalar).collect::<Res<Vec<_>>>()?;
            Ok(json!({"ids": {"values": values}}))
        }
        "term" => {
            if spec_map.len() == 1 {
                let (field, value) = spec_map.iter().next().unwrap();
                if let Value::Object(v) = value {
                    if v.get("_kosha_tokens").is_some_and(truthy) {
                        let text = py_str(v.get("value").unwrap_or(&Value::Null));
                        return Ok(
                            json!({"contains_tokens": {"field": field, "text": text, "mode": "all"}}),
                        );
                    }
                }
            }
            let mut out = Map::new();
            for (field, value) in &spec_map {
                if field == "boost" {
                    continue;
                }
                let value = match value {
                    Value::Object(m) => {
                        if let Some(extra) =
                            unknown_keys(m, &["value", "boost", "_name", "case_insensitive"])
                        {
                            return unsupported(format!("term option(s) {extra}"));
                        }
                        if let Some(ci) = m.get("case_insensitive") {
                            if ci != &json!(false) {
                                return unsupported(format!("term case_insensitive={}", repr(ci)));
                            }
                        }
                        m.get("value").cloned().unwrap_or(Value::Null)
                    }
                    v => v.clone(),
                };
                out.insert(field.clone(), Value::String(scalar(&value)?));
            }
            if out.is_empty() {
                return unsupported(format!("empty term clause {}", repr(clause)));
            }
            Ok(json!({"term": out}))
        }
        "terms" => {
            let mut out = Map::new();
            for (field, values) in &spec_map {
                if field == "boost" {
                    continue;
                }
                let values = as_list(Some(values))
                    .iter()
                    .map(scalar)
                    .collect::<Res<Vec<_>>>()?;
                out.insert(field.clone(), json!(values));
            }
            if out.is_empty() {
                return unsupported(format!("empty terms clause {}", repr(clause)));
            }
            Ok(json!({"terms": out}))
        }
        "range" => {
            let mut out = Map::new();
            for (field, bounds) in &spec_map {
                let Value::Object(bounds) = bounds else {
                    return unsupported(format!("range clause {}", repr(clause)));
                };
                let allowed: Vec<&str> = BOUND_KEYS
                    .iter()
                    .chain(IGNORED_RANGE_KEYS)
                    .copied()
                    .collect();
                if let Some(extra) = unknown_keys(bounds, &allowed) {
                    return unsupported(format!("range option(s) {extra}"));
                }
                let zone = bounds.get("time_zone").and_then(Value::as_str);
                let format = bounds.get("format").and_then(Value::as_str);
                let field_is_ts = matches!(field.as_str(), "@timestamp" | "timestamp");
                let mut b = Map::new();
                for (k, v) in bounds {
                    if BOUND_KEYS.contains(&k.as_str()) && !v.is_null() {
                        b.insert(
                            k.clone(),
                            Value::String(date_bound_with_format(v, k, zone, format, field_is_ts)?),
                        );
                    }
                }
                out.insert(field.clone(), Value::Object(b));
            }
            Ok(json!({"range": out}))
        }
        "exists" => {
            let Value::Object(_) = spec else {
                return unsupported(format!("exists clause {}", repr(clause)));
            };
            let field = spec_map.get("field").and_then(Value::as_str).unwrap_or("");
            if field.is_empty() || unknown_keys(&spec_map, &["field", "boost", "_name"]).is_some() {
                return unsupported(format!("exists clause {}", repr(clause)));
            }
            Ok(json!({"exists": {"field": field}}))
        }
        "prefix" => prefix_filter(clause, &spec_map),
        "geo_distance" => crate::geo::translate_geo_distance(clause, &spec_map),
        "geo_bounding_box" => crate::geo::translate_geo_bounding_box(clause, &spec_map),
        "geo_polygon" => crate::geo::translate_geo_polygon(clause, &spec_map),
        "nested" => {
            if let Some(extra) = unknown_keys(
                &spec_map,
                &[
                    "path",
                    "query",
                    "score_mode",
                    "ignore_unmapped",
                    "boost",
                    "_name",
                ],
            ) {
                return unsupported(format!("nested option(s) {extra}"));
            }
            let path = spec_map.get("path").and_then(Value::as_str).unwrap_or("");
            if path.is_empty() || !spec_map.contains_key("query") {
                return unsupported(format!("nested clause {}", repr(clause)));
            }
            let mode = spec_map.get("score_mode").cloned().unwrap_or(json!("avg"));
            if !matches!(mode.as_str(), Some("avg" | "max" | "min" | "sum" | "none")) {
                return unsupported(format!("nested score_mode {}", repr(&mode)));
            }
            Ok(json!({"nested": {"path": path, "query": to_filter(&spec_map["query"])?}}))
        }
        "bool" => {
            if let Some(extra) = unknown_keys(&spec_map, BOOL_KEYS) {
                return unsupported(format!("bool option(s) {extra}"));
            }
            let mut must = Vec::new();
            for key in ["must", "filter"] {
                for c in as_list(spec_map.get(key)) {
                    must.push(to_filter(&c)?);
                }
            }
            let must_not = as_list(spec_map.get("must_not"))
                .iter()
                .map(to_filter)
                .collect::<Res<Vec<_>>>()?;
            let should_raw = as_list(spec_map.get("should"));
            let need = should_need(&spec_map, !must.is_empty())?;
            let mut out = Map::new();
            if !must.is_empty() {
                out.insert("must".into(), json!(must));
            }
            if !must_not.is_empty() {
                out.insert("must_not".into(), json!(must_not));
            }
            if !should_raw.is_empty() && need > 0 {
                let should = should_raw.iter().map(to_filter).collect::<Res<Vec<_>>>()?;
                out.insert("should".into(), json!(should));
                out.insert("minimum_should_match".into(), json!(need));
            }
            if out.is_empty() {
                return Ok(match_all());
            }
            Ok(json!({"bool": out}))
        }
        _ => unsupported(format!("'{kind}' as a filter")),
    }
}

/// OpenSearch `prefix` (short or long form) → Kosha's case-sensitive
/// `prefix`; `case_insensitive` only when the caller set it.
fn prefix_filter(clause: &Value, spec: &Map<String, Value>) -> Res<Value> {
    let fields: Vec<(&String, &Value)> = spec.iter().filter(|(f, _)| *f != "boost").collect();
    if fields.len() != 1 {
        return unsupported(format!("prefix clause {}", repr(clause)));
    }
    let (field, value) = fields[0];
    if field == "_id" {
        return unsupported("a prefix filter on _id");
    }
    let (prefix, case_insensitive) = match value {
        Value::Object(v) => {
            if let Some(extra) = unknown_keys(v, &["value", "case_insensitive", "boost", "rewrite"])
            {
                return unsupported(format!("prefix option(s) {extra}"));
            }
            let ci = v.get("case_insensitive").cloned().unwrap_or(json!(false));
            let Value::Bool(ci) = ci else {
                return unsupported(format!("prefix case_insensitive={}", repr(&ci)));
            };
            (v.get("value").cloned().unwrap_or(Value::Null), ci)
        }
        v => (v.clone(), false),
    };
    let Value::String(prefix) = prefix else {
        return unsupported(format!("a non-string prefix {}", repr(&prefix)));
    };
    if case_insensitive {
        return Ok(json!({"prefix": {field.clone(): {"value": prefix, "case_insensitive": true}}}));
    }
    Ok(json!({"prefix": {field.clone(): prefix}}))
}

/// How many `should` clauses must match (OpenSearch's default).
pub fn should_need(spec: &Map<String, Value>, has_required: bool) -> Res<i64> {
    let Some(raw) = spec.get("minimum_should_match").filter(|v| !v.is_null()) else {
        return Ok(if has_required { 0 } else { 1 });
    };
    let need = match raw {
        Value::Number(n) if n.is_i64() => n.as_i64().unwrap(),
        Value::Number(n) => n.as_f64().unwrap().trunc() as i64,
        Value::String(s) => s
            .trim()
            .parse::<i64>()
            .map_err(|_| Unsupported::new(format!("minimum_should_match={}", repr(raw))))?,
        _ => return unsupported(format!("minimum_should_match={}", repr(raw))),
    };
    // A negative minimum is how many should clauses may be missed.
    let need = if need < 0 {
        (as_list(spec.get("should")).len() as i64 + need).max(0)
    } else {
        need
    };
    // Without must/filter, a bool still needs one should clause to match.
    Ok(if has_required { need } else { need.max(1) })
}

pub fn is_filter(clause: &Value) -> bool {
    to_filter(clause).is_ok()
}

fn one_of<'a>(spec: &'a Value, what: &str) -> Res<(&'a String, &'a Value)> {
    one(spec).ok_or_else(|| Unsupported::new(format!("{what} {}", repr(spec))))
}

struct Spans {
    terms: Vec<String>,
    field: Option<String>,
}

impl Spans {
    fn on(&mut self, field: &str) -> Res<()> {
        match &self.field {
            Some(f) if f != field => {
                let mut both = [f.clone(), field.to_string()];
                both.sort();
                unsupported(format!(
                    "span clauses over several fields ['{}', '{}']",
                    both[0], both[1]
                ))
            }
            _ => {
                self.field = Some(field.to_string());
                Ok(())
            }
        }
    }

    fn span(&mut self, node: &Value) -> Res<Value> {
        let (kind, spec_v) = one_of(node, "span clause")?;
        let spec = obj(spec_v);
        let sorted = |m: &Map<String, Value>| unknown_keys(m, &[]).unwrap_or_default();
        match kind.as_str() {
            "span_term" => {
                let (field, value) = one_of(spec_v, "span_term")?;
                self.on(field)?;
                let value = match value {
                    Value::Object(v) => {
                        if unknown_keys(v, &["value", "term", "boost"]).is_some() {
                            return unsupported(format!("span_term option(s) {}", sorted(v)));
                        }
                        v.get("value")
                            .or_else(|| v.get("term"))
                            .cloned()
                            .unwrap_or(Value::Null)
                    }
                    v => v.clone(),
                };
                let value = py_str(&value);
                self.terms.push(value.clone());
                Ok(json!({"term": value}))
            }
            "span_near" | "span_or" => {
                let allowed: &[&str] = if kind == "span_near" {
                    &["clauses", "boost", "slop", "in_order"]
                } else {
                    &["clauses", "boost"]
                };
                if let Some(extra) = unknown_keys(&spec, allowed) {
                    return unsupported(format!("{kind} option(s) {extra}"));
                }
                let clauses = as_list(spec.get("clauses"))
                    .iter()
                    .map(|c| self.span(c))
                    .collect::<Res<Vec<_>>>()?;
                if clauses.is_empty() {
                    return unsupported(format!("{kind} without clauses"));
                }
                if kind == "span_or" {
                    return Ok(json!({"or": clauses}));
                }
                Ok(json!({"near": {
                    "clauses": clauses,
                    "slop": py_int(spec.get("slop").unwrap_or(&json!(0)), "slop")?,
                    "in_order": spec.get("in_order").map(truthy).unwrap_or(true),
                }}))
            }
            "span_multi" => {
                let (inner_kind, inner) = one_of(
                    spec.get("match").unwrap_or(&Value::Null),
                    "span_multi match",
                )?;
                if !matches!(inner_kind.as_str(), "prefix" | "wildcard") {
                    return unsupported(format!("span_multi over {inner_kind}"));
                }
                let (field, value) = one_of(inner, inner_kind)?;
                self.on(field)?;
                let value = match value {
                    Value::Object(v) => {
                        if v.get("case_insensitive").is_some_and(truthy) {
                            return unsupported(format!(
                                "span_multi {inner_kind} case_insensitive"
                            ));
                        }
                        v.get("value")
                            .or_else(|| v.get(inner_kind.as_str()))
                            .or_else(|| v.get("wildcard"))
                            .cloned()
                            .unwrap_or(Value::Null)
                    }
                    v => v.clone(),
                };
                Ok(json!({inner_kind.clone(): {"value": py_str(&value)}}))
            }
            "span_not" => {
                if unknown_keys(
                    &spec,
                    &["include", "exclude", "pre", "post", "dist", "boost"],
                )
                .is_some()
                {
                    return unsupported(format!("span_not option(s) {}", sorted(&spec)));
                }
                let dist = py_int(spec.get("dist").unwrap_or(&json!(0)), "dist")?;
                let mut out = Map::new();
                out.insert(
                    "include".into(),
                    self.span(spec.get("include").unwrap_or(&Value::Null))?,
                );
                out.insert(
                    "exclude".into(),
                    self.span(spec.get("exclude").unwrap_or(&Value::Null))?,
                );
                let pre = spec
                    .get("pre")
                    .map(|v| py_int(v, "pre"))
                    .transpose()?
                    .unwrap_or(dist);
                let post = spec
                    .get("post")
                    .map(|v| py_int(v, "post"))
                    .transpose()?
                    .unwrap_or(dist);
                if pre != 0 {
                    out.insert("pre".into(), json!(pre));
                }
                if post != 0 {
                    out.insert("post".into(), json!(post));
                }
                Ok(json!({"not": out}))
            }
            "span_first" => {
                if unknown_keys(&spec, &["match", "end", "boost"]).is_some() {
                    return unsupported(format!("span_first option(s) {}", sorted(&spec)));
                }
                let query = self.span(spec.get("match").unwrap_or(&Value::Null))?;
                let end = py_int(spec.get("end").unwrap_or(&json!(0)), "end")?;
                Ok(json!({"first": {"query": query, "end": end}}))
            }
            other => unsupported(format!("span clause '{other}'")),
        }
    }

    fn rule(&mut self, node: &Value) -> Res<Value> {
        let (kind, spec_v) = one_of(node, "intervals rule")?;
        let spec = obj(spec_v);
        let sorted = |m: &Map<String, Value>| unknown_keys(m, &[]).unwrap_or_default();
        if spec.contains_key("filter")
            || spec.contains_key("analyzer")
            || spec.contains_key("use_field")
        {
            return unsupported(format!("intervals {kind} filter / analyzer / use_field"));
        }
        let gaps = |spec: &Map<String, Value>| -> Res<Map<String, Value>> {
            let mut out = Map::new();
            let max_gaps = py_int(spec.get("max_gaps").unwrap_or(&json!(-1)), "max_gaps")?;
            if max_gaps >= 0 {
                out.insert("slop".into(), json!(max_gaps));
            }
            if spec.get("ordered").is_some_and(truthy) {
                let key = if spec.contains_key("query") {
                    "ordered"
                } else {
                    "in_order"
                };
                out.insert(key.into(), json!(true));
            }
            Ok(out)
        };
        match kind.as_str() {
            "match" => {
                if unknown_keys(&spec, &["query", "max_gaps", "ordered"]).is_some() {
                    return unsupported(format!("intervals match option(s) {}", sorted(&spec)));
                }
                let text = py_str(spec.get("query").unwrap_or(&json!("")));
                self.terms.push(text.clone());
                let mut m = gaps(&spec)?;
                m.insert("text".into(), json!(text));
                Ok(json!({"match": m}))
            }
            "prefix" | "wildcard" => {
                let key = if kind == "prefix" {
                    "prefix"
                } else {
                    "pattern"
                };
                if unknown_keys(&spec, &[key]).is_some() {
                    return unsupported(format!("intervals {kind} option(s) {}", sorted(&spec)));
                }
                let value = py_str(spec.get(key).unwrap_or(&json!("")));
                Ok(json!({kind.clone(): {"value": value, "normalize": true}}))
            }
            "all_of" | "any_of" => {
                let allowed: &[&str] = if kind == "all_of" {
                    &["intervals", "max_gaps", "ordered"]
                } else {
                    &["intervals"]
                };
                if let Some(extra) = unknown_keys(&spec, allowed) {
                    return unsupported(format!("intervals {kind} option(s) {extra}"));
                }
                let clauses = as_list(spec.get("intervals"))
                    .iter()
                    .map(|c| self.rule(c))
                    .collect::<Res<Vec<_>>>()?;
                if clauses.is_empty() {
                    return unsupported(format!("intervals {kind} without intervals"));
                }
                if kind == "any_of" {
                    return Ok(json!({"or": clauses}));
                }
                let mut m = gaps(&spec)?;
                m.insert("clauses".into(), json!(clauses));
                Ok(json!({"near": m}))
            }
            other => unsupported(format!("intervals rule '{other}'")),
        }
    }
}

/// `(field, spans query, terms)` for an OpenSearch `span_*` or `intervals`
/// query (#716); `terms` are its literal terms, which score it with BM25.
pub fn span_filter(clause: &Value) -> Res<(String, Value, Vec<String>)> {
    let mut s = Spans {
        terms: Vec::new(),
        field: None,
    };
    let (kind, spec) = one_of(clause, "query clause")?;
    let query = if kind == "intervals" {
        let (field, body) = one_of(spec, "intervals")?;
        s.on(field)?;
        s.rule(body)?
    } else {
        s.span(clause)?
    };
    let field = s
        .field
        .ok_or_else(|| Unsupported::new("a span query without a field"))?;
    Ok((field, query, s.terms))
}

pub fn has_span(node: &Value) -> bool {
    match node {
        Value::Array(items) => items.iter().any(has_span),
        Value::Object(m) => m
            .iter()
            .any(|(k, v)| SPAN_QUERY_KINDS.contains(&k.as_str()) || has_span(v)),
        _ => false,
    }
}

const FUZZY_OPTIONS: &[(&str, &str)] = &[
    ("fuzziness", "fuzziness"),
    ("prefix_length", "prefix_length"),
    ("max_expansions", "max_expansions"),
    ("transpositions", "transpositions"),
    ("fuzzy_transpositions", "transpositions"),
];

/// `(FuzzyQuery, operator)` for a `fuzzy` query or a `match` with
/// `fuzziness`; `None` for anything else.
pub fn fuzzy_leaf(clause: &Value) -> Res<Option<(Value, String)>> {
    let Some((kind, spec)) = one(clause) else {
        return Ok(None);
    };
    let kind = kind.as_str();
    let Some((field, value)) = (if matches!(kind, "fuzzy" | "match") {
        one(spec)
    } else {
        None
    }) else {
        return Ok(None);
    };
    if kind == "match" && !matches!(value, Value::Object(v) if v.contains_key("fuzziness")) {
        return Ok(None);
    }
    let value = match value {
        Value::Object(v) => v.clone(),
        v => Map::from_iter([("value".to_string(), v.clone())]),
    };
    let text_key = if kind == "match" { "query" } else { "value" };
    let mut allowed: Vec<&str> = FUZZY_OPTIONS.iter().map(|(k, _)| *k).collect();
    allowed.extend([text_key, "boost", "rewrite"]);
    if kind == "match" {
        allowed.push("operator");
    }
    if let Some(extra) = unknown_keys(&value, &allowed) {
        return unsupported(format!("{kind} option(s) {extra}"));
    }
    let mut out = Map::new();
    out.insert(
        "field".into(),
        json!(if is_all_fields(field) {
            ""
        } else {
            field.as_str()
        }),
    );
    out.insert(
        "value".into(),
        json!(py_str(value.get(text_key).unwrap_or(&json!("")))),
    );
    for (key, native) in FUZZY_OPTIONS {
        if let Some(option) = value.get(*key) {
            let option = match option {
                Value::String(s)
                    if key == &"fuzziness"
                        && !s.is_empty()
                        && s.chars().all(|c| c.is_ascii_digit()) =>
                {
                    json!(s.parse::<i64>().unwrap_or(0))
                }
                o => o.clone(),
            };
            out.insert((*native).into(), option);
        }
    }
    let operator = if kind == "match" {
        py_str(value.get("operator").unwrap_or(&json!("or"))).to_lowercase()
    } else {
        "and".into()
    };
    Ok(Some((Value::Object(out), operator)))
}

/// A text payload: text, operator, the Kosha field specs (`"title^2"`) it
/// searches (empty for every text field).
#[derive(Debug, Clone, PartialEq)]
pub struct Text {
    pub text: String,
    pub operator: String,
    pub fields: Vec<String>,
    /// `multi_match` `cross_fields`: the terms may be spread over the fields.
    pub cross_fields: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Leaf {
    Text(Text),
    /// `{field, phrase, slop}`, plus `fields`, `last_as_prefix`, `max_expansions`.
    Phrase(Map<String, Value>),
    /// `{field | fields, query, operator, fuzziness?, prefix_length?, max_expansions?, transpositions?}`.
    BoolPrefix(Map<String, Value>),
    /// `{field, pattern, case_insensitive}`.
    Wildcard(Map<String, Value>),
}

fn parse_max_expansions(me: &Value) -> Res<i64> {
    let n = py_int(me, "max_expansions")?;
    if n < 1 {
        return unsupported(format!("max_expansions {n} (must be >= 1)"));
    }
    Ok(n)
}

fn parse_bool_prefix_options(v: &Map<String, Value>, out: &mut Map<String, Value>) -> Res<()> {
    if let Some(op) = v.get("operator") {
        out.insert("operator".into(), json!(py_str(op).to_lowercase()));
    } else {
        out.insert("operator".into(), json!("or"));
    }
    if let Some(fz) = v.get("fuzziness") {
        let fz = match fz {
            Value::String(s) if s.chars().all(|c| c.is_ascii_digit()) && !s.is_empty() => {
                json!(s.parse::<i64>().unwrap_or(0))
            }
            other => other.clone(),
        };
        out.insert("fuzziness".into(), fz);
    }
    if let Some(pl) = v.get("prefix_length") {
        out.insert("prefix_length".into(), json!(py_int(pl, "prefix_length")?));
    }
    if let Some(me) = v.get("max_expansions") {
        out.insert("max_expansions".into(), json!(parse_max_expansions(me)?));
    }
    if let Some(tr) = v
        .get("fuzzy_transpositions")
        .or_else(|| v.get("transpositions"))
    {
        out.insert("transpositions".into(), json!(truthy(tr)));
    }
    Ok(())
}

/// A full-text leaf (`match`, `multi_match`, `match_phrase`, `match_phrase_prefix`,
/// `match_bool_prefix`, `wildcard`).
pub fn text_leaf(clause: &Value) -> Res<Option<Leaf>> {
    let Some((kind, spec)) = one(clause) else {
        return Ok(None);
    };
    let spec = obj(spec);
    match kind.as_str() {
        "match" => {
            let Some((field, value)) = spec.iter().next() else {
                return Ok(None);
            };
            let (text, operator, boost) = match value {
                Value::Object(v) => {
                    if let Some(extra) = unknown_keys(v, &["query", "operator", "boost"]) {
                        return unsupported(format!("match option(s) {extra}"));
                    }
                    (
                        py_str(v.get("query").unwrap_or(&json!(""))),
                        py_str(v.get("operator").unwrap_or(&json!("or"))).to_lowercase(),
                        v.get("boost").cloned().unwrap_or(json!(1)),
                    )
                }
                v => (py_str(v), "or".into(), json!(1)),
            };
            Ok(Some(Leaf::Text(Text {
                text,
                operator,
                fields: vec![field_spec(field, &boost)?],
                cross_fields: false,
            })))
        }
        "multi_match" => {
            let kind_of = spec.get("type").cloned().unwrap_or(json!("best_fields"));
            let fields: Vec<String> = as_list(spec.get("fields")).iter().map(py_str).collect();
            let fields = if fields.iter().any(|f| is_all_fields(f)) {
                Vec::new()
            } else {
                fields
            };
            match kind_of.as_str() {
                Some("best_fields" | "most_fields" | "cross_fields") => {
                    if let Some(extra) = unknown_keys(
                        &spec,
                        &["query", "fields", "type", "operator", "boost", "_name"],
                    ) {
                        return unsupported(format!("multi_match option(s) {extra}"));
                    }
                    Ok(Some(Leaf::Text(Text {
                        text: py_str(spec.get("query").unwrap_or(&json!(""))),
                        operator: py_str(spec.get("operator").unwrap_or(&json!("or")))
                            .to_lowercase(),
                        fields,
                        cross_fields: kind_of.as_str() == Some("cross_fields"),
                    })))
                }
                Some("bool_prefix") => {
                    if let Some(extra) = unknown_keys(
                        &spec,
                        &[
                            "query",
                            "fields",
                            "type",
                            "operator",
                            "fuzziness",
                            "prefix_length",
                            "max_expansions",
                            "fuzzy_transpositions",
                            "transpositions",
                            "boost",
                            "_name",
                        ],
                    ) {
                        return unsupported(format!("multi_match option(s) {extra}"));
                    }
                    let mut out = Map::new();
                    if fields.len() == 1 {
                        out.insert("field".into(), json!(fields[0]));
                    } else if !fields.is_empty() {
                        out.insert("fields".into(), json!(fields));
                    } else {
                        out.insert("field".into(), json!(""));
                    }
                    out.insert(
                        "query".into(),
                        json!(py_str(spec.get("query").unwrap_or(&json!("")))),
                    );
                    parse_bool_prefix_options(&spec, &mut out)?;
                    Ok(Some(Leaf::BoolPrefix(out)))
                }
                Some("phrase_prefix") => {
                    if let Some(extra) = unknown_keys(
                        &spec,
                        &[
                            "query",
                            "fields",
                            "type",
                            "slop",
                            "max_expansions",
                            "boost",
                            "_name",
                        ],
                    ) {
                        return unsupported(format!("multi_match option(s) {extra}"));
                    }
                    let slop = match spec.get("slop") {
                        Some(s) if truthy(s) => py_int(s, "slop")?,
                        _ => 0,
                    };
                    let plain_fields = dedup(
                        fields
                            .iter()
                            .map(|f| f.split('^').next().unwrap_or("").to_string())
                            .collect(),
                    );
                    let mut out = Map::new();
                    if plain_fields.len() > 1 {
                        out.insert("field".into(), json!(plain_fields[0]));
                        out.insert("fields".into(), json!(plain_fields));
                    } else if plain_fields.len() == 1 {
                        out.insert("field".into(), json!(plain_fields[0]));
                    } else {
                        out.insert("field".into(), json!(""));
                    }
                    out.insert(
                        "phrase".into(),
                        json!(py_str(spec.get("query").unwrap_or(&json!("")))),
                    );
                    out.insert("slop".into(), json!(slop));
                    out.insert("last_as_prefix".into(), json!(true));
                    if let Some(me) = spec.get("max_expansions") {
                        out.insert("max_expansions".into(), json!(parse_max_expansions(me)?));
                    }
                    Ok(Some(Leaf::Phrase(out)))
                }
                _ => unsupported(format!("multi_match type {}", repr(&kind_of))),
            }
        }
        "match_bool_prefix" => {
            let Some((field, value)) = spec.iter().next() else {
                return Ok(None);
            };
            let mut out = Map::new();
            match value {
                Value::Object(v) => {
                    if let Some(extra) = unknown_keys(
                        v,
                        &[
                            "query",
                            "operator",
                            "fuzziness",
                            "prefix_length",
                            "max_expansions",
                            "fuzzy_transpositions",
                            "transpositions",
                            "boost",
                            "_name",
                        ],
                    ) {
                        return unsupported(format!("match_bool_prefix option(s) {extra}"));
                    }
                    let boost = v.get("boost").cloned().unwrap_or(json!(1));
                    out.insert("field".into(), json!(field_spec(field, &boost)?));
                    out.insert(
                        "query".into(),
                        json!(py_str(v.get("query").unwrap_or(&json!("")))),
                    );
                    parse_bool_prefix_options(v, &mut out)?;
                }
                v => {
                    out.insert(
                        "field".into(),
                        json!(if is_all_fields(field) { "" } else { field }),
                    );
                    out.insert("query".into(), json!(py_str(v)));
                    out.insert("operator".into(), json!("or"));
                }
            }
            Ok(Some(Leaf::BoolPrefix(out)))
        }
        "match_phrase" => {
            let Some((field, value)) = spec.iter().next() else {
                return Ok(None);
            };
            let (phrase, slop) = match value {
                Value::Object(v) => (
                    py_str(v.get("query").unwrap_or(&json!(""))),
                    match v.get("slop") {
                        Some(s) if truthy(s) => py_int(s, "slop")?,
                        _ => 0,
                    },
                ),
                v => (py_str(v), 0),
            };
            let m = json!({"field": field, "phrase": phrase, "slop": slop});
            Ok(Some(Leaf::Phrase(obj(&m))))
        }
        "match_phrase_prefix" => {
            let Some((field, value)) = spec.iter().next() else {
                return Ok(None);
            };
            let mut out = Map::new();
            out.insert("field".into(), json!(field));
            match value {
                Value::Object(v) => {
                    if let Some(extra) =
                        unknown_keys(v, &["query", "slop", "max_expansions", "boost", "_name"])
                    {
                        return unsupported(format!("match_phrase_prefix option(s) {extra}"));
                    }
                    out.insert(
                        "phrase".into(),
                        json!(py_str(v.get("query").unwrap_or(&json!("")))),
                    );
                    let slop = match v.get("slop") {
                        Some(s) if truthy(s) => py_int(s, "slop")?,
                        _ => 0,
                    };
                    out.insert("slop".into(), json!(slop));
                    out.insert("last_as_prefix".into(), json!(true));
                    if let Some(me) = v.get("max_expansions") {
                        out.insert("max_expansions".into(), json!(parse_max_expansions(me)?));
                    }
                }
                v => {
                    out.insert("phrase".into(), json!(py_str(v)));
                    out.insert("slop".into(), json!(0));
                    out.insert("last_as_prefix".into(), json!(true));
                }
            }
            Ok(Some(Leaf::Phrase(out)))
        }
        "wildcard" => {
            let Some((field, value)) = spec.iter().next() else {
                return Ok(None);
            };
            let m = match value {
                Value::Object(v) => json!({
                    "field": field,
                    "pattern": v.get("value").or_else(|| v.get("wildcard")).cloned().unwrap_or(json!("")),
                    "case_insensitive": v.get("case_insensitive").map(truthy).unwrap_or(true),
                }),
                v => json!({"field": field, "pattern": v, "case_insensitive": true}),
            };
            Ok(Some(Leaf::Wildcard(obj(&m))))
        }
        _ => Ok(None),
    }
}

pub fn is_all_fields(spec: &str) -> bool {
    let name = spec.split('^').next().unwrap_or("").trim();
    matches!(name, "" | "*" | "_all")
}

/// `field` or `field^boost`; `""` when it names every field.
pub fn field_spec(field: &str, boost: &Value) -> Res<String> {
    if is_all_fields(field) {
        return Ok(String::new());
    }
    let boost = py_float(boost, "boost")?;
    if boost == 1.0 {
        return Ok(field.to_string());
    }
    Ok(format!("{field}^{}", fmt_g(boost)))
}

/// The union of several clauses' field lists: every field if any clause
/// searches every field, else each field once with its highest boost.
fn merge_fields(groups: &[Vec<String>]) -> Res<Vec<String>> {
    let mut best: Vec<(String, f64)> = Vec::new();
    for fields in groups {
        if fields.is_empty() || fields.iter().any(String::is_empty) {
            return Ok(Vec::new());
        }
        for spec in fields {
            let (name, boost) = spec.split_once('^').unwrap_or((spec, ""));
            let value = if boost.is_empty() {
                1.0
            } else {
                boost.parse().unwrap_or(1.0)
            };
            match best.iter_mut().find(|(n, _)| n == name) {
                Some((_, b)) => *b = b.max(value),
                None => best.push((name.to_string(), value)),
            }
        }
    }
    best.iter().map(|(n, b)| field_spec(n, &json!(b))).collect()
}

/// Clauses with the same text and operator are one clause over the union
/// of their fields.
fn merge_text(payloads: Vec<Text>) -> Res<Vec<Text>> {
    // ((text, operator), the field groups it was asked over)
    type Merged = ((String, String), Vec<Vec<String>>);
    let mut merged: Vec<Merged> = Vec::new();
    for t in payloads {
        let key = (t.text, t.operator);
        match merged.iter_mut().find(|(k, _)| *k == key) {
            Some((_, groups)) => groups.push(t.fields),
            None => merged.push((key, vec![t.fields])),
        }
    }
    merged
        .into_iter()
        .map(|((text, operator), groups)| {
            Ok(Text {
                text,
                operator,
                fields: merge_fields(&groups)?,
                cross_fields: false,
            })
        })
        .collect()
}

/// The parts Kosha's query has: one text query, a phrase, a wildcard, a
/// vector search, and a filter tree.
#[derive(Debug, Clone, Default)]
pub struct Plan {
    pub required_text: Vec<Text>,
    pub any_text: Vec<Text>,
    pub phrase: Option<Map<String, Value>>,
    pub match_bool_prefix: Option<Map<String, Value>>,
    pub wildcard: Option<Map<String, Value>>,
    pub knn: Option<Value>,
    pub fuzzy: Option<(Value, String)>,
    pub must: Vec<Value>,
    pub must_not: Vec<Value>,
    /// Optional should clauses were dropped.
    pub scored_should: bool,
    /// A required clause with no terms.
    pub match_none: bool,
    pub function_score: Option<Value>,
    pub script_score: bool,
}

pub fn plan_query(query: &Value) -> Res<Plan> {
    let mut plan = Plan::default();
    absorb(query, &mut plan, true)?;
    Ok(plan)
}

/// `(plan, tree)`: the one-text-query plan when the query fits it, else (or
/// when it drops scoring clauses a score-ranked search needs) an empty plan
/// plus the whole query as one filter tree (#715).
pub fn plan_or_tree(query: &Value, scored: bool) -> Res<(Plan, Option<Value>)> {
    let plan = match plan_query(query) {
        Ok(plan) => plan,
        Err(err) => {
            let tree = tree_filter(query).map_err(|_| err)?;
            return Ok((Plan::default(), Some(tree)));
        }
    };
    if (plan.scored_should || has_span(query)) && scored {
        match tree_filter(query) {
            Ok(tree) => return Ok((Plan::default(), Some(tree))),
            // The plan would rank without the should boosts.
            Err(err) if plan.scored_should => return Err(err),
            Err(_) => {}
        }
    }
    Ok((plan, None))
}

fn empty(v: &Value) -> bool {
    !truthy(v)
}

/// Any boolean query as a Kosha filter tree. Text leaves become token
/// clauses the server analyzes with each field's analyzer.
pub fn tree_filter(clause: &Value) -> Res<Value> {
    if empty(clause) {
        return Ok(match_all());
    }
    let Some((kind, spec)) = one(clause) else {
        return unsupported(format!("query clause {}", repr(clause)));
    };
    match kind.as_str() {
        "match_all" => return Ok(match_all()),
        "match_none" => return Ok(json!({"bool": {"must_not": [{"match_all": {}}]}})),
        "query_string" => return tree_filter(&translate_query_string(spec)?),
        "simple_query_string" => return tree_filter(&translate_simple_query_string(spec)?),
        "function_score" => {
            let spec = obj(spec);
            if function_score(&spec)?.is_some() {
                return unsupported("function_score functions over a boolean text query");
            }
            return tree_filter(spec.get("query").unwrap_or(&Value::Null));
        }
        _ => {}
    }
    if let Some(leaf) = text_leaf(clause)? {
        return leaf_filter(&leaf);
    }
    if kind != "bool" {
        return to_filter(clause);
    }
    let spec = obj(spec);
    if let Some(extra) = unknown_keys(&spec, BOOL_KEYS) {
        return unsupported(format!("bool option(s) {extra}"));
    }
    let mut required = as_list(spec.get("must"));
    required.extend(as_list(spec.get("filter")));
    let mut must = Vec::new();
    for c in &required {
        let m = tree_filter(c)?;
        if !is_match_all(&m) {
            must.push(m);
        }
    }
    let must_not = as_list(spec.get("must_not"))
        .iter()
        .map(tree_filter)
        .collect::<Res<Vec<_>>>()?;
    let should_raw = as_list(spec.get("should"));
    let need = should_need(&spec, !required.is_empty())?;
    let mut out = Map::new();
    if !must.is_empty() {
        out.insert("must".into(), json!(must));
    }
    if !must_not.is_empty() {
        out.insert("must_not".into(), json!(must_not));
    }
    if !should_raw.is_empty() && need > 0 {
        let should = should_raw
            .iter()
            .map(tree_filter)
            .collect::<Res<Vec<_>>>()?;
        out.insert("should".into(), json!(should));
        out.insert("minimum_should_match".into(), json!(need));
    }
    if out.is_empty() {
        return Ok(match_all());
    }
    if out.len() == 1 && must.len() == 1 && out.contains_key("must") {
        return Ok(must.remove(0));
    }
    Ok(json!({"bool": out}))
}

fn dedup(names: Vec<String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for n in names {
        if !out.contains(&n) {
            out.push(n);
        }
    }
    out
}

/// A text / phrase leaf as a token filter.
fn leaf_filter(leaf: &Leaf) -> Res<Value> {
    let clauses: Vec<Value> = match leaf {
        Leaf::Text(t) => {
            let mode = if t.operator == "and" { "all" } else { "any" };
            // `text_leaf` writes "every field" (`*`, `_all`, or a bare word
            // from `query_string`) as `""`; a token clause needs a field
            // name, so say `_all` (the combined index).
            let mut names: Vec<String> = t.fields.iter().map(|f| token_field(f)).collect();
            if names.is_empty() {
                names.push("_all".into());
            }
            let names = dedup(names);
            // A filter per field needs every term in that one field.
            if t.cross_fields
                && t.operator == "and"
                && names.len() > 1
                && t.text.split_whitespace().count() > 1
            {
                return unsupported(
                    "multi_match cross_fields with operator and inside a boolean text query",
                );
            }
            names
                .into_iter()
                .map(|name| json!({"contains_tokens": {"field": name, "text": t.text, "mode": mode}}))
                .collect()
        }
        Leaf::Phrase(p) => {
            if p.get("last_as_prefix").and_then(Value::as_bool) == Some(true) {
                return unsupported("a match_phrase_prefix clause inside a boolean text query");
            }
            phrase_fields(p)
                .into_iter()
                .map(|name| token_field(&name))
                .map(|name| {
                    let mut body = json!({"field": name, "text": p["phrase"]});
                    let slop = p.get("slop").and_then(Value::as_i64).unwrap_or(0);
                    if slop != 0 {
                        body["slop"] = json!(slop);
                    }
                    json!({"contains_token_sequence": body})
                })
                .collect()
        }
        Leaf::BoolPrefix(bp) => {
            if bp.contains_key("fuzziness") {
                return unsupported("a fuzzy match_bool_prefix clause inside a boolean text query");
            }
            let mode = if bp.get("operator").and_then(Value::as_str) == Some("and") {
                "all"
            } else {
                "any"
            };
            let names: Vec<String> = match bp.get("fields") {
                Some(Value::Array(fs)) if !fs.is_empty() => {
                    dedup(fs.iter().map(|f| token_field(&py_str(f))).collect())
                }
                _ => vec![token_field(&py_str(bp.get("field").unwrap_or(&json!(""))))],
            };
            names
                .into_iter()
                .map(|name| {
                    json!({"contains_tokens": {
                        "field": name,
                        "text": bp["query"],
                        "mode": mode,
                        "last_as_prefix": true,
                    }})
                })
                .collect()
        }
        Leaf::Wildcard(_) => return unsupported("a wildcard clause inside a boolean text query"),
    };
    if clauses.len() == 1 {
        return Ok(clauses.into_iter().next().unwrap());
    }
    Ok(json!({"bool": {"should": clauses, "minimum_should_match": 1}}))
}

/// The field a token clause names for `spec` (`field` or `field^boost`):
/// `_all` for every all-fields spelling (`""`, `*`, `_all`).
fn token_field(spec: &str) -> String {
    if is_all_fields(spec) {
        "_all".into()
    } else {
        spec.split('^').next().unwrap_or("").to_string()
    }
}

fn phrase_fields(p: &Map<String, Value>) -> Vec<String> {
    match p.get("fields") {
        Some(Value::Array(f)) if !f.is_empty() => f.iter().map(py_str).collect(),
        _ => vec![py_str(&p["field"])],
    }
}

/// The `boost` of a leaf clause (`{kind: {boost}}` or
/// `{kind: {field: {boost}}}`), 1 when it has none.
pub fn clause_boost(clause: &Value) -> Res<f64> {
    let Some((_, Value::Object(spec))) = one(clause) else {
        return Ok(1.0);
    };
    if let Some(b) = spec.get("boost").filter(|b| !b.is_object()) {
        return py_float(b, "boost");
    }
    for value in spec.values() {
        if let Some(b) = value.as_object().and_then(|v| v.get("boost")) {
            return py_float(b, "boost");
        }
    }
    Ok(1.0)
}

/// Append the composite `rank_by` clauses that score `clause`: BM25 per
/// field of every scoring text leaf times its boost, and the boost of each
/// non-text `should` clause a document matches.
pub fn rank_clauses(clause: &Value, weight: f64, out: &mut Vec<Value>) -> Res<()> {
    let Some((kind, spec)) = one(clause) else {
        return Ok(());
    };
    if weight <= 0.0 {
        return Ok(());
    }
    let kind = kind.as_str();
    if kind == "query_string" {
        return rank_clauses(&translate_query_string(spec)?, weight, out);
    }
    if kind == "simple_query_string" {
        return rank_clauses(&translate_simple_query_string(spec)?, weight, out);
    }
    if kind == "function_score" {
        return rank_clauses(obj(spec).get("query").unwrap_or(&Value::Null), weight, out);
    }
    if SPAN_QUERY_KINDS.contains(&kind) {
        let (field, _, terms) = span_filter(clause)?;
        let text = terms
            .iter()
            .filter(|t| !t.trim().is_empty())
            .cloned()
            .collect::<Vec<_>>()
            .join(" ");
        let w = weight * clause_boost(clause)?;
        if !text.is_empty() && w > 0.0 {
            out.push(json!({"bm25": {"field": field, "query": text}, "weight": w}));
        }
        return Ok(());
    }
    if let Some(leaf) = text_leaf(clause)? {
        match leaf {
            Leaf::Text(t) => {
                if t.text.trim().is_empty() {
                    return Ok(());
                }
                let fields = if t.fields.is_empty() {
                    vec!["_all".to_string()]
                } else {
                    t.fields
                };
                for spec in fields {
                    let (name, boost) = spec.split_once('^').unwrap_or((&spec, ""));
                    let w = weight
                        * if boost.is_empty() {
                            1.0
                        } else {
                            boost.parse::<f64>().unwrap_or(1.0)
                        };
                    let name = if name.is_empty() { "_all" } else { name };
                    if w > 0.0 {
                        out.push(json!({"bm25": {"field": name, "query": t.text}, "weight": w}));
                    }
                }
            }
            Leaf::Phrase(p) => {
                let w = weight * clause_boost(clause)?;
                let phrase = py_str(&p["phrase"]);
                for name in phrase_fields(&p) {
                    if w > 0.0 && !phrase.trim().is_empty() {
                        out.push(json!({"bm25": {"field": name, "query": phrase}, "weight": w}));
                    }
                }
            }
            Leaf::BoolPrefix(bp) => {
                let w = weight * clause_boost(clause)?;
                let qtext = py_str(&bp["query"]);
                let fields: Vec<String> = match bp.get("fields") {
                    Some(Value::Array(fs)) if !fs.is_empty() => fs.iter().map(py_str).collect(),
                    _ => vec![py_str(bp.get("field").unwrap_or(&json!("")))],
                };
                for spec in fields {
                    let (name, boost) = spec.split_once('^').unwrap_or((&spec, ""));
                    let fw = w * if boost.is_empty() {
                        1.0
                    } else {
                        boost.parse::<f64>().unwrap_or(1.0)
                    };
                    let name = if name.is_empty() { "_all" } else { name };
                    if fw > 0.0 && !qtext.trim().is_empty() {
                        out.push(json!({"bm25": {"field": name, "query": qtext}, "weight": fw}));
                    }
                }
            }
            Leaf::Wildcard(_) => {}
        }
        return Ok(());
    }
    if kind != "bool" {
        return Ok(());
    }
    let spec = obj(spec);
    let w = weight * py_float(spec.get("boost").unwrap_or(&json!(1)), "boost")?;
    for child in as_list(spec.get("must")) {
        rank_clauses(&child, w, out)?;
    }
    for child in as_list(spec.get("should")) {
        let child_kind = one(&child).map(|(k, _)| k.as_str());
        if text_leaf(&child)?.is_none() && !matches!(child_kind, Some("bool" | "function_score")) {
            let boost = w * clause_boost(&child)?;
            if boost > 0.0 {
                out.push(json!({"filter": to_filter(&child)?, "weight": boost}));
            }
        } else {
            rank_clauses(&child, w, out)?;
        }
    }
    Ok(())
}

fn set_once<T: PartialEq>(slot: &mut Option<T>, value: T, key: &str) -> Res<()> {
    if slot.as_ref().is_some_and(|v| *v != value) {
        return unsupported(format!("more than one {key} clause in a query"));
    }
    *slot = Some(value);
    Ok(())
}

/// Place one clause that has to match (`required`) into `plan`.
fn absorb(clause: &Value, plan: &mut Plan, required: bool) -> Res<()> {
    if empty(clause) || clause.get("match_all").is_some() {
        return Ok(());
    }
    let Some((kind, spec)) = one(clause) else {
        return unsupported(format!("query clause {}", repr(clause)));
    };
    match kind.as_str() {
        "match_none" => {
            plan.match_none = true;
            return Ok(());
        }
        "query_string" => return absorb(&translate_query_string(spec)?, plan, required),
        "simple_query_string" => {
            return absorb(&translate_simple_query_string(spec)?, plan, required)
        }
        "function_score" => {
            let spec = obj(spec);
            if let Some(rank_by) = function_score(&spec)? {
                if plan.function_score.as_ref().is_some_and(|f| *f != rank_by) {
                    return unsupported("more than one function_score in a query");
                }
                plan.function_score = Some(rank_by);
            }
            return absorb(spec.get("query").unwrap_or(&Value::Null), plan, required);
        }
        "script_score" => {
            set_once(&mut plan.knn, script_score_knn(&obj(spec))?, "knn")?;
            plan.script_score = true;
            return Ok(());
        }
        "knn" => return set_once(&mut plan.knn, knn(spec)?, "knn"),
        _ => {}
    }
    if let Some(fuzzy) = fuzzy_leaf(clause)? {
        return set_once(&mut plan.fuzzy, fuzzy, "fuzzy");
    }
    if let Some(leaf) = text_leaf(clause)? {
        match leaf {
            Leaf::Text(t) => {
                if !t.text.trim().is_empty() {
                    plan.required_text.push(t);
                } else if required {
                    // No terms: matches nothing (`zero_terms_query: none`).
                    plan.match_none = true;
                }
            }
            Leaf::Phrase(p) => set_once(&mut plan.phrase, p, "phrase")?,
            Leaf::BoolPrefix(bp) => {
                if bp
                    .get("query")
                    .map(py_str)
                    .unwrap_or_default()
                    .trim()
                    .is_empty()
                {
                    if required {
                        plan.match_none = true;
                    }
                } else {
                    set_once(&mut plan.match_bool_prefix, bp, "match_bool_prefix")?;
                }
            }
            Leaf::Wildcard(w) => set_once(&mut plan.wildcard, w, "wildcard")?,
        }
        return Ok(());
    }
    if kind == "bool" {
        return absorb_bool(&obj(spec), plan);
    }
    plan.must.push(to_filter(clause)?);
    Ok(())
}

fn absorb_bool(spec: &Map<String, Value>, plan: &mut Plan) -> Res<()> {
    let as_bool = json!({"bool": spec});
    if let Ok(translated) = to_filter(&as_bool) {
        if !is_match_all(&translated) {
            plan.must.push(translated);
        }
        return Ok(());
    }
    if let Some(extra) = unknown_keys(spec, BOOL_KEYS) {
        return unsupported(format!("bool option(s) {extra}"));
    }
    let mut required = as_list(spec.get("must"));
    required.extend(as_list(spec.get("filter")));
    for child in &required {
        absorb(child, plan, true)?;
    }
    for child in as_list(spec.get("must_not")) {
        plan.must_not.push(to_filter(&child)?);
    }
    let should = as_list(spec.get("should"));
    if should.is_empty() {
        return Ok(());
    }
    let need = should_need(spec, !required.is_empty())?;
    if need == 0 {
        plan.scored_should = true;
        return Ok(());
    }
    if need > 1 {
        return unsupported("minimum_should_match > 1 over text clauses");
    }
    if should.iter().all(is_filter) {
        let filters = should.iter().map(to_filter).collect::<Res<Vec<_>>>()?;
        plan.must
            .push(json!({"bool": {"should": filters, "minimum_should_match": 1}}));
        return Ok(());
    }
    let mut leaves = Vec::new();
    for child in &should {
        match text_leaf(child)? {
            Some(leaf) => leaves.push(leaf),
            None => {
                return unsupported("a should group mixing text with filters or nested queries")
            }
        }
    }
    let kind_of = |l: &Leaf| match l {
        Leaf::Text(_) => 0,
        Leaf::Phrase(_) => 1,
        Leaf::Wildcard(_) => 2,
        Leaf::BoolPrefix(_) => 3,
    };
    if leaves.iter().any(|l| kind_of(l) != kind_of(&leaves[0])) {
        return unsupported("a should group mixing text, phrase, match_bool_prefix and wildcard");
    }
    match &leaves[0] {
        Leaf::Text(_) => {
            let texts = leaves
                .into_iter()
                .filter_map(|l| if let Leaf::Text(t) = l { Some(t) } else { None })
                .collect();
            let mut distinct = merge_text(texts)?;
            if distinct.len() == 1 {
                plan.required_text.push(distinct.remove(0));
            } else {
                plan.any_text.extend(distinct);
            }
        }
        Leaf::BoolPrefix(_) => {
            let maps: Vec<&Map<String, Value>> = leaves
                .iter()
                .map(|l| match l {
                    Leaf::BoolPrefix(p) => p,
                    _ => unreachable!(),
                })
                .collect();
            let key = |p: &Map<String, Value>| {
                (
                    p.get("query").cloned(),
                    p.get("operator").cloned(),
                    p.get("fuzziness").cloned(),
                    p.get("prefix_length").cloned(),
                    p.get("max_expansions").cloned(),
                    p.get("transpositions").cloned(),
                )
            };
            if maps.iter().any(|p| key(p) != key(maps[0])) {
                return unsupported("a should group of different match_bool_prefix clauses");
            }
            let mut chosen = maps[0].clone();
            let mut fields: Vec<String> = Vec::new();
            for p in &maps {
                match p.get("fields") {
                    Some(Value::Array(fs)) if !fs.is_empty() => {
                        fields.extend(fs.iter().map(py_str));
                    }
                    _ => {
                        let f = py_str(p.get("field").unwrap_or(&json!("")));
                        if !f.is_empty() {
                            fields.push(f);
                        }
                    }
                }
            }
            let fields = dedup(fields);
            if fields.len() > 1 {
                chosen.remove("field");
                chosen.insert("fields".into(), json!(fields));
            }
            set_once(&mut plan.match_bool_prefix, chosen, "match_bool_prefix")?;
        }
        first => {
            let maps: Vec<&Map<String, Value>> = leaves
                .iter()
                .map(|l| match l {
                    Leaf::Phrase(p) | Leaf::Wildcard(p) => p,
                    Leaf::Text(_) | Leaf::BoolPrefix(_) => unreachable!(),
                })
                .collect();
            let key = |p: &Map<String, Value>| {
                (
                    p.get("phrase").or_else(|| p.get("pattern")).cloned(),
                    p.get("slop").cloned().unwrap_or(json!(0)),
                    p.get("last_as_prefix").cloned().unwrap_or(json!(false)),
                    p.get("max_expansions").cloned(),
                )
            };
            let what = if matches!(first, Leaf::Phrase(_)) {
                "phrase"
            } else {
                "wildcard"
            };
            if maps.iter().any(|p| key(p) != key(maps[0])) {
                return unsupported(format!("a should group of different {what} clauses"));
            }
            let mut chosen = maps[0].clone();
            if what == "phrase" {
                let fields = dedup(maps.iter().map(|p| py_str(&p["field"])).collect());
                if fields.len() > 1 {
                    chosen.insert("fields".into(), json!(fields));
                }
                set_once(&mut plan.phrase, chosen, "phrase")?;
            } else {
                set_once(&mut plan.wildcard, chosen, "wildcard")?;
            }
        }
    }
    Ok(())
}

/// The plan's text clauses as one `(query_text, operator, fields)`. Clauses
/// on different fields are searched over the union of those fields.
pub fn resolve_text(plan: &Plan) -> Res<(String, Option<String>, Vec<String>)> {
    let required = merge_text(plan.required_text.clone())?;
    let any_of = merge_text(plan.any_text.clone())?;
    if !required.is_empty() && !any_of.is_empty() {
        return unsupported("text that must match combined with an OR group of text");
    }
    let words = |t: &Text| t.text.split_whitespace().count();
    let join = |ts: &[Text]| {
        ts.iter()
            .map(|t| t.text.as_str())
            .collect::<Vec<_>>()
            .join(" ")
    };
    let fields_of =
        |ts: &[Text]| merge_fields(&ts.iter().map(|t| t.fields.clone()).collect::<Vec<_>>());
    if !any_of.is_empty() {
        if any_of.iter().any(|t| t.operator == "and" && words(t) > 1) {
            return unsupported("an OR group of multi-word AND clauses");
        }
        return Ok((join(&any_of), Some("or".into()), fields_of(&any_of)?));
    }
    match required.len() {
        0 => Ok((String::new(), None, Vec::new())),
        1 => {
            let t = &required[0];
            Ok((t.text.clone(), Some(t.operator.clone()), t.fields.clone()))
        }
        _ => {
            if required.iter().any(|t| t.operator != "and" && words(t) > 1) {
                return unsupported("several required text clauses where one is a multi-word OR");
            }
            Ok((join(&required), Some("and".into()), fields_of(&required)?))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_negative_minimum_should_match_counts_clauses_that_may_miss() {
        let clause = json!({"bool": {
            "filter": [{"term": {"s": "a"}}],
            "should": [{"term": {"t": 1}}, {"term": {"t": 2}}, {"term": {"t": 3}}],
            "minimum_should_match": -1,
        }});
        let filter = to_filter(&clause).unwrap();
        assert_eq!(filter["bool"]["minimum_should_match"], json!(2));
        assert_eq!(filter["bool"]["should"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn cross_fields_and_is_not_a_per_field_filter() {
        let mm = |kind: &str| {
            text_leaf(&json!({"multi_match": {
                "query": "a b", "fields": ["t", "u"], "type": kind, "operator": "and",
            }}))
            .unwrap()
            .unwrap()
        };
        assert!(leaf_filter(&mm("cross_fields")).is_err());
        assert!(leaf_filter(&mm("best_fields")).is_ok());
    }

    #[test]
    fn term_refuses_case_insensitive_true() {
        let clause = json!({"term": {"status": {"value": "open", "case_insensitive": true}}});
        assert!(to_filter(&clause).is_err());
        let ok = json!({"term": {"status": {"value": "open", "case_insensitive": false}}});
        assert_eq!(to_filter(&ok).unwrap(), json!({"term": {"status": "open"}}));
    }

    /// Every token clause in a filter tree, depth first.
    fn token_clauses(v: &Value, out: &mut Vec<Value>) {
        match v {
            Value::Object(m) => {
                for (k, inner) in m {
                    if k == "contains_tokens" || k == "contains_token_sequence" {
                        out.push(inner.clone());
                    } else {
                        token_clauses(inner, out);
                    }
                }
            }
            Value::Array(a) => a.iter().for_each(|x| token_clauses(x, out)),
            _ => {}
        }
    }

    /// Grafana's search bar: a field clause next to a bare word. The bare
    /// word is `match` on `*` (every field), which `text_leaf` stores as
    /// field `""`; as a filter it became `contains_tokens` with field `""`,
    /// a 400 ("`contains_tokens` needs a non-empty `field`").
    #[test]
    fn bare_words_beside_field_clauses_filter_every_field() {
        for q in [
            "resource.service.name:celery AND upstream",
            "upstream AND resource.service.name:celery",
            "severity.text:ERROR \"upstream timeout\"",
            "level:error AND (timeout OR refused)",
            "-host:canary connection",
        ] {
            let tree =
                tree_filter(&json!({"query_string": {"query": q, "default_operator": "AND"}}))
                    .unwrap_or_else(|e| panic!("{q}: {e:?}"));
            let mut tokens = Vec::new();
            token_clauses(&tree, &mut tokens);
            for t in &tokens {
                assert_ne!(t["field"], json!(""), "{q}: {t}");
            }
            assert!(
                tokens.iter().any(|t| t["field"] == json!("_all")),
                "{q}: the bare word should filter every field: {tree}"
            );
        }
        // Each all-fields spelling, with or without a boost, as a filter.
        for field in ["*", "_all", "*^2"] {
            let leaf = text_leaf(&json!({"match": {field: "upstream"}}))
                .unwrap()
                .unwrap();
            assert_eq!(
                leaf_filter(&leaf).unwrap()["contains_tokens"]["field"],
                json!("_all"),
                "{field}"
            );
            let phrase = text_leaf(&json!({"match_phrase": {field: "upstream timeout"}}))
                .unwrap()
                .unwrap();
            assert_eq!(
                leaf_filter(&phrase).unwrap()["contains_token_sequence"]["field"],
                json!("_all"),
                "{field}"
            );
        }
        // Named fields are unchanged.
        let leaf = text_leaf(&json!({"match": {"body": "upstream"}}))
            .unwrap()
            .unwrap();
        assert_eq!(
            leaf_filter(&leaf).unwrap()["contains_tokens"]["field"],
            json!("body")
        );
    }

    #[test]
    fn multi_match_refuses_minimum_should_match() {
        let clause = json!({"multi_match": {
            "query": "alpha beta",
            "fields": ["title"],
            "minimum_should_match": 2,
        }});
        assert!(text_leaf(&clause).is_err());
    }

    #[test]
    fn type_ahead_match_bool_prefix_and_phrase_prefix_translate() {
        let xlat = |v: Value| crate::search::translate_search(v.as_object().unwrap(), &Map::new());
        let (req, _) = xlat(json!({
            "query": {
                "match_bool_prefix": {
                    "title": {
                        "query": "spicy ram",
                        "operator": "and",
                        "fuzziness": "AUTO",
                        "prefix_length": 1,
                        "max_expansions": 25,
                    }
                }
            }
        }))
        .unwrap();
        assert_eq!(
            req["match_bool_prefix"],
            json!({
                "query": "spicy ram",
                "field": "title",
                "operator": "and",
                "fuzziness": "AUTO",
                "prefix_length": 1,
                "max_expansions": 25,
            })
        );

        let (req, _) = xlat(json!({
            "query": {
                "match_phrase_prefix": {
                    "title": {
                        "query": "spicy tonk",
                        "slop": 2,
                        "max_expansions": 20,
                    }
                }
            }
        }))
        .unwrap();
        assert_eq!(
            req["match_phrase"],
            json!({
                "phrase": "spicy tonk",
                "field": "title",
                "slop": 2,
                "last_as_prefix": true,
                "max_expansions": 20,
            })
        );

        let (req, _) = xlat(json!({
            "query": {
                "multi_match": {
                    "query": "spicy ram",
                    "type": "bool_prefix",
                    "fields": ["title^3", "description"],
                    "max_expansions": 40,
                }
            }
        }))
        .unwrap();
        assert_eq!(
            req["match_bool_prefix"],
            json!({
                "query": "spicy ram",
                "fields": ["title^3", "description"],
                "operator": "or",
                "max_expansions": 40,
            })
        );

        let (req, _) = xlat(json!({
            "query": {
                "multi_match": {
                    "query": "spicy tonk",
                    "type": "phrase_prefix",
                    "fields": ["title^2", "body"],
                    "slop": 1,
                    "max_expansions": 30,
                }
            }
        }))
        .unwrap();
        assert_eq!(
            req["match_phrase"],
            json!({
                "phrase": "spicy tonk",
                "field": "title",
                "fields": ["title", "body"],
                "slop": 1,
                "last_as_prefix": true,
                "max_expansions": 30,
            })
        );

        assert!(xlat(json!({
            "query": {"match_bool_prefix": {"title": {"query": "a", "max_expansions": 0}}}
        }))
        .is_err());
        assert!(xlat(json!({
            "query": {"match_phrase_prefix": {"title": {"query": "a", "max_expansions": -1}}}
        }))
        .is_err());
    }
}
