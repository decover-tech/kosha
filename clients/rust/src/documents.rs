//! Ordinary-document encoding/decoding and normalized search results
//! (`clients/SDK.md`, pinned by `clients/conformance/sdk/*.json`).

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};

use crate::errors::{KoshaError, Result};
use crate::types::{
    Document, Field, FieldType, FIELD_TYPE_BOOLEAN, FIELD_TYPE_FLOAT, FIELD_TYPE_GEO_POINT,
    FIELD_TYPE_INTEGER, FIELD_TYPE_KEYWORD, FIELD_TYPE_VECTOR,
};

/// An ordinary document: a JSON object with a non-empty string or integer `"id"`
/// plus plain user field values (`clients/SDK.md`).
pub type Doc = Map<String, Value>;

/// Length below which a numeric list is inferred as a keyword JSON list rather than a vector.
pub const MIN_VECTOR_DIM: usize = 8;

/// Converts a `serde_json::Value` (must be a JSON object) into a [`Doc`].
pub fn doc_from_value(value: Value) -> Result<Doc> {
    match value {
        Value::Object(map) => Ok(map),
        other => Err(KoshaError::config(format!(
            "document must be a JSON object, got {other}"
        ))),
    }
}

/// Converts any `Serialize` value (e.g. a user struct) into a [`Doc`].
pub fn doc_from_serialize<T: Serialize>(value: &T) -> Result<Doc> {
    let v = serde_json::to_value(value)
        .map_err(|e| KoshaError::config(format!("serializing document: {e}")))?;
    doc_from_value(v)
}

/// Maps `{"status": "keyword"}` to typed [`FieldType`] values; unknown names return [`KoshaError::Config`].
pub fn normalize_types(types: &HashMap<String, String>) -> Result<HashMap<String, FieldType>> {
    let mut out = HashMap::with_capacity(types.len());
    for (name, kind) in types {
        let ft = FieldType::parse(kind)
            .ok_or_else(|| KoshaError::config(format!("field {name:?}: unknown type {kind:?}")))?;
        out.insert(name.clone(), ft);
    }
    Ok(out)
}

pub(crate) fn format_f64(name: &str, f: f64) -> Result<String> {
    if !f.is_finite() {
        return Err(KoshaError::config(format!(
            "field {name:?}: {f} is not a finite number"
        )));
    }
    if f == 0.0 {
        return Ok("0".to_string());
    }
    if f.fract() == 0.0 && f.abs() < 1e21 {
        Ok(format!("{f:.0}"))
    } else {
        Ok(f.to_string())
    }
}

pub(crate) fn format_number(name: &str, n: &Number) -> Result<String> {
    if let Some(i) = n.as_i64() {
        return Ok(i.to_string());
    }
    if let Some(u) = n.as_u64() {
        return Ok(u.to_string());
    }
    if let Some(f) = n.as_f64() {
        return format_f64(name, f);
    }
    Err(KoshaError::config(format!(
        "field {name:?}: {n} is not a finite number"
    )))
}

fn integer_text(v: &Value) -> Option<String> {
    let Value::Number(n) = v else {
        return None;
    };
    if let Some(i) = n.as_i64() {
        return Some(i.to_string());
    }
    if let Some(u) = n.as_u64() {
        return Some(u.to_string());
    }
    if let Some(f) = n.as_f64() {
        if f.is_finite() && f.fract() == 0.0 && f.abs() < 1e21 {
            return Some(if f == 0.0 {
                "0".to_string()
            } else {
                format!("{f:.0}")
            });
        }
    }
    None
}

fn extract_numbers(v: &Value) -> Option<Vec<&Number>> {
    let Value::Array(items) = v else {
        return None;
    };
    if items.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if let Value::Number(n) = item {
            out.push(n);
        } else {
            return None;
        }
    }
    Some(out)
}

fn vector_text(name: &str, nums: &[&Number]) -> Result<String> {
    let mut parts = Vec::with_capacity(nums.len());
    for n in nums {
        parts.push(format_number(name, n)?);
    }
    Ok(format!("[{}]", parts.join(",")))
}

fn json_text(name: &str, v: &Value) -> Result<String> {
    serde_json::to_string(v).map_err(|e| KoshaError::config(format!("field {name:?}: {e}")))
}

/// Extracts a document's `"id"` as a non-empty string, or returns [`KoshaError::Config`].
pub fn document_id(doc: &Doc) -> Result<String> {
    match doc.get("id") {
        Some(Value::String(s)) if !s.is_empty() => Ok(s.clone()),
        Some(v @ Value::Number(_)) => integer_text(v).ok_or_else(|| {
            KoshaError::config(format!(
                "every document needs a non-empty string or integer \"id\", got {v}"
            ))
        }),
        other => Err(KoshaError::config(format!(
            "every document needs a non-empty string or integer \"id\", got {other:?}"
        ))),
    }
}

/// Maps one ordinary value to a wire [`Field`].
pub fn encode_value(name: &str, v: &Value, declared: Option<FieldType>) -> Result<Field> {
    let (value, field_type) = match declared {
        Some(kind) => (encode_declared(name, v, kind)?, kind),
        None => encode_inferred(name, v)?,
    };
    Ok(Field {
        name: name.to_string(),
        field_type: field_type.as_str().to_string(),
        value,
    })
}

fn encode_inferred(name: &str, v: &Value) -> Result<(String, FieldType)> {
    match v {
        Value::Bool(b) => Ok((b.to_string(), FieldType::Boolean)),
        Value::Number(n) => Ok((format_number(name, n)?, FieldType::Float)),
        Value::String(s) => Ok((s.clone(), FieldType::Text)),
        Value::Object(_) => Ok((json_text(name, v)?, FieldType::Keyword)),
        Value::Array(_) => {
            if let Some(nums) = extract_numbers(v) {
                if nums.len() >= MIN_VECTOR_DIM {
                    return Ok((vector_text(name, &nums)?, FieldType::Vector));
                }
            }
            Ok((json_text(name, v)?, FieldType::Keyword))
        }
        Value::Null => Err(KoshaError::config(format!(
            "field {name:?}: null value cannot be encoded"
        ))),
    }
}

fn encode_declared(name: &str, v: &Value, kind: FieldType) -> Result<String> {
    match kind {
        FieldType::Text => {
            if let Value::String(s) = v {
                return Ok(s.clone());
            }
        }
        FieldType::Keyword => match v {
            Value::String(s) => return Ok(s.clone()),
            Value::Object(_) | Value::Array(_) => return json_text(name, v),
            _ => {}
        },
        FieldType::Integer => {
            if let Some(t) = integer_text(v) {
                return Ok(t);
            }
        }
        FieldType::Float => {
            if let Value::Number(n) = v {
                return format_number(name, n);
            }
        }
        FieldType::Boolean => {
            if let Value::Bool(b) = v {
                return Ok(b.to_string());
            }
        }
        FieldType::Date => {
            if let Value::String(s) = v {
                if !s.is_empty() {
                    return Ok(s.clone());
                }
            }
        }
        FieldType::Vector => {
            if let Some(nums) = extract_numbers(v) {
                return vector_text(name, &nums);
            }
            if let Value::Array(outer) = v {
                if !outer.is_empty() {
                    let mut parts = Vec::with_capacity(outer.len());
                    let mut ok = true;
                    for item in outer {
                        if let Some(nums) = extract_numbers(item) {
                            parts.push(vector_text(name, &nums)?);
                        } else {
                            ok = false;
                            break;
                        }
                    }
                    if ok {
                        return Ok(format!("[{}]", parts.join(",")));
                    }
                }
            }
        }
        FieldType::GeoPoint => match v {
            Value::String(s) if !s.is_empty() => return Ok(s.clone()),
            Value::Object(map) => {
                if let (Some(Value::Number(lat)), Some(Value::Number(lon))) =
                    (map.get("lat"), map.get("lon"))
                {
                    let mut clean = Map::new();
                    clean.insert("lat".to_string(), Value::Number(lat.clone()));
                    clean.insert("lon".to_string(), Value::Number(lon.clone()));
                    return json_text(name, &Value::Object(clean));
                }
            }
            Value::Array(_) => {
                if let Some(nums) = extract_numbers(v) {
                    if nums.len() == 2 {
                        return json_text(name, v);
                    }
                }
            }
            _ => {}
        },
    }
    Err(KoshaError::config(format!(
        "field {name:?} is declared {kind} but the value is {v}"
    )))
}

/// Maps an ordinary document to a wire [`Document`].
/// `null` values are omitted on full writes (`partial = false`) and rejected on
/// partial writes (`partial = true`, i.e. `update`).
pub fn encode_document(
    doc: &Doc,
    types: &HashMap<String, FieldType>,
    partial: bool,
) -> Result<Document> {
    let id = document_id(doc)?;
    let mut names: Vec<&String> = doc.keys().collect();
    names.sort();

    let mut fields = Vec::with_capacity(doc.len());
    for name in names {
        if name == "id" {
            continue;
        }
        if name.is_empty() {
            return Err(KoshaError::config("field names must be non-empty strings"));
        }
        let val = &doc[name];
        if val.is_null() {
            if partial {
                return Err(KoshaError::config(format!(
                    "document {id:?}: update cannot remove field {name:?}; upsert the whole document instead"
                )));
            }
            continue;
        }
        let field = encode_value(name, val, types.get(name).copied())?;
        fields.push(field);
    }

    // Write id as a Keyword field so filters, delete(ids), and get can select it.
    fields.push(Field {
        name: "id".to_string(),
        field_type: FIELD_TYPE_KEYWORD.to_string(),
        value: id.clone(),
    });

    Ok(Document { id, fields })
}

/// Maps a wire field value string back to an ordinary JSON [`Value`].
pub fn decode_value(value: &str, kind: &str) -> Value {
    match kind {
        FIELD_TYPE_INTEGER | FIELD_TYPE_FLOAT => {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                if let Ok(i) = trimmed.parse::<i64>() {
                    return Value::Number(i.into());
                }
                if let Ok(f) = trimmed.parse::<f64>() {
                    if f.is_finite() {
                        if f.fract() == 0.0 && f.abs() <= ((1i64 << 53) as f64) {
                            return Value::Number((f as i64).into());
                        }
                        if let Some(n) = Number::from_f64(f) {
                            return Value::Number(n);
                        }
                    }
                }
            }
            Value::String(value.to_string())
        }
        FIELD_TYPE_BOOLEAN => Value::Bool(value == "true"),
        FIELD_TYPE_VECTOR | FIELD_TYPE_KEYWORD | FIELD_TYPE_GEO_POINT => {
            let trimmed = value.trim();
            if trimmed.starts_with('[') || trimmed.starts_with('{') {
                if let Ok(parsed) = serde_json::from_str::<Value>(trimmed) {
                    return parsed;
                }
            }
            Value::String(value.to_string())
        }
        _ => Value::String(value.to_string()),
    }
}

/// Maps wire fields back to an ordinary [`Doc`] carrying `"id"`.
pub fn decode_fields(id: &str, fields: &[Field]) -> Doc {
    let mut out = Doc::new();
    out.insert("id".to_string(), Value::String(id.to_string()));
    for f in fields {
        if f.name.is_empty() || f.name == "id" {
            continue;
        }
        out.insert(f.name.clone(), decode_value(&f.value, &f.field_type));
    }
    out
}

/// One normalized search hit (`clients/SDK.md`): user fields live in `document`,
/// scores and metadata stay separate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SearchHit {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score: Option<f64>,
    pub document: Doc,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub highlight: Option<BTreeMap<String, Vec<String>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank_details: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fused_score: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerank_score: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<Vec<Value>>,
}

/// Correctness and degradation signals surfaced by a search request.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SearchDiagnostics {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consistency_fallback: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exhaustive_search_count: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub knn_degraded_segments: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub knn_filtered_candidates: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub knn_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix_expansions_truncated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerank_degraded: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerank_degraded_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timings: Option<Value>,
}

/// Normalized search response (`clients/SDK.md`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SearchResult {
    pub hits: Vec<SearchHit>,
    pub total: i64,
    /// `false` when `total` is a lower bound (the server stopped counting at its cap).
    pub total_exact: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aggregations: Option<BTreeMap<String, Value>>,
    pub diagnostics: SearchDiagnostics,
}

#[derive(Deserialize)]
pub(crate) struct WireHit {
    #[serde(default)]
    pub doc_id: String,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub fields: Vec<Field>,
    #[serde(default)]
    pub highlight: Option<BTreeMap<String, Vec<String>>>,
    #[serde(default)]
    pub rank_details: Option<Value>,
    #[serde(default)]
    pub fused_score: Option<f64>,
    #[serde(default)]
    pub rerank_score: Option<f64>,
    #[serde(default)]
    pub sort: Option<Vec<Value>>,
}

#[derive(Deserialize)]
struct WireSearch {
    #[serde(default)]
    results: Vec<WireHit>,
    #[serde(default)]
    total_hits: Option<i64>,
    #[serde(default)]
    total_hits_relation: String,
    #[serde(default)]
    aggregations: Option<BTreeMap<String, Value>>,
    #[serde(flatten)]
    diagnostics: SearchDiagnostics,
}

pub(crate) fn decode_wire_hit(h: WireHit) -> SearchHit {
    SearchHit {
        document: decode_fields(&h.doc_id, &h.fields),
        id: h.doc_id,
        score: h.score,
        highlight: h.highlight,
        rank_details: h.rank_details,
        fused_score: h.fused_score,
        rerank_score: h.rerank_score,
        sort: h.sort,
    }
}

/// Normalizes a raw `/v1` search response JSON payload into a [`SearchResult`].
pub fn decode_search(raw: &[u8]) -> Result<SearchResult> {
    let w: WireSearch = serde_json::from_slice(raw)
        .map_err(|e| KoshaError::config(format!("decoding search response: {e}")))?;
    let hits: Vec<SearchHit> = w.results.into_iter().map(decode_wire_hit).collect();
    let total = w.total_hits.unwrap_or(hits.len() as i64);
    Ok(SearchResult {
        hits,
        total,
        total_exact: w.total_hits_relation != "gte",
        aggregations: w.aggregations,
        diagnostics: w.diagnostics,
    })
}
