//! Schema inference, Arrow/JSON → Kosha field conversion, and mapping rules.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use arrow_schema::{DataType, Schema as ArrowSchema};
use kosha_core::{Field, FieldSchema, FieldType, NamespaceSchema};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::connector::{FieldMappingInfo, MigrateError};

/// Default minimum list length for auto-detecting a numeric array as a Vector
/// when not explicitly declared in `--vector-fields` or a schema. Mirrors
/// `KoshaClient._MIN_VECTOR_DIM`.
pub const DEFAULT_MIN_VECTOR_DIM: usize = 8;

/// User-supplied field mapping & schema overrides shared across all file and
/// database connectors.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FieldMappingConfig {
    /// Column / JSON key to use as the Kosha document ID (default: `"id"`).
    pub id_column: Option<String>,
    /// Columns forced to `FieldType::Keyword` instead of `FieldType::Text`.
    #[serde(default)]
    pub keyword_fields: BTreeSet<String>,
    /// Columns forced to `FieldType::Vector` (optional metric name stored as value).
    #[serde(default)]
    pub vector_fields: BTreeMap<String, Option<String>>,
    /// Source column name -> target Kosha field name renames.
    #[serde(default)]
    pub rename: BTreeMap<String, String>,
    /// If non-empty, only include these source column names (in addition to `id_column`).
    #[serde(default)]
    pub include: BTreeSet<String>,
    /// Source column names to drop.
    #[serde(default)]
    pub exclude: BTreeSet<String>,
    /// Optional explicit Kosha `NamespaceSchema` overriding inferred types.
    #[serde(default)]
    pub explicit_schema: Option<NamespaceSchema>,
    /// Minimum numeric array length to treat as a vector during JSON inference.
    #[serde(default = "default_min_vector_dim")]
    pub min_vector_dim: usize,
}

fn default_min_vector_dim() -> usize {
    DEFAULT_MIN_VECTOR_DIM
}

impl FieldMappingConfig {
    pub fn id_col(&self) -> &str {
        self.id_column.as_deref().unwrap_or("id")
    }

    /// Whether a source column should be kept as a document field (not the ID
    /// column and passing include/exclude filters).
    pub fn should_include(&self, source_name: &str) -> bool {
        if source_name == self.id_col() {
            return false;
        }
        if self.exclude.contains(source_name) {
            return false;
        }
        if !self.include.is_empty() && !self.include.contains(source_name) {
            return false;
        }
        true
    }

    pub fn target_name<'a>(&'a self, source_name: &'a str) -> &'a str {
        self.rename
            .get(source_name)
            .map(String::as_str)
            .unwrap_or(source_name)
    }

    /// Look up an explicitly configured `FieldType` from `--keyword-fields`,
    /// `--vector-fields`, or `--schema`.
    pub fn explicit_type(&self, source_name: &str, target_name: &str) -> Option<FieldType> {
        if self.vector_fields.contains_key(source_name)
            || self.vector_fields.contains_key(target_name)
        {
            return Some(FieldType::Vector);
        }
        if self.keyword_fields.contains(source_name) || self.keyword_fields.contains(target_name) {
            return Some(FieldType::Keyword);
        }
        if let Some(schema) = &self.explicit_schema {
            if let Some(fs) = schema.fields.get(target_name) {
                if let Some(ft) = fs.field_type.as_ref().and_then(parse_schema_field_type) {
                    return Some(ft);
                }
            }
        }
        None
    }

    /// Load an explicit `NamespaceSchema` from a JSON file on disk.
    pub fn load_schema_file(path: &Path) -> Result<NamespaceSchema, MigrateError> {
        let raw = std::fs::read_to_string(path).map_err(|e| {
            MigrateError::Config(format!("failed to read schema {}: {e}", path.display()))
        })?;
        // Accept either raw NamespaceSchema JSON or `{"schema": {...}}` wrapper.
        let val: Value = serde_json::from_str(&raw).map_err(|e| {
            MigrateError::Config(format!("invalid JSON in schema {}: {e}", path.display()))
        })?;
        let schema_val = val.get("schema").cloned().unwrap_or(val);
        serde_json::from_value(schema_val).map_err(|e| {
            MigrateError::Config(format!(
                "invalid NamespaceSchema in {}: {e}",
                path.display()
            ))
        })
    }
}

/// Convert a Kosha `FieldType` to the proto-wire `FIELD_TYPE_*` string expected
/// by `POST /v1/namespaces` and `PUT /v1/namespaces/{ns}/schema`.
pub fn field_type_to_proto_str(ft: FieldType) -> &'static str {
    match ft {
        FieldType::Text => "FIELD_TYPE_TEXT",
        FieldType::Keyword => "FIELD_TYPE_KEYWORD",
        FieldType::Integer => "FIELD_TYPE_INTEGER",
        FieldType::Float => "FIELD_TYPE_FLOAT",
        FieldType::Date => "FIELD_TYPE_DATE",
        FieldType::Boolean => "FIELD_TYPE_BOOLEAN",
        FieldType::Vector => "FIELD_TYPE_VECTOR",
        FieldType::GeoPoint => "FIELD_TYPE_GEO_POINT",
        FieldType::SparseVector => "FIELD_TYPE_SPARSE_VECTOR",
        FieldType::Uuid => "FIELD_TYPE_UUID",
        FieldType::Uint => "FIELD_TYPE_UINT",
        FieldType::Bytes => "FIELD_TYPE_BYTES",
    }
}

/// Parse a `FieldSchema.field_type` JSON value (`"FIELD_TYPE_KEYWORD"`,
/// `"Keyword"`, `"keyword"`, etc.) into a `FieldType`.
pub fn parse_schema_field_type(v: &Value) -> Option<FieldType> {
    let s = v.as_str()?.trim();
    match s.to_ascii_uppercase().as_str() {
        "FIELD_TYPE_TEXT" | "TEXT" => Some(FieldType::Text),
        "FIELD_TYPE_KEYWORD" | "KEYWORD" => Some(FieldType::Keyword),
        "FIELD_TYPE_INTEGER" | "INTEGER" | "INT" => Some(FieldType::Integer),
        "FIELD_TYPE_FLOAT" | "FLOAT" | "DOUBLE" => Some(FieldType::Float),
        "FIELD_TYPE_DATE" | "DATE" | "TIMESTAMP" => Some(FieldType::Date),
        "FIELD_TYPE_BOOLEAN" | "BOOLEAN" | "BOOL" => Some(FieldType::Boolean),
        "FIELD_TYPE_VECTOR" | "VECTOR" => Some(FieldType::Vector),
        "FIELD_TYPE_GEO_POINT" | "GEOPOINT" | "GEO_POINT" => Some(FieldType::GeoPoint),
        "FIELD_TYPE_SPARSE_VECTOR" | "SPARSEVECTOR" | "SPARSE_VECTOR" => {
            Some(FieldType::SparseVector)
        }
        "FIELD_TYPE_UUID" | "UUID" => Some(FieldType::Uuid),
        "FIELD_TYPE_UINT" | "UINT" => Some(FieldType::Uint),
        "FIELD_TYPE_BYTES" | "BYTES" => Some(FieldType::Bytes),
        _ => None,
    }
}

/// Build a `FieldSchema` entry for a `FieldType`.
pub fn field_schema_for(ft: FieldType) -> FieldSchema {
    FieldSchema {
        field_type: Some(Value::String(field_type_to_proto_str(ft).to_string())),
        ..Default::default()
    }
}

/// Infer Kosha `FieldMappingInfo` and `NamespaceSchema` from an Arrow schema.
pub fn infer_from_arrow_schema(
    arrow_schema: &ArrowSchema,
    mapping: &FieldMappingConfig,
) -> (Vec<FieldMappingInfo>, NamespaceSchema, Vec<String>) {
    let mut fields_info = Vec::new();
    let mut schema = mapping.explicit_schema.clone().unwrap_or_default();
    let mut warnings = Vec::new();

    if arrow_schema.index_of(mapping.id_col()).is_err() {
        warnings.push(format!(
            "ID column {:?} not found in Arrow schema; synthetic partition-offset IDs will be generated",
            mapping.id_col()
        ));
    }

    for field in arrow_schema.fields() {
        let src_name = field.name();
        if !mapping.should_include(src_name) {
            continue;
        }
        let target_name = mapping.target_name(src_name).to_string();
        let (inferred_type, vector_dim, note) = arrow_type_to_kosha(field.data_type());
        let kosha_type = mapping
            .explicit_type(src_name, &target_name)
            .unwrap_or(inferred_type);

        if let Some(n) = &note {
            warnings.push(format!("field {src_name:?}: {n}"));
        }

        if let Some(dim) = vector_dim {
            if kosha_type == FieldType::Vector {
                schema.vector_dims.insert(target_name.clone(), dim as u32);
            }
        }
        schema
            .fields
            .entry(target_name.clone())
            .or_insert_with(|| field_schema_for(kosha_type));

        fields_info.push(FieldMappingInfo {
            source_name: src_name.clone(),
            target_name,
            source_type: format!("{:?}", field.data_type()),
            kosha_type,
            vector_dim: (kosha_type == FieldType::Vector)
                .then_some(vector_dim)
                .flatten(),
            note,
        });
    }

    (fields_info, schema, warnings)
}

/// Map an Arrow `DataType` to its default Kosha `FieldType`, optional fixed
/// vector dimension, and optional compatibility note.
pub fn arrow_type_to_kosha(dt: &DataType) -> (FieldType, Option<usize>, Option<String>) {
    match dt {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => (FieldType::Text, None, None),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => (FieldType::Integer, None, None),
        DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => (FieldType::Float, None, None),
        DataType::Boolean => (FieldType::Boolean, None, None),
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, _) => {
            (FieldType::Date, None, None)
        }
        DataType::FixedSizeList(inner, len) => match inner.data_type() {
            DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                (FieldType::Vector, Some(*len as usize), None)
            }
            _ => (
                FieldType::Keyword,
                None,
                Some(format!(
                    "FixedSizeList<{:?}> mapped to multi-valued Keyword",
                    inner.data_type()
                )),
            ),
        },
        DataType::List(inner) | DataType::LargeList(inner) => match inner.data_type() {
            DataType::Float16 | DataType::Float32 | DataType::Float64 => (
                FieldType::Vector,
                None,
                Some(
                    "variable-length float list mapped to Vector (ensure uniform dimensions)"
                        .into(),
                ),
            ),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                (FieldType::Keyword, None, None)
            }
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64 => (FieldType::Integer, None, None),
            DataType::Boolean => (FieldType::Boolean, None, None),
            _ => (
                FieldType::Keyword,
                None,
                Some(format!(
                    "List<{:?}> serialized as JSON Keyword",
                    inner.data_type()
                )),
            ),
        },
        DataType::Dictionary(_, value_type) => arrow_type_to_kosha(value_type),
        DataType::Struct(_) => (
            FieldType::Keyword,
            None,
            Some("Struct column serialized as JSON Keyword (or flatten in source)".into()),
        ),
        other => (
            FieldType::Keyword,
            None,
            Some(format!("Arrow type {other:?} mapped to Keyword string")),
        ),
    }
}

/// Infer a `FieldType` from a single JSON value (for JSONL schema inference).
pub fn infer_json_value_type(
    val: &Value,
    min_vector_dim: usize,
) -> Option<(FieldType, Option<usize>)> {
    match val {
        Value::Null => None,
        Value::Bool(_) => Some((FieldType::Boolean, None)),
        Value::Number(n) if n.is_i64() || n.is_u64() => Some((FieldType::Integer, None)),
        Value::Number(_) => Some((FieldType::Float, None)),
        Value::String(s) => {
            if looks_like_iso8601(s) {
                Some((FieldType::Date, None))
            } else {
                Some((FieldType::Text, None))
            }
        }
        Value::Array(arr) => {
            if arr.is_empty() {
                return None;
            }
            if arr.len() >= min_vector_dim && arr.iter().all(|v| v.is_number()) {
                return Some((FieldType::Vector, Some(arr.len())));
            }
            // Homogeneous scalar array -> multi-valued field of element type
            if arr.iter().all(|v| v.is_string()) {
                return Some((FieldType::Keyword, None));
            }
            if arr.iter().all(|v| v.is_i64() || v.is_u64()) {
                return Some((FieldType::Integer, None));
            }
            if arr.iter().all(|v| v.is_number()) {
                return Some((FieldType::Float, None));
            }
            if arr.iter().all(|v| v.is_boolean()) {
                return Some((FieldType::Boolean, None));
            }
            Some((FieldType::Keyword, None))
        }
        Value::Object(_) => Some((FieldType::Keyword, None)),
    }
}

/// Convert a JSON value into one or more Kosha `Field`s according to the target
/// `FieldType`. Null values produce zero fields.
pub fn json_value_to_fields(
    name: &str,
    val: &Value,
    target_type: FieldType,
) -> Result<Vec<Field>, String> {
    match val {
        Value::Null => Ok(Vec::new()),
        Value::Array(arr) if target_type == FieldType::Vector => {
            let mut floats = Vec::with_capacity(arr.len());
            for elem in arr {
                let f = elem
                    .as_f64()
                    .ok_or_else(|| format!("vector field {name:?} contains non-numeric element"))?;
                if !f.is_finite() {
                    return Err(format!("vector field {name:?} contains non-finite float"));
                }
                floats.push(f as f32);
            }
            Ok(vec![Field::vector(name, floats)])
        }
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for elem in arr {
                if elem.is_null() {
                    continue;
                }
                out.extend(json_value_to_fields(name, elem, target_type)?);
            }
            Ok(out)
        }
        other => {
            let field = match target_type {
                FieldType::Text => Field::text(name, value_as_string(other)),
                FieldType::Keyword => Field::keyword(name, value_as_string(other)),
                FieldType::Integer => {
                    let i = value_as_i64(other)
                        .ok_or_else(|| format!("field {name:?}: expected integer, got {other}"))?;
                    Field::integer(name, i)
                }
                FieldType::Float => {
                    let f = value_as_f64(other)
                        .ok_or_else(|| format!("field {name:?}: expected float, got {other}"))?;
                    Field::float_val(name, f)
                }
                FieldType::Boolean => {
                    let b = value_as_bool(other)
                        .ok_or_else(|| format!("field {name:?}: expected boolean, got {other}"))?;
                    Field::boolean(name, b)
                }
                FieldType::Date => Field::date_val(name, value_as_string(other)),
                FieldType::Vector => {
                    if let Value::String(s) = other {
                        let parsed: Vec<f32> = serde_json::from_str(s).map_err(|e| {
                            format!("vector field {name:?}: invalid JSON array: {e}")
                        })?;
                        Field::vector(name, parsed)
                    } else {
                        return Err(format!("vector field {name:?}: expected float array"));
                    }
                }
                FieldType::GeoPoint => {
                    if let Some((lat, lon)) = parse_geo_point(other) {
                        Field::geo_point(name, lat, lon)
                    } else {
                        return Err(format!("geo_point field {name:?}: invalid value {other}"));
                    }
                }
                FieldType::SparseVector => Field {
                    name: name.to_string(),
                    field_type: FieldType::SparseVector,
                    value: value_as_string(other),
                },
                // Validated and normalized by the server on write (#825).
                FieldType::Uuid | FieldType::Uint | FieldType::Bytes => Field {
                    name: name.to_string(),
                    field_type: target_type,
                    value: value_as_string(other),
                },
            };
            Ok(vec![field])
        }
    }
}

fn value_as_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}

fn value_as_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n
            .as_i64()
            .or_else(|| n.as_u64().and_then(|u| i64::try_from(u).ok())),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }
}

fn value_as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn value_as_bool(v: &Value) -> Option<bool> {
    match v {
        Value::Bool(b) => Some(*b),
        Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        },
        _ => None,
    }
}

fn parse_geo_point(v: &Value) -> Option<(f64, f64)> {
    match v {
        Value::Object(map) => {
            let lat = map.get("lat")?.as_f64()?;
            let lon = map.get("lon").or_else(|| map.get("lng"))?.as_f64()?;
            Some((lat, lon))
        }
        Value::String(s) => {
            let (lat, lon) = s.split_once(',')?;
            Some((lat.trim().parse().ok()?, lon.trim().parse().ok()?))
        }
        _ => None,
    }
}

/// Lightweight check for ISO-8601 date/timestamp strings like
/// `2026-12-09T10:20:30Z` or `2026-12-09`.
pub fn looks_like_iso8601(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 10 {
        return false;
    }
    let date_ok = b[0..4].iter().all(u8::is_ascii_digit)
        && b[4] == b'-'
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[7] == b'-'
        && b[8..10].iter().all(u8::is_ascii_digit);
    if !date_ok {
        return false;
    }
    b.len() == 10 || b[10] == b'T' || b[10] == b' '
}
