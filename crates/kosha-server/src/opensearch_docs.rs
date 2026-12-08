//! OpenSearch-shaped document APIs (#722): `_doc`, `_create`, `_update`,
//! `_mget`, `_bulk` and `_refresh`, run as the native `/v1` writes
//! (`documents`, `update`, `delete`, `flush`) and searches. Documents are
//! encoded as the Python client encodes them, so either can read what the
//! other wrote.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{json, Map, Value};

use crate::opensearch_routes::{bad_request, body_json, error_json, native, search_with, OsError};
use crate::AppState;

/// Below this length a numeric list is a tuple (`Keyword`), not an
/// embedding, as in the Python client.
const MIN_VECTOR_DIM: usize = 8;

/// Ids per lookup search in `_mget`.
const MGET_BATCH: usize = 500;

type Done = Result<(u16, Value), OsError>;

fn is_vector(v: &Value) -> bool {
    v.as_array()
        .is_some_and(|a| a.len() >= MIN_VECTOR_DIM && a.iter().all(Value::is_number))
}

fn is_token_bag(items: &[Value]) -> bool {
    !items.is_empty()
        && items.iter().all(is_vector)
        && items
            .iter()
            .map(|t| t.as_array().map_or(0, Vec::len))
            .collect::<HashSet<_>>()
            .len()
            == 1
}

/// Maximum character length of a string mapped to `Keyword` under
/// `DynamicMappingMode::Log` (#704). Longer strings map to `Text`.
const LOG_KEYWORD_MAX_CHARS: usize = 256;

/// Fast check for ISO-8601 / RFC 3339 timestamp strings (`YYYY-MM-DDTHH:MM:SS...`).
fn is_iso8601_timestamp(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 19 {
        return false;
    }
    b[0].is_ascii_digit()
        && b[1].is_ascii_digit()
        && b[2].is_ascii_digit()
        && b[3].is_ascii_digit()
        && b[4] == b'-'
        && b[5].is_ascii_digit()
        && b[6].is_ascii_digit()
        && b[7] == b'-'
        && b[8].is_ascii_digit()
        && b[9].is_ascii_digit()
        && matches!(b[10], b'T' | b't' | b' ')
        && b[11].is_ascii_digit()
        && b[12].is_ascii_digit()
        && b[13] == b':'
        && b[14].is_ascii_digit()
        && b[15].is_ascii_digit()
        && b[16] == b':'
        && b[17].is_ascii_digit()
        && b[18].is_ascii_digit()
}

/// Kosha `FieldType` wire name declared on `schema` for `name`, if any.
fn schema_field_type(schema: &kosha_core::NamespaceSchema, name: &str) -> Option<&'static str> {
    let raw = schema.fields.get(name)?.field_type.as_ref()?;
    match raw {
        Value::Number(n) => match n.as_i64()? {
            1 => Some("Text"),
            2 => Some("Keyword"),
            3 => Some("Integer"),
            4 => Some("Float"),
            5 => Some("Date"),
            6 => Some("Boolean"),
            7 => Some("Vector"),
            8 => Some("GeoPoint"),
            _ => None,
        },
        Value::String(s) => {
            let norm = s.trim().to_uppercase();
            let norm = norm.strip_prefix("FIELD_TYPE_").unwrap_or(&norm);
            match norm {
                "TEXT" => Some("Text"),
                "KEYWORD" => Some("Keyword"),
                "INTEGER" => Some("Integer"),
                "FLOAT" => Some("Float"),
                "DATE" => Some("Date"),
                "BOOLEAN" => Some("Boolean"),
                "VECTOR" => Some("Vector"),
                "GEO_POINT" | "GEOPOINT" => Some("GeoPoint"),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Kosha fields for an OpenSearch `_source`, typed as the Python client's
/// `_source_to_fields` types them when `schema` uses default dynamic mapping,
/// or with log-optimized keyword/date/integer typing under
/// `DynamicMappingMode::Log` / `LogTextAndKeyword` (#704).
#[cfg(test)]
pub(crate) fn source_to_fields(source: &Map<String, Value>) -> Vec<Value> {
    source_to_fields_for_schema(source, None)
}

fn field_type_from_name(name: &str) -> kosha_core::FieldType {
    match name {
        "Keyword" => kosha_core::FieldType::Keyword,
        "Integer" => kosha_core::FieldType::Integer,
        "Float" => kosha_core::FieldType::Float,
        "Date" => kosha_core::FieldType::Date,
        "Boolean" => kosha_core::FieldType::Boolean,
        "Vector" => kosha_core::FieldType::Vector,
        "GeoPoint" => kosha_core::FieldType::GeoPoint,
        _ => kosha_core::FieldType::Text,
    }
}

/// Convert an OpenSearch `_source` map directly into typed `kosha_core::Field`s
/// without allocating intermediate `serde_json::Value` field objects or
/// re-serializing JSON on `_bulk` writes (#701/#703).
pub(crate) fn source_to_kosha_fields(
    source: &Map<String, Value>,
    schema: Option<&kosha_core::NamespaceSchema>,
) -> Vec<kosha_core::Field> {
    use kosha_core::{DynamicMappingMode, Field, FieldType};
    let mode = schema.and_then(|s| s.dynamic_mapping).unwrap_or_default();
    let has_declared = source.keys().any(|k| k.starts_with("__type__"));
    let mut out = Vec::with_capacity(source.len());
    for (name, value) in source {
        if name.starts_with("__type__") {
            continue;
        }
        let declared = if has_declared {
            source
                .get(&format!("__type__{name}"))
                .and_then(Value::as_str)
        } else {
            None
        };
        let schema_type = schema.and_then(|s| schema_field_type(s, name));
        let (field_type, text) = match value {
            Value::Null => continue,
            Value::String(s) => {
                let kind = declared
                    .filter(|t| matches!(*t, "Text" | "Keyword" | "Date"))
                    .or_else(|| {
                        schema_type
                            .filter(|t| matches!(*t, "Text" | "Keyword" | "Date" | "GeoPoint"))
                    })
                    .map(field_type_from_name)
                    .unwrap_or_else(|| match mode {
                        DynamicMappingMode::Default => FieldType::Text,
                        DynamicMappingMode::Log => {
                            if is_iso8601_timestamp(s) {
                                FieldType::Date
                            } else if s.chars().count() <= LOG_KEYWORD_MAX_CHARS {
                                FieldType::Keyword
                            } else {
                                FieldType::Text
                            }
                        }
                        DynamicMappingMode::LogTextAndKeyword => {
                            if is_iso8601_timestamp(s) {
                                FieldType::Date
                            } else {
                                FieldType::Text
                            }
                        }
                    });
                (kind, s.clone())
            }
            Value::Bool(b) => (FieldType::Boolean, b.to_string()),
            Value::Number(n) => {
                let kind = schema_type
                    .filter(|t| matches!(*t, "Integer" | "Float"))
                    .map(field_type_from_name)
                    .unwrap_or_else(|| match mode {
                        DynamicMappingMode::Default => FieldType::Float,
                        DynamicMappingMode::Log | DynamicMappingMode::LogTextAndKeyword => {
                            if n.is_i64() {
                                FieldType::Integer
                            } else {
                                FieldType::Float
                            }
                        }
                    });
                (kind, n.to_string())
            }
            Value::Array(_) if is_vector(value) => (FieldType::Vector, value.to_string()),
            Value::Array(items) if is_token_bag(items) => (
                if declared == Some("Keyword") {
                    FieldType::Keyword
                } else {
                    FieldType::Vector
                },
                value.to_string(),
            ),
            Value::Array(_) | Value::Object(_) => (FieldType::Keyword, value.to_string()),
        };
        out.push(Field {
            name: name.clone(),
            field_type,
            value: text,
        });
    }
    out
}

#[cfg(test)]
pub(crate) fn source_to_fields_for_schema(
    source: &Map<String, Value>,
    schema: Option<&kosha_core::NamespaceSchema>,
) -> Vec<Value> {
    source_to_kosha_fields(source, schema)
        .into_iter()
        .map(|f| json!({"name": f.name, "field_type": f.field_type, "value": f.value}))
        .collect()
}

/// A 20-character id, as OpenSearch generates for `POST {index}/_doc`.
pub(crate) fn new_id() -> String {
    use base64::Engine;
    let mut bytes = [0u8; 15];
    aws_lc_rs::rand::fill(&mut bytes).expect("system randomness");
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

pub(crate) fn wants_refresh(params: &Map<String, Value>) -> bool {
    match params.get("refresh") {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => matches!(s.as_str(), "" | "true" | "wait_for"),
        _ => false,
    }
}

/// GET and `_mget` read unflushed writes unless `realtime=false`; a
/// `refresh` makes them visible either way.
fn realtime(params: &Map<String, Value>) -> bool {
    let off = match params.get("realtime") {
        Some(Value::Bool(b)) => !*b,
        Some(Value::String(s)) => s == "false",
        _ => false,
    };
    !off || wants_refresh(params)
}

fn flush(index: &str, tenant: &str, state: &AppState) -> Result<(), OsError> {
    match native(&crate::handle_flush_with_ns(index, tenant, b"{}", state)) {
        Err(e) if e.status != 404 => Err(e),
        _ => Ok(()),
    }
}

/// `{index}/_refresh` flushes the index; `/_refresh` answers without
/// flushing anything (a search already sees unflushed documents under the
/// default `strong` consistency).
pub(crate) fn refresh(index: &str, tenant: &str, state: &AppState) -> Done {
    if !index.is_empty() {
        flush(index, tenant, state)?;
    }
    Ok((
        200,
        json!({"_shards": {"total": 1, "successful": 1, "failed": 0}}),
    ))
}

/// Whether the request may act on `index`, named in a `_bulk` or `_mget`
/// item rather than the path (which `authz` already checked).
pub(crate) fn check_index(index: &str, tenant: &str, state: &AppState) -> Result<(), OsError> {
    if index.is_empty() {
        return Err(OsError {
            status: 400,
            kind: "action_request_validation_exception",
            reason: "Validation Failed: 1: index is missing;".into(),
        });
    }
    if !crate::addressable_namespace(state, tenant, index) {
        return Err(OsError {
            status: 400,
            kind: "invalid_index_name_exception",
            reason: format!("Invalid index name [{index}]"),
        });
    }
    if !crate::authz::may_see_namespace(index) {
        return Err(OsError {
            status: 403,
            kind: "security_exception",
            reason: format!("this API key is not allowed to access namespace '{index}'"),
        });
    }
    Ok(())
}

fn write_result(index: &str, id: &str, result: &str) -> Value {
    json!({
        "_index": index,
        "_id": id,
        "_version": 1,
        "result": result,
        "_shards": {"total": 1, "successful": 1, "failed": 0},
        "_seq_no": 0,
        "_primary_term": 1,
    })
}

fn status_of(result: &str) -> u16 {
    if result == "created" {
        201
    } else {
        200
    }
}

fn conflict(id: &str) -> OsError {
    OsError {
        status: 409,
        kind: "version_conflict_engine_exception",
        reason: format!("[{id}]: version conflict, document already exists"),
    }
}

/// Whether `_bulk` `index` skips pre-write existence lookups even for
/// explicit client-supplied `_id`s (#703, `KOSHA_OPENSEARCH_BULK_FAST_INDEX`).
/// Freshly auto-generated `_id`s always skip the lookup regardless.
fn bulk_fast_index_enabled() -> bool {
    matches!(
        std::env::var("KOSHA_OPENSEARCH_BULK_FAST_INDEX")
            .ok()
            .as_deref()
            .map(str::trim),
        Some("1" | "true" | "TRUE" | "on" | "ON")
    )
}

/// Write `docs` (`(id, generated_id, _source)`) to `index`; per document, its
/// OpenSearch `result` (`created` / `updated`), or `None` for a `create`
/// whose id exists.
fn write_docs(
    index: &str,
    docs: &[(String, bool, &Map<String, Value>)],
    create: bool,
    tenant: &str,
    state: &AppState,
) -> Result<Vec<Result<&'static str, OsError>>, OsError> {
    let skip_lookup = create || bulk_fast_index_enabled();
    let existing = if skip_lookup {
        HashMap::new()
    } else {
        // Freshly generated 120-bit ids are guaranteed new (#703): only look
        // up client-supplied explicit ids so log-shipper `_bulk` requests
        // never pay a strong-consistency search round trip per batch.
        let explicit_ids: Vec<String> = docs
            .iter()
            .filter(|(_, generated, _)| !*generated)
            .map(|(id, _, _)| id.clone())
            .collect();
        if explicit_ids.is_empty() {
            HashMap::new()
        } else {
            lookup(
                index,
                &explicit_ids,
                Some(&json!(false)),
                true,
                tenant,
                state,
            )
            .or_else(|e| match e.status {
                404 => Ok(HashMap::new()),
                _ => Err(e),
            })?
        }
    };
    let ns = kosha_core::NamespaceId(crate::tenant_namespace(tenant, index));
    let schema = state
        .indexer
        .manifest_shared(&ns)
        .and_then(|m| m.schema.clone());
    let all_generated = !create && !docs.is_empty() && docs.iter().all(|(_, gen, _)| *gen);
    let documents: Vec<kosha_core::Document> = docs
        .iter()
        .map(|(id, _, source)| kosha_core::Document {
            id: kosha_core::DocumentId(id.clone()),
            fields: source_to_kosha_fields(source, schema.as_ref()),
        })
        .collect();
    let condition = create.then_some(kosha_core::WriteCondition {
        field: None,
        op: None,
        reference: None,
        not_exists: true,
    });
    let os_error = |raw: &str| match native(raw) {
        Err(e) => e,
        Ok(_) => OsError {
            status: 500,
            kind: "internal_error",
            reason: "indexing failed".into(),
        },
    };
    let response =
        match crate::index_documents(ns, documents, condition, false, all_generated, state) {
            Ok(response) => response,
            // A sharded write that failed on some shard: each document's own
            // shard answers for it, as OpenSearch answers each item.
            Err(error) => {
                let ids: Vec<&str> = docs.iter().map(|(id, _, _)| id.as_str()).collect();
                let (outcomes, failures) =
                    error.per_document(&ids).map_err(|raw| os_error(&raw))?;
                let failures: Vec<OsError> = failures.iter().map(|raw| os_error(raw)).collect();
                return Ok(ids
                    .iter()
                    .zip(outcomes)
                    .map(|(id, outcome)| match outcome {
                        Err(shard) => Err(failures[shard].clone()),
                        Ok(Some(item)) if item.status == "skipped" => Err(conflict(id)),
                        Ok(_) if existing.contains_key(*id) => Ok("updated"),
                        Ok(_) => Ok("created"),
                    })
                    .collect());
            }
        };
    let skipped: HashSet<&str> = response
        .results
        .as_deref()
        .unwrap_or_default()
        .iter()
        .filter(|r| r.status == "skipped")
        .map(|r| r.id.as_str())
        .collect();
    Ok(docs
        .iter()
        .map(|(id, _, _)| match id.as_str() {
            id if skipped.contains(id) => Err(conflict(id)),
            id if existing.contains_key(id) => Ok("updated"),
            _ => Ok("created"),
        })
        .collect())
}

pub(crate) fn index_doc(
    index: &str,
    id: &str,
    source: &Map<String, Value>,
    create: bool,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Done {
    let generated = id.is_empty();
    let id = if generated { new_id() } else { id.to_string() };
    let written = write_docs(
        index,
        &[(id.clone(), generated, source)],
        create,
        tenant,
        state,
    )?;
    let result = written.into_iter().next().ok_or_else(|| conflict(&id))??;
    if wants_refresh(params) {
        flush(index, tenant, state)?;
    }
    Ok((status_of(result), write_result(index, &id, result)))
}

pub(crate) fn delete_doc(
    index: &str,
    id: &str,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Done {
    let deleted = delete_one(index, id, tenant, state)?;
    if wants_refresh(params) {
        flush(index, tenant, state)?;
    }
    let result = write_result(index, id, if deleted { "deleted" } else { "not_found" });
    Ok((if deleted { 200 } else { 404 }, result))
}

fn delete_one(index: &str, id: &str, tenant: &str, state: &AppState) -> Result<bool, OsError> {
    let body = json!({"filter": {"ids": {"values": [id]}}});
    match native(&crate::handle_delete_with_ns(
        index,
        tenant,
        body.to_string().as_bytes(),
        state,
    )) {
        Ok(v) => Ok(v["deleted"].as_u64().unwrap_or(0) > 0),
        Err(e) if e.status == 404 => Ok(false),
        Err(e) => Err(e),
    }
}

/// `_update/{id}` and bulk `update`: the native `update` (#719) on one id.
/// The status and `result` of the update.
fn update_one(
    index: &str,
    id: &str,
    body: Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<(u16, &'static str), OsError> {
    let mut request = Map::new();
    request.insert("ids".into(), json!([id]));
    for (key, value) in body {
        let value = match (key.as_str(), value) {
            ("script", Value::String(source)) => json!({"source": source}),
            ("script" | "doc" | "upsert" | "scripted_upsert" | "doc_as_upsert", v) => v,
            // Kosha always skips a write that changes nothing.
            ("detect_noop", Value::Bool(true)) => continue,
            (other, _) => {
                return Err(bad_request(format!(
                    "unsupported by Kosha: [{other}] in an update; nothing was written"
                )))
            }
        };
        request.insert(key, value);
    }
    let response = native(&crate::scripted_update::handle_update_with_ns(
        index,
        tenant,
        Value::Object(request).to_string().as_bytes(),
        state,
    ));
    let status = match response {
        Ok(v) => v
            .pointer("/results/0/status")
            .and_then(Value::as_str)
            .map(String::from),
        // No document was ever written to the index.
        Err(e) if e.status == 404 => None,
        Err(e) => return Err(e),
    };
    match status.as_deref() {
        Some("updated") => Ok((200, "updated")),
        Some("created") => Ok((201, "created")),
        Some("noop") => Ok((200, "noop")),
        _ => Err(OsError {
            status: 404,
            kind: "document_missing_exception",
            reason: format!("[{id}]: document missing"),
        }),
    }
}

pub(crate) fn update_doc(
    index: &str,
    id: &str,
    body: Map<String, Value>,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Done {
    let (status, result) = update_one(index, id, body, tenant, state)?;
    if wants_refresh(params) {
        flush(index, tenant, state)?;
    }
    Ok((status, write_result(index, id, result)))
}

/// The `_source` filter of a `_doc` / `_mget` request's query parameters.
fn source_spec(params: &Map<String, Value>) -> Option<Value> {
    let list = |v: &Value| match v {
        Value::String(s) => json!(s.split(',').filter(|x| !x.is_empty()).collect::<Vec<_>>()),
        other => other.clone(),
    };
    let includes = params.get("_source_includes").map(list);
    let excludes = params.get("_source_excludes").map(list);
    if includes.is_some() || excludes.is_some() {
        let mut spec = Map::new();
        if let Some(i) = includes {
            spec.insert("includes".into(), i);
        }
        if let Some(e) = excludes {
            spec.insert("excludes".into(), e);
        }
        return Some(Value::Object(spec));
    }
    params.get("_source").map(|v| match v {
        Value::Bool(_) => v.clone(),
        _ => list(v),
    })
}

/// The hits for `ids` in `index`, by id: an `ids` search at `strong`
/// consistency, so it sees every acknowledged write.
fn lookup(
    index: &str,
    ids: &[String],
    source: Option<&Value>,
    realtime: bool,
    tenant: &str,
    state: &AppState,
) -> Result<HashMap<String, Value>, OsError> {
    let mut found = HashMap::new();
    for chunk in ids.chunks(MGET_BATCH) {
        let mut body = Map::new();
        body.insert("query".into(), json!({"ids": {"values": chunk}}));
        body.insert("size".into(), json!(chunk.len()));
        if let Some(s) = source {
            body.insert("_source".into(), s.clone());
        }
        let response = search_with(index, &body, &Map::new(), realtime, tenant, state)?;
        for hit in response["hits"]["hits"].as_array().into_iter().flatten() {
            if let Some(id) = hit["_id"].as_str() {
                found.insert(id.to_string(), hit.clone());
            }
        }
    }
    Ok(found)
}

fn get_result(index: &str, id: &str, hit: Option<&Value>) -> Value {
    let Some(hit) = hit else {
        return json!({"_index": index, "_id": id, "found": false});
    };
    let mut doc = json!({
        "_index": index, "_id": id, "_version": 1, "_seq_no": 0, "_primary_term": 1,
        "found": true,
    });
    if let Some(source) = hit.get("_source") {
        doc["_source"] = source.clone();
    }
    doc
}

pub(crate) fn get_doc(
    index: &str,
    id: &str,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Done {
    // `refresh` needs no flush: a realtime lookup runs at `strong`
    // consistency, which already sees unflushed writes.
    let source = source_spec(params);
    let found = lookup(
        index,
        &[id.to_string()],
        source.as_ref(),
        realtime(params),
        tenant,
        state,
    )?;
    let hit = found.get(id);
    Ok((
        if hit.is_some() { 200 } else { 404 },
        get_result(index, id, hit),
    ))
}

type Wanted = Vec<(String, String, Option<Value>)>;
type Groups = BTreeMap<(String, String), (Option<Value>, Vec<String>)>;

/// (index, id, _source filter) per requested doc, in request order.
fn mget_wanted(
    default_index: &str,
    body: &Map<String, Value>,
    params: &Map<String, Value>,
) -> Result<Wanted, OsError> {
    let default_source = source_spec(params);
    let id_of = |v: &Value| match v {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    };
    let mut wanted: Wanted = Vec::new();
    match (body.get("docs"), body.get("ids")) {
        (Some(Value::Array(docs)), None) => {
            for doc in docs {
                let id = doc
                    .get("_id")
                    .and_then(id_of)
                    .ok_or_else(|| bad_request("Validation Failed: 1: id is missing for doc 0;"))?;
                let index = doc
                    .get("_index")
                    .and_then(Value::as_str)
                    .unwrap_or(default_index)
                    .to_string();
                let source = doc
                    .get("_source")
                    .cloned()
                    .or_else(|| default_source.clone());
                wanted.push((index, id, source));
            }
        }
        (None, Some(Value::Array(ids))) => {
            for v in ids {
                let id = id_of(v).ok_or_else(|| bad_request("ids must be non-empty strings"))?;
                wanted.push((default_index.to_string(), id, default_source.clone()));
            }
        }
        _ => {
            return Err(bad_request(
                "Validation Failed: 1: no documents to get; give `docs` or `ids`",
            ))
        }
    }
    Ok(wanted)
}

/// One search per (index, _source filter).
fn mget_groups(wanted: &Wanted) -> Groups {
    let mut groups: BTreeMap<(String, String), (Option<Value>, Vec<String>)> = BTreeMap::new();
    for (index, id, source) in wanted {
        let key = (
            index.clone(),
            source.as_ref().map_or(String::new(), Value::to_string),
        );
        groups
            .entry(key)
            .or_insert_with(|| (source.clone(), Vec::new()))
            .1
            .push(id.clone());
    }
    groups
}

/// The searches an `_mget` runs: one per index and `_source` filter per
/// [`MGET_BATCH`] ids.
fn mget_searches(wanted: &Wanted) -> usize {
    mget_groups(wanted)
        .values()
        .map(|(_, ids)| ids.len().div_ceil(MGET_BATCH))
        .sum()
}

/// What an `_mget` is charged against the tenant's query rate.
pub(crate) fn mget_query_count(
    default_index: &str,
    body: &[u8],
    params: &Map<String, Value>,
) -> usize {
    crate::opensearch_routes::body_json(body)
        .and_then(|b| mget_wanted(default_index, &b, params))
        .map_or(1, |w| mget_searches(&w))
}

pub(crate) fn mget(
    default_index: &str,
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Done {
    let wanted = mget_wanted(default_index, body, params)?;
    let searches = mget_searches(&wanted);
    if searches > crate::MAX_MSEARCH_QUERIES {
        return Err(bad_request(format!(
            "_mget runs one search per index, _source filter and {MGET_BATCH} ids: \
             at most {} searches",
            crate::MAX_MSEARCH_QUERIES
        )));
    }
    let groups = mget_groups(&wanted);
    let mut results = HashMap::new();
    for ((index, key), (source, ids)) in groups {
        let found = check_index(&index, tenant, state).and_then(|()| {
            lookup(
                &index,
                &ids,
                source.as_ref(),
                realtime(params),
                tenant,
                state,
            )
        });
        results.insert((index, key), found);
    }
    let docs: Vec<Value> = wanted
        .iter()
        .map(|(index, id, source)| {
            let key = (
                index.clone(),
                source.as_ref().map_or(String::new(), Value::to_string),
            );
            match &results[&key] {
                Ok(found) => get_result(index, id, found.get(id)),
                Err(e) => json!({"_index": index, "_id": id, "error": error_json(e)["error"]}),
            }
        })
        .collect();
    Ok((200, json!({"docs": docs})))
}

/// One parsed `_bulk` action.
struct Action {
    op: &'static str,
    index: String,
    id: String,
    generated_id: bool,
    source: Map<String, Value>,
}

fn parse_bulk(default_index: &str, body: &[u8]) -> Result<Vec<Action>, OsError> {
    let text = std::str::from_utf8(body).map_err(|_| bad_request("_bulk body is not UTF-8"))?;
    let mut lines = text.lines().filter(|l| !l.trim().is_empty());
    let mut actions = Vec::new();
    // Log shippers repeat the exact same id-less action line (`{"index":{}}` or
    // `{"index":{"_index":"..."}}`) for every doc in a batch; cache the last
    // validated id-less header line so we don't re-parse 5,000 identical JSON maps.
    let mut last_idless_header: Option<(&str, &'static str, String)> = None;
    while let Some(line) = lines.next() {
        let (op, index, id) =
            if let Some((prev_line, prev_op, prev_index)) = last_idless_header.as_ref() {
                if *prev_line == line {
                    (*prev_op, prev_index.clone(), String::new())
                } else {
                    parse_bulk_header(
                        line,
                        default_index,
                        actions.len() + 1,
                        &mut last_idless_header,
                    )?
                }
            } else {
                parse_bulk_header(
                    line,
                    default_index,
                    actions.len() + 1,
                    &mut last_idless_header,
                )?
            };
        let source = if op == "delete" {
            Map::new()
        } else {
            let line = lines.next().ok_or_else(|| {
                bad_request(format!(
                    "The bulk request must be terminated by a newline [\\n] after the {op} source"
                ))
            })?;
            body_json(line.as_bytes())?
        };
        actions.push(Action {
            op,
            index,
            id,
            generated_id: false,
            source,
        });
    }
    Ok(actions)
}

fn parse_bulk_header<'a>(
    line: &'a str,
    default_index: &str,
    action_num: usize,
    last_idless_header: &mut Option<(&'a str, &'static str, String)>,
) -> Result<(&'static str, String, String), OsError> {
    let header = body_json(line.as_bytes())?;
    let (op, meta) = match header.iter().next() {
        Some((op, Value::Object(meta))) if header.len() == 1 => (op.as_str(), meta),
        _ => {
            return Err(bad_request(format!(
                "Malformed action/metadata line [{action_num}], expected one of [index, create, update, delete]",
            )))
        }
    };
    let op = match op {
        "index" => "index",
        "create" => "create",
        "update" => "update",
        "delete" => "delete",
        other => {
            return Err(bad_request(format!(
                "Malformed action/metadata line [{action_num}], expected one of [index, create, update, delete] but found [{other}]",
            )))
        }
    };
    // Tolerate benign log-shipper metadata keys (`_type: "_doc"`,
    // `require_alias`, `op_type`, `version`, `version_type`, `_routing`,
    // `dynamic_templates`) emitted by Fluent Bit, Vector and Logstash (#705).
    // Still reject unsupported mutating options like `pipeline`.
    if let Some(key) = meta.keys().find(|k| {
        !matches!(
            k.as_str(),
            "_index"
                | "_id"
                | "_type"
                | "_routing"
                | "routing"
                | "retry_on_conflict"
                | "require_alias"
                | "op_type"
                | "version"
                | "version_type"
                | "dynamic_templates"
        )
    }) {
        return Err(bad_request(format!(
            "unsupported by Kosha: [{key}] in a bulk {op} action; nothing was written"
        )));
    }
    let op = if op == "index"
        && meta
            .get("op_type")
            .and_then(Value::as_str)
            .is_some_and(|v| v == "create")
    {
        "create"
    } else {
        op
    };
    let index = meta
        .get("_index")
        .and_then(Value::as_str)
        .unwrap_or(default_index)
        .to_string();
    let id = match meta.get("_id") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        _ => String::new(),
    };
    if id.is_empty() && matches!(op, "update" | "delete") {
        return Err(bad_request(format!(
            "Validation Failed: 1: id is missing for {op};"
        )));
    }
    if id.is_empty() {
        *last_idless_header = Some((line, op, index.clone()));
    }
    Ok((op, index, id))
}

fn bulk_item(op: &str, status: u16, body: Value) -> Value {
    let mut body = body;
    body["status"] = json!(status);
    json!({ op: body })
}

fn bulk_error(op: &str, index: &str, id: &str, e: &OsError) -> Value {
    bulk_item(
        op,
        e.status,
        json!({"_index": index, "_id": id, "error": error_json(e)["error"]}),
    )
}

fn write_json_str(out: &mut String, s: &str) {
    if !s.bytes().any(|b| b == b'"' || b == b'\\' || b < 0x20) {
        out.push('"');
        out.push_str(s);
        out.push('"');
    } else {
        out.push_str(&serde_json::to_string(s).expect("string JSON encoding"));
    }
}

fn push_bulk_success(
    out: &mut String,
    first: &mut bool,
    op: &str,
    index: &str,
    id: &str,
    result: &str,
    status: u16,
) {
    use std::fmt::Write as _;
    if !*first {
        out.push(',');
    }
    *first = false;
    out.push_str("{\"");
    out.push_str(op);
    out.push_str("\":{\"_index\":");
    write_json_str(out, index);
    out.push_str(",\"_id\":");
    write_json_str(out, id);
    let _ = write!(
        out,
        ",\"_version\":1,\"result\":\"{result}\",\"_shards\":{{\"total\":1,\"successful\":1,\"failed\":0}},\"_seq_no\":0,\"_primary_term\":1,\"status\":{status}}}}}"
    );
}

fn push_bulk_error(
    out: &mut String,
    first: &mut bool,
    op: &str,
    index: &str,
    id: &str,
    e: &OsError,
) {
    if !*first {
        out.push(',');
    }
    *first = false;
    out.push_str(&bulk_error(op, index, id, e).to_string());
}

/// `_bulk`: actions run in request order; consecutive `index` (or
/// `create`) actions on one index are written together, all or nothing,
/// except on a sharded index, where each item's status is its own
/// shard's: a run that failed on one shard reports the items the other
/// shards applied as written (200/201), as OpenSearch does.
/// Serializes the response directly into a JSON buffer to avoid allocating
/// three `serde_json::Map`s per item on large bulk batches.
pub(crate) fn bulk_raw(
    default_index: &str,
    body: &[u8],
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<(u16, String), OsError> {
    use base64::Engine;
    let started = std::time::Instant::now();
    let mut actions = parse_bulk(default_index, body)?;
    let missing_ids = actions.iter().filter(|a| a.id.is_empty()).count();
    if missing_ids > 0 {
        // Fill all random bytes in one call rather than 5,000 separate CSPRNG fills.
        let mut rand_buf = vec![0u8; missing_ids * 15];
        aws_lc_rs::rand::fill(&mut rand_buf).expect("system randomness");
        let mut chunks = rand_buf.as_chunks::<15>().0.iter();
        for a in &mut actions {
            if a.id.is_empty() {
                a.id = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .encode(chunks.next().expect("random chunk"));
                a.generated_id = true;
            }
        }
    }
    let mut items_json = String::with_capacity(actions.len() * 192);
    let mut first_item = true;
    let mut has_errors = false;
    let mut touched: Vec<&str> = Vec::new();
    let mut i = 0;
    while i < actions.len() {
        let a = &actions[i];
        if let Err(e) = check_index(&a.index, tenant, state) {
            push_bulk_error(&mut items_json, &mut first_item, a.op, &a.index, &a.id, &e);
            has_errors = true;
            i += 1;
            continue;
        }
        if !touched.contains(&a.index.as_str()) {
            touched.push(&a.index);
        }
        match a.op {
            "index" | "create" => {
                // A run ends before an id repeats: the existence lookup
                // and `not_exists` see the state before the whole run.
                let mut ids = HashSet::new();
                let run = actions[i..]
                    .iter()
                    .take_while(|b| b.op == a.op && b.index == a.index && ids.insert(&b.id))
                    .count();
                let batch: Vec<(String, bool, &Map<String, Value>)> = actions[i..i + run]
                    .iter()
                    .map(|b| (b.id.clone(), b.generated_id, &b.source))
                    .collect();
                match write_docs(&a.index, &batch, a.op == "create", tenant, state) {
                    Ok(written) => {
                        for ((id, _, _), result) in batch.iter().zip(written) {
                            match result {
                                Ok(r) => push_bulk_success(
                                    &mut items_json,
                                    &mut first_item,
                                    a.op,
                                    &a.index,
                                    id,
                                    r,
                                    status_of(r),
                                ),
                                Err(e) => {
                                    push_bulk_error(
                                        &mut items_json,
                                        &mut first_item,
                                        a.op,
                                        &a.index,
                                        id,
                                        &e,
                                    );
                                    has_errors = true;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        for (id, _, _) in &batch {
                            push_bulk_error(
                                &mut items_json,
                                &mut first_item,
                                a.op,
                                &a.index,
                                id,
                                &e,
                            );
                        }
                        has_errors = true;
                    }
                }
                i += run;
                continue;
            }
            "update" => match update_one(&a.index, &a.id, a.source.clone(), tenant, state) {
                Ok((status, result)) => push_bulk_success(
                    &mut items_json,
                    &mut first_item,
                    "update",
                    &a.index,
                    &a.id,
                    result,
                    status,
                ),
                Err(e) => {
                    push_bulk_error(
                        &mut items_json,
                        &mut first_item,
                        "update",
                        &a.index,
                        &a.id,
                        &e,
                    );
                    has_errors = true;
                }
            },
            _ => match delete_one(&a.index, &a.id, tenant, state) {
                Ok(true) => push_bulk_success(
                    &mut items_json,
                    &mut first_item,
                    "delete",
                    &a.index,
                    &a.id,
                    "deleted",
                    200,
                ),
                Ok(false) => push_bulk_success(
                    &mut items_json,
                    &mut first_item,
                    "delete",
                    &a.index,
                    &a.id,
                    "not_found",
                    404,
                ),
                Err(e) => {
                    push_bulk_error(
                        &mut items_json,
                        &mut first_item,
                        "delete",
                        &a.index,
                        &a.id,
                        &e,
                    );
                    has_errors = true;
                }
            },
        }
        i += 1;
    }
    if wants_refresh(params) {
        for index in touched {
            flush(index, tenant, state)?;
        }
    }
    let mut resp = String::with_capacity(items_json.len() + 48);
    let _ = std::fmt::Write::write_fmt(
        &mut resp,
        format_args!(
            r#"{{"took":{},"errors":{},"items":[{}]}}"#,
            started.elapsed().as_millis() as u64,
            has_errors,
            items_json
        ),
    );
    Ok((200, resp))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_are_typed_like_the_python_client() {
        let source = json!({
            "title": "hello", "status": "open", "__type__status": "Keyword",
            "n": 3, "flag": true, "tags": ["a", "b"], "point": [1, 2],
            "emb": [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8], "author": {"name": "x"},
            "gone": null,
        });
        let fields = source_to_fields(source.as_object().unwrap());
        let types: Vec<(&str, &str)> = fields
            .iter()
            .map(|f| {
                (
                    f["name"].as_str().unwrap(),
                    f["field_type"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            types,
            [
                ("author", "Keyword"),
                ("emb", "Vector"),
                ("flag", "Boolean"),
                ("n", "Float"),
                ("point", "Keyword"),
                ("status", "Keyword"),
                ("tags", "Keyword"),
                ("title", "Text"),
            ]
        );
    }

    #[test]
    fn mget_is_charged_per_search() {
        let ids: Vec<String> = (0..MGET_BATCH + 1).map(|i| i.to_string()).collect();
        let body = json!({"docs": [
            {"_index": "a", "_id": "1"},
            {"_index": "a", "_id": "2", "_source": ["x"]},
            {"_index": "b", "_id": "1"},
        ]});
        assert_eq!(
            mget_query_count("", body.to_string().as_bytes(), &Map::new()),
            3
        );
        let body = json!({"ids": ids}).to_string();
        assert_eq!(mget_query_count("a", body.as_bytes(), &Map::new()), 2);
    }

    #[test]
    fn bulk_bodies_parse_in_order() {
        let body = concat!(
            "{\"index\":{\"_index\":\"a\",\"_id\":\"1\"}}\n{\"x\":1}\n",
            "{\"delete\":{\"_id\":\"2\"}}\n",
            "{\"update\":{\"_id\":\"3\"}}\n{\"doc\":{\"y\":2}}\n",
            "{\"create\":{}}\n{\"z\":3}\n",
        );
        let actions = parse_bulk("d", body.as_bytes()).unwrap();
        let shape: Vec<(&str, &str, &str)> = actions
            .iter()
            .map(|a| (a.op, a.index.as_str(), a.id.as_str()))
            .collect();
        assert_eq!(
            shape,
            [
                ("index", "a", "1"),
                ("delete", "d", "2"),
                ("update", "d", "3"),
                ("create", "d", "")
            ]
        );
        assert!(parse_bulk("d", b"{\"upsert\":{}}\n{}\n").is_err());
        assert!(parse_bulk("d", b"{\"index\":{\"_id\":\"1\"}}\n").is_err());
        assert!(parse_bulk("d", b"{\"index\":{\"pipeline\":\"p\"}}\n{}\n").is_err());
        assert!(parse_bulk("d", b"{\"update\":{}}\n{}\n").is_err());
    }

    #[test]
    fn source_filters_come_from_query_parameters() {
        let p = |v: Value| v.as_object().unwrap().clone();
        assert_eq!(source_spec(&p(json!({}))), None);
        assert_eq!(
            source_spec(&p(json!({"_source": false}))),
            Some(json!(false))
        );
        assert_eq!(
            source_spec(&p(json!({"_source": "a,b"}))),
            Some(json!(["a", "b"]))
        );
        assert_eq!(
            source_spec(&p(json!({"_source_excludes": "c"}))),
            Some(json!({"excludes": ["c"]}))
        );
    }

    #[test]
    fn generated_ids_are_twenty_characters() {
        let (a, b) = (new_id(), new_id());
        assert_eq!(a.len(), 20);
        assert_ne!(a, b);
    }

    #[test]
    fn log_dynamic_mapping_types_keywords_dates_integers_and_respects_schema() {
        let long_msg = "x".repeat(300);
        let source = json!({
            "@timestamp": "2026-12-01T12:34:56.789Z",
            "service": "checkout",
            "status": 503,
            "latency_ms": 12.5,
            "message": "short message overridden to text by schema",
            "stacktrace": long_msg,
            "ok": false,
        });
        let schema: kosha_core::NamespaceSchema = serde_json::from_value(json!({
            "dynamic_mapping": "log",
            "fields": {
                "message": {"type": "FIELD_TYPE_TEXT"}
            }
        }))
        .unwrap();
        let fields = source_to_fields_for_schema(source.as_object().unwrap(), Some(&schema));
        let types: BTreeMap<&str, &str> = fields
            .iter()
            .map(|f| {
                (
                    f["name"].as_str().unwrap(),
                    f["field_type"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(types["@timestamp"], "Date");
        assert_eq!(types["service"], "Keyword");
        assert_eq!(types["status"], "Integer");
        assert_eq!(types["latency_ms"], "Float");
        assert_eq!(types["message"], "Text");
        assert_eq!(types["stacktrace"], "Text");
        assert_eq!(types["ok"], "Boolean");

        // Round-trip decode_field_value preserves Integer numbers and string keywords like "200".
        assert_eq!(
            kosha_opensearch::response::decode_field_value(&json!("503"), Some("Integer")),
            json!(503)
        );
        assert_eq!(
            kosha_opensearch::response::decode_field_value(&json!("200"), Some("Keyword")),
            json!("200")
        );
        assert_eq!(
            kosha_opensearch::response::decode_field_value(&json!(r#"["a","b"]"#), Some("Keyword")),
            json!(["a", "b"])
        );
    }
}
