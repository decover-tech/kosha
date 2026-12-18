//! `POST /v1/namespaces/{ns}/update` (#719): OpenSearch's update API with a
//! `script` (a Painless subset, [`kosha_core::painless`]), a partial `doc`,
//! `upsert`, `scripted_upsert` and `doc_as_upsert`, run server-side.
//!
//! The script is compiled before any document is read, so an unsupported
//! construct is a 400 that changes nothing. Every named document is then
//! read, updated in memory and written in one indexing call under the
//! namespace's conditional-write lock: a runtime error in any of them is a
//! 400 and nothing is written. A `noop` (or an update that changes
//! nothing) writes nothing, so the stored copy and its version stay as they
//! were.

use std::collections::HashMap;

use kosha_core::{Document, DocumentId, Field, FieldType, NamespaceId};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::api_error::{api_error, ErrorCode};
use crate::AppState;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateRequest {
    namespace: NamespaceId,
    /// Strings or non-negative integers (#825).
    #[serde(deserialize_with = "kosha_core::deserialize_document_ids")]
    ids: Vec<String>,
    #[serde(default)]
    script: Option<ScriptSpec>,
    #[serde(default)]
    doc: Option<Map<String, Value>>,
    #[serde(default)]
    upsert: Option<Map<String, Value>>,
    #[serde(default)]
    scripted_upsert: bool,
    #[serde(default)]
    doc_as_upsert: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScriptSpec {
    source: String,
    #[serde(default)]
    params: Option<Value>,
    #[serde(default)]
    lang: Option<String>,
    /// Compiler options, as opensearch-py may send; they change nothing here.
    #[serde(default, rename = "options")]
    _options: Option<Value>,
}

/// A document as `_source` JSON and the stored type of each field.
/// A document's `_source` and the stored fields it was read from.
type SourceDoc = (Map<String, Value>, Vec<Field>);

#[derive(Debug, Serialize)]
struct UpdateItem {
    id: String,
    /// `updated`, `created`, `noop` or `not_found`.
    status: &'static str,
}

#[derive(Debug, Serialize)]
struct UpdateResponse {
    namespace: NamespaceId,
    updated: usize,
    created: usize,
    noop: usize,
    not_found: usize,
    results: Vec<UpdateItem>,
}

/// A stored document as `_source` JSON, with each field's stored type.
fn fields_to_source(fields: &[Field]) -> (Map<String, Value>, HashMap<String, FieldType>) {
    let mut source = Map::new();
    let mut types = HashMap::new();
    for f in fields {
        let value = match f.field_type {
            FieldType::Float | FieldType::Integer => f
                .value
                .parse::<i64>()
                .map(Value::from)
                .ok()
                .or_else(|| {
                    f.value
                        .parse::<f64>()
                        .ok()
                        .and_then(serde_json::Number::from_f64)
                        .map(Value::Number)
                })
                .unwrap_or_else(|| Value::String(f.value.clone())),
            FieldType::Boolean => Value::Bool(f.value == "true"),
            FieldType::Keyword | FieldType::Vector
                if f.value.starts_with('[') || f.value.starts_with('{') =>
            {
                serde_json::from_str(&f.value).unwrap_or_else(|_| Value::String(f.value.clone()))
            }
            _ => Value::String(f.value.clone()),
        };
        // An empty list has no element type: once refilled it is typed by
        // shape, like a new field.
        if value == Value::Array(Vec::new()) {
            types.remove(&f.name);
        } else {
            types.insert(f.name.clone(), f.field_type);
        }
        source.insert(f.name.clone(), value);
    }
    (source, types)
}

/// `_source` JSON back to fields. A value the update left alone keeps its
/// stored fields verbatim (repeated names, token vectors); a changed one is
/// retyped by [`typed_fields`].
fn source_to_fields(source: &Map<String, Value>, original: &[Field]) -> Vec<Field> {
    let (before, mut types) = fields_to_source(original);
    let mut out = Vec::with_capacity(source.len());
    let mut changed = Map::new();
    for (name, value) in source {
        if before.get(name) == Some(value) {
            out.extend(original.iter().filter(|f| f.name == *name).cloned());
        } else {
            changed.insert(name.clone(), value.clone());
        }
    }
    // A scalar that became a list is typed by its new shape; a list that
    // became a string keeps its type (a keyword list stays a keyword).
    for (name, value) in &changed {
        if value.is_array() && before.get(name).is_some_and(|b| !b.is_array()) {
            types.remove(name);
        }
    }
    out.extend(typed_fields(&changed, &types));
    out
}

/// The shortest new numeric array stored as a vector; shorter ones are
/// tuples (coordinates, RGB), as in the Python client's `_MIN_VECTOR_DIM`.
const MIN_VECTOR_DIM: usize = 8;

/// `_source` JSON to fields, keeping a field's stored type where the new
/// value still fits it, as the Python client types a new one.
fn typed_fields(source: &Map<String, Value>, types: &HashMap<String, FieldType>) -> Vec<Field> {
    let mut out = Vec::with_capacity(source.len());
    for (name, value) in source {
        let was = types.get(name).copied();
        let (field_type, text) = match value {
            Value::Null => continue,
            Value::String(s) => (
                match was {
                    Some(t @ (FieldType::Text | FieldType::Date | FieldType::GeoPoint)) => t,
                    // Keyword values are read back as JSON, so a string that
                    // parses as JSON ("123", "[1]") would come back as another
                    // type: it is stored as Text.
                    Some(FieldType::Keyword) if serde_json::from_str::<Value>(s).is_err() => {
                        FieldType::Keyword
                    }
                    // Still stored only (#825) while the value is the
                    // canonical base64 a read returns; otherwise it is text.
                    Some(FieldType::Bytes)
                        if kosha_core::canonical_bytes(s).as_deref() == Some(s.as_str()) =>
                    {
                        FieldType::Bytes
                    }
                    _ => FieldType::Text,
                },
                s.clone(),
            ),
            Value::Bool(b) => (FieldType::Boolean, b.to_string()),
            Value::Number(n) => (
                if was == Some(FieldType::Integer) && n.is_i64() {
                    FieldType::Integer
                } else {
                    FieldType::Float
                },
                n.to_string(),
            ),
            // A list keeps its stored type; a new (or emptied) one is typed
            // by shape, as the Python client types a new document.
            Value::Array(items) => (
                if !items.is_empty()
                    && items.iter().all(Value::is_number)
                    && (was == Some(FieldType::Vector)
                        || (was.is_none() && items.len() >= MIN_VECTOR_DIM))
                {
                    FieldType::Vector
                } else {
                    FieldType::Keyword
                },
                value.to_string(),
            ),
            Value::Object(_) => (
                if was == Some(FieldType::GeoPoint) {
                    FieldType::GeoPoint
                } else {
                    FieldType::Keyword
                },
                value.to_string(),
            ),
        };
        out.push(Field {
            name: name.clone(),
            field_type,
            value: text,
        });
    }
    out
}

/// OpenSearch's partial-document merge: objects merge key by key, any
/// other value replaces.
fn merge_doc(target: &mut Map<String, Value>, patch: &Map<String, Value>) {
    for (k, v) in patch {
        match (target.get_mut(k), v) {
            (Some(Value::Object(t)), Value::Object(p)) => merge_doc(t, p),
            _ => {
                target.insert(k.clone(), v.clone());
            }
        }
    }
}

/// The latest stored fields of each of `ids` that is live in a single target
/// (an unsharded namespace or a specific shard).
fn latest_documents_in(
    state: &AppState,
    target: &NamespaceId,
    is_shard: bool,
    ids: &[DocumentId],
    held: Option<&kosha_write::HeldDocuments>,
) -> Result<HashMap<DocumentId, Vec<Field>>, String> {
    if is_shard && state.indexer.manifest_version(target).is_none() {
        return Ok(HashMap::new());
    }
    let existing = crate::existing_ids_in(state, target, ids)?;
    if existing.is_empty() {
        return Ok(HashMap::new());
    }
    let existing: Vec<DocumentId> = existing.into_iter().collect();
    state
        .indexer
        .latest_fields_for_held(target, &existing, None, held)
        .map_err(|e| {
            crate::write_error(
                state,
                target,
                "update lookup",
                &e,
                crate::WriteMode::PLAIN,
                crate::WriteStage::Lookup,
            )
        })
}

#[allow(clippy::too_many_arguments)]
fn apply_update_target(
    state: &AppState,
    root: &NamespaceId,
    target: &NamespaceId,
    is_shard: bool,
    indexed_ids: Vec<(usize, DocumentId)>,
    script_source: Option<&str>,
    doc_merge: Option<&Map<String, Value>>,
    upsert: Option<&Map<String, Value>>,
    scripted_upsert: bool,
    doc_as_upsert: bool,
    params: &Value,
    entered: Option<crate::delete_gate::Entered>,
) -> Result<Vec<(usize, UpdateItem)>, String> {
    let invalid = |msg: String| api_error(ErrorCode::InvalidArgument, &msg);
    let script = match script_source {
        Some(src) => Some(kosha_core::painless::compile(src).map_err(|e| {
            invalid(format!(
                "update: unsupported script ({e}); nothing was written"
            ))
        })?),
        None => None,
    };
    let script = script.as_ref();
    let _trace = state
        .indexer
        .trace_write(target, kosha_write::write_stats::WriteKind::Patch);
    let ids: Vec<DocumentId> = indexed_ids.iter().map(|(_, id)| id.clone()).collect();
    let lock = crate::conditional_write_mutex(target);
    let guard = crate::lock_conditional_write(state, target, &lock, &ids, true);
    let latest = latest_documents_in(state, target, is_shard, &ids, guard.held())?;

    let mut results = Vec::with_capacity(indexed_ids.len());
    let mut documents: Vec<Document> = Vec::new();
    // The newest in-request copy of each id, so a repeated id sees the
    // previous update.
    let mut pending: HashMap<DocumentId, SourceDoc> = HashMap::new();
    for (orig_idx, id) in &indexed_ids {
        let current = pending
            .get(id)
            .cloned()
            .or_else(|| latest.get(id).map(|f| (fields_to_source(f).0, f.clone())));
        let (status, new_source, types) = match current {
            Some((source, types)) => {
                let updated = match (script, doc_merge) {
                    (Some(s), _) => {
                        match s.execute(&id.0, &Value::Object(source.clone()), params, "index") {
                            Ok(out) if out.op == "noop" || out.op == "none" => None,
                            Ok(out) if out.op == "delete" => {
                                return Err(invalid(format!(
                                    "update {:?}: ctx.op = 'delete' is not supported; \
                                     nothing was written",
                                    id.0
                                )))
                            }
                            Ok(out) => match out.source {
                                Value::Object(m) => Some(m),
                                _ => unreachable!("execute returns an object"),
                            },
                            Err(e) => {
                                return Err(invalid(format!(
                                    "update {:?}: script failed ({e}); nothing was written",
                                    id.0
                                )))
                            }
                        }
                    }
                    (None, Some(doc)) => {
                        let mut merged = source.clone();
                        merge_doc(&mut merged, doc);
                        Some(merged)
                    }
                    (None, None) => unreachable!(),
                };
                match updated {
                    Some(m) if m != source => ("updated", Some(m), types),
                    _ => ("noop", None, types),
                }
            }
            None => {
                let created = if scripted_upsert {
                    let start = Value::Object(upsert.cloned().unwrap_or_default());
                    let s = script.expect("checked above");
                    match s.execute(&id.0, &start, params, "create") {
                        Ok(out) if out.op == "noop" || out.op == "none" => None,
                        Ok(out) if out.op == "delete" => None,
                        Ok(out) => match out.source {
                            Value::Object(m) => Some(m),
                            _ => unreachable!("execute returns an object"),
                        },
                        Err(e) => {
                            return Err(invalid(format!(
                                "update {:?}: script failed ({e}); nothing was written",
                                id.0
                            )))
                        }
                    }
                } else if let Some(upsert) = upsert {
                    Some(upsert.clone())
                } else if doc_as_upsert {
                    doc_merge.cloned()
                } else {
                    results.push((
                        *orig_idx,
                        UpdateItem {
                            id: id.0.clone(),
                            status: "not_found",
                        },
                    ));
                    continue;
                };
                match created {
                    Some(m) => ("created", Some(m), Vec::new()),
                    None => ("noop", None, Vec::new()),
                }
            }
        };
        results.push((
            *orig_idx,
            UpdateItem {
                id: id.0.clone(),
                status,
            },
        ));
        if let Some(source) = new_source {
            documents.retain(|d| d.id != *id);
            let fields = source_to_fields(&source, &types);
            documents.push(Document {
                id: id.clone(),
                fields: fields.clone(),
            });
            pending.insert(id.clone(), (source, fields));
        }
    }
    if !documents.is_empty() {
        crate::check_document_write(state, root, &documents)?;
        let logical_bytes = crate::usage::documents_logical_bytes(&documents);
        crate::embed_documents(state, root, &mut documents)?;
        crate::check_embedded_dims(state, root, &documents)?;
        let vector_dimensions = state
            .usage
            .as_ref()
            .map_or(0, |_| crate::usage::documents_vector_dimensions(&documents));
        let mode = update_mode(script.is_some(), entered);
        let n = crate::write_into_target(state, root, target, documents, false, mode)?;
        state.metrics.record_indexed(n as u64);
        if let Some(meter) = state.usage.as_ref() {
            meter.record_write(root, logical_bytes, n as u64, vector_dimensions);
        }
    }
    Ok(results)
}

pub(crate) fn handle_update(body: &[u8], state: &AppState) -> String {
    let request: UpdateRequest = match serde_json::from_slice(body) {
        Ok(r) => r,
        Err(e) => return api_error(ErrorCode::InvalidArgument, &format!("invalid JSON: {e}")),
    };
    let invalid = |msg: String| api_error(ErrorCode::InvalidArgument, &msg);
    if request.ids.is_empty() {
        return invalid("update: `ids` is empty".into());
    }
    if request.ids.iter().any(String::is_empty) {
        return invalid("update: a document id is empty".into());
    }
    let script_source = match (&request.script, &request.doc) {
        (Some(_), Some(_)) => return invalid("update: give `script` or `doc`, not both".into()),
        (None, None) => return invalid("update: `script` or `doc` is required".into()),
        (Some(spec), None) => {
            if spec.lang.as_deref().is_some_and(|l| l != "painless") {
                return invalid(format!(
                    "update: script lang {:?} is not supported; only painless",
                    spec.lang.as_deref().unwrap_or_default()
                ));
            }
            if let Err(e) = kosha_core::painless::compile(&spec.source) {
                return invalid(format!(
                    "update: unsupported script ({e}); nothing was written"
                ));
            }
            Some(spec.source.as_str())
        }
        (None, Some(_)) => None,
    };
    if request.scripted_upsert && script_source.is_none() {
        return invalid("update: `scripted_upsert` needs a `script`".into());
    }
    if request.doc_as_upsert && request.doc.is_none() {
        return invalid("update: `doc_as_upsert` needs a `doc`".into());
    }
    let params = request
        .script
        .as_ref()
        .and_then(|s| s.params.clone())
        .unwrap_or_else(|| Value::Object(Map::new()));

    let ns = request.namespace.clone();
    if let Some(response) = crate::read_only_rejection(state, &ns) {
        return response;
    }
    // The root's delete gate (`delete_gate`), held across the routing (the
    // shard count is read below), the reads and the fan-out: an update
    // routed before a DELETE cannot land after it. Its per-shard writes
    // carry the token, so a refusal means nothing was applied.
    let _gate = match state.enter_write(&ns) {
        Ok(gate) => gate,
        Err(response) => return response,
    };
    let indexed_ids: Vec<(usize, DocumentId)> = request
        .ids
        .iter()
        .enumerate()
        .map(|(i, id)| (i, DocumentId(id.clone())))
        .collect();

    let shard_results: Result<Vec<(usize, UpdateItem)>, String> =
        match state.indexer.shard_count(&ns) {
            None => apply_update_target(
                state,
                &ns,
                &ns,
                false,
                indexed_ids,
                script_source,
                request.doc.as_ref(),
                request.upsert.as_ref(),
                request.scripted_upsert,
                request.doc_as_upsert,
                &params,
                Some(_gate.token()),
            ),
            Some(shards) => {
                // Sharding v2 (P1-2): group ids by shard, acquire each shard's
                // conditional mutex independently, and fan out concurrently.
                let mut grouped: std::collections::BTreeMap<u32, Vec<(usize, DocumentId)>> =
                    Default::default();
                for (i, id) in indexed_ids {
                    let shard = kosha_core::sharding::shard_for_document(&id.0, shards);
                    grouped.entry(shard).or_default().push((i, id));
                }
                let groups: Vec<(NamespaceId, Vec<(usize, DocumentId)>)> = grouped
                    .into_iter()
                    .map(|(s, items)| (kosha_core::sharding::shard_namespace(&ns, s), items))
                    .collect();
                // Refused as a whole before any shard applies its part.
                if let Some(response) = crate::sharded_write_backpressure(
                    state,
                    groups.iter().map(|(s, _)| s),
                    crate::WriteMode::PLAIN,
                ) {
                    return response;
                }
                let per_shard = crate::fan_out_shards(groups, |(shard_ns, items)| {
                    apply_update_target(
                        state,
                        &ns,
                        &shard_ns,
                        true,
                        items,
                        script_source,
                        request.doc.as_ref(),
                        request.upsert.as_ref(),
                        request.scripted_upsert,
                        request.doc_as_upsert,
                        &params,
                        Some(_gate.token()),
                    )
                });
                let mode = update_mode(script_source.is_some(), None);
                let applied = |items: &Vec<(usize, UpdateItem)>| {
                    items
                        .iter()
                        .any(|(_, item)| matches!(item.status, "updated" | "created"))
                };
                crate::combine_shard_responses(per_shard, applied, mode)
                    .map(|per_shard| per_shard.into_iter().flatten().collect())
            }
        };

    let mut pairs = match shard_results {
        Ok(p) => p,
        Err(response) => return response,
    };
    pairs.sort_by_key(|(i, _)| *i);
    let results: Vec<UpdateItem> = pairs.into_iter().map(|(_, item)| item).collect();
    // A later noop on a repeated id does not undo an earlier update.
    let count = |s: &str| results.iter().filter(|r| r.status == s).count();
    crate::json_ok(&UpdateResponse {
        namespace: ns,
        updated: count("updated"),
        created: count("created"),
        noop: count("noop"),
        not_found: count("not_found"),
        results,
    })
}

/// The [`crate::WriteMode`] of an update: a script replayed after it took
/// effect applies twice; merging the same `doc` again changes nothing.
fn update_mode(scripted: bool, entered: Option<crate::delete_gate::Entered>) -> crate::WriteMode {
    crate::WriteMode {
        skip_backpressure: false,
        replay_safe: !scripted,
        append_only: false,
        entered,
    }
}

/// `POST /v1/namespaces/{ns}/update`.
pub(crate) fn handle_update_with_ns(
    namespace: &str,
    tenant: &str,
    body: &[u8],
    state: &AppState,
) -> String {
    let scoped = crate::tenant_namespace(tenant, namespace);
    let value: Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => return api_error(ErrorCode::InvalidArgument, &format!("invalid JSON: {e}")),
    };
    match crate::scope_body_to_namespace(value, &scoped) {
        Ok(b) => handle_update(&b, state),
        Err(r) => r,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn fields_round_trip_through_source() {
        let fields = vec![
            Field::text("title", "hello"),
            Field::keyword("tags", r#"["a","b"]"#),
            Field::keyword("status", "open"),
            Field {
                name: "n".into(),
                field_type: FieldType::Float,
                value: "3".into(),
            },
            Field {
                name: "flag".into(),
                field_type: FieldType::Boolean,
                value: "true".into(),
            },
        ];
        let (source, types) = fields_to_source(&fields);
        assert_eq!(
            Value::Object(source.clone()),
            json!({"title": "hello", "tags": ["a", "b"], "status": "open", "n": 3, "flag": true})
        );
        let back = typed_fields(&source, &types);
        let find = |n: &str| back.iter().find(|f| f.name == n).unwrap();
        assert_eq!(find("status").field_type, FieldType::Keyword);
        assert_eq!(find("tags").value, r#"["a","b"]"#);
        assert_eq!(find("n").field_type, FieldType::Float);
    }

    #[test]
    fn doc_merges_objects() {
        let mut t = json!({"a": {"x": 1, "y": 2}, "b": 1})
            .as_object()
            .unwrap()
            .clone();
        merge_doc(&mut t, json!({"a": {"y": 3}, "c": 4}).as_object().unwrap());
        assert_eq!(
            Value::Object(t),
            json!({"a": {"x": 1, "y": 3}, "b": 1, "c": 4})
        );
    }

    #[test]
    fn unchanged_values_keep_their_stored_fields() {
        let f = |name: &str, field_type, value: &str| Field {
            name: name.into(),
            field_type,
            value: value.into(),
        };
        let original = vec![
            f("color", FieldType::Keyword, "red"),
            f("color", FieldType::Keyword, "blue"),
            f("tokens", FieldType::Vector, "[[0.1,0.2],[0.3,0.4]]"),
            f("n", FieldType::Integer, "1"),
        ];
        let (mut source, _) = fields_to_source(&original);
        source.insert("n".into(), json!(2));
        source.insert("embedding".into(), json!(vec![0.5; 8]));
        source.insert("rgb".into(), json!([1, 2, 3]));
        let back = source_to_fields(&source, &original);
        let named = |n: &str| {
            back.iter()
                .filter(|x| x.name == n)
                .map(|x| (x.field_type, x.value.clone()))
                .collect::<Vec<_>>()
        };
        let pairs = |fs: &[Field]| {
            fs.iter()
                .map(|x| (x.field_type, x.value.clone()))
                .collect::<Vec<_>>()
        };
        assert_eq!(named("color"), pairs(&original[..2]));
        assert_eq!(named("tokens"), pairs(&original[2..3]));
        assert_eq!(named("n")[0].1, "2");
        assert_eq!(named("embedding")[0].0, FieldType::Vector);
        assert_eq!(named("rgb")[0].0, FieldType::Keyword);
        let tokens = [f("embedding", FieldType::Vector, "[0.5,0.5]")];
        let cleared = Map::from_iter([("embedding".to_string(), json!([]))]);
        let cleared = source_to_fields(&cleared, &tokens);
        assert_eq!(cleared[0].field_type, FieldType::Keyword);
        let (refilled, types) = fields_to_source(&cleared);
        assert_eq!(refilled["embedding"], json!([]));
        let refilled = Map::from_iter([("embedding".to_string(), json!(vec![0.5; 8]))]);
        assert_eq!(
            typed_fields(&refilled, &types)[0].field_type,
            FieldType::Vector
        );
        let ids = [f("ids", FieldType::Keyword, "[1,2]")];
        let (_, types) = fields_to_source(&ids);
        let grown = Map::from_iter([("ids".to_string(), json!([1, 2, 3, 4, 5, 6, 7, 8]))]);
        assert_eq!(
            typed_fields(&grown, &types)[0].field_type,
            FieldType::Keyword
        );
        let embedding = json!(vec![0.5; 8]);
        let scalar = [f("emb", FieldType::Keyword, "pending")];
        let replaced = Map::from_iter([("emb".to_string(), embedding.clone())]);
        assert_eq!(
            source_to_fields(&replaced, &scalar)[0].field_type,
            FieldType::Vector
        );
        let tags = [f("tags", FieldType::Keyword, "[\"a\",\"b\"]")];
        let one = Map::from_iter([("tags".to_string(), json!("a"))]);
        assert_eq!(
            source_to_fields(&one, &tags)[0].field_type,
            FieldType::Keyword
        );
        for looks_like_json in ["123", "[123]", "true", "{\"a\":1}"] {
            let set = Map::from_iter([("tags".to_string(), json!(looks_like_json))]);
            let fields = source_to_fields(&set, &tags);
            assert_eq!(fields[0].field_type, FieldType::Text);
            assert_eq!(fields_to_source(&fields).0["tags"], json!(looks_like_json));
        }
        let repeated = [
            f("emb", FieldType::Keyword, "[1]"),
            f("emb", FieldType::Keyword, "[]"),
        ];
        let (_, types) = fields_to_source(&repeated);
        let refilled = Map::from_iter([("emb".to_string(), embedding)]);
        assert_eq!(
            typed_fields(&refilled, &types)[0].field_type,
            FieldType::Vector
        );
    }
}
