//! OpenSearch-shaped index APIs (#722): create, exists, get, delete,
//! `_mapping`, `_settings`, `_flush`, `_open` / `_close`, with the Python
//! client's `IndexOps` semantics: `mappings` become a `NamespaceSchema`
//! where the mapping is straightforward, settings Kosha has no equivalent
//! for are answered as no-ops, and a mapping change is not applied.

use kosha_opensearch::mapping::mapping_rules;
use kosha_opensearch::Unsupported;
use serde_json::{json, Map, Value};

use crate::opensearch_routes::{native, OsError};
use crate::AppState;

type Done = Result<(u16, Value), OsError>;

const BUILTIN_ANALYZERS: [(&str, &[&str]); 4] = [
    ("standard", &["standard"]),
    ("whitespace", &["whitespace"]),
    ("keyword", &["keyword"]),
    ("english", &["standard", "stop", "stem"]),
];
const TOKENIZERS: [&str; 4] = ["standard", "whitespace", "keyword", "path_hierarchy"];
const STEMMER_LANGUAGES: [&str; 4] = ["english", "porter", "light_english", "minimal_english"];

fn builtin(name: &str) -> Option<Vec<Value>> {
    BUILTIN_ANALYZERS
        .iter()
        .find(|(n, _)| *n == name)
        .map(|(_, chain)| chain.iter().map(|s| json!(s)).collect())
}

fn field_type_from_es(es: &str) -> Option<&'static str> {
    Some(match es {
        "text" | "match_only_text" => "FIELD_TYPE_TEXT",
        "keyword" | "constant_keyword" => "FIELD_TYPE_KEYWORD",
        "long" | "integer" | "short" | "byte" => "FIELD_TYPE_INTEGER",
        "double" | "float" | "half_float" | "scaled_float" => "FIELD_TYPE_FLOAT",
        "date" => "FIELD_TYPE_DATE",
        "boolean" => "FIELD_TYPE_BOOLEAN",
        "knn_vector" | "dense_vector" => "FIELD_TYPE_VECTOR",
        "geo_point" => "FIELD_TYPE_GEO_POINT",
        _ => return None,
    })
}

fn es_type(field: &Map<String, Value>) -> Option<&'static str> {
    let raw = field.get("type").or_else(|| field.get("field_type"));
    let name = match raw {
        Some(Value::Number(n)) => match n.as_i64()? {
            1 => "TEXT".to_string(),
            2 => "KEYWORD".into(),
            3 => "INTEGER".into(),
            4 => "FLOAT".into(),
            5 => "DATE".into(),
            6 => "BOOLEAN".into(),
            7 => "VECTOR".into(),
            8 => "GEO_POINT".into(),
            _ => String::new(),
        },
        Some(Value::String(s)) => s.trim().to_uppercase(),
        _ => String::new(),
    };
    let name = name.strip_prefix("FIELD_TYPE_").unwrap_or(&name);
    match name {
        "TEXT" => Some("text"),
        "KEYWORD" => Some("keyword"),
        "INTEGER" => Some("long"),
        "FLOAT" => Some("double"),
        "DATE" => Some("date"),
        "BOOLEAN" => Some("boolean"),
        "VECTOR" => Some("knn_vector"),
        "GEO_POINT" | "GEOPOINT" => Some("geo_point"),
        _ => field
            .get("analyzer")
            .is_some_and(|a| a.as_array().is_some_and(|a| !a.is_empty()))
            .then_some("text"),
    }
}

/// A mapping's `analyzer` name as a `FieldSchema` analyzer chain (and
/// `stopwords`), resolving `settings.analysis` custom analyzers.
fn analyzer_chain(name: &str, analysis: &Value) -> Result<Map<String, Value>, Unsupported> {
    let mut out = Map::new();
    let Some(custom) = analysis.get("analyzer").and_then(|a| a.get(name)) else {
        out.insert(
            "analyzer".into(),
            Value::Array(builtin(name).unwrap_or_else(|| vec![json!(name)])),
        );
        return Ok(out);
    };
    let Some(custom) = custom.as_object() else {
        return Err(Unsupported::new(format!("analyzer '{name}'")));
    };
    let kind = custom
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("custom");
    if kind != "custom" {
        let unknown = custom.keys().any(|k| k != "type" && k != "stopwords");
        let Some(mut chain) = builtin(kind).filter(|_| !unknown) else {
            return Err(Unsupported::new(format!(
                "analyzer '{name}' of type '{kind}'"
            )));
        };
        if let Some(setting) = custom.get("stopwords") {
            if !chain.contains(&json!("stop")) {
                chain.push(json!("stop"));
            }
            if let Some(words) = stopwords(setting, name)? {
                out.insert("stopwords".into(), json!(words));
            }
        }
        out.insert("analyzer".into(), Value::Array(chain));
        return Ok(out);
    }
    let mut unknown: Vec<&String> = custom
        .keys()
        .filter(|k| !matches!(k.as_str(), "type" | "tokenizer" | "filter"))
        .collect();
    if !unknown.is_empty() {
        unknown.sort();
        return Err(Unsupported::new(format!(
            "analyzer '{name}' option(s) {unknown:?}"
        )));
    }
    let mut tokenizer = custom
        .get("tokenizer")
        .and_then(Value::as_str)
        .unwrap_or("standard")
        .to_string();
    if let Some(spec) = analysis
        .get("tokenizer")
        .and_then(|t| t.get(&tokenizer))
        .and_then(Value::as_object)
    {
        let path = spec.get("type") == Some(&json!("path_hierarchy"))
            && spec.get("delimiter").is_none_or(|d| d == "/");
        let mut options: Vec<&String> = spec
            .keys()
            .filter(|k| *k != "type" && !(path && *k == "delimiter"))
            .collect();
        if !options.is_empty() {
            options.sort();
            return Err(Unsupported::new(format!(
                "tokenizer '{tokenizer}' option(s) {options:?}"
            )));
        }
        tokenizer = spec
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
    }
    if !TOKENIZERS.contains(&tokenizer.as_str()) {
        return Err(Unsupported::new(format!("tokenizer '{tokenizer}'")));
    }
    let mut chain = vec![json!(tokenizer)];
    let filters: Vec<Value> = match custom.get("filter") {
        Some(Value::String(f)) => vec![json!(f)],
        Some(Value::Array(fs)) => fs.clone(),
        _ => Vec::new(),
    };
    for f in &filters {
        let f = text(f);
        let spec = analysis.get("filter").and_then(|m| m.get(&f));
        let kind = match spec.and_then(Value::as_object) {
            Some(s) => s
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            None => f.clone(),
        };
        let language = spec
            .and_then(|s| s.get("language").or_else(|| s.get("name")))
            .map(text)
            .unwrap_or_else(|| "english".into())
            .to_lowercase();
        match kind.as_str() {
            "lowercase" => chain.push(json!("lowercase")),
            "stop" => {
                chain.push(json!("stop"));
                if let Some(setting) = spec.and_then(|s| s.get("stopwords")) {
                    if let Some(words) = stopwords(setting, &f)? {
                        out.insert("stopwords".into(), json!(words));
                    }
                }
            }
            "porter_stem" => chain.push(json!("stem")),
            "stemmer" | "snowball" if STEMMER_LANGUAGES.contains(&language.as_str()) => {
                chain.push(json!("stem"))
            }
            _ => return Err(Unsupported::new(format!("token filter '{f}'"))),
        }
    }
    out.insert("analyzer".into(), Value::Array(chain));
    Ok(out)
}

/// A `stopwords` setting as a word list; `None` for the English default.
/// Named sets other than `_english_` and `_none_` are refused rather than
/// replaced by English.
fn stopwords(setting: &Value, name: &str) -> Result<Option<Vec<String>>, Unsupported> {
    match setting {
        Value::Array(words) => Ok(Some(words.iter().map(text).collect())),
        Value::String(s) if s == "_english_" => Ok(None),
        Value::String(s) if s == "_none_" => Ok(Some(Vec::new())),
        other => Err(Unsupported::new(format!("stopwords {other} in '{name}'"))),
    }
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Extract an optional `total_fields.limit` from OpenSearch index settings
/// (`index.mapping.total_fields.limit` in nested or dotted form, #704).
fn settings_total_fields_limit(settings: &Value) -> Option<u32> {
    let raw = settings
        .pointer("/index/mapping/total_fields/limit")
        .or_else(|| settings.pointer("/mapping/total_fields/limit"))
        .or_else(|| settings.get("index.mapping.total_fields.limit"))
        .or_else(|| settings.get("mapping.total_fields.limit"))
        .or_else(|| {
            settings
                .get("index")
                .and_then(|i| i.get("mapping.total_fields.limit"))
        })?;
    match raw {
        Value::Number(n) => n.as_u64().and_then(|v| u32::try_from(v).ok()),
        Value::String(s) => s.trim().parse::<u32>().ok(),
        _ => None,
    }
}

/// Extract an optional `kosha.dynamic_mapping` from index settings (#704).
fn settings_dynamic_mapping(settings: &Value) -> Option<String> {
    settings
        .pointer("/index/kosha/dynamic_mapping")
        .or_else(|| settings.pointer("/kosha/dynamic_mapping"))
        .or_else(|| settings.get("index.kosha.dynamic_mapping"))
        .or_else(|| settings.get("kosha.dynamic_mapping"))
        .and_then(Value::as_str)
        .map(str::to_owned)
}

/// `NamespaceSchema` for the plain fields of an OpenSearch `mappings`;
/// `None` when nothing translates.
pub(crate) fn schema_from_mappings(
    mappings: Option<&Value>,
    settings: Option<&Value>,
) -> Result<Option<Value>, Unsupported> {
    let null = Value::Null;
    let settings = settings.unwrap_or(&null);
    let analysis = settings
        .get("analysis")
        .or_else(|| settings.get("index").and_then(|i| i.get("analysis")))
        .unwrap_or(&null);
    let total_fields_limit = settings_total_fields_limit(settings);
    let dynamic_mapping = settings_dynamic_mapping(settings);
    let properties = mappings
        .and_then(|m| m.get("properties"))
        .and_then(Value::as_object);
    let keyword = || json!({"type": "FIELD_TYPE_KEYWORD", "indexed": true, "stored": true});
    let mut fields = Map::new();
    for (name, spec) in properties.into_iter().flatten() {
        let Some(spec) = spec.as_object() else {
            continue;
        };
        let declared = spec.get("type").and_then(Value::as_str);
        let declared = declared.unwrap_or(if spec.contains_key("properties") {
            "object"
        } else {
            ""
        });
        if matches!(declared, "nested" | "object") {
            fields.insert(name.clone(), keyword());
            continue;
        }
        let Some(field_type) = field_type_from_es(declared) else {
            continue;
        };
        let mut field = json!({
            "type": field_type,
            "indexed": spec.get("index") != Some(&json!(false)),
            "stored": true,
        });
        // `analysis.analyzer.default` applies to a text field naming none.
        let analyzer = spec.get("analyzer").and_then(Value::as_str).or_else(|| {
            analysis
                .get("analyzer")
                .and_then(|a| a.get("default"))
                .map(|_| "default")
        });
        if let (Some("FIELD_TYPE_TEXT"), Some(analyzer)) = (Some(field_type), analyzer) {
            for (k, v) in analyzer_chain(analyzer, analysis)? {
                field[k] = v;
            }
        }
        fields.insert(name.clone(), field);
        for (sub, sub_spec) in spec
            .get("fields")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
        {
            if sub_spec.get("type") == Some(&json!("keyword")) {
                fields.insert(format!("{name}.{sub}"), keyword());
            }
        }
    }
    if fields.is_empty() && total_fields_limit.is_none() && dynamic_mapping.is_none() {
        return Ok(None);
    }
    let mut out = Map::new();
    out.insert("fields".into(), Value::Object(fields));
    if let Some(limit) = total_fields_limit {
        out.insert("total_fields_limit".into(), json!(limit));
    }
    if let Some(mode) = dynamic_mapping {
        out.insert("dynamic_mapping".into(), json!(mode));
    }
    Ok(Some(Value::Object(out)))
}

/// OpenSearch `properties` for exactly the fields a schema declares.
pub(crate) fn properties(schema: &Value) -> Map<String, Value> {
    let mut props = Map::new();
    let Some(fields) = schema.get("fields").and_then(Value::as_object) else {
        return props;
    };
    for (name, field) in fields {
        let empty = Map::new();
        let field = field.as_object().unwrap_or(&empty);
        let es = es_type(field);
        let mut entry = Map::new();
        if let Some(t) = es {
            entry.insert("type".into(), json!(t));
        }
        let chain = field
            .get("analyzer")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if es == Some("text") && !chain.is_empty() && chain != [json!("standard")] {
            let named = BUILTIN_ANALYZERS
                .iter()
                .find(|(_, c)| c.iter().map(|s| json!(s)).collect::<Vec<_>>() == chain)
                .map(|(n, _)| json!(n));
            entry.insert("analyzer".into(), named.unwrap_or_else(|| chain[0].clone()));
        }
        props.insert(name.clone(), Value::Object(entry));
    }
    for (alias, base) in mapping_rules(schema).aliases {
        let Some(sub) = props.remove(&alias) else {
            continue;
        };
        if let Some(Value::Object(parent)) = props.get_mut(&base) {
            let subs = parent.entry("fields").or_insert_with(|| json!({}));
            subs[&alias[base.len() + 1..]] = sub;
        }
    }
    props
}

fn not_found(index: &str) -> OsError {
    OsError {
        status: 404,
        kind: "index_not_found_exception",
        reason: format!("no such index [{index}]"),
    }
}

fn schema(index: &str, tenant: &str, state: &AppState) -> Result<Value, OsError> {
    match native(&crate::handle_get_schema_with_ns(index, tenant, state)) {
        Ok(body) => Ok(body.get("schema").cloned().unwrap_or(Value::Null)),
        Err(e) if e.status == 404 => Err(not_found(index)),
        Err(e) => Err(e),
    }
}

fn settings(index: &str) -> Value {
    json!({"index": {"provided_name": index}})
}

pub(crate) fn create(index: &str, body: &Value, tenant: &str, state: &AppState) -> Done {
    let mut request = json!({"namespace": index});
    if let Some(schema) = schema_from_mappings(body.get("mappings"), body.get("settings"))? {
        request["schema"] = schema;
    }
    match native(&crate::handle_create_namespace(
        request.to_string().as_bytes(),
        tenant,
        state,
    )) {
        Ok(_) => Ok((
            200,
            json!({"acknowledged": true, "shards_acknowledged": true, "index": index}),
        )),
        Err(e) if e.status == 409 => Err(OsError {
            status: 400,
            kind: "resource_already_exists_exception",
            reason: format!("index [{index}] already exists"),
        }),
        Err(e) => Err(e),
    }
}

pub(crate) fn exists(index: &str, tenant: &str, state: &AppState) -> u16 {
    match native(&crate::handle_namespace_stats(index, tenant, state)) {
        Ok(_) => 200,
        Err(e) => e.status,
    }
}

pub(crate) fn get(index: &str, tenant: &str, state: &AppState) -> Done {
    let props = properties(&schema(index, tenant, state)?);
    Ok((
        200,
        json!({index: {"aliases": {}, "mappings": {"properties": props}, "settings": settings(index)}}),
    ))
}

pub(crate) fn get_mapping(index: &str, tenant: &str, state: &AppState) -> Done {
    let props = properties(&schema(index, tenant, state)?);
    Ok((200, json!({index: {"mappings": {"properties": props}}})))
}

pub(crate) fn get_settings(index: &str, tenant: &str, state: &AppState) -> Done {
    schema(index, tenant, state)?;
    Ok((200, json!({index: {"settings": settings(index)}})))
}

/// Not applied: Kosha infers field types from documents.
pub(crate) fn put_mapping(index: &str, tenant: &str, state: &AppState) -> Done {
    schema(index, tenant, state)?;
    Ok((200, json!({"acknowledged": false})))
}

/// A no-op: Kosha has no shards, replicas, refresh interval or kNN
/// settings. Analysis changes are not applied.
pub(crate) fn put_settings(index: &str, body: &Value, tenant: &str, state: &AppState) -> Done {
    schema(index, tenant, state)?;
    let analysis = body.get("analysis").is_some()
        || body
            .get("index")
            .is_some_and(|i| i.get("analysis").is_some());
    Ok((200, json!({"acknowledged": !analysis})))
}

/// A no-op: a namespace stays searchable.
pub(crate) fn close(index: &str, tenant: &str, state: &AppState) -> Done {
    schema(index, tenant, state)?;
    Ok((
        200,
        json!({"acknowledged": true, "shards_acknowledged": true,
            "indices": {index: {"closed": true}}}),
    ))
}

pub(crate) fn open(index: &str, tenant: &str, state: &AppState) -> Done {
    schema(index, tenant, state)?;
    Ok((
        200,
        json!({"acknowledged": true, "shards_acknowledged": true}),
    ))
}

/// `confirm` is the `confirm` query parameter as sent.
pub(crate) fn delete(
    index: &str,
    params: &Map<String, Value>,
    confirm: Option<&str>,
    tenant: &str,
    state: &AppState,
) -> Done {
    // `KOSHA_NAMESPACE_DELETE_CONFIRM`, as `DELETE /v1/namespaces/{ns}`.
    if state.namespace_delete_needs_confirm() && confirm != Some(index) {
        return Err(OsError {
            status: 400,
            kind: "illegal_argument_exception",
            reason: format!(
                "deleting an index is permanent: confirm it with \
                 DELETE /opensearch/{index}?confirm={index}"
            ),
        });
    }
    match native(&crate::handle_delete_namespace(index, tenant, state)) {
        Ok(_) => Ok((200, json!({"acknowledged": true}))),
        Err(e) if e.status == 404 => {
            let skip = matches!(params.get("ignore_unavailable"), Some(v) if v == &json!(true) || v == &json!("true"));
            if skip {
                Ok((200, json!({"acknowledged": true})))
            } else {
                Err(not_found(index))
            }
        }
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mappings_become_a_schema_and_round_trip() {
        let settings = json!({"analysis": {"analyzer": {"folders": {
            "type": "custom", "tokenizer": "path_hierarchy", "filter": ["lowercase"]}}}});
        let mappings = json!({"properties": {
            "title": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
            "path": {"type": "text", "analyzer": "folders"},
            "n": {"type": "long"},
            "author": {"properties": {"name": {"type": "text"}}},
            "odd": {"type": "percolator"},
        }});
        let schema = schema_from_mappings(Some(&mappings), Some(&settings))
            .unwrap()
            .unwrap();
        assert_eq!(
            schema["fields"]["path"]["analyzer"],
            json!(["path_hierarchy", "lowercase"])
        );
        assert_eq!(
            schema["fields"]["title.keyword"]["type"],
            "FIELD_TYPE_KEYWORD"
        );
        assert!(schema["fields"].get("odd").is_none());
        let props = properties(&schema);
        assert_eq!(
            props["title"],
            json!({"type": "text", "fields": {"keyword": {"type": "keyword"}}})
        );
        assert_eq!(
            props["path"],
            json!({"type": "text", "analyzer": "path_hierarchy"})
        );
        assert_eq!(props["author"], json!({"type": "keyword"}));
        assert_eq!(props["n"], json!({"type": "long"}));
    }

    #[test]
    fn the_default_analyzer_applies_to_text_fields_naming_none() {
        let mappings = json!({"properties": {"t": {"type": "text"}, "k": {"type": "keyword"}}});
        let settings = json!({"analysis": {"analyzer": {"default": {"type": "whitespace"}}}});
        let schema = schema_from_mappings(Some(&mappings), Some(&settings))
            .unwrap()
            .unwrap();
        assert_eq!(schema["fields"]["t"]["analyzer"], json!(["whitespace"]));
        assert!(schema["fields"]["k"].get("analyzer").is_none());
    }

    #[test]
    fn unknown_analysis_is_refused() {
        let mappings = json!({"properties": {"t": {"type": "text", "analyzer": "a"}}});
        let settings = json!({"analysis": {"analyzer": {"a": {"tokenizer": "ngram"}}}});
        assert!(schema_from_mappings(Some(&mappings), Some(&settings)).is_err());
        assert_eq!(schema_from_mappings(None, None).unwrap(), None);
        let stop = |words: Value| {
            let settings = json!({"analysis": {
                "analyzer": {"a": {"tokenizer": "standard", "filter": ["s"]}},
                "filter": {"s": {"type": "stop", "stopwords": words}}}});
            schema_from_mappings(Some(&mappings), Some(&settings))
        };
        assert!(stop(json!("_french_")).is_err());
        let none = stop(json!("_none_")).unwrap().unwrap();
        assert_eq!(none["fields"]["t"]["stopwords"], json!([]));
        let english = stop(json!("_english_")).unwrap().unwrap();
        assert!(english["fields"]["t"].get("stopwords").is_none());
    }
}
