//! OpenSearch-shaped index APIs (#722): create, exists, get, delete,
//! `_mapping`, `_settings`, `_flush`, `_open` / `_close`, with the Python
//! client's `IndexOps` semantics: `mappings` become a `NamespaceSchema`
//! where the mapping is straightforward, settings Kosha has no equivalent
//! for are answered as no-ops, and a mapping change is not applied.

use kosha_core::{FieldType, FilterColumnKind, NamespaceId};
use kosha_opensearch::mapping::mapping_rules;
use kosha_opensearch::Unsupported;
use serde_json::{json, Map, Value};
use std::collections::{BTreeMap, HashSet};

use crate::opensearch_routes::{native, OsError};
use crate::AppState;

type Done = Result<(u16, Value), OsError>;
type InlineSynonymSets = BTreeMap<String, Vec<String>>;

const BUILTIN_ANALYZERS: [(&str, &[&str]); 8] = [
    ("standard", &["standard"]),
    ("whitespace", &["whitespace"]),
    ("keyword", &["keyword"]),
    ("english", &["standard", "stop", "stem"]),
    ("cjk", &["cjk"]),
    ("chinese", &["chinese"]),
    ("japanese", &["japanese"]),
    ("korean", &["korean"]),
];
const TOKENIZERS: [&str; 8] = [
    "standard",
    "whitespace",
    "keyword",
    "path_hierarchy",
    "cjk",
    "chinese",
    "japanese",
    "korean",
];
const STEMMER_LANGUAGES: [&str; 4] = ["english", "porter", "light_english", "minimal_english"];

fn builtin(name: &str) -> Option<Vec<Value>> {
    if let Some((_, chain)) = BUILTIN_ANALYZERS.iter().find(|(n, _)| *n == name) {
        return Some(chain.iter().map(|s| json!(s)).collect());
    }
    if kosha_core::analysis::STEM_LANGUAGES.contains(&name) {
        return Some(vec![json!(name)]);
    }
    None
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

/// Sanitize an OpenSearch `(index, filter)` pair into a valid tenant synonym
/// set name `_es_{index}_{filter}` (<= 120 ASCII `[A-Za-z0-9._-]`, #947).
fn inline_synonym_set_name(index: &str, filter: &str) -> String {
    let sanitize = |s: &str| -> String {
        s.bytes()
            .map(|b| {
                if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.') {
                    b as char
                } else {
                    '_'
                }
            })
            .collect()
    };
    let mut name = format!("_es_{}_{}", sanitize(index), sanitize(filter));
    if name.len() > kosha_core::MAX_SYNONYM_SET_NAME_BYTES {
        name.truncate(kosha_core::MAX_SYNONYM_SET_NAME_BYTES);
    }
    name
}

/// A mapping's `analyzer` name as a `FieldSchema` analyzer chain (and
/// `stopwords`), resolving `settings.analysis` custom analyzers. Inline
/// `synonym` / `synonym_graph` filters populate `inline_synonyms` keyed by
/// their generated `_es_{index}_{filter}` set name (#947).
fn analyzer_chain(
    name: &str,
    analysis: &Value,
    index: &str,
    inline_synonyms: &mut InlineSynonymSets,
) -> Result<Map<String, Value>, Unsupported> {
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
            let has_stop = chain.iter().any(|v| {
                v.as_str().is_some_and(|s| {
                    s == "stop"
                        || s.starts_with("stop_")
                        || kosha_core::analysis::STEM_LANGUAGES.contains(&s)
                })
            });
            match stopwords(setting, name)? {
                StopwordsSetting::DefaultEnglish => {
                    if !has_stop {
                        chain.push(json!("stop"));
                    }
                }
                StopwordsSetting::Language(lang) => {
                    if !has_stop {
                        chain.push(json!(format!("stop_{lang}")));
                    }
                }
                StopwordsSetting::Words(words) => {
                    if !has_stop {
                        chain.push(json!("stop"));
                    }
                    out.insert("stopwords".into(), json!(words));
                }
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
    let mut trailing_edge_ngram: Option<String> = None;
    if let Some(spec) = analysis
        .get("tokenizer")
        .and_then(|t| t.get(&tokenizer))
        .and_then(Value::as_object)
    {
        let tok_type = spec.get("type").and_then(Value::as_str).unwrap_or("");
        if matches!(tok_type, "edge_ngram" | "edgeNGram") {
            let mut options: Vec<&String> = spec
                .keys()
                .filter(|k| !matches!(k.as_str(), "type" | "min_gram" | "max_gram" | "token_chars"))
                .collect();
            if !options.is_empty() {
                options.sort();
                return Err(Unsupported::new(format!(
                    "tokenizer '{tokenizer}' option(s) {options:?}"
                )));
            }
            let min_gram = parse_gram_bound(spec.get("min_gram"), 1, "min_gram", &tokenizer)?;
            let max_gram = parse_gram_bound(spec.get("max_gram"), 2, "max_gram", &tokenizer)?;
            if min_gram == 0 || max_gram < min_gram || max_gram > 64 {
                return Err(Unsupported::new(format!(
                    "tokenizer '{tokenizer}' invalid min_gram={min_gram} max_gram={max_gram}"
                )));
            }
            let has_token_chars = spec
                .get("token_chars")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty());
            tokenizer = if has_token_chars {
                "standard@2".into()
            } else {
                "keyword".into()
            };
            trailing_edge_ngram = Some(format!("edge_ngram:{min_gram}:{max_gram}"));
        } else {
            let path =
                tok_type == "path_hierarchy" && spec.get("delimiter").is_none_or(|d| d == "/");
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
            tokenizer = tok_type.to_string();
        }
    }
    if tokenizer == "edge_ngram" || tokenizer == "edgeNGram" {
        tokenizer = "keyword".into();
        trailing_edge_ngram = Some("edge_ngram:1:2".into());
    }
    if !TOKENIZERS.contains(&tokenizer.as_str()) && tokenizer != "standard@2" {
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
            "asciifolding" => chain.push(json!("asciifolding")),
            "stop" => {
                if let Some(setting) = spec.and_then(|s| s.get("stopwords")) {
                    match stopwords(setting, &f)? {
                        StopwordsSetting::DefaultEnglish => chain.push(json!("stop")),
                        StopwordsSetting::Language(lang) => {
                            chain.push(json!(format!("stop_{lang}")))
                        }
                        StopwordsSetting::Words(words) => {
                            chain.push(json!("stop"));
                            out.insert("stopwords".into(), json!(words));
                        }
                    }
                } else {
                    chain.push(json!("stop"));
                }
            }
            "porter_stem" => chain.push(json!("stem")),
            "stemmer" | "snowball" if STEMMER_LANGUAGES.contains(&language.as_str()) => {
                chain.push(json!("stem"))
            }
            "stemmer" | "snowball"
                if kosha_core::analysis::STEM_LANGUAGES.contains(&language.as_str()) =>
            {
                chain.push(json!(format!("stem_{language}")))
            }
            "edge_ngram" | "edgeNGram" => {
                let (min_gram, max_gram, preserve_original) =
                    if let Some(s) = spec.and_then(Value::as_object) {
                        let mut extra: Vec<&String> = s
                            .keys()
                            .filter(|k| {
                                !matches!(
                                    k.as_str(),
                                    "type" | "min_gram" | "max_gram" | "preserve_original"
                                )
                            })
                            .collect();
                        if !extra.is_empty() {
                            extra.sort();
                            return Err(Unsupported::new(format!(
                                "token filter '{f}' option(s) {extra:?}"
                            )));
                        }
                        let min_g = parse_gram_bound(s.get("min_gram"), 1, "min_gram", &f)?;
                        let max_g = parse_gram_bound(s.get("max_gram"), 2, "max_gram", &f)?;
                        let po = s
                            .get("preserve_original")
                            .and_then(Value::as_bool)
                            .unwrap_or(false);
                        (min_g, max_g, po)
                    } else {
                        (1, 2, false)
                    };
                if min_gram == 0 || max_gram < min_gram || max_gram > 64 {
                    return Err(Unsupported::new(format!(
                        "token filter '{f}' invalid min_gram={min_gram} max_gram={max_gram}"
                    )));
                }
                let encoded = if preserve_original {
                    format!("edge_ngram:{min_gram}:{max_gram}:preserve_original")
                } else {
                    format!("edge_ngram:{min_gram}:{max_gram}")
                };
                chain.push(json!(encoded));
            }
            "synonym" | "synonym_graph" => {
                let Some(s) = spec.and_then(Value::as_object) else {
                    return Err(Unsupported::new(format!(
                        "token filter '{f}': synonym filter requires 'synonyms' or 'synonyms_set'"
                    )));
                };
                let mut extra: Vec<&String> = s
                    .keys()
                    .filter(|k| {
                        !matches!(
                            k.as_str(),
                            "type"
                                | "synonyms"
                                | "synonyms_set"
                                | "lenient"
                                | "updateable"
                                | "expand"
                        )
                    })
                    .collect();
                if !extra.is_empty() {
                    extra.sort();
                    return Err(Unsupported::new(format!(
                        "token filter '{f}' option(s) {extra:?}"
                    )));
                }
                if s.get("expand").and_then(Value::as_bool) == Some(false) {
                    return Err(Unsupported::new(format!(
                        "token filter '{f}' option expand=false (use explicit 'a, b => a' rules)"
                    )));
                }
                if let Some(set_name) = s.get("synonyms_set").and_then(Value::as_str) {
                    if let Err(err) = kosha_core::synonyms::validate_synonym_set_name(set_name) {
                        return Err(Unsupported::new(format!(
                            "token filter '{f}' invalid synonyms_set: {err}"
                        )));
                    }
                    chain.push(json!(format!("synonym:{set_name}")));
                } else if let Some(arr) = s.get("synonyms").and_then(Value::as_array) {
                    let mut rules = Vec::with_capacity(arr.len());
                    for item in arr {
                        let Some(line) = item.as_str() else {
                            return Err(Unsupported::new(format!(
                                "token filter '{f}': 'synonyms' entries must be strings"
                            )));
                        };
                        rules.push(line.to_string());
                    }
                    if let Err(err) = kosha_core::synonyms::parse_solr_rules(&rules) {
                        return Err(Unsupported::new(format!(
                            "token filter '{f}': invalid synonym rules: {err}"
                        )));
                    }
                    let set_name = inline_synonym_set_name(index, &f);
                    inline_synonyms.insert(set_name.clone(), rules);
                    chain.push(json!(format!("synonym:{set_name}")));
                } else {
                    return Err(Unsupported::new(format!(
                        "token filter '{f}': synonym filter requires 'synonyms' or 'synonyms_set'"
                    )));
                }
            }
            _ => return Err(Unsupported::new(format!("token filter '{f}'"))),
        }
    }
    if let Some(ng) = trailing_edge_ngram {
        chain.push(json!(ng));
    }
    out.insert("analyzer".into(), Value::Array(chain));
    Ok(out)
}

fn parse_gram_bound(
    val: Option<&Value>,
    default: u32,
    field: &str,
    name: &str,
) -> Result<u32, Unsupported> {
    match val {
        None => Ok(default),
        Some(Value::Number(n)) => n
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| Unsupported::new(format!("{field} in '{name}'"))),
        Some(Value::String(s)) => s
            .trim()
            .parse::<u32>()
            .map_err(|_| Unsupported::new(format!("{field} in '{name}'"))),
        Some(_) => Err(Unsupported::new(format!("{field} in '{name}'"))),
    }
}

enum StopwordsSetting {
    DefaultEnglish,
    Language(&'static str),
    Words(Vec<String>),
}

/// A `stopwords` setting as a word list, `_english_`, `_none_`, or a supported
/// built-in language stopword set (`_<language>_`, #946). Unknown named sets
/// are refused rather than silently replaced by English.
fn stopwords(setting: &Value, name: &str) -> Result<StopwordsSetting, Unsupported> {
    match setting {
        Value::Array(words) => Ok(StopwordsSetting::Words(words.iter().map(text).collect())),
        Value::String(s) if s == "_english_" => Ok(StopwordsSetting::DefaultEnglish),
        Value::String(s) if s == "_none_" => Ok(StopwordsSetting::Words(Vec::new())),
        Value::String(s) => {
            if let Some(lang) = s
                .strip_prefix('_')
                .and_then(|rest| rest.strip_suffix('_'))
                .and_then(|lang| {
                    kosha_core::analysis::STEM_LANGUAGES
                        .iter()
                        .copied()
                        .find(|&known| known == lang)
                })
            {
                Ok(StopwordsSetting::Language(lang))
            } else {
                Err(Unsupported::new(format!("stopwords {s} in '{name}'")))
            }
        }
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
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn schema_from_mappings(
    mappings: Option<&Value>,
    settings: Option<&Value>,
) -> Result<Option<Value>, Unsupported> {
    schema_from_mappings_with_synonyms("default", mappings, settings).map(|(schema, _)| schema)
}

/// Like [`schema_from_mappings`], also returning any inline `synonym` /
/// `synonym_graph` filter rules to upsert as tenant synonym sets
/// `_es_{index}_{filter}` before creating the namespace (#947).
pub(crate) fn schema_from_mappings_with_synonyms(
    index: &str,
    mappings: Option<&Value>,
    settings: Option<&Value>,
) -> Result<(Option<Value>, InlineSynonymSets), Unsupported> {
    let null = Value::Null;
    let settings = settings.unwrap_or(&null);
    let analysis = settings
        .get("analysis")
        .or_else(|| settings.get("index").and_then(|i| i.get("analysis")))
        .unwrap_or(&null);
    let total_fields_limit = settings_total_fields_limit(settings);
    let dynamic_mapping = settings_dynamic_mapping(settings);
    let mut inline_synonyms: BTreeMap<String, Vec<String>> = BTreeMap::new();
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
            for (k, v) in analyzer_chain(analyzer, analysis, index, &mut inline_synonyms)? {
                field[k] = v;
            }
        }
        if field_type == "FIELD_TYPE_TEXT" {
            if let Some(search_analyzer) = spec.get("search_analyzer").and_then(Value::as_str) {
                for (k, v) in
                    analyzer_chain(search_analyzer, analysis, index, &mut inline_synonyms)?
                {
                    match k.as_str() {
                        "analyzer" => field["search_analyzer"] = v,
                        "stopwords" => field["search_stopwords"] = v,
                        _ => {}
                    }
                }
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
    let default_search = if analysis
        .get("analyzer")
        .and_then(|a| a.get("default_search"))
        .is_some()
    {
        Some(analyzer_chain(
            "default_search",
            analysis,
            index,
            &mut inline_synonyms,
        )?)
    } else {
        None
    };
    let default_index = if fields.is_empty()
        && analysis
            .get("analyzer")
            .and_then(|a| a.get("default"))
            .is_some()
    {
        Some(analyzer_chain(
            "default",
            analysis,
            index,
            &mut inline_synonyms,
        )?)
    } else {
        None
    };
    if fields.is_empty()
        && total_fields_limit.is_none()
        && dynamic_mapping.is_none()
        && default_search.is_none()
        && default_index.is_none()
    {
        return Ok((None, inline_synonyms));
    }
    let mut out = Map::new();
    out.insert("fields".into(), Value::Object(fields));
    if let Some(limit) = total_fields_limit {
        out.insert("total_fields_limit".into(), json!(limit));
    }
    if let Some(mode) = dynamic_mapping {
        out.insert("dynamic_mapping".into(), json!(mode));
    }
    if let Some(def) = default_index {
        if let Some(a) = def.get("analyzer") {
            out.insert("default_analyzer".into(), a.clone());
        }
        if let Some(sw) = def.get("stopwords") {
            out.insert("default_stopwords".into(), sw.clone());
        }
    }
    if let Some(def_s) = default_search {
        if let Some(a) = def_s.get("analyzer") {
            out.insert("default_search_analyzer".into(), a.clone());
        }
        if let Some(sw) = def_s.get("stopwords") {
            out.insert("default_search_stopwords".into(), sw.clone());
        }
    }
    Ok((Some(Value::Object(out)), inline_synonyms))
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
        let search_chain = field
            .get("search_analyzer")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if es == Some("text") && !search_chain.is_empty() {
            let named = BUILTIN_ANALYZERS
                .iter()
                .find(|(_, c)| c.iter().map(|s| json!(s)).collect::<Vec<_>>() == search_chain)
                .map(|(n, _)| json!(n));
            entry.insert(
                "search_analyzer".into(),
                named.unwrap_or_else(|| search_chain[0].clone()),
            );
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
    let (schema, inline_synonyms) =
        schema_from_mappings_with_synonyms(index, body.get("mappings"), body.get("settings"))?;
    if !inline_synonyms.is_empty() && exists(index, tenant, state) == 200 {
        return Err(OsError {
            status: 400,
            kind: "resource_already_exists_exception",
            reason: format!("index [{index}] already exists"),
        });
    }
    for (set_name, rules) in &inline_synonyms {
        crate::synonyms::upsert_synonym_set(state, tenant, set_name, rules.clone()).map_err(
            |e| OsError {
                status: 400,
                kind: "illegal_argument_exception",
                reason: e.to_string(),
            },
        )?;
    }
    if let Some(schema) = schema {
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

/// Visible tenant-relative namespace names, sorted and filtered by
/// `authz::may_see_namespace`.
pub(crate) fn visible_tenant_namespaces(tenant: &str, state: &AppState) -> Vec<String> {
    let prefix = format!("{tenant}/");
    let all = state.controller.lock().unwrap().list_namespaces();
    let mut names: Vec<String> = all
        .into_iter()
        .filter_map(|ns| ns.0.strip_prefix(&prefix).map(str::to_string))
        .filter(|name| !name.is_empty() && !name.contains('/'))
        .filter(|name| crate::authz::may_see_namespace(name))
        .collect();
    names.sort_unstable();
    names.dedup();
    names
}

fn es_type_for_field_type(name: &str, ft: FieldType) -> &'static str {
    if matches!(name, "@timestamp" | "timestamp") {
        return "date";
    }
    match ft {
        FieldType::Text => "text",
        FieldType::Keyword | FieldType::Uuid => "keyword",
        FieldType::Integer | FieldType::Uint => "long",
        FieldType::Bytes => "binary",
        FieldType::Float => "double",
        FieldType::Date => "date",
        FieldType::Boolean => "boolean",
        FieldType::Vector | FieldType::SparseVector => "knn_vector",
        FieldType::GeoPoint => "geo_point",
    }
}

/// Infer field properties from locally cached segment footers and any
/// unindexed buffered documents, filling in fields absent from explicit schema
/// (#706). Explicit schema declarations always win.
fn infer_properties_into(
    index: &str,
    tenant: &str,
    state: &AppState,
    props: &mut Map<String, Value>,
) {
    let root_id = NamespaceId(crate::tenant_namespace(tenant, index));
    let mut text_fields: HashSet<String> = HashSet::new();
    let mut inferred: BTreeMap<String, (&'static str, bool)> = BTreeMap::new();

    if let Some(base_manifest) = state.indexer.manifest_shared(&root_id) {
        let manifest = match state.indexer.shard_count(&root_id) {
            Some(_) => state.sharded_view(&root_id, base_manifest),
            None => base_manifest,
        };
        for entry in &manifest.segments {
            let seg_dir = manifest.segment_dir(&state.data_dir, &root_id, &entry.segment_id);
            let Ok(footer) = kosha_segment::SegmentReader::read_footer(&seg_dir) else {
                continue;
            };
            if let Some(fi) = &footer.field_index {
                for name in fi.fields.keys() {
                    text_fields.insert(name.clone());
                }
            }
            if let Some(cols) = &footer.filter_columns {
                for col in cols {
                    let is_ts = matches!(col.name.as_str(), "@timestamp" | "timestamp");
                    let (es, has_kw) = match col.kind {
                        FilterColumnKind::Integer => ("long", false),
                        FilterColumnKind::Float => ("double", false),
                        FilterColumnKind::String if is_ts => ("date", false),
                        FilterColumnKind::String => ("keyword", true),
                    };
                    inferred.entry(col.name.clone()).or_insert((es, has_kw));
                }
            } else if seg_dir.join(kosha_core::FILTERS_BIN_FILE).is_file() {
                // Legacy v1 segments keep numeric fields in `filters.bin` rather
                // than `footer.filter_columns`; inspect its field keys when local.
                if let Ok(reader) = kosha_segment::SegmentReader::open(seg_dir.clone()) {
                    if let Ok(store) = reader.try_filter_store() {
                        for name in store.integer_fields.keys() {
                            inferred.entry(name.clone()).or_insert(("long", false));
                        }
                        for name in store.float_fields.keys() {
                            inferred.entry(name.clone()).or_insert(("double", false));
                        }
                        for name in store.string_fields.keys() {
                            let is_ts = matches!(name.as_str(), "@timestamp" | "timestamp");
                            inferred
                                .entry(name.clone())
                                .or_insert((if is_ts { "date" } else { "keyword" }, !is_ts));
                        }
                    }
                }
            }
            if let Some(blooms) = &footer.filter_blooms {
                for name in blooms.keys() {
                    let es = if matches!(name.as_str(), "@timestamp" | "timestamp") {
                        "date"
                    } else {
                        "keyword"
                    };
                    inferred
                        .entry(name.clone())
                        .or_insert((es, es == "keyword"));
                }
            }
            if let Some(vecs) = &footer.vector_fields {
                for v in vecs {
                    inferred
                        .entry(v.name.clone())
                        .or_insert(("knn_vector", false));
                }
            }
        }
    }

    // Also inspect unindexed buffered writes so newly-created log indices
    // expose `@timestamp` and fields to Grafana before the first flush.
    if let Ok(Some(tail)) = state.indexer.unindexed_tail(&root_id, None, None) {
        for doc in &tail.documents {
            for field in &doc.fields {
                let es = es_type_for_field_type(&field.name, field.field_type);
                if es == "text" {
                    text_fields.insert(field.name.clone());
                    inferred.entry(field.name.clone()).or_insert(("text", true));
                } else {
                    inferred.entry(field.name.clone()).or_insert((es, false));
                }
            }
        }
    }

    for name in &text_fields {
        let entry = inferred.entry(name.clone()).or_insert(("text", false));
        if entry.0 == "keyword" {
            // Seen in both inverted index and string filter columns: expose
            // as `text` with a `.keyword` subfield, matching Elasticsearch.
            *entry = ("text", true);
        }
    }

    for (name, (es, has_kw)) in inferred {
        if props.contains_key(&name) || name.starts_with("__type__") {
            continue;
        }
        let mut entry = Map::new();
        entry.insert("type".into(), json!(es));
        if es == "text" && has_kw {
            entry.insert(
                "fields".into(),
                json!({"keyword": {"type": "keyword", "ignore_above": 256}}),
            );
        }
        props.insert(name, Value::Object(entry));
    }
}

pub(crate) fn merged_properties(
    index: &str,
    tenant: &str,
    state: &AppState,
) -> Result<Map<String, Value>, OsError> {
    let mut props = properties(&schema(index, tenant, state)?);
    infer_properties_into(index, tenant, state, &mut props);
    Ok(props)
}

fn index_aliases_map(index: &str, tenant: &str, state: &AppState) -> Map<String, Value> {
    let mut out = Map::new();
    let aliases = state
        .controller
        .lock()
        .unwrap()
        .list_aliases(tenant)
        .unwrap_or_default();
    for (alias, targets) in aliases {
        if targets.iter().any(|t| t == index) {
            out.insert(alias, json!({}));
        }
    }
    out
}

pub(crate) fn get(index: &str, tenant: &str, state: &AppState) -> Done {
    let props = merged_properties(index, tenant, state)?;
    let aliases = index_aliases_map(index, tenant, state);
    Ok((
        200,
        json!({index: {"aliases": aliases, "mappings": {"properties": props}, "settings": settings(index)}}),
    ))
}

pub(crate) fn get_mapping(index: &str, tenant: &str, state: &AppState) -> Done {
    if index.is_empty() {
        return get_all_mappings(tenant, state);
    }
    if let Some(targets) = crate::opensearch_multi::resolve_pattern_or_alias(index, tenant, state) {
        let mut out = Map::new();
        for target in targets {
            if let Ok(props) = merged_properties(&target, tenant, state) {
                out.insert(target, json!({"mappings": {"properties": props}}));
            }
        }
        return Ok((200, Value::Object(out)));
    }
    let props = merged_properties(index, tenant, state)?;
    Ok((200, json!({index: {"mappings": {"properties": props}}})))
}

pub(crate) fn get_all_mappings(tenant: &str, state: &AppState) -> Done {
    let mut out = Map::new();
    for name in visible_tenant_namespaces(tenant, state) {
        if let Ok(props) = merged_properties(&name, tenant, state) {
            out.insert(name, json!({"mappings": {"properties": props}}));
        }
    }
    Ok((200, Value::Object(out)))
}

fn glob_match(pattern: &str, text: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_p, mut star_t) = (None::<usize>, 0usize);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_p = Some(pi);
            pi += 1;
            star_t = ti;
        } else if let Some(sp) = star_p {
            pi = sp + 1;
            star_t += 1;
            ti = star_t;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

fn matches_field_patterns(name: &str, patterns: &[String]) -> bool {
    if patterns.is_empty() {
        return true;
    }
    patterns.iter().any(|pat| glob_match(pat, name))
}

fn parse_field_patterns(body: &Map<String, Value>, params: &Map<String, Value>) -> Vec<String> {
    let mut patterns = Vec::new();
    if let Some(v) = params.get("fields").or_else(|| body.get("fields")) {
        match v {
            Value::String(s) => {
                for p in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                    patterns.push(p.to_string());
                }
            }
            Value::Array(arr) => {
                for item in arr {
                    if let Some(s) = item.as_str().map(str::trim).filter(|p| !p.is_empty()) {
                        patterns.push(s.to_string());
                    }
                }
            }
            _ => {}
        }
    }
    patterns
}

/// `GET|POST /[index]/_field_caps` (#706): reports field types, searchability,
/// and aggregatability across visible namespaces for Grafana autocomplete and
/// time-field discovery.
pub(crate) fn field_caps(
    index: &str,
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Done {
    let patterns = parse_field_patterns(body, params);
    let targets: Vec<String> = if index.is_empty() {
        visible_tenant_namespaces(tenant, state)
    } else if let Some(resolved) =
        crate::opensearch_multi::resolve_pattern_or_alias(index, tenant, state)
    {
        resolved
    } else {
        // Verify index exists (404 if absent).
        schema(index, tenant, state)?;
        vec![index.to_string()]
    };

    let mut fields: BTreeMap<String, Map<String, Value>> = BTreeMap::new();
    let mut record = |name: &str, es_type: &str, searchable: bool, aggregatable: bool| {
        if !matches_field_patterns(name, &patterns) {
            return;
        }
        let by_type = fields.entry(name.to_string()).or_default();
        by_type.entry(es_type.to_string()).or_insert_with(|| {
            json!({
                "type": es_type,
                "searchable": searchable,
                "aggregatable": aggregatable,
            })
        });
    };

    record("_id", "_id", true, false);
    record("_index", "_index", true, true);
    record("_source", "_source", false, false);

    for target in &targets {
        let Ok(props) = merged_properties(target, tenant, state) else {
            continue;
        };
        for (name, spec) in props {
            let Some(obj) = spec.as_object() else {
                continue;
            };
            let es = obj.get("type").and_then(Value::as_str).unwrap_or("keyword");
            let aggregatable = !matches!(es, "text" | "knn_vector");
            record(&name, es, true, aggregatable);
            if let Some(subs) = obj.get("fields").and_then(Value::as_object) {
                for (sub_name, sub_spec) in subs {
                    let sub_es = sub_spec
                        .get("type")
                        .and_then(Value::as_str)
                        .unwrap_or("keyword");
                    let sub_agg = !matches!(sub_es, "text" | "knn_vector");
                    record(&format!("{name}.{sub_name}"), sub_es, true, sub_agg);
                }
            }
        }
    }

    let fields_json: Map<String, Value> = fields
        .into_iter()
        .map(|(k, v)| (k, Value::Object(v)))
        .collect();
    Ok((
        200,
        json!({
            "indices": targets,
            "fields": fields_json,
        }),
    ))
}

fn format_bytes_human(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * KB;
    const GB: u64 = 1024 * MB;
    if bytes >= GB {
        format!("{:.1}gb", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.1}mb", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.1}kb", bytes as f64 / KB as f64)
    } else {
        format!("{bytes}b")
    }
}

/// `GET /_cat/indices[/{index}]` (#706): returns either JSON (`?format=json`)
/// or an aligned plain-text table (`?v` includes column headers), filtered to
/// the caller's authorized namespaces.
pub(crate) fn cat_indices(
    index: &str,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<(u16, String, &'static str), OsError> {
    let targets: Vec<String> = if index.is_empty() {
        visible_tenant_namespaces(tenant, state)
    } else if let Some(resolved) =
        crate::opensearch_multi::resolve_pattern_or_alias(index, tenant, state)
    {
        resolved
    } else {
        schema(index, tenant, state)?;
        vec![index.to_string()]
    };

    let mut rows = Vec::with_capacity(targets.len());
    for name in targets {
        let id = NamespaceId(crate::tenant_namespace(tenant, &name));
        let manifest = state
            .ensure_query_manifest_fresh(&id, None)
            .ok()
            .and_then(|()| state.indexer.manifest_shared(&id))
            .map(|m| match state.indexer.shard_count(&id) {
                Some(_) => state.sharded_view(&id, m),
                None => m,
            });
        let docs: u64 = manifest
            .as_ref()
            .map(|m| m.segments.iter().map(|s| s.doc_count as u64).sum())
            .unwrap_or(0)
            + state.indexer.pending_doc_count(&id) as u64;
        let bytes: u64 = manifest
            .as_ref()
            .map(|m| {
                m.segments
                    .iter()
                    .map(|s| {
                        let dir = m.segment_dir(&state.data_dir, &id, &s.segment_id);
                        std::fs::read_dir(&dir)
                            .ok()
                            .map(|rd| {
                                rd.filter_map(Result::ok)
                                    .filter_map(|e| e.metadata().ok().map(|m| m.len()))
                                    .sum::<u64>()
                            })
                            .unwrap_or(0)
                    })
                    .sum()
            })
            .unwrap_or(0);
        let size = format_bytes_human(bytes);
        rows.push((name, docs, size));
    }

    let wants_json = params
        .get("format")
        .and_then(Value::as_str)
        .is_some_and(|f| f.eq_ignore_ascii_case("json"));
    if wants_json {
        let body: Vec<Value> = rows
            .into_iter()
            .map(|(name, docs, size)| {
                json!({
                    "health": "green",
                    "status": "open",
                    "index": name,
                    "uuid": name,
                    "pri": "1",
                    "rep": "0",
                    "docs.count": docs.to_string(),
                    "docs.deleted": "0",
                    "store.size": size,
                    "pri.store.size": size,
                })
            })
            .collect();
        return Ok((200, Value::Array(body).to_string(), "application/json"));
    }

    let verbose = params.contains_key("v");
    let mut text = String::new();
    if verbose {
        text.push_str(
            "health status index                uuid                 pri rep docs.count docs.deleted store.size pri.store.size\n",
        );
    }
    for (name, docs, size) in rows {
        text.push_str(&format!(
            "green  open   {name:<20} {name:<20}   1   0 {docs:>10}            0 {size:>10} {size:>14}\n"
        ));
    }
    Ok((200, text, "text/plain; charset=UTF-8"))
}

// ── Namespace aliases (#707) ─────────────────────────────────────────────────

fn validate_alias_name(alias: &str) -> Result<(), OsError> {
    if alias.is_empty()
        || alias.starts_with(['_', '-', '.'])
        || alias.contains(['/', '\\', '*', '?', ',', ' '])
        || alias.contains("..")
    {
        return Err(OsError {
            status: 400,
            kind: "invalid_alias_name_exception",
            reason: format!("Invalid alias name [{alias}]"),
        });
    }
    Ok(())
}

/// `GET /_aliases`, `GET /_alias/{alias}`, `GET /{index}/_alias[/{alias}]` (#707).
pub(crate) fn get_aliases(
    index_expr: &str,
    alias_filter: &str,
    tenant: &str,
    state: &AppState,
) -> Done {
    let visible = visible_tenant_namespaces(tenant, state);
    let aliases = state
        .controller
        .lock()
        .unwrap()
        .list_aliases(tenant)
        .map_err(|e| OsError {
            status: 500,
            kind: "exception",
            reason: e.to_string(),
        })?;

    let targets: Vec<String> = if index_expr.is_empty() {
        visible
    } else if kosha_core::pattern::is_pattern_expr(index_expr) || aliases.contains_key(index_expr) {
        kosha_core::pattern::resolve_index_expression(index_expr, &visible, &aliases)
    } else {
        schema(index_expr, tenant, state)?;
        vec![index_expr.to_string()]
    };

    let alias_patterns: Vec<&str> = if alias_filter.is_empty() {
        Vec::new()
    } else {
        alias_filter
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect()
    };

    let mut out = Map::new();
    let mut matched_any_alias = false;
    for target in targets {
        let mut entry_aliases = Map::new();
        for (alias_name, mapped) in &aliases {
            if !mapped.iter().any(|m| m == &target) {
                continue;
            }
            if !alias_patterns.is_empty()
                && !alias_patterns
                    .iter()
                    .any(|p| kosha_core::pattern::glob_matches(p, alias_name))
            {
                continue;
            }
            entry_aliases.insert(alias_name.clone(), json!({}));
            matched_any_alias = true;
        }
        if alias_patterns.is_empty() || !entry_aliases.is_empty() {
            out.insert(target, json!({"aliases": entry_aliases}));
        }
    }

    if !alias_patterns.is_empty() && !matched_any_alias {
        return Err(OsError {
            status: 404,
            kind: "alias_not_found_exception",
            reason: format!("alias [{alias_filter}] missing"),
        });
    }
    Ok((200, Value::Object(out)))
}

/// `HEAD /_alias/{alias}` and `HEAD /{index}/_alias/{alias}` (#707).
pub(crate) fn head_alias(
    index_expr: &str,
    alias_filter: &str,
    tenant: &str,
    state: &AppState,
) -> u16 {
    match get_aliases(index_expr, alias_filter, tenant, state) {
        Ok((_, Value::Object(m))) if !m.is_empty() => 200,
        _ => 404,
    }
}

/// `PUT|POST /{index}/_alias/{alias}` (#707).
pub(crate) fn put_alias(index_expr: &str, alias: &str, tenant: &str, state: &AppState) -> Done {
    validate_alias_name(alias)?;
    let targets = if kosha_core::pattern::is_pattern_expr(index_expr) {
        let resolved = crate::opensearch_multi::resolve_targets(index_expr, tenant, state);
        if resolved.is_empty() {
            return Err(not_found(index_expr));
        }
        resolved
    } else {
        crate::opensearch_docs::check_index(index_expr, tenant, state)?;
        schema(index_expr, tenant, state)?;
        vec![index_expr.to_string()]
    };
    let mut ctrl = state.controller.lock().unwrap();
    for ns in &targets {
        ctrl.add_alias(tenant, alias, ns).map_err(|e| OsError {
            status: 500,
            kind: "exception",
            reason: e.to_string(),
        })?;
    }
    Ok((200, json!({"acknowledged": true})))
}

/// `DELETE /{index}/_alias/{alias}` (#707).
pub(crate) fn delete_alias(index_expr: &str, alias: &str, tenant: &str, state: &AppState) -> Done {
    let targets = if kosha_core::pattern::is_pattern_expr(index_expr) {
        crate::opensearch_multi::resolve_targets(index_expr, tenant, state)
    } else {
        crate::opensearch_docs::check_index(index_expr, tenant, state)?;
        vec![index_expr.to_string()]
    };
    let mut ctrl = state.controller.lock().unwrap();
    let mut removed = false;
    for ns in &targets {
        if ctrl.remove_alias(tenant, alias, ns).map_err(|e| OsError {
            status: 500,
            kind: "exception",
            reason: e.to_string(),
        })? {
            removed = true;
        }
    }
    if !removed {
        return Err(OsError {
            status: 404,
            kind: "alias_not_found_exception",
            reason: format!("aliases [{alias}] missing"),
        });
    }
    Ok((200, json!({"acknowledged": true})))
}

fn string_list_field(obj: &Map<String, Value>, single: &str, plural: &str) -> Vec<String> {
    let mut out = Vec::new();
    for key in [single, plural] {
        match obj.get(key) {
            Some(Value::String(s)) if !s.is_empty() => out.push(s.clone()),
            Some(Value::Array(arr)) => {
                for item in arr {
                    if let Some(s) = item.as_str().filter(|s| !s.is_empty()) {
                        out.push(s.to_string());
                    }
                }
            }
            _ => {}
        }
    }
    out
}

/// `POST /_aliases` (#707): atomic `add` / `remove` / `remove_index` actions
/// scoped strictly to the caller's tenant and authorized namespaces.
pub(crate) fn update_aliases(body: &Map<String, Value>, tenant: &str, state: &AppState) -> Done {
    let Some(actions) = body.get("actions").and_then(Value::as_array) else {
        return Err(crate::opensearch_routes::bad_request(
            "POST /_aliases requires an 'actions' array",
        ));
    };

    enum AliasOp {
        Add { alias: String, ns: String },
        Remove { alias: String, ns: String },
        RemoveIndex { ns: String },
    }

    let visible = visible_tenant_namespaces(tenant, state);
    let existing_aliases = state
        .controller
        .lock()
        .unwrap()
        .list_aliases(tenant)
        .unwrap_or_default();

    let mut ops = Vec::new();
    for action in actions {
        let Some(action_obj) = action.as_object() else {
            return Err(crate::opensearch_routes::bad_request(
                "each action in 'actions' must be a JSON object",
            ));
        };
        if action_obj.len() != 1 {
            return Err(crate::opensearch_routes::bad_request(
                "each action in 'actions' must have exactly one key ('add', 'remove', or 'remove_index')",
            ));
        }
        let (kind, spec) = action_obj.iter().next().unwrap();
        let Some(spec_obj) = spec.as_object() else {
            return Err(crate::opensearch_routes::bad_request(format!(
                "alias action '{kind}' body must be a JSON object"
            )));
        };
        let raw_indices = string_list_field(spec_obj, "index", "indices");
        if raw_indices.is_empty() {
            return Err(crate::opensearch_routes::bad_request(format!(
                "alias action '{kind}' requires 'index' or 'indices'"
            )));
        }
        let mut resolved_indices = Vec::new();
        for idx in &raw_indices {
            if kosha_core::pattern::is_pattern_expr(idx) {
                let matched =
                    kosha_core::pattern::resolve_index_expression(idx, &visible, &existing_aliases);
                resolved_indices.extend(matched);
            } else {
                crate::opensearch_docs::check_index(idx, tenant, state)?;
                if kind == "add" {
                    schema(idx, tenant, state)?;
                }
                resolved_indices.push(idx.clone());
            }
        }

        match kind.as_str() {
            "add" => {
                let alias_names = string_list_field(spec_obj, "alias", "aliases");
                if alias_names.is_empty() {
                    return Err(crate::opensearch_routes::bad_request(
                        "alias action 'add' requires 'alias' or 'aliases'",
                    ));
                }
                for alias in &alias_names {
                    validate_alias_name(alias)?;
                    for ns in &resolved_indices {
                        ops.push(AliasOp::Add {
                            alias: alias.clone(),
                            ns: ns.clone(),
                        });
                    }
                }
            }
            "remove" => {
                let alias_names = string_list_field(spec_obj, "alias", "aliases");
                if alias_names.is_empty() {
                    return Err(crate::opensearch_routes::bad_request(
                        "alias action 'remove' requires 'alias' or 'aliases'",
                    ));
                }
                for alias in &alias_names {
                    for ns in &resolved_indices {
                        ops.push(AliasOp::Remove {
                            alias: alias.clone(),
                            ns: ns.clone(),
                        });
                    }
                }
            }
            "remove_index" => {
                for ns in &resolved_indices {
                    ops.push(AliasOp::RemoveIndex { ns: ns.clone() });
                }
            }
            other => {
                return Err(crate::opensearch_routes::bad_request(format!(
                    "unsupported alias action '{other}'"
                )));
            }
        }
    }

    // Apply all validated alias mutations under one lock for atomic visibility.
    let mut ctrl = state.controller.lock().unwrap();
    for op in ops {
        match op {
            AliasOp::Add { alias, ns } => {
                ctrl.add_alias(tenant, &alias, &ns).map_err(|e| OsError {
                    status: 500,
                    kind: "exception",
                    reason: e.to_string(),
                })?;
            }
            AliasOp::Remove { alias, ns } => {
                ctrl.remove_alias(tenant, &alias, &ns)
                    .map_err(|e| OsError {
                        status: 500,
                        kind: "exception",
                        reason: e.to_string(),
                    })?;
            }
            AliasOp::RemoveIndex { ns } => {
                ctrl.remove_aliases_for_namespace(tenant, &ns)
                    .map_err(|e| OsError {
                        status: 500,
                        kind: "exception",
                        reason: e.to_string(),
                    })?;
            }
        }
    }
    Ok((200, json!({"acknowledged": true})))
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
        assert!(stop(json!("_klingon_")).is_err());
        let sinhala_sw = stop(json!("_sinhala_")).unwrap().unwrap();
        assert_eq!(
            sinhala_sw["fields"]["t"]["analyzer"],
            json!(["standard", "stop_sinhala"])
        );
        let tamil_sw = stop(json!("_tamil_")).unwrap().unwrap();
        assert_eq!(
            tamil_sw["fields"]["t"]["analyzer"],
            json!(["standard", "stop_tamil"])
        );
        let none = stop(json!("_none_")).unwrap().unwrap();
        assert_eq!(none["fields"]["t"]["stopwords"], json!([]));
        let english = stop(json!("_english_")).unwrap().unwrap();
        assert!(english["fields"]["t"].get("stopwords").is_none());
    }

    #[test]
    fn language_analyzers_and_filters_translate_in_mappings() {
        let mappings = json!({"properties": {
            "title_si": {"type": "text", "analyzer": "sinhala"},
            "title_ta": {"type": "text", "analyzer": "tamil_custom"},
            "body_si": {"type": "text", "analyzer": "si_custom"}
        }});
        let settings = json!({"analysis": {
            "filter": {
                "si_stop": {"type": "stop", "stopwords": "_sinhala_"},
                "si_stem": {"type": "stemmer", "language": "sinhala"}
            },
            "analyzer": {
                "tamil_custom": {"type": "tamil", "stopwords": ["ஒரு"]},
                "si_custom": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "si_stop", "si_stem"]}
            }
        }});
        let schema = schema_from_mappings(Some(&mappings), Some(&settings))
            .unwrap()
            .unwrap();
        assert_eq!(schema["fields"]["title_si"]["analyzer"], json!(["sinhala"]));
        assert_eq!(schema["fields"]["title_ta"]["analyzer"], json!(["tamil"]));
        assert_eq!(schema["fields"]["title_ta"]["stopwords"], json!(["ஒரு"]));
        assert_eq!(
            schema["fields"]["body_si"]["analyzer"],
            json!(["standard", "lowercase", "stop_sinhala", "stem_sinhala"])
        );
    }

    #[test]
    fn edge_ngram_filter_and_tokenizer_translate_in_mappings() {
        let mappings = json!({"properties": {
            "name": {"type": "text", "analyzer": "autocomplete", "search_analyzer": "standard"},
            "tag": {"type": "text", "analyzer": "tok_ac"}
        }});
        let settings = json!({"analysis": {
            "filter": {
                "ac_filter": {"type": "edge_ngram", "min_gram": 2, "max_gram": 15}
            },
            "tokenizer": {
                "ac_tok": {"type": "edge_ngram", "min_gram": 1, "max_gram": 12, "token_chars": ["letter", "digit"]}
            },
            "analyzer": {
                "autocomplete": {"type": "custom", "tokenizer": "standard", "filter": ["lowercase", "asciifolding", "ac_filter"]},
                "tok_ac": {"type": "custom", "tokenizer": "ac_tok", "filter": ["lowercase"]}
            }
        }});
        let schema = schema_from_mappings(Some(&mappings), Some(&settings))
            .unwrap()
            .unwrap();
        assert_eq!(
            schema["fields"]["name"]["analyzer"],
            json!(["standard", "lowercase", "asciifolding", "edge_ngram:2:15"])
        );
        assert_eq!(
            schema["fields"]["tag"]["analyzer"],
            json!(["standard@2", "lowercase", "edge_ngram:1:12"])
        );
    }

    #[test]
    fn multilingual_documented_examples_end_to_end_http() {
        use std::collections::HashMap;
        let dir = crate::tests::test_dir();
        let state = AppState::new(dir);
        let call = |line: &str, body: Value| -> (u16, Value) {
            let raw = serde_json::to_vec(&body).unwrap();
            let resp = crate::http_routes::route(
                &format!("{line} HTTP/1.1\r\n"),
                &HashMap::new(),
                &raw,
                "acme",
                &state,
            );
            let status: u16 = resp.get(9..12).and_then(|c| c.parse().ok()).unwrap_or(0);
            let body_str = resp.split("\r\n\r\n").nth(1).unwrap_or("");
            let parsed = serde_json::from_str(body_str)
                .unwrap_or_else(|e| panic!("status={status} non-JSON ({e}): {body_str}"));
            (status, parsed)
        };

        // Exact schema example from docs/reference/features.md ("Multilingual and mixed-script text").
        let (st, _) = call(
            "POST /v1/namespaces",
            json!({
                "namespace": "catalog",
                "schema": {
                    "fields": {
                        "title_en": {"analyzer": ["english"]},
                        "title_si": {"analyzer": ["sinhala"]},
                        "title_ta": {"analyzer": ["tamil"]},
                        "body":     {"analyzer": ["standard@2", "lowercase", "asciifolding"]}
                    },
                    "default_analyzer": ["standard@2", "lowercase", "asciifolding"]
                }
            }),
        );
        assert_eq!(st, 200);

        let (st, _) = call(
            "POST /v1/namespaces/catalog/documents",
            json!({
                "documents": [
                    {"id": "si-1", "fields": [{"name": "title_si", "field_type": "Text", "value": "නගර ආහාර"}]},
                    {"id": "ta-1", "fields": [{"name": "title_ta", "field_type": "Text", "value": "உணவு கடை"}]},
                    {"id": "en-1", "fields": [{"name": "title_en", "field_type": "Text", "value": "running recipes"}]},
                    {"id": "mix-1", "fields": [{"name": "body", "field_type": "Text", "value": "Café Kōttu කොත්තු கொத்து"}]}
                ]
            }),
        );
        assert_eq!(st, 200);

        // Verify both strong (unindexed tail) and eventual (flushed segment) paths.
        for consistency in ["strong", "eventual"] {
            if consistency == "eventual" {
                let (st, _) = call("POST /v1/namespaces/catalog/flush", json!({}));
                assert_eq!(st, 200);
            }
            for (q, expected) in [
                ("නගරයේ සහ ආහාරය", "si-1"),
                ("உணவுகள் மற்றும் கடைகள்", "ta-1"),
                ("the running recipe", "en-1"),
                ("cafe kottu කොත්තු", "mix-1"),
            ] {
                let (st, resp) = call(
                    "POST /v1/namespaces/catalog/search",
                    json!({
                        "query_text": q,
                        "fields": ["title_en^2", "title_si^2", "title_ta^2", "body"],
                        "max_results": 10,
                        "consistency": consistency
                    }),
                );
                assert_eq!(st, 200, "query {q:?} ({consistency}): {resp}");
                let hits = resp["results"].as_array().unwrap();
                assert_eq!(
                    hits.first().and_then(|h| h["doc_id"].as_str()),
                    Some(expected),
                    "query {q:?} ({consistency}): {resp}"
                );
            }
        }
    }
}
