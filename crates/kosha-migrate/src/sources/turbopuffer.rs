//! Turbopuffer source connector, namespace enumerator, and schema mapper (#964).
//!
//! Supports:
//! - Enumerating namespaces via `GET /v1/namespaces` with `prefix` and explicit
//!   namespace filters.
//! - Fetching namespace metadata/schema (`GET /v1/namespaces/{ns}/metadata` and
//!   `GET /v1/namespaces/{ns}/schema`) and translating vector dimensions,
//!   distance metrics, `full_text_search` settings (language, stemming,
//!   stopwords, tokenizer, ascii_folding), and attribute types into Kosha's
//!   `NamespaceSchema`.
//! - Exporting rows via `GET /v1/namespaces/{ns}` (paginated cursor export) or
//!   `POST /v1/namespaces/{ns}/query` (`rank_by: ["id", "asc"]` ID-range
//!   pagination) with parallel ID-range partitions and checkpoint/resume.
//! - Incremental catch-up via `--since-field` / `--since-value` watermark
//!   filters.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::RwLock;
use std::time::Duration;

use kosha_core::analysis::{stopwords_for, AnalyzerSpec, STEM_LANGUAGES};
use kosha_core::{Document, DocumentId, Field, FieldType, NamespaceSchema};
use rand::Rng;
use reqwest::blocking::Client as HttpClient;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::connector::{
    FieldMappingInfo, InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError,
    SourceConnector,
};
use crate::schema::{
    field_schema_for, infer_json_value_type, json_value_to_fields, FieldMappingConfig,
};

/// Default Turbopuffer API base URL.
pub const DEFAULT_TURBOPUFFER_URL: &str = "https://api.turbopuffer.com";

/// How `TurbopufferConnector` reads rows from a namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum TurbopufferScanMode {
    /// Use `query` (`rank_by: ["id", "asc"]`) when partitioned or when
    /// `since_field` is set; otherwise try `export` (`GET /v1/namespaces/{ns}`)
    /// and fall back to `query` on HTTP 404/405.
    #[default]
    Auto,
    /// Always use `GET /v1/namespaces/{ns}?cursor=...` export endpoint.
    Export,
    /// Always use `POST /v1/namespaces/{ns}/query` with `rank_by: ["id", "asc"]`.
    Query,
}

impl TurbopufferScanMode {
    pub fn parse(raw: &str) -> Result<Self, MigrateError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "export" => Ok(Self::Export),
            "query" => Ok(Self::Query),
            other => Err(MigrateError::Config(format!(
                "unsupported --tpuf-mode {other:?}; expected auto, export, or query"
            ))),
        }
    }
}

/// Configuration for `TurbopufferConnector`.
#[derive(Debug, Clone)]
pub struct TurbopufferConfig {
    pub base_url: String,
    pub api_key: Option<String>,
    pub namespace: String,
    pub partitions: usize,
    pub page_size: usize,
    pub since_field: Option<String>,
    pub since_value: Option<Value>,
    pub scan_mode: TurbopufferScanMode,
    pub timeout: Duration,
    pub max_retries: u32,
    pub base_backoff: Duration,
    pub max_backoff: Duration,
}

impl TurbopufferConfig {
    pub fn new(base_url: impl Into<String>, namespace: impl Into<String>) -> Self {
        let base = base_url.into();
        let trimmed = base.trim().trim_end_matches('/');
        let base_url = if trimmed.is_empty() {
            DEFAULT_TURBOPUFFER_URL.to_string()
        } else {
            trimmed.to_string()
        };
        Self {
            base_url,
            api_key: None,
            namespace: namespace.into(),
            partitions: 1,
            page_size: 1000,
            since_field: None,
            since_value: None,
            scan_mode: TurbopufferScanMode::Auto,
            timeout: Duration::from_secs(120),
            max_retries: 6,
            base_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(15),
        }
    }
}

/// Parse a CLI `--since-value` string into a typed JSON value (integer, float,
/// boolean, or string) so Turbopuffer range filters match numeric timestamps
/// and ISO-8601 strings accurately.
pub fn parse_watermark_value(raw: &str) -> Value {
    let trimmed = raw.trim();
    if let Ok(i) = trimmed.parse::<i64>() {
        return Value::Number(i.into());
    }
    if let Ok(u) = trimmed.parse::<u64>() {
        return Value::Number(u.into());
    }
    if let Ok(f) = trimmed.parse::<f64>() {
        if let Some(n) = serde_json::Number::from_f64(f) {
            return Value::Number(n);
        }
    }
    if trimmed.eq_ignore_ascii_case("true") {
        return Value::Bool(true);
    }
    if trimmed.eq_ignore_ascii_case("false") {
        return Value::Bool(false);
    }
    Value::String(trimmed.to_string())
}

/// Low-level HTTP client for the Turbopuffer API with retry/backoff on
/// 429/503/5xx.
#[derive(Clone)]
pub struct TurbopufferHttpClient {
    http: HttpClient,
    base_url: String,
    api_key: Option<String>,
    max_retries: u32,
    base_backoff: Duration,
    max_backoff: Duration,
}

impl TurbopufferHttpClient {
    pub fn new(
        base_url: impl Into<String>,
        api_key: Option<String>,
        timeout: Duration,
        max_retries: u32,
        base_backoff: Duration,
        max_backoff: Duration,
    ) -> Result<Self, MigrateError> {
        let http = HttpClient::builder()
            .timeout(timeout)
            .build()
            .map_err(|e| MigrateError::Source(format!("build HTTP client: {e}")))?;
        Ok(Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            api_key,
            max_retries,
            base_backoff,
            max_backoff,
        })
    }

    /// Execute an HTTP request against Turbopuffer and return `(status_code, body)`.
    fn request_raw(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), MigrateError> {
        let url = format!("{}{}", self.base_url, path);

        for attempt in 0..=self.max_retries {
            let mut req = self
                .http
                .request(method.clone(), &url)
                .header("accept", "application/json");
            if let Some(key) = &self.api_key {
                req = req.header("authorization", format!("Bearer {key}"));
            }
            if let Some(b) = body {
                req = req.header("content-type", "application/json").json(b);
            }

            match req.send() {
                Ok(resp) => {
                    let status = resp.status();
                    let retry_after = resp
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .map(Duration::from_secs);
                    let text = resp.text().unwrap_or_default();

                    if status.is_success() {
                        let parsed = if text.trim().is_empty() {
                            Value::Null
                        } else {
                            serde_json::from_str(&text).map_err(|e| {
                                MigrateError::Source(format!(
                                    "{method} {path}: invalid JSON response: {e}"
                                ))
                            })?
                        };
                        return Ok((status.as_u16(), parsed));
                    }

                    let code = status.as_u16();
                    let retryable = matches!(code, 408 | 429 | 500 | 502 | 503 | 504);
                    if retryable && attempt < self.max_retries {
                        let delay = retry_after.unwrap_or_else(|| {
                            jittered_backoff(attempt, self.base_backoff, self.max_backoff)
                        });
                        std::thread::sleep(delay);
                        continue;
                    }

                    let parsed = serde_json::from_str::<Value>(&text)
                        .unwrap_or(Value::String(text.chars().take(400).collect()));
                    return Ok((code, parsed));
                }
                Err(e) => {
                    if attempt < self.max_retries {
                        let delay = jittered_backoff(attempt, self.base_backoff, self.max_backoff);
                        std::thread::sleep(delay);
                        continue;
                    }
                    return Err(MigrateError::Source(format!(
                        "{method} {path} transport error after {} retries: {e}",
                        self.max_retries
                    )));
                }
            }
        }

        Err(MigrateError::Source(format!(
            "{method} {path} exhausted retries"
        )))
    }

    fn request_ok(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, MigrateError> {
        let (status, val) = self.request_raw(method.clone(), path, body)?;
        if (200..300).contains(&status) {
            Ok(val)
        } else {
            let msg = val
                .get("error")
                .and_then(|e| e.as_str())
                .or_else(|| val.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| val.to_string());
            Err(MigrateError::Source(format!(
                "{method} {path} -> HTTP {status}: {msg}"
            )))
        }
    }

    /// Enumerate namespaces via `GET /v1/namespaces` with optional `prefix` and
    /// cursor pagination.
    pub fn list_namespaces(
        &self,
        prefix: Option<&str>,
        explicit_filter: &[String],
    ) -> Result<Vec<String>, MigrateError> {
        let filter_set: BTreeSet<&str> = explicit_filter
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();

        // If explicit namespaces were provided without a prefix, return them
        // directly in deterministic order without requiring list permission.
        if !filter_set.is_empty() && prefix.is_none_or(|p| p.trim().is_empty()) {
            return Ok(filter_set.into_iter().map(str::to_string).collect());
        }

        let mut namespaces = Vec::new();
        let mut cursor: Option<String> = None;
        let clean_prefix = prefix.map(str::trim).filter(|p| !p.is_empty());

        loop {
            let mut query_parts = Vec::new();
            if let Some(p) = clean_prefix {
                query_parts.push(format!("prefix={}", urlencoding::encode(p)));
            }
            if let Some(c) = &cursor {
                query_parts.push(format!("cursor={}", urlencoding::encode(c)));
            }
            let path = if query_parts.is_empty() {
                "/v1/namespaces".to_string()
            } else {
                format!("/v1/namespaces?{}", query_parts.join("&"))
            };

            let resp = self.request_ok(Method::GET, &path, None)?;
            let items = resp
                .get("namespaces")
                .and_then(|v| v.as_array())
                .ok_or_else(|| {
                    MigrateError::Source(format!(
                        "GET {path}: expected `namespaces` array in response"
                    ))
                })?;

            for item in items {
                let id = item
                    .as_str()
                    .or_else(|| item.get("id").and_then(|v| v.as_str()))
                    .or_else(|| item.get("name").and_then(|v| v.as_str()));
                if let Some(ns) = id {
                    if let Some(p) = clean_prefix {
                        if !ns.starts_with(p) {
                            continue;
                        }
                    }
                    if !filter_set.is_empty() && !filter_set.contains(ns) {
                        continue;
                    }
                    namespaces.push(ns.to_string());
                }
            }

            let next = resp
                .get("next_cursor")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            if next.is_none() || next == cursor {
                break;
            }
            cursor = next;
        }

        Ok(namespaces)
    }
}

/// Convenience wrapper for listing Turbopuffer namespaces without building a
/// full per-namespace `TurbopufferConnector`.
pub fn list_turbopuffer_namespaces(
    base_url: &str,
    api_key: Option<String>,
    prefix: Option<&str>,
    explicit_namespaces: &[String],
    timeout: Duration,
) -> Result<Vec<String>, MigrateError> {
    let base = if base_url.trim().is_empty() {
        DEFAULT_TURBOPUFFER_URL
    } else {
        base_url.trim()
    };
    let client = TurbopufferHttpClient::new(
        base,
        api_key,
        timeout,
        6,
        Duration::from_millis(250),
        Duration::from_secs(15),
    )?;
    client.list_namespaces(prefix, explicit_namespaces)
}

/// Parsed Turbopuffer namespace metadata + schema.
#[derive(Debug, Clone, Default)]
pub struct TurbopufferMetadata {
    pub approx_row_count: Option<u64>,
    pub approx_logical_bytes: Option<u64>,
    pub dimensions: Option<u32>,
    pub distance_metric: Option<String>,
    pub schema: BTreeMap<String, Value>,
}

/// Full-text search configuration parsed from a Turbopuffer attribute schema.
#[derive(Debug, Clone, Default)]
struct TpufFtsConfig {
    language: String,
    stemming: bool,
    remove_stopwords: bool,
    custom_stopwords: Option<Vec<String>>,
    tokenizer: String,
    case_sensitive: bool,
    ascii_folding: bool,
    max_token_length: Option<u32>,
}

impl TpufFtsConfig {
    fn from_value(v: &Value) -> Option<Self> {
        match v {
            Value::Bool(false) | Value::Null => None,
            Value::Bool(true) => Some(Self {
                language: "english".to_string(),
                stemming: false,
                remove_stopwords: true,
                custom_stopwords: None,
                tokenizer: "word_v3".to_string(),
                case_sensitive: false,
                ascii_folding: false,
                max_token_length: None,
            }),
            Value::Object(map) => {
                let language = map
                    .get("language")
                    .and_then(|x| x.as_str())
                    .unwrap_or("english")
                    .to_ascii_lowercase();
                let stemming = map
                    .get("stemming")
                    .and_then(|x| x.as_bool())
                    .unwrap_or(false);
                let mut remove_stopwords = map
                    .get("remove_stopwords")
                    .and_then(|x| x.as_bool())
                    .unwrap_or(true);
                let mut custom_stopwords = None;
                if let Some(sw) = map.get("stopwords") {
                    match sw {
                        Value::Bool(b) => remove_stopwords = *b,
                        Value::Array(arr) => {
                            let words: Vec<String> = arr
                                .iter()
                                .filter_map(|w| w.as_str().map(str::to_string))
                                .collect();
                            if !words.is_empty() {
                                remove_stopwords = true;
                                custom_stopwords = Some(words);
                            }
                        }
                        _ => {}
                    }
                }
                let tokenizer = map
                    .get("tokenizer")
                    .and_then(|x| x.as_str())
                    .unwrap_or("word_v3")
                    .to_ascii_lowercase();
                let case_sensitive = map
                    .get("case_sensitive")
                    .and_then(|x| x.as_bool())
                    .unwrap_or(false);
                let ascii_folding = map
                    .get("ascii_folding")
                    .or_else(|| map.get("remove_diacritics"))
                    .and_then(|x| x.as_bool())
                    .unwrap_or(false);
                let max_token_length = map
                    .get("max_token_length")
                    .and_then(|x| x.as_u64())
                    .map(|n| n as u32);
                Some(Self {
                    language,
                    stemming,
                    remove_stopwords,
                    custom_stopwords,
                    tokenizer,
                    case_sensitive,
                    ascii_folding,
                    max_token_length,
                })
            }
            _ => None,
        }
    }
}

/// Result of translating a Turbopuffer namespace metadata/schema to Kosha.
#[derive(Debug, Clone)]
pub struct TranslatedSchema {
    pub fields: Vec<FieldMappingInfo>,
    pub schema: NamespaceSchema,
    pub field_types: BTreeMap<String, FieldType>,
    pub warnings: Vec<String>,
}

/// Parse a Turbopuffer vector type string like `"[1536]f32"` or `"[768]f16"`.
pub fn parse_tpuf_vector_type(ty: &str) -> Option<u32> {
    let trimmed = ty.trim();
    if !trimmed.starts_with('[') {
        return None;
    }
    let close = trimmed.find(']')?;
    let dim_str = &trimmed[1..close];
    let elem = trimmed[close + 1..].trim().to_ascii_lowercase();
    if elem == "f32" || elem == "f16" || elem == "f64" || elem.is_empty() {
        dim_str.parse::<u32>().ok().filter(|&d| d > 0)
    } else {
        None
    }
}

/// Translate Turbopuffer namespace metadata + schema into Kosha's
/// `NamespaceSchema` and per-field mapping info.
pub fn translate_turbopuffer_schema(
    meta: &TurbopufferMetadata,
    mapping: &FieldMappingConfig,
) -> TranslatedSchema {
    let mut fields_info = Vec::new();
    let mut schema = mapping.explicit_schema.clone().unwrap_or_default();
    let mut field_types: BTreeMap<String, FieldType> = BTreeMap::new();
    let mut warnings = Vec::new();

    // Check top-level distance metric.
    if let Some(metric) = meta.distance_metric.as_deref() {
        check_distance_metric("vector", metric, &mut warnings);
    }

    // Ensure `id` is present as a Keyword field so Turbopuffer `id` filters and
    // deletes work seamlessly through the drop-in client adapter.
    if !mapping.exclude.contains("id") {
        schema
            .fields
            .entry("id".to_string())
            .or_insert_with(|| field_schema_for(FieldType::Keyword));
    }

    // If metadata has top-level `dimensions` and no `vector` entry in `schema`,
    // synthesize a `vector` attribute so vector dimensions are captured.
    let mut raw_schema = meta.schema.clone();
    if let Some(dims) = meta.dimensions {
        if dims > 0 && !raw_schema.contains_key("vector") {
            raw_schema.insert(
                "vector".to_string(),
                json!({
                    "type": format!("[{dims}]f32"),
                    "distance_metric": meta.distance_metric.clone().unwrap_or_else(|| "cosine_distance".to_string()),
                }),
            );
        }
    }

    for (src_name, attr_spec) in &raw_schema {
        if !mapping.should_include(src_name) {
            continue;
        }
        let target_name = mapping.target_name(src_name).to_string();

        let (raw_type, filterable, fts, attr_metric) = parse_attr_spec(attr_spec);
        if let Some(m) = attr_metric.as_deref() {
            check_distance_metric(src_name, m, &mut warnings);
        }

        let mut vector_dim: Option<usize> = None;
        let mut note: Option<String> = None;

        let inferred_type = if let Some(dims) = parse_tpuf_vector_type(&raw_type) {
            vector_dim = Some(dims as usize);
            FieldType::Vector
        } else {
            match raw_type.trim().to_ascii_lowercase().as_str() {
                "vector" => {
                    if let Some(d) = meta.dimensions {
                        vector_dim = Some(d as usize);
                    }
                    FieldType::Vector
                }
                "string" | "[]string" => {
                    if fts.is_some() {
                        FieldType::Text
                    } else {
                        FieldType::Keyword
                    }
                }
                "int" | "uint" | "i64" | "u64" | "i32" | "u32" | "[]int" | "[]uint" | "[]i64"
                | "[]u64" => FieldType::Integer,
                "float" | "f32" | "f64" | "[]float" | "[]f32" | "[]f64" => FieldType::Float,
                "bool" | "boolean" | "[]bool" => FieldType::Boolean,
                "uuid" | "[]uuid" => FieldType::Uuid,
                "datetime" | "timestamp" | "[]datetime" => FieldType::Date,
                other => {
                    note = Some(format!(
                        "unrecognized Turbopuffer type {other:?}; mapped to Keyword"
                    ));
                    warnings.push(format!(
                        "field {src_name:?}: unrecognized Turbopuffer type {other:?}; mapped to Keyword"
                    ));
                    FieldType::Keyword
                }
            }
        };

        let kosha_type = mapping
            .explicit_type(src_name, &target_name)
            .unwrap_or(inferred_type);

        let mut fs = field_schema_for(kosha_type);

        // Apply full_text_search analyzer settings when mapped to Text.
        if kosha_type == FieldType::Text {
            if let Some(fts_cfg) = &fts {
                let (analyzer, stopwords, fts_warnings) = translate_fts_analyzer(src_name, fts_cfg);
                warnings.extend(fts_warnings);
                fs.analyzer = analyzer;
                fs.stopwords = stopwords;
            }
        }

        // Apply `filterable: false` -> `indexed: Some(false)`.
        if filterable == Some(false) && kosha_type != FieldType::Vector && fts.is_none() {
            fs.indexed = Some(false);
            schema.honours_indexed = true;
            note = Some("filterable=false -> indexed=false".to_string());
        }

        if kosha_type == FieldType::Vector {
            if let Some(dim) = vector_dim {
                schema.vector_dims.insert(target_name.clone(), dim as u32);
            }
        }

        schema.fields.entry(target_name.clone()).or_insert(fs);
        field_types.insert(src_name.clone(), kosha_type);
        fields_info.push(FieldMappingInfo {
            source_name: src_name.clone(),
            target_name,
            source_type: raw_type,
            kosha_type,
            vector_dim,
            note,
        });
    }

    TranslatedSchema {
        fields: fields_info,
        schema,
        field_types,
        warnings,
    }
}

fn check_distance_metric(field_name: &str, metric: &str, warnings: &mut Vec<String>) {
    match metric.trim().to_ascii_lowercase().as_str() {
        "cosine_distance" | "cosine" => {}
        "euclidean_squared" | "l2" | "euclidean" => {
            warnings.push(format!(
                "vector field {field_name:?} uses Turbopuffer distance_metric {metric:?}; \
                 Kosha uses cosine distance — verify ranking or normalize vectors"
            ));
        }
        other => {
            warnings.push(format!(
                "vector field {field_name:?} uses unrecognized distance_metric {other:?}; \
                 Kosha uses cosine distance"
            ));
        }
    }
}

fn parse_attr_spec(spec: &Value) -> (String, Option<bool>, Option<TpufFtsConfig>, Option<String>) {
    match spec {
        Value::String(s) => (s.clone(), None, None, None),
        Value::Object(map) => {
            let ty = map
                .get("type")
                .and_then(|v| v.as_str())
                .unwrap_or("string")
                .to_string();
            let filterable = map.get("filterable").and_then(|v| v.as_bool());
            let fts = map
                .get("full_text_search")
                .and_then(TpufFtsConfig::from_value);
            let metric = map
                .get("distance_metric")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            (ty, filterable, fts, metric)
        }
        _ => ("string".to_string(), None, None, None),
    }
}

/// Translate Turbopuffer `full_text_search` settings into a validated Kosha
/// analyzer chain + optional custom stopwords.
fn translate_fts_analyzer(
    field_name: &str,
    fts: &TpufFtsConfig,
) -> (Vec<String>, Option<Vec<String>>, Vec<String>) {
    let mut warnings = Vec::new();
    let mut chain = Vec::new();

    let base = match fts.tokenizer.as_str() {
        "word_v0" => "standard",
        "word_v1" | "word_v2" | "word_v3" | "standard" => "standard@2",
        "pre_tokenized_array" | "whitespace" => "whitespace",
        "cjk" => "cjk",
        other => {
            warnings.push(format!(
                "field {field_name:?}: Turbopuffer tokenizer {other:?} has no exact Kosha equivalent; using standard@2"
            ));
            "standard@2"
        }
    };
    chain.push(base.to_string());

    if fts.case_sensitive {
        if base != "whitespace" {
            warnings.push(format!(
                "field {field_name:?}: case_sensitive=true is not preserved by Kosha's {base} tokenizer (tokens are lowercased)"
            ));
        }
    } else if base == "whitespace" {
        chain.push("lowercase".to_string());
    }

    if fts.ascii_folding {
        chain.push("asciifolding".to_string());
    }

    if let Some(max_len) = fts.max_token_length {
        if max_len > 0 {
            chain.push(format!("max_token_length:{max_len}"));
        }
    }

    let lang = fts.language.as_str();
    let mut stopwords = fts.custom_stopwords.clone();
    if fts.remove_stopwords {
        if stopwords.is_some() || lang == "english" {
            chain.push("stop".to_string());
        } else if stopwords_for(lang).is_some() {
            chain.push(format!("stop_{lang}"));
        } else {
            warnings.push(format!(
                "field {field_name:?}: no built-in Kosha stopword list for language {lang:?}; skipping stopwords"
            ));
        }
    } else {
        stopwords = None;
    }

    if fts.stemming {
        if lang == "english" {
            chain.push("stem".to_string());
        } else if STEM_LANGUAGES.contains(&lang) {
            chain.push(format!("stem_{lang}"));
        } else {
            warnings.push(format!(
                "field {field_name:?}: no built-in Kosha stemmer for language {lang:?}; skipping stemming"
            ));
        }
    }

    // Validate the resulting chain against kosha-core so we never emit an
    // invalid analyzer spec.
    if let Err(err) = AnalyzerSpec::resolve(&chain, stopwords.as_deref()) {
        warnings.push(format!(
            "field {field_name:?}: translated analyzer {chain:?} failed validation ({err}); falling back to standard@2"
        ));
        chain = vec!["standard@2".to_string()];
        stopwords = None;
    }

    (chain, stopwords, warnings)
}

/// Bounds for a single ID-range partition (`[lower, upper)` except the last
/// partition which is `[lower, upper]` or unbounded above).
#[derive(Debug, Clone, Default)]
struct IdRangeBound {
    lower_inclusive: Option<Value>,
    upper_exclusive: Option<Value>,
}

/// Cached inspection state for `TurbopufferConnector`.
struct CachedState {
    metadata: TurbopufferMetadata,
    translated: TranslatedSchema,
    partitions: Vec<Partition>,
    bounds: Vec<IdRangeBound>,
}

/// `SourceConnector` implementation for migrating a Turbopuffer namespace into
/// Kosha.
pub struct TurbopufferConnector {
    cfg: TurbopufferConfig,
    http: TurbopufferHttpClient,
    mapping: FieldMappingConfig,
    cached: RwLock<Option<CachedState>>,
}

impl TurbopufferConnector {
    pub fn new(cfg: TurbopufferConfig, mapping: FieldMappingConfig) -> Result<Self, MigrateError> {
        if cfg.namespace.trim().is_empty() {
            return Err(MigrateError::Config(
                "Turbopuffer source namespace must not be empty".into(),
            ));
        }
        let http = TurbopufferHttpClient::new(
            &cfg.base_url,
            cfg.api_key.clone(),
            cfg.timeout,
            cfg.max_retries,
            cfg.base_backoff,
            cfg.max_backoff,
        )?;
        Ok(Self {
            cfg,
            http,
            mapping,
            cached: RwLock::new(None),
        })
    }

    fn ns_encoded(&self) -> String {
        urlencoding::encode(&self.cfg.namespace).into_owned()
    }

    fn fetch_metadata(&self) -> Result<TurbopufferMetadata, MigrateError> {
        let ns = self.ns_encoded();
        let mut meta = TurbopufferMetadata::default();

        // Try `/v1/namespaces/{ns}/metadata` first.
        let (status, val) =
            self.http
                .request_raw(Method::GET, &format!("/v1/namespaces/{ns}/metadata"), None)?;
        if (200..300).contains(&status) {
            if let Some(obj) = val.as_object() {
                meta.approx_row_count = obj.get("approx_row_count").and_then(|v| v.as_u64());
                meta.approx_logical_bytes =
                    obj.get("approx_logical_bytes").and_then(|v| v.as_u64());
                meta.dimensions = obj
                    .get("dimensions")
                    .and_then(|v| v.as_u64())
                    .map(|d| d as u32);
                meta.distance_metric = obj
                    .get("distance_metric")
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                if let Some(schema_obj) = obj.get("schema").and_then(|v| v.as_object()) {
                    for (k, v) in schema_obj {
                        meta.schema.insert(k.clone(), v.clone());
                    }
                }
            }
        } else if status != 404 {
            return Err(MigrateError::Source(format!(
                "GET /v1/namespaces/{ns}/metadata -> HTTP {status}: {val}"
            )));
        }

        // If metadata did not include a schema map, try `/v1/namespaces/{ns}/schema`.
        if meta.schema.is_empty() {
            let (s_status, s_val) =
                self.http
                    .request_raw(Method::GET, &format!("/v1/namespaces/{ns}/schema"), None)?;
            if (200..300).contains(&s_status) {
                let target_obj = s_val
                    .get("schema")
                    .and_then(|v| v.as_object())
                    .or_else(|| s_val.as_object());
                if let Some(obj) = target_obj {
                    for (k, v) in obj {
                        meta.schema.insert(k.clone(), v.clone());
                    }
                }
            } else if s_status != 404 {
                return Err(MigrateError::Source(format!(
                    "GET /v1/namespaces/{ns}/schema -> HTTP {s_status}: {s_val}"
                )));
            }
        }

        Ok(meta)
    }

    fn probe_extreme_id(&self, order: &str) -> Result<Option<Value>, MigrateError> {
        let ns = self.ns_encoded();
        let mut body = json!({
            "rank_by": ["id", order],
            "top_k": 1,
            "include_attributes": false,
            "include_vectors": false,
        });
        if let Some(wf) = self.watermark_filter() {
            body["filters"] = wf;
        }
        let resp = self.http.request_ok(
            Method::POST,
            &format!("/v1/namespaces/{ns}/query"),
            Some(&body),
        )?;
        let rows = extract_query_rows(&resp);
        Ok(rows.first().and_then(|r| r.get("id").cloned()))
    }

    fn watermark_filter(&self) -> Option<Value> {
        let field = self.cfg.since_field.as_deref()?;
        let val = self.cfg.since_value.as_ref()?;
        Some(json!([field, "Gte", val]))
    }

    fn build_partitions(
        &self,
        meta: &TurbopufferMetadata,
    ) -> Result<(Vec<Partition>, Vec<IdRangeBound>), MigrateError> {
        let n = self.cfg.partitions.max(1);
        let base_uri = format!("{}/v1/namespaces/{}", self.cfg.base_url, self.cfg.namespace);

        if n == 1 {
            let p = Partition {
                id: format!("{}#p=0", self.cfg.namespace),
                uri: base_uri,
                sub_index: Some(0),
                estimated_rows: meta.approx_row_count,
                estimated_bytes: meta.approx_logical_bytes,
            };
            return Ok((vec![p], vec![IdRangeBound::default()]));
        }

        let min_id = self.probe_extreme_id("asc")?;
        let max_id = self.probe_extreme_id("desc")?;

        let (Some(min_v), Some(max_v)) = (min_id, max_id) else {
            // Empty namespace.
            let p = Partition {
                id: format!("{}#p=0", self.cfg.namespace),
                uri: base_uri,
                sub_index: Some(0),
                estimated_rows: Some(0),
                estimated_bytes: Some(0),
            };
            return Ok((vec![p], vec![IdRangeBound::default()]));
        };

        let bounds = compute_id_range_bounds(&min_v, &max_v, n);
        let actual_n = bounds.len().max(1);
        let est_rows = meta.approx_row_count.map(|r| r.div_ceil(actual_n as u64));
        let est_bytes = meta
            .approx_logical_bytes
            .map(|b| b.div_ceil(actual_n as u64));

        let partitions = bounds
            .iter()
            .enumerate()
            .map(|(i, b)| {
                let lo = b
                    .lower_inclusive
                    .as_ref()
                    .map(value_to_short_str)
                    .unwrap_or_else(|| "*".into());
                let hi = b
                    .upper_exclusive
                    .as_ref()
                    .map(value_to_short_str)
                    .unwrap_or_else(|| "*".into());
                Partition {
                    id: format!("{}#p={i}", self.cfg.namespace),
                    uri: format!("{base_uri}?range={lo}..{hi}"),
                    sub_index: Some(i),
                    estimated_rows: est_rows,
                    estimated_bytes: est_bytes,
                }
            })
            .collect();

        Ok((partitions, bounds))
    }

    fn ensure_loaded(&self) -> Result<(), MigrateError> {
        {
            let guard = self.cached.read().unwrap();
            if guard.is_some() {
                return Ok(());
            }
        }
        let metadata = self.fetch_metadata()?;
        let translated = translate_turbopuffer_schema(&metadata, &self.mapping);
        let (partitions, bounds) = self.build_partitions(&metadata)?;
        let mut guard = self.cached.write().unwrap();
        *guard = Some(CachedState {
            metadata,
            translated,
            partitions,
            bounds,
        });
        Ok(())
    }

    fn row_to_document(
        &self,
        row: &serde_json::Map<String, Value>,
        field_types: &BTreeMap<String, FieldType>,
        partition_id: &str,
        offset: u64,
    ) -> Result<Document, RecordError> {
        let id_col = self.mapping.id_col();
        let doc_id = match row.get(id_col) {
            Some(Value::String(s)) if !s.is_empty() => s.clone(),
            Some(Value::Number(n)) => n.to_string(),
            Some(Value::Null) | None => format!("{partition_id}:{offset}"),
            Some(other) => other.to_string(),
        };

        let mut fields = Vec::new();
        // Store `id` as a Keyword field so Turbopuffer `id` filters and deletes
        // work in Kosha without schema surprises.
        if !self.mapping.exclude.contains("id") {
            fields.push(Field {
                name: "id".to_string(),
                field_type: FieldType::Keyword,
                value: doc_id.clone(),
            });
        }

        for (src_name, val) in row {
            if src_name == id_col || val.is_null() {
                continue;
            }
            if !self.mapping.should_include(src_name) {
                continue;
            }
            let target_name = self.mapping.target_name(src_name);
            let ft = self
                .mapping
                .explicit_type(src_name, target_name)
                .or_else(|| field_types.get(src_name).copied())
                .or_else(|| infer_json_value_type(val, self.mapping.min_vector_dim).map(|(t, _)| t))
                .unwrap_or(FieldType::Keyword);

            match json_value_to_fields(target_name, val, ft) {
                Ok(mut converted) => fields.append(&mut converted),
                Err(reason) => {
                    return Err(RecordError::new(
                        Some(doc_id),
                        reason,
                        Some(Value::Object(row.clone()).to_string()),
                    ));
                }
            }
        }

        Ok(Document {
            id: DocumentId(doc_id),
            fields,
        })
    }

    fn read_via_export(
        &self,
        partition: &Partition,
        resume_after_offset: u64,
        field_types: &BTreeMap<String, FieldType>,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<Option<PartitionReadSummary>, MigrateError> {
        let ns = self.ns_encoded();
        let mut cursor: Option<String> = None;
        let mut offset = 0u64;
        let mut summary = PartitionReadSummary::default();

        loop {
            let path = match &cursor {
                Some(c) => format!("/v1/namespaces/{ns}?cursor={}", urlencoding::encode(c)),
                None => format!("/v1/namespaces/{ns}"),
            };
            let (status, resp) = self.http.request_raw(Method::GET, &path, None)?;
            if (status == 404 || status == 405)
                && offset == 0
                && self.cfg.scan_mode == TurbopufferScanMode::Auto
            {
                // Signal caller to fall back to query pagination.
                return Ok(None);
            }
            if !(200..300).contains(&status) {
                return Err(MigrateError::Source(format!(
                    "GET {path} -> HTTP {status}: {resp}"
                )));
            }

            let rows = extract_export_rows(&resp)?;
            if rows.is_empty() {
                break;
            }

            for row in rows {
                offset += 1;
                if offset <= resume_after_offset {
                    summary.last_offset = offset;
                    continue;
                }
                let doc_res = self.row_to_document(&row, field_types, &partition.id, offset);
                if doc_res.is_ok() {
                    summary.rows_read += 1;
                } else {
                    summary.rows_failed += 1;
                }
                summary.last_offset = offset;
                if !on_record(offset, doc_res)? {
                    return Ok(Some(summary));
                }
            }

            let next = resp
                .get("next_cursor")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            if next.is_none() || next == cursor {
                break;
            }
            cursor = next;
        }

        Ok(Some(summary))
    }

    fn read_via_query(
        &self,
        partition: &Partition,
        bounds: &IdRangeBound,
        resume_after_offset: u64,
        field_types: &BTreeMap<String, FieldType>,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        let ns = self.ns_encoded();
        let page_size = self.cfg.page_size.clamp(1, 10_000);
        let mut last_id: Option<Value> = None;
        let mut offset = 0u64;
        let mut summary = PartitionReadSummary::default();

        loop {
            let mut clauses = Vec::new();
            if let Some(lo) = &bounds.lower_inclusive {
                if last_id.is_none() {
                    clauses.push(json!(["id", "Gte", lo]));
                }
            }
            if let Some(prev) = &last_id {
                clauses.push(json!(["id", "Gt", prev]));
            }
            if let Some(hi) = &bounds.upper_exclusive {
                clauses.push(json!(["id", "Lt", hi]));
            }
            if let Some(wf) = self.watermark_filter() {
                clauses.push(wf);
            }

            let mut body = json!({
                "rank_by": ["id", "asc"],
                "top_k": page_size,
                "include_attributes": true,
                "include_vectors": true,
            });
            if clauses.len() == 1 {
                body["filters"] = clauses.pop().unwrap();
            } else if clauses.len() > 1 {
                body["filters"] = json!(["And", clauses]);
            }

            let resp = self.http.request_ok(
                Method::POST,
                &format!("/v1/namespaces/{ns}/query"),
                Some(&body),
            )?;
            let rows = extract_query_rows(&resp);
            if rows.is_empty() {
                break;
            }

            let page_len = rows.len();
            let mut next_last_id: Option<Value> = None;

            for row in rows {
                if let Some(id_val) = row.get("id") {
                    next_last_id = Some(id_val.clone());
                }
                offset += 1;
                if offset <= resume_after_offset {
                    summary.last_offset = offset;
                    continue;
                }
                let doc_res = self.row_to_document(&row, field_types, &partition.id, offset);
                if doc_res.is_ok() {
                    summary.rows_read += 1;
                } else {
                    summary.rows_failed += 1;
                }
                summary.last_offset = offset;
                if !on_record(offset, doc_res)? {
                    return Ok(summary);
                }
            }

            if page_len < page_size || next_last_id.is_none() || next_last_id == last_id {
                break;
            }
            last_id = next_last_id;
        }

        Ok(summary)
    }
}

impl SourceConnector for TurbopufferConnector {
    fn kind(&self) -> &'static str {
        "turbopuffer"
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        self.ensure_loaded()?;
        let guard = self.cached.read().unwrap();
        let state = guard.as_ref().unwrap();
        Ok(InspectReport {
            source_kind: self.kind().to_string(),
            source_uri: format!("{}/v1/namespaces/{}", self.cfg.base_url, self.cfg.namespace),
            partitions: state.partitions.clone(),
            estimated_rows: state.metadata.approx_row_count,
            estimated_bytes: state.metadata.approx_logical_bytes,
            fields: state.translated.fields.clone(),
            schema: state.translated.schema.clone(),
            synonym_sets: Default::default(),
            warnings: state.translated.warnings.clone(),
        })
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        self.ensure_loaded()?;
        let guard = self.cached.read().unwrap();
        Ok(guard.as_ref().unwrap().partitions.clone())
    }

    fn read_partition(
        &self,
        partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        self.ensure_loaded()?;
        let (field_types, bounds) = {
            let guard = self.cached.read().unwrap();
            let state = guard.as_ref().unwrap();
            let idx = partition.sub_index.unwrap_or(0);
            let b = state.bounds.get(idx).cloned().unwrap_or_default();
            (state.translated.field_types.clone(), b)
        };

        let has_bounds = bounds.lower_inclusive.is_some() || bounds.upper_exclusive.is_some();
        let use_query_directly = self.cfg.scan_mode == TurbopufferScanMode::Query
            || has_bounds
            || self.cfg.since_field.is_some();

        if !use_query_directly {
            if let Some(summary) =
                self.read_via_export(partition, resume_after_offset, &field_types, on_record)?
            {
                return Ok(summary);
            }
        }

        self.read_via_query(
            partition,
            &bounds,
            resume_after_offset,
            &field_types,
            on_record,
        )
    }
}

/// Extract row objects from a Turbopuffer `/query` response (either
/// `{"rows": [...]}` or a bare JSON array `[...]`).
fn extract_query_rows(resp: &Value) -> Vec<serde_json::Map<String, Value>> {
    let arr = resp
        .get("rows")
        .and_then(|v| v.as_array())
        .or_else(|| resp.as_array());
    let Some(items) = arr else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(|item| {
            let obj = item.as_object()?;
            let mut row = serde_json::Map::new();
            // Support both flat v2 rows (`{"id": ..., "title": ..., "vector": [...]}`)
            // and v1 rows with nested `attributes` (`{"id": ..., "vector": [...], "attributes": {...}}`).
            for (k, v) in obj {
                if k == "attributes" {
                    if let Some(attrs) = v.as_object() {
                        for (ak, av) in attrs {
                            row.insert(ak.clone(), av.clone());
                        }
                    }
                } else if !k.starts_with('$') && k != "dist" {
                    row.insert(k.clone(), v.clone());
                }
            }
            Some(row)
        })
        .collect()
}

/// Extract row objects from a Turbopuffer `GET /v1/namespaces/{ns}` export
/// response (supports both row-oriented `{"rows": [...]}` and columnar
/// `{"ids": [...], "vectors": [...], "attributes": {...}}`).
fn extract_export_rows(resp: &Value) -> Result<Vec<serde_json::Map<String, Value>>, MigrateError> {
    if resp.get("rows").and_then(|v| v.as_array()).is_some() {
        return Ok(extract_query_rows(resp));
    }

    let Some(ids) = resp.get("ids").and_then(|v| v.as_array()) else {
        return Ok(Vec::new());
    };
    let n = ids.len();
    let vectors = resp.get("vectors").and_then(|v| v.as_array());
    let attrs = resp.get("attributes").and_then(|v| v.as_object());

    let mut rows = Vec::with_capacity(n);
    for (i, id) in ids.iter().enumerate() {
        let mut row = serde_json::Map::new();
        row.insert("id".to_string(), id.clone());
        if let Some(vecs) = vectors {
            if let Some(v) = vecs.get(i) {
                if !v.is_null() {
                    row.insert("vector".to_string(), v.clone());
                }
            }
        }
        if let Some(attr_map) = attrs {
            for (col_name, col_val) in attr_map {
                if let Some(arr) = col_val.as_array() {
                    if let Some(cell) = arr.get(i) {
                        if !cell.is_null() {
                            row.insert(col_name.clone(), cell.clone());
                        }
                    }
                }
            }
        }
        rows.push(row);
    }
    Ok(rows)
}

/// Split `[min_id, max_id]` into up to `n` non-overlapping ID ranges.
fn compute_id_range_bounds(min_id: &Value, max_id: &Value, n: usize) -> Vec<IdRangeBound> {
    if n <= 1 || min_id == max_id {
        return vec![IdRangeBound::default()];
    }

    // Integer IDs (u64 / i64).
    if let (Some(lo), Some(hi)) = (min_id.as_i64(), max_id.as_i64()) {
        if hi <= lo {
            return vec![IdRangeBound::default()];
        }
        let span = (hi as i128 - lo as i128) + 1;
        let parts = (n as i128).min(span).max(1) as usize;
        let mut out = Vec::with_capacity(parts);
        for i in 0..parts {
            let start = lo as i128 + (span * i as i128) / parts as i128;
            let end = lo as i128 + (span * (i + 1) as i128) / parts as i128;
            out.push(IdRangeBound {
                lower_inclusive: if i == 0 {
                    None
                } else {
                    Some(json!(start as i64))
                },
                upper_exclusive: if i + 1 == parts {
                    None
                } else {
                    Some(json!(end as i64))
                },
            });
        }
        return out;
    }

    // String IDs: interpolate between min and max as big-endian base-256
    // numbers over their first differing byte positions.
    if let (Some(lo_s), Some(hi_s)) = (min_id.as_str(), max_id.as_str()) {
        if hi_s <= lo_s {
            return vec![IdRangeBound::default()];
        }
        let splits = split_string_range(lo_s, hi_s, n);
        if splits.is_empty() {
            return vec![IdRangeBound::default()];
        }
        let mut out = Vec::with_capacity(splits.len() + 1);
        for i in 0..=splits.len() {
            out.push(IdRangeBound {
                lower_inclusive: if i == 0 {
                    None
                } else {
                    Some(Value::String(splits[i - 1].clone()))
                },
                upper_exclusive: splits.get(i).cloned().map(Value::String),
            });
        }
        return out;
    }

    vec![IdRangeBound::default()]
}

/// Produce up to `n - 1` strictly increasing split strings in `(lo, hi)`.
fn split_string_range(lo: &str, hi: &str, n: usize) -> Vec<String> {
    if n <= 1 || hi <= lo {
        return Vec::new();
    }
    let lo_b = lo.as_bytes();
    let hi_b = hi.as_bytes();
    let common_prefix_len = lo_b
        .iter()
        .zip(hi_b.iter())
        .take_while(|(a, b)| a == b)
        .count();

    // Use up to 8 bytes after the common prefix as a big-endian u64 for linear
    // interpolation.
    let window = 8usize;
    let pack = |bytes: &[u8]| -> u64 {
        let mut acc = 0u64;
        for i in 0..window {
            let b = bytes.get(common_prefix_len + i).copied().unwrap_or(0);
            acc = (acc << 8) | (b as u64);
        }
        acc
    };

    let lo_num = pack(lo_b) as u128;
    let hi_num = pack(hi_b) as u128;
    if hi_num <= lo_num + 1 {
        return Vec::new();
    }

    let prefix = &lo_b[..common_prefix_len];
    let mut splits = Vec::new();
    for i in 1..n {
        let val = lo_num + ((hi_num - lo_num) * i as u128) / (n as u128);
        let mut buf = prefix.to_vec();
        let val_u64 = val as u64;
        let bytes = val_u64.to_be_bytes();
        // Trim trailing NUL bytes so we get a clean UTF-8 string boundary.
        let mut end = bytes.len();
        while end > 1 && bytes[end - 1] == 0 {
            end -= 1;
        }
        buf.extend_from_slice(&bytes[..end]);
        if let Ok(s) = String::from_utf8(buf) {
            if s.as_str() > lo
                && s.as_str() < hi
                && splits.last().is_none_or(|prev: &String| prev < &s)
            {
                splits.push(s);
            }
        }
    }
    splits
}

fn value_to_short_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn jittered_backoff(attempt: u32, base: Duration, max: Duration) -> Duration {
    let shift = attempt.min(10);
    let exp = base.saturating_mul(1u32 << shift).min(max);
    let max_ms = exp.as_millis().max(1) as u64;
    let chosen = rand::rng().random_range(0..=max_ms);
    Duration::from_millis(chosen)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::thread;

    use crate::engine::{MigrationConfig, MigrationEngine};
    use crate::writer::{KoshaSink, NamespaceStats};

    // ── Minimal mock HTTP server for Turbopuffer API ──────────────────────

    #[derive(Clone)]
    struct MockTpufNamespace {
        metadata: Value,
        rows: Vec<Value>,
        support_export: bool,
    }

    struct MockTpufServer {
        base_url: String,
        requests: Arc<Mutex<Vec<(String, String)>>>,
        shutdown: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for MockTpufServer {
        fn drop(&mut self) {
            self.shutdown
                .store(true, std::sync::atomic::Ordering::Relaxed);
            // Wake accept loop.
            let _ = std::net::TcpStream::connect(self.base_url.trim_start_matches("http://"));
        }
    }

    fn start_mock_tpuf(namespaces: BTreeMap<String, MockTpufNamespace>) -> MockTpufServer {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let reqs_clone = Arc::clone(&requests);
        let shutdown = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let shut_clone = Arc::clone(&shutdown);

        thread::spawn(move || {
            for stream in listener.incoming() {
                if shut_clone.load(std::sync::atomic::Ordering::Relaxed) {
                    break;
                }
                let Ok(mut stream) = stream else {
                    continue;
                };
                let (method, path, body) = read_http_request(&mut stream);
                if method.is_empty() {
                    continue;
                }
                reqs_clone
                    .lock()
                    .unwrap()
                    .push((method.clone(), path.clone()));
                let (status, resp_body) = handle_mock_tpuf(&namespaces, &method, &path, &body);
                let resp_str = resp_body.to_string();
                let http_resp = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_str}",
                    resp_str.len()
                );
                let _ = stream.write_all(http_resp.as_bytes());
            }
        });

        MockTpufServer {
            base_url,
            requests,
            shutdown,
        }
    }

    fn read_http_request(stream: &mut std::net::TcpStream) -> (String, String, String) {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let mut header_end = None;
        let mut content_length = 0usize;

        while let Ok(n) = stream.read(&mut tmp) {
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
            if header_end.is_none() {
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    header_end = Some(pos + 4);
                    let hdr = String::from_utf8_lossy(&buf[..pos]);
                    for line in hdr.lines() {
                        if let Some((k, v)) = line.split_once(':') {
                            if k.trim().eq_ignore_ascii_case("content-length") {
                                content_length = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                }
            }
            if let Some(end) = header_end {
                if buf.len() >= end + content_length {
                    break;
                }
            }
        }

        let Some(end) = header_end else {
            return (String::new(), String::new(), String::new());
        };
        let hdr = String::from_utf8_lossy(&buf[..end]);
        let mut parts = hdr.lines().next().unwrap_or("").split_whitespace();
        let method = parts.next().unwrap_or("").to_string();
        let path = parts.next().unwrap_or("").to_string();
        let body =
            String::from_utf8_lossy(&buf[end..buf.len().min(end + content_length)]).into_owned();
        (method, path, body)
    }

    fn handle_mock_tpuf(
        namespaces: &BTreeMap<String, MockTpufNamespace>,
        method: &str,
        full_path: &str,
        body: &str,
    ) -> (u16, Value) {
        let (path, query) = full_path.split_once('?').unwrap_or((full_path, ""));
        let params: BTreeMap<&str, &str> =
            query.split('&').filter_map(|p| p.split_once('=')).collect();

        // GET /v1/namespaces
        if method == "GET" && path == "/v1/namespaces" {
            let prefix = params.get("prefix").copied().unwrap_or("");
            let cursor: usize = params
                .get("cursor")
                .and_then(|c| c.parse().ok())
                .unwrap_or(0);
            let matched: Vec<String> = namespaces
                .keys()
                .filter(|k| k.starts_with(prefix))
                .cloned()
                .collect();
            let page_size = 2;
            let slice: Vec<Value> = matched
                .iter()
                .skip(cursor)
                .take(page_size)
                .map(|id| json!({ "id": id }))
                .collect();
            let next = if cursor + page_size < matched.len() {
                json!((cursor + page_size).to_string())
            } else {
                Value::Null
            };
            return (200, json!({ "namespaces": slice, "next_cursor": next }));
        }

        let rest = path.strip_prefix("/v1/namespaces/").unwrap_or("");
        let (ns_name, sub) = rest.split_once('/').unwrap_or((rest, ""));
        let Some(ns) = namespaces.get(ns_name) else {
            return (404, json!({ "error": "namespace not found" }));
        };

        if method == "GET" && sub == "metadata" {
            return (200, ns.metadata.clone());
        }
        if method == "GET" && sub == "schema" {
            return (200, ns.metadata.get("schema").cloned().unwrap_or(json!({})));
        }
        if method == "GET" && sub.is_empty() {
            if !ns.support_export {
                return (404, json!({ "error": "export not enabled" }));
            }
            let cursor: usize = params
                .get("cursor")
                .and_then(|c| c.parse().ok())
                .unwrap_or(0);
            let page_size = 3;
            let page: Vec<Value> = ns
                .rows
                .iter()
                .skip(cursor)
                .take(page_size)
                .cloned()
                .collect();
            let next = if cursor + page_size < ns.rows.len() {
                json!((cursor + page_size).to_string())
            } else {
                Value::Null
            };
            return (200, json!({ "rows": page, "next_cursor": next }));
        }
        if method == "POST" && sub == "query" {
            let req: Value = serde_json::from_str(body).unwrap_or(json!({}));
            let top_k = req.get("top_k").and_then(|v| v.as_u64()).unwrap_or(100) as usize;
            let filters = req.get("filters");
            let order = req
                .get("rank_by")
                .and_then(|v| v.as_array())
                .and_then(|a| a.get(1))
                .and_then(|v| v.as_str())
                .unwrap_or("asc");

            let mut filtered: Vec<Value> = ns
                .rows
                .iter()
                .filter(|row| filters.is_none_or(|f| eval_mock_filter(f, row)))
                .cloned()
                .collect();

            filtered.sort_by(|a, b| cmp_json_values(&a["id"], &b["id"]));
            if order == "desc" {
                filtered.reverse();
            }
            filtered.truncate(top_k);
            return (200, json!({ "rows": filtered }));
        }

        (404, json!({ "error": "unknown route" }))
    }

    fn cmp_json_values(a: &Value, b: &Value) -> std::cmp::Ordering {
        match (a, b) {
            (Value::Number(x), Value::Number(y)) => {
                let xf = x.as_f64().unwrap_or(0.0);
                let yf = y.as_f64().unwrap_or(0.0);
                xf.total_cmp(&yf)
            }
            (Value::String(x), Value::String(y)) => x.cmp(y),
            _ => a.to_string().cmp(&b.to_string()),
        }
    }

    fn eval_mock_filter(filter: &Value, row: &Value) -> bool {
        let Some(arr) = filter.as_array() else {
            return true;
        };
        if arr.len() < 2 {
            return true;
        }
        if let Some(op) = arr[0].as_str() {
            if op == "And" {
                return arr[1]
                    .as_array()
                    .is_some_and(|cs| cs.iter().all(|c| eval_mock_filter(c, row)));
            }
            if op == "Or" {
                return arr[1]
                    .as_array()
                    .is_some_and(|cs| cs.iter().any(|c| eval_mock_filter(c, row)));
            }
            if op == "Not" {
                return !eval_mock_filter(&arr[1], row);
            }
        }
        let field = arr[0].as_str().unwrap_or("");
        let op = arr[1].as_str().unwrap_or("");
        let operand = arr.get(2).unwrap_or(&Value::Null);
        let val = row.get(field).unwrap_or(&Value::Null);
        match op {
            "Eq" => val == operand,
            "NotEq" => val != operand,
            "Gt" => cmp_json_values(val, operand) == std::cmp::Ordering::Greater,
            "Gte" => cmp_json_values(val, operand) != std::cmp::Ordering::Less,
            "Lt" => cmp_json_values(val, operand) == std::cmp::Ordering::Less,
            "Lte" => cmp_json_values(val, operand) != std::cmp::Ordering::Greater,
            _ => true,
        }
    }

    // ── In-memory KoshaSink for engine integration tests ──────────────────

    #[derive(Default)]
    struct MemorySink {
        schemas: Mutex<BTreeMap<String, Option<NamespaceSchema>>>,
        docs: Mutex<BTreeMap<String, BTreeMap<String, Document>>>,
    }

    impl KoshaSink for MemorySink {
        fn ensure_namespace(
            &self,
            namespace: &str,
            schema: Option<&NamespaceSchema>,
        ) -> Result<(), MigrateError> {
            self.schemas
                .lock()
                .unwrap()
                .insert(namespace.to_string(), schema.cloned());
            Ok(())
        }

        fn write_batch(
            &self,
            namespace: &str,
            documents: &[Document],
        ) -> Result<(u64, u64), MigrateError> {
            let mut map = self.docs.lock().unwrap();
            let ns_docs = map.entry(namespace.to_string()).or_default();
            for d in documents {
                ns_docs.insert(d.id.0.clone(), d.clone());
            }
            Ok((documents.len() as u64, 0))
        }

        fn flush(&self, _namespace: &str) -> Result<(), MigrateError> {
            Ok(())
        }

        fn namespace_stats(&self, namespace: &str) -> Result<NamespaceStats, MigrateError> {
            let map = self.docs.lock().unwrap();
            let count = map.get(namespace).map(|m| m.len() as u64).unwrap_or(0);
            Ok(NamespaceStats {
                document_count: count,
                segment_count: 1,
            })
        }
    }

    #[test]
    fn schema_translation_maps_vectors_fts_and_filterable() {
        let mut schema_map = BTreeMap::new();
        schema_map.insert(
            "title".to_string(),
            json!({
                "type": "string",
                "full_text_search": {
                    "language": "french",
                    "stemming": true,
                    "remove_stopwords": true,
                    "tokenizer": "word_v3",
                    "ascii_folding": true
                }
            }),
        );
        schema_map.insert(
            "body".to_string(),
            json!({ "type": "string", "full_text_search": true }),
        );
        schema_map.insert(
            "category".to_string(),
            json!({ "type": "string", "filterable": true }),
        );
        schema_map.insert(
            "raw_blob".to_string(),
            json!({ "type": "string", "filterable": false }),
        );
        schema_map.insert("price".to_string(), json!("int"));
        schema_map.insert("rating".to_string(), json!("f64"));
        schema_map.insert("active".to_string(), json!("bool"));
        schema_map.insert("created_at".to_string(), json!("datetime"));
        schema_map.insert(
            "vector".to_string(),
            json!({ "type": "[1536]f32", "distance_metric": "euclidean_squared" }),
        );

        let meta = TurbopufferMetadata {
            approx_row_count: Some(500),
            approx_logical_bytes: Some(123_456),
            dimensions: Some(1536),
            distance_metric: Some("euclidean_squared".to_string()),
            schema: schema_map,
        };

        let translated = translate_turbopuffer_schema(&meta, &FieldMappingConfig::default());
        assert_eq!(translated.field_types["title"], FieldType::Text);
        assert_eq!(translated.field_types["body"], FieldType::Text);
        assert_eq!(translated.field_types["category"], FieldType::Keyword);
        assert_eq!(translated.field_types["raw_blob"], FieldType::Keyword);
        assert_eq!(translated.field_types["price"], FieldType::Integer);
        assert_eq!(translated.field_types["rating"], FieldType::Float);
        assert_eq!(translated.field_types["active"], FieldType::Boolean);
        assert_eq!(translated.field_types["created_at"], FieldType::Date);
        assert_eq!(translated.field_types["vector"], FieldType::Vector);
        assert_eq!(translated.schema.vector_dims.get("vector"), Some(&1536));

        let title_fs = &translated.schema.fields["title"];
        assert_eq!(
            title_fs.analyzer,
            vec!["standard@2", "asciifolding", "stop_french", "stem_french"]
        );
        let raw_blob_fs = &translated.schema.fields["raw_blob"];
        assert_eq!(raw_blob_fs.indexed, Some(false));
        assert!(translated.schema.honours_indexed);
        assert!(translated.schema.fields.contains_key("id"));
        assert!(
            translated
                .warnings
                .iter()
                .any(|w| w.contains("euclidean_squared")),
            "expected euclidean_squared warning, got {:?}",
            translated.warnings
        );
    }

    #[test]
    fn list_namespaces_paginates_and_filters_by_prefix() {
        let mut nss = BTreeMap::new();
        for name in ["prod-a", "prod-b", "prod-c", "staging-a"] {
            nss.insert(
                name.to_string(),
                MockTpufNamespace {
                    metadata: json!({}),
                    rows: vec![],
                    support_export: true,
                },
            );
        }
        let srv = start_mock_tpuf(nss);

        let prod = list_turbopuffer_namespaces(
            &srv.base_url,
            Some("tpuf_test".into()),
            Some("prod-"),
            &[],
            Duration::from_secs(10),
        )
        .unwrap();
        assert_eq!(prod, vec!["prod-a", "prod-b", "prod-c"]);

        let filtered = list_turbopuffer_namespaces(
            &srv.base_url,
            None,
            Some("prod-"),
            &["prod-b".to_string()],
            Duration::from_secs(10),
        )
        .unwrap();
        assert_eq!(filtered, vec!["prod-b"]);
    }

    #[test]
    fn migrate_export_and_partitioned_query_and_resume_and_incremental() {
        let mut rows = Vec::new();
        for i in 1..=12u64 {
            rows.push(json!({
                "id": i,
                "title": format!("document number {i}"),
                "category": if i % 2 == 0 { "even" } else { "odd" },
                "updated_at": 1000 + i,
                "vector": [0.1 * i as f64, 0.2, 0.3, 0.4],
            }));
        }
        let meta = json!({
            "approx_row_count": 12,
            "approx_logical_bytes": 4096,
            "dimensions": 4,
            "distance_metric": "cosine_distance",
            "schema": {
                "title": { "type": "string", "full_text_search": { "language": "english", "stemming": true } },
                "category": { "type": "string", "filterable": true },
                "updated_at": { "type": "int", "filterable": true },
                "vector": { "type": "[4]f32" }
            }
        });

        let mut nss = BTreeMap::new();
        nss.insert(
            "docs".to_string(),
            MockTpufNamespace {
                metadata: meta.clone(),
                rows: rows.clone(),
                support_export: true,
            },
        );
        nss.insert(
            "docs-query-only".to_string(),
            MockTpufNamespace {
                metadata: meta,
                rows,
                support_export: false,
            },
        );
        let srv = start_mock_tpuf(nss);

        // 1. Export mode (single partition)
        let cfg = TurbopufferConfig::new(&srv.base_url, "docs");
        let conn = TurbopufferConnector::new(cfg, FieldMappingConfig::default()).unwrap();
        let sink = MemorySink::default();
        let mut mcfg = MigrationConfig::new("docs-out");
        mcfg.quiet = true;
        let rep = MigrationEngine::run(&conn, Some(&sink), &mcfg).unwrap();
        assert_eq!(rep.docs_written, 12);
        assert_eq!(rep.count_verified, Some(true));
        let stored = sink.docs.lock().unwrap();
        assert_eq!(stored["docs-out"].len(), 12);
        assert!(stored["docs-out"]["1"]
            .fields
            .iter()
            .any(|f| f.name == "id" && f.value == "1"));

        // 2. Auto fallback to query + parallel partitions (3 partitions) + checkpoint/resume
        let tmp = tempfile::tempdir().unwrap();
        let ckpt = tmp.path().join("tpuf.ckpt.json");

        let mut pcfg = TurbopufferConfig::new(&srv.base_url, "docs-query-only");
        pcfg.partitions = 3;
        pcfg.page_size = 2;
        let pconn = TurbopufferConnector::new(pcfg, FieldMappingConfig::default()).unwrap();
        assert_eq!(pconn.partitions().unwrap().len(), 3);

        let psink = MemorySink::default();
        let mut pmcfg = MigrationConfig::new("docs-part");
        pmcfg.workers = 3;
        pmcfg.checkpoint_file = Some(ckpt.clone());
        pmcfg.quiet = true;
        let prep = MigrationEngine::run(&pconn, Some(&psink), &pmcfg).unwrap();
        assert_eq!(prep.docs_written, 12);
        assert_eq!(prep.partitions_completed, 3);
        assert_eq!(prep.count_verified, Some(true));

        // Resume on completed checkpoint should skip all 3 partitions.
        pmcfg.resume = true;
        pmcfg.verify = false;
        let rrep = MigrationEngine::run(&pconn, Some(&psink), &pmcfg).unwrap();
        assert_eq!(rrep.partitions_skipped_resumed, 3);
        assert_eq!(rrep.docs_written, 0);

        // 3. Incremental catch-up via --since-field / --since-value
        let mut icfg = TurbopufferConfig::new(&srv.base_url, "docs");
        icfg.since_field = Some("updated_at".to_string());
        icfg.since_value = Some(parse_watermark_value("1009"));
        icfg.page_size = 2;
        let iconn = TurbopufferConnector::new(icfg, FieldMappingConfig::default()).unwrap();
        let isink = MemorySink::default();
        let mut imcfg = MigrationConfig::new("docs-inc");
        imcfg.quiet = true;
        let irep = MigrationEngine::run(&iconn, Some(&isink), &imcfg).unwrap();
        // Rows with updated_at >= 1009 are ids 9, 10, 11, 12 (4 docs).
        assert_eq!(irep.docs_written, 4);
        assert_eq!(irep.count_verified, Some(true));

        // Verify mock server received requests.
        assert!(!srv.requests.lock().unwrap().is_empty());
    }
}
