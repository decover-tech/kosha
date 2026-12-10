//! Elasticsearch 7/8 and OpenSearch 2/3 source connector (#963).
//!
//! Features:
//! - Auth: HTTP Basic (explicit or URL userinfo), Elasticsearch API key
//!   (`ApiKey ...`), Bearer token, and AWS SigV4 (Amazon OpenSearch Service
//!   `es` and OpenSearch Serverless `aoss`).
//! - Read path: prefers Point-in-Time (`_pit` / `_search/point_in_time`) +
//!   `search_after` with sliced parallelism, automatically falling back to
//!   sliced `_search?scroll=...` on older clusters.
//! - Full ES/OS mapping -> Kosha `NamespaceSchema` translation: `text` +
//!   `fields.keyword` multi-fields, built-in and custom analyzers,
//!   `knn_vector`/`dense_vector` (dims + similarity metric), `geo_point`,
//!   `date`/`date_nanos`, and configurable flattening for `object`/`nested`.
//! - Incremental delta catch-up (`since_field` + `since`) and optional ID-diff
//!   delete reconciliation (`reconcile_deletes`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;
use std::time::Duration;

use base64::Engine as _;
use chrono::{DateTime, Utc};
use kosha_core::{Document, DocumentId, Field, FieldSchema, FieldType, NamespaceSchema};
use reqwest::blocking::Client as HttpClient;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use url::Url;

use crate::connector::{
    FieldMappingInfo, InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError,
    SourceConnector,
};
use crate::schema::{
    field_schema_for, field_type_to_proto_str, infer_json_value_type, json_value_to_fields,
    FieldMappingConfig,
};
use crate::writer::KoshaSink;

/// Which cluster dialect to prefer when probing PIT endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EsFlavor {
    #[default]
    Elasticsearch,
    OpenSearch,
}

impl EsFlavor {
    pub fn as_str(self) -> &'static str {
        match self {
            EsFlavor::Elasticsearch => "elasticsearch",
            EsFlavor::OpenSearch => "opensearch",
        }
    }
}

/// Authentication mechanism for Elasticsearch / OpenSearch HTTP requests.
#[derive(Debug, Clone, Default)]
pub enum EsAuth {
    #[default]
    None,
    Basic {
        username: String,
        password: String,
    },
    /// Elasticsearch API key: either raw `id:api_key` (automatically
    /// base64-encoded) or already-encoded token. Sent as `Authorization: ApiKey <token>`.
    ApiKey(String),
    /// Sent as `Authorization: Bearer <token>`.
    Bearer(String),
    /// AWS Signature Version 4 signing (Amazon OpenSearch Service `es` or
    /// OpenSearch Serverless `aoss`).
    AwsSigV4 {
        region: String,
        service: String,
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
    },
}

/// Read pagination strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EsReadMode {
    /// Prefer PIT + `search_after`, automatically falling back to sliced scroll.
    #[default]
    Auto,
    /// Require PIT + `search_after`.
    Pit,
    /// Always use sliced `_search?scroll=...`.
    Scroll,
}

/// How `object` and `nested` ES/OS mappings are translated into Kosha fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EsObjectMode {
    /// Flatten `object` properties with dot-notation (`a.b.c`); store `nested`
    /// as JSON-encoded `Keyword`.
    #[default]
    Flatten,
    /// Flatten both `object` and `nested` (arrays of objects become
    /// multi-valued dot-notation fields).
    FlattenAll,
    /// Store both `object` and `nested` as JSON-encoded `Keyword`.
    JsonKeyword,
}

/// Configuration for [`ElasticsearchConnector`].
#[derive(Debug, Clone)]
pub struct EsConnectorConfig {
    pub url: String,
    pub index: String,
    pub flavor: EsFlavor,
    pub auth: EsAuth,
    pub read_mode: EsReadMode,
    pub slices: usize,
    pub page_size: usize,
    pub keep_alive: String,
    pub since_field: Option<String>,
    pub since: Option<String>,
    pub object_mode: EsObjectMode,
    pub timeout: Duration,
    pub mapping: FieldMappingConfig,
    pub insecure_tls: bool,
}

impl EsConnectorConfig {
    /// Create a default configuration pointing at `url` and `index`.
    ///
    /// If `index` is empty and `url` contains a non-empty path segment (e.g.
    /// `https://es.example.com:9200/products`), the path segment is extracted
    /// as the index name and stripped from the base URL.
    pub fn new(url: impl Into<String>, index: impl Into<String>, flavor: EsFlavor) -> Self {
        Self {
            url: url.into(),
            index: index.into(),
            flavor,
            auth: EsAuth::None,
            read_mode: EsReadMode::Auto,
            slices: 1,
            page_size: 1000,
            keep_alive: "2m".to_string(),
            since_field: None,
            since: None,
            object_mode: EsObjectMode::Flatten,
            timeout: Duration::from_secs(120),
            mapping: FieldMappingConfig::default(),
            insecure_tls: false,
        }
    }
}

/// Result of an optional ID-diff delete reconciliation pass.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteReconcileReport {
    pub source_ids_count: u64,
    pub kosha_ids_count: u64,
    pub deleted_count: u64,
}

/// Metadata for one mapped ES/OS field extracted from `_mapping` + `_settings`.
#[derive(Debug, Clone)]
struct MappedFieldSpec {
    target_name: String,
    kosha_type: FieldType,
    /// Additional keyword multi-field names to emit alongside the primary field
    /// (e.g. `title.keyword`).
    keyword_subfields: Vec<String>,
    /// True if this field represents a `date_nanos` mapping.
    is_date_nanos: bool,
    /// True if this field should be serialized as JSON Keyword rather than flattened.
    json_blob: bool,
}

#[derive(Debug, Clone)]
struct ParsedMapping {
    schema: NamespaceSchema,
    fields_info: Vec<FieldMappingInfo>,
    field_specs: BTreeMap<String, MappedFieldSpec>,
    warnings: Vec<String>,
}

/// Which PIT API dialect succeeded when opening a PIT.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PitDialect {
    /// Elasticsearch (`POST /{index}/_pit`, `DELETE /_pit`)
    Elasticsearch,
    /// OpenSearch (`POST /{index}/_search/point_in_time`, `DELETE /_search/point_in_time`)
    OpenSearch,
}

/// Rejects a 2xx search page that Elasticsearch/OpenSearch marks as partial
/// (`timed_out`, or failed shards): accepting it would silently drop documents
/// from a copy and make delete reconciliation remove live ones.
fn ensure_complete_response(what: &str, resp: &Value) -> Result<(), MigrateError> {
    if resp.get("timed_out").and_then(Value::as_bool) == Some(true) {
        return Err(MigrateError::Source(format!(
            "{what} timed out and returned partial results"
        )));
    }
    let failed = resp
        .get("_shards")
        .and_then(|s| s.get("failed"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    if failed > 0 {
        let reasons = resp
            .get("_shards")
            .and_then(|s| s.get("failures"))
            .map(Value::to_string)
            .unwrap_or_default();
        return Err(MigrateError::Source(format!(
            "{what} returned partial results: {failed} shard(s) failed {reasons}"
        )));
    }
    Ok(())
}

/// Elasticsearch / OpenSearch `SourceConnector`.
pub struct ElasticsearchConnector {
    base_url: Url,
    index: String,
    flavor: EsFlavor,
    auth: EsAuth,
    read_mode: EsReadMode,
    slices: usize,
    page_size: usize,
    keep_alive: String,
    since_field: Option<String>,
    since: Option<String>,
    object_mode: EsObjectMode,
    mapping_cfg: FieldMappingConfig,
    http: HttpClient,
    parsed_mapping: OnceLock<ParsedMapping>,
}

impl ElasticsearchConnector {
    pub fn new(mut cfg: EsConnectorConfig) -> Result<Self, MigrateError> {
        let mut parsed = Url::parse(cfg.url.trim()).map_err(|e| {
            MigrateError::Config(format!(
                "invalid Elasticsearch/OpenSearch URL {:?}: {e}",
                cfg.url
            ))
        })?;

        // Extract Basic auth from URL userinfo if explicit auth was not given.
        if matches!(cfg.auth, EsAuth::None) && !parsed.username().is_empty() {
            let username = urlencoding::decode(parsed.username())
                .map(|c| c.into_owned())
                .unwrap_or_else(|_| parsed.username().to_string());
            let password = parsed
                .password()
                .map(|p| {
                    urlencoding::decode(p)
                        .map(|c| c.into_owned())
                        .unwrap_or_else(|_| p.to_string())
                })
                .unwrap_or_default();
            cfg.auth = EsAuth::Basic { username, password };
        }
        let _ = parsed.set_username("");
        let _ = parsed.set_password(None);

        // If index wasn't passed explicitly, extract it from the URL path.
        let mut index = cfg.index.trim().trim_matches('/').to_string();
        if index.is_empty() {
            let path = parsed.path().trim_matches('/');
            if !path.is_empty() {
                index = path.to_string();
                parsed.set_path("");
            }
        }
        if index.is_empty() {
            return Err(MigrateError::Config(
                "Elasticsearch/OpenSearch index name is required (pass --index <name> or include /<index> in --uri)".into(),
            ));
        }
        parsed.set_query(None);
        parsed.set_fragment(None);

        if cfg.since_field.is_some() != cfg.since.is_some() {
            return Err(MigrateError::Config(
                "--since-field and --since must be provided together".into(),
            ));
        }

        let mut builder = HttpClient::builder().timeout(cfg.timeout);
        if cfg.insecure_tls {
            builder = builder.danger_accept_invalid_certs(true);
        }
        let http = builder
            .build()
            .map_err(|e| MigrateError::Source(format!("build HTTP client: {e}")))?;

        Ok(Self {
            base_url: parsed,
            index,
            flavor: cfg.flavor,
            auth: cfg.auth,
            read_mode: cfg.read_mode,
            slices: cfg.slices.max(1),
            page_size: cfg.page_size.max(1),
            keep_alive: if cfg.keep_alive.trim().is_empty() {
                "2m".to_string()
            } else {
                cfg.keep_alive
            },
            since_field: cfg.since_field,
            since: cfg.since,
            object_mode: cfg.object_mode,
            mapping_cfg: cfg.mapping,
            http,
            parsed_mapping: OnceLock::new(),
        })
    }

    pub fn index(&self) -> &str {
        &self.index
    }

    pub fn base_url(&self) -> &Url {
        &self.base_url
    }

    /// Build the ES/OS query object (delta range filter if `--since-field` + `--since`
    /// are configured, otherwise `match_all`).
    fn build_query(&self) -> Value {
        if let (Some(field), Some(since)) = (&self.since_field, &self.since) {
            json!({
                "range": {
                    field: { "gte": since }
                }
            })
        } else {
            json!({ "match_all": {} })
        }
    }

    /// Perform an authenticated HTTP request against the ES/OS cluster with
    /// retry on transient 429/502/503/504 responses.
    fn request_json(
        &self,
        method: Method,
        path_and_query: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), MigrateError> {
        let base_str = self.base_url.as_str().trim_end_matches('/');
        let rel = if path_and_query.starts_with('/') {
            path_and_query.to_string()
        } else {
            format!("/{path_and_query}")
        };
        let full_url_str = format!("{base_str}{rel}");
        let url = Url::parse(&full_url_str).map_err(|e| {
            MigrateError::Source(format!("invalid request URL {full_url_str:?}: {e}"))
        })?;
        let payload_bytes = match body {
            Some(v) => serde_json::to_vec(v)
                .map_err(|e| MigrateError::Source(format!("serialize request body: {e}")))?,
            None => Vec::new(),
        };

        let max_retries = 4u32;
        for attempt in 0..=max_retries {
            let mut req = self.http.request(method.clone(), url.clone());
            if body.is_some() {
                req = req
                    .header("content-type", "application/json")
                    .body(payload_bytes.clone());
            }

            match &self.auth {
                EsAuth::None => {}
                EsAuth::Basic { username, password } => {
                    let encoded = base64::engine::general_purpose::STANDARD
                        .encode(format!("{username}:{password}"));
                    req = req.header("Authorization", format!("Basic {encoded}"));
                }
                EsAuth::ApiKey(raw) => {
                    let token = if raw.contains(':') {
                        base64::engine::general_purpose::STANDARD.encode(raw.as_bytes())
                    } else {
                        raw.clone()
                    };
                    req = req.header("Authorization", format!("ApiKey {token}"));
                }
                EsAuth::Bearer(token) => {
                    req = req.header("Authorization", format!("Bearer {token}"));
                }
                EsAuth::AwsSigV4 {
                    region,
                    service,
                    access_key_id,
                    secret_access_key,
                    session_token,
                } => {
                    let now = Utc::now();
                    let signed = sign_aws_sigv4(
                        method.as_str(),
                        &url,
                        &payload_bytes,
                        region,
                        service,
                        access_key_id,
                        secret_access_key,
                        session_token.as_deref(),
                        now,
                    );
                    for (k, v) in signed {
                        req = req.header(k, v);
                    }
                }
            }

            match req.send() {
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    let text = resp.text().unwrap_or_default();
                    let retryable = matches!(status, 429 | 502 | 503 | 504);
                    if retryable && attempt < max_retries {
                        std::thread::sleep(Duration::from_millis(200 * (1u64 << attempt)));
                        continue;
                    }
                    let parsed = if text.trim().is_empty() {
                        Value::Null
                    } else {
                        serde_json::from_str(&text).unwrap_or(Value::String(text))
                    };
                    return Ok((status, parsed));
                }
                Err(e) => {
                    if attempt < max_retries {
                        std::thread::sleep(Duration::from_millis(200 * (1u64 << attempt)));
                        continue;
                    }
                    return Err(MigrateError::Source(format!("{method} {rel} failed: {e}")));
                }
            }
        }
        Err(MigrateError::Source(format!(
            "{method} {rel} exhausted retries"
        )))
    }

    fn fetch_mapping(&self) -> Result<&ParsedMapping, MigrateError> {
        if let Some(cached) = self.parsed_mapping.get() {
            return Ok(cached);
        }
        let encoded_idx = urlencoding::encode(&self.index);
        let (m_status, mapping_resp) =
            self.request_json(Method::GET, &format!("/{encoded_idx}/_mapping"), None)?;
        if !(200..300).contains(&m_status) {
            return Err(MigrateError::Source(format!(
                "GET /{}/_mapping returned HTTP {m_status}: {mapping_resp}",
                self.index
            )));
        }

        let (s_status, settings_resp) = self
            .request_json(Method::GET, &format!("/{encoded_idx}/_settings"), None)
            .unwrap_or((404, Value::Null));
        let settings_val = if (200..300).contains(&s_status) {
            extract_index_section(&settings_resp, &self.index, "settings")
        } else {
            None
        };
        let mappings_val = extract_index_section(&mapping_resp, &self.index, "mappings");

        let parsed = translate_es_mapping(
            mappings_val,
            settings_val,
            self.object_mode,
            &self.mapping_cfg,
        );
        let _ = self.parsed_mapping.set(parsed);
        Ok(self.parsed_mapping.get().expect("just set"))
    }

    fn fetch_doc_count(&self) -> Option<u64> {
        let encoded_idx = urlencoding::encode(&self.index);
        let body = json!({ "query": self.build_query() });
        let (status, resp) = self
            .request_json(Method::POST, &format!("/{encoded_idx}/_count"), Some(&body))
            .ok()?;
        if (200..300).contains(&status) {
            resp.get("count").and_then(Value::as_u64)
        } else {
            None
        }
    }

    /// Try to open a Point-in-Time cursor according to `self.flavor`.
    fn open_pit(&self) -> Result<Option<(PitDialect, String)>, MigrateError> {
        let encoded_idx = urlencoding::encode(&self.index);
        let ka = urlencoding::encode(&self.keep_alive);
        let dialects = match self.flavor {
            EsFlavor::Elasticsearch => [PitDialect::Elasticsearch, PitDialect::OpenSearch],
            EsFlavor::OpenSearch => [PitDialect::OpenSearch, PitDialect::Elasticsearch],
        };

        let mut last_err = None;
        for dialect in dialects {
            let path = match dialect {
                PitDialect::Elasticsearch => format!("/{encoded_idx}/_pit?keep_alive={ka}"),
                PitDialect::OpenSearch => {
                    format!("/{encoded_idx}/_search/point_in_time?keep_alive={ka}")
                }
            };
            let (status, resp) = self.request_json(Method::POST, &path, None)?;
            if (200..300).contains(&status) {
                let pit_id = resp
                    .get("id")
                    .or_else(|| resp.get("pit_id"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
                if let Some(id) = pit_id {
                    return Ok(Some((dialect, id)));
                }
            }
            if matches!(status, 400 | 404 | 405 | 501) {
                last_err = Some(format!("HTTP {status}: {resp}"));
                continue;
            }
            return Err(MigrateError::Source(format!(
                "POST {path} returned HTTP {status}: {resp}"
            )));
        }

        if self.read_mode == EsReadMode::Pit {
            return Err(MigrateError::Source(format!(
                "PIT requested (--es-read-mode pit) but cluster rejected PIT endpoints ({})",
                last_err.unwrap_or_else(|| "unknown error".into())
            )));
        }
        Ok(None)
    }

    fn close_pit(&self, dialect: PitDialect, pit_id: &str) {
        let (path, body) = match dialect {
            PitDialect::Elasticsearch => ("/_pit", json!({ "id": pit_id })),
            PitDialect::OpenSearch => ("/_search/point_in_time", json!({ "pit_id": pit_id })),
        };
        let _ = self.request_json(Method::DELETE, path, Some(&body));
    }

    fn clear_scroll(&self, scroll_id: &str) {
        let _ = self.request_json(
            Method::DELETE,
            "/_search/scroll",
            Some(&json!({ "scroll_id": scroll_id })),
        );
    }

    /// Read one slice using PIT + `search_after`.
    #[allow(clippy::too_many_arguments)]
    fn read_slice_pit(
        &self,
        dialect: PitDialect,
        pit_id: String,
        slice_id: usize,
        slices: usize,
        query: &Value,
        source_enabled: bool,
        resume_after_offset: u64,
        mut on_hit: impl FnMut(u64, &Value) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        struct PitGuard<'a> {
            conn: &'a ElasticsearchConnector,
            dialect: PitDialect,
            pit_id: String,
        }
        impl Drop for PitGuard<'_> {
            fn drop(&mut self) {
                self.conn.close_pit(self.dialect, &self.pit_id);
            }
        }
        let mut guard = PitGuard {
            conn: self,
            dialect,
            pit_id,
        };

        let mut summary = PartitionReadSummary::default();
        let mut offset = 0u64;
        let mut search_after: Option<Vec<Value>> = None;

        loop {
            let mut body = json!({
                "size": self.page_size,
                "query": query,
                "pit": {
                    "id": guard.pit_id,
                    "keep_alive": self.keep_alive,
                },
                "sort": [{ "_shard_doc": "asc" }],
                "track_total_hits": false,
            });
            if !source_enabled {
                body["_source"] = Value::Bool(false);
            }
            if slices > 1 {
                body["slice"] = json!({
                    "id": slice_id,
                    "max": slices,
                });
            }
            if let Some(sa) = &search_after {
                body["search_after"] = Value::Array(sa.clone());
            }

            let (status, resp) = self.request_json(Method::POST, "/_search", Some(&body))?;
            if !(200..300).contains(&status) {
                return Err(MigrateError::Source(format!(
                    "PIT _search returned HTTP {status}: {resp}"
                )));
            }
            ensure_complete_response("PIT _search", &resp)?;
            // Refresh pit_id if the cluster rotated it.
            if let Some(new_pit) = resp.get("pit_id").and_then(Value::as_str) {
                guard.pit_id = new_pit.to_string();
            }

            let hits = resp
                .get("hits")
                .and_then(|h| h.get("hits"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if hits.is_empty() {
                break;
            }

            let mut last_sort: Option<Vec<Value>> = None;
            for hit in &hits {
                offset += 1;
                if let Some(sort_arr) = hit.get("sort").and_then(Value::as_array) {
                    last_sort = Some(sort_arr.clone());
                }
                if offset <= resume_after_offset {
                    continue;
                }
                summary.last_offset = offset;
                let cont = on_hit(offset, hit)?;
                summary.rows_read += 1;
                if !cont {
                    return Ok(summary);
                }
            }

            if hits.len() < self.page_size {
                break;
            }
            match last_sort {
                Some(sa) => search_after = Some(sa),
                None => break,
            }
        }

        Ok(summary)
    }

    /// Read one slice using `_search?scroll=...`.
    #[allow(clippy::too_many_arguments)]
    fn read_slice_scroll(
        &self,
        slice_id: usize,
        slices: usize,
        query: &Value,
        source_enabled: bool,
        resume_after_offset: u64,
        mut on_hit: impl FnMut(u64, &Value) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        struct ScrollGuard<'a> {
            conn: &'a ElasticsearchConnector,
            scroll_id: Option<String>,
        }
        impl Drop for ScrollGuard<'_> {
            fn drop(&mut self) {
                if let Some(id) = &self.scroll_id {
                    self.conn.clear_scroll(id);
                }
            }
        }

        let mut guard = ScrollGuard {
            conn: self,
            scroll_id: None,
        };
        let encoded_idx = urlencoding::encode(&self.index);
        let ka = urlencoding::encode(&self.keep_alive);
        let mut init_body = json!({
            "size": self.page_size,
            "query": query,
            "sort": ["_doc"],
            "track_total_hits": false,
        });
        if !source_enabled {
            init_body["_source"] = Value::Bool(false);
        }
        if slices > 1 {
            init_body["slice"] = json!({
                "id": slice_id,
                "max": slices,
            });
        }

        let init_path = format!("/{encoded_idx}/_search?scroll={ka}");
        let (status, mut resp) = self.request_json(Method::POST, &init_path, Some(&init_body))?;
        if !(200..300).contains(&status) {
            return Err(MigrateError::Source(format!(
                "POST {init_path} returned HTTP {status}: {resp}"
            )));
        }
        if let Some(sid) = resp.get("_scroll_id").and_then(Value::as_str) {
            guard.scroll_id = Some(sid.to_string());
        }
        ensure_complete_response(&init_path, &resp)?;

        let mut summary = PartitionReadSummary::default();
        let mut offset = 0u64;

        loop {
            if let Some(sid) = resp.get("_scroll_id").and_then(Value::as_str) {
                guard.scroll_id = Some(sid.to_string());
            }
            let hits = resp
                .get("hits")
                .and_then(|h| h.get("hits"))
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if hits.is_empty() {
                break;
            }

            for hit in &hits {
                offset += 1;
                if offset <= resume_after_offset {
                    continue;
                }
                summary.last_offset = offset;
                let cont = on_hit(offset, hit)?;
                summary.rows_read += 1;
                if !cont {
                    return Ok(summary);
                }
            }

            let Some(sid) = guard.scroll_id.clone() else {
                break;
            };
            let scroll_body = json!({
                "scroll": self.keep_alive,
                "scroll_id": sid,
            });
            let (st, next_resp) =
                self.request_json(Method::POST, "/_search/scroll", Some(&scroll_body))?;
            if !(200..300).contains(&st) {
                return Err(MigrateError::Source(format!(
                    "POST /_search/scroll returned HTTP {st}: {next_resp}"
                )));
            }
            if let Some(sid) = next_resp.get("_scroll_id").and_then(Value::as_str) {
                guard.scroll_id = Some(sid.to_string());
            }
            ensure_complete_response("POST /_search/scroll", &next_resp)?;
            resp = next_resp;
        }

        Ok(summary)
    }

    /// Perform an ID-diff delete reconciliation pass: scans all live `_id`s from
    /// Elasticsearch/OpenSearch (`_source: false`), diffs against Kosha's
    /// namespace document IDs, and deletes stale IDs from Kosha.
    pub fn reconcile_deletes(
        &self,
        sink: &dyn KoshaSink,
        namespace: &str,
        batch_size: usize,
    ) -> Result<DeleteReconcileReport, MigrateError> {
        let mut source_ids = BTreeSet::new();
        let match_all = json!({ "match_all": {} });

        // One unsliced snapshot: slices opened at different times can each miss
        // documents that move between them, and a missed id would be deleted.
        let pit_opt = match self.read_mode {
            EsReadMode::Scroll => None,
            EsReadMode::Auto | EsReadMode::Pit => self.open_pit()?,
        };
        let mut collect = |_offset: u64, hit: &Value| -> Result<bool, MigrateError> {
            if let Some(id) = hit.get("_id").and_then(Value::as_str) {
                source_ids.insert(id.to_string());
            }
            Ok(true)
        };
        if let Some((dialect, pit_id)) = pit_opt {
            self.read_slice_pit(dialect, pit_id, 0, 1, &match_all, false, 0, &mut collect)?;
        } else {
            self.read_slice_scroll(0, 1, &match_all, false, 0, &mut collect)?;
        }

        let kosha_ids = sink.list_doc_ids(namespace)?;
        let stale: Vec<String> = kosha_ids
            .iter()
            .filter(|id| !source_ids.contains(*id))
            .cloned()
            .collect();

        let mut deleted_count = 0u64;
        let chunk_sz = batch_size.max(1);
        for chunk in stale.chunks(chunk_sz) {
            deleted_count += sink.delete_doc_ids(namespace, chunk)?;
        }
        if deleted_count > 0 {
            sink.flush(namespace)?;
        }

        Ok(DeleteReconcileReport {
            source_ids_count: source_ids.len() as u64,
            kosha_ids_count: kosha_ids.len() as u64,
            deleted_count,
        })
    }

    fn hit_to_document(
        &self,
        hit: &Value,
        parsed: &ParsedMapping,
    ) -> Result<Document, RecordError> {
        let id = hit
            .get("_id")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| {
                RecordError::new(None, "ES/OS hit missing _id", Some(hit.to_string()))
            })?;

        let source_obj = match hit.get("_source") {
            Some(Value::Object(m)) => m,
            Some(Value::Null) | None => {
                return Ok(Document {
                    id: DocumentId(id),
                    fields: Vec::new(),
                });
            }
            Some(other) => {
                return Err(RecordError::new(
                    Some(id),
                    format!("expected JSON object in _source, got {other}"),
                    Some(hit.to_string()),
                ));
            }
        };

        let mut fields = Vec::new();
        convert_object_fields(
            source_obj,
            "",
            parsed,
            self.object_mode,
            &self.mapping_cfg,
            &mut fields,
        )
        .map_err(|reason| RecordError::new(Some(id.clone()), reason, Some(hit.to_string())))?;

        Ok(Document {
            id: DocumentId(id),
            fields,
        })
    }
}

impl SourceConnector for ElasticsearchConnector {
    fn kind(&self) -> &'static str {
        self.flavor.as_str()
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let parsed = self.fetch_mapping()?;
        let partitions = self.partitions()?;
        let estimated_rows = self.fetch_doc_count();

        Ok(InspectReport {
            source_kind: self.flavor.as_str().to_string(),
            source_uri: format!(
                "{}/{}",
                self.base_url.as_str().trim_end_matches('/'),
                self.index
            ),
            partitions,
            estimated_rows,
            estimated_bytes: None,
            fields: parsed.fields_info.clone(),
            schema: parsed.schema.clone(),
            synonym_sets: Default::default(),
            warnings: parsed.warnings.clone(),
        })
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        let base = format!(
            "{}/{}",
            self.base_url.as_str().trim_end_matches('/'),
            self.index
        );
        let mut out = Vec::with_capacity(self.slices);
        for slice_id in 0..self.slices {
            out.push(Partition {
                id: format!("{}#slice={}/{}", self.index, slice_id, self.slices),
                uri: base.clone(),
                sub_index: Some(slice_id),
                estimated_rows: None,
                estimated_bytes: None,
            });
        }
        Ok(out)
    }

    fn read_partition(
        &self,
        partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        let parsed = self.fetch_mapping()?;
        let slice_id = partition.sub_index.unwrap_or(0);
        let query = self.build_query();

        let pit_opt = match self.read_mode {
            EsReadMode::Scroll => None,
            EsReadMode::Auto | EsReadMode::Pit => self.open_pit()?,
        };

        let mut rows_failed = 0u64;
        let mut handle_hit = |offset: u64, hit: &Value| -> Result<bool, MigrateError> {
            let doc_res = self.hit_to_document(hit, parsed);
            if doc_res.is_err() {
                rows_failed += 1;
            }
            on_record(offset, doc_res)
        };

        let mut summary = if let Some((dialect, pit_id)) = pit_opt {
            self.read_slice_pit(
                dialect,
                pit_id,
                slice_id,
                self.slices,
                &query,
                true,
                resume_after_offset,
                &mut handle_hit,
            )?
        } else {
            self.read_slice_scroll(
                slice_id,
                self.slices,
                &query,
                true,
                resume_after_offset,
                &mut handle_hit,
            )?
        };
        summary.rows_failed = rows_failed;
        Ok(summary)
    }
}

/// Extract the `mappings` or `settings` section from an ES/OS index response
/// (handles both `{ "<index>": { "mappings": ... } }` and alias responses where
/// the top-level key is the backing index name).
fn extract_index_section<'a>(resp: &'a Value, index: &str, section: &str) -> Option<&'a Value> {
    let map = resp.as_object()?;
    if let Some(idx_obj) = map.get(index) {
        if let Some(sec) = idx_obj.get(section) {
            return Some(sec);
        }
    }
    if let Some(sec) = map.get(section) {
        return Some(sec);
    }
    map.values().find_map(|v| v.get(section))
}

/// Translate an ES/OS mapping + settings into a Kosha `NamespaceSchema`,
/// `FieldMappingInfo` list, per-field conversion specs, and warnings.
fn translate_es_mapping(
    mappings: Option<&Value>,
    settings: Option<&Value>,
    object_mode: EsObjectMode,
    cfg: &FieldMappingConfig,
) -> ParsedMapping {
    let null = Value::Null;
    let settings = settings.unwrap_or(&null);
    let analysis = settings
        .get("analysis")
        .or_else(|| settings.get("index").and_then(|i| i.get("analysis")))
        .unwrap_or(&null);

    let mut schema = cfg.explicit_schema.clone().unwrap_or_default();
    let mut fields_info = Vec::new();
    let mut field_specs = BTreeMap::new();
    let mut warnings = Vec::new();

    // Index-level default analyzer / default_search analyzer.
    if let Some(def) = analysis.get("analyzer").and_then(|a| a.get("default")) {
        let _ = def;
        match translate_analyzer("default", analysis) {
            Ok((chain, sw)) => {
                schema.default_analyzer = chain;
                schema.default_stopwords = sw;
            }
            Err(w) => warnings.push(w),
        }
    }
    if analysis
        .get("analyzer")
        .and_then(|a| a.get("default_search"))
        .is_some()
    {
        match translate_analyzer("default_search", analysis) {
            Ok((chain, sw)) => {
                schema.default_search_analyzer = chain;
                schema.default_search_stopwords = sw;
            }
            Err(w) => warnings.push(w),
        }
    }

    let properties = mappings
        .and_then(|m| m.get("properties"))
        .and_then(Value::as_object);

    if let Some(props) = properties {
        walk_es_properties(
            props,
            "",
            analysis,
            object_mode,
            cfg,
            &mut schema,
            &mut fields_info,
            &mut field_specs,
            &mut warnings,
        );
    }

    ParsedMapping {
        schema,
        fields_info,
        field_specs,
        warnings,
    }
}

#[allow(clippy::too_many_arguments)]
fn walk_es_properties(
    props: &Map<String, Value>,
    prefix: &str,
    analysis: &Value,
    object_mode: EsObjectMode,
    cfg: &FieldMappingConfig,
    schema: &mut NamespaceSchema,
    fields_info: &mut Vec<FieldMappingInfo>,
    field_specs: &mut BTreeMap<String, MappedFieldSpec>,
    warnings: &mut Vec<String>,
) {
    for (name, raw_spec) in props {
        let full_name = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };
        if !cfg.should_include(&full_name) {
            continue;
        }
        let Some(spec) = raw_spec.as_object() else {
            continue;
        };

        let declared_type = spec.get("type").and_then(Value::as_str).unwrap_or(
            if spec.contains_key("properties") {
                "object"
            } else {
                ""
            },
        );

        // Handle `object` and `nested` according to `object_mode`.
        if matches!(declared_type, "object" | "nested") {
            let should_flatten = matches!(
                (declared_type, object_mode),
                ("object", EsObjectMode::Flatten | EsObjectMode::FlattenAll)
                    | ("nested", EsObjectMode::FlattenAll)
            );
            if should_flatten {
                if let Some(sub_props) = spec.get("properties").and_then(Value::as_object) {
                    walk_es_properties(
                        sub_props,
                        &full_name,
                        analysis,
                        object_mode,
                        cfg,
                        schema,
                        fields_info,
                        field_specs,
                        warnings,
                    );
                    continue;
                }
            }
            let target_name = cfg.target_name(&full_name).to_string();
            let note = if declared_type == "nested" {
                Some("nested field stored as JSON Keyword (use --es-object-mode flatten-all to flatten subfields)".to_string())
            } else {
                Some("object field stored as JSON Keyword".to_string())
            };
            if let Some(n) = &note {
                warnings.push(format!("field {full_name:?}: {n}"));
            }
            schema
                .fields
                .entry(target_name.clone())
                .or_insert_with(|| field_schema_for(FieldType::Keyword));
            fields_info.push(FieldMappingInfo {
                source_name: full_name.clone(),
                target_name: target_name.clone(),
                source_type: declared_type.to_string(),
                kosha_type: FieldType::Keyword,
                vector_dim: None,
                note,
            });
            field_specs.insert(
                full_name,
                MappedFieldSpec {
                    target_name,
                    kosha_type: FieldType::Keyword,
                    keyword_subfields: Vec::new(),
                    is_date_nanos: false,
                    json_blob: true,
                },
            );
            continue;
        }

        let target_name = cfg.target_name(&full_name).to_string();
        let (inferred_type, vector_dim, mut note) = match declared_type {
            "text" | "match_only_text" => (FieldType::Text, None, None),
            "keyword" | "constant_keyword" | "wildcard" | "ip" | "version" => {
                (FieldType::Keyword, None, None)
            }
            "long" | "integer" | "short" | "byte" | "unsigned_long" => {
                (FieldType::Integer, None, None)
            }
            "double" | "float" | "half_float" | "scaled_float" => (FieldType::Float, None, None),
            "date" | "date_nanos" => (FieldType::Date, None, None),
            "boolean" => (FieldType::Boolean, None, None),
            "geo_point" => (FieldType::GeoPoint, None, None),
            "dense_vector" | "knn_vector" => {
                let dim = spec
                    .get("dims")
                    .or_else(|| spec.get("dimension"))
                    .and_then(Value::as_u64)
                    .map(|d| d as usize);
                let metric = spec
                    .get("similarity")
                    .or_else(|| spec.get("space_type"))
                    .or_else(|| spec.get("method").and_then(|m| m.get("space_type")))
                    .and_then(Value::as_str);
                let metric_note = metric.and_then(|m| {
                    let lower = m.to_ascii_lowercase();
                    if matches!(lower.as_str(), "cosine" | "cosinesimil") {
                        None
                    } else {
                        Some(format!(
                            "vector similarity {m:?} mapped to Kosha cosine vector index (normalize vectors if inner-product/L2 semantics are required)"
                        ))
                    }
                });
                (FieldType::Vector, dim, metric_note)
            }
            other if !other.is_empty() => (
                FieldType::Keyword,
                None,
                Some(format!("ES/OS type {other:?} mapped to Keyword")),
            ),
            _ => continue,
        };

        let kosha_type = cfg
            .explicit_type(&full_name, &target_name)
            .unwrap_or(inferred_type);

        let mut fschema = FieldSchema {
            field_type: Some(Value::String(
                field_type_to_proto_str(kosha_type).to_string(),
            )),
            indexed: if spec.get("index") == Some(&Value::Bool(false)) {
                Some(false)
            } else {
                Some(true)
            },
            stored: Some(true),
            ..Default::default()
        };

        if kosha_type == FieldType::Text {
            if let Some(analyzer_name) = spec.get("analyzer").and_then(Value::as_str) {
                match translate_analyzer(analyzer_name, analysis) {
                    Ok((chain, sw)) => {
                        fschema.analyzer = chain;
                        fschema.stopwords = sw;
                    }
                    Err(w) => {
                        warnings.push(format!("field {full_name:?}: {w}"));
                        note.get_or_insert(w);
                    }
                }
            }
            if let Some(search_analyzer_name) = spec.get("search_analyzer").and_then(Value::as_str)
            {
                match translate_analyzer(search_analyzer_name, analysis) {
                    Ok((chain, sw)) => {
                        fschema.search_analyzer = chain;
                        fschema.search_stopwords = sw;
                    }
                    Err(w) => {
                        warnings.push(format!("field {full_name:?} search_analyzer: {w}"));
                    }
                }
            }
        }

        if let Some(dim) = vector_dim {
            if kosha_type == FieldType::Vector {
                schema.vector_dims.insert(target_name.clone(), dim as u32);
            }
        }
        if let Some(n) = &note {
            warnings.push(format!("field {full_name:?}: {n}"));
        }

        schema.fields.entry(target_name.clone()).or_insert(fschema);
        fields_info.push(FieldMappingInfo {
            source_name: full_name.clone(),
            target_name: target_name.clone(),
            source_type: declared_type.to_string(),
            kosha_type,
            vector_dim: (kosha_type == FieldType::Vector)
                .then_some(vector_dim)
                .flatten(),
            note,
        });

        // Multi-fields (e.g. `fields.keyword`).
        let mut keyword_subfields = Vec::new();
        if let Some(sub_fields) = spec.get("fields").and_then(Value::as_object) {
            for (sub_name, sub_spec) in sub_fields {
                if sub_spec.get("type").and_then(Value::as_str) == Some("keyword") {
                    let sub_target = format!("{target_name}.{sub_name}");
                    schema
                        .fields
                        .entry(sub_target.clone())
                        .or_insert_with(|| FieldSchema {
                            field_type: Some(Value::String(
                                field_type_to_proto_str(FieldType::Keyword).to_string(),
                            )),
                            indexed: Some(true),
                            stored: Some(true),
                            ..Default::default()
                        });
                    fields_info.push(FieldMappingInfo {
                        source_name: format!("{full_name}.{sub_name}"),
                        target_name: sub_target.clone(),
                        source_type: "keyword (multi-field)".to_string(),
                        kosha_type: FieldType::Keyword,
                        vector_dim: None,
                        note: None,
                    });
                    keyword_subfields.push(sub_target);
                }
            }
        }

        field_specs.insert(
            full_name,
            MappedFieldSpec {
                target_name,
                kosha_type,
                keyword_subfields,
                is_date_nanos: declared_type == "date_nanos",
                json_blob: false,
            },
        );
    }
}

/// Translate an ES/OS built-in or custom analyzer name to a Kosha analyzer
/// chain (`Vec<String>`) plus optional custom stopword list.
fn translate_analyzer(
    name: &str,
    analysis: &Value,
) -> Result<(Vec<String>, Option<Vec<String>>), String> {
    let custom = analysis
        .get("analyzer")
        .and_then(|a| a.get(name))
        .and_then(Value::as_object);

    let Some(custom) = custom else {
        return builtin_analyzer(name).ok_or_else(|| {
            format!("analyzer {name:?} is not natively supported; falling back to Kosha default analyzer")
        });
    };

    let kind = custom
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("custom");
    if kind != "custom" {
        let (mut chain, _) = builtin_analyzer(kind).ok_or_else(|| {
            format!("analyzer {name:?} of type {kind:?} is not natively supported; falling back to default")
        })?;
        let sw = extract_stopwords(custom.get("stopwords"));
        if sw.is_some() && !chain.iter().any(|s| s == "stop" || s.starts_with("stop_")) {
            chain.push("stop".to_string());
        }
        return Ok((chain, sw));
    }

    let mut tokenizer = custom
        .get("tokenizer")
        .and_then(Value::as_str)
        .unwrap_or("standard")
        .to_string();
    let mut trailing_edge_ngram: Option<String> = None;

    if let Some(tok_spec) = analysis
        .get("tokenizer")
        .and_then(|t| t.get(&tokenizer))
        .and_then(Value::as_object)
    {
        let tok_type = tok_spec.get("type").and_then(Value::as_str).unwrap_or("");
        if matches!(tok_type, "edge_ngram" | "edgeNGram") {
            let min_g = tok_spec
                .get("min_gram")
                .and_then(Value::as_u64)
                .unwrap_or(1);
            let max_g = tok_spec
                .get("max_gram")
                .and_then(Value::as_u64)
                .unwrap_or(2);
            let has_token_chars = tok_spec
                .get("token_chars")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty());
            tokenizer = if has_token_chars {
                "standard@2".to_string()
            } else {
                "keyword".to_string()
            };
            trailing_edge_ngram = Some(format!("edge_ngram:{min_g}:{max_g}"));
        } else {
            tokenizer = tok_type.to_string();
        }
    }

    if !matches!(
        tokenizer.as_str(),
        "standard" | "standard@2" | "whitespace" | "keyword" | "path_hierarchy"
    ) {
        return Err(format!(
            "custom analyzer {name:?} uses unsupported tokenizer {tokenizer:?}; falling back to default"
        ));
    }

    let mut chain = vec![tokenizer];
    let mut stopwords_override: Option<Vec<String>> = None;

    let filters: Vec<&str> = match custom.get("filter") {
        Some(Value::String(s)) => vec![s.as_str()],
        Some(Value::Array(arr)) => arr.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };

    for f in filters {
        if let Some(f_spec) = analysis
            .get("filter")
            .and_then(|m| m.get(f))
            .and_then(Value::as_object)
        {
            let f_type = f_spec.get("type").and_then(Value::as_str).unwrap_or(f);
            match f_type {
                "lowercase" => chain.push("lowercase".to_string()),
                "asciifolding" => chain.push("asciifolding".to_string()),
                "stop" => {
                    chain.push("stop".to_string());
                    if let Some(sw) = extract_stopwords(f_spec.get("stopwords")) {
                        stopwords_override = Some(sw);
                    }
                }
                "porter_stem" | "english_stem" | "kstem" | "stemmer" => {
                    chain.push("stem".to_string());
                }
                "snowball" => {
                    let lang = f_spec
                        .get("language")
                        .and_then(Value::as_str)
                        .unwrap_or("english")
                        .to_ascii_lowercase();
                    if lang == "english" {
                        chain.push("stem".to_string());
                    } else {
                        chain.push(lang);
                    }
                }
                "edge_ngram" | "edgeNGram" => {
                    let min_g = f_spec.get("min_gram").and_then(Value::as_u64).unwrap_or(1);
                    let max_g = f_spec.get("max_gram").and_then(Value::as_u64).unwrap_or(2);
                    chain.push(format!("edge_ngram:{min_g}:{max_g}"));
                }
                other => {
                    return Err(format!(
                        "custom analyzer {name:?} uses unsupported filter {other:?}; falling back to default"
                    ));
                }
            }
        } else {
            match f {
                "lowercase" => chain.push("lowercase".to_string()),
                "asciifolding" => chain.push("asciifolding".to_string()),
                "stop" => chain.push("stop".to_string()),
                "porter_stem" | "english_stem" | "stem" | "kstem" => {
                    chain.push("stem".to_string());
                }
                other => {
                    return Err(format!(
                        "custom analyzer {name:?} uses unsupported filter {other:?}; falling back to default"
                    ));
                }
            }
        }
    }

    if let Some(eg) = trailing_edge_ngram {
        chain.push(eg);
    }

    Ok((chain, stopwords_override))
}

fn builtin_analyzer(name: &str) -> Option<(Vec<String>, Option<Vec<String>>)> {
    let chain: Vec<&str> = match name {
        "standard" => vec!["standard"],
        "whitespace" => vec!["whitespace"],
        "keyword" => vec!["keyword"],
        "simple" => vec!["standard", "lowercase"],
        "stop" => vec!["standard", "lowercase", "stop"],
        "english" => vec!["standard", "lowercase", "stop", "stem"],
        lang @ ("arabic" | "danish" | "dutch" | "finnish" | "french" | "german" | "greek"
        | "hindi" | "hungarian" | "italian" | "norwegian" | "portuguese" | "romanian"
        | "russian" | "sinhala" | "spanish" | "swedish" | "tamil" | "turkish") => {
            vec!["standard", "lowercase", lang]
        }
        _ => return None,
    };
    Some((chain.into_iter().map(str::to_string).collect(), None))
}

fn extract_stopwords(v: Option<&Value>) -> Option<Vec<String>> {
    match v? {
        Value::Array(arr) => {
            let words: Vec<String> = arr
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect();
            if words.is_empty() {
                None
            } else {
                Some(words)
            }
        }
        _ => None,
    }
}

/// Recursively convert an ES/OS `_source` JSON object into Kosha `Field`s using
/// the translated mapping specs and `EsObjectMode`.
fn convert_object_fields(
    obj: &Map<String, Value>,
    prefix: &str,
    parsed: &ParsedMapping,
    object_mode: EsObjectMode,
    cfg: &FieldMappingConfig,
    out: &mut Vec<Field>,
) -> Result<(), String> {
    for (key, val) in obj {
        if val.is_null() {
            continue;
        }
        let full_name = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}.{key}")
        };
        if !cfg.should_include(&full_name) {
            continue;
        }

        if let Some(spec) = parsed.field_specs.get(&full_name) {
            if spec.json_blob {
                let serialized = serde_json::to_string(val).unwrap_or_default();
                out.push(Field::keyword(&spec.target_name, serialized));
            } else {
                emit_mapped_value(spec, val, out)?;
            }
            continue;
        }

        // Handle unmapped nested objects / arrays of objects according to object_mode.
        match val {
            Value::Object(sub_obj) => {
                if matches!(
                    object_mode,
                    EsObjectMode::Flatten | EsObjectMode::FlattenAll
                ) {
                    convert_object_fields(sub_obj, &full_name, parsed, object_mode, cfg, out)?;
                } else {
                    let target = cfg.target_name(&full_name);
                    out.push(Field::keyword(
                        target,
                        serde_json::to_string(val).unwrap_or_default(),
                    ));
                }
            }
            Value::Array(arr)
                if !arr.is_empty()
                    && arr.iter().all(Value::is_object)
                    && object_mode == EsObjectMode::FlattenAll =>
            {
                for elem in arr {
                    if let Value::Object(sub_obj) = elem {
                        convert_object_fields(sub_obj, &full_name, parsed, object_mode, cfg, out)?;
                    }
                }
            }
            other => {
                let target = cfg.target_name(&full_name);
                let inferred = cfg
                    .explicit_type(&full_name, target)
                    .or_else(|| infer_json_value_type(other, cfg.min_vector_dim).map(|(t, _)| t))
                    .unwrap_or(FieldType::Text);
                out.extend(json_value_to_fields(target, other, inferred)?);
            }
        }
    }
    Ok(())
}

fn emit_mapped_value(
    spec: &MappedFieldSpec,
    val: &Value,
    out: &mut Vec<Field>,
) -> Result<(), String> {
    match spec.kosha_type {
        FieldType::Date => {
            emit_es_date(&spec.target_name, val, spec.is_date_nanos, out)?;
        }
        FieldType::GeoPoint => {
            emit_es_geo_point(&spec.target_name, val, out)?;
        }
        _ => {
            let fields = json_value_to_fields(&spec.target_name, val, spec.kosha_type)?;
            for sub in &spec.keyword_subfields {
                for f in &fields {
                    out.push(Field::keyword(sub, f.value.clone()));
                }
            }
            out.extend(fields);
        }
    }
    Ok(())
}

fn emit_es_date(
    name: &str,
    val: &Value,
    is_nanos: bool,
    out: &mut Vec<Field>,
) -> Result<(), String> {
    match val {
        Value::Null => Ok(()),
        Value::Array(arr) => {
            for elem in arr {
                emit_es_date(name, elem, is_nanos, out)?;
            }
            Ok(())
        }
        Value::String(s) => {
            out.push(Field::date_val(name, s.clone()));
            Ok(())
        }
        Value::Number(n) => {
            let raw = n
                .as_i64()
                .ok_or_else(|| format!("date field {name:?}: unsupported number {n}"))?;
            let dt = if is_nanos {
                DateTime::from_timestamp_nanos(raw)
            } else if raw.abs() >= 100_000_000_000 {
                // Epoch milliseconds (standard ES `date`)
                DateTime::<Utc>::from_timestamp_millis(raw)
                    .ok_or_else(|| format!("date field {name:?}: invalid epoch millis {raw}"))?
            } else {
                // Epoch seconds
                DateTime::<Utc>::from_timestamp(raw, 0)
                    .ok_or_else(|| format!("date field {name:?}: invalid epoch seconds {raw}"))?
            };
            out.push(Field::date_val(name, dt.to_rfc3339()));
            Ok(())
        }
        other => Err(format!("date field {name:?}: unexpected value {other}")),
    }
}

fn emit_es_geo_point(name: &str, val: &Value, out: &mut Vec<Field>) -> Result<(), String> {
    match val {
        Value::Null => Ok(()),
        // GeoJSON `[lon, lat]` array
        Value::Array(arr) if arr.len() == 2 && arr[0].is_number() && arr[1].is_number() => {
            let lon = arr[0].as_f64().unwrap();
            let lat = arr[1].as_f64().unwrap();
            out.push(Field::geo_point(name, lat, lon));
            Ok(())
        }
        // Multi-valued geo_point array
        Value::Array(arr) => {
            for elem in arr {
                emit_es_geo_point(name, elem, out)?;
            }
            Ok(())
        }
        Value::Object(map) => {
            let lat = map
                .get("lat")
                .and_then(Value::as_f64)
                .ok_or_else(|| format!("geo_point {name:?}: missing numeric lat"))?;
            let lon = map
                .get("lon")
                .or_else(|| map.get("lng"))
                .and_then(Value::as_f64)
                .ok_or_else(|| format!("geo_point {name:?}: missing numeric lon"))?;
            out.push(Field::geo_point(name, lat, lon));
            Ok(())
        }
        Value::String(s) => {
            let (lat_s, lon_s) = s
                .split_once(',')
                .ok_or_else(|| format!("geo_point {name:?}: expected \"lat,lon\", got {s:?}"))?;
            let lat: f64 = lat_s
                .trim()
                .parse()
                .map_err(|_| format!("geo_point {name:?}: invalid lat {lat_s:?}"))?;
            let lon: f64 = lon_s
                .trim()
                .parse()
                .map_err(|_| format!("geo_point {name:?}: invalid lon {lon_s:?}"))?;
            out.push(Field::geo_point(name, lat, lon));
            Ok(())
        }
        other => Err(format!("geo_point {name:?}: unsupported value {other}")),
    }
}

// ---------------------------------------------------------------------------
// AWS Signature Version 4 (pure Rust using `sha2::Sha256`)
// ---------------------------------------------------------------------------

/// Compute AWS Signature Version 4 headers for an HTTP request.
#[allow(clippy::too_many_arguments)]
pub fn sign_aws_sigv4(
    method: &str,
    url: &Url,
    payload: &[u8],
    region: &str,
    service: &str,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: Option<&str>,
    now: DateTime<Utc>,
) -> Vec<(String, String)> {
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();

    let host = match url.port() {
        Some(p) => format!("{}:{p}", url.host_str().unwrap_or("")),
        None => url.host_str().unwrap_or("").to_string(),
    };

    let canonical_uri = if url.path().is_empty() {
        "/".to_string()
    } else {
        url.path().to_string()
    };

    let mut query_pairs: Vec<(String, String)> = url
        .query_pairs()
        .map(|(k, v)| (aws_uri_encode(&k), aws_uri_encode(&v)))
        .collect();
    query_pairs.sort();
    let canonical_querystring = query_pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");

    let payload_hash = sha256_hex(payload);

    let mut headers_map: BTreeMap<String, String> = BTreeMap::new();
    headers_map.insert("host".to_string(), host);
    headers_map.insert("x-amz-content-sha256".to_string(), payload_hash.clone());
    headers_map.insert("x-amz-date".to_string(), amz_date.clone());
    if let Some(tok) = session_token {
        headers_map.insert("x-amz-security-token".to_string(), tok.to_string());
    }

    let canonical_headers = headers_map
        .iter()
        .map(|(k, v)| format!("{k}:{}\n", v.trim()))
        .collect::<String>();
    let signed_headers = headers_map.keys().cloned().collect::<Vec<_>>().join(";");

    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_querystring}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );

    let credential_scope = format!("{date_stamp}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );

    let k_date = hmac_sha256(
        format!("AWS4{secret_access_key}").as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex_lower(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key_id}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );

    let mut out = vec![
        ("x-amz-date".to_string(), amz_date),
        ("x-amz-content-sha256".to_string(), payload_hash),
        ("Authorization".to_string(), authorization),
    ];
    if let Some(tok) = session_token {
        out.push(("x-amz-security-token".to_string(), tok.to_string()));
    }
    out
}

fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex_lower(&hasher.finalize())
}

/// RFC 2104 HMAC-SHA256 using `sha2::Sha256`.
fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut key_block = [0u8; BLOCK];
    if key.len() > BLOCK {
        let mut h = Sha256::new();
        h.update(key);
        key_block[..32].copy_from_slice(&h.finalize());
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }

    let mut ipad = [0x36u8; BLOCK];
    let mut opad = [0x5cu8; BLOCK];
    for i in 0..BLOCK {
        ipad[i] ^= key_block[i];
        opad[i] ^= key_block[i];
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(data);
    let inner_hash = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_hash);
    let out = outer.finalize();
    let mut res = [0u8; 32];
    res.copy_from_slice(&out);
    res
}

fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

fn aws_uri_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
