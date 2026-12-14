//! Target Kosha sink trait and adaptive HTTP writer with retry/backoff and
//! S3-WAL segment-sprawl guardrails (#785).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use kosha_core::{Document, IndexRequest, NamespaceId, NamespaceSchema};
use rand::Rng;
use reqwest::blocking::Client as HttpClient;
use reqwest::Method;
use serde_json::{json, Value};

use crate::connector::MigrateError;

/// Subset of `/v1/namespaces/{ns}/stats` used for backpressure guardrails and
/// post-copy count verification.
#[derive(Debug, Clone, Default)]
pub struct NamespaceStats {
    pub document_count: u64,
    pub segment_count: u64,
}

/// Abstract target sink so `MigrationEngine` can be tested with in-memory mocks
/// as well as the real HTTP `/v1` client.
pub trait KoshaSink: Send + Sync {
    /// Create the namespace with `schema` if it does not already exist.
    fn ensure_namespace(
        &self,
        namespace: &str,
        schema: Option<&NamespaceSchema>,
    ) -> Result<(), MigrateError>;

    /// Upsert a tenant-scoped synonym set (`PUT /v1/synonyms/{name}`, #947)
    /// before creating a namespace schema that references `synonym:<name>`.
    fn ensure_synonym_set(&self, _name: &str, _rules: &[String]) -> Result<(), MigrateError> {
        Ok(())
    }

    /// Write a batch of documents to `namespace`. Returns `(written_count, retry_count)`.
    fn write_batch(
        &self,
        namespace: &str,
        documents: &[Document],
    ) -> Result<(u64, u64), MigrateError>;

    /// Flush buffered writes in `namespace`.
    fn flush(&self, namespace: &str) -> Result<(), MigrateError>;

    /// Read namespace stats (document count + segment count).
    fn namespace_stats(&self, namespace: &str) -> Result<NamespaceStats, MigrateError>;

    /// Enumerate all document IDs currently present in `namespace` (used by
    /// optional ID-diff delete reconciliation).
    fn list_doc_ids(&self, _namespace: &str) -> Result<BTreeSet<String>, MigrateError> {
        Err(MigrateError::Sink(
            "this sink does not support listing document IDs for delete reconciliation".into(),
        ))
    }

    /// Delete documents with the given IDs from `namespace`. Returns the number
    /// of deleted documents reported by Kosha.
    fn delete_doc_ids(&self, _namespace: &str, _ids: &[String]) -> Result<u64, MigrateError> {
        Err(MigrateError::Sink(
            "this sink does not support deleting document IDs for delete reconciliation".into(),
        ))
    }
}

/// Configuration for `HttpKoshaSink`.
#[derive(Debug, Clone)]
pub struct HttpSinkConfig {
    pub host: String,
    pub api_key: Option<String>,
    pub timeout: Duration,
    pub max_retries: u32,
    pub base_backoff: Duration,
    pub max_backoff: Duration,
}

impl HttpSinkConfig {
    pub fn new(host: impl Into<String>, api_key: Option<String>) -> Self {
        Self {
            host: host.into().trim_end_matches('/').to_string(),
            api_key,
            timeout: Duration::from_secs(120),
            max_retries: 6,
            base_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(15),
        }
    }
}

/// Production HTTP `/v1` sink with retry on 429/503/5xx (honoring `Retry-After`)
/// and full-jitter exponential backoff.
pub struct HttpKoshaSink {
    http: HttpClient,
    cfg: HttpSinkConfig,
    total_retries: AtomicU64,
}

impl HttpKoshaSink {
    pub fn new(cfg: HttpSinkConfig) -> Result<Self, MigrateError> {
        let http = HttpClient::builder()
            .timeout(cfg.timeout)
            .build()
            .map_err(|e| MigrateError::Sink(format!("build HTTP client: {e}")))?;
        Ok(Self {
            http,
            cfg,
            total_retries: AtomicU64::new(0),
        })
    }

    pub fn total_retries(&self) -> u64 {
        self.total_retries.load(Ordering::Relaxed)
    }

    fn send_with_retry(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        accept_conflict: bool,
    ) -> Result<(Value, u64), MigrateError> {
        let url = format!("{}{}", self.cfg.host, path);
        let mut retries = 0u64;

        for attempt in 0..=self.cfg.max_retries {
            let mut req = self
                .http
                .request(method.clone(), &url)
                .header("content-type", "application/json");
            if let Some(key) = &self.cfg.api_key {
                req = req
                    .header("Authorization", format!("Bearer {key}"))
                    .header("X-Api-Key", key);
            }
            if let Some(b) = body {
                req = req.json(b);
            }

            match req.send() {
                Ok(resp) => {
                    let status = resp.status();
                    let retry_after = resp
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(parse_retry_after);
                    let text = resp.text().unwrap_or_default();

                    if status.is_success() || (accept_conflict && status.as_u16() == 409) {
                        let parsed = if text.trim().is_empty() {
                            Value::Null
                        } else {
                            serde_json::from_str(&text).unwrap_or(Value::Null)
                        };
                        return Ok((parsed, retries));
                    }

                    let retryable = status.as_u16() == 429
                        || status.as_u16() == 503
                        || status.as_u16() == 502
                        || status.as_u16() == 504
                        || status.as_u16() == 408;
                    if retryable && attempt < self.cfg.max_retries {
                        retries += 1;
                        self.total_retries.fetch_add(1, Ordering::Relaxed);
                        let delay = retry_after.unwrap_or_else(|| {
                            jittered_backoff(attempt, self.cfg.base_backoff, self.cfg.max_backoff)
                        });
                        std::thread::sleep(delay);
                        continue;
                    }

                    let msg = serde_json::from_str::<Value>(&text)
                        .ok()
                        .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(str::to_string))
                        .unwrap_or_else(|| text.chars().take(400).collect());
                    return Err(MigrateError::Sink(format!(
                        "{method} {path} -> HTTP {}: {msg}",
                        status.as_u16()
                    )));
                }
                Err(e) => {
                    if attempt < self.cfg.max_retries {
                        retries += 1;
                        self.total_retries.fetch_add(1, Ordering::Relaxed);
                        let delay =
                            jittered_backoff(attempt, self.cfg.base_backoff, self.cfg.max_backoff);
                        std::thread::sleep(delay);
                        continue;
                    }
                    return Err(MigrateError::Sink(format!(
                        "{method} {path} transport error after {} retries: {e}",
                        self.cfg.max_retries
                    )));
                }
            }
        }

        Err(MigrateError::Sink(format!(
            "{method} {path} exhausted retries"
        )))
    }
}

impl KoshaSink for HttpKoshaSink {
    fn ensure_namespace(
        &self,
        namespace: &str,
        schema: Option<&NamespaceSchema>,
    ) -> Result<(), MigrateError> {
        let mut payload = json!({ "namespace": namespace });
        if let Some(s) = schema {
            let mut schema_val = serde_json::to_value(s)
                .map_err(|e| MigrateError::Sink(format!("serialize schema: {e}")))?;
            if let Some(obj) = schema_val.as_object_mut() {
                // `POST /v1/namespaces` rejects `vector_dims` (vector dimensions
                // are inferred on first vector write).
                obj.remove("vector_dims");
            }
            payload["schema"] = schema_val;
        }
        self.send_with_retry(Method::POST, "/v1/namespaces", Some(&payload), true)?;
        Ok(())
    }

    fn ensure_synonym_set(&self, name: &str, rules: &[String]) -> Result<(), MigrateError> {
        let path = format!("/v1/synonyms/{}", encode_ns(name));
        let payload = json!({ "rules": rules });
        self.send_with_retry(Method::PUT, &path, Some(&payload), false)?;
        Ok(())
    }

    fn write_batch(
        &self,
        namespace: &str,
        documents: &[Document],
    ) -> Result<(u64, u64), MigrateError> {
        if documents.is_empty() {
            return Ok((0, 0));
        }
        let body = IndexRequest {
            disable_backpressure: false,
            condition: None,
            namespace: NamespaceId(namespace.to_string()),
            documents: documents.to_vec(),
        };
        let val = serde_json::to_value(&body)
            .map_err(|e| MigrateError::Sink(format!("serialize batch: {e}")))?;
        let path = format!("/v1/namespaces/{}/documents", encode_ns(namespace));
        let (_resp, retries) = self.send_with_retry(Method::POST, &path, Some(&val), false)?;
        Ok((documents.len() as u64, retries))
    }

    fn flush(&self, namespace: &str) -> Result<(), MigrateError> {
        let path = format!("/v1/namespaces/{}/flush", encode_ns(namespace));
        self.send_with_retry(Method::POST, &path, Some(&json!({})), false)?;
        Ok(())
    }

    fn namespace_stats(&self, namespace: &str) -> Result<NamespaceStats, MigrateError> {
        let path = format!("/v1/namespaces/{}/stats", encode_ns(namespace));
        let (val, _) = self.send_with_retry(Method::GET, &path, None, false)?;
        let doc_count = val
            .get("documents")
            .or_else(|| val.get("live_docs"))
            .or_else(|| val.get("document_count"))
            .or_else(|| val.get("total_docs"))
            .or_else(|| val.get("num_docs"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let segment_count = val
            .get("segments")
            .or_else(|| val.get("segment_count"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        Ok(NamespaceStats {
            document_count: doc_count,
            segment_count,
        })
    }

    fn list_doc_ids(&self, namespace: &str) -> Result<BTreeSet<String>, MigrateError> {
        let path = format!("/v1/namespaces/{}/search", encode_ns(namespace));
        let page_size = 1000usize;
        let mut ids = BTreeSet::new();
        let mut search_after: Option<Vec<String>> = None;

        loop {
            let mut body = json!({
                "namespace": namespace,
                "query_text": "",
                "filter": { "match_all": {} },
                "max_results": page_size,
                "sort": [{ "_id": { "order": "asc" } }],
                "include_fields": [],
            });
            if let Some(sa) = &search_after {
                body["search_after"] = json!(sa);
            }
            let (val, _) = self.send_with_retry(Method::POST, &path, Some(&body), false)?;
            let Some(results) = val.get("results").and_then(Value::as_array) else {
                break;
            };
            if results.is_empty() {
                break;
            }
            let mut last_id: Option<String> = None;
            for hit in results {
                let id_str = hit.get("doc_id").and_then(|v| {
                    v.as_str().map(str::to_string).or_else(|| {
                        v.as_array()
                            .and_then(|a| a.first()?.as_str())
                            .map(str::to_string)
                    })
                });
                if let Some(id) = id_str {
                    last_id = Some(id.clone());
                    ids.insert(id);
                }
            }
            if results.len() < page_size {
                break;
            }
            match last_id {
                Some(id) => search_after = Some(vec![id]),
                None => break,
            }
        }
        Ok(ids)
    }

    fn delete_doc_ids(&self, namespace: &str, ids: &[String]) -> Result<u64, MigrateError> {
        if ids.is_empty() {
            return Ok(0);
        }
        let path = format!("/v1/namespaces/{}/delete", encode_ns(namespace));
        let mut total_deleted = 0u64;
        for chunk in ids.chunks(500) {
            let body = json!({
                "filter": { "ids": { "values": chunk } }
            });
            let (val, _) = self.send_with_retry(Method::POST, &path, Some(&body), false)?;
            let deleted = val
                .get("deleted")
                .and_then(Value::as_u64)
                .unwrap_or(chunk.len() as u64);
            total_deleted += deleted;
        }
        Ok(total_deleted)
    }
}

fn encode_ns(namespace: &str) -> String {
    urlencoding::encode(namespace).into_owned()
}

pub(crate) fn parse_retry_after(raw: &str) -> Option<Duration> {
    let secs: f64 = raw.trim().parse().ok()?;
    if secs.is_finite() && secs >= 0.0 {
        Some(Duration::from_secs_f64(secs.min(120.0)))
    } else {
        None
    }
}

fn jittered_backoff(attempt: u32, base: Duration, max: Duration) -> Duration {
    let exp = base.saturating_mul(1u32 << attempt.min(16));
    let capped = exp.min(max);
    let max_ms = capped.as_millis().max(1) as u64;
    let ms = rand::rng().random_range(0..=max_ms);
    Duration::from_millis(ms.max(10))
}
