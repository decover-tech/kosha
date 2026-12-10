//! Shared HTTP client, retry/backoff, sparse-vector, and synonym helpers for
//! remote database source connectors (#967).

use std::time::Duration;

use kosha_core::{Field, FieldType, SparseVector};
use rand::Rng;
use reqwest::blocking::Client as HttpClient;
use reqwest::Method;
use serde_json::Value;

use crate::connector::MigrateError;
use crate::writer::parse_retry_after;

/// Thin blocking HTTP helper with retry on 429/502/503/504/408 and transport
/// errors, used by remote vector/search source connectors.
#[derive(Clone)]
pub(crate) struct SourceHttpClient {
    http: HttpClient,
    base_url: String,
    headers: Vec<(String, String)>,
    max_retries: u32,
    base_backoff: Duration,
    max_backoff: Duration,
}

impl SourceHttpClient {
    pub(crate) fn new(
        base_url: impl Into<String>,
        headers: Vec<(String, String)>,
        timeout: Duration,
    ) -> Result<Self, MigrateError> {
        let http = HttpClient::builder()
            .timeout(timeout)
            .build()
            .map_err(|e| MigrateError::Source(format!("build HTTP client: {e}")))?;
        Ok(Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            headers,
            max_retries: 4,
            base_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(10),
        })
    }

    pub(crate) fn base_url(&self) -> &str {
        &self.base_url
    }

    pub(crate) fn get_json(&self, path: &str) -> Result<Value, MigrateError> {
        self.request_json(Method::GET, path, None)
    }

    pub(crate) fn post_json(&self, path: &str, body: &Value) -> Result<Value, MigrateError> {
        self.request_json(Method::POST, path, Some(body))
    }

    pub(crate) fn request_json(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, MigrateError> {
        let text = self.request_text(method, path, body)?;
        if text.trim().is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str(&text)
            .map_err(|e| MigrateError::Source(format!("invalid JSON from {path}: {e}")))
    }

    pub(crate) fn request_text(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<String, MigrateError> {
        let url = format!("{}{}", self.base_url, path);
        for attempt in 0..=self.max_retries {
            let mut req = self.http.request(method.clone(), &url);
            for (k, v) in &self.headers {
                req = req.header(k.as_str(), v.as_str());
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

                    if status.is_success() {
                        return Ok(text);
                    }

                    let code = status.as_u16();
                    let retryable = matches!(code, 408 | 429 | 502 | 503 | 504);
                    if retryable && attempt < self.max_retries {
                        let delay = retry_after.unwrap_or_else(|| {
                            jittered_backoff(attempt, self.base_backoff, self.max_backoff)
                        });
                        std::thread::sleep(delay);
                        continue;
                    }

                    let snippet: String = text.chars().take(400).collect();
                    return Err(MigrateError::Source(format!(
                        "{method} {path} -> HTTP {code}: {snippet}"
                    )));
                }
                Err(e) => {
                    if attempt < self.max_retries {
                        let delay = jittered_backoff(attempt, self.base_backoff, self.max_backoff);
                        std::thread::sleep(delay);
                        continue;
                    }
                    return Err(MigrateError::Source(format!(
                        "{method} {path} transport error: {e}"
                    )));
                }
            }
        }
        Err(MigrateError::Source(format!(
            "{method} {path} exhausted retries"
        )))
    }

    /// Open a streaming blocking response (used for JSONL export endpoints such
    /// as Typesense's `/documents/export`).
    pub(crate) fn get_stream(
        &self,
        path: &str,
    ) -> Result<reqwest::blocking::Response, MigrateError> {
        let url = format!("{}{}", self.base_url, path);
        for attempt in 0..=self.max_retries {
            let mut req = self.http.get(&url);
            for (k, v) in &self.headers {
                req = req.header(k.as_str(), v.as_str());
            }
            match req.send() {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        return Ok(resp);
                    }
                    let retry_after = resp
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok())
                        .and_then(parse_retry_after);
                    let code = status.as_u16();
                    let text = resp.text().unwrap_or_default();
                    let retryable = matches!(code, 408 | 429 | 502 | 503 | 504);
                    if retryable && attempt < self.max_retries {
                        let delay = retry_after.unwrap_or_else(|| {
                            jittered_backoff(attempt, self.base_backoff, self.max_backoff)
                        });
                        std::thread::sleep(delay);
                        continue;
                    }
                    let snippet: String = text.chars().take(400).collect();
                    return Err(MigrateError::Source(format!(
                        "GET {path} -> HTTP {code}: {snippet}"
                    )));
                }
                Err(e) => {
                    if attempt < self.max_retries {
                        let delay = jittered_backoff(attempt, self.base_backoff, self.max_backoff);
                        std::thread::sleep(delay);
                        continue;
                    }
                    return Err(MigrateError::Source(format!(
                        "GET {path} transport error: {e}"
                    )));
                }
            }
        }
        Err(MigrateError::Source(format!(
            "GET {path} exhausted retries"
        )))
    }
}

fn jittered_backoff(attempt: u32, base: Duration, max: Duration) -> Duration {
    let exp = base.saturating_mul(1u32 << attempt.min(16));
    let capped = exp.min(max);
    let max_ms = capped.as_millis().max(1) as u64;
    let ms = rand::rng().random_range(0..=max_ms);
    Duration::from_millis(ms.max(10))
}

/// Parse a JSON object `{"indices": [...], "values": [...]}` into a Kosha
/// `FieldType::SparseVector` field.
pub(crate) fn parse_sparse_vector_field(name: &str, val: &Value) -> Result<Field, String> {
    let obj = val
        .as_object()
        .ok_or_else(|| format!("sparse vector field {name:?}: expected object"))?;
    let indices_arr = obj
        .get("indices")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("sparse vector field {name:?}: missing 'indices' array"))?;
    let values_arr = obj
        .get("values")
        .and_then(Value::as_array)
        .ok_or_else(|| format!("sparse vector field {name:?}: missing 'values' array"))?;

    let mut indices = Vec::with_capacity(indices_arr.len());
    for elem in indices_arr {
        let u = elem
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| format!("sparse vector field {name:?}: invalid u32 index {elem}"))?;
        indices.push(u);
    }

    let mut values = Vec::with_capacity(values_arr.len());
    for elem in values_arr {
        let f = elem
            .as_f64()
            .ok_or_else(|| format!("sparse vector field {name:?}: non-numeric value {elem}"))?;
        if !f.is_finite() {
            return Err(format!("sparse vector field {name:?}: non-finite value"));
        }
        values.push(f as f32);
    }

    let sparse = SparseVector { indices, values };
    sparse.validate()?;
    let encoded = serde_json::to_string(&sparse)
        .map_err(|e| format!("serialize sparse vector {name:?}: {e}"))?;
    Ok(Field {
        name: name.to_string(),
        field_type: FieldType::SparseVector,
        value: encoded,
    })
}

/// Parse a JSON array of numbers into a dense Kosha `Field::vector`.
pub(crate) fn parse_dense_vector_field(name: &str, arr: &[Value]) -> Result<Field, String> {
    let mut floats = Vec::with_capacity(arr.len());
    for elem in arr {
        let f = elem
            .as_f64()
            .ok_or_else(|| format!("vector field {name:?}: non-numeric element"))?;
        if !f.is_finite() {
            return Err(format!("vector field {name:?}: non-finite float"));
        }
        floats.push(f as f32);
    }
    Ok(Field::vector(name, floats))
}

/// Sanitize an arbitrary collection/index name into a valid Kosha #947 synonym
/// set name (`[A-Za-z0-9._-]`, non-empty, not starting with `.`, <= 120 bytes).
pub(crate) fn sanitize_synonym_set_name(raw: &str) -> String {
    let mut out: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '-'
            }
        })
        .collect();
    while out.starts_with('.') {
        out.remove(0);
    }
    if out.is_empty() {
        out = "synonyms".to_string();
    }
    if out.len() > 120 {
        out.truncate(120);
    }
    out
}

/// Convert a JSON scalar ID (string or integer) to a document ID string.
pub(crate) fn json_id_to_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}
