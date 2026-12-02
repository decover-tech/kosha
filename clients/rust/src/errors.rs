//! Structured error hierarchy for the Kosha Rust SDK (`clients/SDK.md`).

use std::fmt;
use std::time::Duration;

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::bulk::BulkResult;

/// Convenience result alias for Kosha SDK operations.
pub type Result<T> = std::result::Result<T, KoshaError>;

/// Top-level error returned by all Kosha SDK operations.
#[derive(Debug, thiserror::Error)]
pub enum KoshaError {
    /// A call reached the server and received a non-2xx HTTP status (or invalid JSON).
    #[error("{0}")]
    Http(Box<HttpError>),
    /// A call failed before receiving an HTTP response (DNS, connect, TLS, reset, or timeout).
    #[error("{0}")]
    Transport(Box<TransportError>),
    /// Invalid client configuration or arguments; nothing was sent.
    #[error("kosha: {0}")]
    Config(String),
    /// A bulk operation stopped because one or more batches failed.
    #[error("{0}")]
    Bulk(Box<BulkError>),
}

impl KoshaError {
    pub(crate) fn config(msg: impl Into<String>) -> Self {
        Self::Config(msg.into())
    }

    /// Conformance error kind: `"http"`, `"transport"`, or `"config"`.
    /// For `Bulk`, delegates to the first failed batch's error kind.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Http(_) => "http",
            Self::Transport(_) => "transport",
            Self::Config(_) => "config",
            Self::Bulk(b) => b
                .result
                .failures
                .first()
                .map(|f| f.error.kind())
                .unwrap_or("http"),
        }
    }

    /// Returns the underlying [`HttpError`] (looking through [`BulkError`] if present).
    pub fn as_http(&self) -> Option<&HttpError> {
        match self {
            Self::Http(e) => Some(e),
            Self::Bulk(b) => b.result.failures.first().and_then(|f| f.error.as_http()),
            _ => None,
        }
    }

    /// Returns the underlying [`TransportError`] (looking through [`BulkError`] if present).
    pub fn as_transport(&self) -> Option<&TransportError> {
        match self {
            Self::Transport(e) => Some(e),
            Self::Bulk(b) => b
                .result
                .failures
                .first()
                .and_then(|f| f.error.as_transport()),
            _ => None,
        }
    }

    /// Returns true if this is a configuration/argument error.
    pub fn is_config(&self) -> bool {
        matches!(self, Self::Config(_))
    }

    /// Returns true for HTTP 400 or 422.
    pub fn is_invalid_argument(&self) -> bool {
        matches!(self.as_http().map(|e| e.status_code), Some(400 | 422))
    }

    /// Returns true for HTTP 401.
    pub fn is_unauthenticated(&self) -> bool {
        self.as_http().map(|e| e.status_code) == Some(401)
    }

    /// Returns true for HTTP 403.
    pub fn is_permission_denied(&self) -> bool {
        self.as_http().map(|e| e.status_code) == Some(403)
    }

    /// Returns true for HTTP 404.
    pub fn is_not_found(&self) -> bool {
        self.as_http().map(|e| e.status_code) == Some(404)
    }

    /// Returns true for HTTP 409.
    pub fn is_conflict(&self) -> bool {
        self.as_http().map(|e| e.status_code) == Some(409)
    }

    /// Returns true for HTTP 410.
    pub fn is_gone(&self) -> bool {
        self.as_http().map(|e| e.status_code) == Some(410)
    }

    /// Returns true for HTTP 413.
    pub fn is_payload_too_large(&self) -> bool {
        self.as_http().map(|e| e.status_code) == Some(413)
    }

    /// Returns true for HTTP 429.
    pub fn is_rate_limited(&self) -> bool {
        self.as_http().map(|e| e.status_code) == Some(429)
    }

    /// Returns true for HTTP 503 or 504.
    pub fn is_unavailable(&self) -> bool {
        matches!(self.as_http().map(|e| e.status_code), Some(503 | 504))
    }

    /// Returns true for HTTP 500 or 502.
    pub fn is_internal(&self) -> bool {
        matches!(self.as_http().map(|e| e.status_code), Some(500 | 502))
    }
}

/// A failed call that received an HTTP response.
#[derive(Debug)]
pub struct HttpError {
    pub status_code: u16,
    /// Stable machine-readable server error code (`docs/api/errors.md`), else
    /// deprecated `reason`, else `"unknown"`.
    pub code: String,
    pub message: String,
    pub retryable: bool,
    /// Delay the server asked for (`retry_after_ms` or `Retry-After` header), if any.
    pub retry_after: Option<Duration>,
    pub request_id: String,
    pub details: Option<Map<String, Value>>,
    /// Number of attempts made before giving up.
    pub attempts: usize,
    /// Raw response body bytes.
    pub body: Vec<u8>,
}

impl fmt::Display for HttpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "kosha: HTTP {} {}: {}",
            self.status_code, self.code, self.message
        )
    }
}

impl std::error::Error for HttpError {}

#[derive(Deserialize)]
struct ParsedErrorBody {
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    code: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    retryable: Option<bool>,
    #[serde(default)]
    request_id: Option<String>,
    #[serde(default)]
    details: Option<Map<String, Value>>,
}

impl HttpError {
    pub(crate) fn from_response(
        status_code: u16,
        request_id_header: Option<&str>,
        body: Vec<u8>,
        retry_after: Option<Duration>,
        attempts: usize,
    ) -> Self {
        let mut code = "unknown".to_string();
        let mut message = format!("HTTP {status_code}");
        let mut retryable = false;
        let mut request_id = String::new();
        let mut details = None;

        if let Ok(parsed) = serde_json::from_slice::<ParsedErrorBody>(&body) {
            if let Some(c) = parsed.code.filter(|s| !s.is_empty()) {
                code = c;
            } else if let Some(r) = parsed.reason.filter(|s| !s.is_empty()) {
                code = r;
            }
            if let Some(m) = parsed.error.filter(|s| !s.is_empty()) {
                message = m;
            }
            retryable = parsed.retryable.unwrap_or(false);
            if let Some(rid) = parsed.request_id.filter(|s| !s.is_empty()) {
                request_id = rid;
            }
            details = parsed.details;
        }
        if request_id.is_empty() {
            if let Some(rid) = request_id_header {
                request_id = rid.to_string();
            }
        }

        Self {
            status_code,
            code,
            message,
            retryable,
            retry_after,
            request_id,
            details,
            attempts,
            body,
        }
    }
}

/// A failed call that got no HTTP response (DNS, refused/reset connection, TLS, or timeout).
#[derive(Debug)]
pub struct TransportError {
    pub method: String,
    pub path: String,
    /// True when the per-attempt timeout elapsed.
    pub timeout: bool,
    pub attempts: usize,
    pub message: String,
    pub source: Option<Box<dyn std::error::Error + Send + Sync>>,
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.timeout {
            write!(
                f,
                "kosha: {} {} timed out: {}",
                self.method, self.path, self.message
            )
        } else {
            write!(
                f,
                "kosha: {} {} failed: {}",
                self.method, self.path, self.message
            )
        }
    }
}

impl std::error::Error for TransportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static))
    }
}

/// Returned when a bulk upsert/index stops due to a failed batch (`continue_on_error: false`).
#[derive(Debug)]
pub struct BulkError {
    pub result: BulkResult,
}

impl fmt::Display for BulkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(first) = self.result.failures.first() {
            write!(
                f,
                "kosha: bulk index stopped: batch {} failed: {}",
                first.batch_index, first.error
            )
        } else {
            write!(f, "kosha: bulk index stopped")
        }
    }
}

impl std::error::Error for BulkError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.result
            .failures
            .first()
            .map(|f| &f.error as &(dyn std::error::Error + 'static))
    }
}
