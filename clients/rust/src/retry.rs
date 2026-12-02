//! Normative SDK retry policy (`clients/conformance/RETRY.md`).
//!
//! Shared across Python, TypeScript, Go, and Rust SDKs.

use std::time::{Duration, SystemTime};

use serde::Deserialize;

/// Bounds retries for a [`crate::Kosha`] client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Total attempts including the first. `1` disables retries. Default: `3`.
    pub max_attempts: usize,
    /// Full-jitter backoff base delay. Default: `250ms`.
    pub base_delay: Duration,
    /// Full-jitter backoff cap. Default: `8s`.
    pub max_delay: Duration,
    /// Give up immediately if the server asks to wait longer. Default: `30s`.
    pub max_retry_after: Duration,
    /// Give up if the next sleep would exceed this total wall-clock budget. Default: `60s`.
    pub total_budget: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 3,
            base_delay: Duration::from_millis(250),
            max_delay: Duration::from_secs(8),
            max_retry_after: Duration::from_secs(30),
            total_budget: Duration::from_secs(60),
        }
    }
}

impl RetryPolicy {
    /// Computes full-jitter backoff: `rand(0, min(max_delay, base_delay * 2^retry))`.
    pub(crate) fn backoff(&self, retry: u32) -> Duration {
        let shift = retry.min(30);
        let scaled = self
            .base_delay
            .checked_mul(1u32 << shift)
            .unwrap_or(self.max_delay);
        let limit = scaled.min(self.max_delay);
        let limit_ns = limit.as_nanos();
        if limit_ns == 0 {
            return Duration::ZERO;
        }
        let sampled = fastrand::u128(0..limit_ns);
        Duration::from_nanos(sampled as u64)
    }
}

/// Reports whether replaying `method` + `path` cannot change the outcome
/// (`clients/conformance/RETRY.md`).
///
/// Idempotent: every `GET`/`HEAD`, `search`, `exists`, `upsert` (`POST .../documents`),
/// `merge` (`POST .../replace`), `delete_by_query` (`POST .../delete`), `flush`, and
/// `DELETE /v1/namespaces/{ns}`.
///
/// Not idempotent: namespace create, schema put, branch create/delete, shards,
/// and any route outside this table.
pub fn is_idempotent(method: &str, path: &str) -> bool {
    let m = method.to_ascii_uppercase();
    if m == "GET" || m == "HEAD" {
        return true;
    }
    let clean = path.split('?').next().unwrap_or(path);
    let parts: Vec<&str> = clean.split('/').filter(|p| !p.is_empty()).collect();
    if parts.len() < 2 || parts[0] != "v1" || parts[1] != "namespaces" {
        return false;
    }
    if m == "DELETE" {
        return parts.len() == 3;
    }
    if m == "POST" && parts.len() == 4 {
        return matches!(
            parts[3],
            "search" | "exists" | "documents" | "replace" | "delete" | "flush"
        );
    }
    false
}

#[derive(Deserialize)]
struct RetryBody {
    #[serde(default)]
    retryable: Option<bool>,
    #[serde(default)]
    details: Option<RetryDetails>,
}

#[derive(Deserialize)]
struct RetryDetails {
    #[serde(default)]
    outcome: Option<String>,
}

/// Applies `RETRY.md` rules 1 and 2 to an error response.
/// `replay_safe` is `idempotent || retry_non_idempotent`.
pub(crate) fn retryable_status(
    status: u16,
    body: &[u8],
    idempotent: bool,
    replay_safe: bool,
) -> bool {
    if let Ok(parsed) = serde_json::from_slice::<RetryBody>(body) {
        if parsed.details.as_ref().and_then(|d| d.outcome.as_deref()) == Some("unknown") {
            return replay_safe;
        }
        if let Some(r) = parsed.retryable {
            return r;
        }
    }
    match status {
        429 | 503 => true,
        502 | 504 => idempotent,
        _ => false,
    }
}

#[derive(Deserialize)]
struct DelayBody {
    #[serde(default)]
    retry_after_ms: Option<f64>,
}

/// Extracts the server-requested delay: body `retry_after_ms` first, else
/// the `Retry-After` header (delta-seconds or HTTP-date).
pub(crate) fn server_delay(
    body: &[u8],
    retry_after_header: Option<&str>,
    now: SystemTime,
) -> Option<Duration> {
    if let Ok(parsed) = serde_json::from_slice::<DelayBody>(body) {
        if let Some(ms) = parsed.retry_after_ms {
            if ms.is_finite() && ms >= 0.0 {
                return Some(Duration::from_secs_f64(ms / 1000.0));
            }
        }
    }
    retry_after_header.and_then(|v| parse_retry_after(v, now))
}

pub(crate) fn parse_retry_after(value: &str, now: SystemTime) -> Option<Duration> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(secs) = trimmed.parse::<u64>() {
        return Some(Duration::from_secs(secs));
    }
    if let Ok(at) = httpdate::parse_http_date(trimmed) {
        return Some(at.duration_since(now).unwrap_or(Duration::ZERO));
    }
    None
}

/// Adds up to 100 ms of jitter to a server-specified retry delay (`RETRY.md`).
pub(crate) fn with_server_jitter(delay: Duration) -> Duration {
    let jitter_ms = fastrand::u64(0..100);
    delay + Duration::from_millis(jitter_ms)
}
