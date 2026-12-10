//! Google Cloud Storage native JSON API v1 [`ObjectStore`] backend (#816).
//!
//! Uses GCS JSON API v1 directly over `reqwest` (no XML HMAC shim, no new
//! crate dependencies):
//! - Simple media uploads (`<= 5 MiB`) and chunked resumable uploads (`> 5 MiB`,
//!   streaming from disk with incremental CRC32 for segment files).
//! - Ranged GETs (`Range: bytes=...`) and zero-copy streaming downloads via
//!   [`StreamBody::Reqwest`].
//! - Conditional writes via native generation preconditions
//!   (`ifGenerationMatch=0` for create-if-absent, `ifGenerationMatch=<gen>` for
//!   CAS updates).
//! - Server-side copy via `/rewriteTo/` with `rewriteToken` pagination and CMEK
//!   (`destinationKmsKeyName`).
//! - Versioned listing (`versions=true`) and generation deletion for namespace
//!   erasure.
//! - GCP ADC & GKE Workload Identity authentication ([`super::gcs_auth::GcsAuth`]).
//! - Prometheus request/operation/byte counters recorded into
//!   [`crate::s3_metrics::S3RequestCounts`].

use std::fmt::{self, Debug, Formatter};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use tokio::io::AsyncReadExt;

use super::gcs_auth::{percent_encode_rfc3986, GcsAuth};
use super::{
    content_range_total, parse_rfc3339_millis, BoxFuture, GetBytesOutput, GetOptions,
    GetStreamOutput, IncompleteUpload, ListObjectEntry, ListPage, ObjectHead, ObjectStore,
    ObjectStoreError, PutCondition, PutOptions, PutResult, StoreBackendKind, StreamBody,
    VersionEntry, VersionListPage,
};
use crate::s3_metrics::{Component, Op, Outcome, S3RequestCounts};
use crate::s3_storage::{GetTimeouts, ObjectSse};

/// Production Google Cloud Storage JSON API endpoint.
pub(crate) const GCS_JSON_ENDPOINT: &str = "https://storage.googleapis.com";

/// Payloads larger than 5 MiB switch from single media upload to chunked
/// resumable upload.
const DEFAULT_RESUMABLE_THRESHOLD: u64 = 5 * 1024 * 1024;
/// Resumable upload chunk size (8 MiB — must be a multiple of 256 KiB per GCS).
const DEFAULT_RESUMABLE_CHUNK_BYTES: usize = 8 * 1024 * 1024;
/// Maximum concurrent DELETE requests inside `delete_batch` / `delete_versions`.
const DELETE_CONCURRENCY: usize = 32;
/// Maximum attempts for retried GCS JSON API calls (1 initial + 3 retries).
const MAX_ATTEMPTS: u32 = 4;
const DEFAULT_RETRY_BASE: Duration = Duration::from_millis(100);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const METADATA_OP_TIMEOUT: Duration = Duration::from_secs(30);
const UPLOAD_CHUNK_TIMEOUT: Duration = Duration::from_secs(120);

/// Native Google Cloud Storage JSON API v1 object store.
pub(crate) struct GcsObjectStore {
    http: reqwest::Client,
    auth: Arc<GcsAuth>,
    endpoint: String,
    bucket: String,
    prefix: String,
    timeouts: GetTimeouts,
    counts: &'static S3RequestCounts,
    resumable_threshold: u64,
    resumable_chunk_bytes: usize,
    retry_base: Duration,
}

impl Debug for GcsObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("GcsObjectStore")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("auth", &self.auth)
            .finish()
    }
}

impl GcsObjectStore {
    pub(crate) fn new(
        bucket: String,
        prefix: String,
        endpoint: Option<String>,
        timeouts: GetTimeouts,
        counts: &'static S3RequestCounts,
    ) -> Result<Self, String> {
        let http = build_http_client()?;
        let custom_endpoint = endpoint.is_some();
        let auth = Arc::new(GcsAuth::from_env(custom_endpoint, http.clone())?);
        let endpoint = normalize_endpoint(endpoint.as_deref());
        println!(
            "GCS object store: bucket={bucket} endpoint={endpoint} auth={}",
            auth.describe()
        );
        Ok(Self {
            http,
            auth,
            endpoint,
            bucket,
            prefix,
            timeouts,
            counts,
            resumable_threshold: DEFAULT_RESUMABLE_THRESHOLD,
            resumable_chunk_bytes: DEFAULT_RESUMABLE_CHUNK_BYTES,
            retry_base: DEFAULT_RETRY_BASE,
        })
    }

    #[cfg(test)]
    pub(crate) fn with_auth(
        bucket: String,
        prefix: String,
        endpoint: String,
        auth: Arc<GcsAuth>,
        timeouts: GetTimeouts,
        counts: &'static S3RequestCounts,
    ) -> Result<Self, String> {
        let http = build_http_client()?;
        Ok(Self {
            http,
            auth,
            endpoint: normalize_endpoint(Some(&endpoint)),
            bucket,
            prefix,
            timeouts,
            counts,
            resumable_threshold: DEFAULT_RESUMABLE_THRESHOLD,
            resumable_chunk_bytes: DEFAULT_RESUMABLE_CHUNK_BYTES,
            retry_base: DEFAULT_RETRY_BASE,
        })
    }

    #[cfg(test)]
    pub(crate) fn with_test_tuning(
        mut self,
        resumable_threshold: u64,
        resumable_chunk_bytes: usize,
        retry_base: Duration,
    ) -> Self {
        self.resumable_threshold = resumable_threshold;
        self.resumable_chunk_bytes = resumable_chunk_bytes.max(1);
        self.retry_base = retry_base;
        self
    }

    fn component(&self, key: &str) -> Component {
        Component::of_full_key(&self.prefix, key)
    }

    fn encoded_bucket(&self) -> String {
        percent_encode_rfc3986(&self.bucket)
    }

    fn object_url(&self, key: &str) -> String {
        format!(
            "{}/storage/v1/b/{}/o/{}",
            self.endpoint,
            self.encoded_bucket(),
            percent_encode_rfc3986(key)
        )
    }

    fn objects_collection_url(&self) -> String {
        format!("{}/storage/v1/b/{}/o", self.endpoint, self.encoded_bucket())
    }

    fn upload_url(&self) -> String {
        format!(
            "{}/upload/storage/v1/b/{}/o",
            self.endpoint,
            self.encoded_bucket()
        )
    }

    fn resolve_location(&self, location: &str) -> String {
        if let Some(rest) = location
            .strip_prefix("http://")
            .or_else(|| location.strip_prefix("https://"))
        {
            // Custom endpoints (e.g. `fake-gcs-server` behind Docker Compose
            // port-forwarding) may advertise an internal host (`fake-gcs:4443`
            // or `0.0.0.0:4443`) in `Location`. Rebind the session path+query
            // onto the configured endpoint so host-side callers reach it; keep
            // production GCS redirect targets untouched.
            if self.endpoint != GCS_JSON_ENDPOINT {
                if let Some(path_idx) = rest.find('/') {
                    return format!("{}{}", self.endpoint, &rest[path_idx..]);
                }
            }
            location.to_string()
        } else if location.starts_with('/') {
            format!("{}{location}", self.endpoint)
        } else {
            format!("{}/{location}", self.endpoint)
        }
    }

    fn retry_delay(&self, retry_index: u32) -> Duration {
        self.retry_base.saturating_mul(1u32 << retry_index.min(8))
    }

    async fn apply_auth(
        &self,
        req: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder, ObjectStoreError> {
        match self.auth.bearer_token().await? {
            Some(token) => Ok(req.bearer_auth(token)),
            None => Ok(req),
        }
    }

    /// Execute one idempotent or conditionally-safe GCS request with bounded
    /// exponential backoff on transient failures (429 / 408 / 5xx / network)
    /// and a single token-refresh retry on 401.
    ///
    /// Tracks `any_maybe_applied` across attempts so a mutating operation that
    /// hit 5xx/timeout on attempt 1 and 429 on attempt 2 preserves
    /// `maybe_applied = true`.
    async fn send_with_retry<F>(
        &self,
        op: Op,
        key: &str,
        is_mutating: bool,
        conditional_write: bool,
        request_bytes: Option<u64>,
        mut build: F,
    ) -> Result<reqwest::Response, ObjectStoreError>
    where
        F: FnMut() -> reqwest::RequestBuilder,
    {
        let component = self.component(key);
        let mut refreshed_auth = false;
        let mut any_maybe_applied = false;
        let mut attempt = 0u32;

        loop {
            let req = self.apply_auth(build()).await?;
            if let Some(bytes) = request_bytes {
                self.counts.record_bytes(op, component, bytes);
            }
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    if (200..300).contains(&status) || status == 308 {
                        self.counts.record_request(op, component, Outcome::Ok);
                        self.counts.record_operation(op, component, Outcome::Ok);
                        if op == Op::Get {
                            if let Some(len) = resp.content_length() {
                                self.counts.record_bytes(Op::Get, component, len);
                            }
                        }
                        return Ok(resp);
                    }

                    if status == 401 && !refreshed_auth {
                        refreshed_auth = true;
                        self.counts
                            .record_request(op, component, Outcome::Permanent);
                        self.auth.invalidate().await;
                        continue;
                    }

                    let body_snippet = read_error_snippet(resp).await;
                    let err = classify_gcs_status(
                        op.as_str(),
                        key,
                        status,
                        &body_snippet,
                        is_mutating,
                        conditional_write,
                    );
                    let outcome = if err.is_transient() {
                        Outcome::Transient
                    } else {
                        Outcome::Permanent
                    };
                    self.counts.record_request(op, component, outcome);

                    if let ObjectStoreError::Transient {
                        message,
                        maybe_applied,
                    } = err
                    {
                        any_maybe_applied |= maybe_applied;
                        if attempt + 1 < MAX_ATTEMPTS {
                            let delay = self.retry_delay(attempt);
                            attempt += 1;
                            tokio::time::sleep(delay).await;
                            continue;
                        }
                        self.counts
                            .record_operation(op, component, Outcome::Transient);
                        return Err(ObjectStoreError::Transient {
                            message,
                            maybe_applied: any_maybe_applied,
                        });
                    }

                    self.counts
                        .record_operation(op, component, Outcome::Permanent);
                    return Err(err);
                }
                Err(e) => {
                    self.counts
                        .record_request(op, component, Outcome::Transient);
                    let maybe_applied = is_mutating;
                    any_maybe_applied |= maybe_applied;
                    let msg = format!("GCS {} transport error: {e}", op.as_str());
                    eprintln!(
                        "WARN: GCS {} {key} failed: {e}{}",
                        op.as_str(),
                        crate::request_id()
                    );
                    if attempt + 1 < MAX_ATTEMPTS {
                        let delay = self.retry_delay(attempt);
                        attempt += 1;
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    self.counts
                        .record_operation(op, component, Outcome::Transient);
                    return Err(ObjectStoreError::Transient {
                        message: msg,
                        maybe_applied: any_maybe_applied,
                    });
                }
            }
        }
    }

    fn build_upload_query(key: &str, upload_type: &str, opts: &PutOptions) -> String {
        let mut query = format!(
            "uploadType={upload_type}&name={}",
            percent_encode_rfc3986(key)
        );
        match opts.condition {
            PutCondition::None | PutCondition::IfMatch(_) => {}
            PutCondition::IfAbsent => query.push_str("&ifGenerationMatch=0"),
            PutCondition::IfGenerationMatch(gen) => {
                query.push_str(&format!("&ifGenerationMatch={gen}"));
            }
        }
        if let Some(kms_key) = opts.sse.as_ref().and_then(|s| s.kms_key_id.as_deref()) {
            query.push_str(&format!("&kmsKeyName={}", percent_encode_rfc3986(kms_key)));
        }
        query
    }

    fn build_multipart_query(opts: &PutOptions) -> String {
        let mut query = String::from("uploadType=multipart");
        match opts.condition {
            PutCondition::None | PutCondition::IfMatch(_) => {}
            PutCondition::IfAbsent => query.push_str("&ifGenerationMatch=0"),
            PutCondition::IfGenerationMatch(gen) => {
                query.push_str(&format!("&ifGenerationMatch={gen}"));
            }
        }
        if let Some(kms_key) = opts.sse.as_ref().and_then(|s| s.kms_key_id.as_deref()) {
            query.push_str(&format!("&kmsKeyName={}", percent_encode_rfc3986(kms_key)));
        }
        query
    }

    async fn put_multipart(
        &self,
        key: &str,
        data: Vec<u8>,
        opts: &PutOptions,
    ) -> Result<PutResult, ObjectStoreError> {
        let url = format!(
            "{}?{}",
            self.upload_url(),
            Self::build_multipart_query(opts)
        );
        let conditional = !matches!(opts.condition, PutCondition::None);
        let if_match = match &opts.condition {
            PutCondition::IfMatch(etag) => Some(etag.clone()),
            _ => None,
        };
        let logical_len = data.len() as u64;

        // Pick a boundary that does not appear in `data` (RFC 2387 multipart/related).
        static BOUNDARY_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let boundary = loop {
            let seq = BOUNDARY_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let candidate = format!("kosha-gcs-boundary-{seq:016x}");
            if !data
                .windows(candidate.len())
                .any(|w| w == candidate.as_bytes())
            {
                break candidate;
            }
        };
        let metadata = serde_json::json!({ "name": key }).to_string();
        let mut body = Vec::with_capacity(metadata.len() + data.len() + 256);
        body.extend_from_slice(
            format!(
                "--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{metadata}\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(&data);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let content_type = format!("multipart/related; boundary={boundary}");
        let body_len = body.len().to_string();

        let resp = self
            .send_with_retry(Op::Put, key, true, conditional, Some(logical_len), || {
                let mut req = self
                    .http
                    .post(&url)
                    .timeout(UPLOAD_CHUNK_TIMEOUT)
                    .header("Content-Type", &content_type)
                    .header("Content-Length", &body_len)
                    .body(body.clone());
                if let Some(ref etag) = if_match {
                    req = req.header("If-Match", etag);
                }
                req
            })
            .await?;
        parse_put_result(resp).await
    }

    async fn put_media(
        &self,
        key: &str,
        data: Vec<u8>,
        opts: &PutOptions,
    ) -> Result<PutResult, ObjectStoreError> {
        let url = format!(
            "{}?{}",
            self.upload_url(),
            Self::build_upload_query(key, "media", opts)
        );
        let conditional = !matches!(opts.condition, PutCondition::None);
        let if_match = match &opts.condition {
            PutCondition::IfMatch(etag) => Some(etag.clone()),
            _ => None,
        };
        let len = data.len() as u64;
        let resp = self
            .send_with_retry(Op::Put, key, true, conditional, Some(len), || {
                let mut req = self
                    .http
                    .post(&url)
                    .timeout(UPLOAD_CHUNK_TIMEOUT)
                    .header("Content-Type", "application/octet-stream")
                    .header("Content-Length", len.to_string())
                    .body(data.clone());
                if let Some(ref etag) = if_match {
                    req = req.header("If-Match", etag);
                }
                req
            })
            .await?;
        parse_put_result(resp).await
    }

    async fn initiate_resumable(
        &self,
        key: &str,
        total_len: u64,
        opts: &PutOptions,
    ) -> Result<String, ObjectStoreError> {
        let url = format!(
            "{}?{}",
            self.upload_url(),
            Self::build_upload_query(key, "resumable", opts)
        );
        let conditional = !matches!(opts.condition, PutCondition::None);
        let if_match = match &opts.condition {
            PutCondition::IfMatch(etag) => Some(etag.clone()),
            _ => None,
        };
        let resp = self
            .send_with_retry(Op::MultipartCreate, key, true, conditional, None, || {
                let mut req = self
                    .http
                    .post(&url)
                    .timeout(METADATA_OP_TIMEOUT)
                    .header("Content-Type", "application/json; charset=UTF-8")
                    .header("X-Upload-Content-Type", "application/octet-stream")
                    .header("X-Upload-Content-Length", total_len.to_string())
                    .body("{}");
                if let Some(ref etag) = if_match {
                    req = req.header("If-Match", etag);
                }
                req
            })
            .await?;
        let location = resp
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| {
                ObjectStoreError::Permanent(format!(
                    "GCS resumable initiate for {key} returned no Location header"
                ))
            })?;
        Ok(self.resolve_location(location))
    }

    async fn abort_resumable_best_effort(&self, session_uri: &str, key: &str) {
        let component = self.component(key);
        if let Ok(req) = self
            .apply_auth(self.http.delete(session_uri).timeout(METADATA_OP_TIMEOUT))
            .await
        {
            let outcome = match req.send().await {
                Ok(r) if r.status().as_u16() == 499 || r.status().is_success() => Outcome::Ok,
                Ok(_) => Outcome::Permanent,
                Err(_) => Outcome::Transient,
            };
            self.counts
                .record_request(Op::MultipartAbort, component, outcome);
            self.counts
                .record_operation(Op::MultipartAbort, component, outcome);
        }
    }

    async fn upload_resumable_chunk(
        &self,
        session_uri: &str,
        key: &str,
        offset: u64,
        total_len: u64,
        chunk: Vec<u8>,
        conditional: bool,
    ) -> Result<Option<PutResult>, ObjectStoreError> {
        let chunk_len = chunk.len() as u64;
        let end_inclusive = offset + chunk_len - 1;
        let content_range = format!("bytes {offset}-{end_inclusive}/{total_len}");
        let resp = self
            .send_with_retry(
                Op::MultipartUploadPart,
                key,
                true,
                conditional,
                Some(chunk_len),
                || {
                    self.http
                        .put(session_uri)
                        .timeout(UPLOAD_CHUNK_TIMEOUT)
                        .header("Content-Type", "application/octet-stream")
                        .header("Content-Length", chunk_len.to_string())
                        .header("Content-Range", &content_range)
                        .body(chunk.clone())
                },
            )
            .await?;
        if resp.status().as_u16() == 308 {
            Ok(None)
        } else {
            Ok(Some(parse_put_result(resp).await?))
        }
    }

    async fn put_resumable_bytes(
        &self,
        key: &str,
        data: Vec<u8>,
        opts: &PutOptions,
    ) -> Result<PutResult, ObjectStoreError> {
        let total_len = data.len() as u64;
        let conditional = !matches!(opts.condition, PutCondition::None);
        let session_uri = self.initiate_resumable(key, total_len, opts).await?;
        let chunk_size = self.resumable_chunk_bytes;
        let mut offset = 0usize;
        let mut final_res = None;

        while offset < data.len() {
            let end = (offset + chunk_size).min(data.len());
            let chunk = data[offset..end].to_vec();
            match self
                .upload_resumable_chunk(
                    &session_uri,
                    key,
                    offset as u64,
                    total_len,
                    chunk,
                    conditional,
                )
                .await
            {
                Ok(res) => {
                    if let Some(r) = res {
                        final_res = Some(r);
                    }
                    offset = end;
                }
                Err(e) => {
                    self.abort_resumable_best_effort(&session_uri, key).await;
                    return Err(e);
                }
            }
        }
        Ok(final_res.unwrap_or_default())
    }

    fn build_get_url(&self, key: &str, opts: &GetOptions) -> String {
        let mut url = format!("{}?alt=media", self.object_url(key));
        if let Some(gen) = opts.if_generation_match {
            url.push_str(&format!("&ifGenerationMatch={gen}"));
        }
        url
    }

    async fn open_get_response(
        &self,
        key: &str,
        opts: &GetOptions,
    ) -> Result<reqwest::Response, ObjectStoreError> {
        let url = self.build_get_url(key, opts);
        let range_hdr = opts.range.map(super::ByteRange::http_header_value);
        let if_match = opts.if_match.clone();
        let first_byte_timeout = self.timeouts.first_byte;
        let component = self.component(key);

        let mut refreshed_auth = false;
        let mut attempt = 0u32;
        loop {
            let mut req = self.http.get(&url);
            if let Some(ref r) = range_hdr {
                req = req.header("Range", r);
            }
            if let Some(ref etag) = if_match {
                req = req.header("If-Match", etag);
            }
            let req = self.apply_auth(req).await?;

            // Bound only the wait for response headers (first_byte); streaming
            // the body is bounded separately by `self.timeouts.body(len)`.
            let sent = tokio::time::timeout(first_byte_timeout, req.send()).await;
            match sent {
                Ok(Ok(resp)) => {
                    let status = resp.status().as_u16();
                    if (200..300).contains(&status) {
                        self.counts.record_request(Op::Get, component, Outcome::Ok);
                        self.counts
                            .record_operation(Op::Get, component, Outcome::Ok);
                        if let Some(len) = resp.content_length() {
                            self.counts.record_bytes(Op::Get, component, len);
                        }
                        return Ok(resp);
                    }
                    if status == 401 && !refreshed_auth {
                        refreshed_auth = true;
                        self.counts
                            .record_request(Op::Get, component, Outcome::Permanent);
                        self.auth.invalidate().await;
                        continue;
                    }
                    let body_snippet = read_error_snippet(resp).await;
                    let err = classify_gcs_status("get", key, status, &body_snippet, false, false);
                    let outcome = if err.is_transient() {
                        Outcome::Transient
                    } else {
                        Outcome::Permanent
                    };
                    self.counts.record_request(Op::Get, component, outcome);
                    if err.is_transient() && attempt + 1 < MAX_ATTEMPTS {
                        let delay = self.retry_delay(attempt);
                        attempt += 1;
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    self.counts.record_operation(Op::Get, component, outcome);
                    return Err(err);
                }
                Ok(Err(e)) => {
                    self.counts
                        .record_request(Op::Get, component, Outcome::Transient);
                    eprintln!("WARN: GCS get {key} failed: {e}{}", crate::request_id());
                    if attempt + 1 < MAX_ATTEMPTS {
                        let delay = self.retry_delay(attempt);
                        attempt += 1;
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    self.counts
                        .record_operation(Op::Get, component, Outcome::Transient);
                    return Err(ObjectStoreError::Transient {
                        message: format!("GCS get transport error: {e}"),
                        maybe_applied: false,
                    });
                }
                Err(_) => {
                    self.counts
                        .record_request(Op::Get, component, Outcome::Transient);
                    if attempt + 1 < MAX_ATTEMPTS {
                        let delay = self.retry_delay(attempt);
                        attempt += 1;
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    self.counts
                        .record_operation(Op::Get, component, Outcome::Transient);
                    return Err(ObjectStoreError::Transient {
                        message: format!(
                            "GCS get {key} response headers timed out after {first_byte_timeout:?}"
                        ),
                        maybe_applied: false,
                    });
                }
            }
        }
    }

    async fn delete_one_raw(
        &self,
        key: &str,
        generation: Option<&str>,
    ) -> Result<(), ObjectStoreError> {
        let mut url = self.object_url(key);
        if let Some(gen) = generation {
            url.push_str(&format!("?generation={}", percent_encode_rfc3986(gen)));
        }
        match self
            .send_with_retry(Op::Delete, key, true, false, None, || {
                self.http.delete(&url).timeout(METADATA_OP_TIMEOUT)
            })
            .await
        {
            Ok(_) | Err(ObjectStoreError::NotFound(_)) => Ok(()),
            Err(e) => Err(e),
        }
    }
}

impl ObjectStore for GcsObjectStore {
    fn kind(&self) -> StoreBackendKind {
        StoreBackendKind::Gcs
    }

    fn bucket(&self) -> &str {
        &self.bucket
    }

    fn body_deadline(&self, bytes: u64) -> Option<Duration> {
        Some(self.timeouts.body(bytes))
    }

    fn put_bytes<'a>(
        &'a self,
        key: &'a str,
        data: Vec<u8>,
        opts: PutOptions,
    ) -> BoxFuture<'a, Result<PutResult, ObjectStoreError>> {
        Box::pin(async move {
            if (data.len() as u64) <= self.resumable_threshold {
                if matches!(opts.condition, PutCondition::None) {
                    self.put_media(key, data, &opts).await
                } else {
                    // Use GCS JSON API v1 `uploadType=multipart` for conditional
                    // single-shot uploads so `ifGenerationMatch` is enforced on
                    // both real GCS and `fake-gcs-server` (which ignores
                    // preconditions on `uploadType=media`).
                    self.put_multipart(key, data, &opts).await
                }
            } else {
                self.put_resumable_bytes(key, data, &opts).await
            }
        })
    }

    fn put_file<'a>(
        &'a self,
        key: &'a str,
        path: PathBuf,
        sse: Option<ObjectSse>,
        part_slots: Arc<tokio::sync::Semaphore>,
    ) -> BoxFuture<'a, Result<(u64, u32), ObjectStoreError>> {
        Box::pin(async move {
            let mut file = tokio::fs::File::open(&path).await.map_err(|e| {
                ObjectStoreError::Permanent(format!("open {}: {e}", path.display()))
            })?;
            let meta_len = file
                .metadata()
                .await
                .map_err(|e| {
                    ObjectStoreError::Permanent(format!("metadata {}: {e}", path.display()))
                })?
                .len();
            let opts = PutOptions {
                condition: PutCondition::None,
                sse,
            };

            if meta_len <= self.resumable_threshold {
                let mut data = Vec::with_capacity(meta_len as usize);
                file.read_to_end(&mut data).await.map_err(|e| {
                    ObjectStoreError::Permanent(format!("read {}: {e}", path.display()))
                })?;
                let size = data.len() as u64;
                let crc = crc32fast::hash(&data);
                if size <= self.resumable_threshold {
                    self.put_media(key, data, &opts).await?;
                } else {
                    self.put_resumable_bytes(key, data, &opts).await?;
                }
                return Ok((size, crc));
            }

            let session_uri = self.initiate_resumable(key, meta_len, &opts).await?;
            let chunk_size = self.resumable_chunk_bytes;
            let mut hasher = crc32fast::Hasher::new();
            let mut offset = 0u64;

            loop {
                let _permit = Arc::clone(&part_slots)
                    .acquire_owned()
                    .await
                    .expect("upload part semaphore is never closed");
                let mut buf = vec![0u8; chunk_size];
                let mut filled = 0usize;
                while filled < chunk_size {
                    let n = file.read(&mut buf[filled..]).await.map_err(|e| {
                        ObjectStoreError::Permanent(format!("read {}: {e}", path.display()))
                    })?;
                    if n == 0 {
                        break;
                    }
                    filled += n;
                }
                if filled == 0 {
                    break;
                }
                buf.truncate(filled);
                hasher.update(&buf);
                let total_for_range = meta_len.max(offset + filled as u64);
                if let Err(e) = self
                    .upload_resumable_chunk(&session_uri, key, offset, total_for_range, buf, false)
                    .await
                {
                    self.abort_resumable_best_effort(&session_uri, key).await;
                    return Err(e);
                }
                offset += filled as u64;
            }

            if offset == 0 {
                // File was truncated to empty between metadata() and first read.
                self.abort_resumable_best_effort(&session_uri, key).await;
                self.put_media(key, Vec::new(), &opts).await?;
            }
            Ok((offset, hasher.finalize()))
        })
    }

    fn get_bytes<'a>(
        &'a self,
        key: &'a str,
        opts: GetOptions,
    ) -> BoxFuture<'a, Result<GetBytesOutput, ObjectStoreError>> {
        Box::pin(async move {
            let resp = self.open_get_response(key, &opts).await?;
            let (len, total_size, etag, generation) = extract_get_headers(&resp);
            let deadline = self.timeouts.body(len);
            let bytes = tokio::time::timeout(deadline, resp.bytes())
                .await
                .map_err(|_| ObjectStoreError::Transient {
                    message: format!("GCS read body of {key} stalled after {deadline:?}"),
                    maybe_applied: false,
                })?
                .map_err(|e| ObjectStoreError::Transient {
                    message: format!("GCS read body: {e}"),
                    maybe_applied: false,
                })?
                .to_vec();
            let total_size = if total_size == 0 && opts.range.is_none() {
                bytes.len() as u64
            } else {
                total_size
            };
            Ok(GetBytesOutput {
                bytes,
                total_size,
                etag,
                generation,
            })
        })
    }

    fn get_stream<'a>(
        &'a self,
        key: &'a str,
        opts: GetOptions,
    ) -> BoxFuture<'a, Result<GetStreamOutput, ObjectStoreError>> {
        Box::pin(async move {
            let resp = self.open_get_response(key, &opts).await?;
            let (len, total_size, etag, generation) = extract_get_headers(&resp);
            Ok(GetStreamOutput {
                body: StreamBody::Reqwest(resp),
                len,
                total_size,
                etag,
                generation,
            })
        })
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectHead, ObjectStoreError>> {
        Box::pin(async move {
            let url = self.object_url(key);
            let resp = self
                .send_with_retry(Op::Head, key, false, false, None, || {
                    self.http.get(&url).timeout(METADATA_OP_TIMEOUT)
                })
                .await?;
            let meta: GcsObjectResource = resp.json().await.map_err(|e| {
                ObjectStoreError::Permanent(format!("GCS metadata parse error: {e}"))
            })?;
            Ok(ObjectHead {
                size: meta.size.as_u64(),
                etag: meta.etag,
                generation: meta.generation.as_opt_u64(),
                last_modified_ms: meta.updated.as_deref().and_then(parse_rfc3339_millis),
            })
        })
    }

    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        delimiter: Option<&'a str>,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ListPage, ObjectStoreError>> {
        Box::pin(async move {
            let mut url = format!(
                "{}?prefix={}",
                self.objects_collection_url(),
                percent_encode_rfc3986(prefix)
            );
            if let Some(d) = delimiter {
                url.push_str(&format!("&delimiter={}", percent_encode_rfc3986(d)));
            }
            if let Some(t) = token {
                url.push_str(&format!("&pageToken={}", percent_encode_rfc3986(t)));
            }
            let resp = self
                .send_with_retry(Op::List, prefix, false, false, None, || {
                    self.http.get(&url).timeout(METADATA_OP_TIMEOUT)
                })
                .await?;
            let list: GcsListResponse = resp
                .json()
                .await
                .map_err(|e| ObjectStoreError::Permanent(format!("GCS list parse error: {e}")))?;
            let objects = list
                .items
                .into_iter()
                .map(|item| ListObjectEntry {
                    key: item.name,
                    size: item.size.as_u64(),
                    last_modified_ms: item.updated.as_deref().and_then(parse_rfc3339_millis),
                    etag: item.etag,
                    generation: item.generation.as_opt_u64(),
                })
                .collect();
            Ok(ListPage {
                objects,
                common_prefixes: list.prefixes,
                next_token: list.next_page_token.filter(|t| !t.is_empty()),
            })
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move { self.delete_one_raw(key, None).await })
    }

    fn delete_batch<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            if keys.is_empty() {
                return Ok(());
            }
            let sem = Arc::new(tokio::sync::Semaphore::new(DELETE_CONCURRENCY));
            let mut tasks = tokio::task::JoinSet::new();
            for key in keys {
                let permit = Arc::clone(&sem).acquire_owned().await.unwrap();
                let key = key.clone();
                let url = self.object_url(&key);
                let http = self.http.clone();
                let auth = Arc::clone(&self.auth);
                let counts = self.counts;
                let component = self.component(&key);
                let retry_base = self.retry_base;
                tasks.spawn(async move {
                    let _permit = permit;
                    delete_url_standalone(&http, &auth, counts, component, &key, &url, retry_base)
                        .await
                });
            }
            let mut first_err: Option<ObjectStoreError> = None;
            while let Some(joined) = tasks.join_next().await {
                match joined {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        first_err.get_or_insert(e);
                    }
                    Err(e) => {
                        first_err.get_or_insert(ObjectStoreError::Permanent(format!(
                            "GCS delete task failed: {e}"
                        )));
                    }
                }
            }
            first_err.map_or(Ok(()), Err)
        })
    }

    fn copy<'a>(
        &'a self,
        src_key: &'a str,
        dst_key: &'a str,
        _size_hint: u64,
        sse: Option<ObjectSse>,
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            let bucket_enc = self.encoded_bucket();
            let base_url = format!(
                "{}/storage/v1/b/{bucket_enc}/o/{}/rewriteTo/b/{bucket_enc}/o/{}",
                self.endpoint,
                percent_encode_rfc3986(src_key),
                percent_encode_rfc3986(dst_key)
            );
            let kms_param = sse
                .as_ref()
                .and_then(|s| s.kms_key_id.as_deref())
                .map(|k| format!("destinationKmsKeyName={}", percent_encode_rfc3986(k)));

            let mut rewrite_token: Option<String> = None;
            loop {
                let mut params: Vec<String> = Vec::new();
                if let Some(ref k) = kms_param {
                    params.push(k.clone());
                }
                if let Some(ref t) = rewrite_token {
                    params.push(format!("rewriteToken={}", percent_encode_rfc3986(t)));
                }
                let url = if params.is_empty() {
                    base_url.clone()
                } else {
                    format!("{base_url}?{}", params.join("&"))
                };
                let resp = self
                    .send_with_retry(Op::Copy, dst_key, true, false, None, || {
                        self.http
                            .post(&url)
                            .timeout(UPLOAD_CHUNK_TIMEOUT)
                            .header("Content-Type", "application/json")
                            .body("{}")
                    })
                    .await?;
                let parsed: GcsRewriteResponse = resp.json().await.map_err(|e| {
                    ObjectStoreError::Permanent(format!("GCS rewrite parse error: {e}"))
                })?;
                if parsed.done {
                    return Ok(());
                }
                match parsed.rewrite_token.filter(|t| !t.is_empty()) {
                    Some(t) => rewrite_token = Some(t),
                    None => {
                        return Err(ObjectStoreError::Permanent(format!(
                            "GCS rewrite of {src_key} -> {dst_key} returned done=false without rewriteToken"
                        )));
                    }
                }
            }
        })
    }

    fn list_versions_page<'a>(
        &'a self,
        prefix: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<VersionListPage, ObjectStoreError>> {
        Box::pin(async move {
            let mut url = format!(
                "{}?prefix={}&versions=true",
                self.objects_collection_url(),
                percent_encode_rfc3986(prefix)
            );
            if let Some(t) = token {
                url.push_str(&format!("&pageToken={}", percent_encode_rfc3986(t)));
            }
            let resp = self
                .send_with_retry(Op::List, prefix, false, false, None, || {
                    self.http.get(&url).timeout(METADATA_OP_TIMEOUT)
                })
                .await?;
            let list: GcsListResponse = resp.json().await.map_err(|e| {
                ObjectStoreError::Permanent(format!("GCS version list parse error: {e}"))
            })?;
            let entries = list
                .items
                .into_iter()
                .filter_map(|item| {
                    let version_id = item.generation.as_string()?;
                    Some(VersionEntry {
                        key: item.name,
                        version_id,
                    })
                })
                .collect();
            Ok(VersionListPage {
                entries,
                next_token: list.next_page_token.filter(|t| !t.is_empty()),
            })
        })
    }

    fn delete_versions<'a>(
        &'a self,
        entries: &'a [VersionEntry],
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            if entries.is_empty() {
                return Ok(());
            }
            let sem = Arc::new(tokio::sync::Semaphore::new(DELETE_CONCURRENCY));
            let mut tasks = tokio::task::JoinSet::new();
            for entry in entries {
                let permit = Arc::clone(&sem).acquire_owned().await.unwrap();
                let key = entry.key.clone();
                let url = format!(
                    "{}?generation={}",
                    self.object_url(&key),
                    percent_encode_rfc3986(&entry.version_id)
                );
                let http = self.http.clone();
                let auth = Arc::clone(&self.auth);
                let counts = self.counts;
                let component = self.component(&key);
                let retry_base = self.retry_base;
                tasks.spawn(async move {
                    let _permit = permit;
                    delete_url_standalone(&http, &auth, counts, component, &key, &url, retry_base)
                        .await
                });
            }
            let mut first_err: Option<ObjectStoreError> = None;
            while let Some(joined) = tasks.join_next().await {
                match joined {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        first_err.get_or_insert(e);
                    }
                    Err(e) => {
                        first_err.get_or_insert(ObjectStoreError::Permanent(format!(
                            "GCS delete version task failed: {e}"
                        )));
                    }
                }
            }
            first_err.map_or(Ok(()), Err)
        })
    }

    fn list_incomplete_uploads<'a>(
        &'a self,
        _prefix: &'a str,
    ) -> BoxFuture<'a, Result<Vec<IncompleteUpload>, ObjectStoreError>> {
        // GCS resumable upload sessions are ephemeral URIs, not bucket objects.
        Box::pin(async move { Ok(Vec::new()) })
    }

    fn abort_incomplete_upload<'a>(
        &'a self,
        _key: &'a str,
        _upload_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move { Ok(()) })
    }

    fn presign_get<'a>(
        &'a self,
        key: &'a str,
        expires_in: Duration,
    ) -> BoxFuture<'a, Result<String, ObjectStoreError>> {
        Box::pin(async move {
            self.auth
                .sign_v4_get_url(&self.endpoint, &self.bucket, key, expires_in)
        })
    }
}

async fn delete_url_standalone(
    http: &reqwest::Client,
    auth: &GcsAuth,
    counts: &'static S3RequestCounts,
    component: Component,
    key: &str,
    url: &str,
    retry_base: Duration,
) -> Result<(), ObjectStoreError> {
    let mut refreshed_auth = false;
    let mut attempt = 0u32;
    let mut any_maybe_applied = false;
    loop {
        let mut req = http.delete(url).timeout(METADATA_OP_TIMEOUT);
        if let Some(token) = auth.bearer_token().await? {
            req = req.bearer_auth(token);
        }
        match req.send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                if (200..300).contains(&status) || status == 404 {
                    let outcome = if status == 404 {
                        Outcome::Permanent
                    } else {
                        Outcome::Ok
                    };
                    counts.record_request(Op::Delete, component, outcome);
                    counts.record_operation(Op::Delete, component, Outcome::Ok);
                    return Ok(());
                }
                if status == 401 && !refreshed_auth {
                    refreshed_auth = true;
                    counts.record_request(Op::Delete, component, Outcome::Permanent);
                    auth.invalidate().await;
                    continue;
                }
                let snippet = read_error_snippet(resp).await;
                let err = classify_gcs_status("delete", key, status, &snippet, true, false);
                let outcome = if err.is_transient() {
                    Outcome::Transient
                } else {
                    Outcome::Permanent
                };
                counts.record_request(Op::Delete, component, outcome);
                if let ObjectStoreError::Transient {
                    message,
                    maybe_applied,
                } = err
                {
                    any_maybe_applied |= maybe_applied;
                    if attempt + 1 < MAX_ATTEMPTS {
                        tokio::time::sleep(retry_base.saturating_mul(1u32 << attempt.min(8))).await;
                        attempt += 1;
                        continue;
                    }
                    counts.record_operation(Op::Delete, component, Outcome::Transient);
                    return Err(ObjectStoreError::Transient {
                        message,
                        maybe_applied: any_maybe_applied,
                    });
                }
                counts.record_operation(Op::Delete, component, Outcome::Permanent);
                return Err(err);
            }
            Err(e) => {
                counts.record_request(Op::Delete, component, Outcome::Transient);
                any_maybe_applied = true;
                if attempt + 1 < MAX_ATTEMPTS {
                    tokio::time::sleep(retry_base.saturating_mul(1u32 << attempt.min(8))).await;
                    attempt += 1;
                    continue;
                }
                counts.record_operation(Op::Delete, component, Outcome::Transient);
                return Err(ObjectStoreError::Transient {
                    message: format!("GCS delete transport error: {e}"),
                    maybe_applied: any_maybe_applied,
                });
            }
        }
    }
}

fn build_http_client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .pool_idle_timeout(Duration::from_secs(60))
        // Critical: GCS resumable uploads respond with HTTP 308 Resume Incomplete;
        // never auto-follow redirects.
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|e| format!("failed to build GCS HTTP client: {e}"))
}

pub(crate) fn normalize_endpoint(raw: Option<&str>) -> String {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None => GCS_JSON_ENDPOINT.to_string(),
        Some(url) => {
            let trimmed = url.trim_end_matches('/');
            if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
                trimmed.to_string()
            } else {
                format!("http://{trimmed}")
            }
        }
    }
}

fn extract_get_headers(resp: &reqwest::Response) -> (u64, u64, Option<String>, Option<u64>) {
    let headers = resp.headers();
    let len = resp.content_length().unwrap_or(0);
    let total = headers
        .get(reqwest::header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(content_range_total)
        .unwrap_or(len);
    let etag = headers
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let generation = headers
        .get("x-goog-generation")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());
    (len, total, etag, generation)
}

async fn parse_put_result(resp: reqwest::Response) -> Result<PutResult, ObjectStoreError> {
    let hdr_etag = resp
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let hdr_gen = resp
        .headers()
        .get("x-goog-generation")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok());
    let body = resp.text().await.unwrap_or_default();
    if let Ok(meta) = serde_json::from_str::<GcsObjectResource>(&body) {
        return Ok(PutResult {
            etag: meta.etag.or(hdr_etag),
            generation: meta.generation.as_opt_u64().or(hdr_gen),
        });
    }
    Ok(PutResult {
        etag: hdr_etag,
        generation: hdr_gen,
    })
}

async fn read_error_snippet(resp: reqwest::Response) -> String {
    let text = resp.text().await.unwrap_or_default();
    let trimmed = text.trim();
    if trimmed.len() <= 256 {
        trimmed.to_string()
    } else {
        let mut end = 256;
        while !trimmed.is_char_boundary(end) && end > 0 {
            end -= 1;
        }
        format!("{}...", &trimmed[..end])
    }
}

fn classify_gcs_status(
    op: &str,
    key: &str,
    status: u16,
    body_snippet: &str,
    is_mutating: bool,
    conditional_write: bool,
) -> ObjectStoreError {
    let short = format!("GCS {op} HTTP {status}");
    match status {
        404 => ObjectStoreError::NotFound(short),
        412 => ObjectStoreError::PreconditionFailed(short),
        409 if conditional_write => ObjectStoreError::PreconditionFailed(short),
        416 => ObjectStoreError::RangeNotSatisfiable(short),
        429 => {
            eprintln!(
                "WARN: GCS {op} {key} throttled (HTTP 429): {body_snippet}{}",
                crate::request_id()
            );
            ObjectStoreError::Transient {
                message: short,
                maybe_applied: false,
            }
        }
        408 | 500 | 502 | 503 | 504 => {
            eprintln!(
                "WARN: GCS {op} {key} transient HTTP {status}: {body_snippet}{}",
                crate::request_id()
            );
            ObjectStoreError::Transient {
                message: short,
                maybe_applied: is_mutating,
            }
        }
        _ => {
            eprintln!(
                "WARN: GCS {op} {key} failed HTTP {status}: {body_snippet}{}",
                crate::request_id()
            );
            ObjectStoreError::Permanent(short)
        }
    }
}

/// GCS JSON API encodes int64/uint64 fields (`size`, `generation`) as strings,
/// while some emulators emit numbers; accept either.
#[derive(Debug, Default, Deserialize)]
#[serde(untagged)]
enum StringOrU64 {
    #[default]
    Missing,
    Num(u64),
    Str(String),
}

impl StringOrU64 {
    fn as_u64(&self) -> u64 {
        self.as_opt_u64().unwrap_or(0)
    }

    fn as_opt_u64(&self) -> Option<u64> {
        match self {
            Self::Missing => None,
            Self::Num(n) => Some(*n),
            Self::Str(s) => s.trim().parse().ok(),
        }
    }

    fn as_string(&self) -> Option<String> {
        match self {
            Self::Missing => None,
            Self::Num(n) => Some(n.to_string()),
            Self::Str(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
            Self::Str(_) => None,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct GcsObjectResource {
    #[serde(default)]
    name: String,
    #[serde(default)]
    size: StringOrU64,
    #[serde(default)]
    etag: Option<String>,
    #[serde(default)]
    generation: StringOrU64,
    #[serde(default)]
    updated: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct GcsListResponse {
    #[serde(default)]
    items: Vec<GcsObjectResource>,
    #[serde(default)]
    prefixes: Vec<String>,
    #[serde(default, rename = "nextPageToken")]
    next_page_token: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct GcsRewriteResponse {
    #[serde(default)]
    done: bool,
    #[serde(default, rename = "rewriteToken")]
    rewrite_token: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object_store::gcs_auth::CredentialSource;

    #[test]
    fn resolve_location_rebinds_custom_endpoint_and_keeps_production_gcs() {
        static COUNTS: S3RequestCounts = S3RequestCounts::new();
        let http = build_http_client().unwrap();
        let auth = Arc::new(GcsAuth::new(CredentialSource::Anonymous, http));

        let custom = GcsObjectStore::with_auth(
            "kosha-test".into(),
            "".into(),
            "http://127.0.0.1:4443".into(),
            Arc::clone(&auth),
            GetTimeouts::default(),
            &COUNTS,
        )
        .unwrap();
        assert_eq!(
            custom.resolve_location(
                "http://fake-gcs:4443/upload/storage/v1/b/kosha-test/o?uploadType=resumable&upload_id=abc"
            ),
            "http://127.0.0.1:4443/upload/storage/v1/b/kosha-test/o?uploadType=resumable&upload_id=abc"
        );
        assert_eq!(
            custom.resolve_location("/upload/resumable/sess-1"),
            "http://127.0.0.1:4443/upload/resumable/sess-1"
        );

        let prod = GcsObjectStore::with_auth(
            "kosha-prod".into(),
            "".into(),
            GCS_JSON_ENDPOINT.into(),
            auth,
            GetTimeouts::default(),
            &COUNTS,
        )
        .unwrap();
        assert_eq!(
            prod.resolve_location(
                "https://storage.googleapis.com/upload/storage/v1/b/kosha-prod/o?upload_id=xyz"
            ),
            "https://storage.googleapis.com/upload/storage/v1/b/kosha-prod/o?upload_id=xyz"
        );
    }
}
