//! Kosha `/v1` HTTP client, configuration builder, and retry transport.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use reqwest::header::{
    HeaderMap, HeaderName, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT,
};
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::errors::{HttpError, KoshaError, Result, TransportError};
use crate::native::NativeNamespace;
use crate::retry::{
    is_idempotent, retryable_status, server_delay, with_server_jitter, RetryPolicy,
};
use crate::sdk::{Namespace, NamespaceOptions};
use crate::types::{
    CreateNamespaceRequest, CreateNamespaceResponse, DeleteNamespaceResponse,
    ListEmbeddingModelsResponse, ListNamespacesResponse, NamespaceSchema, WhoAmIResponse, VERSION,
};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Builder for [`Kosha`]. Explicit arguments always beat environment variables
/// (`KOSHA_HOST`, `KOSHA_API_KEY`).
#[derive(Debug, Clone)]
pub struct KoshaBuilder {
    base_url: Option<String>,
    api_key: Option<String>,
    http_client: Option<reqwest::Client>,
    retry_policy: RetryPolicy,
    timeout: Duration,
    headers: Vec<(String, String)>,
}

impl Default for KoshaBuilder {
    fn default() -> Self {
        Self {
            base_url: None,
            api_key: None,
            http_client: None,
            retry_policy: RetryPolicy::default(),
            timeout: DEFAULT_TIMEOUT,
            headers: Vec::new(),
        }
    }
}

impl KoshaBuilder {
    /// Sets the Kosha server URL (default: `KOSHA_HOST`).
    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = Some(url.into());
        self
    }

    /// Sets the tenant API key (default: `KOSHA_API_KEY`).
    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        self.api_key = Some(key.into());
        self
    }

    /// Supplies a custom [`reqwest::Client`] (proxies, custom TLS roots, tracing).
    /// Avoid setting a client-level timeout shorter than the per-attempt timeout.
    pub fn http_client(mut self, client: reqwest::Client) -> Self {
        self.http_client = Some(client);
        self
    }

    /// Replaces the default [`RetryPolicy`].
    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = policy;
        self
    }

    /// Sets the per-attempt timeout (default: 30s).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Adds a header sent on every request.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Builds the [`Kosha`] client. Returns [`KoshaError::Config`] if the API
    /// key or server URL is missing or invalid; nothing is sent.
    pub fn build(self) -> Result<Kosha> {
        let api_key = self
            .api_key
            .or_else(|| std::env::var("KOSHA_API_KEY").ok())
            .unwrap_or_default();
        let base_url = self
            .base_url
            .or_else(|| std::env::var("KOSHA_HOST").ok())
            .unwrap_or_default();

        if api_key.is_empty() {
            return Err(KoshaError::config(
                "no API key: use Kosha::builder().api_key(...) or set KOSHA_API_KEY",
            ));
        }
        if base_url.is_empty() {
            return Err(KoshaError::config(
                "no server URL: use Kosha::builder().base_url(...) or set KOSHA_HOST",
            ));
        }
        let parsed = url::Url::parse(&base_url)
            .map_err(|e| KoshaError::config(format!("bad server URL: {e}")))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(KoshaError::config(format!(
                "bad server URL scheme {:?}: expected http or https",
                parsed.scheme()
            )));
        }

        let mut default_headers = HeaderMap::new();
        for (k, v) in self.headers {
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|e| KoshaError::config(format!("invalid header name {k:?}: {e}")))?;
            let val = HeaderValue::from_str(&v)
                .map_err(|e| KoshaError::config(format!("invalid header value for {k:?}: {e}")))?;
            default_headers.append(name, val);
        }

        let http_client = match self.http_client {
            Some(c) => c,
            None => reqwest::Client::builder()
                .build()
                .map_err(|e| KoshaError::config(format!("building HTTP client: {e}")))?,
        };

        let user_agent = format!(
            "kosha-rust/{VERSION} ({}/{})",
            std::env::consts::OS,
            std::env::consts::ARCH
        );

        Ok(Kosha {
            inner: Arc::new(ClientInner {
                base_url: base_url.trim_end_matches('/').to_string(),
                api_key,
                http_client,
                retry: self.retry_policy,
                timeout: self.timeout,
                headers: default_headers,
                user_agent,
            }),
        })
    }
}

/// Per-call overrides for timeouts, retries, and extra headers.
#[derive(Debug, Clone, Default)]
pub struct CallOptions {
    pub max_attempts: Option<usize>,
    pub timeout: Option<Duration>,
    pub retry_non_idempotent: bool,
    pub headers: Vec<(String, String)>,
}

impl CallOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn max_attempts(mut self, n: usize) -> Self {
        self.max_attempts = Some(n);
        self
    }

    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = Some(d);
        self
    }

    pub fn retry_non_idempotent(mut self, allow: bool) -> Self {
        self.retry_non_idempotent = allow;
        self
    }

    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

#[derive(Debug)]
struct ClientInner {
    base_url: String,
    api_key: String,
    http_client: reqwest::Client,
    retry: RetryPolicy,
    timeout: Duration,
    headers: HeaderMap,
    user_agent: String,
}

/// A Kosha `/v1` API client. Cheap to clone (`Arc`-backed) and safe to share
/// across Tokio tasks and threads.
#[derive(Debug, Clone)]
pub struct Kosha {
    inner: Arc<ClientInner>,
}

impl Kosha {
    /// Creates a client reading `KOSHA_HOST` and `KOSHA_API_KEY` from the environment.
    pub fn from_env() -> Result<Self> {
        Self::builder().build()
    }

    /// Returns a [`KoshaBuilder`] for explicit configuration.
    pub fn builder() -> KoshaBuilder {
        KoshaBuilder::default()
    }

    /// Returns an immutable ordinary-document handle on `name`. Sends nothing.
    pub fn namespace(&self, name: impl Into<String>) -> Namespace {
        Namespace::new(self.native_namespace(name), NamespaceOptions::default())
    }

    /// Returns an ordinary-document handle configured with field types or consistency.
    pub fn namespace_with_options(
        &self,
        name: impl Into<String>,
        options: NamespaceOptions,
    ) -> Namespace {
        Namespace::new(self.native_namespace(name), options)
    }

    /// Returns the wire-level handle on one namespace (field arrays and raw bodies).
    pub fn native_namespace(&self, name: impl Into<String>) -> NativeNamespace {
        NativeNamespace::new(self.clone(), name.into())
    }

    /// Sends any `/v1` request through the client's retry and error handling.
    pub async fn request<B, T>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        opts: Option<&CallOptions>,
    ) -> Result<T>
    where
        B: Serialize + ?Sized,
        T: DeserializeOwned,
    {
        let (status, resp_bytes, attempts) = self.request_raw(method, path, body, opts).await?;
        serde_json::from_slice(&resp_bytes).map_err(|e| {
            KoshaError::Http(Box::new(HttpError {
                status_code: status,
                code: "unknown".to_string(),
                message: format!("invalid JSON in response: {e}"),
                retryable: false,
                retry_after: None,
                request_id: String::new(),
                details: None,
                attempts,
                body: resp_bytes.to_vec(),
            }))
        })
    }

    /// Sends a request whose 2xx response body is ignored or empty.
    pub async fn request_empty<B>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        opts: Option<&CallOptions>,
    ) -> Result<()>
    where
        B: Serialize + ?Sized,
    {
        let _ = self.request_raw(method, path, body, opts).await?;
        Ok(())
    }

    /// Sends a request and returns the raw 2xx response body bytes.
    pub(crate) async fn request_bytes<B>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        opts: Option<&CallOptions>,
    ) -> Result<Bytes>
    where
        B: Serialize + ?Sized,
    {
        let (_, resp_bytes, _) = self.request_raw(method, path, body, opts).await?;
        Ok(resp_bytes)
    }

    async fn request_raw<B>(
        &self,
        method: Method,
        path: &str,
        body: Option<&B>,
        opts: Option<&CallOptions>,
    ) -> Result<(u16, Bytes, usize)>
    where
        B: Serialize + ?Sized,
    {
        let inner = &self.inner;
        let max_attempts = opts
            .and_then(|o| o.max_attempts)
            .unwrap_or(inner.retry.max_attempts)
            .max(1);
        let timeout = opts.and_then(|o| o.timeout).unwrap_or(inner.timeout);
        let retry_non_idempotent = opts.map(|o| o.retry_non_idempotent).unwrap_or(false);

        let mut call_headers = HeaderMap::new();
        if let Some(o) = opts {
            for (k, v) in &o.headers {
                let name = HeaderName::from_bytes(k.as_bytes())
                    .map_err(|e| KoshaError::config(format!("invalid header name {k:?}: {e}")))?;
                let val = HeaderValue::from_str(v).map_err(|e| {
                    KoshaError::config(format!("invalid header value for {k:?}: {e}"))
                })?;
                call_headers.append(name, val);
            }
        }

        let payload: Option<Bytes> = match body {
            Some(b) => Some(Bytes::from(serde_json::to_vec(b).map_err(|e| {
                KoshaError::config(format!("encoding request body: {e}"))
            })?)),
            None => None,
        };

        let norm_path = if path.starts_with('/') {
            path.to_string()
        } else {
            format!("/{path}")
        };
        let url = format!("{}{}", inner.base_url, norm_path);
        let idempotent = is_idempotent(method.as_str(), &norm_path);
        let started = Instant::now();

        for attempt in 1..=max_attempts {
            let mut req = inner
                .http_client
                .request(method.clone(), &url)
                .timeout(timeout)
                .headers(inner.headers.clone());

            for (k, v) in &call_headers {
                req = req.header(k, v);
            }
            req = req
                .header(AUTHORIZATION, format!("Bearer {}", inner.api_key))
                .header(ACCEPT, "application/json")
                .header(USER_AGENT, &inner.user_agent);

            if let Some(ref bytes) = payload {
                req = req
                    .header(CONTENT_TYPE, "application/json")
                    .body(bytes.clone());
            }

            let resp_res = req.send().await;
            let (failure, should_retry, server_wait): (KoshaError, bool, Option<Duration>) =
                match resp_res {
                    Err(err) => {
                        let is_timeout = err.is_timeout();
                        let before_write = !is_timeout && err.is_connect();
                        let should_retry = before_write || idempotent || retry_non_idempotent;
                        let te = TransportError {
                            method: method.as_str().to_string(),
                            path: norm_path.clone(),
                            timeout: is_timeout,
                            attempts: attempt,
                            message: err.to_string(),
                            source: Some(Box::new(err)),
                        };
                        (KoshaError::Transport(Box::new(te)), should_retry, None)
                    }
                    Ok(resp) => {
                        let status = resp.status().as_u16();
                        let retry_after_hdr = resp
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);
                        let req_id_hdr = resp
                            .headers()
                            .get("x-request-id")
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string);

                        match resp.bytes().await {
                            Err(err) => {
                                let is_timeout = err.is_timeout();
                                let should_retry = idempotent || retry_non_idempotent;
                                let te = TransportError {
                                    method: method.as_str().to_string(),
                                    path: norm_path.clone(),
                                    timeout: is_timeout,
                                    attempts: attempt,
                                    message: err.to_string(),
                                    source: Some(Box::new(err)),
                                };
                                (KoshaError::Transport(Box::new(te)), should_retry, None)
                            }
                            Ok(bytes) if (200..300).contains(&status) => {
                                return Ok((status, bytes, attempt));
                            }
                            Ok(bytes) => {
                                let delay = server_delay(
                                    &bytes,
                                    retry_after_hdr.as_deref(),
                                    SystemTime::now(),
                                );
                                let should_retry = retryable_status(
                                    status,
                                    &bytes,
                                    idempotent,
                                    idempotent || retry_non_idempotent,
                                );
                                let he = HttpError::from_response(
                                    status,
                                    req_id_hdr.as_deref(),
                                    bytes.to_vec(),
                                    delay,
                                    attempt,
                                );
                                (KoshaError::Http(Box::new(he)), should_retry, delay)
                            }
                        }
                    }
                };

            if !should_retry || attempt >= max_attempts {
                return Err(failure);
            }

            let delay = if let Some(d) = server_wait {
                if d > inner.retry.max_retry_after {
                    return Err(failure);
                }
                with_server_jitter(d)
            } else {
                inner.retry.backoff((attempt - 1) as u32)
            };

            if started.elapsed() + delay > inner.retry.total_budget {
                return Err(failure);
            }

            tokio::time::sleep(delay).await;
        }

        unreachable!("loop returns on final attempt")
    }

    /// Creates a namespace with an optional schema (`POST /v1/namespaces`).
    pub async fn create_namespace(
        &self,
        name: &str,
        schema: Option<NamespaceSchema>,
        opts: Option<&CallOptions>,
    ) -> Result<CreateNamespaceResponse> {
        let req = CreateNamespaceRequest {
            namespace: name.to_string(),
            schema,
        };
        self.request(Method::POST, "/v1/namespaces", Some(&req), opts)
            .await
    }

    /// Configures the shard count (`1..=256`) on an empty namespace before its first write
    /// (`POST /v1/namespaces/{name}/shards`).
    pub async fn set_shards(
        &self,
        name: &str,
        shards: i64,
        opts: Option<&CallOptions>,
    ) -> Result<crate::types::PutShardsResponse> {
        self.native_namespace(name).set_shards(shards, opts).await
    }

    /// Lists the tenant's namespaces (`GET /v1/namespaces`).
    pub async fn list_namespaces(
        &self,
        opts: Option<&CallOptions>,
    ) -> Result<ListNamespacesResponse> {
        self.request::<(), _>(Method::GET, "/v1/namespaces", None, opts)
            .await
    }

    /// Reports the tenant, masked key, scopes, plan, and account state (`GET /v1/whoami`).
    pub async fn whoami(&self, opts: Option<&CallOptions>) -> Result<WhoAmIResponse> {
        self.request::<(), _>(Method::GET, "/v1/whoami", None, opts)
            .await
    }

    /// Lists embedding models available on this deployment (`GET /v1/embedding-models`).
    pub async fn list_embedding_models(
        &self,
        opts: Option<&CallOptions>,
    ) -> Result<ListEmbeddingModelsResponse> {
        self.request::<(), _>(Method::GET, "/v1/embedding-models", None, opts)
            .await
    }

    /// Deletes a namespace and its documents (`DELETE /v1/namespaces/{name}`).
    pub async fn delete_namespace(
        &self,
        name: &str,
        opts: Option<&CallOptions>,
    ) -> Result<DeleteNamespaceResponse> {
        let path = format!("/v1/namespaces/{}", encode_path_segment(name));
        self.request::<(), _>(Method::DELETE, &path, None, opts)
            .await
    }
}

/// Percent-encodes a single URL path segment (RFC 3986 unreserved characters kept raw).
pub(crate) fn encode_path_segment(segment: &str) -> String {
    let mut out = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        let unreserved = byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~');
        if unreserved {
            out.push(byte as char);
        } else {
            out.push('%');
            const HEX: &[u8; 16] = b"0123456789ABCDEF";
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
    out
}
