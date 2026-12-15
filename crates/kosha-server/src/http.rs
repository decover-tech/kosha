//! HTTP/1.1 server (#259): hyper on a dedicated tokio runtime.
//!
//! This replaces the old accept loop that spawned one OS thread per
//! connection and closed every connection after one response. What it adds:
//!
//! - **Keep-alive.** A client reuses one connection for many requests.
//! - **Bounded concurrency.** At most `KOSHA_HTTP_MAX_CONNECTIONS` open
//!   connections are served normally. A connection over that cap gets one
//!   `503` with `Retry-After` and is closed. At most `KOSHA_HTTP_MAX_INFLIGHT`
//!   requests run a handler at once; a request over that cap gets the same
//!   `503`. No path spawns an OS thread per connection or per request.
//! - **Timeouts.** A connection that has not delivered a complete request
//!   head within `KOSHA_HTTP_IDLE_TIMEOUT_SECS` of the server starting to
//!   wait for one is closed: that covers both a slow-header client and a
//!   kept-alive connection left idle. A request body must arrive within
//!   `KOSHA_HTTP_IO_TIMEOUT_SECS`, and no single response write may stall
//!   longer than that (a client that stops reading). None of these bound
//!   how long a handler may take to produce a response.
//! - **Streamed bodies.** A [`Response`] body is either bytes in memory or a
//!   file streamed in [`FILE_CHUNK_BYTES`] chunks, so serving a segment file
//!   to a peer uses O(chunk) memory whatever the file size.
//! - **Optional TLS.** With `KOSHA_TLS_CERT_PATH` and `KOSHA_TLS_KEY_PATH`
//!   set, the listener serves HTTPS (rustls).
//! - **Optional mTLS on `/internal/*` (#343).** With `KOSHA_TLS_CLIENT_CA_PATH`
//!   also set, a client certificate is verified against that CA during the
//!   handshake (a bad one fails it), and a request for `/internal/*` on a
//!   connection that presented none gets `403`. Other routes keep working
//!   for clients without a certificate.
//! - **Graceful shutdown.** When the shutdown future resolves (SIGTERM or
//!   SIGINT in production, see [`os_shutdown_signal`]), the listener stops
//!   accepting, idle connections close, and in-flight requests get up to
//!   `KOSHA_HTTP_SHUTDOWN_GRACE_SECS` to finish.
//!
//! Handlers stay synchronous: each request runs its [`Handler`] on tokio's
//! blocking pool (capped at the in-flight limit), so the request-handling
//! code in `main.rs` and its rayon scoring pool are unchanged.

use std::collections::HashMap;
use std::convert::Infallible;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{ready, Context, Poll};
use std::time::Duration;

use http_body_util::{BodyExt, LengthLimitError, Limited};

use crate::api_error::{ApiError, ErrorCode};
use hyper::body::{Bytes, Frame, Incoming, SizeHint};
use hyper::header::{HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{watch, Semaphore};
use tokio_rustls::rustls;

/// Chunk size for streamed file bodies: the most memory one file response
/// holds at a time.
pub(crate) const FILE_CHUNK_BYTES: usize = 256 * 1024;

/// How long the pod's own HTTP clients (ingest forwarding, peer hydration,
/// the unindexed-tail fetch) keep an idle pooled connection. Well under the
/// server's default idle timeout (30 s), so a client does not reuse a
/// connection just as the other pod closes it.
pub(crate) const INTERNAL_CLIENT_POOL_IDLE: Duration = Duration::from_secs(10);

// ─── Request / response ─────────────────────────────────────────────────────

/// The pseudo-header carrying the TCP peer's IP address (or the PROXY protocol
/// v2 source IP when present) to the handler. Set by the server on every
/// request; a client cannot supply it.
pub(crate) const PEER_IP_HEADER: &str = "x-kosha-peer-ip";

/// The pseudo-header carrying the raw TCP socket peer IP address (the NLB ENI
/// address when PROXY protocol v2 is in use). Set by the server; a client
/// cannot supply it.
pub(crate) const PROXY_PEER_IP_HEADER: &str = "x-kosha-proxy-peer-ip";

/// The pseudo-header carrying the AWS VPC endpoint ID extracted from a PROXY
/// protocol v2 AWS TLV (`0xEA` / subtype `0x01`), when present (#807).
/// Always stripped/overwritten by the server so external clients cannot spoof it.
pub(crate) const VPCE_ID_HEADER: &str = "x-kosha-vpce-id";

/// Set to `"1"` when the connection arrived over a verified PROXY protocol v2
/// proxied connection (#807). Always stripped/overwritten by the server.
pub(crate) const PRIVATE_INGRESS_HEADER: &str = "x-kosha-private-ingress";

/// Set to `"1"` when the connection presented a verified internal TLS client
/// certificate (`KOSHA_TLS_CLIENT_CA_PATH`). Always stripped/overwritten by
/// the server.
pub(crate) const INTERNAL_CLIENT_CERT_HEADER: &str = "x-kosha-internal-client-cert";

/// Forwarded PrivateLink metadata sent by a query pod to an internal ingest or
/// pinned-pool pod. Ignored on public-facing query pods.
pub(crate) const FORWARDED_VPCE_ID_HEADER: &str = "x-kosha-forwarded-vpce-id";
pub(crate) const FORWARDED_PRIVATE_INGRESS_HEADER: &str = "x-kosha-forwarded-private-ingress";

/// One parsed request, handed to the synchronous [`Handler`].
#[derive(Debug, Clone)]
pub(crate) struct Request {
    pub method: String,
    /// Path plus query string, e.g. `/v1/namespaces/docs/search?x=1`.
    pub target: String,
    /// Lowercased header names. A repeated header keeps its last value.
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

impl Request {
    /// The request line the routing code in `main.rs` matches on:
    /// `"METHOD /target HTTP/1.1\r\n"`, exactly as the old hand-rolled
    /// parser read it off the socket.
    pub fn request_line(&self) -> String {
        format!("{} {} HTTP/1.1\r\n", self.method, self.target)
    }
}

/// A response: status, headers, and a body that is either bytes or a file
/// to stream. `content-length` is derived from the body.
#[derive(Debug)]
pub(crate) struct Response {
    status: u16,
    headers: Vec<(String, String)>,
    body: ResponseBody,
}

#[derive(Debug)]
enum ResponseBody {
    Bytes(Bytes),
    // Only `/internal/segment` (s3 + postgres builds) streams a file.
    #[cfg_attr(not(all(feature = "s3", feature = "postgres")), allow(dead_code))]
    File {
        file: std::fs::File,
        len: u64,
    },
}

/// Headers the server computes itself; a handler's value is dropped.
fn is_hop_header(name: &str) -> bool {
    matches!(
        name,
        "content-length" | "connection" | "transfer-encoding" | "keep-alive"
    )
}

impl Response {
    /// A JSON body.
    pub fn json(status: u16, body: impl Into<Bytes>) -> Self {
        Self {
            status,
            headers: vec![("content-type".into(), "application/json".into())],
            body: ResponseBody::Bytes(body.into()),
        }
    }

    /// An error response in the one error model (#350): `ErrorResponse`
    /// body, `X-Request-Id`, `Kosha-Api-Version`, and `Retry-After` when
    /// retryable. For failures before a request reaches the handler.
    pub fn error(error: ApiError) -> Self {
        Self::error_with_id(error, &crate::api_error::current_request_id())
    }

    /// [`Response::error`] for a request whose id is known explicitly: a
    /// failure on the async side, before a handler thread (and its
    /// thread-local request id) exists.
    pub fn error_with_id(error: ApiError, request_id: &str) -> Self {
        if let Some(detail) = error.log_detail() {
            eprintln!(
                "WARN: request failed: status={} {detail} rid={request_id}",
                error.status()
            );
        }
        let mut response = Self::json(error.status(), error.body(request_id).to_string());
        response.headers = error.response_headers(request_id);
        response
    }

    fn error_code(code: ErrorCode, message: &str) -> Self {
        Self::error(ApiError::new(code, message))
    }

    fn error_code_with_id(code: ErrorCode, message: &str, request_id: &str) -> Self {
        Self::error_with_id(ApiError::new(code, message), request_id)
    }

    /// Stream `len` bytes of `file`, from its current position.
    #[cfg_attr(not(all(feature = "s3", feature = "postgres")), allow(dead_code))]
    pub fn file(file: std::fs::File, len: u64, content_type: &str) -> Self {
        Self {
            status: 200,
            headers: vec![("content-type".into(), content_type.into())],
            body: ResponseBody::File { file, len },
        }
    }

    /// Convert a complete raw HTTP/1.1 response (status line, headers,
    /// blank line, body), as the `String`-producing helpers in `main.rs`
    /// build it. `content-length` and `connection` are dropped: the server
    /// sets framing itself and keeps the connection alive.
    pub fn from_raw(raw: String) -> Self {
        let Some(head_end) = raw.find("\r\n\r\n") else {
            return Self::error_code(ErrorCode::Internal, "malformed response");
        };
        let mut lines = raw[..head_end].split("\r\n");
        let status = lines
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|code| code.parse().ok())
            .unwrap_or(500);
        let headers = lines
            .filter_map(|line| {
                let (name, value) = line.split_once(':')?;
                let name = name.trim().to_ascii_lowercase();
                (!is_hop_header(&name)).then(|| (name, value.trim().to_string()))
            })
            .collect();
        let body = Bytes::from(raw.into_bytes()).slice(head_end + 4..);
        Self {
            status,
            headers,
            body: ResponseBody::Bytes(body),
        }
    }

    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        let name = name.to_ascii_lowercase();
        self.headers.retain(|(k, _)| *k != name);
        self.headers.push((name, value.to_string()));
        self
    }

    pub fn status(&self) -> u16 {
        self.status
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// ` error="…" reason=… limit=… retry_after_ms=… plan=…` from a JSON
    /// error body (`{"error": …}`, the 429 and 402 fields), empty when the body is
    /// not one. For the request log line of a failed request only: it
    /// parses the body.
    pub fn error_fields(&self) -> String {
        let ResponseBody::Bytes(bytes) = &self.body else {
            return String::new();
        };
        let Ok(serde_json::Value::Object(body)) = serde_json::from_slice(bytes) else {
            return String::new();
        };
        let mut out = String::new();
        for field in ["error", "code", "reason", "limit", "retry_after_ms", "plan"] {
            match body.get(field) {
                Some(serde_json::Value::String(s)) if field == "error" => {
                    out.push_str(&format!(" error={s:?}"))
                }
                Some(serde_json::Value::String(s)) => out.push_str(&format!(" {field}={s}")),
                Some(v @ serde_json::Value::Number(_)) => out.push_str(&format!(" {field}={v}")),
                _ => {}
            }
        }
        out
    }

    pub fn body_len(&self) -> u64 {
        match &self.body {
            ResponseBody::Bytes(bytes) => bytes.len() as u64,
            ResponseBody::File { len, .. } => *len,
        }
    }

    /// The whole body, reading a file body into memory. Tests only.
    #[cfg(test)]
    pub fn body_bytes(&mut self) -> Vec<u8> {
        use std::io::Read;
        match &mut self.body {
            ResponseBody::Bytes(bytes) => bytes.to_vec(),
            ResponseBody::File { file, len } => {
                let mut out = Vec::new();
                file.take(*len).read_to_end(&mut out).unwrap();
                out
            }
        }
    }

    /// The response as the server would write it (minus `date`), as one
    /// string. Tests only.
    #[cfg(test)]
    pub fn into_raw_string(mut self) -> String {
        let body = self.body_bytes();
        let reason = hyper::StatusCode::from_u16(self.status)
            .ok()
            .and_then(|s| s.canonical_reason())
            .unwrap_or("Response");
        let mut out = format!("HTTP/1.1 {} {reason}\r\n", self.status);
        for (name, value) in &self.headers {
            out.push_str(&format!("{name}: {value}\r\n"));
        }
        out.push_str(&format!("content-length: {}\r\n\r\n", body.len()));
        out.push_str(&String::from_utf8_lossy(&body));
        out
    }

    fn into_hyper(self) -> hyper::Response<Body> {
        let body = match self.body {
            ResponseBody::Bytes(bytes) => Body::Full(Some(bytes)),
            ResponseBody::File { file, len } => Body::File(FileBody {
                file: tokio::fs::File::from_std(file),
                remaining: len,
                buf: vec![0; FILE_CHUNK_BYTES].into_boxed_slice(),
            }),
        };
        let mut response = hyper::Response::new(body);
        *response.status_mut() = hyper::StatusCode::from_u16(self.status)
            .unwrap_or(hyper::StatusCode::INTERNAL_SERVER_ERROR);
        let headers = response.headers_mut();
        for (name, value) in self.headers {
            if is_hop_header(&name) {
                continue;
            }
            if let (Ok(name), Ok(value)) = (
                HeaderName::from_bytes(name.as_bytes()),
                HeaderValue::from_str(&value),
            ) {
                headers.append(name, value);
            }
        }
        response
    }
}

/// Response body as hyper sees it.
pub(crate) enum Body {
    Full(Option<Bytes>),
    File(FileBody),
}

/// A file streamed in [`FILE_CHUNK_BYTES`] chunks.
pub(crate) struct FileBody {
    file: tokio::fs::File,
    remaining: u64,
    buf: Box<[u8]>,
}

impl hyper::body::Body for Body {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        match self.get_mut() {
            Body::Full(bytes) => Poll::Ready(
                bytes
                    .take()
                    .filter(|b| !b.is_empty())
                    .map(|b| Ok(Frame::data(b))),
            ),
            Body::File(body) => {
                if body.remaining == 0 {
                    return Poll::Ready(None);
                }
                let want = body.buf.len().min(body.remaining as usize);
                let mut read = ReadBuf::new(&mut body.buf[..want]);
                ready!(Pin::new(&mut body.file).poll_read(cx, &mut read))?;
                let n = read.filled().len();
                if n == 0 {
                    return Poll::Ready(Some(Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        format!("file ended {} bytes early", body.remaining),
                    ))));
                }
                body.remaining -= n as u64;
                Poll::Ready(Some(Ok(Frame::data(Bytes::copy_from_slice(read.filled())))))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Body::Full(bytes) => bytes.as_ref().is_none_or(Bytes::is_empty),
            Body::File(body) => body.remaining == 0,
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Body::Full(bytes) => SizeHint::with_exact(bytes.as_ref().map_or(0, |b| b.len() as u64)),
            Body::File(body) => SizeHint::with_exact(body.remaining),
        }
    }
}

/// The synchronous request handler. Runs on tokio's blocking pool.
pub(crate) type Handler = Arc<dyn Fn(Request) -> Response + Send + Sync + 'static>;

// ─── Configuration ──────────────────────────────────────────────────────────

/// Resolves a request to the tenant-qualified namespace id the
/// per-namespace in-flight cap is keyed by ([`Config::namespace_tenant`]):
/// `(method, path, headers) -> Some("{tenant}/{namespace}")`.
#[derive(Clone)]
pub(crate) struct NamespaceTenant(pub Arc<NamespaceTenantFn>);

/// `(method, path, headers) -> Some("{tenant}/{namespace}")`, `None` for a
/// request that targets no single namespace or whose credential maps to no
/// tenant. `headers` builds the request's headers as the handler sees them;
/// it is called only once the path names a namespace, so other routes pay
/// no header copy.
pub(crate) type NamespaceTenantFn =
    dyn Fn(&str, &str, &dyn Fn() -> HashMap<String, String>) -> Option<String> + Send + Sync;

impl std::fmt::Debug for NamespaceTenant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NamespaceTenant(..)")
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Config {
    /// Connections served normally at once (`KOSHA_HTTP_MAX_CONNECTIONS`).
    pub max_connections: usize,
    /// Requests running a handler at once (`KOSHA_HTTP_MAX_INFLIGHT`).
    pub max_inflight: usize,
    /// Optional per-namespace cap on concurrent requests
    /// (`KOSHA_HTTP_MAX_INFLIGHT_PER_NAMESPACE`). Prevents one slow namespace
    /// from saturating all global `KOSHA_HTTP_MAX_INFLIGHT` permits.
    pub max_inflight_per_namespace: Option<usize>,
    /// Which tenant's namespace a request targets, for the per-namespace cap:
    /// given the request's method, path and headers, the
    /// `{tenant}/{namespace}` id the handler will act on (the namespace
    /// decoded and resolved as the handler resolves it, on every route
    /// family that names one), or `None` when it names no single namespace
    /// or the credential maps to no tenant (the handler then answers
    /// 401/403 without a per-namespace slot). Unset (tests of this module
    /// only), the cap is keyed by the raw `/v1/namespaces/{name}` segment.
    /// `main.rs` always sets it, so two tenants' namespaces of the same
    /// name never share one cap, and two spellings of one namespace never
    /// get two.
    pub namespace_tenant: Option<NamespaceTenant>,
    /// Time to receive a request's headers, counted from when the server
    /// starts waiting for them. On a kept-alive connection that includes
    /// the idle time since the previous response, so this is also the
    /// idle timeout (`KOSHA_HTTP_IDLE_TIMEOUT_SECS`).
    pub header_timeout: Duration,
    /// Time to receive a request body, and the longest a single response
    /// write may stall (`KOSHA_HTTP_IO_TIMEOUT_SECS`).
    pub io_timeout: Duration,
    /// Drain deadline on shutdown (`KOSHA_HTTP_SHUTDOWN_GRACE_SECS`).
    pub shutdown_grace: Duration,
    /// Largest accepted request body (`KOSHA_MAX_BODY_BYTES`).
    pub max_body_bytes: usize,
    /// Certificate chain and private key, PEM (`KOSHA_TLS_CERT_PATH`,
    /// `KOSHA_TLS_KEY_PATH`).
    pub tls: Option<(PathBuf, PathBuf)>,
    /// CA bundle client certificates are verified against
    /// (`KOSHA_TLS_CLIENT_CA_PATH`). Requires `tls`. Set, `/internal/*`
    /// needs a verified client certificate.
    pub client_ca: Option<PathBuf>,
    /// PROXY protocol v2 requirement on the main HTTP listener
    /// (`KOSHA_PROXY_PROTOCOL`: `off` | `v2` | `required`).
    pub proxy_protocol: crate::proxy_protocol::ProxyProtocolMode,
    /// Optional dedicated PrivateLink listen address (`KOSHA_PRIVATE_LISTEN_ADDR`,
    /// e.g. `0.0.0.0:8443`). Connections accepted on this listener ALWAYS
    /// require a valid PROXY protocol v2 header, leaving the main `:8080`
    /// listener free for kubelet probes, metrics, and public ingress.
    pub private_listen_addr: Option<String>,
    /// Async worker threads; they only do socket I/O.
    pub worker_threads: usize,
}

fn env_u64(name: &str) -> Option<u64> {
    std::env::var(name).ok().and_then(|v| v.trim().parse().ok())
}

impl Config {
    /// Defaults for everything, given the request-body / write-stall
    /// timeout and the body cap.
    pub fn new(io_timeout: Duration, max_body_bytes: usize) -> Self {
        let cpus = std::thread::available_parallelism().map_or(2, |n| n.get());
        Self {
            max_connections: 1024,
            max_inflight: 256,
            max_inflight_per_namespace: None,
            namespace_tenant: None,
            header_timeout: io_timeout.min(Duration::from_secs(30)),
            io_timeout,
            shutdown_grace: Duration::from_secs(25),
            max_body_bytes,
            tls: None,
            client_ca: None,
            proxy_protocol: crate::proxy_protocol::ProxyProtocolMode::Off,
            private_listen_addr: None,
            worker_threads: cpus.clamp(2, 4),
        }
    }

    /// [`Config::new`] overridden by the `KOSHA_HTTP_*` and `KOSHA_TLS_*`
    /// environment. Exits the process if only one of the TLS paths is set.
    pub fn from_env(io_timeout: Duration, max_body_bytes: usize) -> Self {
        let mut config = Self::new(io_timeout, max_body_bytes);
        if let Some(n) = env_u64("KOSHA_HTTP_MAX_CONNECTIONS").filter(|n| *n > 0) {
            config.max_connections = n as usize;
        }
        if let Some(n) = env_u64("KOSHA_HTTP_MAX_INFLIGHT").filter(|n| *n > 0) {
            config.max_inflight = n as usize;
        }
        if let Some(n) = env_u64("KOSHA_HTTP_MAX_INFLIGHT_PER_NAMESPACE") {
            config.max_inflight_per_namespace = if n > 0 { Some(n as usize) } else { None };
        }
        if let Some(secs) = env_u64("KOSHA_HTTP_IDLE_TIMEOUT_SECS").filter(|n| *n > 0) {
            config.header_timeout = Duration::from_secs(secs);
        }
        if let Some(secs) = env_u64("KOSHA_HTTP_SHUTDOWN_GRACE_SECS") {
            config.shutdown_grace = Duration::from_secs(secs);
        }
        let cert = std::env::var("KOSHA_TLS_CERT_PATH")
            .ok()
            .filter(|v| !v.is_empty());
        let key = std::env::var("KOSHA_TLS_KEY_PATH")
            .ok()
            .filter(|v| !v.is_empty());
        config.tls = match (cert, key) {
            (Some(cert), Some(key)) => Some((cert.into(), key.into())),
            (None, None) => None,
            _ => {
                eprintln!("FATAL: set both KOSHA_TLS_CERT_PATH and KOSHA_TLS_KEY_PATH, or neither");
                std::process::exit(1);
            }
        };
        config.client_ca = std::env::var("KOSHA_TLS_CLIENT_CA_PATH")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from);
        if config.client_ca.is_some() && config.tls.is_none() {
            eprintln!(
                "FATAL: KOSHA_TLS_CLIENT_CA_PATH needs KOSHA_TLS_CERT_PATH and KOSHA_TLS_KEY_PATH \
                 (client certificates are only checked over TLS)"
            );
            std::process::exit(1);
        }
        config.proxy_protocol = crate::proxy_protocol::ProxyProtocolMode::parse(
            std::env::var("KOSHA_PROXY_PROTOCOL").ok().as_deref(),
        )
        .unwrap_or_else(|e| {
            eprintln!("FATAL: {e}");
            std::process::exit(2);
        });
        config.private_listen_addr = std::env::var("KOSHA_PRIVATE_LISTEN_ADDR")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        config
    }
}

/// Build the rustls acceptor from PEM files. With `client_ca`, a client
/// certificate is optional but, when presented, must chain to that CA.
fn tls_acceptor(
    cert_path: &Path,
    key_path: &Path,
    client_ca: Option<&Path>,
) -> io::Result<tokio_rustls::TlsAcceptor> {
    use crate::internal_tls::{load_certs, load_key, load_roots};

    let invalid = |what: String| io::Error::new(io::ErrorKind::InvalidInput, what);
    let certs = load_certs(cert_path).map_err(invalid)?;
    let key = load_key(key_path).map_err(invalid)?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .map_err(|e| invalid(format!("TLS protocol versions: {e}")))?;
    let builder = match client_ca {
        Some(ca) => {
            let roots = load_roots(ca).map_err(invalid)?;
            let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
                Arc::new(roots),
                provider,
            )
            // Public routes stay open to clients without a
            // certificate; `/internal/*` checks for one per request.
            .allow_unauthenticated()
            .build()
            .map_err(|e| invalid(format!("KOSHA_TLS_CLIENT_CA_PATH: {e}")))?;
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    let mut config = builder
        .with_single_cert(certs, key)
        .map_err(|e| invalid(format!("TLS certificate/key: {e}")))?;
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}

// ─── Server ─────────────────────────────────────────────────────────────────

/// Resolves on SIGTERM or SIGINT. Must be polled inside the runtime, which
/// [`run`] does.
pub(crate) async fn os_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(e) => {
                eprintln!(
                    "WARN: cannot listen for SIGTERM ({e}); only SIGINT shuts down gracefully"
                );
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Dedicated in-flight slots reserved for `GET /metrics` scrapes so Prometheus
/// and operators stay reachable even when all `KOSHA_HTTP_MAX_INFLIGHT` slots
/// are saturated.
const METRICS_MAX_INFLIGHT: usize = 8;

/// Extracts the raw target namespace segment from `/v1/namespaces/{ns}/...`
/// routes. Returns `None` for non-namespaced routes (e.g., `/metrics`,
/// `/internal/*`, `/v1/admin/*`, `/v1/namespaces`). The per-namespace cap's
/// key when [`Config::namespace_tenant`] is unset (this module's tests);
/// `main.rs` decodes and resolves the segment itself.
pub(crate) fn inflight_namespace_key(path: &str) -> Option<&str> {
    let rest = path.strip_prefix("/v1/namespaces/")?;
    let (ns, tail) = rest.split_once('/')?;
    if ns.is_empty() || tail.is_empty() {
        return None;
    }
    Some(ns)
}

/// A request's headers as the handler sees them (lowercased names, trimmed
/// values), for [`Config::namespace_tenant`] to read the credential from.
fn credential_headers(headers: &hyper::HeaderMap) -> HashMap<String, String> {
    headers
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                String::from_utf8_lossy(value.as_bytes()).trim().to_string(),
            )
        })
        .collect()
}

/// Releases a per-namespace inflight permit and prunes the map entry once idle
/// so long-running servers with many namespaces do not accumulate semaphores.
struct NamespaceInflightPermit {
    key: String,
    cap: usize,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    map: Arc<Mutex<HashMap<String, Arc<Semaphore>>>>,
}

impl Drop for NamespaceInflightPermit {
    fn drop(&mut self) {
        drop(self.permit.take());
        if let Ok(mut guard) = self.map.lock() {
            let remove = guard.get(&self.key).is_some_and(|sem| {
                Arc::strong_count(sem) == 1 && sem.available_permits() == self.cap
            });
            if remove {
                guard.remove(&self.key);
            }
        }
    }
}

struct Shared {
    config: Config,
    handler: Handler,
    inflight: Arc<Semaphore>,
    metrics_inflight: Arc<Semaphore>,
    ns_inflight: Arc<Mutex<HashMap<String, Arc<Semaphore>>>>,
    tls: Option<tokio_rustls::TlsAcceptor>,
    /// `/internal/*` needs a verified client certificate
    /// (`KOSHA_TLS_CLIENT_CA_PATH`).
    client_auth: bool,
}

impl Shared {
    fn try_acquire_namespace_permit(
        &self,
        method: &str,
        path: &str,
        headers: &hyper::HeaderMap,
    ) -> Result<Option<NamespaceInflightPermit>, ()> {
        let Some(cap) = self.config.max_inflight_per_namespace.filter(|c| *c > 0) else {
            return Ok(None);
        };
        // Keyed by tenant and namespace, as everything else that isolates
        // tenants is: by name alone, one tenant's busy namespace would take
        // the slots of every other tenant's namespace of the same name.
        let key = match &self.config.namespace_tenant {
            Some(resolve) => match (resolve.0)(method, path, &|| credential_headers(headers)) {
                Some(key) => key,
                None => return Ok(None),
            },
            None => match inflight_namespace_key(path) {
                Some(ns) => ns.to_string(),
                None => return Ok(None),
            },
        };
        let sem = {
            let mut guard = self.ns_inflight.lock().unwrap_or_else(|p| p.into_inner());
            Arc::clone(
                guard
                    .entry(key.clone())
                    .or_insert_with(|| Arc::new(Semaphore::new(cap))),
            )
        };
        match sem.try_acquire_owned() {
            Ok(permit) => Ok(Some(NamespaceInflightPermit {
                key,
                cap,
                permit: Some(permit),
                map: Arc::clone(&self.ns_inflight),
            })),
            Err(_) => Err(()),
        }
    }
}

/// Connection-scoped metadata derived from the TCP socket, PROXY protocol v2
/// header, and TLS client certificate.
#[derive(Debug, Clone)]
struct ConnectionMeta {
    /// Effective client IP (PROXY v2 source IP when present, else TCP peer).
    peer: std::net::IpAddr,
    /// Raw TCP socket peer IP (the NLB/proxy IP when PROXY v2 is used).
    tcp_peer: std::net::IpAddr,
    client_cert: bool,
    via_proxy_v2: bool,
    vpce_id: Option<String>,
}

/// Serve `listener` until `shutdown` resolves, then drain. Blocks the
/// calling thread; builds and owns its runtime.
#[cfg(test)]
pub(crate) fn run(
    listener: std::net::TcpListener,
    config: Config,
    handler: Handler,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    run_with_private_listener(listener, None, config, handler, shutdown)
}

/// Serve `listener` (using `config.proxy_protocol`) and an optional dedicated
/// PrivateLink `private_listener` (which always enforces PROXY protocol v2)
/// until `shutdown` resolves, then drain both.
pub(crate) fn run_with_private_listener(
    listener: std::net::TcpListener,
    private_listener: Option<std::net::TcpListener>,
    config: Config,
    handler: Handler,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    let tls = match &config.tls {
        Some((cert, key)) => Some(tls_acceptor(cert, key, config.client_ca.as_deref())?),
        None => None,
    };
    let client_auth = tls.is_some() && config.client_ca.is_some();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(config.worker_threads)
        // Handlers take at most `max_inflight` (+ reserved metrics slots) of
        // these; the rest serve tokio's own file I/O (streamed file bodies).
        .max_blocking_threads(config.max_inflight + METRICS_MAX_INFLIGHT + 16)
        .thread_name("kosha-http")
        .enable_all()
        .build()?;
    let shared = Arc::new(Shared {
        inflight: Arc::new(Semaphore::new(config.max_inflight)),
        metrics_inflight: Arc::new(Semaphore::new(METRICS_MAX_INFLIGHT)),
        ns_inflight: Arc::new(Mutex::new(HashMap::new())),
        config,
        handler,
        tls,
        client_auth,
    });
    let result = runtime.block_on(accept_loop(listener, private_listener, shared, shutdown));
    // Handlers still running past the grace period are abandoned, not
    // waited for: the process is on its way out.
    runtime.shutdown_background();
    result
}

async fn accept_one(
    listener: Option<&tokio::net::TcpListener>,
) -> io::Result<(tokio::net::TcpStream, std::net::SocketAddr)> {
    match listener {
        Some(l) => l.accept().await,
        None => std::future::pending().await,
    }
}

async fn accept_loop(
    listener: std::net::TcpListener,
    private_listener: Option<std::net::TcpListener>,
    shared: Arc<Shared>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> io::Result<()> {
    listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let private_listener = match private_listener {
        Some(l) => {
            l.set_nonblocking(true)?;
            Some(tokio::net::TcpListener::from_std(l)?)
        }
        None => None,
    };
    let max_connections = shared
        .config
        .max_connections
        .min(Semaphore::MAX_PERMITS)
        .min(u32::MAX as usize);
    let connections = Arc::new(Semaphore::new(max_connections));
    let (stop_tx, stop_rx) = watch::channel(false);
    tokio::pin!(shutdown);

    let main_proxy_mode = shared.config.proxy_protocol;
    loop {
        let accepted = tokio::select! {
            () = &mut shutdown => break,
            res = listener.accept() => res.map(|(tcp, peer)| (tcp, peer, main_proxy_mode)),
            res = accept_one(private_listener.as_ref()) => {
                res.map(|(tcp, peer)| (
                    tcp,
                    peer,
                    crate::proxy_protocol::ProxyProtocolMode::Required,
                ))
            }
        };
        match accepted {
            Ok((tcp, peer, proxy_mode)) => {
                tcp.set_nodelay(true).ok();
                let shared = Arc::clone(&shared);
                match Arc::clone(&connections).try_acquire_owned() {
                    Ok(permit) => {
                        let stop = stop_rx.clone();
                        tokio::spawn(async move {
                            accept_connection(tcp, peer.ip(), proxy_mode, shared, Some(stop)).await;
                            drop(permit);
                        });
                    }
                    // Over the connection cap: one 503, then close.
                    // A task, not a thread, and short-lived.
                    Err(_) => {
                        tokio::spawn(accept_connection(tcp, peer.ip(), proxy_mode, shared, None));
                    }
                }
            }
            Err(e) => {
                // Typically EMFILE under a connection flood; back off
                // instead of spinning on the error.
                eprintln!("accept error: {e}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    drop(listener);
    drop(private_listener);
    let grace = shared.config.shutdown_grace;
    println!(
        "http: shutting down; draining connections for up to {}s",
        grace.as_secs()
    );
    let _ = stop_tx.send(true);
    match tokio::time::timeout(grace, connections.acquire_many(max_connections as u32)).await {
        Ok(_) => println!("http: drained"),
        Err(_) => eprintln!(
            "WARN: http: {} connection(s) still open after the {}s shutdown grace period",
            max_connections - connections.available_permits(),
            grace.as_secs()
        ),
    }
    Ok(())
}

/// Optional PROXY protocol v2 preamble, optional TLS handshake, then serve the
/// connection. `stop` is `None` for an over-capacity connection, which only
/// gets a 503.
async fn accept_connection(
    mut tcp: tokio::net::TcpStream,
    socket_peer: std::net::IpAddr,
    proxy_mode: crate::proxy_protocol::ProxyProtocolMode,
    shared: Arc<Shared>,
    stop: Option<watch::Receiver<bool>>,
) {
    let (peer, via_proxy_v2, vpce_id) = match proxy_mode {
        crate::proxy_protocol::ProxyProtocolMode::Off => (socket_peer, false, None),
        crate::proxy_protocol::ProxyProtocolMode::Required => {
            let parsed = tokio::time::timeout(
                shared.config.header_timeout,
                crate::proxy_protocol::read_v2_header(&mut tcp),
            )
            .await;
            match parsed {
                Ok(Ok(hdr)) => {
                    let is_proxied = hdr.command == crate::proxy_protocol::ProxyCommand::Proxy;
                    let effective_peer = if is_proxied {
                        hdr.src_ip.unwrap_or(socket_peer)
                    } else {
                        socket_peer
                    };
                    let vpce = if is_proxied { hdr.vpce_id } else { None };
                    (effective_peer, is_proxied, vpce)
                }
                // Missing, truncated, malformed, or timed-out PROXY v2 header:
                // drop the connection immediately before TLS/HTTP.
                Ok(Err(_)) | Err(_) => return,
            }
        }
    };

    match shared.tls.clone() {
        Some(acceptor) => {
            // A failed or stalled handshake just drops the socket.
            let handshake =
                tokio::time::timeout(shared.config.header_timeout, acceptor.accept(tcp)).await;
            if let Ok(Ok(tls)) = handshake {
                // rustls has already verified a presented certificate
                // against KOSHA_TLS_CLIENT_CA_PATH.
                let client_cert = tls
                    .get_ref()
                    .1
                    .peer_certificates()
                    .is_some_and(|certs| !certs.is_empty());
                let meta = ConnectionMeta {
                    peer,
                    tcp_peer: socket_peer,
                    client_cert,
                    via_proxy_v2,
                    vpce_id,
                };
                serve_connection(tls, shared, stop, meta).await;
            }
        }
        None => {
            let meta = ConnectionMeta {
                peer,
                tcp_peer: socket_peer,
                client_cert: false,
                via_proxy_v2,
                vpce_id,
            };
            serve_connection(tcp, shared, stop, meta).await;
        }
    }
}

async fn serve_connection<I>(
    io: I,
    shared: Arc<Shared>,
    stop: Option<watch::Receiver<bool>>,
    meta: ConnectionMeta,
) where
    I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let over_capacity = stop.is_none();
    let meta = Arc::new(meta);
    let service = {
        let shared = Arc::clone(&shared);
        let meta = Arc::clone(&meta);
        service_fn(move |request| {
            let shared = Arc::clone(&shared);
            let meta = Arc::clone(&meta);
            async move {
                let response = if over_capacity {
                    busy(
                        "server at connection capacity (KOSHA_HTTP_MAX_CONNECTIONS)",
                        "connection_limit",
                        &request_id_of(&request),
                    )
                    .with_header("connection", "close")
                } else {
                    handle_request(request, &shared, &meta).await
                };
                Ok::<_, Infallible>(response.into_hyper())
            }
        })
    };
    let mut builder = http1::Builder::new();
    // hyper starts this timer whenever it waits for a request head,
    // including between requests on a kept-alive connection, so it is
    // both the slow-header (slowloris) bound and the keep-alive idle
    // timeout.
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(shared.config.header_timeout)
        .keep_alive(!over_capacity);
    let io = TokioIo::new(WriteTimeout::new(io, shared.config.io_timeout));
    let connection = builder.serve_connection(io, service);
    tokio::pin!(connection);

    let Some(mut stop) = stop else {
        let _ = connection.await;
        return;
    };
    tokio::select! {
        _ = connection.as_mut() => return,
        _ = stop.wait_for(|stopping| *stopping) => {}
    }
    // Shutting down: finish a response in progress, then close; an idle
    // connection closes now.
    connection.as_mut().graceful_shutdown();
    let _ = connection.await;
}

/// `503 unavailable` with `Retry-After: 1`; `reason` is
/// `inflight_limit` or `connection_limit`.
fn busy(message: &str, reason: &str, request_id: &str) -> Response {
    Response::error_with_id(
        ApiError::new(ErrorCode::Unavailable, message).detail("reason", reason),
        request_id,
    )
}

/// The request's id, decided on the async side so a response sent before
/// a handler thread runs echoes it too: the caller's `X-Request-Id`
/// (sanitized), or a fresh one.
fn request_id_of<B>(request: &hyper::Request<B>) -> String {
    request
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(crate::api_error::sanitize_request_id)
        .filter(|id| !id.is_empty())
        .unwrap_or_else(crate::api_error::new_request_id)
}

/// [`answer`], plus the headers every response carries (#350): a response
/// built here on the async side rather than by the handler (`dispatch` in
/// `main.rs` stamps its own), such as `/v1/healthz` or a 413, gets
/// `Kosha-Api-Version` and an `X-Request-Id`, the caller's (sanitized) when
/// it sent one.
async fn handle_request(
    request: hyper::Request<Incoming>,
    shared: &Shared,
    meta: &ConnectionMeta,
) -> Response {
    let request_id = request_id_of(&request);
    let response = answer(request, shared, meta, &request_id).await;
    stamp_api_headers(response, &request_id)
}

fn stamp_api_headers(mut response: Response, request_id: &str) -> Response {
    if response.header("kosha-api-version").is_none() {
        response = response.with_header("kosha-api-version", crate::api_error::API_VERSION);
    }
    if response.header("x-request-id").is_none() {
        response = response.with_header("x-request-id", request_id);
    }
    response
}

async fn answer(
    request: hyper::Request<Incoming>,
    shared: &Shared,
    meta: &ConnectionMeta,
    request_id: &str,
) -> Response {
    let config = &shared.config;
    let path = request.uri().path();
    // Liveness answers on the async side, without an in-flight slot, so a
    // pod whose handlers are all busy still reports alive. Like every
    // response it carries `X-Request-Id` and `Kosha-Api-Version`.
    if request.method() == hyper::Method::GET && (path == "/healthz" || path == "/v1/healthz") {
        return Response::json(200, r#"{"status":"ok"}"#)
            .with_header("x-request-id", request_id)
            .with_header("kosha-api-version", crate::api_error::API_VERSION);
    }
    if shared.client_auth && !meta.client_cert && path.starts_with("/internal/") {
        return Response::error_code_with_id(
            ErrorCode::PermissionDenied,
            "/internal/* requires a client certificate (KOSHA_TLS_CLIENT_CA_PATH)",
            request_id,
        );
    }

    // Reject an oversized body from its declared length, before reading
    // (or allocating) any of it.
    let declared = request
        .headers()
        .get(hyper::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if let Some(len) = declared.filter(|len| *len > config.max_body_bytes as u64) {
        return too_large(len, config.max_body_bytes, request_id);
    }

    let is_metrics =
        request.method() == hyper::Method::GET && (path == "/metrics" || path == "/v1/metrics");
    let ns_permit = if is_metrics {
        None
    } else {
        match shared.try_acquire_namespace_permit(
            request.method().as_str(),
            path,
            request.headers(),
        ) {
            Ok(permit) => permit,
            Err(()) => {
                return busy(
                    "namespace at request capacity (KOSHA_HTTP_MAX_INFLIGHT_PER_NAMESPACE)",
                    "namespace_inflight_limit",
                    request_id,
                );
            }
        }
    };

    let permit = if is_metrics {
        match Arc::clone(&shared.metrics_inflight).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                return busy("metrics at request capacity", "inflight_limit", request_id);
            }
        }
    } else {
        match Arc::clone(&shared.inflight).try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                return busy(
                    "server at request capacity (KOSHA_HTTP_MAX_INFLIGHT)",
                    "inflight_limit",
                    request_id,
                );
            }
        }
    };

    let (parts, body) = request.into_parts();
    let raw_body = match tokio::time::timeout(
        config.io_timeout,
        Limited::new(body, config.max_body_bytes).collect(),
    )
    .await
    {
        Ok(Ok(collected)) => collected.to_bytes(),
        Ok(Err(e)) if e.downcast_ref::<LengthLimitError>().is_some() => {
            return too_large(declared.unwrap_or(0), config.max_body_bytes, request_id);
        }
        Ok(Err(e)) => {
            return Response::error_code_with_id(
                ErrorCode::InvalidArgument,
                &format!("reading request body: {e}"),
                request_id,
            )
        }
        Err(_) => {
            return Response::error_code_with_id(
                ErrorCode::RequestTimeout,
                "request body not received in time (KOSHA_HTTP_IO_TIMEOUT_SECS)",
                request_id,
            )
        }
    };

    // Optional request body decompression (`Content-Encoding: zstd` or `gzip`,
    // Phase V.1). Bounded by `config.max_body_bytes` so a compressed payload
    // cannot expand past the server's body limit.
    let content_encoding = parts
        .headers
        .get(hyper::header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim().to_ascii_lowercase());
    let body = match content_encoding.as_deref() {
        None | Some("") | Some("identity") => raw_body.to_vec(),
        Some("zstd") => match decode_bounded_zstd(&raw_body, config.max_body_bytes) {
            Ok(decoded) => decoded,
            Err(DecodeBodyError::TooLarge) => {
                return too_large(
                    config.max_body_bytes as u64 + 1,
                    config.max_body_bytes,
                    request_id,
                );
            }
            Err(DecodeBodyError::Invalid(msg)) => {
                return Response::error_code_with_id(
                    ErrorCode::InvalidArgument,
                    &format!("invalid zstd request body: {msg}"),
                    request_id,
                );
            }
        },
        Some("gzip") => match decode_bounded_gzip(&raw_body, config.max_body_bytes) {
            Ok(decoded) => decoded,
            Err(DecodeBodyError::TooLarge) => {
                return too_large(
                    config.max_body_bytes as u64 + 1,
                    config.max_body_bytes,
                    request_id,
                );
            }
            Err(DecodeBodyError::Invalid(msg)) => {
                return Response::error_code_with_id(
                    ErrorCode::InvalidArgument,
                    &format!("invalid gzip request body: {msg}"),
                    request_id,
                );
            }
        },
        Some(other) => {
            return Response::error_code_with_id(
                ErrorCode::InvalidArgument,
                &format!("unsupported content-encoding {other:?}; supported: zstd, gzip, identity"),
                request_id,
            );
        }
    };

    let mut headers = HashMap::with_capacity(parts.headers.len());
    for (name, value) in &parts.headers {
        let key = name.as_str();
        let val = String::from_utf8_lossy(value.as_bytes()).trim().to_string();
        // RFC 9110 §5.3: multiple X-Forwarded-For header lines concatenate in
        // wire order with ", " so trusted-proxy parsing sees the full chain.
        if key == "x-forwarded-for" {
            headers
                .entry(key.to_string())
                .and_modify(|existing: &mut String| {
                    existing.push_str(", ");
                    existing.push_str(&val);
                })
                .or_insert(val);
        } else {
            headers.insert(key.to_string(), val);
        }
    }
    // Strip server-owned pseudo-headers so an external client can never spoof
    // peer IP, PrivateLink VPCE ID, or internal TLS client cert state.
    headers.remove(PEER_IP_HEADER);
    headers.remove(PROXY_PEER_IP_HEADER);
    headers.remove(VPCE_ID_HEADER);
    headers.remove(PRIVATE_INGRESS_HEADER);
    headers.remove(INTERNAL_CLIENT_CERT_HEADER);
    headers.insert(PEER_IP_HEADER.to_string(), meta.peer.to_string());
    headers.insert(PROXY_PEER_IP_HEADER.to_string(), meta.tcp_peer.to_string());
    if meta.via_proxy_v2 {
        headers.insert(PRIVATE_INGRESS_HEADER.to_string(), "1".to_string());
    }
    if let Some(vpce) = &meta.vpce_id {
        headers.insert(VPCE_ID_HEADER.to_string(), vpce.clone());
    }
    if meta.client_cert {
        headers.insert(INTERNAL_CLIENT_CERT_HEADER.to_string(), "1".to_string());
    }
    // The handler (`dispatch`) takes its id from this header, so a request
    // that came without one keeps the id chosen here.
    headers.insert("x-request-id".to_string(), request_id.to_string());
    let request = Request {
        method: parts.method.as_str().to_string(),
        target: parts.uri.path_and_query().map_or_else(
            || parts.uri.path().to_string(),
            |pq| pq.as_str().to_string(),
        ),
        headers,
        body,
    };
    let handler = Arc::clone(&shared.handler);
    let job = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let _ns_permit = ns_permit;
        handler(request)
    });
    match job.await {
        Ok(response) => response,
        Err(e) => {
            eprintln!("ERROR: request handler failed: {e} rid={request_id}");
            Response::error_code_with_id(ErrorCode::Internal, "internal error", request_id)
        }
    }
}

#[derive(Debug)]
enum DecodeBodyError {
    TooLarge,
    Invalid(String),
}

fn read_bounded(
    mut reader: impl std::io::Read,
    max_bytes: usize,
) -> Result<Vec<u8>, DecodeBodyError> {
    use std::io::Read;
    let mut out = Vec::new();
    let limit = max_bytes.saturating_add(1) as u64;
    reader
        .by_ref()
        .take(limit)
        .read_to_end(&mut out)
        .map_err(|e| DecodeBodyError::Invalid(e.to_string()))?;
    if out.len() > max_bytes {
        return Err(DecodeBodyError::TooLarge);
    }
    Ok(out)
}

fn decode_bounded_zstd(raw: &[u8], max_bytes: usize) -> Result<Vec<u8>, DecodeBodyError> {
    let decoder = zstd::stream::read::Decoder::new(raw)
        .map_err(|e| DecodeBodyError::Invalid(e.to_string()))?;
    read_bounded(decoder, max_bytes)
}

fn decode_bounded_gzip(raw: &[u8], max_bytes: usize) -> Result<Vec<u8>, DecodeBodyError> {
    let decoder = flate2::read::GzDecoder::new(raw);
    read_bounded(decoder, max_bytes)
}

fn too_large(len: u64, max: usize, request_id: &str) -> Response {
    let message = if len > 0 {
        format!("request body of {len} bytes exceeds the {max}-byte limit (KOSHA_MAX_BODY_BYTES)")
    } else {
        format!("request body exceeds the {max}-byte limit (KOSHA_MAX_BODY_BYTES)")
    };
    eprintln!("WARN: request failed: status=413 {message} rid={request_id}");
    Response::error_with_id(
        ApiError::new(ErrorCode::PayloadTooLarge, message).detail("scope", "pod"),
        request_id,
    )
}

// ─── Write-stall timeout ────────────────────────────────────────────────────

/// Fails a write that makes no progress for `timeout`: a client that stops
/// reading its response cannot hold the connection forever.
struct WriteTimeout<I> {
    inner: I,
    timeout: Duration,
    stalled: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<I> WriteTimeout<I> {
    fn new(inner: I, timeout: Duration) -> Self {
        Self {
            inner,
            timeout,
            stalled: None,
        }
    }

    /// Called when a write returned `Pending`: `Ready` once it has been
    /// pending for longer than the timeout.
    fn poll_stall(&mut self, cx: &mut Context<'_>) -> Poll<io::Error> {
        let timeout = self.timeout;
        let sleep = self
            .stalled
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
        ready!(sleep.as_mut().poll(cx));
        Poll::Ready(io::Error::new(
            io::ErrorKind::TimedOut,
            "client stopped reading the response (KOSHA_HTTP_IO_TIMEOUT_SECS)",
        ))
    }

    fn progressed<T>(
        &mut self,
        poll: Poll<io::Result<T>>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<T>> {
        match poll {
            Poll::Ready(result) => {
                self.stalled = None;
                Poll::Ready(result)
            }
            Poll::Pending => self.poll_stall(cx).map(Err),
        }
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for WriteTimeout<I> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for WriteTimeout<I> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_write(cx, buf);
        this.progressed(poll, cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_write_vectored(cx, bufs);
        this.progressed(poll, cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let poll = Pin::new(&mut this.inner).poll_flush(cx);
        this.progressed(poll, cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

// ─── Test support ───────────────────────────────────────────────────────────

/// Read one HTTP/1.1 response off a blocking stream, framed by its
/// `content-length` (the server keeps the connection open afterwards).
/// Returns the head (status line and headers, `\r\n`-separated) and body.
#[cfg(test)]
pub(crate) fn read_response(stream: &mut impl std::io::Read) -> io::Result<(String, Vec<u8>)> {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read(&mut byte)? == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "connection closed mid-head: {:?}",
                    String::from_utf8_lossy(&head)
                ),
            ));
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head[..head.len() - 4]).into_owned();
    let len = head
        .split("\r\n")
        .skip(1)
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    Ok((head, body))
}

/// [`read_response`] reassembled into one string, the shape the older
/// socket tests in `main.rs` parse.
#[cfg(test)]
pub(crate) fn read_response_string(stream: &mut impl std::io::Read) -> io::Result<String> {
    let (head, body) = read_response(stream)?;
    Ok(format!("{head}\r\n\r\n{}", String::from_utf8_lossy(&body)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    fn test_config() -> Config {
        let mut config = Config::new(Duration::from_secs(10), 1 << 20);
        config.shutdown_grace = Duration::from_secs(5);
        config
    }

    struct TestServer {
        addr: SocketAddr,
        stop: Option<tokio::sync::oneshot::Sender<()>>,
        thread: Option<std::thread::JoinHandle<io::Result<()>>>,
    }

    impl TestServer {
        fn start(config: Config, handler: Handler) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            let thread = std::thread::spawn(move || {
                run(listener, config, handler, async move {
                    let _ = rx.await;
                })
            });
            Self {
                addr,
                stop: Some(tx),
                thread: Some(thread),
            }
        }

        /// Trigger shutdown and wait for `run` to return.
        fn shutdown(&mut self) -> io::Result<()> {
            if let Some(stop) = self.stop.take() {
                let _ = stop.send(());
            }
            self.thread.take().unwrap().join().unwrap()
        }
    }

    impl Drop for TestServer {
        fn drop(&mut self) {
            if let Some(stop) = self.stop.take() {
                let _ = stop.send(());
            }
        }
    }

    fn echo_handler() -> Handler {
        Arc::new(|req: Request| {
            Response::json(
                200,
                serde_json::json!({
                    "method": req.method,
                    "target": req.target,
                    "body": String::from_utf8_lossy(&req.body),
                })
                .to_string(),
            )
        })
    }

    fn connect(addr: SocketAddr) -> TcpStream {
        let s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        s
    }

    fn status(head: &str) -> u16 {
        head.get(9..12).and_then(|c| c.parse().ok()).unwrap_or(0)
    }

    #[test]
    fn from_raw_drops_framing_headers_and_keeps_the_rest() {
        let mut r = Response::from_raw(
            "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 2\r\ncontent-type: application/json\r\n\
             retry-after: 7\r\nconnection: close\r\n\r\n{}"
                .to_string(),
        );
        assert_eq!(r.status(), 503);
        assert_eq!(r.header("retry-after"), Some("7"));
        assert_eq!(r.header("content-type"), Some("application/json"));
        assert_eq!(r.header("connection"), None);
        assert_eq!(r.header("content-length"), None);
        assert_eq!(r.body_bytes(), b"{}");
    }

    /// `/v1/healthz` is answered before the handler runs, and still carries
    /// `X-Request-Id` and `Kosha-Api-Version` like every other response.
    #[test]
    fn async_side_responses_carry_request_id_and_api_version() {
        let _server = TestServer::start(test_config(), echo_handler());
        for (path, sent) in [("/v1/healthz", None), ("/healthz", Some("trace-7"))] {
            let mut s = connect(_server.addr);
            let extra = sent.map_or(String::new(), |id| format!("x-request-id: {id}\r\n"));
            write!(s, "GET {path} HTTP/1.1\r\nhost: x\r\n{extra}\r\n").unwrap();
            let (head, _) = read_response(&mut s).unwrap();
            let lower = head.to_ascii_lowercase();
            assert_eq!(status(&head), 200, "{head}");
            let version = format!("kosha-api-version: {}", crate::api_error::API_VERSION);
            assert!(lower.contains(&version), "{head}");
            let rid = lower
                .lines()
                .find_map(|l| l.strip_prefix("x-request-id: "))
                .unwrap_or_else(|| panic!("no x-request-id: {head}"))
                .trim()
                .to_string();
            match sent {
                Some(id) => assert_eq!(rid, id),
                None => assert_eq!(rid.len(), 16, "{head}"),
            }
        }
    }

    #[test]
    fn several_requests_share_one_keep_alive_connection() {
        let _server = TestServer::start(test_config(), echo_handler());
        let mut s = connect(_server.addr);
        for i in 0..5 {
            let body = format!("payload-{i}");
            write!(
                s,
                "POST /echo/{i}?q=1 HTTP/1.1\r\nhost: x\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
            let (head, resp) = read_response(&mut s).unwrap();
            assert_eq!(status(&head), 200, "{head}");
            assert!(
                !head.to_ascii_lowercase().contains("connection: close"),
                "{head}"
            );
            let v: serde_json::Value = serde_json::from_slice(&resp).unwrap();
            assert_eq!(v["target"], format!("/echo/{i}?q=1"));
            assert_eq!(v["body"], body);
        }
    }

    #[test]
    fn chunked_request_bodies_are_decoded() {
        let _server = TestServer::start(test_config(), echo_handler());
        let mut s = connect(_server.addr);
        s.write_all(
            b"POST /x HTTP/1.1\r\nhost: x\r\ntransfer-encoding: chunked\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n",
        )
        .unwrap();
        let (head, resp) = read_response(&mut s).unwrap();
        assert_eq!(status(&head), 200, "{head}");
        let v: serde_json::Value = serde_json::from_slice(&resp).unwrap();
        assert_eq!(v["body"], "abcde");
    }

    #[test]
    fn oversized_bodies_get_413_declared_or_chunked() {
        let mut config = test_config();
        config.max_body_bytes = 8;
        let _server = TestServer::start(config, echo_handler());

        let mut s = connect(_server.addr);
        s.write_all(b"POST /x HTTP/1.1\r\nhost: x\r\ncontent-length: 100\r\n\r\n")
            .unwrap();
        let (head, body) = read_response(&mut s).unwrap();
        assert_eq!(status(&head), 413, "{head}");
        assert!(String::from_utf8_lossy(&body).contains("KOSHA_MAX_BODY_BYTES"));

        let mut s = connect(_server.addr);
        s.write_all(
            b"POST /x HTTP/1.1\r\nhost: x\r\ntransfer-encoding: chunked\r\n\r\n10\r\n0123456789abcdef\r\n0\r\n\r\n",
        )
        .unwrap();
        let (head, _) = read_response(&mut s).unwrap();
        assert_eq!(status(&head), 413, "{head}");
    }

    fn head_value<'a>(head: &'a str, name: &str) -> Option<&'a str> {
        head.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.trim()
                .eq_ignore_ascii_case(name)
                .then_some(value.trim())
        })
    }

    /// Responses sent on the async side, before a handler thread runs
    /// (liveness, the body cap), still carry `Kosha-Api-Version` and echo
    /// the caller's `X-Request-Id` in the header and the error body; a
    /// request without one gets a generated id the handler sees too.
    #[test]
    fn responses_before_the_handler_carry_request_id_and_api_version() {
        let mut config = test_config();
        config.max_body_bytes = 8;
        let handler: Handler = Arc::new(|req: Request| {
            Response::json(
                200,
                serde_json::json!({"rid": req.headers.get("x-request-id")}).to_string(),
            )
        });
        let server = TestServer::start(config, handler);

        for path in ["/healthz", "/v1/healthz"] {
            let mut s = connect(server.addr);
            write!(
                s,
                "GET {path} HTTP/1.1\r\nhost: x\r\nx-request-id: probe-7\r\n\r\n"
            )
            .unwrap();
            let (head, _) = read_response(&mut s).unwrap();
            assert_eq!(status(&head), 200, "{head}");
            assert_eq!(head_value(&head, "x-request-id"), Some("probe-7"), "{head}");
            assert_eq!(
                head_value(&head, "kosha-api-version"),
                Some(crate::api_error::API_VERSION),
                "{head}"
            );
        }

        let mut s = connect(server.addr);
        s.write_all(
            b"POST /x HTTP/1.1\r\nhost: x\r\nx-request-id: big-1\r\ncontent-length: 100\r\n\r\n",
        )
        .unwrap();
        let (head, body) = read_response(&mut s).unwrap();
        assert_eq!(status(&head), 413, "{head}");
        assert_eq!(head_value(&head, "x-request-id"), Some("big-1"), "{head}");
        assert!(head_value(&head, "kosha-api-version").is_some(), "{head}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["request_id"], "big-1");
        assert_eq!(body["code"], "payload_too_large");

        // No id from the caller: the handler is given the generated one.
        let mut s = connect(server.addr);
        s.write_all(b"GET /x HTTP/1.1\r\nhost: x\r\n\r\n").unwrap();
        let (head, body) = read_response(&mut s).unwrap();
        assert_eq!(status(&head), 200, "{head}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["rid"].as_str().map(str::len), Some(16), "{body}");
    }

    #[test]
    fn stalled_clients_do_not_block_other_requests() {
        let _server = TestServer::start(test_config(), echo_handler());

        // One client connects and sends nothing; another sends half a
        // request head and stalls.
        let _silent = TcpStream::connect(_server.addr).unwrap();
        let mut partial = TcpStream::connect(_server.addr).unwrap();
        partial.write_all(b"GET /slow HTTP/1.1\r\nhost:").unwrap();
        std::thread::sleep(Duration::from_millis(100));

        for path in ["/healthz", "/v1/namespaces"] {
            let mut s = connect(_server.addr);
            write!(s, "GET {path} HTTP/1.1\r\nhost: x\r\n\r\n").unwrap();
            let (head, _) = read_response(&mut s).unwrap();
            assert_eq!(status(&head), 200, "{path}: {head}");
        }
    }

    #[test]
    fn header_timeout_closes_a_connection_that_never_finishes_its_head() {
        let mut config = test_config();
        config.header_timeout = Duration::from_millis(300);
        let _server = TestServer::start(config, echo_handler());
        let mut s = connect(_server.addr);
        s.write_all(b"GET /x HTTP/1.1\r\nhost:").unwrap();
        let started = Instant::now();
        let mut buf = Vec::new();
        // hyper answers 408 or just closes; either way the read ends.
        let _ = s.read_to_end(&mut buf);
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn idle_keep_alive_connections_are_closed() {
        let mut config = test_config();
        config.header_timeout = Duration::from_millis(300);
        let _server = TestServer::start(config, echo_handler());
        let mut s = connect(_server.addr);
        s.write_all(b"GET /x HTTP/1.1\r\nhost: x\r\n\r\n").unwrap();
        let (head, _) = read_response(&mut s).unwrap();
        assert_eq!(status(&head), 200);
        let started = Instant::now();
        let mut rest = Vec::new();
        assert_eq!(s.read_to_end(&mut rest).unwrap(), 0);
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    /// None of the timeouts bound handler time: a cold search that takes
    /// many times `KOSHA_HTTP_IO_TIMEOUT_SECS` and the idle timeout still
    /// delivers its response (the BM25 benchmark's bug #3).
    #[test]
    fn slow_handler_outlives_every_timeout() {
        let mut config = test_config();
        config.io_timeout = Duration::from_millis(200);
        config.header_timeout = Duration::from_millis(200);
        let handler: Handler = Arc::new(|_req: Request| {
            std::thread::sleep(Duration::from_millis(1000));
            Response::json(200, "{}")
        });
        let _server = TestServer::start(config, handler);
        let mut s = connect(_server.addr);
        s.write_all(b"GET /cold-search HTTP/1.1\r\nhost: x\r\n\r\n")
            .unwrap();
        let (head, _) = read_response(&mut s).unwrap();
        assert_eq!(status(&head), 200, "{head}");
    }

    /// Thread count of this process, where the OS exposes it cheaply.
    fn process_threads() -> Option<usize> {
        std::fs::read_dir("/proc/self/task")
            .ok()
            .map(|entries| entries.count())
    }

    #[test]
    fn connection_flood_gets_503s_not_threads() {
        // Linux CI allows plenty of descriptors; a developer's macOS shell
        // often only 256.
        let clients = if cfg!(target_os = "linux") { 1000 } else { 120 };
        let running = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let handler: Handler = {
            let (running, peak) = (Arc::clone(&running), Arc::clone(&peak));
            Arc::new(move |_req: Request| {
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(300));
                running.fetch_sub(1, Ordering::SeqCst);
                Response::json(200, "{}")
            })
        };
        let mut config = test_config();
        config.max_connections = 32;
        config.max_inflight = 8;
        let _server = TestServer::start(config, handler);
        std::thread::sleep(Duration::from_millis(50));
        let before = process_threads();

        let mut streams: Vec<TcpStream> = (0..clients)
            .map(|_| {
                let mut s = connect(_server.addr);
                s.write_all(b"GET /work HTTP/1.1\r\nhost: x\r\n\r\n")
                    .unwrap();
                s
            })
            .collect();
        std::thread::sleep(Duration::from_millis(100));
        let during = process_threads();

        let (mut ok, mut busy) = (0, 0);
        for s in &mut streams {
            let (head, _) = read_response(s).unwrap();
            match status(&head) {
                200 => ok += 1,
                503 => {
                    assert!(head.contains("retry-after: 1"), "{head}");
                    busy += 1;
                }
                other => panic!("unexpected status {other}: {head}"),
            }
        }
        assert_eq!(ok + busy, clients);
        assert!(ok >= 1, "some requests must be served");
        assert!(busy >= clients - 64, "ok={ok} busy={busy}");
        assert!(peak.load(Ordering::SeqCst) <= 8, "in-flight cap exceeded");
        if let (Some(before), Some(during)) = (before, during) {
            // The old server held one thread per connection here. Other
            // tests run in parallel in this process, hence the slack.
            assert!(
                during < before + 200,
                "threads grew from {before} to {during} for {clients} connections"
            );
        }
    }

    #[test]
    fn streams_a_large_file_body_in_chunks() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-http-file-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("blob.bin");
        let data: Vec<u8> = (0..(3 * FILE_CHUNK_BYTES + 123))
            .map(|i| (i * 31 % 251) as u8)
            .collect();
        std::fs::write(&path, &data).unwrap();
        let handler: Handler = {
            let path = path.clone();
            Arc::new(move |_req: Request| {
                let file = std::fs::File::open(&path).unwrap();
                let len = file.metadata().unwrap().len();
                Response::file(file, len, "application/octet-stream")
            })
        };
        let _server = TestServer::start(test_config(), handler);
        let mut s = connect(_server.addr);
        for _ in 0..2 {
            s.write_all(b"GET /blob HTTP/1.1\r\nhost: x\r\n\r\n")
                .unwrap();
            let (head, body) = read_response(&mut s).unwrap();
            assert_eq!(status(&head), 200, "{head}");
            assert!(head.contains("application/octet-stream"), "{head}");
            assert_eq!(body, data);
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn shutdown_drains_in_flight_requests_and_stops_accepting() {
        let handler: Handler = Arc::new(|_req: Request| {
            std::thread::sleep(Duration::from_millis(500));
            Response::json(200, r#"{"done":true}"#)
        });
        let mut server = TestServer::start(test_config(), handler);
        let addr = server.addr;
        let client = std::thread::spawn(move || {
            let mut s = connect(addr);
            s.write_all(b"GET /slow HTTP/1.1\r\nhost: x\r\n\r\n")
                .unwrap();
            read_response(&mut s).unwrap()
        });
        std::thread::sleep(Duration::from_millis(150));
        let started = Instant::now();
        server.shutdown().unwrap();
        assert!(started.elapsed() < Duration::from_secs(4));
        let (head, body) = client.join().unwrap();
        assert_eq!(status(&head), 200, "{head}");
        assert_eq!(body, br#"{"done":true}"#);
        assert!(TcpStream::connect(addr).is_err(), "listener must be closed");
    }

    #[test]
    fn serves_https_with_a_configured_certificate() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-http-tls-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert_pem = generated.cert.pem();
        std::fs::write(dir.join("cert.pem"), &cert_pem).unwrap();
        std::fs::write(dir.join("key.pem"), generated.signing_key.serialize_pem()).unwrap();

        let mut config = test_config();
        config.tls = Some((dir.join("cert.pem"), dir.join("key.pem")));
        let _server = TestServer::start(config, echo_handler());

        let mut roots = rustls::RootCertStore::empty();
        roots.add(generated.cert.der().clone()).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let client_config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connection =
            rustls::ClientConnection::new(Arc::new(client_config), "localhost".try_into().unwrap())
                .unwrap();
        let mut tls = rustls::StreamOwned::new(connection, connect(_server.addr));
        for path in ["/healthz", "/v1/thing"] {
            write!(tls, "GET {path} HTTP/1.1\r\nhost: localhost\r\n\r\n").unwrap();
            let (head, body) = read_response(&mut tls).unwrap();
            assert_eq!(status(&head), 200, "{head}");
            if path != "/healthz" {
                let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(v["target"], path);
            }
        }

        // Plain HTTP against the TLS port gets no HTTP response.
        let mut plain = connect(_server.addr);
        plain
            .write_all(b"GET /healthz HTTP/1.1\r\nhost: x\r\n\r\n")
            .unwrap();
        let mut out = Vec::new();
        let _ = plain.read_to_end(&mut out);
        assert!(!out.starts_with(b"HTTP/1.1 200"));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// #343: with `KOSHA_TLS_CLIENT_CA_PATH`, `/internal/*` needs a client
    /// certificate from that CA; public routes do not; a certificate from
    /// another CA fails the handshake.
    #[test]
    fn mtls_server_rejects_internal_requests_without_a_client_certificate() {
        use crate::internal_tls::{test_pki, InternalTls};

        let pki = test_pki::generate("mtls-server");
        let mut config = test_config();
        config.tls = Some((pki.server_cert.clone(), pki.server_key.clone()));
        config.client_ca = Some(pki.ca.clone());
        let server = TestServer::start(config, echo_handler());

        let client = |cert: Option<(&std::path::Path, &std::path::Path)>, ca: &std::path::Path| {
            let ca = ca.to_str().unwrap().to_string();
            let (cert, key) = cert
                .map(|(c, k)| {
                    (
                        Some(c.to_str().unwrap().to_string()),
                        Some(k.to_str().unwrap().to_string()),
                    )
                })
                .unwrap_or((None, None));
            InternalTls::from_lookup(|name| match name {
                "KOSHA_INTERNAL_TLS" => Some("on".into()),
                "KOSHA_INTERNAL_TLS_CA_PATH" => Some(ca.clone()),
                "KOSHA_INTERNAL_TLS_CLIENT_CERT_PATH" => cert.clone(),
                "KOSHA_INTERNAL_TLS_CLIENT_KEY_PATH" => key.clone(),
                _ => None,
            })
            .unwrap()
            .client_builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap()
        };
        let url = |path: &str| format!("https://localhost:{}{path}", server.addr.port());
        let status = |client: &reqwest::blocking::Client, path: &str| {
            client.get(url(path)).send().map(|r| r.status().as_u16())
        };

        let anonymous = client(None, &pki.ca);
        assert_eq!(status(&anonymous, "/internal/segment/a/b").unwrap(), 403);
        assert_eq!(status(&anonymous, "/v1/thing").unwrap(), 200);
        assert_eq!(status(&anonymous, "/healthz").unwrap(), 200);

        let peer = client(Some((&pki.client_cert, &pki.client_key)), &pki.ca);
        assert_eq!(status(&peer, "/internal/segment/a/b").unwrap(), 200);

        // A client certificate from an unrelated CA is refused outright.
        let other = test_pki::generate("mtls-other");
        let stranger = client(Some((&other.client_cert, &other.client_key)), &pki.ca);
        assert!(status(&stranger, "/internal/segment/a/b").is_err());
        // And a client that does not trust the server's CA never connects.
        let untrusting = client(None, &other.ca);
        assert!(status(&untrusting, "/v1/thing").is_err());
    }

    #[test]
    fn decode_bounded_zstd_and_gzip_enforce_body_limit() {
        use std::io::Write;

        let payload = br#"{"documents":[{"id":"d1","fields":[{"name":"body","field_type":"Text","value":"hello compressed kosha"}]}]}"#;

        let zstd_bytes = zstd::bulk::compress(payload, 1).unwrap();
        let decoded = decode_bounded_zstd(&zstd_bytes, payload.len()).unwrap();
        assert_eq!(decoded, payload);
        assert!(matches!(
            decode_bounded_zstd(&zstd_bytes, payload.len() - 1),
            Err(DecodeBodyError::TooLarge)
        ));

        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(payload).unwrap();
        let gzip_bytes = gz.finish().unwrap();
        let decoded_gz = decode_bounded_gzip(&gzip_bytes, payload.len()).unwrap();
        assert_eq!(decoded_gz, payload);
        assert!(matches!(
            decode_bounded_gzip(&gzip_bytes, payload.len() - 1),
            Err(DecodeBodyError::TooLarge)
        ));
    }

    #[test]
    fn repeated_x_forwarded_for_headers_concatenate_and_peer_ip_cannot_be_spoofed() {
        use std::io::{Read, Write};

        let server = TestServer::start(
            test_config(),
            Arc::new(|req: Request| {
                let body = serde_json::json!({
                    "xff": req.headers.get("x-forwarded-for"),
                    "peer": req.headers.get(PEER_IP_HEADER),
                })
                .to_string();
                Response::json(200, body)
            }),
        );
        let mut raw = std::net::TcpStream::connect(server.addr).unwrap();
        write!(
            raw,
            "GET /v1/echo HTTP/1.1\r\n\
             Host: localhost\r\n\
             X-Forwarded-For: 203.0.113.9\r\n\
             X-Forwarded-For: 10.0.0.5\r\n\
             {PEER_IP_HEADER}: 198.51.100.99\r\n\
             Connection: close\r\n\r\n"
        )
        .unwrap();
        let mut resp = String::new();
        raw.read_to_string(&mut resp).unwrap();
        let (_, body) = resp.split_once("\r\n\r\n").unwrap();
        let v: serde_json::Value = serde_json::from_slice(body.as_bytes()).unwrap();
        assert_eq!(v["xff"], "203.0.113.9, 10.0.0.5");
        assert_eq!(v["peer"], "127.0.0.1");
    }

    #[test]
    fn inflight_namespace_key_parses_namespace_routes() {
        assert_eq!(
            inflight_namespace_key("/v1/namespaces/acme/documents"),
            Some("acme")
        );
        assert_eq!(
            inflight_namespace_key("/v1/namespaces/default%2Fprod-m-123/search"),
            Some("default%2Fprod-m-123")
        );
        assert_eq!(inflight_namespace_key("/v1/namespaces"), None);
        assert_eq!(inflight_namespace_key("/v1/namespaces/"), None);
        assert_eq!(inflight_namespace_key("/v1/namespaces/acme/"), None);
        assert_eq!(inflight_namespace_key("/metrics"), None);
        assert_eq!(inflight_namespace_key("/healthz"), None);
        assert_eq!(inflight_namespace_key("/internal/segment/a/b"), None);
        assert_eq!(inflight_namespace_key("/v1/admin/gc"), None);
    }

    #[test]
    fn metrics_is_exempt_from_global_inflight_limit() {
        let mut config = test_config();
        config.max_inflight = 1;
        let entered = Arc::new(std::sync::Barrier::new(2));
        let release = Arc::new(std::sync::Barrier::new(2));
        let entered_h = Arc::clone(&entered);
        let release_h = Arc::clone(&release);
        let handler: Handler = Arc::new(move |req: Request| {
            if req.target == "/v1/slow" {
                entered_h.wait();
                release_h.wait();
            }
            Response::json(200, format!(r#"{{"target":"{}"}}"#, req.target))
        });
        let server = TestServer::start(config, handler);

        let addr = server.addr;
        let slow = std::thread::spawn(move || {
            let mut s = connect(addr);
            s.write_all(b"GET /v1/slow HTTP/1.1\r\nhost: x\r\n\r\n")
                .unwrap();
            let (head, _) = read_response(&mut s).unwrap();
            assert_eq!(status(&head), 200, "{head}");
        });
        entered.wait();

        // Main handler slots are full: another normal request gets 503.
        let mut blocked = connect(server.addr);
        blocked
            .write_all(b"GET /v1/other HTTP/1.1\r\nhost: x\r\n\r\n")
            .unwrap();
        let (head, body) = read_response(&mut blocked).unwrap();
        assert_eq!(status(&head), 503, "{head}");
        assert!(
            String::from_utf8_lossy(&body).contains("KOSHA_HTTP_MAX_INFLIGHT"),
            "{}",
            String::from_utf8_lossy(&body)
        );

        // `/metrics` stays reachable via its dedicated semaphore.
        let mut metrics = connect(server.addr);
        metrics
            .write_all(b"GET /metrics HTTP/1.1\r\nhost: x\r\n\r\n")
            .unwrap();
        let (m_head, _) = read_response(&mut metrics).unwrap();
        assert_eq!(status(&m_head), 200, "{m_head}");

        release.wait();
        slow.join().unwrap();
    }

    #[test]
    fn per_namespace_inflight_limit_isolates_slow_namespace() {
        let mut config = test_config();
        config.max_inflight = 4;
        config.max_inflight_per_namespace = Some(1);
        let entered = Arc::new(std::sync::Barrier::new(2));
        let release = Arc::new(std::sync::Barrier::new(2));
        let entered_h = Arc::clone(&entered);
        let release_h = Arc::clone(&release);
        let handler: Handler = Arc::new(move |req: Request| {
            if req.target == "/v1/namespaces/slow-ns/documents" {
                entered_h.wait();
                release_h.wait();
            }
            Response::json(200, format!(r#"{{"target":"{}"}}"#, req.target))
        });
        let server = TestServer::start(config, handler);

        let addr = server.addr;
        let slow = std::thread::spawn(move || {
            let mut s = connect(addr);
            s.write_all(
                b"POST /v1/namespaces/slow-ns/documents HTTP/1.1\r\nhost: x\r\ncontent-length: 2\r\n\r\n{}",
            )
            .unwrap();
            let (head, _) = read_response(&mut s).unwrap();
            assert_eq!(status(&head), 200, "{head}");
        });
        entered.wait();

        // A second concurrent request to `slow-ns` hits the per-namespace cap.
        let mut same_ns = connect(server.addr);
        same_ns
            .write_all(
                b"POST /v1/namespaces/slow-ns/documents HTTP/1.1\r\nhost: x\r\ncontent-length: 2\r\n\r\n{}",
            )
            .unwrap();
        let (head, body) = read_response(&mut same_ns).unwrap();
        assert_eq!(status(&head), 503, "{head}");
        let body_str = String::from_utf8_lossy(&body);
        assert!(
            body_str.contains("namespace_inflight_limit"),
            "expected namespace_inflight_limit detail, got: {body_str}"
        );

        // An unrelated namespace still succeeds with global capacity untouched.
        let mut healthy = connect(server.addr);
        healthy
            .write_all(
                b"POST /v1/namespaces/healthy-ns/documents HTTP/1.1\r\nhost: x\r\ncontent-length: 2\r\n\r\n{}",
            )
            .unwrap();
        let (ok_head, _) = read_response(&mut healthy).unwrap();
        assert_eq!(status(&ok_head), 200, "{ok_head}");

        release.wait();
        slow.join().unwrap();

        // After the slow request completes, `slow-ns` accepts requests again.
        let mut after = connect(server.addr);
        after
            .write_all(b"GET /v1/namespaces/slow-ns/stats HTTP/1.1\r\nhost: x\r\n\r\n")
            .unwrap();
        let (after_head, _) = read_response(&mut after).unwrap();
        assert_eq!(status(&after_head), 200, "{after_head}");
    }
    /// Two tenants each with a namespace called `docs`: tenant A filling its
    /// `docs` cap must not refuse tenant B's `docs` (#1015 keyed the cap by
    /// the bare name, so it did), while A itself stays capped.
    #[test]
    fn per_namespace_inflight_limit_is_per_tenant() {
        let mut config = test_config();
        config.max_inflight = 4;
        config.max_inflight_per_namespace = Some(1);
        // Stands in for `main.rs`'s credential lookup: key `sk-<t>` is tenant `<t>`.
        config.namespace_tenant = Some(NamespaceTenant(Arc::new(
            |_method: &str, path: &str, headers: &dyn Fn() -> HashMap<String, String>| {
                let ns = inflight_namespace_key(path)?;
                let tenant = headers()
                    .get("authorization")?
                    .strip_prefix("Bearer sk-")?
                    .to_string();
                Some(format!("{tenant}/{ns}"))
            },
        )));
        let entered = Arc::new(std::sync::Barrier::new(2));
        let release = Arc::new(std::sync::Barrier::new(2));
        let entered_h = Arc::clone(&entered);
        let release_h = Arc::clone(&release);
        let handler: Handler = Arc::new(move |req: Request| {
            if req.headers.get("authorization").map(String::as_str) == Some("Bearer sk-a") {
                entered_h.wait();
                release_h.wait();
            }
            Response::json(200, "{}")
        });
        let server = TestServer::start(config, handler);
        let request = |key: &str| {
            format!(
                "POST /v1/namespaces/docs/documents HTTP/1.1\r\nhost: x\r\n\
                 authorization: Bearer {key}\r\ncontent-length: 2\r\n\r\n{{}}"
            )
        };

        let addr = server.addr;
        let first_a = request("sk-a");
        let slow = std::thread::spawn(move || {
            let mut s = connect(addr);
            s.write_all(first_a.as_bytes()).unwrap();
            let (head, _) = read_response(&mut s).unwrap();
            assert_eq!(status(&head), 200, "{head}");
        });
        entered.wait();

        // Tenant A's second request to its `docs` is over A's cap.
        let mut again_a = connect(server.addr);
        again_a.write_all(request("sk-a").as_bytes()).unwrap();
        let (head, body) = read_response(&mut again_a).unwrap();
        assert_eq!(status(&head), 503, "{head}");
        assert!(
            String::from_utf8_lossy(&body).contains("namespace_inflight_limit"),
            "{}",
            String::from_utf8_lossy(&body)
        );

        // Tenant B's `docs` is a different namespace with its own cap.
        let mut b = connect(server.addr);
        b.write_all(request("sk-b").as_bytes()).unwrap();
        let (head, _) = read_response(&mut b).unwrap();
        assert_eq!(
            status(&head),
            200,
            "tenant B refused by tenant A's load: {head}"
        );

        // A credential that maps to no tenant takes no per-namespace slot
        // (the handler answers it).
        let mut anon = connect(server.addr);
        anon.write_all(
            b"POST /v1/namespaces/docs/documents HTTP/1.1\r\nhost: x\r\ncontent-length: 2\r\n\r\n{}",
        )
        .unwrap();
        let (head, _) = read_response(&mut anon).unwrap();
        assert_eq!(status(&head), 200, "{head}");

        release.wait();
        slow.join().unwrap();
    }
}
