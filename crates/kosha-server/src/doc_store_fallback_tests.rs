//! End-to-end tests for the `doc_store.offsets` fallback (#179, #184),
//! against a minimal in-process S3 endpoint.
//!
//! Each test builds real segments with the indexer, uploads them to the
//! fake bucket, then runs a cold search on a second, empty query node whose
//! only source of segment files is that bucket. The bucket is then edited
//! into the broken shapes staging reported: a sidecar missing from S3, a
//! sidecar that disagrees with the footer, a manifest footer with a stale
//! doc count, and a legacy `footer.json` with no `format_version`.

use super::*;
use kosha_core::{Document, DocumentId, Field};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;

const BUCKET: &str = "kosha-test";
pub(super) const NS: &str = "offsets-fallback";

/// Path-style S3 that serves GetObject / HeadObject from a directory, 404s
/// (`NoSuchKey`) anything absent, and records every key it was asked for.
/// ListObjectsV2 returns the matching keys in pages of at most 1,000, like S3
/// (`continuation-token` is the index of the next key). PutObject stores
/// the body (plain or `aws-chunked`) and records the key; a key matching
/// [`FakeS3::hold_puts`] waits until it is cleared. ListObjectVersions
/// (one `null` version per object), ListMultipartUploads (always empty) and
/// DeleteObjects serve prefix erasure. A request matching a
/// [`FakeS3::fail`] fault gets the fault instead. Nothing else is
/// implemented.
/// Recorded GET requests as `(key, optional Range header)`.
type GetRequests = Arc<Mutex<Vec<(String, Option<String>)>>>;

pub(super) struct FakeS3 {
    endpoint: String,
    /// `{root}/{key}` is the object `key`.
    pub(super) root: PathBuf,
    /// Every key fetched with GET, in order.
    pub(super) gets: Arc<Mutex<Vec<String>>>,
    /// Every GET as `(key, optional Range header)`, in order.
    pub(super) get_requests: GetRequests,
    /// Every key stored with PUT, in completion order.
    pub(super) puts: Arc<Mutex<Vec<String>>>,
    /// PUTs of keys containing this wait while it is set.
    hold: Arc<(Mutex<Option<String>>, std::sync::Condvar)>,
    /// GETs of a key ending with one of these suffixes answer only after
    /// the paired delay: a large object's download time.
    pub(super) slow: Arc<Mutex<Vec<(String, std::time::Duration)>>>,
    /// Every request waits this long before it is answered: an object
    /// store's round trip.
    pub(super) latency: Arc<Mutex<std::time::Duration>>,
    /// Requests answered, of every kind.
    pub(super) requests: Arc<std::sync::atomic::AtomicUsize>,
    /// TCP connections accepted.
    pub(super) connections: Arc<std::sync::atomic::AtomicUsize>,
    faults: Faults,
}

/// What a faulted request gets instead of being served.
#[derive(Debug, Clone, Copy)]
pub(super) enum Fault {
    /// An S3 error answer: status line and `<Code>`.
    Status(&'static str, &'static str),
    /// The connection is closed without an answer.
    Reset,
    /// A PUT that stores the object and then answers with an S3 error:
    /// a put that landed although its answer says otherwise.
    StoredThen(&'static str, &'static str),
    /// A GET answered with `200`, a 1 MiB `content-length` and 16 bytes
    /// of body, then nothing for a minute: a body that stalled.
    StallBody,
}

/// `(method, key substring, fault, answers left)`.
type Faults = Arc<Mutex<Vec<(&'static str, String, Fault, usize)>>>;

/// The fault a request of `method` for `key` gets, if any, counting it.
fn take_fault(faults: &Faults, method: &str, key: &str) -> Option<Fault> {
    let mut faults = faults.lock().unwrap();
    let rule = faults
        .iter_mut()
        .find(|(m, part, _, left)| *m == method && key.contains(part.as_str()) && *left > 0)?;
    rule.3 -= 1;
    Some(rule.2)
}

/// How the fake answers, shared by every connection.
#[derive(Clone)]
struct Serve {
    root: PathBuf,
    gets: Arc<Mutex<Vec<String>>>,
    get_requests: GetRequests,
    puts: Arc<Mutex<Vec<String>>>,
    hold: Arc<(Mutex<Option<String>>, std::sync::Condvar)>,
    slow: Arc<Mutex<Vec<(String, std::time::Duration)>>>,
    latency: Arc<Mutex<std::time::Duration>>,
    requests: Arc<std::sync::atomic::AtomicUsize>,
    faults: Faults,
    keep_alive: bool,
}

impl FakeS3 {
    pub(super) fn start(root: PathBuf) -> Self {
        Self::start_with(root, false)
    }

    /// [`Self::start`], answering any number of requests per connection
    /// when `keep_alive` (one per connection otherwise, `connection:
    /// close`), so a test can count the connections a client opens.
    pub(super) fn start_with(root: PathBuf, keep_alive: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let serve = Serve {
            root: root.clone(),
            gets: Arc::default(),
            get_requests: Arc::default(),
            puts: Arc::default(),
            hold: Arc::default(),
            slow: Arc::default(),
            latency: Arc::default(),
            requests: Arc::default(),
            faults: Arc::default(),
            keep_alive,
        };
        let connections: Arc<std::sync::atomic::AtomicUsize> = Arc::default();
        let accepted = Arc::clone(&connections);
        let server = serve.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let serve = server.clone();
                std::thread::spawn(move || {
                    let _ = serve_connection(stream, &serve);
                });
            }
        });
        Self {
            endpoint,
            root,
            gets: serve.gets,
            get_requests: serve.get_requests,
            puts: serve.puts,
            hold: serve.hold,
            slow: serve.slow,
            latency: serve.latency,
            requests: serve.requests,
            connections,
            faults: serve.faults,
        }
    }

    /// Drop every fault: the store recovers.
    pub(super) fn clear_faults(&self) {
        self.faults.lock().unwrap().clear();
    }

    /// Answer the next `times` requests of `method` whose key contains
    /// `key` (`""`: every key; a listing's key is empty) with `fault`.
    pub(super) fn fail(&self, method: &'static str, key: &str, fault: Fault, times: usize) {
        self.faults
            .lock()
            .unwrap()
            .push((method, key.to_string(), fault, times));
    }

    /// Hold every PUT whose key contains `pattern` until [`Self::release_puts`].
    pub(super) fn hold_puts(&self, pattern: &str) {
        *self.hold.0.lock().unwrap() = Some(pattern.to_string());
    }

    pub(super) fn release_puts(&self) {
        *self.hold.0.lock().unwrap() = None;
        self.hold.1.notify_all();
    }

    pub(super) fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// An [`AppState`] in `dir` whose S3 is this bucket.
    pub(super) fn attach(&self, state: AppState) -> AppState {
        Self::attach_at(state, &self.endpoint)
    }

    /// [`Self::attach`] to the S3 endpoint at `endpoint`.
    fn attach_at(mut state: AppState, endpoint: &str) -> AppState {
        state.s3_storage = Some(Self::storage_at(&state.data_dir, endpoint));
        state
    }

    /// An [`s3_storage::S3Storage`] on this bucket, caching under
    /// `data_dir`.
    pub(super) fn storage(&self, data_dir: &Path) -> s3_storage::S3Storage {
        Self::storage_at(data_dir, &self.endpoint)
    }

    /// [`Self::storage`] for the S3 endpoint at `endpoint`.
    fn storage_at(data_dir: &Path, endpoint: &str) -> s3_storage::S3Storage {
        let cfg = s3_storage::S3Config {
            gcs: false,
            bucket: BUCKET.into(),
            prefix: String::new(),
            endpoint: Some(endpoint.to_string()),
            force_path_style: true,
            access_key: Some("test".into()),
            secret_key: Some("test".into()),
            region: Some("us-east-1".into()),
            sse: Default::default(),
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(s3_storage::S3Storage::new(data_dir.to_path_buf(), cfg))
            .unwrap()
    }

    /// [`Self::attach`] with the SDK making 2 attempts 1 ms apart, so a
    /// test that outlasts the SDK's retries does not wait out its default
    /// backoff (1 s base, 3 attempts).
    pub(super) fn attach_fast_retry(&self, state: AppState) -> AppState {
        self.attach_fast_retry_at(state, &self.endpoint)
    }

    /// [`Self::attach_fast_retry`] to the S3 endpoint at `endpoint`.
    pub(super) fn attach_fast_retry_at(&self, state: AppState, endpoint: &str) -> AppState {
        let mut state = Self::attach_at(state, endpoint);
        let storage = state.s3_storage.take().unwrap();
        state.s3_storage = Some(
            storage.with_sdk_retry(
                aws_sdk_s3::config::retry::RetryConfig::standard()
                    .with_max_attempts(2)
                    .with_initial_backoff(Duration::from_millis(1)),
            ),
        );
        state
    }

    fn object_path(&self, key: &str) -> PathBuf {
        self.root.join(key)
    }

    /// Keys fetched with GET so far that end with `suffix`.
    pub(super) fn gets_ending_with(&self, suffix: &str) -> Vec<String> {
        self.gets
            .lock()
            .unwrap()
            .iter()
            .filter(|k| k.ends_with(suffix))
            .cloned()
            .collect()
    }

    /// Keys fetched as whole objects (either no `Range` header, or part-0
    /// `bytes=0-…` from `S3PartSource` whole-file download) ending with `suffix`.
    pub(super) fn whole_gets_ending_with(&self, suffix: &str) -> Vec<String> {
        self.get_requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, r)| {
                k.ends_with(suffix) && r.as_deref().is_none_or(|h| h.starts_with("bytes=0-"))
            })
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// Keys fetched with a non-zero-offset `Range:` GET (sub-object span fetch)
    /// ending with `suffix`.
    pub(super) fn range_gets_ending_with(&self, suffix: &str) -> Vec<(String, String)> {
        self.get_requests
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(k, r)| {
                r.as_ref()
                    .filter(|h| k.ends_with(suffix) && !h.starts_with("bytes=0-"))
                    .map(|range| (k.clone(), range.clone()))
            })
            .collect()
    }
}

/// An `aws-chunked` body's payload: `{hex size}[;ext]\r\n{data}\r\n`
/// frames up to a zero-size one, then trailers.
fn decode_aws_chunked(body: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut at = 0;
    while let Some(end) = body[at..].windows(2).position(|w| w == b"\r\n") {
        let line = String::from_utf8_lossy(&body[at..at + end]).into_owned();
        let size =
            usize::from_str_radix(line.split(';').next().unwrap_or("").trim(), 16).unwrap_or(0);
        at += end + 2;
        if size == 0 {
            break;
        }
        out.extend_from_slice(&body[at..(at + size).min(body.len())]);
        at += size + 2;
    }
    out
}

/// A request body: `content-length` bytes, `aws-chunked` framing removed,
/// after answering `Expect: 100-continue`.
fn read_body(
    stream: &mut std::net::TcpStream,
    reader: &mut BufReader<std::net::TcpStream>,
    headers: &HashMap<String, String>,
) -> std::io::Result<Vec<u8>> {
    if headers
        .get("expect")
        .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"))
    {
        write!(stream, "HTTP/1.1 100 Continue\r\n\r\n")?;
    }
    let len: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0u8; len];
    std::io::Read::read_exact(reader, &mut body)?;
    if headers.contains_key("x-amz-decoded-content-length") {
        body = decode_aws_chunked(&body);
    }
    Ok(body)
}

fn serve_connection(mut stream: std::net::TcpStream, serve: &Serve) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    loop {
        let mut request_line = String::new();
        if reader.read_line(&mut request_line)? == 0 {
            return Ok(());
        }
        serve_one(&mut stream, &mut reader, &request_line, serve)?;
        if !serve.keep_alive {
            return Ok(());
        }
    }
}

fn serve_one(
    stream: &mut std::net::TcpStream,
    reader: &mut BufReader<std::net::TcpStream>,
    request_line: &str,
    serve: &Serve,
) -> std::io::Result<()> {
    let (root, gets, puts, hold, slow, faults) = (
        serve.root.as_path(),
        &*serve.gets,
        &*serve.puts,
        &*serve.hold,
        &*serve.slow,
        &serve.faults,
    );
    let connection = if serve.keep_alive {
        "keep-alive"
    } else {
        "close"
    };
    let mut headers: HashMap<String, String> = HashMap::new();
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 || header == "\r\n" {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    serve
        .requests
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let latency = *serve.latency.lock().unwrap();
    if !latency.is_zero() {
        std::thread::sleep(latency);
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default();
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let path = path
        .trim_start_matches('/')
        .strip_prefix(BUCKET)
        .unwrap_or("")
        .trim_start_matches('/')
        .replace("%2F", "/");

    let respond = |stream: &mut std::net::TcpStream,
                   status: &str,
                   content_type: &str,
                   body: &[u8],
                   send_body: bool|
     -> std::io::Result<()> {
        write!(
            stream,
            "HTTP/1.1 {status}\r\ncontent-length: {}\r\ncontent-type: {content_type}\r\n\
             connection: {connection}\r\n\r\n",
            body.len()
        )?;
        if send_body {
            stream.write_all(body)?;
        }
        stream.flush()
    };

    match take_fault(faults, &method, &path) {
        // Dropped unread: the client sees the connection close or reset.
        // An error ends a kept-alive connection too.
        Some(Fault::Reset) => return Err(std::io::ErrorKind::ConnectionReset.into()),
        Some(Fault::StallBody) => {
            write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\
                 content-type: application/octet-stream\r\nconnection: {connection}\r\n\r\n",
                1 << 20
            )?;
            stream.write_all(&[0u8; 16])?;
            stream.flush()?;
            std::thread::sleep(std::time::Duration::from_secs(60));
            return Err(std::io::ErrorKind::ConnectionReset.into());
        }
        Some(fault @ (Fault::Status(status, code) | Fault::StoredThen(status, code))) => {
            if method == "PUT" || method == "POST" {
                let body = read_body(stream, reader, &headers)?;
                if matches!(fault, Fault::StoredThen(..)) {
                    let dest = root.join(&path);
                    fs::create_dir_all(dest.parent().unwrap())?;
                    fs::write(&dest, &body)?;
                }
            }
            let body = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code>\
                 <Message>injected</Message></Error>"
            );
            return respond(
                stream,
                status,
                "application/xml",
                body.as_bytes(),
                method != "HEAD",
            );
        }
        None => {}
    }

    if query.contains("list-type=2") {
        let prefix = query
            .split('&')
            .find_map(|kv| kv.strip_prefix("prefix="))
            .unwrap_or("")
            .replace("%2F", "/");
        let start: usize = query
            .split('&')
            .find_map(|kv| kv.strip_prefix("continuation-token="))
            .and_then(|t| t.parse().ok())
            .unwrap_or(0);
        // Only the directory the prefix names can hold its keys; walking
        // the whole bucket per LIST made a bucket of thousands of segments
        // slow to list.
        let dir = prefix.rfind('/').map_or("", |at| &prefix[..at]);
        let mut keys: Vec<(String, u64)> = walk(&root.join(dir))
            .into_iter()
            .filter_map(|entry| {
                let key = entry
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned();
                key.starts_with(&prefix).then(|| {
                    let size = fs::metadata(&entry).map(|m| m.len()).unwrap_or(0);
                    (key, size)
                })
            })
            .collect();
        keys.sort();
        const PAGE: usize = 1000;
        let end = (start + PAGE).min(keys.len());
        let mut contents = String::new();
        for (key, size) in keys.get(start..end).unwrap_or(&[]) {
            contents.push_str(&format!(
                "<Contents><Key>{key}</Key><Size>{size}</Size></Contents>"
            ));
        }
        let truncated = end < keys.len();
        let next = if truncated {
            format!("<NextContinuationToken>{end}</NextContinuationToken>")
        } else {
            String::new()
        };
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>\
             <Name>{BUCKET}</Name><Prefix>{prefix}</Prefix><IsTruncated>{truncated}</IsTruncated>\
             {next}{contents}</ListBucketResult>"
        );
        return respond(stream, "200 OK", "application/xml", body.as_bytes(), true);
    }

    let query_has = |name: &str| {
        query
            .split('&')
            .any(|kv| kv == name || kv.starts_with(&format!("{name}=")))
    };
    let list_prefix = query
        .split('&')
        .find_map(|kv| kv.strip_prefix("prefix="))
        .unwrap_or("")
        .replace("%2F", "/");
    if method == "GET" && query_has("versions") {
        let mut versions = String::new();
        for entry in walk(root) {
            let key = entry
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .into_owned();
            if key.starts_with(&list_prefix) {
                let size = fs::metadata(&entry).map(|m| m.len()).unwrap_or(0);
                versions.push_str(&format!(
                    "<Version><Key>{key}</Key><VersionId>null</VersionId>\
                     <IsLatest>true</IsLatest><Size>{size}</Size></Version>"
                ));
            }
        }
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListVersionsResult><Name>{BUCKET}</Name>\
             <Prefix>{list_prefix}</Prefix><IsTruncated>false</IsTruncated>{versions}\
             </ListVersionsResult>"
        );
        return respond(stream, "200 OK", "application/xml", body.as_bytes(), true);
    }
    if method == "GET" && query_has("uploads") {
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListMultipartUploadsResult>\
             <Bucket>{BUCKET}</Bucket><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>"
        );
        return respond(stream, "200 OK", "application/xml", body.as_bytes(), true);
    }
    if method == "POST" && query_has("delete") {
        let body = read_body(stream, reader, &headers)?;
        let text = String::from_utf8_lossy(&body);
        let mut deleted = String::new();
        for part in text.split("<Key>").skip(1) {
            let key = part.split("</Key>").next().unwrap_or("");
            let _ = fs::remove_file(root.join(key));
            deleted.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
        }
        let body = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><DeleteResult>{deleted}</DeleteResult>"
        );
        return respond(stream, "200 OK", "application/xml", body.as_bytes(), true);
    }
    if method == "PUT" {
        let body = read_body(stream, reader, &headers)?;
        {
            let mut held = hold.0.lock().unwrap();
            while held.as_deref().is_some_and(|p| path.contains(p)) {
                held = hold.1.wait(held).unwrap();
            }
        }
        let dest = root.join(&path);
        fs::create_dir_all(dest.parent().unwrap())?;
        fs::write(&dest, &body)?;
        puts.lock().unwrap().push(path.clone());
        write!(
            stream,
            "HTTP/1.1 200 OK\r\netag: \"fake\"\r\ncontent-length: 0\r\nconnection: {connection}\r\n\r\n"
        )?;
        return stream.flush();
    }

    let send_body = method != "HEAD";
    let range_header = headers.get("range").cloned();
    if method == "GET" {
        gets.lock().unwrap().push(path.clone());
        serve
            .get_requests
            .lock()
            .unwrap()
            .push((path.clone(), range_header.clone()));
        let delay = slow
            .lock()
            .unwrap()
            .iter()
            .find(|(suffix, _)| path.ends_with(suffix.as_str()))
            .map(|(_, delay)| *delay);
        if let Some(delay) = delay {
            std::thread::sleep(delay);
        }
    }
    match fs::read(root.join(&path)) {
        Ok(bytes) => {
            if let Some(range) = range_header
                .as_deref()
                .and_then(|h| h.strip_prefix("bytes="))
            {
                if let Some((start_s, end_s)) = range.split_once('-') {
                    if let (Ok(start), Ok(end)) = (start_s.parse::<usize>(), end_s.parse::<usize>())
                    {
                        if start <= end && start < bytes.len() {
                            let clamped_end = end.min(bytes.len() - 1);
                            let slice = &bytes[start..=clamped_end];
                            write!(
                                stream,
                                "HTTP/1.1 206 Partial Content\r\ncontent-length: {}\r\n\
                                 content-range: bytes {start}-{clamped_end}/{}\r\n\
                                 content-type: application/octet-stream\r\n\
                                 connection: {connection}\r\n\r\n",
                                slice.len(),
                                bytes.len()
                            )?;
                            if send_body {
                                stream.write_all(slice)?;
                            }
                            return stream.flush();
                        }
                    }
                }
            }
            respond(
                stream,
                "200 OK",
                "application/octet-stream",
                &bytes,
                send_body,
            )
        }
        Err(_) => {
            let body = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>NoSuchKey</Code>\
                 <Message>The specified key does not exist.</Message><Key>{path}</Key></Error>"
            );
            respond(
                stream,
                "404 Not Found",
                "application/xml",
                body.as_bytes(),
                send_body,
            )
        }
    }
}

fn walk(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                out.extend(walk(&path));
            } else {
                out.push(path);
            }
        }
    }
    out
}

pub(super) fn temp_dir(tag: &str) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "kosha-test-offsets-fallback-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

/// A namespace of two flushed segments (`alpha` docs, then `beta` docs),
/// uploaded to a fresh fake bucket. Returns the bucket and the manifest the
/// writer produced, with the writer's own cached footers (format_version 2)
/// in it: the "modern manifest" shape.
pub(super) fn uploaded_namespace() -> (FakeS3, kosha_core::Manifest) {
    let writer_dir = temp_dir("writer");
    let state = AppState::new(writer_dir.clone());
    let ns = NamespaceId(NS.into());
    for (word, count) in [("alpha", 6), ("beta", 4)] {
        let docs = (0..count)
            .map(|i| Document {
                id: DocumentId(format!("{word}-{i}")),
                fields: vec![Field::text("text", format!("{word} document number {i}"))],
            })
            .collect();
        state.indexer.index_documents(ns.clone(), docs).unwrap();
        state.indexer.flush_namespace(&ns).unwrap();
    }
    let manifest = state.indexer.manifest_cloned(&ns).unwrap();
    assert_eq!(manifest.segments.len(), 2, "one segment per flush");

    let bucket_root = temp_dir("bucket");
    for entry in &manifest.segments {
        let src = writer_dir.join(NS).join(&entry.segment_id.0);
        let dst = bucket_root.join(NS).join(&entry.segment_id.0);
        fs::create_dir_all(&dst).unwrap();
        for file in fs::read_dir(&src).unwrap().flatten() {
            if file.path().is_file() {
                fs::copy(file.path(), dst.join(file.file_name())).unwrap();
            }
        }
        assert!(
            dst.join("doc_store.offsets").exists(),
            "the writer emits the sidecar; tests remove it deliberately"
        );
    }
    (FakeS3::start(bucket_root), manifest)
}

/// A query node with an empty local cache, reading segments from `s3`, and
/// serving `manifest`.
fn cold_query_node(s3: &FakeS3, manifest: kosha_core::Manifest) -> AppState {
    cold_node(s3, NS, manifest)
}

/// [`cold_query_node`] for namespace `ns`.
pub(super) fn cold_node(s3: &FakeS3, ns: &str, manifest: kosha_core::Manifest) -> AppState {
    let state = s3.attach(AppState::new(temp_dir("query")));
    state
        .indexer
        .restore_manifest(NamespaceId(ns.into()), manifest);
    state
}

fn search(state: &AppState, text: &str) -> (u16, serde_json::Value) {
    let body = serde_json::json!({
        "namespace": NS,
        "query_text": text,
        "max_results": 20,
        "no_cache": true,
    });
    let response = handle_search_post(body.to_string().as_bytes(), state);
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status: u16 = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap();
    (status, serde_json::from_str(body).unwrap_or_default())
}

fn hit_ids(result: &serde_json::Value) -> Vec<String> {
    let mut ids: Vec<String> = result["results"]
        .as_array()
        .unwrap_or(&Vec::new())
        .iter()
        .filter_map(|h| h["doc_id"].as_str().map(str::to_string))
        .collect();
    ids.sort();
    ids
}

fn expected_ids(word: &str, count: usize) -> Vec<String> {
    let mut ids: Vec<String> = (0..count).map(|i| format!("{word}-{i}")).collect();
    ids.sort();
    ids
}

/// Hydrate the scoring set for an unfiltered query, as a search would.
fn hydrate_scoring_set(state: &AppState, text: &str) -> HydrationOutcome {
    let ns = NamespaceId(NS.into());
    let manifest = state.indexer.manifest_cloned(&ns).unwrap();
    let query: kosha_core::SearchQuery =
        serde_json::from_value(serde_json::json!({"query_text": text, "max_results": 20})).unwrap();
    let request = Arc::new(RequestHydration::new(u64::MAX));
    state.hydrate_segments_for_search(&ns, &manifest, &query, &request, None)
}

fn fallbacks(state: &AppState) -> u64 {
    state
        .doc_store_fallbacks
        .load(std::sync::atomic::Ordering::Relaxed)
}

fn seg_key(manifest: &kosha_core::Manifest, i: usize, file: &str) -> String {
    format!("{NS}/{}/{file}", manifest.segments[i].segment_id.0)
}

/// Regression guard for the healthy case: a v1+ segment whose sidecar is in
/// S3 must take the Lazy path, fetching `doc_store.offsets` and never
/// `doc_store.bin` during scoring hydration.
#[test]
fn healthy_lazy_segments_fetch_only_the_sidecar() {
    let (s3, manifest) = uploaded_namespace();
    let state = cold_query_node(&s3, manifest.clone());

    let outcome = hydrate_scoring_set(&state, "document");
    assert!(outcome.missing.is_empty(), "{:?}", outcome.missing);
    assert_eq!(
        s3.gets_ending_with("/doc_store.offsets").len(),
        2,
        "each segment's sidecar is fetched"
    );
    assert!(
        s3.gets_ending_with("/doc_store.bin").is_empty(),
        "scoring a Lazy segment must not pull the bulk doc store: {:?}",
        s3.gets_ending_with("/doc_store.bin")
    );
    for entry in &manifest.segments {
        let seg = state.data_dir.join(NS).join(&entry.segment_id.0);
        assert!(!seg.join("doc_store.bin").exists());
    }
    assert_eq!(fallbacks(&state), 0);

    let (status, body) = search(&state, "alpha");
    assert_eq!(status, 200, "{body}");
    assert_eq!(hit_ids(&body), expected_ids("alpha", 6));
}

/// #179 / #184 (first report): `doc_store.offsets` absent from S3 for one
/// segment. Before the fix the cold search was a 503 "segment hydration
/// failed"; now it fetches that segment's `doc_store.bin`, WARNs, and
/// serves correct results. The healthy segment stays Lazy.
#[test]
fn missing_sidecar_in_s3_falls_back_to_doc_store_bin() {
    let (s3, manifest) = uploaded_namespace();
    fs::remove_file(s3.object_path(&seg_key(&manifest, 0, "doc_store.offsets"))).unwrap();
    let state = cold_query_node(&s3, manifest.clone());

    let outcome = hydrate_scoring_set(&state, "document");
    assert!(
        outcome.missing.is_empty(),
        "a missing sidecar must not fail hydration: {:?}",
        outcome.missing
    );
    assert_eq!(
        s3.gets_ending_with("/doc_store.bin"),
        vec![seg_key(&manifest, 0, "doc_store.bin")],
        "only the broken segment falls back to the bulk doc store"
    );
    assert_eq!(fallbacks(&state), 1);

    let (status, body) = search(&state, "alpha");
    assert_eq!(status, 200, "{body}");
    assert_eq!(hit_ids(&body), expected_ids("alpha", 6));

    // And on a node that searches without a separate hydration step first.
    let fresh = cold_query_node(&s3, manifest);
    let (status, body) = search(&fresh, "beta");
    assert_eq!(status, 200, "{body}");
    assert_eq!(hit_ids(&body), expected_ids("beta", 4));
}

/// #184 (comment): the sidecar is present but its doc count disagrees with
/// the footer, so the reader rejects it and falls back to parsing
/// `doc_store.bin`. Before the fix that file was never hydrated and the
/// search was a 500 "No such file or directory".
#[test]
fn sidecar_rejected_by_the_reader_falls_back_to_doc_store_bin() {
    let (s3, manifest) = uploaded_namespace();
    let key = seg_key(&manifest, 0, "doc_store.offsets");
    let mut sidecar = fs::read(s3.object_path(&key)).unwrap();
    let declared = u32::from_le_bytes(sidecar[..4].try_into().unwrap());
    sidecar[..4].copy_from_slice(&(declared + 5).to_le_bytes());
    fs::write(s3.object_path(&key), &sidecar).unwrap();
    let state = cold_query_node(&s3, manifest.clone());

    let (status, body) = search(&state, "alpha");
    assert_eq!(status, 200, "{body}");
    assert_eq!(hit_ids(&body), expected_ids("alpha", 6));
    assert_eq!(
        s3.gets_ending_with("/doc_store.bin"),
        vec![seg_key(&manifest, 0, "doc_store.bin")]
    );
    assert_eq!(fallbacks(&state), 1);
}

/// Staging's exact shape from #184: the manifest's cached footer claims more
/// documents than the segment holds, while `doc_store.offsets` and the
/// segment's own `footer.json` agree on the true count. The reader must not
/// trust the manifest copy over the segment: it reconciles against
/// `footer.json` and serves the right documents.
#[test]
fn stale_manifest_footer_doc_count_does_not_break_the_search() {
    let (s3, mut manifest) = uploaded_namespace();
    let id = manifest.segments[0].segment_id.clone();
    let mut stale = manifest.segment_footer(&id).unwrap().clone();
    let true_count = stale.doc_count;
    stale.doc_count = true_count + 5;
    manifest.segment_footers.insert(id.clone(), Arc::new(stale));
    let state = cold_query_node(&s3, manifest.clone());

    let (status, body) = search(&state, "alpha");
    assert_eq!(status, 200, "{body}");
    assert_eq!(hit_ids(&body), expected_ids("alpha", 6));
    assert!(
        state
            .data_dir
            .join(NS)
            .join(&id.0)
            .join("footer.json")
            .exists(),
        "the segment's own footer is fetched to reconcile against"
    );
    assert_eq!(fallbacks(&state), 1);
}

/// #184's misclassification: a legacy `footer.json` (no `format_version`)
/// whose manifest footer was parsed from that same legacy JSON. The segment
/// must be classified eager up front - fetching `doc_store.bin` and never
/// asking S3 for a sidecar that was never written - rather than relying on
/// the fallback.
#[test]
fn legacy_footer_without_format_version_is_classified_eager() {
    let (s3, mut manifest) = uploaded_namespace();
    let id = manifest.segments[0].segment_id.clone();
    let footer_path = s3.object_path(&seg_key(&manifest, 0, "footer.json"));
    let mut legacy: serde_json::Value =
        serde_json::from_slice(&fs::read(&footer_path).unwrap()).unwrap();
    legacy.as_object_mut().unwrap().remove("format_version");
    fs::write(&footer_path, serde_json::to_vec(&legacy).unwrap()).unwrap();
    fs::remove_file(s3.object_path(&seg_key(&manifest, 0, "doc_store.offsets"))).unwrap();
    let legacy_footer: kosha_core::Footer = serde_json::from_value(legacy).unwrap();
    manifest
        .segment_footers
        .insert(id.clone(), Arc::new(legacy_footer));
    let state = cold_query_node(&s3, manifest.clone());

    let outcome = hydrate_scoring_set(&state, "document");
    assert!(outcome.missing.is_empty(), "{:?}", outcome.missing);
    assert!(
        !s3.gets_ending_with("/doc_store.offsets").contains(&seg_key(
            &manifest,
            0,
            "doc_store.offsets"
        )),
        "a legacy segment must not be sent chasing a sidecar"
    );
    assert_eq!(
        s3.gets_ending_with("/doc_store.bin"),
        vec![seg_key(&manifest, 0, "doc_store.bin")]
    );
    assert_eq!(fallbacks(&state), 0, "classified eager, not rescued");

    let (status, body) = search(&state, "alpha");
    assert_eq!(status, 200, "{body}");
    assert_eq!(hit_ids(&body), expected_ids("alpha", 6));
}

/// A pod that already has a rejected sidecar on local disk and no
/// `doc_store.bin` (the state staging's query pods were left in) must
/// recover rather than 500 on every search: the scoring-completeness check
/// counts that segment incomplete, so hydration fetches the bulk file.
#[test]
fn locally_cached_rejected_sidecar_is_repaired_by_hydration() {
    let (s3, manifest) = uploaded_namespace();
    let state = cold_query_node(&s3, manifest.clone());
    let outcome = hydrate_scoring_set(&state, "document");
    assert!(outcome.missing.is_empty());

    let seg = state
        .data_dir
        .join(NS)
        .join(&manifest.segments[0].segment_id.0);
    let mut sidecar = fs::read(seg.join("doc_store.offsets")).unwrap();
    sidecar[..4].copy_from_slice(&999u32.to_le_bytes());
    kosha_core::atomic_write(&seg.join("doc_store.offsets"), &sidecar).unwrap();
    assert!(!seg.join("doc_store.bin").exists());

    let (status, body) = search(&state, "alpha");
    assert_eq!(status, 200, "{body}");
    assert_eq!(hit_ids(&body), expected_ids("alpha", 6));
    assert!(seg.join("doc_store.bin").exists());
}

/// A segment can hold more than 1,000 files (one `deletes-*.roaring` per upsert
/// batch that tombstones its rows). Listing it must follow ListObjectsV2's
/// continuation tokens: a single page dropped every file past the first
/// 1,000, and hydration then never loaded the segment.
#[test]
fn list_remote_with_sizes_follows_continuation_pages() {
    let root = temp_dir("s3-many-files");
    let seg = root.join("acme/ns/seg-1");
    fs::create_dir_all(&seg).unwrap();
    for i in 0..1100 {
        fs::write(seg.join(format!("deletes-{i:05}.roaring")), b"x").unwrap();
    }
    fs::write(seg.join("_COMMIT"), b"{}").unwrap();
    let s3 = FakeS3::start(root);
    let cfg = s3_storage::S3Config {
        bucket: BUCKET.into(),
        prefix: String::new(),
        endpoint: Some(s3.endpoint.clone()),
        force_path_style: true,
        access_key: Some("test".into()),
        secret_key: Some("test".into()),
        region: Some("us-east-1".into()),
        sse: Default::default(),
        gcs: false,
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let storage = rt
        .block_on(s3_storage::S3Storage::new(
            temp_dir("s3-many-files-cache"),
            cfg,
        ))
        .unwrap();
    let listed = storage.list_remote_with_sizes("acme/ns/seg-1").unwrap();
    assert_eq!(listed.len(), 1101, "every file across pages");
    assert!(listed.iter().any(|(f, _)| f == "deletes-01099.roaring"));
    assert!(listed.iter().any(|(f, _)| f == "_COMMIT"));
}

/// An unfiltered composite `rank_by` BM25 query on a cold pod whose manifest
/// carries no cached footers cannot prune any segment via footers: it collapses
/// `footer.json`, `inverted.idx`, and `doc_store.offsets` into ONE scaffolding
/// S3 round (2 total rounds including postings, instead of 3), remembers the
/// footers on the manifest, and returns exact search hits.
#[test]
fn cold_unfiltered_composite_bm25_collapses_footer_and_scoring_into_one_round() {
    let (s3, mut manifest) = uploaded_namespace();
    // Simulate a persisted manifest without cached footers (#241).
    manifest.segment_footers.clear();
    let state = cold_query_node(&s3, manifest.clone());
    let ns = NamespaceId(NS.into());

    let query_json = serde_json::json!({
        "namespace": NS,
        "query_text": "",
        "rank_by": {
            "sum": [
                {"bm25": {"field": "text", "query": "alpha"}},
                {"bm25": {"field": "title", "query": "alpha"}}
            ]
        },
        "max_results": 20,
        "no_cache": true
    });
    let query: kosha_core::SearchQuery = serde_json::from_value(query_json.clone()).unwrap();
    let request = Arc::new(RequestHydration::new(u64::MAX));
    let outcome = state.hydrate_segments_for_search(&ns, &manifest, &query, &request, None);

    assert!(outcome.missing.is_empty(), "{:?}", outcome.missing);
    assert!(!outcome.bloom_pruned);
    // 1 collapsed scaffolding round (footer.json + inverted.idx + doc_store.offsets)
    // + 1 postings round = 2 rounds total (down from 3).
    assert_eq!(
        outcome.rounds, 2,
        "footer.json must travel with inverted.idx and doc_store.offsets in one round"
    );
    assert_eq!(s3.gets_ending_with("/footer.json").len(), 2);
    assert_eq!(s3.gets_ending_with("/doc_store.offsets").len(), 2);
    assert!(s3.gets_ending_with("/doc_store.bin").is_empty());
    assert_eq!(fallbacks(&state), 0);

    // Footers were parsed and cached on the in-memory manifest right after the
    // collapsed scaffolding round.
    let updated = state.indexer.manifest_cloned(&ns).unwrap();
    for entry in &updated.segments {
        assert!(
            updated.segment_footer(&entry.segment_id).is_some(),
            "footer for {} should be cached on the manifest",
            entry.segment_id.0
        );
    }

    // Running the actual composite search returns all 6 `alpha` docs.
    let response = handle_search_post(query_json.to_string().as_bytes(), &state);
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status: u16 = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap();
    let body: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(hit_ids(&body), expected_ids("alpha", 6));
}

/// End-to-end cold S3 proof (#701):
/// 1. Filter + agg-only (`max_results: 0`) fetches ZERO `inverted.idx` and
///    ZERO `doc_store.offsets` / `doc_store.bin` from S3.
/// 2. Filter-only `@timestamp desc` top-k across 4 chronological days fetches
///    ZERO `inverted.idx` and `doc_store.offsets` ONLY for the 1 newest segment
///    (skipping the 3 older days), while returning exact `total_hits` and top-k.
/// 3. A subsequent lexical search on the SAME node cleanly hydrates `inverted.idx`
///    and the remaining `doc_store.offsets` on demand and returns exact hits.
#[test]
fn cold_filter_agg_and_desc_sort_skip_inverted_and_older_doc_offsets() {
    let bucket_root = temp_dir("bucket-701-cold");
    let mut manifest = kosha_core::Manifest::empty(1);
    let mut expected_200: Vec<(String, String)> = Vec::new();
    let mut expected_timeout = 0usize;

    for day in 1..=4u32 {
        let seg_id = kosha_core::SegmentId(format!("seg-d{day:02}"));
        let seg_dir = bucket_root.join(NS).join(&seg_id.0);
        let mut w = kosha_segment::SegmentWriter::new(seg_id.clone(), seg_dir)
            .with_filters_write_version(2);
        for i in 0..30u32 {
            let id = format!("d{day:02}-{i:03}");
            let ts = format!("2026-12-0{day}T00:{i:02}:00.000Z");
            let status = if i % 2 == 0 { 200 } else { 500 };
            let body = if i % 5 == 0 {
                expected_timeout += 1;
                "upstream timeout error"
            } else {
                "ok response"
            };
            w.add_document(
                DocumentId(id.clone()),
                vec![
                    Field {
                        name: "@timestamp".into(),
                        field_type: kosha_core::FieldType::Date,
                        value: ts.clone(),
                    },
                    Field::integer("status", status),
                    Field::text("request", body),
                ],
            );
            if status == 200 {
                expected_200.push((ts, id));
            }
        }
        let footer = w.finalize(kosha_core::Bm25Params::default()).unwrap();
        manifest.segments.push(kosha_core::ManifestEntry {
            segment_id: seg_id,
            doc_count: footer.doc_count,
            size_bytes: None,
            time_bounds: footer.time_bounds.as_ref().map(|tb| [tb.min_ms, tb.max_ms]),
            inverted_prefix_index: footer.inverted_prefix_index,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
    }
    // Realistic persisted manifest: no cached footers.
    manifest.segment_footers.clear();

    let post_json = |state: &AppState, payload: &serde_json::Value| -> (u16, serde_json::Value) {
        let response = handle_search_post(payload.to_string().as_bytes(), state);
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        let status: u16 = head
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .unwrap();
        (status, serde_json::from_str(body).unwrap_or_default())
    };

    // 1. Cold filter + agg-only (`max_results: 0`): zero inverted.idx, zero doc_store.offsets.
    let s3_agg = FakeS3::start(bucket_root.clone());
    let state_agg = cold_query_node(&s3_agg, manifest.clone());
    let q_agg = serde_json::json!({
        "namespace": NS,
        "query_text": "",
        "max_results": 0,
        "exact_total_hits": true,
        "no_cache": true,
        "filter": {"range": {"@timestamp": {"gte": "2026-12-01T00:00:00.000Z", "lte": "2026-12-05T00:00:00.000Z"}}},
        "aggs": {"by_status": {"terms": {"field": "status", "size": 10}}}
    });
    let (status, body) = post_json(&state_agg, &q_agg);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["total_hits"].as_u64(), Some(120));
    assert!(
        s3_agg.gets_ending_with("/inverted.idx").is_empty(),
        "agg-only must not fetch inverted.idx: {:?}",
        s3_agg.gets_ending_with("/inverted.idx")
    );
    assert!(
        s3_agg.gets_ending_with("/doc_store.offsets").is_empty(),
        "agg-only must not fetch doc_store.offsets: {:?}",
        s3_agg.gets_ending_with("/doc_store.offsets")
    );
    assert!(
        s3_agg.gets_ending_with("/doc_store.bin").is_empty(),
        "agg-only must not fetch doc_store.bin"
    );

    // 2. Cold `@timestamp desc` top-5 (`status=200`): zero inverted.idx, doc_store.offsets ONLY for seg-d04.
    let s3_sort = FakeS3::start(bucket_root.clone());
    let state_sort = cold_query_node(&s3_sort, manifest.clone());
    let q_sort = serde_json::json!({
        "namespace": NS,
        "query_text": "",
        "max_results": 5,
        "exact_total_hits": true,
        "no_cache": true,
        "filter": {"term": {"status": "200"}},
        "sort": [{"@timestamp": {"order": "desc"}}]
    });
    let (status, body) = post_json(&state_sort, &q_sort);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["total_hits"].as_u64(), Some(expected_200.len() as u64));
    expected_200.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let got_ids: Vec<String> = body["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["doc_id"].as_str().unwrap().to_string())
        .collect();
    let want_ids: Vec<String> = expected_200.iter().take(5).map(|x| x.1.clone()).collect();
    assert_eq!(got_ids, want_ids);
    assert!(
        s3_sort.gets_ending_with("/inverted.idx").is_empty(),
        "sorted filter-only must not fetch inverted.idx: {:?}",
        s3_sort.gets_ending_with("/inverted.idx")
    );
    let offset_gets = s3_sort.gets_ending_with("/doc_store.offsets");
    assert_eq!(
        offset_gets.len(),
        1,
        "only the 1 newest segment should fetch doc_store.offsets, got: {offset_gets:?}"
    );
    assert!(
        offset_gets[0].contains("/seg-d04/"),
        "expected seg-d04 doc_store.offsets, got: {offset_gets:?}"
    );

    // 3. Follow-up lexical search on the SAME node must cleanly hydrate the
    //    previously-skipped inverted.idx and older doc_store.offsets.
    let q_lex = serde_json::json!({
        "namespace": NS,
        "query_text": "timeout",
        "max_results": 50,
        "exact_total_hits": true,
        "no_cache": true
    });
    let (status, body) = post_json(&state_sort, &q_lex);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["total_hits"].as_u64(), Some(expected_timeout as u64));
    assert_eq!(s3_sort.gets_ending_with("/doc_store.offsets").len(), 4);
}

/// A cold query node fetches only the filter columns a query names, and a
/// get by id or an `_id` `search_after` page names none. `/read` by id,
/// OpenSearch `GET _doc` and `_mget`, and a `search_after` page must answer
/// from such a node with the id column never fetched, and keep answering
/// once an `id` range page has fetched and verified it (then the get is a
/// dictionary lookup). Before the fix the get asked for the unfetched
/// column, failed "filter file not local" (NotFound) and answered 404 for
/// documents that exist.
#[test]
fn gets_by_id_on_a_cold_node_never_need_the_id_column_file() {
    let _legacy = crate::auth::override_legacy_policy(true, "");
    let bucket_root = temp_dir("bucket-idcol-cold");
    let ns = "t/idcol";
    let mut manifest = kosha_core::Manifest::empty(1);
    let mut all: Vec<String> = Vec::new();
    for s in 0..3u32 {
        let seg_id = kosha_core::SegmentId(format!("seg-{s}"));
        let mut w =
            kosha_segment::SegmentWriter::new(seg_id.clone(), bucket_root.join(ns).join(&seg_id.0))
                .with_filters_write_version(2);
        for i in 0..300u32 {
            let id = format!("{:08x}", (s * 7919 + i * 104_729) % 0xFFFF_FFFF);
            w.add_document(
                DocumentId(id.clone()),
                vec![
                    Field::keyword("id", id.clone()),
                    Field::text("body", format!("body of {id}")),
                    Field::keyword("m", format!("m{}", i % 3)),
                ],
            );
            all.push(id);
        }
        let footer = w.finalize(kosha_core::Bm25Params::default()).unwrap();
        manifest.segments.push(kosha_core::ManifestEntry {
            segment_id: seg_id,
            doc_count: footer.doc_count,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: footer.inverted_prefix_index,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
    }
    manifest.segment_footers.clear();
    all.sort();
    let s3 = FakeS3::start(bucket_root.clone());
    let state = cold_node(&s3, ns, manifest);
    let status_body = |response: String| -> (u16, serde_json::Value) {
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
        (status, serde_json::from_str(body).unwrap_or_default())
    };
    let no_realtime: serde_json::Map<String, serde_json::Value> =
        serde_json::from_value(serde_json::json!({"realtime": false})).unwrap();
    let check = |phase: &str| {
        for id in [&all[0], &all[450], &all[899]] {
            let body = serde_json::json!({"id": id, "field": "body"}).to_string();
            let (status, v) = status_body(crate::doc_read::handle_read_with_ns(
                "idcol",
                "t",
                body.as_bytes(),
                &state,
            ));
            assert_eq!(status, 200, "{phase} /read {id}: {v}");
            assert_eq!(v["text"].as_str(), Some(format!("body of {id}").as_str()));
            let (status, doc) =
                crate::opensearch_docs::get_doc("idcol", id, &no_realtime, "t", &state)
                    .unwrap_or_else(|e| panic!("{phase} GET _doc {id}: {e:?}"));
            assert_eq!(status, 200, "{phase} GET _doc {id}: {doc}");
            assert_eq!(doc["found"], true);
        }
        let mget_body: serde_json::Map<String, serde_json::Value> =
            serde_json::from_value(serde_json::json!({"ids": [all[3], "nope", all[600]]})).unwrap();
        let (status, v) =
            crate::opensearch_docs::mget("idcol", &mget_body, &no_realtime, "t", &state)
                .unwrap_or_else(|e| panic!("{phase} _mget: {e:?}"));
        assert_eq!(status, 200, "{phase} _mget: {v}");
        let found: Vec<bool> = v["docs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["found"] == true)
            .collect();
        assert_eq!(found, vec![true, false, true], "{phase} _mget: {v}");
        let page = serde_json::json!({"query_text": "", "max_results": 50, "no_cache": true,
            "filter": {"match_all": {}}, "sort": [{"_id": {"order": "asc"}}],
            "search_after": [all[100]], "source_includes": ["m"]});
        let (status, v) = status_body(handle_search_post_with_ns(
            "idcol",
            "t",
            page.to_string().as_bytes(),
            &state,
        ));
        assert_eq!(status, 200, "{phase} search_after: {v}");
        let got: Vec<&str> = v["results"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["doc_id"].as_str().unwrap())
            .collect();
        let want: Vec<&str> = all[101..151].iter().map(String::as_str).collect();
        assert_eq!(got, want, "{phase} search_after");
    };
    check("never fetched");
    // The port's `iter_rows` page names `id`: the node fetches and
    // verifies the column; gets then look ids up in it.
    let page = serde_json::json!({"query_text": "", "max_results": 10, "no_cache": true,
        "filter": {"range": {"id": {"gt": all[10]}}}, "sort": [{"_id": {"order": "asc"}}]});
    let (status, v) = status_body(handle_search_post_with_ns(
        "idcol",
        "t",
        page.to_string().as_bytes(),
        &state,
    ));
    assert_eq!(status, 200, "{v}");
    check("fetched and verified");
}
