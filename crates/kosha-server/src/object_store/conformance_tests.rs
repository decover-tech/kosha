//! Conformance, error-mapping, fencing, cold-read parity, and GCP ADC tests
//! for [`crate::object_store`] (#816).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_lc_rs::encoding::AsDer;
use aws_lc_rs::signature::{KeyPair, RsaKeyPair, UnparsedPublicKey, RSA_PKCS1_2048_8192_SHA256};
use base64::engine::general_purpose::{STANDARD as B64_STD, URL_SAFE_NO_PAD};
use base64::Engine as _;

use super::gcs::{normalize_endpoint, GcsObjectStore};
use super::gcs_auth::{parse_credentials_json, sign_v4_get_url_at, CredentialSource, GcsAuth};
use super::memory::InMemoryObjectStore;
use super::s3::S3ObjectStore;
use super::{ByteRange, GetOptions, ObjectStore, ObjectStoreError, PutCondition, PutOptions};
use crate::hydration_budget::RequestHydration;
use crate::s3_metrics::{Component, Op, Outcome, S3RequestCounts};
use crate::s3_storage::{GetTimeouts, ObjectSse, S3Storage, SseConfig};
use crate::s3_wal::S3WalBackend;

fn unique_tag() -> String {
    static SEQ: AtomicU64 = AtomicU64::new(1);
    format!(
        "{}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

// ─── Shared ObjectStore Conformance Suite ───────────────────────────────────

/// Backend-agnostic conformance suite run against:
/// 1. [`InMemoryObjectStore`]
/// 2. [`GcsObjectStore`] over in-process Mock GCS JSON API v1 HTTP server
/// 3. [`GcsObjectStore`] over live `fake-gcs-server` (`#[ignore]`, CI)
/// 4. [`S3ObjectStore`] over live MinIO (`#[ignore]`, CI)
async fn run_conformance_suite(
    store: Arc<dyn ObjectStore>,
    prefix: &str,
    supports_generation_cas: bool,
    supports_get_generation_match: bool,
    supports_versions: bool,
    large_payload_bytes: usize,
) {
    let k = |rel: &str| format!("{prefix}/{rel}");

    // 1. Put + Get + Head (small payload).
    let small_key = k("a/small.bin");
    let small_payload: Vec<u8> = (0..4096u32).map(|i| ((i * 31 + 7) & 0xff) as u8).collect();
    let put_res = store
        .put_bytes(&small_key, small_payload.clone(), PutOptions::default())
        .await
        .expect("put small");
    let got = store
        .get_bytes(&small_key, GetOptions::default())
        .await
        .expect("get small");
    assert_eq!(got.bytes, small_payload);
    assert_eq!(got.total_size, small_payload.len() as u64);

    let head = store.head(&small_key).await.expect("head small");
    assert_eq!(head.size, small_payload.len() as u64);
    if supports_generation_cas {
        assert!(head.generation.is_some(), "GCS head must report generation");
        if let Some(g) = put_res.generation {
            assert_eq!(head.generation, Some(g));
        }
    }

    // Missing object -> NotFound on both get and head.
    let missing = k("does-not-exist.bin");
    assert!(matches!(
        store.get_bytes(&missing, GetOptions::default()).await,
        Err(ObjectStoreError::NotFound(_))
    ));
    assert!(matches!(
        store.head(&missing).await,
        Err(ObjectStoreError::NotFound(_))
    ));

    // 2. Empty (0-byte) object put + get.
    let empty_key = k("a/empty.bin");
    store
        .put_bytes(&empty_key, Vec::new(), PutOptions::default())
        .await
        .expect("put empty");
    let empty_got = store
        .get_bytes(&empty_key, GetOptions::default())
        .await
        .expect("get empty");
    assert!(empty_got.bytes.is_empty());

    // 3. Large payload (exercises resumable / multipart upload) + get_stream.
    let large_key = k("a/large.bin");
    let large_payload: Vec<u8> = (0..large_payload_bytes)
        .map(|i| ((i * 17 + 13) & 0xff) as u8)
        .collect();
    store
        .put_bytes(&large_key, large_payload.clone(), PutOptions::default())
        .await
        .expect("put large");
    let mut stream = store
        .get_stream(&large_key, GetOptions::default())
        .await
        .expect("get_stream large");
    let mut streamed = Vec::with_capacity(large_payload_bytes);
    while let Some(chunk) = stream.body.next_chunk().await {
        streamed.extend_from_slice(&chunk.expect("stream chunk"));
    }
    assert_eq!(streamed, large_payload);

    // 4. Ranged GETs: middle range, suffix clamp past EOF, 416 past EOF, precondition mismatch.
    let mid = store
        .get_bytes(
            &small_key,
            GetOptions {
                range: Some(ByteRange {
                    start: 100,
                    end: 356,
                }),
                ..Default::default()
            },
        )
        .await
        .expect("ranged mid");
    assert_eq!(mid.bytes, &small_payload[100..356]);
    assert_eq!(mid.total_size, small_payload.len() as u64);

    let tail = store
        .get_bytes(
            &small_key,
            GetOptions {
                range: Some(ByteRange {
                    start: small_payload.len() as u64 - 16,
                    end: small_payload.len() as u64 + 500,
                }),
                ..Default::default()
            },
        )
        .await
        .expect("ranged tail clamp");
    assert_eq!(tail.bytes, &small_payload[small_payload.len() - 16..]);

    let oob = store
        .get_bytes(
            &small_key,
            GetOptions {
                range: Some(ByteRange {
                    start: small_payload.len() as u64 + 10,
                    end: small_payload.len() as u64 + 20,
                }),
                ..Default::default()
            },
        )
        .await;
    assert!(
        matches!(oob, Err(ObjectStoreError::RangeNotSatisfiable(_))),
        "expected 416 RangeNotSatisfiable, got {oob:?}"
    );

    if supports_get_generation_match {
        let wrong_gen = head.generation.unwrap() + 999_999;
        let mismatch = store
            .get_bytes(
                &small_key,
                GetOptions {
                    if_generation_match: Some(wrong_gen),
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(mismatch, Err(ObjectStoreError::PreconditionFailed(_))),
            "expected 412 PreconditionFailed on wrong generation GET, got {mismatch:?}"
        );
    }

    // 5. Conditional PUT: IfAbsent + IfGenerationMatch.
    let cond_key = k("cond/manifest.json");
    let first = store
        .put_bytes(
            &cond_key,
            b"v1".to_vec(),
            PutOptions {
                condition: PutCondition::IfAbsent,
                sse: None,
            },
        )
        .await
        .expect("first IfAbsent put");
    let dup = store
        .put_bytes(
            &cond_key,
            b"v1-loser".to_vec(),
            PutOptions {
                condition: PutCondition::IfAbsent,
                sse: None,
            },
        )
        .await;
    assert!(
        matches!(dup, Err(ObjectStoreError::PreconditionFailed(_))),
        "second IfAbsent put must return PreconditionFailed, got {dup:?}"
    );
    assert_eq!(
        store
            .get_bytes(&cond_key, GetOptions::default())
            .await
            .unwrap()
            .bytes,
        b"v1"
    );

    if supports_generation_cas {
        let gen1 = first.generation.expect("put_bytes returned generation");
        // Matching generation succeeds and bumps generation.
        let second = store
            .put_bytes(
                &cond_key,
                b"v2".to_vec(),
                PutOptions {
                    condition: PutCondition::IfGenerationMatch(gen1),
                    sse: None,
                },
            )
            .await
            .expect("IfGenerationMatch(gen1) succeeds");
        let gen2 = second.generation.expect("second generation");
        assert_ne!(gen1, gen2);
        // Stale generation fails without overwriting v2.
        let stale = store
            .put_bytes(
                &cond_key,
                b"v2-stale".to_vec(),
                PutOptions {
                    condition: PutCondition::IfGenerationMatch(gen1),
                    sse: None,
                },
            )
            .await;
        assert!(
            matches!(stale, Err(ObjectStoreError::PreconditionFailed(_))),
            "stale IfGenerationMatch must fail with PreconditionFailed, got {stale:?}"
        );
        assert_eq!(
            store
                .get_bytes(&cond_key, GetOptions::default())
                .await
                .unwrap()
                .bytes,
            b"v2"
        );
    }

    // 6. Server-side copy.
    let copy_dst = k("copy/dst.bin");
    store
        .copy(&small_key, &copy_dst, small_payload.len() as u64, None)
        .await
        .expect("server-side copy");
    assert_eq!(
        store
            .get_bytes(&copy_dst, GetOptions::default())
            .await
            .unwrap()
            .bytes,
        small_payload
    );
    assert_eq!(
        store
            .get_bytes(&small_key, GetOptions::default())
            .await
            .unwrap()
            .bytes,
        small_payload
    );

    // 7. Streaming put_file from disk with incremental CRC32.
    let tmp_dir = std::env::temp_dir().join(format!("kosha-os-conf-{}", unique_tag()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let local_file = tmp_dir.join("segment.bin");
    std::fs::write(&local_file, &large_payload).unwrap();
    let file_key = k("a/from_file.bin");
    let sem = Arc::new(tokio::sync::Semaphore::new(4));
    let (sz, crc) = store
        .put_file(&file_key, local_file, None, sem)
        .await
        .expect("put_file");
    assert_eq!(sz, large_payload.len() as u64);
    assert_eq!(crc, crc32fast::hash(&large_payload));
    assert_eq!(
        store
            .get_bytes(&file_key, GetOptions::default())
            .await
            .unwrap()
            .bytes,
        large_payload
    );
    let _ = std::fs::remove_dir_all(&tmp_dir);

    // 8. List (recursive pagination + delimiter common prefixes).
    for idx in 0..5 {
        store
            .put_bytes(
                &k(&format!("list/dir1/f{idx}.txt")),
                format!("body-{idx}").into_bytes(),
                PutOptions::default(),
            )
            .await
            .unwrap();
    }
    store
        .put_bytes(
            &k("list/dir2/g0.txt"),
            b"g0".to_vec(),
            PutOptions::default(),
        )
        .await
        .unwrap();
    store
        .put_bytes(&k("list/root.txt"), b"root".to_vec(), PutOptions::default())
        .await
        .unwrap();

    // Flat recursive list across pages.
    let list_prefix = format!("{}/", k("list"));
    let mut flat_keys = BTreeSet::new();
    let mut tok: Option<String> = None;
    loop {
        let page = store
            .list_page(&list_prefix, None, tok.as_deref())
            .await
            .expect("list flat");
        for o in page.objects {
            flat_keys.insert(o.key);
        }
        match page.next_token {
            Some(next) => tok = Some(next),
            None => break,
        }
    }
    assert_eq!(flat_keys.len(), 7, "got {flat_keys:?}");

    // Delimited list returns `root.txt` + `dir1/`, `dir2/` common prefixes.
    let mut delim_objs = BTreeSet::new();
    let mut delim_dirs = BTreeSet::new();
    let mut tok: Option<String> = None;
    loop {
        let page = store
            .list_page(&list_prefix, Some("/"), tok.as_deref())
            .await
            .expect("list delimited");
        for o in page.objects {
            delim_objs.insert(o.key);
        }
        for cp in page.common_prefixes {
            delim_dirs.insert(cp);
        }
        match page.next_token {
            Some(next) => tok = Some(next),
            None => break,
        }
    }
    assert_eq!(delim_objs, BTreeSet::from([k("list/root.txt")]));
    assert_eq!(
        delim_dirs,
        BTreeSet::from([
            format!("{}/", k("list/dir1")),
            format!("{}/", k("list/dir2"))
        ])
    );

    // 9. Delete (single idempotent + batch).
    store.delete(&copy_dst).await.expect("delete single");
    store
        .delete(&copy_dst)
        .await
        .expect("idempotent second delete");
    assert!(matches!(
        store.get_bytes(&copy_dst, GetOptions::default()).await,
        Err(ObjectStoreError::NotFound(_))
    ));

    let batch_keys: Vec<String> = flat_keys.into_iter().collect();
    store.delete_batch(&batch_keys).await.expect("delete_batch");
    let after_batch = store
        .list_page(&list_prefix, None, None)
        .await
        .expect("list after batch delete");
    assert!(
        after_batch.objects.is_empty(),
        "expected empty after delete_batch, got {:?}",
        after_batch.objects
    );

    // 10. Versioned listing + permanent erasure.
    if supports_versions {
        let ver_key = k("ver/item.bin");
        store
            .put_bytes(&ver_key, b"gen1".to_vec(), PutOptions::default())
            .await
            .unwrap();
        store
            .put_bytes(&ver_key, b"gen2".to_vec(), PutOptions::default())
            .await
            .unwrap();
        let ver_prefix = format!("{}/", k("ver"));
        let mut versions = Vec::new();
        let mut tok: Option<String> = None;
        loop {
            let page = store
                .list_versions_page(&ver_prefix, tok.as_deref())
                .await
                .expect("list_versions_page");
            versions.extend(page.entries);
            match page.next_token {
                Some(next) => tok = Some(next),
                None => break,
            }
        }
        assert!(
            !versions.is_empty(),
            "expected at least 1 version under {ver_prefix}"
        );
        store
            .delete_versions(&versions)
            .await
            .expect("delete_versions");
        let after = store
            .list_versions_page(&ver_prefix, None)
            .await
            .expect("list_versions after delete");
        assert!(
            after.entries.is_empty(),
            "expected all versions erased, got {:?}",
            after.entries
        );
    }

    // Cleanup remaining test keys.
    let _ = store
        .delete_batch(&[small_key, empty_key, large_key, cond_key, file_key])
        .await;
}

// ─── In-Process Mock GCS JSON API v1 HTTP Server ────────────────────────────

#[derive(Clone)]
struct MockGcsObject {
    data: Vec<u8>,
    generation: u64,
    etag: String,
    kms_key_name: Option<String>,
    live: bool,
}

#[derive(Default)]
struct MockResumableSession {
    key: String,
    condition_gen: Option<u64>,
    kms_key_name: Option<String>,
    buf: Vec<u8>,
}

#[derive(Debug, Clone)]
struct RecordedHttpReq {
    path: String,
    query: String,
    headers: BTreeMap<String, String>,
}

struct MockGcsState {
    history: BTreeMap<String, Vec<MockGcsObject>>,
    sessions: BTreeMap<String, MockResumableSession>,
    next_gen: u64,
    next_session: u64,
    page_size: usize,
    /// When true, `/rewriteTo/` returns `done=false` on the first call and
    /// `done=true` on the second call with `rewriteToken`.
    multi_step_rewrite: bool,
    injected_statuses: VecDeque<u16>,
    recorded: Vec<RecordedHttpReq>,
}

impl MockGcsState {
    fn new(page_size: usize) -> Self {
        Self {
            history: BTreeMap::new(),
            sessions: BTreeMap::new(),
            next_gen: 100,
            next_session: 1,
            page_size,
            multi_step_rewrite: true,
            injected_statuses: VecDeque::new(),
            recorded: Vec::new(),
        }
    }

    fn current(&self, key: &str) -> Option<&MockGcsObject> {
        self.history
            .get(key)
            .and_then(|v| v.last())
            .filter(|o| o.live)
    }

    fn put_with_cond(
        &mut self,
        key: &str,
        data: Vec<u8>,
        if_gen_match: Option<u64>,
        if_match: Option<&str>,
        kms_key_name: Option<String>,
    ) -> Result<MockGcsObject, u16> {
        let cur = self.current(key);
        if let Some(expected) = if_gen_match {
            let matches = match cur {
                Some(o) => o.generation == expected,
                None => expected == 0,
            };
            if !matches {
                return Err(412);
            }
        }
        if let Some(expected_etag) = if_match {
            if !cur.is_some_and(|o| o.etag == expected_etag) {
                return Err(412);
            }
        }
        let gen = self.next_gen;
        self.next_gen += 1;
        let etag = format!("\"{:08x}-{gen}\"", crc32fast::hash(&data));
        let obj = MockGcsObject {
            data,
            generation: gen,
            etag,
            kms_key_name,
            live: true,
        };
        let list = self.history.entry(key.to_string()).or_default();
        if let Some(prev) = list.last_mut() {
            prev.live = false;
        }
        list.push(obj.clone());
        Ok(obj)
    }
}

struct MockGcsServer {
    endpoint: String,
    state: Arc<Mutex<MockGcsState>>,
}

impl MockGcsServer {
    fn start(page_size: usize) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(MockGcsState::new(page_size)));
        let srv_state = Arc::clone(&state);

        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let st = Arc::clone(&srv_state);
                std::thread::spawn(move || handle_mock_gcs_conn(stream, st));
            }
        });

        Self {
            endpoint: format!("http://{addr}"),
            state,
        }
    }

    fn store(&self, prefix: &str, counts: &'static S3RequestCounts) -> GcsObjectStore {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let auth = Arc::new(GcsAuth::new(CredentialSource::Anonymous, http));
        GcsObjectStore::with_auth(
            "test-bucket".into(),
            prefix.into(),
            self.endpoint.clone(),
            auth,
            GetTimeouts::default(),
            counts,
        )
        .unwrap()
        .with_test_tuning(64 * 1024, 32 * 1024, Duration::from_millis(5))
    }
}

type ParsedHttpReq = (String, String, String, BTreeMap<String, String>, Vec<u8>);

fn read_http_request(stream: &mut std::net::TcpStream) -> Option<ParsedHttpReq> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut buf).ok()?;
        if n == 0 {
            return None;
        }
        raw.extend_from_slice(&buf[..n]);
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&raw[..header_end - 4]);
    let mut lines = head.split("\r\n");
    let first = lines.next()?;
    let mut parts = first.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?;
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), q.to_string()),
        None => (target.to_string(), String::new()),
    };
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let content_len: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut body = raw[header_end..].to_vec();
    while body.len() < content_len {
        let n = stream.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&buf[..n]);
    }
    body.truncate(content_len);
    Some((method, path, query, headers, body))
}

fn write_http_response(
    stream: &mut std::net::TcpStream,
    status: u16,
    reason: &str,
    extra_headers: &[(&str, String)],
    body: &[u8],
) {
    let mut resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in extra_headers {
        resp.push_str(&format!("{k}: {v}\r\n"));
    }
    resp.push_str("\r\n");
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(hex);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_query(query: &str) -> BTreeMap<String, String> {
    form_urlencoded::parse(query.as_bytes())
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect()
}

fn obj_meta_json(key: &str, obj: &MockGcsObject) -> serde_json::Value {
    serde_json::json!({
        "name": key,
        "size": obj.data.len().to_string(),
        "etag": obj.etag,
        "generation": obj.generation.to_string(),
        "updated": "2026-04-10T12:00:00.000Z",
    })
}

fn handle_mock_gcs_conn(mut stream: std::net::TcpStream, state: Arc<Mutex<MockGcsState>>) {
    let Some((method, path, query, headers, body)) = read_http_request(&mut stream) else {
        return;
    };
    let params = parse_query(&query);

    let injected = {
        let mut st = state.lock().unwrap();
        st.recorded.push(RecordedHttpReq {
            path: path.clone(),
            query: query.clone(),
            headers: headers.clone(),
        });
        st.injected_statuses.pop_front()
    };

    if let Some(status) = injected {
        let body = format!(r#"{{"error":{{"code":{status},"message":"injected"}}}}"#);
        write_http_response(
            &mut stream,
            status,
            "Injected",
            &[("Content-Type", "application/json".into())],
            body.as_bytes(),
        );
        return;
    }

    // 1. Upload endpoint: POST /upload/storage/v1/b/{bucket}/o
    if method == "POST" && path.starts_with("/upload/storage/v1/b/") && path.ends_with("/o") {
        let upload_type = params.get("uploadType").map(String::as_str).unwrap_or("");
        let name = params.get("name").cloned().unwrap_or_default();
        let if_gen = params
            .get("ifGenerationMatch")
            .and_then(|s| s.parse::<u64>().ok());
        let kms = params.get("kmsKeyName").cloned();
        let if_match = headers.get("if-match").map(String::as_str);

        if upload_type == "media" || upload_type == "multipart" {
            let (obj_name, obj_body) = if upload_type == "multipart" {
                let ct = headers
                    .get("content-type")
                    .map(String::as_str)
                    .unwrap_or("");
                let boundary = ct
                    .split("boundary=")
                    .nth(1)
                    .unwrap_or("")
                    .trim()
                    .trim_matches('"');
                let delim = format!("--{boundary}\r\n");
                let close = format!("\r\n--{boundary}--");
                let rest = body
                    .strip_prefix(delim.as_bytes())
                    .expect("multipart opening boundary");
                let sep = format!("\r\n--{boundary}\r\n");
                let split_at = rest
                    .windows(sep.len())
                    .position(|w| w == sep.as_bytes())
                    .expect("multipart part separator");
                let meta_part = &rest[..split_at];
                let data_part_with_close = &rest[split_at + sep.len()..];
                let close_at = data_part_with_close
                    .windows(close.len())
                    .position(|w| w == close.as_bytes())
                    .expect("multipart closing boundary");
                let data_part = &data_part_with_close[..close_at];
                let meta_hdr_end = meta_part
                    .windows(4)
                    .position(|w| w == b"\r\n\r\n")
                    .expect("metadata headers");
                let meta_json: serde_json::Value =
                    serde_json::from_slice(&meta_part[meta_hdr_end + 4..])
                        .expect("valid multipart JSON metadata");
                let parsed_name = meta_json["name"]
                    .as_str()
                    .expect("multipart metadata name")
                    .to_string();
                let data_hdr_end = data_part
                    .windows(4)
                    .position(|w| w == b"\r\n\r\n")
                    .expect("data headers");
                (parsed_name, data_part[data_hdr_end + 4..].to_vec())
            } else {
                (name, body)
            };
            let mut st = state.lock().unwrap();
            match st.put_with_cond(&obj_name, obj_body, if_gen, if_match, kms) {
                Ok(obj) => {
                    let json = obj_meta_json(&obj_name, &obj).to_string();
                    write_http_response(
                        &mut stream,
                        200,
                        "OK",
                        &[
                            ("Content-Type", "application/json".into()),
                            ("ETag", obj.etag),
                            ("x-goog-generation", obj.generation.to_string()),
                        ],
                        json.as_bytes(),
                    );
                }
                Err(code) => {
                    write_http_response(&mut stream, code, "Precondition Failed", &[], b"{}");
                }
            }
            return;
        }

        if upload_type == "resumable" {
            let mut st = state.lock().unwrap();
            let sid = st.next_session;
            st.next_session += 1;
            let id = format!("sess-{sid}");
            st.sessions.insert(
                id.clone(),
                MockResumableSession {
                    key: name,
                    condition_gen: if_gen,
                    kms_key_name: kms,
                    buf: Vec::new(),
                },
            );
            write_http_response(
                &mut stream,
                200,
                "OK",
                &[("Location", format!("/upload/resumable/{id}"))],
                b"",
            );
            return;
        }
    }

    // 2. Resumable upload chunk / abort: /upload/resumable/{id}
    if let Some(id) = path.strip_prefix("/upload/resumable/") {
        if method == "DELETE" {
            state.lock().unwrap().sessions.remove(id);
            write_http_response(&mut stream, 499, "Client Closed Request", &[], b"");
            return;
        }
        if method == "PUT" {
            let cr = headers.get("content-range").cloned().unwrap_or_default();
            // `bytes start-end/total`
            let (range_part, total_part) = cr
                .strip_prefix("bytes ")
                .and_then(|s| s.split_once('/'))
                .unwrap_or(("0-0", "0"));
            let (_, end_str) = range_part.split_once('-').unwrap_or(("0", "0"));
            let end_incl: u64 = end_str.parse().unwrap_or(0);
            let total: u64 = total_part.parse().unwrap_or(0);

            let mut st = state.lock().unwrap();
            let Some(sess) = st.sessions.get_mut(id) else {
                write_http_response(&mut stream, 404, "Not Found", &[], b"");
                return;
            };
            sess.buf.extend_from_slice(&body);
            if end_incl + 1 < total {
                write_http_response(
                    &mut stream,
                    308,
                    "Resume Incomplete",
                    &[("Range", format!("bytes=0-{end_incl}"))],
                    b"",
                );
                return;
            }
            let sess = st.sessions.remove(id).unwrap();
            match st.put_with_cond(
                &sess.key,
                sess.buf,
                sess.condition_gen,
                None,
                sess.kms_key_name,
            ) {
                Ok(obj) => {
                    let json = obj_meta_json(&sess.key, &obj).to_string();
                    write_http_response(
                        &mut stream,
                        200,
                        "OK",
                        &[
                            ("Content-Type", "application/json".into()),
                            ("ETag", obj.etag),
                            ("x-goog-generation", obj.generation.to_string()),
                        ],
                        json.as_bytes(),
                    );
                }
                Err(code) => {
                    write_http_response(&mut stream, code, "Precondition Failed", &[], b"{}");
                }
            }
            return;
        }
    }

    // 3. Rewrite (server-side copy): POST /storage/v1/b/{b}/o/{src}/rewriteTo/b/{b}/o/{dst}
    if method == "POST" && path.contains("/rewriteTo/") {
        let Some((left, right)) = path.split_once("/rewriteTo/") else {
            write_http_response(&mut stream, 400, "Bad Request", &[], b"");
            return;
        };
        let src_enc = left.rsplit("/o/").next().unwrap_or("");
        let dst_enc = right.rsplit("/o/").next().unwrap_or("");
        let src = percent_decode(src_enc);
        let dst = percent_decode(dst_enc);
        let kms = params.get("destinationKmsKeyName").cloned();

        let mut st = state.lock().unwrap();
        let Some(src_data) = st.current(&src).map(|o| o.data.clone()) else {
            write_http_response(&mut stream, 404, "Not Found", &[], b"{}");
            return;
        };
        if st.multi_step_rewrite && !params.contains_key("rewriteToken") {
            let resp = serde_json::json!({
                "done": false,
                "rewriteToken": "rw-step-2",
            })
            .to_string();
            write_http_response(
                &mut stream,
                200,
                "OK",
                &[("Content-Type", "application/json".into())],
                resp.as_bytes(),
            );
            return;
        }
        let obj = st.put_with_cond(&dst, src_data, None, None, kms).unwrap();
        let resp = serde_json::json!({
            "done": true,
            "resource": obj_meta_json(&dst, &obj),
        })
        .to_string();
        write_http_response(
            &mut stream,
            200,
            "OK",
            &[("Content-Type", "application/json".into())],
            resp.as_bytes(),
        );
        return;
    }

    // 4. List objects: GET /storage/v1/b/{bucket}/o
    if method == "GET" && path.starts_with("/storage/v1/b/") && path.ends_with("/o") {
        let prefix = params.get("prefix").cloned().unwrap_or_default();
        let delimiter = params.get("delimiter").cloned();
        let versions = params.get("versions").map(String::as_str) == Some("true");
        let start: usize = params
            .get("pageToken")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);

        let st = state.lock().unwrap();
        enum Row {
            Item(serde_json::Value),
            Prefix(String),
        }
        let mut rows = Vec::new();
        let mut seen_cp = BTreeSet::new();
        for (key, list) in &st.history {
            if !key.starts_with(&prefix) {
                continue;
            }
            if versions {
                for obj in list {
                    rows.push(Row::Item(obj_meta_json(key, obj)));
                }
                continue;
            }
            let Some(obj) = list.last().filter(|o| o.live) else {
                continue;
            };
            if let Some(ref d) = delimiter {
                let rest = &key[prefix.len()..];
                if let Some(pos) = rest.find(d.as_str()) {
                    let cp = format!("{}{}", prefix, &rest[..pos + d.len()]);
                    if seen_cp.insert(cp.clone()) {
                        rows.push(Row::Prefix(cp));
                    }
                    continue;
                }
            }
            rows.push(Row::Item(obj_meta_json(key, obj)));
        }
        let total = rows.len();
        let end = (start + st.page_size).min(total);
        let mut items = Vec::new();
        let mut prefixes = Vec::new();
        for row in rows.into_iter().skip(start).take(end - start) {
            match row {
                Row::Item(v) => items.push(v),
                Row::Prefix(p) => prefixes.push(p),
            }
        }
        let mut body = serde_json::json!({
            "items": items,
            "prefixes": prefixes,
        });
        if end < total {
            body["nextPageToken"] = serde_json::Value::String(end.to_string());
        }
        let text = body.to_string();
        write_http_response(
            &mut stream,
            200,
            "OK",
            &[("Content-Type", "application/json".into())],
            text.as_bytes(),
        );
        return;
    }

    // 5. Single object GET / DELETE: /storage/v1/b/{bucket}/o/{object}
    if let Some((_, obj_enc)) = path.split_once("/o/") {
        let key = percent_decode(obj_enc);
        if method == "DELETE" {
            let gen = params.get("generation").and_then(|s| s.parse::<u64>().ok());
            let mut st = state.lock().unwrap();
            let existed = if let Some(target_gen) = gen {
                if let Some(list) = st.history.get_mut(&key) {
                    let before = list.len();
                    list.retain(|o| o.generation != target_gen);
                    let removed = list.len() != before;
                    if list.is_empty() {
                        st.history.remove(&key);
                    }
                    removed
                } else {
                    false
                }
            } else if let Some(list) = st.history.get_mut(&key) {
                if let Some(last) = list.last_mut().filter(|o| o.live) {
                    last.live = false;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            if existed {
                write_http_response(&mut stream, 204, "No Content", &[], b"");
            } else {
                write_http_response(&mut stream, 404, "Not Found", &[], b"{}");
            }
            return;
        }

        if method == "GET" {
            let st = state.lock().unwrap();
            let Some(obj) = st.current(&key) else {
                write_http_response(&mut stream, 404, "Not Found", &[], b"{}");
                return;
            };
            if let Some(want_gen) = params
                .get("ifGenerationMatch")
                .and_then(|s| s.parse::<u64>().ok())
            {
                if obj.generation != want_gen {
                    write_http_response(&mut stream, 412, "Precondition Failed", &[], b"{}");
                    return;
                }
            }
            if let Some(want_etag) = headers.get("if-match") {
                if obj.etag != *want_etag {
                    write_http_response(&mut stream, 412, "Precondition Failed", &[], b"{}");
                    return;
                }
            }
            if params.get("alt").map(String::as_str) != Some("media") {
                let json = obj_meta_json(&key, obj).to_string();
                write_http_response(
                    &mut stream,
                    200,
                    "OK",
                    &[("Content-Type", "application/json".into())],
                    json.as_bytes(),
                );
                return;
            }
            let total = obj.data.len();
            if let Some(range_hdr) = headers.get("range") {
                let (s_str, e_str) = range_hdr
                    .strip_prefix("bytes=")
                    .and_then(|r| r.split_once('-'))
                    .unwrap_or(("0", "0"));
                let start: usize = s_str.parse().unwrap_or(0);
                let end_incl: usize = e_str.parse().unwrap_or(total.saturating_sub(1));
                if start >= total {
                    write_http_response(
                        &mut stream,
                        416,
                        "Range Not Satisfiable",
                        &[("Content-Range", format!("bytes */{total}"))],
                        b"",
                    );
                    return;
                }
                let clamped_end = end_incl.min(total - 1);
                let slice = &obj.data[start..=clamped_end];
                write_http_response(
                    &mut stream,
                    206,
                    "Partial Content",
                    &[
                        (
                            "Content-Range",
                            format!("bytes {start}-{clamped_end}/{total}"),
                        ),
                        ("ETag", obj.etag.clone()),
                        ("x-goog-generation", obj.generation.to_string()),
                    ],
                    slice,
                );
            } else {
                write_http_response(
                    &mut stream,
                    200,
                    "OK",
                    &[
                        ("ETag", obj.etag.clone()),
                        ("x-goog-generation", obj.generation.to_string()),
                    ],
                    &obj.data,
                );
            }
            return;
        }
    }

    write_http_response(&mut stream, 404, "Not Found", &[], b"{}");
}

// ─── Unit & Mock-HTTP Tests (Always Run in `cargo test`) ────────────────────

#[test]
fn in_memory_object_store_conformance() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let store: Arc<dyn ObjectStore> =
        Arc::new(InMemoryObjectStore::with_page_size("mem-bucket", 2));
    rt.block_on(run_conformance_suite(
        store,
        "conf",
        true,
        true,
        true,
        140 * 1024,
    ));
}

#[test]
fn gcs_mock_server_conformance_suite_and_metrics() {
    static COUNTS: S3RequestCounts = S3RequestCounts::new();
    let srv = MockGcsServer::start(2);
    let store: Arc<dyn ObjectStore> = Arc::new(srv.store("kosha", &COUNTS));
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(run_conformance_suite(
        Arc::clone(&store),
        "kosha/acme/docs",
        true,
        true,
        true,
        140 * 1024,
    ));

    // Verify resumable 308 upload & multi-step rewrite actually crossed the wire.
    let st = srv.state.lock().unwrap();
    assert!(
        st.recorded
            .iter()
            .any(|r| r.query.contains("uploadType=resumable")),
        "expected resumable upload session initiation"
    );
    assert!(
        st.recorded
            .iter()
            .any(|r| r.path.contains("/rewriteTo/") && r.query.contains("rewriteToken=rw-step-2")),
        "expected multi-step GCS rewriteToken loop"
    );
    assert!(COUNTS.total_requests() > 0);
    assert!(COUNTS.bytes("put", Component::Segment) > 0);
    assert!(COUNTS.bytes("get", Component::Segment) > 0);
}

#[test]
fn gcs_error_mapping_and_retry_with_backoff() {
    static COUNTS: S3RequestCounts = S3RequestCounts::new();
    let srv = MockGcsServer::start(100);
    let store = srv.store("p", &COUNTS);
    let rt = tokio::runtime::Runtime::new().unwrap();

    rt.block_on(async {
        // 1. 404 NotFound -> not retried (1 attempt).
        srv.state.lock().unwrap().recorded.clear();
        let err = store
            .get_bytes("p/missing", GetOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(err, ObjectStoreError::NotFound(_)), "{err:?}");
        assert_eq!(srv.state.lock().unwrap().recorded.len(), 1);

        // 2. 412 PreconditionFailed -> not retried (1 attempt).
        srv.state.lock().unwrap().injected_statuses.push_back(412);
        srv.state.lock().unwrap().recorded.clear();
        let err = store
            .put_bytes(
                "p/x",
                b"v".to_vec(),
                PutOptions {
                    condition: PutCondition::IfAbsent,
                    sse: None,
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, ObjectStoreError::PreconditionFailed(_)),
            "{err:?}"
        );
        assert_eq!(srv.state.lock().unwrap().recorded.len(), 1);

        // 3. 429 then 503 then 200 -> retried with backoff and succeeds on 3rd attempt.
        {
            let mut st = srv.state.lock().unwrap();
            st.recorded.clear();
            st.injected_statuses.extend([429, 503]);
        }
        let ok = store
            .put_bytes("p/retry-ok", b"hello".to_vec(), PutOptions::default())
            .await
            .expect("should succeed after 429 + 503");
        assert!(ok.generation.is_some());
        assert_eq!(srv.state.lock().unwrap().recorded.len(), 3);

        // 4. Pure 429 x 4 -> Transient with maybe_applied = false (refused before acting).
        {
            let mut st = srv.state.lock().unwrap();
            st.recorded.clear();
            st.injected_statuses.extend([429, 429, 429, 429]);
        }
        let err = store
            .put_bytes("p/throttled", b"hello".to_vec(), PutOptions::default())
            .await
            .unwrap_err();
        assert_eq!(srv.state.lock().unwrap().recorded.len(), 4);
        assert!(
            matches!(
                err,
                ObjectStoreError::Transient {
                    maybe_applied: false,
                    ..
                }
            ),
            "429-only must report maybe_applied=false: {err:?}"
        );

        // 5. 500 followed by 429 x 3 -> Transient with maybe_applied = true (earlier 500 may have applied!).
        {
            let mut st = srv.state.lock().unwrap();
            st.recorded.clear();
            st.injected_statuses.extend([500, 429, 429, 429]);
        }
        let err = store
            .put_bytes("p/ambiguous", b"hello".to_vec(), PutOptions::default())
            .await
            .unwrap_err();
        assert_eq!(srv.state.lock().unwrap().recorded.len(), 4);
        assert!(
            matches!(
                err,
                ObjectStoreError::Transient {
                    maybe_applied: true,
                    ..
                }
            ),
            "500 followed by 429 must preserve maybe_applied=true: {err:?}"
        );

        // 6. 403 Forbidden -> Permanent, never retried (1 attempt).
        {
            let mut st = srv.state.lock().unwrap();
            st.recorded.clear();
            st.injected_statuses.push_back(403);
        }
        let err = store
            .get_bytes("p/retry-ok", GetOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(err, ObjectStoreError::Permanent(_)), "{err:?}");
        assert_eq!(srv.state.lock().unwrap().recorded.len(), 1);
    });

    assert!(COUNTS.requests(Op::Put, Component::Other, Outcome::Transient) >= 6);
}

#[test]
fn gcs_cmek_kms_key_sent_on_upload_and_rewrite() {
    static COUNTS: S3RequestCounts = S3RequestCounts::new();
    let srv = MockGcsServer::start(100);
    let store = srv.store("p", &COUNTS);
    let kms_key = "projects/p/locations/us/keyRings/r/cryptoKeys/k";
    let sse = Some(ObjectSse {
        algorithm: aws_sdk_s3::types::ServerSideEncryption::AwsKms,
        kms_key_id: Some(kms_key.into()),
        bucket_key_enabled: None,
    });
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        store
            .put_bytes(
                "p/acme/ns/seg/a.bin",
                b"secret".to_vec(),
                PutOptions {
                    condition: PutCondition::None,
                    sse: sse.clone(),
                },
            )
            .await
            .unwrap();
        store
            .copy("p/acme/ns/seg/a.bin", "p/acme/ns/seg/b.bin", 6, sse)
            .await
            .unwrap();
    });
    let st = srv.state.lock().unwrap();
    assert_eq!(
        st.current("p/acme/ns/seg/a.bin")
            .unwrap()
            .kms_key_name
            .as_deref(),
        Some(kms_key)
    );
    assert_eq!(
        st.current("p/acme/ns/seg/b.bin")
            .unwrap()
            .kms_key_name
            .as_deref(),
        Some(kms_key)
    );
}

/// Integration-style test on real `GcsObjectStore`: two (and 12) concurrent
/// writers racing a conditional create (`IfAbsent`) and a conditional CAS
/// manifest publish (`IfGenerationMatch`) on GCS -> **exactly one wins**!
async fn run_writer_fencing_test(store: Arc<dyn ObjectStore>, prefix: &str) {
    use kosha_write::object_wal::ObjectWalStore;

    // 1. 12 writers racing initial creation (ifGenerationMatch=0).
    let key = format!("{prefix}/_manifest/current.json");
    let _ = store.delete(&key).await;
    let barrier = Arc::new(tokio::sync::Barrier::new(12));
    let mut set = tokio::task::JoinSet::new();
    for writer_id in 0..12usize {
        let store = Arc::clone(&store);
        let key = key.clone();
        let barrier = Arc::clone(&barrier);
        set.spawn(async move {
            barrier.wait().await;
            let payload = format!(r#"{{"version":1,"writer":"w{writer_id}"}}"#).into_bytes();
            let res = store
                .put_bytes(
                    &key,
                    payload,
                    PutOptions {
                        condition: PutCondition::IfAbsent,
                        sse: None,
                    },
                )
                .await;
            (writer_id, res)
        });
    }
    let mut winners = Vec::new();
    let mut losers = 0usize;
    while let Some(joined) = set.join_next().await {
        let (wid, res) = joined.unwrap();
        match res {
            Ok(put) => winners.push((wid, put)),
            Err(ObjectStoreError::PreconditionFailed(_)) => losers += 1,
            Err(other) => panic!("unexpected error in fencing race: {other:?}"),
        }
    }
    assert_eq!(
        winners.len(),
        1,
        "exactly one writer must win initial create"
    );
    assert_eq!(losers, 11);

    // 2. 12 writers racing CAS update on winning generation (ifGenerationMatch=<gen>).
    let gen1 = winners[0].1.generation.expect("winning generation");
    let barrier = Arc::new(tokio::sync::Barrier::new(12));
    let mut set = tokio::task::JoinSet::new();
    for writer_id in 0..12usize {
        let store = Arc::clone(&store);
        let key = key.clone();
        let barrier = Arc::clone(&barrier);
        set.spawn(async move {
            barrier.wait().await;
            let payload = format!(r#"{{"version":2,"writer":"w{writer_id}"}}"#).into_bytes();
            let res = store
                .put_bytes(
                    &key,
                    payload,
                    PutOptions {
                        condition: PutCondition::IfGenerationMatch(gen1),
                        sse: None,
                    },
                )
                .await;
            (writer_id, res)
        });
    }
    let mut cas_winners = Vec::new();
    let mut cas_losers = 0usize;
    while let Some(joined) = set.join_next().await {
        let (wid, res) = joined.unwrap();
        match res {
            Ok(put) => cas_winners.push((wid, put)),
            Err(ObjectStoreError::PreconditionFailed(_)) => cas_losers += 1,
            Err(other) => panic!("unexpected error in CAS fencing race: {other:?}"),
        }
    }
    assert_eq!(
        cas_winners.len(),
        1,
        "exactly one writer must win CAS publish"
    );
    assert_eq!(cas_losers, 11);

    let final_bytes = store
        .get_bytes(&key, GetOptions::default())
        .await
        .unwrap()
        .bytes;
    let want = format!(r#"{{"version":2,"writer":"w{}"}}"#, cas_winners[0].0);
    assert_eq!(String::from_utf8(final_bytes).unwrap(), want);

    // 3. ObjectWalStore::verify_conditional_put over S3WalBackend backed by GCS.
    let wal_backend = Arc::new(
        S3WalBackend::from_store(
            Arc::clone(&store),
            prefix.to_string(),
            None,
            Duration::from_secs(10),
        )
        .unwrap(),
    );
    let wal = ObjectWalStore::new(wal_backend, "gcs-fence-writer").unwrap();
    tokio::task::spawn_blocking(move || wal.verify_conditional_put())
        .await
        .unwrap()
        .expect("GCS WAL verify_conditional_put must succeed");

    let _ = store.delete(&key).await;
}

#[test]
fn gcs_writer_fencing_concurrent_manifest_and_wal_race() {
    static COUNTS: S3RequestCounts = S3RequestCounts::new();
    let srv = MockGcsServer::start(100);
    let store: Arc<dyn ObjectStore> = Arc::new(srv.store("kosha", &COUNTS));
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(run_writer_fencing_test(store, "kosha/fence"));
}

/// Cold-read spans parity: builds a real Kosha segment, uploads via `S3Storage`
/// to GCS and a reference store, wipes both local disks, issues ranged GETs
/// (`read_ranges` + `S3RangeClient::fetch_remote`) + full `read_many` hydration,
/// and verifies byte-for-byte parity.
fn run_cold_read_spans_parity_test(gcs_store: Arc<dyn ObjectStore>, prefix: &str) {
    use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};

    let base_dir = std::env::temp_dir().join(format!("kosha-gcs-cold-parity-{}", unique_tag()));
    let gcs_local = base_dir.join("gcs");
    let ref_local = base_dir.join("ref");
    let seg_rel = std::path::PathBuf::from("acme/docs/docs-000001");

    // Build one canonical segment and copy it identically to both local roots
    // (avoiding any timestamp difference in `footer.json` between two builds).
    let gcs_seg_dir = gcs_local.join(&seg_rel);
    let mut w =
        kosha_segment::SegmentWriter::new(SegmentId("docs-000001".into()), gcs_seg_dir.clone());
    for i in 0..80u32 {
        w.add_document(
            DocumentId(format!("doc-{i:04}")),
            vec![
                Field::text(
                    "body",
                    format!(
                        "multicloud object storage segment cold read span test document {i} alpha beta gamma"
                    ),
                ),
                Field::keyword("category", format!("cat-{}", i % 5)),
                Field::integer("rank", i64::from(i)),
                Field::vector("emb", vec![(i as f32) * 0.01, 1.0, 0.5, -0.25]),
            ],
        );
    }
    w.finalize(Bm25Params::default()).unwrap();

    let ref_seg_dir = ref_local.join(&seg_rel);
    std::fs::create_dir_all(&ref_seg_dir).unwrap();
    for entry in std::fs::read_dir(&gcs_seg_dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            std::fs::copy(entry.path(), ref_seg_dir.join(entry.file_name())).unwrap();
        }
    }

    let ref_store: Arc<dyn ObjectStore> = Arc::new(InMemoryObjectStore::new("ref-bucket"));
    let gcs_storage = S3Storage::from_object_store(
        gcs_local.clone(),
        Arc::clone(&gcs_store),
        prefix.to_string(),
        None,
        SseConfig::default(),
    )
    .unwrap();
    let ref_storage = S3Storage::from_object_store(
        ref_local.clone(),
        Arc::clone(&ref_store),
        prefix.to_string(),
        None,
        SseConfig::default(),
    )
    .unwrap();

    gcs_storage.sync_segment_dir(&seg_rel).unwrap();
    ref_storage.sync_segment_dir(&seg_rel).unwrap();

    assert!(matches!(
        gcs_storage.segment_durability("acme/docs/docs-000001"),
        crate::segment_commit::Durability::Committed
    ));

    // Discover uploaded files & sizes, then wipe both local caches (cold pod).
    let mut files = gcs_storage
        .list_remote_with_sizes("acme/docs/docs-000001")
        .unwrap();
    files.sort();
    let mut ref_files = ref_storage
        .list_remote_with_sizes("acme/docs/docs-000001")
        .unwrap();
    ref_files.sort();
    assert_eq!(
        files, ref_files,
        "uploaded segment file lists & sizes must match"
    );

    std::fs::remove_dir_all(&gcs_local).unwrap();
    std::fs::remove_dir_all(&ref_local).unwrap();
    std::fs::create_dir_all(&gcs_local).unwrap();
    std::fs::create_dir_all(&ref_local).unwrap();

    // Cold ranged reads across every non-empty segment file (header, middle, tail).
    let mut ranges = Vec::new();
    for (name, size) in &files {
        if *size == 0 {
            continue;
        }
        let path = format!("acme/docs/docs-000001/{name}");
        ranges.push((path.clone(), 0, (*size).min(64)));
        if *size > 128 {
            ranges.push((path.clone(), *size / 2, (*size - *size / 2).min(96)));
            ranges.push((path, size.saturating_sub(32), 64)); // tests tail clamp past EOF!
        }
    }
    let req_gcs = Arc::new(RequestHydration::new(u64::MAX));
    let req_ref = Arc::new(RequestHydration::new(u64::MAX));
    let gcs_spans = gcs_storage.read_ranges(&ranges, 8, None, &req_gcs);
    let ref_spans = ref_storage.read_ranges(&ranges, 8, None, &req_ref);
    assert_eq!(gcs_spans.len(), ref_spans.len());
    for (idx, (g, r)) in gcs_spans.into_iter().zip(ref_spans).enumerate() {
        let gb = g.unwrap_or_else(|e| panic!("GCS span {idx} ({:?}) failed: {e}", ranges[idx]));
        let rb = r.unwrap_or_else(|e| panic!("Ref span {idx} ({:?}) failed: {e}", ranges[idx]));
        assert_eq!(gb, rb, "span {idx} ({:?}) byte mismatch", ranges[idx]);
    }

    // Also test S3RangeClient::fetch_remote directly.
    let rc_gcs = gcs_storage.range_client();
    let rc_ref = ref_storage.range_client();
    let (sample_path, sample_off, sample_len) = &ranges[0];
    let a = gcs_storage
        .block_on(rc_gcs.fetch_remote(sample_path, *sample_off, *sample_len, None, &req_gcs))
        .unwrap();
    let b = ref_storage
        .block_on(rc_ref.fetch_remote(sample_path, *sample_off, *sample_len, None, &req_ref))
        .unwrap();
    assert_eq!(a, b);

    // Full cold hydration via read_many (streaming download_parts) produces identical segment files.
    let all_paths: Vec<String> = files
        .iter()
        .map(|(n, _)| format!("acme/docs/docs-000001/{n}"))
        .collect();
    let res_g = gcs_storage.read_many(&all_paths, 8, None, &req_gcs);
    let res_r = ref_storage.read_many(&all_paths, 8, None, &req_ref);
    assert!(res_g.iter().all(|(_, r)| r.is_ok()));
    assert!(res_r.iter().all(|(_, r)| r.is_ok()));
    for path in &all_paths {
        assert_eq!(
            std::fs::read(gcs_local.join(path)).unwrap(),
            std::fs::read(ref_local.join(path)).unwrap(),
            "hydrated file mismatch: {path}"
        );
    }

    // Clean up remote prefix via erase_prefix (versioned erasure on GCS!).
    let erased = gcs_storage.erase_prefix("acme/docs").unwrap();
    assert!(erased >= files.len());
    assert_eq!(gcs_storage.count_erasure_page("acme/docs").unwrap(), 0);
    let _ = std::fs::remove_dir_all(&base_dir);
}

#[test]
fn gcs_cold_read_spans_match_s3_byte_for_byte() {
    static COUNTS: S3RequestCounts = S3RequestCounts::new();
    let srv = MockGcsServer::start(100);
    let store: Arc<dyn ObjectStore> = Arc::new(srv.store("kosha", &COUNTS));
    run_cold_read_spans_parity_test(store, "kosha");
}

// ─── GCP ADC, Workload Identity & V4 Signed URL Tests ───────────────────────

#[test]
fn gcs_auth_metadata_server_workload_identity_and_401_refresh() {
    let token_hits = Arc::new(AtomicUsize::new(0));
    let meta_hits = Arc::clone(&token_hits);
    let meta_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let meta_addr = meta_listener.local_addr().unwrap();

    std::thread::spawn(move || {
        for mut stream in meta_listener.incoming().flatten() {
            let Some((method, path, _query, headers, _body)) = read_http_request(&mut stream)
            else {
                continue;
            };
            assert_eq!(method, "GET");
            assert_eq!(
                headers.get("metadata-flavor").map(String::as_str),
                Some("Google"),
                "GKE Workload Identity metadata requests must send Metadata-Flavor: Google"
            );
            assert!(
                path.ends_with("/instance/service-accounts/default/token"),
                "unexpected metadata path: {path}"
            );
            let n = meta_hits.fetch_add(1, Ordering::SeqCst) + 1;
            let body = format!(
                r#"{{"access_token":"wi-token-{n}","expires_in":3600,"token_type":"Bearer"}}"#
            );
            write_http_response(
                &mut stream,
                200,
                "OK",
                &[("Content-Type", "application/json".into())],
                body.as_bytes(),
            );
        }
    });

    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let auth = Arc::new(
        GcsAuth::from_lookup(false, http, |name| match name {
            "GCE_METADATA_HOST" => Some(meta_addr.to_string()),
            _ => None,
        })
        .unwrap(),
    );

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        // 16 concurrent callers share one single-flight token fetch.
        let mut set = tokio::task::JoinSet::new();
        for _ in 0..16 {
            let auth = Arc::clone(&auth);
            set.spawn(async move { auth.bearer_token().await.unwrap() });
        }
        while let Some(res) = set.join_next().await {
            assert_eq!(res.unwrap().as_deref(), Some("wi-token-1"));
        }
        assert_eq!(token_hits.load(Ordering::SeqCst), 1);

        // Now exercise real 401 refresh through GcsObjectStore!
        static COUNTS: S3RequestCounts = S3RequestCounts::new();
        let srv = MockGcsServer::start(100);
        srv.state.lock().unwrap().injected_statuses.push_back(401);
        let store = GcsObjectStore::with_auth(
            "b".into(),
            "".into(),
            srv.endpoint.clone(),
            Arc::clone(&auth),
            GetTimeouts::default(),
            &COUNTS,
        )
        .unwrap()
        .with_test_tuning(64 * 1024, 32 * 1024, Duration::from_millis(5));

        store
            .put_bytes("k1", b"ok".to_vec(), PutOptions::default())
            .await
            .expect("should refresh token on 401 and succeed");
        assert_eq!(token_hits.load(Ordering::SeqCst), 2);
        let st = srv.state.lock().unwrap();
        assert_eq!(st.recorded.len(), 2);
        assert_eq!(
            st.recorded[0]
                .headers
                .get("authorization")
                .map(String::as_str),
            Some("Bearer wi-token-1")
        );
        assert_eq!(
            st.recorded[1]
                .headers
                .get("authorization")
                .map(String::as_str),
            Some("Bearer wi-token-2")
        );
    });
}

#[test]
fn gcs_auth_service_account_rs256_jwt_and_v4_signed_url() {
    // Generate a real RSA-2048 key and wrap its PKCS#8 DER in PEM.
    let pair = RsaKeyPair::generate(aws_lc_rs::rsa::KeySize::Rsa2048).unwrap();
    let pkcs8_der = pair.as_der().unwrap();
    let pub_der = pair.public_key().as_ref().to_vec();
    let b64 = B64_STD.encode(pkcs8_der.as_ref());
    let pem = format!("-----BEGIN PRIVATE KEY-----\n{b64}\n-----END PRIVATE KEY-----\n");

    let oauth_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let oauth_addr = oauth_listener.local_addr().unwrap();
    let verified_jwt = Arc::new(AtomicU64::new(0));
    let verified_clone = Arc::clone(&verified_jwt);
    let pub_for_srv = pub_der.clone();

    std::thread::spawn(move || {
        for mut stream in oauth_listener.incoming().flatten() {
            let Some((method, _path, _query, _headers, body)) = read_http_request(&mut stream)
            else {
                continue;
            };
            assert_eq!(method, "POST");
            let form: BTreeMap<String, String> = form_urlencoded::parse(&body)
                .map(|(k, v)| (k.into_owned(), v.into_owned()))
                .collect();
            assert_eq!(
                form.get("grant_type").map(String::as_str),
                Some("urn:ietf:params:oauth:grant-type:jwt-bearer")
            );
            let jwt = form.get("assertion").expect("JWT assertion");
            let mut parts = jwt.split('.');
            let h = parts.next().unwrap();
            let c = parts.next().unwrap();
            let s = parts.next().unwrap();
            assert!(parts.next().is_none());
            let sig = URL_SAFE_NO_PAD.decode(s).unwrap();
            let msg = format!("{h}.{c}");
            UnparsedPublicKey::new(&RSA_PKCS1_2048_8192_SHA256, &pub_for_srv)
                .verify(msg.as_bytes(), &sig)
                .expect("RS256 JWT signature must verify");
            verified_clone.fetch_add(1, Ordering::SeqCst);

            let resp = r#"{"access_token":"sa-token-xyz","expires_in":3600}"#;
            write_http_response(
                &mut stream,
                200,
                "OK",
                &[("Content-Type", "application/json".into())],
                resp.as_bytes(),
            );
        }
    });

    let sa_json = serde_json::json!({
        "type": "service_account",
        "client_email": "kosha@example-project.iam.gserviceaccount.com",
        "private_key": pem,
        "private_key_id": "key-123",
        "token_uri": format!("http://{oauth_addr}/token"),
    })
    .to_string();
    let source = parse_credentials_json(&sa_json).expect("parse service_account");

    // Verify deterministic V4 Signed URL generation & signature.
    if let CredentialSource::ServiceAccount(ref sa) = source {
        let signed = sign_v4_get_url_at(
            sa,
            "https://storage.googleapis.com",
            "my-bucket",
            "kosha/_exports/acme/e1/part-0.jsonl.gz",
            900,
            1_775_835_045,
        )
        .expect("sign_v4_get_url");
        assert!(signed.starts_with(
            "https://storage.googleapis.com/my-bucket/kosha/_exports/acme/e1/part-0.jsonl.gz?"
        ));
        assert!(signed.contains("X-Goog-Algorithm=GOOG4-RSA-SHA256"));
        assert!(signed.contains("X-Goog-Date=20260410T153045Z"));
        assert!(signed.contains("X-Goog-Expires=900"));
        assert!(signed.contains("X-Goog-SignedHeaders=host"));
        assert!(signed.contains("X-Goog-Signature="));
    } else {
        panic!("expected ServiceAccount");
    }

    let http = reqwest::Client::new();
    let auth = GcsAuth::new(source, http);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let tok = rt.block_on(auth.bearer_token()).unwrap();
    assert_eq!(tok.as_deref(), Some("sa-token-xyz"));
    assert_eq!(verified_jwt.load(Ordering::SeqCst), 1);
}

#[test]
fn gcs_auth_authorized_user_and_external_account_wif() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let Some((_method, path, _query, _headers, body)) = read_http_request(&mut stream)
            else {
                continue;
            };
            if path == "/refresh" {
                let form: BTreeMap<String, String> = form_urlencoded::parse(&body)
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect();
                assert_eq!(
                    form.get("grant_type").map(String::as_str),
                    Some("refresh_token")
                );
                assert_eq!(form.get("refresh_token").map(String::as_str), Some("r-123"));
                let resp = r#"{"access_token":"user-tok","expires_in":3600}"#;
                write_http_response(&mut stream, 200, "OK", &[], resp.as_bytes());
            } else if path == "/sts" {
                let form: BTreeMap<String, String> = form_urlencoded::parse(&body)
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect();
                assert_eq!(
                    form.get("subject_token").map(String::as_str),
                    Some("k8s-oidc-jwt")
                );
                let resp = r#"{"access_token":"sts-tok","expires_in":3600}"#;
                write_http_response(&mut stream, 200, "OK", &[], resp.as_bytes());
            } else if path == "/impersonate" {
                let resp = r#"{"accessToken":"impersonated-tok"}"#;
                write_http_response(&mut stream, 200, "OK", &[], resp.as_bytes());
            }
        }
    });

    let rt = tokio::runtime::Runtime::new().unwrap();
    let http = reqwest::Client::new();

    // 1. authorized_user
    let au_json = serde_json::json!({
        "type": "authorized_user",
        "client_id": "cid",
        "client_secret": "csec",
        "refresh_token": "r-123",
        "token_uri": format!("http://{addr}/refresh"),
    })
    .to_string();
    let au_auth = GcsAuth::new(parse_credentials_json(&au_json).unwrap(), http.clone());
    assert_eq!(
        rt.block_on(au_auth.bearer_token()).unwrap().as_deref(),
        Some("user-tok")
    );

    // 2. external_account (Workload Identity Federation file token + SA impersonation)
    let token_file = std::env::temp_dir().join(format!("kosha-wif-{}", unique_tag()));
    std::fs::write(&token_file, r#"{"jwt":"k8s-oidc-jwt"}"#).unwrap();
    let ea_json = serde_json::json!({
        "type": "external_account",
        "audience": "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/k8s",
        "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
        "token_url": format!("http://{addr}/sts"),
        "service_account_impersonation_url": format!("http://{addr}/impersonate"),
        "credential_source": {
            "file": token_file.to_string_lossy(),
            "format": {
                "type": "json",
                "subject_token_field_name": "jwt"
            }
        }
    })
    .to_string();
    let ea_auth = GcsAuth::new(parse_credentials_json(&ea_json).unwrap(), http);
    assert_eq!(
        rt.block_on(ea_auth.bearer_token()).unwrap().as_deref(),
        Some("impersonated-tok")
    );
    let _ = std::fs::remove_file(&token_file);
}

// ─── Live Emulator Conformance Suites (`#[ignore]`, Run in CI) ──────────────

/// Live `fake-gcs-server` conformance + writer fencing + cold-read spans suite.
///
/// Run with:
/// ```sh
/// KOSHA_TEST_GCS_ENDPOINT=http://127.0.0.1:4443 \
///   cargo test --locked -p kosha-server --features s3 --bin kosha-server \
///   object_store::conformance_tests::live_fake_gcs_server -- --ignored
/// ```
#[test]
#[ignore = "requires live fake-gcs-server (set KOSHA_TEST_GCS_ENDPOINT)"]
fn live_fake_gcs_server_conformance_fencing_and_cold_reads() {
    let raw_endpoint = std::env::var("KOSHA_TEST_GCS_ENDPOINT")
        .or_else(|_| std::env::var("STORAGE_EMULATOR_HOST"))
        .expect("set KOSHA_TEST_GCS_ENDPOINT to run live fake-gcs-server tests");
    let endpoint = normalize_endpoint(Some(&raw_endpoint));
    let bucket = std::env::var("KOSHA_TEST_GCS_BUCKET").unwrap_or_else(|_| "kosha-test".into());
    let run_prefix = format!("ci-{}", unique_tag());

    // Ensure bucket exists on fake-gcs-server (idempotent: 409 if already exists).
    let client = reqwest::blocking::Client::new();
    let create_url = format!("{endpoint}/storage/v1/b");
    let resp = client
        .post(&create_url)
        .json(&serde_json::json!({ "name": bucket }))
        .send()
        .expect("connect to fake-gcs-server");
    assert!(
        resp.status().is_success() || resp.status().as_u16() == 409,
        "create bucket failed: HTTP {}",
        resp.status()
    );

    static LIVE_COUNTS: S3RequestCounts = S3RequestCounts::new();
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let auth = Arc::new(GcsAuth::new(CredentialSource::Anonymous, http));
    let gcs: Arc<dyn ObjectStore> = Arc::new(
        GcsObjectStore::with_auth(
            bucket,
            run_prefix.clone(),
            endpoint,
            auth,
            GetTimeouts::default(),
            &LIVE_COUNTS,
        )
        .unwrap(),
    );

    let rt = tokio::runtime::Runtime::new().unwrap();
    // 1. Conformance suite (including >5 MiB resumable upload!).
    // `fake-gcs-server` does not enforce `ifGenerationMatch` on GET downloads
    // (covered by the in-process `gcs_mock_server_conformance_suite_and_metrics`),
    // while conditional PUT (`IfAbsent` and `IfGenerationMatch`) is enforced
    // via `uploadType=multipart`.
    rt.block_on(run_conformance_suite(
        Arc::clone(&gcs),
        &format!("{run_prefix}/conf"),
        true,
        false,
        true,
        6 * 1024 * 1024 + 321,
    ));
    // 2. Concurrent writer fencing + WAL conditional put.
    rt.block_on(run_writer_fencing_test(
        Arc::clone(&gcs),
        &format!("{run_prefix}/fence"),
    ));
    // 3. Cold-read spans byte-for-byte parity vs reference store.
    run_cold_read_spans_parity_test(Arc::clone(&gcs), &format!("{run_prefix}/cold"));
}

/// Live MinIO (S3) conformance suite sharing the exact same `run_conformance_suite`.
///
/// Run with:
/// ```sh
/// KOSHA_TEST_MINIO_ENDPOINT=http://127.0.0.1:9000 \
///   cargo test --locked -p kosha-server --features s3 --bin kosha-server \
///   object_store::conformance_tests::live_minio_s3_conformance -- --ignored
/// ```
#[test]
#[ignore = "requires live MinIO (set KOSHA_TEST_MINIO_ENDPOINT)"]
fn live_minio_s3_conformance() {
    let endpoint = std::env::var("KOSHA_TEST_MINIO_ENDPOINT")
        .expect("set KOSHA_TEST_MINIO_ENDPOINT to run live MinIO conformance tests");
    let bucket = std::env::var("KOSHA_TEST_MINIO_BUCKET").unwrap_or_else(|_| "dsearch-dev".into());
    let access_key =
        std::env::var("KOSHA_TEST_MINIO_ACCESS_KEY").unwrap_or_else(|_| "kosha".into());
    let secret_key =
        std::env::var("KOSHA_TEST_MINIO_SECRET_KEY").unwrap_or_else(|_| "kosha-dev-secret".into());
    let run_prefix = format!("ci-s3-{}", unique_tag());

    static MINIO_COUNTS: S3RequestCounts = S3RequestCounts::new();
    let cfg = crate::s3_storage::S3Config {
        bucket,
        prefix: run_prefix.clone(),
        endpoint: Some(endpoint),
        force_path_style: true,
        access_key: Some(access_key),
        secret_key: Some(secret_key),
        region: Some("us-east-1".into()),
        sse: SseConfig::default(),
        gcs: false,
    };

    let rt = tokio::runtime::Runtime::new().unwrap();
    let s3: Arc<dyn ObjectStore> = Arc::new(
        rt.block_on(S3ObjectStore::new(
            &cfg,
            GetTimeouts::default(),
            &MINIO_COUNTS,
        ))
        .unwrap(),
    );
    rt.block_on(run_conformance_suite(
        s3,
        &format!("{run_prefix}/conf"),
        false,
        false,
        false,
        6 * 1024 * 1024 + 321,
    ));
}
