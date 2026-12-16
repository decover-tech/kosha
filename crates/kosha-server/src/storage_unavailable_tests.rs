//! Transient object-store failures (`503 SlowDown`, `500 InternalError`,
//! a dropped connection) reach the client as a retryable 503 with
//! `Retry-After` on every HTTP path, against the in-process fake S3 with
//! injected faults; a permanent one (`403 AccessDenied`) stays a
//! non-retryable error. Before, every S3 failure on a write, flush or
//! admin path was a 500 `internal` (clients do not retry those), and on the
//! search path a 404 `not_found`.

use super::*;
use crate::doc_store_fallback_tests::{temp_dir, uploaded_namespace, FakeS3, Fault, NS};

const ALWAYS: usize = usize::MAX;
const SLOW_DOWN: Fault = Fault::Status("503 Slow Down", "SlowDown");
const INTERNAL: Fault = Fault::Status("500 Internal Server Error", "InternalError");
const DENIED: Fault = Fault::Status("403 Forbidden", "AccessDenied");

fn parts(response: &str) -> (u16, Option<String>, serde_json::Value) {
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let retry_after = head
        .lines()
        .find_map(|l| l.strip_prefix("retry-after: "))
        .map(str::to_string);
    (status, retry_after, serde_json::from_str(body).unwrap())
}

/// The response is the retryable 503 for an object-store failure, and its
/// body carries none of the store's own text.
fn assert_storage_unavailable(response: &str) {
    let (status, retry_after, body) = parts(response);
    assert_eq!(status, 503, "{response}");
    assert_eq!(body["code"], "unavailable", "{response}");
    assert_eq!(body["retryable"], true, "{response}");
    assert_eq!(body["details"]["reason"], "object_store", "{response}");
    assert!(
        retry_after.is_some_and(|s| s.parse::<u64>().unwrap() >= 1),
        "{response}"
    );
    assert!(body["retry_after_ms"].as_u64().is_some(), "{response}");
    let text = body["error"].as_str().unwrap();
    assert!(
        !text.contains("SlowDown") && !text.contains("kosha-test"),
        "{text}"
    );
}

fn assert_not_retryable(response: &str) {
    let (status, retry_after, body) = parts(response);
    assert_eq!(status, 500, "{response}");
    assert_eq!(body["retryable"], false, "{response}");
    assert!(retry_after.is_none(), "{response}");
}

/// A writer on a fresh fake bucket.
fn writer() -> (AppState, FakeS3) {
    let s3 = FakeS3::start(temp_dir("unavailable-bucket"));
    let state = s3.attach_fast_retry(AppState::new(temp_dir("unavailable-writer")));
    (state, s3)
}

fn index_and_flush(state: &AppState, ns: &str) -> String {
    let body = serde_json::json!({
        "namespace": ns,
        "documents": [{"id": "d1", "fields": [{"name": "text", "value": "hello", "field_type": "Text"}]}],
    });
    let indexed = handle_index(body.to_string().as_bytes(), state);
    assert!(indexed.starts_with("HTTP/1.1 200"), "{indexed}");
    handle_flush(
        serde_json::json!({"namespace": ns}).to_string().as_bytes(),
        state,
    )
}

/// Publication (segment upload on flush) failing with each transient
/// answer is a retryable 503; once the store recovers the identical
/// request succeeds.
#[test]
fn a_transient_upload_failure_on_flush_is_a_retryable_503() {
    for (i, fault) in [SLOW_DOWN, INTERNAL, Fault::Reset].into_iter().enumerate() {
        let (state, s3) = writer();
        let ns = format!("flush-{i}");
        s3.fail("PUT", "", fault, ALWAYS);
        let response = index_and_flush(&state, &ns);
        assert_storage_unavailable(&response);

        s3.clear_faults();
        let retried = handle_flush(
            serde_json::json!({"namespace": ns}).to_string().as_bytes(),
            &state,
        );
        assert!(retried.starts_with("HTTP/1.1 200"), "{fault:?}: {retried}");
    }
}

/// A permanent refusal stays a non-retryable 500: retrying it cannot help.
#[test]
fn a_permanent_upload_failure_stays_non_retryable() {
    let (state, s3) = writer();
    s3.fail("PUT", "", DENIED, ALWAYS);
    assert_not_retryable(&index_and_flush(&state, "denied"));
}

/// One transient answer is absorbed by the SDK's own retry (it is
/// configured to retry: standard mode); the client never sees it.
#[test]
fn a_single_transient_answer_is_retried_by_the_sdk() {
    let (state, s3) = writer();
    s3.fail("PUT", "", SLOW_DOWN, 1);
    let response = index_and_flush(&state, "absorbed");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
}

/// The admin import path lists the bucket: a throttled listing is a
/// retryable 503, a refused one a 500.
#[test]
fn a_transient_listing_failure_on_import_is_a_retryable_503() {
    let import = |state: &AppState| {
        handle_import_namespace(
            serde_json::json!({"namespace": "imported"})
                .to_string()
                .as_bytes(),
            "",
            state,
        )
    };
    let (state, s3) = writer();
    s3.fail("GET", "", SLOW_DOWN, ALWAYS);
    assert_storage_unavailable(&import(&state));

    let (state, s3) = writer();
    s3.fail("GET", "", DENIED, ALWAYS);
    assert_not_retryable(&import(&state));
}

/// An object store that refuses connections (endpoint down, a pod's
/// network cut): the same retryable 503.
#[test]
fn an_unreachable_store_is_a_retryable_503() {
    let s3 = FakeS3::start(temp_dir("unreachable-bucket"));
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let state = s3.attach_fast_retry_at(AppState::new(temp_dir("unreachable")), &endpoint);
    let response = handle_import_namespace(
        serde_json::json!({"namespace": "imported"})
            .to_string()
            .as_bytes(),
        "",
        &state,
    );
    assert_storage_unavailable(&response);
}

/// A search on a cold node whose document fetch is throttled after
/// scoring: a retryable 503 (it was a 404 `not_found`).
#[test]
fn a_transient_read_failure_on_search_is_a_retryable_503() {
    let (s3, manifest) = uploaded_namespace();
    let state = s3.attach_fast_retry(AppState::new(temp_dir("unavailable-query")));
    state
        .indexer
        .restore_manifest(NamespaceId(NS.into()), manifest);
    s3.fail("GET", "doc_store.bin", SLOW_DOWN, ALWAYS);
    let body = serde_json::json!({
        "namespace": NS,
        "query_text": "alpha",
        "max_results": 20,
        "no_cache": true,
    });
    let response = handle_search_post(body.to_string().as_bytes(), &state);
    assert_storage_unavailable(&response);
}

/// RC7 review: a search that fails on the object store before scoring is
/// a 503, and is not demand evidence — only a shed (429) registers a
/// namespace the search could not read.
#[test]
fn a_search_failing_on_the_store_is_not_registered_for_warmup() {
    let (s3, manifest) = uploaded_namespace();
    let state = s3.attach_fast_retry(AppState::new(temp_dir("unregistered-query")));
    state
        .indexer
        .restore_manifest(NamespaceId(NS.into()), manifest);
    s3.fail("GET", "", SLOW_DOWN, ALWAYS);
    let body = serde_json::json!({
        "namespace": NS,
        "query_text": "alpha",
        "max_results": 20,
        "no_cache": true,
    });
    let response = handle_search_post(body.to_string().as_bytes(), &state);
    let (status, _, body) = parts(&response);
    assert_eq!(status, 503, "{response}");
    assert_eq!(body["retryable"], true, "{response}");
    assert!(
        state.warming.tracker.namespace(NS).is_none(),
        "a store failure must not register the namespace for warmup"
    );
}

/// Every mapping a storage error can reach answers the same 503.
#[test]
fn every_error_mapping_answers_storage_unavailable_alike() {
    let error = KoshaError::storage_unavailable("S3 put_object: SlowDown", false);
    assert_storage_unavailable(&search_error_response(&error));
    assert_storage_unavailable(&publication_error("publication failed", &error));
    assert_storage_unavailable(&server_error("flush error", &error));
    // A write route says what happened to the write: its records are
    // durable in the WAL once publication runs.
    let published =
        write_publication_failure("publication failed", &error).render(WriteMode::PLAIN);
    assert_storage_unavailable(&published);
    assert_eq!(parts(&published).2["details"]["outcome"], "unknown");
}

/// The classifier, on the typed SDK errors themselves: what is transient,
/// and whether the failed request may have taken effect.
#[test]
fn s3_errors_classify_from_the_typed_error() {
    use aws_sdk_s3::config::http::HttpResponse;
    use aws_sdk_s3::error::{ConnectorError, ErrorMetadata, SdkError};
    use aws_sdk_s3::operation::get_object::GetObjectError;
    use aws_sdk_s3::primitives::SdkBody;
    let raw = |status: u16| HttpResponse::new(status.try_into().unwrap(), SdkBody::empty());
    let service = |status: u16, code: &str| {
        SdkError::service_error(
            GetObjectError::generic(ErrorMetadata::builder().code(code).build()),
            raw(status),
        )
    };
    let cases: Vec<(&str, SdkError<GetObjectError, HttpResponse>, Option<bool>)> = vec![
        ("503 SlowDown", service(503, "SlowDown"), Some(false)),
        // A 503 without a throttling code may have stored a put.
        ("bare 503", service(503, "ServiceUnavailable"), Some(true)),
        ("429", service(429, "TooManyRequests"), Some(false)),
        ("400 SlowDown code", service(400, "SlowDown"), Some(false)),
        (
            "500 InternalError",
            service(500, "InternalError"),
            Some(true),
        ),
        ("502", service(502, "BadGateway"), Some(true)),
        ("504", service(504, "GatewayTimeout"), Some(true)),
        (
            "400 RequestTimeout",
            service(400, "RequestTimeout"),
            Some(true),
        ),
        ("404 NoSuchKey", service(404, "NoSuchKey"), None),
        ("403 AccessDenied", service(403, "AccessDenied"), None),
        ("400 InvalidArgument", service(400, "InvalidArgument"), None),
        (
            "412 PreconditionFailed",
            service(412, "PreconditionFailed"),
            None,
        ),
        (
            "timeout",
            SdkError::timeout_error("attempt timed out"),
            Some(true),
        ),
        (
            "connection reset",
            SdkError::dispatch_failure(ConnectorError::io("connection reset".into())),
            Some(true),
        ),
        (
            "unreadable 500",
            SdkError::response_error("truncated body", raw(500)),
            Some(true),
        ),
        (
            "unreadable 404",
            SdkError::response_error("unparseable error body", raw(404)),
            None,
        ),
        (
            "unreadable 403",
            SdkError::response_error("unparseable error body", raw(403)),
            None,
        ),
    ];
    for (name, error, want) in cases {
        assert_eq!(s3_storage::s3_transient(&error), want, "{name}");
    }
}

/// A missing key is an answer, not an outage: a GET of an absent object
/// stays `NotFound` (never the retryable 503), and the WAL reads it as
/// absent.
#[test]
fn a_missing_key_stays_not_found() {
    use kosha_write::object_wal::WalObjectBackend;
    let (state, _s3) = writer();
    let storage = state.s3_storage.as_ref().unwrap();
    let error = storage.read_remote("absent/object.bin").unwrap_err();
    assert!(matches!(error, KoshaError::NotFound(_)), "{error:?}");
    let wal = s3_wal::S3WalBackend::new(storage, Duration::from_secs(10)).unwrap();
    assert_eq!(wal.get("absent-wal-key").unwrap(), None);
}

/// A write fanned out over shards: one shard applied and another was
/// throttled. The write as a whole may have applied, so its outcome is
/// `unknown`, not the throttled shard's `not_applied`.
#[test]
fn a_sharded_write_with_a_shard_applied_reports_unknown() {
    let throttled = |maybe_applied| {
        Err(WriteFailure::Storage {
            context: "indexing error".into(),
            error: KoshaError::storage_unavailable("S3 put_object: SlowDown", maybe_applied),
            maybe_applied,
        })
    };
    let outcome = |results| match combine_shard_writes(results) {
        Err(WriteFailure::Storage { maybe_applied, .. }) => maybe_applied,
        other => panic!("{other:?}"),
    };
    assert!(outcome(vec![Ok(3), throttled(false)]));
    assert!(outcome(vec![throttled(false), Ok(3)]));
    assert!(outcome(vec![throttled(false), throttled(true)]));
    // Every shard refused: nothing applied.
    assert!(!outcome(vec![throttled(false), throttled(false)]));
    assert!(!outcome(vec![throttled(false)]));
    assert_eq!(combine_shard_writes(vec![Ok(2), Ok(3)]).unwrap(), 5);
}

/// The S3 WAL's put says whether a transient failure may have stored
/// the object: refused (`503 SlowDown`) no, `500 InternalError` or a
/// dropped connection maybe; a refusal (403) is permanent.
#[test]
fn an_s3_wal_put_reports_its_outcome() {
    use kosha_write::object_wal::WalObjectBackend;
    let (state, s3) = writer();
    let wal =
        s3_wal::S3WalBackend::new(state.s3_storage.as_ref().unwrap(), Duration::from_secs(10))
            .unwrap();
    for (i, (first, fault, want)) in [
        (None, SLOW_DOWN, Some(false)),
        (None, INTERNAL, Some(true)),
        (None, Fault::Reset, Some(true)),
        (None, DENIED, None),
        // The SDK's first attempt stored the object and answered 500; its
        // retry was refused. The put may have landed: the WAL adopts it.
        (
            Some(Fault::StoredThen(
                "500 Internal Server Error",
                "InternalError",
            )),
            SLOW_DOWN,
            Some(true),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        s3.clear_faults();
        if let Some(first) = first {
            s3.fail("PUT", "", first, 1);
        }
        s3.fail("PUT", "", fault, ALWAYS);
        let error = wal
            .put_if_absent(&format!("wal-{i}"), b"group")
            .unwrap_err();
        let got = match error {
            KoshaError::StorageUnavailable { maybe_applied, .. } => Some(maybe_applied),
            _ => None,
        };
        assert_eq!(got, want, "{fault:?}: {error:?}");
    }
}

/// The WAL bucket of an ingest node and the node writing to it.
fn wal_writer(bucket: &kosha_write::object_wal::MemoryObjectBackend) -> AppState {
    let store =
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(bucket.clone()), "ingest-0").unwrap();
    AppState::with_options(
        temp_dir("unavailable-wal"),
        StateOptions {
            wal_store: Some(Arc::new(store)),
            ..Default::default()
        },
    )
}

fn upsert(ns: &str, id: &str, condition: Option<serde_json::Value>) -> Vec<u8> {
    let mut body = serde_json::json!({
        "namespace": ns,
        "documents": [{"id": id, "fields": [{"name": "text", "value": "hello", "field_type": "Text"}]}],
    });
    if let Some(condition) = condition {
        body["condition"] = condition;
    }
    body.to_string().into_bytes()
}

/// What a write answers when its WAL put fails transiently:
/// - refused by the store (nothing stored): `outcome: not_applied`,
///   retryable;
/// - landed but its reply was lost: `outcome: unknown`, retryable for a
///   plain upsert, `retryable: false` (no `Retry-After`) for a `not_exists`
///   write and a scripted update, whose replay is not harmless.
#[test]
fn a_write_reports_whether_a_transient_store_failure_applied_it() {
    let outcome = |response: &str| {
        let (status, retry_after, body) = parts(response);
        assert_eq!(status, 503, "{response}");
        assert_eq!(body["details"]["reason"], "object_store", "{response}");
        (
            body["details"]["outcome"]
                .as_str()
                .unwrap_or("")
                .to_string(),
            body["retryable"].as_bool().unwrap(),
            retry_after.is_some(),
        )
    };
    let bucket = kosha_write::object_wal::MemoryObjectBackend::new();
    bucket.fail_transiently(true);
    let state = wal_writer(&bucket);
    let ok = handle_index(&upsert("t/w", "seed", None), &state);
    assert!(ok.starts_with("HTTP/1.1 200"), "{ok}");

    bucket.fail_next_puts(1);
    let refused = handle_index(&upsert("t/w", "a", None), &state);
    assert_eq!(outcome(&refused), ("not_applied".into(), true, true));

    bucket.lose_next_put_replies(1);
    let landed = handle_index(&upsert("t/w", "b", None), &state);
    assert_eq!(outcome(&landed), ("unknown".into(), true, true));

    // `lt`: a retry finds the landed document, the condition fails and
    // the write would be reported skipped.
    let lt = Some(serde_json::json!({"field": "text", "op": "lt", "ref": "new"}));
    bucket.lose_next_put_replies(1);
    let landed = handle_index(&upsert("t/w", "lt-1", lt), &state);
    assert_eq!(outcome(&landed), ("unknown".into(), false, false));

    let not_exists = Some(serde_json::json!({"not_exists": true}));
    bucket.fail_next_puts(1);
    let refused = handle_index(&upsert("t/w", "c", not_exists.clone()), &state);
    assert_eq!(outcome(&refused), ("not_applied".into(), true, true));
    bucket.lose_next_put_replies(1);
    let landed = handle_index(&upsert("t/w", "d", not_exists), &state);
    assert_eq!(outcome(&landed), ("unknown".into(), false, false));

    let script = serde_json::json!({
        "namespace": "t/w",
        "ids": ["seed"],
        "script": {"source": "ctx._source.n = 1"},
    });
    bucket.lose_next_put_replies(1);
    let scripted = scripted_update::handle_update(script.to_string().as_bytes(), &state);
    assert_eq!(outcome(&scripted), ("unknown".into(), false, false));
    let merge = serde_json::json!({"namespace": "t/w", "ids": ["seed"], "doc": {"n": 2}});
    bucket.lose_next_put_replies(1);
    let merged = scripted_update::handle_update(merge.to_string().as_bytes(), &state);
    assert_eq!(outcome(&merged), ("unknown".into(), true, true));
}

/// A cold search whose `doc_store.offsets` GET fails transiently answers
/// the retryable 503 for that segment instead of downloading the whole
/// `doc_store.bin` the sidecar exists to avoid (before: a 200 that paid
/// for every byte of the doc store).
#[test]
fn a_transient_sidecar_failure_does_not_fall_back_to_the_whole_doc_store() {
    let (s3, manifest) = uploaded_namespace();
    let state = s3.attach_fast_retry(AppState::new(temp_dir("unavailable-sidecar")));
    state
        .indexer
        .restore_manifest(NamespaceId(NS.into()), manifest);
    s3.fail("GET", "doc_store.offsets", SLOW_DOWN, ALWAYS);
    let request = serde_json::json!({
        "namespace": NS,
        "query_text": "alpha",
        "max_results": 20,
        "no_cache": true,
    })
    .to_string();
    let response = handle_search_post(request.as_bytes(), &state);
    let (status, retry_after, body) = parts(&response);
    assert_eq!(status, 503, "{response}");
    assert_eq!(body["retryable"], true, "{response}");
    assert!(retry_after.is_some(), "{response}");
    let whole = s3
        .gets
        .lock()
        .unwrap()
        .iter()
        .filter(|k| k.ends_with("doc_store.bin"))
        .count();
    assert_eq!(whole, 0, "fell back to the whole doc store");

    // Once the store answers, the same search is served from the sidecar.
    s3.clear_faults();
    let response = handle_search_post(request.as_bytes(), &state);
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
}

/// An object at `key` in the fake bucket.
fn put_object(s3: &FakeS3, key: &str, bytes: &[u8]) {
    let path = s3.root.join(key);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

/// A store on `s3` whose SDK makes 2 attempts 1 ms apart.
fn fast_store(s3: &FakeS3) -> s3_storage::S3Storage {
    s3.storage(&temp_dir("get-timeouts-cache")).with_sdk_retry(
        aws_sdk_s3::config::retry::RetryConfig::standard()
            .with_max_attempts(2)
            .with_initial_backoff(Duration::from_millis(1)),
    )
}

/// A GET whose response headers never come used to hang its caller (the
/// SDK bounds only the connect): a hydration fan-out slot and its budget
/// reservation, forever. With the default deadlines (5 s per attempt) it
/// fails as a transient store failure after the SDK's attempts, on every
/// GET path.
#[test]
fn a_get_whose_headers_never_arrive_fails_in_bounded_time() {
    let s3 = FakeS3::start(temp_dir("stalled-headers-bucket"));
    put_object(&s3, "stall/a.bin", b"payload");
    s3.slow
        .lock()
        .unwrap()
        .push(("a.bin".into(), Duration::from_secs(40)));
    let store = fast_store(&s3);
    let started = std::time::Instant::now();
    let error = store.read_remote("stall/a.bin").unwrap_err();
    assert!(
        matches!(error, KoshaError::StorageUnavailable { .. }),
        "{error:?}"
    );
    let waited = started.elapsed();
    // 2 attempts of 5 s each.
    assert!(
        waited < Duration::from_secs(20),
        "a stalled GET held its caller {waited:?}"
    );
}

/// The same for the hydration and ranged-read paths, and for a body that
/// stops arriving after its headers, with short deadlines.
#[test]
fn stalled_gets_fail_in_bounded_time_on_every_path() {
    let timeouts = s3_storage::GetTimeouts {
        first_byte: Duration::from_millis(200),
        min_bytes_per_sec: 1 << 20,
    };
    let request = RequestHydration::unlimited;
    let s3 = FakeS3::start(temp_dir("stalled-bucket"));
    for key in ["h/a.bin", "h/b.bin", "h/c.bin"] {
        put_object(&s3, key, b"payload");
    }
    s3.slow
        .lock()
        .unwrap()
        .push(("a.bin".into(), Duration::from_secs(40)));
    s3.fail("GET", "b.bin", Fault::StallBody, ALWAYS);
    let store = fast_store(&s3).with_get_timeouts(timeouts);
    let started = std::time::Instant::now();

    // Headers stall: hydration (parts) and a ranged read.
    let fetched = store.read_many(&["h/a.bin".into()], 4, None, &request());
    assert!(
        matches!(fetched[0].1, Err(KoshaError::StorageUnavailable { .. })),
        "{fetched:?}"
    );
    let ranged = store.read_ranges(&[("h/a.bin".into(), 0, 4)], 4, None, &request());
    assert!(
        matches!(ranged[0], Err(KoshaError::StorageUnavailable { .. })),
        "{ranged:?}"
    );
    // Body stall: a whole-object read and hydration.
    let error = store.read_remote("h/b.bin").unwrap_err();
    assert!(
        matches!(error, KoshaError::StorageUnavailable { .. }),
        "{error:?}"
    );
    let fetched = store.read_many(&["h/b.bin".into()], 4, None, &request());
    assert!(
        matches!(fetched[0].1, Err(KoshaError::StorageUnavailable { .. })),
        "{fetched:?}"
    );
    // Each path: 4 outer attempts at most, each bounded (headers 2 x 0.2 s,
    // a 1 MiB body 1.2 s).
    let waited = started.elapsed();
    assert!(waited < Duration::from_secs(30), "{waited:?}");

    // A healthy object still reads.
    assert_eq!(store.read_remote("h/c.bin").unwrap(), b"payload");
}

/// A permanent answer (403, a missing key) is the same on every attempt:
/// each GET path asks once instead of four times.
#[test]
fn a_permanent_get_failure_is_not_retried() {
    let request = RequestHydration::unlimited;
    let s3 = FakeS3::start(temp_dir("permanent-get-bucket"));
    put_object(&s3, "p/denied.bin", b"payload");
    s3.fail("GET", "denied.bin", DENIED, ALWAYS);
    let store = fast_store(&s3);
    let requests = || s3.requests.load(std::sync::atomic::Ordering::SeqCst);

    for path in ["p/denied.bin", "p/missing.bin"] {
        let before = requests();
        let fetched = store.read_many(&[path.into()], 4, None, &request());
        assert!(fetched[0].1.is_err(), "{fetched:?}");
        assert_eq!(requests() - before, 1, "{path}: hydration GETs");

        let before = requests();
        let ranged = store.read_ranges(&[(path.into(), 0, 4)], 4, None, &request());
        assert!(ranged[0].is_err(), "{ranged:?}");
        assert_eq!(requests() - before, 1, "{path}: ranged GETs");
    }
}

#[test]
fn get_timeouts_read_their_variables() {
    let defaults = s3_storage::GetTimeouts::from_values(None, Some("")).unwrap();
    assert_eq!(defaults.first_byte, Duration::from_secs(5));
    assert_eq!(defaults.min_bytes_per_sec, 256 << 10);
    // A 16 MiB download part: 5 s + 64 s.
    assert_eq!(defaults.body(16 << 20), Duration::from_secs(69));
    let set = s3_storage::GetTimeouts::from_values(Some("750"), Some("2048")).unwrap();
    assert_eq!(set.first_byte, Duration::from_millis(750));
    assert_eq!(set.body(4096), Duration::from_millis(2750));
    for bad in ["0", "-1", "5s"] {
        assert!(s3_storage::GetTimeouts::from_values(Some(bad), None).is_err());
        assert!(s3_storage::GetTimeouts::from_values(None, Some(bad)).is_err());
    }
}

/// `n` one-document segments of [`NS`] in a fresh fake bucket, and their
/// manifest (as [`uploaded_namespace`], with a chosen segment count).
fn uploaded_segments(n: usize) -> (FakeS3, kosha_core::Manifest) {
    let writer_dir = temp_dir("sizing-writer");
    let state = AppState::new(writer_dir.clone());
    let ns = NamespaceId(NS.into());
    for i in 0..n {
        let doc = kosha_core::Document {
            id: kosha_core::DocumentId(format!("d{i}")),
            fields: vec![kosha_core::Field::text(
                "text",
                format!("document number {i}"),
            )],
        };
        state
            .indexer
            .index_documents(ns.clone(), vec![doc])
            .unwrap();
        state.indexer.flush_namespace(&ns).unwrap();
    }
    let manifest = state.indexer.manifest_cloned(&ns).unwrap();
    assert_eq!(manifest.segments.len(), n);
    let bucket_root = temp_dir("sizing-bucket");
    for entry in &manifest.segments {
        let src = writer_dir.join(NS).join(&entry.segment_id.0);
        let dst = bucket_root.join(NS).join(&entry.segment_id.0);
        std::fs::create_dir_all(&dst).unwrap();
        for file in std::fs::read_dir(&src).unwrap().flatten() {
            std::fs::copy(file.path(), dst.join(file.file_name())).unwrap();
        }
    }
    (FakeS3::start(bucket_root), manifest)
}

/// #934 review: a compaction size LIST that fails transiently, on the
/// per-segment path (a warm size cache: <= 64 segments to size) and the
/// bulk path (a cold one), is reported as an incomplete listing. A pass
/// that then plans nothing fails retryably (the API's 503) instead of
/// reporting "nothing to merge", which parks the namespace. A permanent
/// refusal (403) is not retried forever: those segments stay unknown-size
/// and the pass is the no-op it was.
#[test]
fn a_transient_size_listing_failure_fails_the_compaction_pass() {
    for segments in [2, 65] {
        let (s3, mut manifest) = uploaded_segments(segments);
        // Exercise legacy manifests that require LIST; current writers publish
        // size_bytes and correctly bypass remote sizing altogether.
        for entry in &mut manifest.segments {
            entry.size_bytes = None;
        }
        let ns = NamespaceId(NS.into());
        let node = |name: &str| {
            let state = s3.attach_fast_retry(AppState::new(temp_dir(name)));
            state.indexer.restore_manifest(ns.clone(), manifest.clone());
            state
        };
        let healthy = node("sizing-ok");
        let (sizes, error) = CompactionStorage::segment_sizes(&healthy, &ns, &manifest);
        assert_eq!((sizes.len(), error), (segments, None));

        let state = node("sizing-throttled");
        s3.fail("GET", "", SLOW_DOWN, ALWAYS);
        let (sizes, error) = CompactionStorage::segment_sizes(&state, &ns, &manifest);
        assert!(sizes.is_empty(), "{segments}: {sizes:?}");
        assert!(
            error.is_some(),
            "{segments} segments: listing failure not reported"
        );
        let opts = compact_options(&state, kosha_write::CompactMode::Tiered, None, None);
        let pass = compaction_pass_with(&state, &state, &ns, opts, |_| {});
        assert!(
            pass.as_ref()
                .is_err_and(|e| e.reason == Some("object_store")),
            "{segments} segments: {pass:?}"
        );
        assert_storage_unavailable(&handle_compact_namespace(
            format!(r#"{{"namespace":"{NS}"}}"#).as_bytes(),
            "",
            &state,
        ));

        let state = node("sizing-denied");
        s3.clear_faults();
        s3.fail("GET", "", DENIED, ALWAYS);
        let (sizes, error) = CompactionStorage::segment_sizes(&state, &ns, &manifest);
        assert!(sizes.is_empty() && error.is_none(), "{sizes:?} {error:?}");
        let opts = compact_options(&state, kosha_write::CompactMode::Tiered, None, None);
        let pass = compaction_pass_with(&state, &state, &ns, opts, |_| {}).unwrap();
        assert!(!pass.merged, "{pass:?}");
    }
}
