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

/// Every mapping a storage error can reach answers the same 503.
#[test]
fn every_error_mapping_answers_storage_unavailable_alike() {
    let error = KoshaError::StorageUnavailable("S3 put_object: SlowDown".into());
    assert_storage_unavailable(&search_error_response(&error));
    assert_storage_unavailable(&publication_error("publication failed", &error));
    assert_storage_unavailable(&server_error("flush error", &error));
}
