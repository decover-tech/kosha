//! `kosha_s3_*` counters (`s3_metrics`) against the in-process fake S3:
//! the counted requests are exactly the requests the store answered, per
//! op and component, for a flush (segment upload) and a cold search, and
//! the SDK's retries and abandoned attempts are counted.

use super::*;
use crate::doc_store_fallback_tests::{temp_dir, uploaded_namespace, FakeS3, Fault, NS};
use crate::s3_metrics::{Component, Op, Outcome, S3RequestCounts};

const SLOW_DOWN: Fault = Fault::Status("503 Slow Down", "SlowDown");
const DENIED: Fault = Fault::Status("403 Forbidden", "AccessDenied");

fn fresh_counts() -> &'static S3RequestCounts {
    Box::leak(Box::new(S3RequestCounts::new()))
}

/// `state` with its S3 store also counting into `counts`.
fn counting(mut state: AppState, counts: &'static S3RequestCounts) -> AppState {
    let storage = state.s3_storage.take().unwrap();
    state.s3_storage = Some(storage.with_request_counts(counts));
    state
}

fn answered(s3: &FakeS3) -> u64 {
    s3.requests.load(std::sync::atomic::Ordering::SeqCst) as u64
}

fn sum(counts: &S3RequestCounts, op: Op, outcome: Outcome) -> u64 {
    [
        Component::Segment,
        Component::Wal,
        Component::Manifest,
        Component::Export,
        Component::Deletion,
        Component::Other,
    ]
    .into_iter()
    .map(|c| counts.requests(op, c, outcome))
    .sum()
}

fn index_and_flush(state: &AppState, ns: &str) -> String {
    let body = serde_json::json!({
        "namespace": ns,
        "documents": [
            {"id": "d1", "fields": [{"name": "text", "value": "hello", "field_type": "Text"}]},
            {"id": "d2", "fields": [{"name": "text", "value": "world", "field_type": "Text"}]},
        ],
    });
    let indexed = handle_index(body.to_string().as_bytes(), state);
    assert!(indexed.starts_with("HTTP/1.1 200"), "{indexed}");
    handle_flush(
        serde_json::json!({"namespace": ns}).to_string().as_bytes(),
        state,
    )
}

/// A flush uploads each segment file and then its `_COMMIT`: one counted
/// `put` per stored object, split segment / manifest, with the stored
/// bytes; every request the store answered is counted once.
#[test]
fn a_flush_counts_one_put_per_uploaded_object() {
    let s3 = FakeS3::start(temp_dir("s3m-flush-bucket"));
    let counts = fresh_counts();
    let state = counting(s3.attach(AppState::new(temp_dir("s3m-flush"))), counts);
    let before = answered(&s3);
    let response = index_and_flush(&state, "metered");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");

    let puts = s3.puts.lock().unwrap().clone();
    let commits = puts.iter().filter(|k| k.ends_with("/_COMMIT")).count() as u64;
    let files = puts.len() as u64 - commits;
    assert!(commits >= 1 && files >= 1, "{puts:?}");
    assert_eq!(
        counts.requests(Op::Put, Component::Manifest, Outcome::Ok),
        commits,
        "{puts:?}"
    );
    assert_eq!(
        counts.requests(Op::Put, Component::Segment, Outcome::Ok),
        files,
        "{puts:?}"
    );
    assert_eq!(sum(counts, Op::Put, Outcome::Ok), puts.len() as u64);
    // No retries: one request per operation.
    assert_eq!(
        counts.operations(Op::Put, Component::Segment, Outcome::Ok),
        files
    );
    let stored: u64 = puts
        .iter()
        .filter(|k| !k.ends_with("/_COMMIT"))
        .map(|k| std::fs::metadata(s3.root.join(k)).unwrap().len())
        .sum();
    assert_eq!(counts.bytes("put", Component::Segment), stored);
    assert_eq!(counts.total_requests(), answered(&s3) - before);
    assert_eq!(sum(counts, Op::Other, Outcome::Ok), 0, "every op is named");
}

/// A search on a cold node fetches the segment files it needs: every
/// request the store answered is counted, each GET under the segment
/// component, with the bytes the store sent.
#[test]
fn a_cold_search_counts_its_gets() {
    let (s3, manifest) = uploaded_namespace();
    let counts = fresh_counts();
    let state = counting(s3.attach(AppState::new(temp_dir("s3m-cold"))), counts);
    state
        .indexer
        .restore_manifest(NamespaceId(NS.into()), manifest);
    let before = answered(&s3);
    let gets_before = s3.gets.lock().unwrap().len();
    let requests_before = s3.get_requests.lock().unwrap().len();
    let body = serde_json::json!({
        "namespace": NS,
        "query_text": "alpha",
        "max_results": 20,
        "no_cache": true,
    });
    let response = handle_search_post(body.to_string().as_bytes(), &state);
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");

    let gets: Vec<String> = s3.gets.lock().unwrap()[gets_before..].to_vec();
    assert!(!gets.is_empty(), "a cold search reads from S3");
    let found: Vec<&String> = gets.iter().filter(|k| s3.root.join(k).exists()).collect();
    assert_eq!(
        counts.requests(Op::Get, Component::Segment, Outcome::Ok)
            + counts.requests(Op::Get, Component::Manifest, Outcome::Ok),
        found.len() as u64,
        "{gets:?}"
    );
    assert_eq!(
        sum(counts, Op::Get, Outcome::Ok) + sum(counts, Op::Get, Outcome::Permanent),
        gets.len() as u64,
        "{gets:?}"
    );
    // What the fake sent: the whole object, or the `bytes=start-end` slice.
    let requests: Vec<(String, Option<String>)> =
        s3.get_requests.lock().unwrap()[requests_before..].to_vec();
    let sent: u64 = requests
        .iter()
        .filter(|(k, _)| !k.ends_with("/_COMMIT") && s3.root.join(k).exists())
        .map(|(k, range)| {
            let len = std::fs::metadata(s3.root.join(k)).unwrap().len();
            let span = range
                .as_deref()
                .and_then(|h| h.strip_prefix("bytes="))
                .and_then(|r| r.split_once('-'))
                .and_then(|(a, b)| Some((a.parse::<u64>().ok()?, b.parse::<u64>().ok()?)))
                .filter(|&(start, end)| start <= end && start < len);
            span.map_or(len, |(start, end)| end.min(len - 1) - start + 1)
        })
        .sum();
    assert_eq!(counts.bytes("get", Component::Segment), sent);
    assert_eq!(counts.total_requests(), answered(&s3) - before);
}

/// A throttled put the SDK retries is two requests (S3 bills both) and one
/// operation; a refused one is a permanent request and operation.
#[test]
fn sdk_retries_are_counted_per_attempt() {
    let s3 = FakeS3::start(temp_dir("s3m-retry-bucket"));
    let counts = fresh_counts();
    let state = counting(
        s3.attach_fast_retry(AppState::new(temp_dir("s3m-retry"))),
        counts,
    );
    s3.fail("PUT", "", SLOW_DOWN, 1);
    let response = index_and_flush(&state, "retried");
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(sum(counts, Op::Put, Outcome::Transient), 1);
    let ok_puts = sum(counts, Op::Put, Outcome::Ok);
    assert_eq!(ok_puts, s3.puts.lock().unwrap().len() as u64);
    let operations: u64 = [Component::Segment, Component::Manifest]
        .into_iter()
        .map(|c| {
            counts.operations(Op::Put, c, Outcome::Ok)
                + counts.operations(Op::Put, c, Outcome::Transient)
        })
        .sum();
    assert_eq!(operations, ok_puts, "the retried put is one operation");

    let s3 = FakeS3::start(temp_dir("s3m-denied-bucket"));
    let counts = fresh_counts();
    let state = counting(
        s3.attach_fast_retry(AppState::new(temp_dir("s3m-denied"))),
        counts,
    );
    s3.fail("PUT", "", DENIED, usize::MAX);
    let response = index_and_flush(&state, "denied");
    assert!(!response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(sum(counts, Op::Put, Outcome::Ok), 0);
    assert!(sum(counts, Op::Put, Outcome::Permanent) >= 1);
    assert_eq!(counts.total_requests(), answered(&s3));
}

/// A WAL put whose deadline passes while S3 holds it is dropped mid-flight:
/// counted as one `cancelled` request and operation (it was sent and may
/// be billed).
#[test]
fn an_abandoned_attempt_is_counted_cancelled() {
    use kosha_write::object_wal::WalObjectBackend;
    let s3 = FakeS3::start(temp_dir("s3m-cancel-bucket"));
    let counts = fresh_counts();
    let state = counting(s3.attach(AppState::new(temp_dir("s3m-cancel"))), counts);
    let wal = s3_wal::S3WalBackend::new(
        state.s3_storage.as_ref().unwrap(),
        Duration::from_millis(200),
    )
    .unwrap();
    s3.hold_puts("held");
    let error = wal.put("_wal/w1/held", b"group").unwrap_err();
    s3.release_puts();
    assert!(error.to_string().contains("timed out"), "{error}");
    assert_eq!(
        counts.requests(Op::Put, Component::Wal, Outcome::Cancelled),
        1
    );
    assert_eq!(
        counts.operations(Op::Put, Component::Wal, Outcome::Cancelled),
        1
    );
    assert_eq!(counts.total_requests(), 1);
    assert_eq!(counts.bytes("put", Component::Wal), 5);
}
