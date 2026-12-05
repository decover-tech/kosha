//! Offline SDK contract fixture tests (`clients/conformance/sdk/*.json`) plus
//! transport, retry, filter, bulk, pagination, and search_many unit tests.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kosha_client::{
    decode_fields, decode_search, doc_from_value, encode_document, is_idempotent,
    natural_language_schema, normalize_types, search_body, Bounds, BulkOptions, CallOptions,
    Consistency, Document, Field, HybridOptions, Kosha, KoshaError, Method, NamespaceOptions,
    QueryOperator, RetryPolicy, SearchOptions, SearchQuery, SearchRequest, SemanticOptions, F,
    MAX_SEARCH_MANY_CONCURRENCY,
};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn sdk_fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("conformance")
        .join("sdk")
}

// ── Shared SDK contract fixtures ────────────────────────────────────────

#[derive(Deserialize)]
struct DocFixtures {
    encode: Vec<EncodeCase>,
    encode_errors: Vec<EncodeErrorCase>,
    decode: Vec<DecodeCase>,
}

#[derive(Deserialize)]
struct EncodeCase {
    name: String,
    #[serde(default)]
    types: HashMap<String, String>,
    #[serde(default)]
    partial: bool,
    document: Value,
    fields: Vec<[String; 3]>,
}

#[derive(Deserialize)]
struct EncodeErrorCase {
    name: String,
    #[serde(default)]
    types: HashMap<String, String>,
    #[serde(default)]
    partial: bool,
    document: Value,
}

#[derive(Deserialize)]
struct DecodeCase {
    name: String,
    doc_id: String,
    fields: Vec<[String; 3]>,
    document: Value,
}

#[test]
fn shared_document_fixtures() {
    let raw = std::fs::read_to_string(sdk_fixtures_dir().join("documents.json"))
        .expect("read documents.json");
    let fixtures: DocFixtures = serde_json::from_str(&raw).expect("parse documents.json");

    for tc in fixtures.encode {
        let types = normalize_types(&tc.types)
            .unwrap_or_else(|e| panic!("encode {:?}: normalize_types failed: {e}", tc.name));
        let doc = doc_from_value(tc.document)
            .unwrap_or_else(|e| panic!("encode {:?}: doc_from_value failed: {e}", tc.name));
        let wire = encode_document(&doc, &types, tc.partial)
            .unwrap_or_else(|e| panic!("encode {:?}: encode_document failed: {e}", tc.name));

        let mut got: Vec<[String; 3]> = wire
            .fields
            .into_iter()
            .map(|f| [f.name, f.field_type, f.value])
            .collect();
        got.sort_by(|a, b| a[0].cmp(&b[0]));

        let mut want = tc.fields;
        want.sort_by(|a, b| a[0].cmp(&b[0]));

        assert_eq!(got, want, "encode fixture {:?} mismatch", tc.name);
    }

    for tc in fixtures.encode_errors {
        let res = normalize_types(&tc.types).and_then(|types| {
            let doc = doc_from_value(tc.document)?;
            encode_document(&doc, &types, tc.partial)
        });
        assert!(
            matches!(res, Err(KoshaError::Config(_))),
            "encode_error {:?}: expected ConfigError, got {res:?}",
            tc.name
        );
    }

    for tc in fixtures.decode {
        let fields: Vec<Field> = tc
            .fields
            .into_iter()
            .map(|[name, field_type, value]| Field {
                name,
                field_type,
                value,
            })
            .collect();
        let got = Value::Object(decode_fields(&tc.doc_id, &fields));
        assert_eq!(got, tc.document, "decode fixture {:?} mismatch", tc.name);
    }
}

#[derive(Deserialize)]
struct ResultFixtures {
    cases: Vec<ResultCase>,
}

#[derive(Deserialize)]
struct ResultCase {
    name: String,
    wire: Value,
    result: Value,
}

#[test]
fn shared_result_fixtures() {
    let raw = std::fs::read_to_string(sdk_fixtures_dir().join("results.json"))
        .expect("read results.json");
    let fixtures: ResultFixtures = serde_json::from_str(&raw).expect("parse results.json");

    for tc in fixtures.cases {
        let bytes = serde_json::to_vec(&tc.wire).unwrap();
        let res = decode_search(&bytes)
            .unwrap_or_else(|e| panic!("result fixture {:?}: decode_search failed: {e}", tc.name));
        let got = serde_json::to_value(&res).unwrap();
        assert_eq!(got, tc.result, "result fixture {:?} mismatch", tc.name);
    }
}

// ── Filters, search_body, schema, config, idempotency ───────────────────

#[test]
fn idempotency_table_matches_contract() {
    assert!(is_idempotent("GET", "/v1/namespaces"));
    assert!(is_idempotent("HEAD", "/v1/whoami"));
    assert!(is_idempotent("DELETE", "/v1/namespaces/demo"));
    assert!(!is_idempotent("DELETE", "/v1/namespaces/demo/branch"));
    assert!(is_idempotent("POST", "/v1/namespaces/demo/search"));
    assert!(is_idempotent("POST", "/v1/namespaces/demo/exists"));
    assert!(is_idempotent("POST", "/v1/namespaces/demo/documents"));
    assert!(is_idempotent("POST", "/v1/namespaces/demo/replace"));
    assert!(is_idempotent("POST", "/v1/namespaces/demo/delete"));
    assert!(is_idempotent("POST", "/v1/namespaces/demo/flush"));
    assert!(!is_idempotent("POST", "/v1/namespaces"));
    assert!(!is_idempotent("POST", "/v1/namespaces/demo/schema"));
    assert!(!is_idempotent("POST", "/v1/namespaces/demo/branch"));
    assert!(!is_idempotent("POST", "/v1/namespaces/demo/shards"));
    assert!(!is_idempotent("POST", "/v1/unknown/route"));
}

#[test]
fn builder_rejects_missing_config() {
    let err = Kosha::builder()
        .base_url("")
        .api_key("")
        .build()
        .unwrap_err();
    assert!(err.is_config());

    let err = Kosha::builder()
        .base_url("ftp://example.com")
        .api_key("sk-test")
        .build()
        .unwrap_err();
    assert!(err.is_config());
}

#[test]
fn filter_and_agg_builders() {
    assert_eq!(
        F::eq("status", "open"),
        json!({ "term": { "status": "open" } })
    );
    assert_eq!(F::eq("year", 2024), json!({ "term": { "year": "2024" } }));
    assert_eq!(
        F::eq("active", true),
        json!({ "term": { "active": "true" } })
    );
    assert_eq!(
        F::any_of("tag", ["a", "b"]),
        json!({ "terms": { "tag": ["a", "b"] } })
    );
    assert_eq!(
        F::range("year", Bounds::new().gte(2020).lt(2025)),
        json!({ "range": { "year": { "gte": "2020", "lt": "2025" } } })
    );
    assert_eq!(
        F::prefix("id", "doc-"),
        json!({ "prefix": { "id": "doc-" } })
    );
    assert_eq!(
        F::exists("title"),
        json!({ "exists": { "field": "title" } })
    );
    assert_eq!(
        F::missing("title"),
        json!({ "bool": { "must_not": [{ "exists": { "field": "title" } }] } })
    );
    assert_eq!(
        F::either([F::eq("a", "1"), F::eq("b", "2")]),
        json!({
            "bool": {
                "should": [{ "term": { "a": "1" } }, { "term": { "b": "2" } }],
                "minimum_should_match": 1
            }
        })
    );
    assert_eq!(
        F::geo_distance("loc", 48.85, 2.35, "5km"),
        json!({ "geo_distance": { "distance": "5km", "loc": { "lat": 48.85, "lon": 2.35 } } })
    );

    let mut sub = BTreeMap::new();
    sub.insert("avg_price".to_string(), F::metric("avg", "price"));
    assert_eq!(
        F::terms("status", 10, Some(sub)),
        json!({
            "terms": { "field": "status", "size": 10 },
            "aggs": { "avg_price": { "avg": { "field": "price" } } }
        })
    );
}

#[test]
fn search_body_and_natural_language_preset() {
    let schema = natural_language_schema();
    assert_eq!(
        schema.default_analyzer,
        Some(vec![
            "standard".to_string(),
            "stop".to_string(),
            "stem".to_string()
        ])
    );
    assert_eq!(schema.default_operator.as_deref(), Some("or"));

    let b = search_body(
        "dark mode",
        &SearchOptions {
            limit: Some(5),
            sort: vec!["-year".to_string(), "id".to_string()],
            highlight: vec!["text".to_string()],
            highlight_tags: Some(("<mark>".to_string(), "</mark>".to_string())),
            operator: Some(QueryOperator::Or),
            consistency: Some(Consistency::Eventual),
            exact_total: true,
            timings: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(b["query_text"], json!("dark mode"));
    assert_eq!(b["max_results"], json!(5));
    assert_eq!(b["operator"], json!("or"));
    assert_eq!(b["consistency"], json!("eventual"));
    assert_eq!(b["exact_total_hits"], json!(true));
    assert_eq!(b["timings"], json!(true));
    assert_eq!(
        b["sort"],
        json!([{ "year": { "order": "desc" } }, { "id": { "order": "asc" } }])
    );
    assert_eq!(
        b["highlight"],
        json!({
            "fields": { "text": {} },
            "pre_tags": ["<mark>"],
            "post_tags": ["</mark>"]
        })
    );

    // HighlightTags without Highlight is a ConfigError.
    let err = search_body(
        "q",
        &SearchOptions {
            highlight_tags: Some(("<b>".to_string(), "</b>".to_string())),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert!(err.is_config());
}

// ── Minimal async mock HTTP server for transport / retry / bulk / paginate ──

struct MockRequest {
    method: String,
    path: String,
    body: String,
}

type MockHandler = Arc<dyn Fn(MockRequest) -> (u16, Vec<(String, String)>, String) + Send + Sync>;

async fn spawn_mock_server(handler: MockHandler) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut header_end = None;
                let mut content_len = 0usize;

                while let Ok(n) = socket.read(&mut tmp).await {
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none() {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = Some(pos + 4);
                            let hdr_str = String::from_utf8_lossy(&buf[..pos]);
                            for line in hdr_str.lines() {
                                if let Some((k, v)) = line.split_once(':') {
                                    if k.eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                        }
                    }
                    if let Some(he) = header_end {
                        if buf.len() >= he + content_len {
                            break;
                        }
                    }
                }

                let Some(he) = header_end else {
                    return;
                };
                let hdr_str = String::from_utf8_lossy(&buf[..he]);
                let first_line = hdr_str.lines().next().unwrap_or("");
                let mut parts = first_line.split_whitespace();
                let method = parts.next().unwrap_or("").to_string();
                let path = parts.next().unwrap_or("").to_string();
                let body = String::from_utf8_lossy(&buf[he..(he + content_len).min(buf.len())])
                    .to_string();

                let (status, headers, resp_body) = h(MockRequest { method, path, body });
                let mut raw = format!(
                    "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                    resp_body.len()
                );
                for (k, v) in headers {
                    raw.push_str(&format!("{k}: {v}\r\n"));
                }
                raw.push_str("\r\n");
                raw.push_str(&resp_body);
                let _ = socket.write_all(raw.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn retry_policy_retries_503_and_respects_retry_after() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);

    let (base_url, srv) = spawn_mock_server(Arc::new(move |req| {
        assert_eq!(req.method, "GET");
        assert_eq!(req.path, "/v1/whoami");
        let n = calls_c.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            (
                503,
                vec![("X-Request-Id".to_string(), "req-1".to_string())],
                r#"{"code":"unavailable","error":"busy","retryable":true,"retry_after_ms":10}"#
                    .to_string(),
            )
        } else {
            (
                200,
                vec![],
                r#"{"tenant":"t1","plan":"launch","state":"active"}"#.to_string(),
            )
        }
    }))
    .await;

    let client = Kosha::builder()
        .base_url(base_url)
        .api_key("sk-test")
        .retry_policy(RetryPolicy {
            max_attempts: 3,
            base_delay: Duration::from_millis(5),
            ..Default::default()
        })
        .build()
        .unwrap();

    let who = client.whoami(None).await.unwrap();
    assert_eq!(who.tenant.as_deref(), Some("t1"));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    srv.abort();
}

#[tokio::test]
async fn retry_gives_up_when_retry_after_exceeds_max() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);

    let (base_url, srv) = spawn_mock_server(Arc::new(move |_req| {
        calls_c.fetch_add(1, Ordering::SeqCst);
        (
            429,
            vec![("X-Request-Id".to_string(), "req-429".to_string())],
            r#"{"code":"tenant_qps_exceeded","error":"slow down","retryable":true,"retry_after_ms":60000}"#
                .to_string(),
        )
    }))
    .await;

    let client = Kosha::builder()
        .base_url(base_url)
        .api_key("sk-test")
        .retry_policy(RetryPolicy {
            max_attempts: 3,
            max_retry_after: Duration::from_secs(1),
            ..Default::default()
        })
        .build()
        .unwrap();

    let err = client.whoami(None).await.unwrap_err();
    assert!(err.is_rate_limited());
    let he = err.as_http().unwrap();
    assert_eq!(he.code, "tenant_qps_exceeded");
    assert_eq!(he.request_id, "req-429");
    assert_eq!(he.attempts, 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    srv.abort();
}

#[tokio::test]
async fn unknown_outcome_respects_idempotency_and_opt_in() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);

    let (base_url, srv) = spawn_mock_server(Arc::new(move |_req| {
        calls_c.fetch_add(1, Ordering::SeqCst);
        (
            504,
            vec![],
            r#"{"code":"upstream_error","error":"timeout","retryable":true,"details":{"outcome":"unknown"}}"#
                .to_string(),
        )
    }))
    .await;

    let client = Kosha::builder()
        .base_url(base_url)
        .api_key("sk-test")
        .retry_policy(RetryPolicy {
            max_attempts: 3,
            base_delay: Duration::from_millis(1),
            ..Default::default()
        })
        .build()
        .unwrap();

    // POST /v1/namespaces is NOT idempotent -> 1 attempt by default.
    let _ = client
        .create_namespace("ns1", None, None)
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // With retry_non_idempotent(true) -> retries up to max_attempts.
    calls.store(0, Ordering::SeqCst);
    let opts = CallOptions::new().retry_non_idempotent(true);
    let _ = client
        .create_namespace("ns1", None, Some(&opts))
        .await
        .unwrap_err();
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    srv.abort();
}

#[tokio::test]
async fn bulk_index_batches_dedupes_and_handles_failures() {
    let seen_batches: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_c = Arc::clone(&seen_batches);

    let (base_url, srv) = spawn_mock_server(Arc::new(move |req| {
        let v: Value = serde_json::from_str(&req.body).unwrap();
        let docs = v["documents"].as_array().unwrap();
        let ids: Vec<String> = docs
            .iter()
            .map(|d| d["id"].as_str().unwrap().to_string())
            .collect();
        let count = ids.len();
        seen_c.lock().unwrap().push(ids);
        (200, vec![], format!(r#"{{"indexed_count":{count}}}"#))
    }))
    .await;

    let client = Kosha::builder()
        .base_url(base_url)
        .api_key("sk-test")
        .build()
        .unwrap();

    let docs = vec![
        Document {
            id: "a".to_string(),
            fields: vec![Field {
                name: "v".to_string(),
                field_type: "Text".to_string(),
                value: "v1".to_string(),
            }],
        },
        // Duplicate within the same batch -> coalesced so last wins.
        Document {
            id: "a".to_string(),
            fields: vec![Field {
                name: "v".to_string(),
                field_type: "Text".to_string(),
                value: "v2".to_string(),
            }],
        },
        Document {
            id: "b".to_string(),
            fields: vec![],
        },
        Document {
            id: "c".to_string(),
            fields: vec![],
        },
    ];

    let res = client
        .native_namespace("demo")
        .bulk_index(
            docs,
            BulkOptions {
                max_docs_per_batch: 2,
                concurrency: 1,
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(res.indexed, 3);
    assert_eq!(res.batches, 2);
    assert!(res.failures.is_empty());
    let batches = seen_batches.lock().unwrap();
    assert_eq!(*batches, vec![vec!["a", "b"], vec!["c"]]);
    srv.abort();
}

#[tokio::test]
async fn paginate_advances_cursor_and_rejects_invalid_options() {
    let page_num = Arc::new(AtomicUsize::new(0));
    let page_c = Arc::clone(&page_num);

    let (base_url, srv) = spawn_mock_server(Arc::new(move |req| {
        let v: Value = serde_json::from_str(&req.body).unwrap();
        let n = page_c.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            assert!(v.get("search_after").is_none());
            (
                200,
                vec![],
                r#"{"results":[{"doc_id":"d1","score":1.0,"fields":[]},{"doc_id":"d2","score":1.0,"fields":[]}],"total_hits":3,"total_hits_relation":"eq"}"#.to_string(),
            )
        } else {
            assert_eq!(v["search_after"], json!(["d2"]));
            (
                200,
                vec![],
                r#"{"results":[{"doc_id":"d3","score":1.0,"fields":[]}],"total_hits":3,"total_hits_relation":"eq"}"#.to_string(),
            )
        }
    }))
    .await;

    let client = Kosha::builder()
        .base_url(base_url)
        .api_key("sk-test")
        .build()
        .unwrap();

    let hits = client
        .native_namespace("demo")
        .search_all(
            SearchRequest {
                query_text: String::new(),
                ..Default::default()
            },
            2,
            None,
        )
        .collect_all()
        .await
        .unwrap();
    let ids: Vec<&str> = hits
        .iter()
        .map(|h| h.doc_id.as_deref().unwrap_or(""))
        .collect();
    assert_eq!(ids, vec!["d1", "d2", "d3"]);

    // Rejects from / rerank / semantic mode.
    let err = client
        .native_namespace("demo")
        .search_all(
            SearchRequest {
                from: Some(10),
                ..Default::default()
            },
            10,
            None,
        )
        .collect_all()
        .await
        .unwrap_err();
    assert!(err.is_config());

    let err = client
        .namespace("demo")
        .iterate(
            "q",
            SearchOptions {
                highlight: vec!["title".to_string()],
                ..Default::default()
            },
            10,
            None,
        )
        .collect_all()
        .await
        .unwrap_err();
    assert!(err.is_config());
    srv.abort();
}

#[tokio::test]
async fn search_many_preserves_order_and_isolates_failures() {
    let (base_url, srv) = spawn_mock_server(Arc::new(move |req| {
        let v: Value = serde_json::from_str(&req.body).unwrap();
        let q = v["query_text"].as_str().unwrap_or("");
        if q == "bad" {
            (
                400,
                vec![],
                r#"{"code":"invalid_query","error":"bad query","retryable":false}"#.to_string(),
            )
        } else {
            (
                200,
                vec![],
                format!(
                    r#"{{"results":[{{"doc_id":"hit-{q}","score":1.0,"fields":[]}}],"total_hits":1,"total_hits_relation":"eq"}}"#
                ),
            )
        }
    }))
    .await;

    let client = Kosha::builder()
        .base_url(base_url)
        .api_key("sk-test")
        .build()
        .unwrap();
    let ns = client.namespace_with_options(
        "demo",
        NamespaceOptions::new().with_consistency(Consistency::Strong),
    );

    let outcomes = ns
        .search_many(
            vec![
                SearchQuery {
                    text: "one".to_string(),
                    options: SearchOptions::default(),
                },
                SearchQuery {
                    text: "bad".to_string(),
                    options: SearchOptions::default(),
                },
                SearchQuery {
                    text: "two".to_string(),
                    options: SearchOptions::default(),
                },
            ],
            2,
            None,
        )
        .await
        .unwrap();

    assert_eq!(outcomes.len(), 3);
    assert_eq!(outcomes[0].index, 0);
    assert_eq!(outcomes[0].outcome.as_ref().unwrap().hits[0].id, "hit-one");
    assert!(outcomes[1]
        .outcome
        .as_ref()
        .unwrap_err()
        .is_invalid_argument());
    assert_eq!(outcomes[2].outcome.as_ref().unwrap().hits[0].id, "hit-two");

    // Exceeding max concurrency is a ConfigError.
    let err = ns
        .search_many(vec![], MAX_SEARCH_MANY_CONCURRENCY + 1, None)
        .await
        .unwrap_err();
    assert!(err.is_config());

    // Semantic/hybrid validation checks.
    let err = ns
        .semantic_search("emb", SemanticOptions::default(), None)
        .await
        .unwrap_err();
    assert!(err.is_config());

    let err = ns
        .hybrid_search("", "emb", HybridOptions::default(), None)
        .await
        .unwrap_err();
    assert!(err.is_config());

    // Raw request works.
    let raw_body = json!({"query_text": "raw"});
    let _: Value = client
        .request(
            Method::POST,
            "/v1/namespaces/demo/search",
            Some(&raw_body),
            None,
        )
        .await
        .unwrap();

    srv.abort();
}

#[tokio::test]
async fn test_set_shards_then_write() {
    let seen = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let seen_c = Arc::clone(&seen);
    let (base_url, srv) = spawn_mock_server(Arc::new(move |req| {
        seen_c.lock().unwrap().push(req.path.clone());
        if req.path == "/v1/namespaces/big/shards" {
            let v: Value = serde_json::from_str(&req.body).unwrap();
            let n = v["shards"].as_i64().unwrap();
            (
                200,
                vec![],
                format!(r#"{{"namespace":"big","shards":{n},"changed":true}}"#),
            )
        } else if req.path == "/v1/namespaces/big/documents" {
            (200, vec![], r#"{"indexed_count":1}"#.to_string())
        } else {
            (
                404,
                vec![],
                r#"{"code":"not_found","error":"bad"}"#.to_string(),
            )
        }
    }))
    .await;

    let client = Kosha::builder()
        .base_url(base_url)
        .api_key("sk-test")
        .build()
        .unwrap();

    let resp = client.set_shards("big", 8, None).await.unwrap();
    assert_eq!(resp.shards, Some(8));
    assert_eq!(resp.changed, Some(true));

    let written = client
        .namespace("big")
        .upsert(
            &[doc_from_value(json!({"id": "1", "body": "hi"})).unwrap()],
            None,
        )
        .await
        .unwrap();
    assert_eq!(written, 1);

    let err = client.set_shards("big", 0, None).await.unwrap_err();
    assert!(err.is_config());

    assert_eq!(
        *seen.lock().unwrap(),
        vec!["/v1/namespaces/big/shards", "/v1/namespaces/big/documents"]
    );
    srv.abort();
}

#[tokio::test]
async fn test_set_shards_on_nonempty_is_400() {
    let has_docs = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let has_docs_c = Arc::clone(&has_docs);
    let (base_url, srv) = spawn_mock_server(Arc::new(move |req| {
        if req.path == "/v1/namespaces/used/documents" {
            has_docs_c.store(true, std::sync::atomic::Ordering::SeqCst);
            (200, vec![], r#"{"indexed_count":1}"#.to_string())
        } else if req.path == "/v1/namespaces/used/shards"
            && has_docs_c.load(std::sync::atomic::Ordering::SeqCst)
        {
            (
                400,
                vec![],
                r#"{"code":"invalid_argument","error":"cannot shard non-empty namespace"}"#
                    .to_string(),
            )
        } else {
            (
                200,
                vec![],
                r#"{"namespace":"used","shards":4,"changed":true}"#.to_string(),
            )
        }
    }))
    .await;

    let client = Kosha::builder()
        .base_url(base_url)
        .api_key("sk-test")
        .build()
        .unwrap();
    let ns = client.namespace("used");
    ns.upsert(
        &[doc_from_value(json!({"id": "1", "body": "x"})).unwrap()],
        None,
    )
    .await
    .unwrap();
    let err = ns.set_shards(4, None).await.unwrap_err();
    assert!(err.is_invalid_argument());
    srv.abort();
}
