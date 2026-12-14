//! End-to-end tests for `kosha migrate verify` (#966):
//! - All 3 verification levels against mock ES/OpenSearch HTTP, Turbopuffer
//!   recordings, and Parquet/JSONL (LanceDB-style) fixtures.
//! - Intentionally injected regressions (missing doc, mistyped keyword field,
//!   degraded vector recall, vector/array field diff, filter/agg mismatch)
//!   verified to fail with clear diffs.
//! - JSON and Markdown cutover report output verification.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use arrow_array::{
    ArrayRef, FixedSizeListArray, Float32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use kosha_core::{FieldSchema, FieldType, NamespaceSchema};
use kosha_migrate::{
    field_schema_for, DebugRecallResult, EsVerifySource, FieldMappingConfig, FileSourceKind,
    FixtureVerifySource, HitEntry, HttpKoshaVerifyClient, KoshaVerifyClient, MigrateError,
    NamespaceStats, NormalizedDoc, QueryResult, TurbopufferRecordingSource, Verifier, VerifyConfig,
    VerifySource, VerifyThresholds,
};
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use tempfile::TempDir;

// ─── Minimal Mock HTTP Server for Real HTTP Wire Tests ─────────────────────

type RouteHandler = Arc<dyn Fn(&str, &str, &str) -> (u16, String) + Send + Sync>;

fn spawn_mock_http_server(handler: RouteHandler) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock http");
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let h = Arc::clone(&handler);
            thread::spawn(move || handle_conn(stream, h));
        }
    });
    format!("http://{addr}")
}

fn handle_conn(mut stream: std::net::TcpStream, handler: RouteHandler) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end;
    loop {
        match stream.read(&mut tmp) {
            Ok(0) => return,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    header_end = pos + 4;
                    break;
                }
            }
            Err(_) => return,
        }
    }
    let headers_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = headers_str.lines();
    let first = lines.next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let path = parts.next().unwrap_or("/").to_string();

    let content_len: usize = lines
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            if k.eq_ignore_ascii_case("content-length") {
                v.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);

    while buf.len() < header_end + content_len {
        match stream.read(&mut tmp) {
            Ok(0) | Err(_) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    }
    let body = String::from_utf8_lossy(&buf[header_end..buf.len().min(header_end + content_len)])
        .to_string();

    let (status, resp_body) = handler(&method, &path, &body);
    let reason = match status {
        200 => "OK",
        404 => "Not Found",
        _ => "Error",
    };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
        resp_body.len()
    );
    let _ = stream.write_all(resp.as_bytes());
}

// ─── In-Memory Mock Kosha Client ───────────────────────────────────────────

struct MockKoshaClient {
    doc_count: u64,
    schema: NamespaceSchema,
    docs: BTreeMap<String, NormalizedDoc>,
    search_responses: Box<dyn Fn(&Value) -> QueryResult + Send + Sync>,
    debug_recall_val: f64,
}

impl KoshaVerifyClient for MockKoshaClient {
    fn namespace_stats(&self, _namespace: &str) -> Result<NamespaceStats, MigrateError> {
        Ok(NamespaceStats {
            document_count: self.doc_count,
            segment_count: 1,
        })
    }

    fn namespace_schema(&self, _namespace: &str) -> Result<NamespaceSchema, MigrateError> {
        Ok(self.schema.clone())
    }

    fn fetch_documents(
        &self,
        _namespace: &str,
        ids: &[String],
    ) -> Result<BTreeMap<String, NormalizedDoc>, MigrateError> {
        let mut out = BTreeMap::new();
        for id in ids {
            if let Some(d) = self.docs.get(id) {
                out.insert(id.clone(), d.clone());
            }
        }
        Ok(out)
    }

    fn search(&self, _namespace: &str, body: &Value) -> Result<(QueryResult, f64), MigrateError> {
        Ok(((self.search_responses)(body), 1.5))
    }

    fn debug_recall(
        &self,
        _namespace: &str,
        field: &str,
        num: usize,
        _top_k: usize,
        _queries: Option<&[Vec<f32>]>,
    ) -> Result<DebugRecallResult, MigrateError> {
        Ok(DebugRecallResult {
            field: field.to_string(),
            avg_recall: self.debug_recall_val,
            avg_ann_count: 10.0,
            avg_exhaustive_count: 10.0,
            queries: num,
        })
    }
}

fn schema_with(entries: &[(&str, FieldType)], vector_dims: &[(&str, u32)]) -> NamespaceSchema {
    let mut fields: BTreeMap<String, FieldSchema> = BTreeMap::new();
    for (name, ft) in entries {
        fields.insert((*name).to_string(), field_schema_for(*ft));
    }
    let mut dims = BTreeMap::new();
    for (name, d) in vector_dims {
        dims.insert((*name).to_string(), *d);
    }
    NamespaceSchema {
        fields,
        vector_dims: dims,
        ..Default::default()
    }
}

// ─── Test 1: End-to-End HTTP Mock ES/OpenSearch <-> Mock Kosha (All 3 Levels) ──

#[test]
fn verify_all_three_levels_against_mock_es_and_kosha_http() {
    let dir = TempDir::new().unwrap();

    // Mock Elasticsearch HTTP server
    let es_host = spawn_mock_http_server(Arc::new(|method, path, body| match (method, path) {
        ("GET", "/products/_count") => (200, json!({"count": 3}).to_string()),
        ("GET", "/products/_mapping") => (
            200,
            json!({
                "products": {
                    "mappings": {
                        "properties": {
                            "title": { "type": "text" },
                            "sku": { "type": "keyword" },
                            "tags": { "type": "keyword" },
                            "created_at": { "type": "date" },
                            "price": { "type": "double" },
                            "embedding": { "type": "dense_vector", "dims": 4 }
                        }
                    }
                }
            })
            .to_string(),
        ),
        ("POST", "/products/_search") => {
            let req: Value = serde_json::from_str(body).unwrap_or(Value::Null);
            if req.get("aggs").is_some() {
                return (
                    200,
                    json!({
                        "hits": { "total": { "value": 3 }, "hits": [] },
                        "aggregations": {
                            "by_sku": {
                                "buckets": [
                                    { "key": "SKU-1", "doc_count": 1 },
                                    { "key": "SKU-2", "doc_count": 2 }
                                ]
                            }
                        }
                    })
                    .to_string(),
                );
            }
            if req.get("query").and_then(|q| q.get("match")).is_some() {
                return (
                    200,
                    json!({
                        "hits": {
                            "total": { "value": 2 },
                            "hits": [
                                { "_id": "p1", "_score": 4.2 },
                                { "_id": "p2", "_score": 3.1 }
                            ]
                        }
                    })
                    .to_string(),
                );
            }
            // Default sample docs
            (
                200,
                json!({
                    "hits": {
                        "total": { "value": 3 },
                        "hits": [
                            {
                                "_id": "p1",
                                "_source": {
                                    "title": "Rust search engine",
                                    "sku": "SKU-1",
                                    "tags": ["fast", "rust"],
                                    "created_at": "2025-06-15T00:00:00Z",
                                    "price": 49.5,
                                    "embedding": [1.0, 0.0, 0.0, 0.0]
                                }
                            },
                            {
                                "_id": "p2",
                                "_source": {
                                    "title": "Vector database",
                                    "sku": "SKU-2",
                                    "tags": ["vector", "ann"],
                                    "created_at": "2025-06-16T12:30:00+00:00",
                                    "price": 99.0,
                                    "embedding": [0.0, 1.0, 0.0, 0.0]
                                }
                            },
                            {
                                "_id": "p3",
                                "_source": {
                                    "title": "Hybrid retrieval",
                                    "sku": "SKU-2",
                                    "tags": ["hybrid"],
                                    "created_at": "2025-06-17T00:00:00Z",
                                    "price": 19.99,
                                    "embedding": [0.0, 0.0, 1.0, 0.0]
                                }
                            }
                        ]
                    }
                })
                .to_string(),
            )
        }
        _ => (404, json!({"error": "not found"}).to_string()),
    }));

    // Mock Kosha HTTP server
    let kosha_host = spawn_mock_http_server(Arc::new(|method, path, body| match (method, path) {
        ("GET", "/v1/namespaces/products/stats") => {
            (200, json!({"documents": 3, "segments": 1}).to_string())
        }
        ("GET", "/v1/namespaces/products/schema") => {
            let s = schema_with(
                &[
                    ("title", FieldType::Text),
                    ("sku", FieldType::Keyword),
                    ("tags", FieldType::Keyword),
                    ("created_at", FieldType::Date),
                    ("price", FieldType::Float),
                    ("embedding", FieldType::Vector),
                ],
                &[("embedding", 4)],
            );
            (
                200,
                json!({"namespace": "products", "schema": s}).to_string(),
            )
        }
        ("POST", "/v1/namespaces/products/_debug/recall") => (
            200,
            json!({
                "avg_recall": 0.98,
                "avg_ann_count": 10.0,
                "avg_exhaustive_count": 10.0,
                "queries": 20
            })
            .to_string(),
        ),
        ("POST", "/v1/namespaces/products/search") => {
            let req: Value = serde_json::from_str(body).unwrap_or(Value::Null);
            // Document fetch by IDs
            if req.get("filter").and_then(|f| f.get("ids")).is_some() {
                return (
                    200,
                    json!({
                        "total_hits": 3,
                        "results": [
                            {
                                "doc_id": "p1",
                                "score": 1.0,
                                "fields": [
                                    {"name": "title", "field_type": "Text", "value": "Rust search engine"},
                                    {"name": "sku", "field_type": "Keyword", "value": "SKU-1"},
                                    // Order reversed to test array membership equivalence
                                    {"name": "tags", "field_type": "Keyword", "value": "[\"rust\",\"fast\"]"},
                                    // Equivalent UTC offset representation to test date normalization
                                    {"name": "created_at", "field_type": "Date", "value": "2025-06-15T00:00:00+00:00"},
                                    {"name": "price", "field_type": "Float", "value": "49.5"},
                                    {"name": "embedding", "field_type": "Vector", "value": "[1.0, 0.0, 0.0, 0.0]"}
                                ]
                            },
                            {
                                "doc_id": "p2",
                                "score": 1.0,
                                "fields": [
                                    {"name": "title", "field_type": "Text", "value": "Vector database"},
                                    {"name": "sku", "field_type": "Keyword", "value": "SKU-2"},
                                    {"name": "tags", "field_type": "Keyword", "value": "[\"ann\",\"vector\"]"},
                                    {"name": "created_at", "field_type": "Date", "value": "2025-06-16T12:30:00Z"},
                                    {"name": "price", "field_type": "Float", "value": "99.0"},
                                    {"name": "embedding", "field_type": "Vector", "value": "[0.0, 1.0, 0.0, 0.0]"}
                                ]
                            },
                            {
                                "doc_id": "p3",
                                "score": 1.0,
                                "fields": [
                                    {"name": "title", "field_type": "Text", "value": "Hybrid retrieval"},
                                    {"name": "sku", "field_type": "Keyword", "value": "SKU-2"},
                                    {"name": "tags", "field_type": "Keyword", "value": "[\"hybrid\"]"},
                                    {"name": "created_at", "field_type": "Date", "value": "2025-06-17T00:00:00Z"},
                                    {"name": "price", "field_type": "Float", "value": "19.99"},
                                    {"name": "embedding", "field_type": "Vector", "value": "[0.0, 0.0, 1.0, 0.0]"}
                                ]
                            }
                        ]
                    })
                    .to_string(),
                );
            }
            if req.get("aggs").is_some() {
                return (
                    200,
                    json!({
                        "total_hits": 3,
                        "results": [],
                        "aggregations": {
                            "by_sku": {
                                "buckets": [
                                    { "key": "SKU-2", "doc_count": 2 },
                                    { "key": "SKU-1", "doc_count": 1 }
                                ]
                            }
                        }
                    })
                    .to_string(),
                );
            }
            if req.get("knn").is_some() {
                return (
                    200,
                    json!({
                        "total_hits": 2,
                        "results": [
                            { "doc_id": "p1", "score": 0.99 },
                            { "doc_id": "p2", "score": 0.80 }
                        ]
                    })
                    .to_string(),
                );
            }
            (
                200,
                json!({
                    "total_hits": 2,
                    "results": [
                        { "doc_id": "p1", "score": 4.18 },
                        { "doc_id": "p2", "score": 3.09 }
                    ]
                })
                .to_string(),
            )
        }
        _ => (404, json!({"error": "not found"}).to_string()),
    }));

    // Write Level 3 queries JSONL (live ES BM25 + agg + recorded kNN)
    let queries_path = dir.path().join("queries.jsonl");
    std::fs::write(
        &queries_path,
        concat!(
            "{\"name\":\"bm25-rust\",\"kind\":\"bm25\",\"kosha_query\":{\"query_text\":\"rust\",\"max_results\":10},\"source_query\":{\"query\":{\"match\":{\"title\":\"rust\"}},\"size\":10}}\n",
            "{\"name\":\"agg-sku\",\"kind\":\"aggregation\",\"kosha_query\":{\"query_text\":\"\",\"max_results\":0,\"aggs\":{\"by_sku\":{\"terms\":{\"field\":\"sku\"}}}},\"source_query\":{\"size\":0,\"aggs\":{\"by_sku\":{\"terms\":{\"field\":\"sku\"}}}}}\n",
            "{\"name\":\"knn-q1\",\"kind\":\"knn\",\"kosha_query\":{\"query_text\":\"\",\"knn\":{\"field\":\"embedding\",\"vector\":[1,0,0,0],\"k\":2},\"max_results\":2},\"expected\":{\"hits\":[{\"id\":\"p1\",\"score\":0.99},{\"id\":\"p2\",\"score\":0.80}]}}\n"
        ),
    )
    .unwrap();

    let source = EsVerifySource::new(&es_host, "products", None, Duration::from_secs(5)).unwrap();
    let kosha = HttpKoshaVerifyClient::new(&kosha_host, None, Duration::from_secs(5)).unwrap();
    let mut cfg = VerifyConfig::new("products");
    cfg.sample = 3;
    cfg.queries_path = Some(queries_path);
    cfg.debug_recall = true;

    let report = Verifier::run(&source, &kosha, &cfg).unwrap();
    assert!(
        report.passed,
        "expected PASS, got failures: {:?}",
        report.failures
    );
    assert!(report.level1.passed);
    assert_eq!(report.level1.source_doc_count, 3);
    assert_eq!(report.level1.kosha_doc_count, 3);

    let l2 = report.level2.as_ref().unwrap();
    assert!(l2.passed);
    assert_eq!(l2.sampled_count, 3);
    assert_eq!(l2.matched_count, 3);

    let l3 = report.level3.as_ref().unwrap();
    assert!(l3.passed);
    assert_eq!(l3.total_queries, 3);
    assert_eq!(l3.mean_top_k_overlap, Some(1.0));
    assert_eq!(l3.mean_ndcg_at_k, Some(1.0));
    assert_eq!(l3.mean_knn_recall_at_k, Some(1.0));
    assert_eq!(l3.debug_recall.as_ref().unwrap().avg_recall, 0.98);
    assert!(l3.kosha_latency.is_some());
    assert!(l3.source_latency.is_some());

    // Verify JSON & Markdown report outputs
    let json_path = dir.path().join("report.json");
    let md_path = dir.path().join("report.md");
    report.write_json(&json_path).unwrap();
    report.write_markdown(&md_path).unwrap();
    let parsed: Value =
        serde_json::from_str(&std::fs::read_to_string(&json_path).unwrap()).unwrap();
    assert_eq!(parsed["passed"], true);
    let md = std::fs::read_to_string(&md_path).unwrap();
    assert!(md.contains("Kosha Migration Verification Report: PASS"));
    assert!(md.contains("Level 1: Count & Schema"));
    assert!(md.contains("Level 2: Document Fidelity"));
    assert!(md.contains("Level 3: Query & Recall"));
    assert!(md.contains("_debug/recall(embedding)"));
}

// ─── Test 2: Turbopuffer Recording Fixture (All 3 Levels) ──────────────────

#[test]
fn verify_all_three_levels_against_turbopuffer_recording() {
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let rec_path = repo_root.join("scripts/turbopuffer_replay/fixtures/recording.jsonl");
    let schema_path = repo_root.join("scripts/turbopuffer_replay/fixtures/schema.json");
    assert!(rec_path.exists(), "fixture missing: {}", rec_path.display());

    let source = TurbopufferRecordingSource::from_files(&rec_path, Some(&schema_path)).unwrap();
    let total_docs = source.doc_count().unwrap();
    assert!(total_docs > 0);
    let queries = source.recorded_queries().unwrap();
    assert!(!queries.is_empty());

    // Build a matching mock Kosha backed by the recording's own state & recorded query answers.
    let all_docs = source
        .sample_documents(total_docs as usize, None, 1)
        .unwrap();
    let docs_map: BTreeMap<String, NormalizedDoc> =
        all_docs.into_iter().map(|d| (d.id.clone(), d)).collect();
    let expected_schema = source.expected_schema().unwrap();
    let mut k_fields = BTreeMap::new();
    let mut k_dims = BTreeMap::new();
    for (name, ef) in &expected_schema.fields {
        if let Some(ft) = ef.field_type {
            k_fields.insert(name.clone(), field_schema_for(ft));
        }
        if let Some(dim) = ef.vector_dim {
            k_dims.insert(name.clone(), dim as u32);
        }
    }
    let kosha_schema = NamespaceSchema {
        fields: k_fields,
        vector_dims: k_dims,
        ..Default::default()
    };

    // Map each Kosha search body string -> recorded expected QueryResult
    let mut answer_map: BTreeMap<String, QueryResult> = BTreeMap::new();
    for q in &queries {
        if let Some(exp) = &q.expected {
            answer_map.insert(q.kosha_query.to_string(), exp.clone());
        }
    }
    let answer_map = Arc::new(answer_map);

    let kosha = MockKoshaClient {
        doc_count: total_docs,
        schema: kosha_schema,
        docs: docs_map,
        search_responses: Box::new(move |body| {
            answer_map
                .get(&body.to_string())
                .cloned()
                .unwrap_or_default()
        }),
        debug_recall_val: 0.99,
    };

    let mut cfg = VerifyConfig::new("tpuf-synthetic");
    cfg.sample = 15;
    cfg.stratify_field = Some("category".into());
    cfg.debug_recall = true;

    let report = Verifier::run(&source, &kosha, &cfg).unwrap();
    assert!(
        report.passed,
        "expected PASS, failures: {:?}",
        report.failures
    );
    assert_eq!(report.level2.as_ref().unwrap().matched_count, 15);
    assert!(report.level3.as_ref().unwrap().total_queries > 0);
}

// ─── Test 3: Parquet / LanceDB-Style Fixture + Intentional Regressions ───────

fn write_parquet_fixture(path: &std::path::Path) {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Utf8, false),
        ArrowField::new("title", DataType::Utf8, false),
        ArrowField::new("sku", DataType::Utf8, false),
        ArrowField::new("price", DataType::Int64, false),
        ArrowField::new(
            "embedding",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float32, true)),
                4,
            ),
            false,
        ),
    ]));
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["d1", "d2", "d3", "d4"]));
    let titles: ArrayRef = Arc::new(StringArray::from(vec![
        "alpha search",
        "beta vector",
        "gamma hybrid",
        "delta recall",
    ]));
    let skus: ArrayRef = Arc::new(StringArray::from(vec!["K1", "K2", "K3", "K4"]));
    let prices: ArrayRef = Arc::new(Int64Array::from(vec![10, 20, 30, 40]));
    let values = Float32Array::from(vec![
        1.0, 0.0, 0.0, 0.0, // d1
        0.0, 1.0, 0.0, 0.0, // d2
        0.0, 0.0, 1.0, 0.0, // d3
        0.0, 0.0, 0.0, 1.0, // d4
    ]);
    let emb: ArrayRef = Arc::new(
        FixedSizeListArray::try_new(
            Arc::new(ArrowField::new("item", DataType::Float32, true)),
            4,
            Arc::new(values),
            None,
        )
        .unwrap(),
    );
    let batch = RecordBatch::try_new(schema.clone(), vec![ids, titles, skus, prices, emb]).unwrap();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

#[test]
fn detects_injected_regressions_missing_doc_mistyped_keyword_and_degraded_recall() {
    let dir = TempDir::new().unwrap();
    let pq_path = dir.path().join("lancedb_table.parquet");
    write_parquet_fixture(&pq_path);

    let mut mapping = FieldMappingConfig::default();
    mapping.keyword_fields.insert("sku".into());
    let source = FixtureVerifySource::from_file(
        FileSourceKind::Parquet,
        pq_path.to_str().unwrap(),
        mapping,
        None,
    )
    .unwrap();

    // Queries JSONL with one kNN query and one filter count query
    let queries_path = dir.path().join("queries.jsonl");
    std::fs::write(
        &queries_path,
        concat!(
            "{\"name\":\"knn-1\",\"kind\":\"knn\",\"kosha_query\":{\"query_text\":\"\",\"knn\":{\"field\":\"embedding\",\"vector\":[1,0,0,0],\"k\":2},\"max_results\":2},\"expected\":{\"hits\":[{\"id\":\"d1\",\"score\":1.0},{\"id\":\"d2\",\"score\":0.5}]}}\n",
            "{\"name\":\"filter-1\",\"kind\":\"count\",\"kosha_query\":{\"query_text\":\"\",\"filter\":{\"term\":{\"sku\":\"K1\"}},\"max_results\":0},\"expected\":{\"total\":1}}\n"
        ),
    )
    .unwrap();

    // Inject ALL THREE required regressions simultaneously:
    // 1. Missing doc: Kosha only has 3 of 4 docs (`d4` missing).
    // 2. Mistyped keyword field: `sku` is indexed as Text instead of Keyword.
    // 3. Degraded vector recall: kNN returns wrong IDs (`d3`, `d4`) AND `_debug/recall` is 0.60 < 0.95.
    // 4. Plus perturbed vector on `d2` in Level 2 and wrong count on `filter-1`.
    let mut docs = BTreeMap::new();
    for d in source.sample_documents(4, None, 1).unwrap() {
        if d.id == "d4" {
            continue; // Regression 1: missing doc
        }
        let mut d_mod = d.clone();
        if d_mod.id == "d2" {
            // Regression 4: corrupted vector
            d_mod
                .fields
                .insert("embedding".into(), json!([0.0, 0.0, 0.0, 1.0]));
        }
        docs.insert(d_mod.id.clone(), d_mod);
    }

    let bad_schema = schema_with(
        &[
            ("title", FieldType::Text),
            ("sku", FieldType::Text), // Regression 2: Keyword mistyped as Text!
            ("price", FieldType::Integer),
            ("embedding", FieldType::Vector),
        ],
        &[("embedding", 4)],
    );

    let kosha = MockKoshaClient {
        doc_count: 3, // Regression 1: missing 1 doc
        schema: bad_schema,
        docs,
        search_responses: Box::new(|body| {
            if body.get("knn").is_some() {
                // Regression 3: degraded kNN recall (0/2 hits match expected d1, d2)
                QueryResult {
                    hits: vec![
                        HitEntry {
                            id: "d3".into(),
                            score: Some(0.4),
                        },
                        HitEntry {
                            id: "d4".into(),
                            score: Some(0.3),
                        },
                    ],
                    total: Some(2),
                    aggregations: None,
                }
            } else {
                // Filter count mismatch: returns 0 instead of 1
                QueryResult {
                    hits: vec![],
                    total: Some(0),
                    aggregations: None,
                }
            }
        }),
        debug_recall_val: 0.60, // Regression 3: below min_recall=0.95
    };

    let mut cfg = VerifyConfig::new("lancedb-ns");
    cfg.sample = 4;
    cfg.queries_path = Some(queries_path);
    cfg.debug_recall = true;
    cfg.thresholds = VerifyThresholds {
        min_recall: 0.95,
        max_doc_diff: 0,
        ..Default::default()
    };

    let report = Verifier::run(&source, &kosha, &cfg).unwrap();
    assert!(
        !report.passed,
        "expected FAIL when regressions are injected"
    );

    // Level 1 caught missing doc count AND mistyped keyword field
    assert!(!report.level1.passed);
    assert_eq!(report.level1.doc_count_diff, 1);
    assert_eq!(report.level1.type_mismatches.len(), 1);
    assert_eq!(report.level1.type_mismatches[0].field, "sku");
    assert_eq!(report.level1.type_mismatches[0].expected, "Keyword");
    assert_eq!(report.level1.type_mismatches[0].actual, "Text");

    // Level 2 caught missing doc `d4` AND perturbed vector on `d2`
    let l2 = report.level2.as_ref().unwrap();
    assert!(!l2.passed);
    assert_eq!(l2.missing_doc_ids, vec!["d4".to_string()]);
    let d2_diff = l2.diffs.iter().find(|d| d.doc_id == "d2").unwrap();
    assert_eq!(d2_diff.field_diffs[0].kind, "vector_mismatch");

    // Level 3 caught degraded kNN recall, degraded _debug/recall, and filter count mismatch
    let l3 = report.level3.as_ref().unwrap();
    assert!(!l3.passed);
    assert_eq!(l3.mean_knn_recall_at_k, Some(0.0));
    assert_eq!(l3.debug_recall.as_ref().unwrap().avg_recall, 0.60);
    assert_eq!(l3.filter_mismatches, 1);

    let summary = report.render_summary_table();
    assert!(summary.contains("OVERALL: FAIL"));
    assert!(summary.contains("sku"));
    assert!(summary.contains("recall"));
    let md = report.render_markdown();
    assert!(md.contains("Kosha Migration Verification Report: FAIL"));
    assert!(md.contains("missing in Kosha"));
}

#[test]
fn metric_helpers_handle_ties_dates_and_vectors() {
    use kosha_migrate::{
        cosine_similarity, hit_score_correlation, knn_recall_at_k, l2_distance, ndcg_at_k,
        parse_date_epoch_ms, tie_tolerant_rank_mismatch, top_k_overlap,
    };

    // Tied scores within 1% tolerance may swap order without failing rank check
    let exp = vec![
        HitEntry {
            id: "a".into(),
            score: Some(3.00),
        },
        HitEntry {
            id: "b".into(),
            score: Some(2.99),
        },
        HitEntry {
            id: "c".into(),
            score: Some(1.00),
        },
    ];
    let act_swapped = vec![
        HitEntry {
            id: "b".into(),
            score: Some(3.00),
        },
        HitEntry {
            id: "a".into(),
            score: Some(2.99),
        },
        HitEntry {
            id: "c".into(),
            score: Some(1.00),
        },
    ];
    assert!(tie_tolerant_rank_mismatch(&exp, &act_swapped, 0.01).is_none());
    assert!((top_k_overlap(&exp, &act_swapped, 3) - 1.0).abs() < 1e-9);
    assert!(ndcg_at_k(&exp, &act_swapped, 3) > 0.90);

    // Non-tied swap fails rank check
    let act_bad = vec![
        HitEntry {
            id: "c".into(),
            score: Some(3.00),
        },
        HitEntry {
            id: "b".into(),
            score: Some(2.00),
        },
        HitEntry {
            id: "a".into(),
            score: Some(1.00),
        },
    ];
    assert!(tie_tolerant_rank_mismatch(&exp, &act_bad, 0.01).is_some());

    // Tie-tolerant kNN recall@2 when tail ties
    let knn_exp = vec![
        HitEntry {
            id: "v1".into(),
            score: Some(0.95),
        },
        HitEntry {
            id: "v2".into(),
            score: Some(0.95),
        },
    ];
    let knn_act = vec![
        HitEntry {
            id: "v1".into(),
            score: Some(0.95),
        },
        HitEntry {
            id: "v99".into(),
            score: Some(0.95),
        },
    ];
    assert!((knn_recall_at_k(&knn_exp, &knn_act, 2, 0.01) - 1.0).abs() < 1e-9);

    // Pearson correlation on perfectly correlated scores
    let corr = hit_score_correlation(&exp, &exp).unwrap();
    assert!((corr - 1.0).abs() < 1e-9);

    // Date normalization across Z, +00:00, and epoch-ms
    let d1 = parse_date_epoch_ms(&json!("2025-06-15T00:00:00Z")).unwrap();
    let d2 = parse_date_epoch_ms(&json!("2025-06-15T00:00:00+00:00")).unwrap();
    let d3 = parse_date_epoch_ms(&json!("2025-06-15")).unwrap();
    assert_eq!(d1, d2);
    assert_eq!(d2, d3);

    // Vector cosine & L2
    assert!((cosine_similarity(&[1.0, 0.0], &[1.0, 0.0]) - 1.0).abs() < 1e-9);
    assert!(l2_distance(&[1.0, 0.0], &[1.0, 0.0]) < 1e-9);
    assert!((l2_distance(&[0.0, 0.0], &[3.0, 4.0]) - 5.0).abs() < 1e-9);
}

#[test]
fn report_source_uri_masks_credentials() {
    use kosha_migrate::verify::redact_uri_credentials;
    assert_eq!(
        redact_uri_credentials("https://elastic:s3cret@es.example.com:9200/products"),
        "https://***:***@es.example.com:9200/products"
    );
    assert_eq!(
        redact_uri_credentials("https://token@es.example.com"),
        "https://***@es.example.com/"
    );
    assert_eq!(
        redact_uri_credentials("http://localhost:9200"),
        "http://localhost:9200"
    );
    assert_eq!(
        redact_uri_credentials("./exports/*.parquet"),
        "./exports/*.parquet"
    );
}
