//! Automated integration tests for Qdrant, Pinecone (online + offline Parquet),
//! Weaviate, Meilisearch, and Typesense source connectors (#967).

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use kosha_core::{Document, FieldType, NamespaceSchema, SparseVector};
use kosha_migrate::{
    FieldMappingConfig, KoshaSink, MeilisearchConfig, MeilisearchConnector, MigrateError,
    MigrationConfig, MigrationEngine, NamespaceStats, PineconeConfig, PineconeConnector,
    QdrantConfig, QdrantConnector, SourceConnector, TypesenseConfig, TypesenseConnector,
    WeaviateConfig, WeaviateConnector,
};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use serde_json::{json, Value};
use tempfile::TempDir;

// ─── Embedded mock HTTP/1.1 server ──────────────────────────────────────────

#[derive(Debug, Clone)]
struct MockRequest {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: String,
}

struct MockResponse {
    status: u16,
    content_type: &'static str,
    body: String,
}

impl MockResponse {
    fn json(val: Value) -> Self {
        Self {
            status: 200,
            content_type: "application/json",
            body: val.to_string(),
        }
    }

    fn text(body: impl Into<String>) -> Self {
        Self {
            status: 200,
            content_type: "text/plain",
            body: body.into(),
        }
    }

    fn not_found(msg: impl Into<String>) -> Self {
        Self {
            status: 404,
            content_type: "application/json",
            body: json!({ "error": msg.into() }).to_string(),
        }
    }
}

struct MockHttpServer {
    url: String,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockHttpServer {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(&MockRequest) -> MockResponse + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let handler = Arc::new(handler);

        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let h = Arc::clone(&handler);
                        thread::spawn(move || {
                            if let Some(req) = read_http_request(&mut stream) {
                                let resp = h(&req);
                                let status_text = match resp.status {
                                    200 => "OK",
                                    404 => "Not Found",
                                    _ => "Error",
                                };
                                let header = format!(
                                    "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                    resp.status,
                                    status_text,
                                    resp.content_type,
                                    resp.body.len()
                                );
                                let _ = stream.write_all(header.as_bytes());
                                let _ = stream.write_all(resp.body.as_bytes());
                                let _ = stream.flush();
                            }
                        });
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            url: format!("http://{addr}"),
            stop,
            handle: Some(handle),
        }
    }
}

impl Drop for MockHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_request(stream: &mut std::net::TcpStream) -> Option<MockRequest> {
    let mut reader = BufReader::new(stream.try_clone().ok()?);
    let mut first_line = String::new();
    if reader.read_line(&mut first_line).ok()? == 0 {
        return None;
    }
    let parts: Vec<&str> = first_line.split_whitespace().collect();
    if parts.len() < 2 {
        return None;
    }
    let method = parts[0].to_string();
    let path = parts[1].to_string();

    let mut headers = BTreeMap::new();
    let mut content_length = 0usize;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).ok()? == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim().to_string();
            if key == "content-length" {
                content_length = val.parse().unwrap_or(0);
            }
            headers.insert(key, val);
        }
    }

    let mut body_bytes = vec![0u8; content_length];
    if content_length > 0 {
        reader.read_exact(&mut body_bytes).ok()?;
    }
    let body = String::from_utf8_lossy(&body_bytes).into_owned();
    Some(MockRequest {
        method,
        path,
        headers,
        body,
    })
}

fn query_params(path: &str) -> Vec<(String, String)> {
    let Some((_, q)) = path.split_once('?') else {
        return Vec::new();
    };
    q.split('&')
        .filter(|p| !p.is_empty())
        .map(|pair| {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            (
                urlencoding::decode(k).unwrap_or_default().into_owned(),
                urlencoding::decode(v).unwrap_or_default().into_owned(),
            )
        })
        .collect()
}

fn query_param(path: &str, key: &str) -> Option<String> {
    query_params(path)
        .into_iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v)
}

// ─── In-memory KoshaSink with synonym set & crash-injection support ─────────

#[derive(Default)]
struct TestSink {
    events: Mutex<Vec<String>>,
    synonym_sets: Mutex<BTreeMap<String, Vec<String>>>,
    schemas: Mutex<BTreeMap<String, Option<NamespaceSchema>>>,
    docs: Mutex<BTreeMap<String, BTreeMap<String, Document>>>,
    write_calls: AtomicU64,
    fail_after_writes: Option<u64>,
}

impl TestSink {
    fn new() -> Self {
        Self::default()
    }

    fn with_fail_after(n: u64) -> Self {
        Self {
            fail_after_writes: Some(n),
            ..Default::default()
        }
    }

    fn doc_count(&self, ns: &str) -> usize {
        self.docs
            .lock()
            .unwrap()
            .get(ns)
            .map(BTreeMap::len)
            .unwrap_or(0)
    }

    fn get_doc(&self, ns: &str, id: &str) -> Option<Document> {
        self.docs
            .lock()
            .unwrap()
            .get(ns)
            .and_then(|m| m.get(id))
            .cloned()
    }
}

impl KoshaSink for TestSink {
    fn ensure_namespace(
        &self,
        namespace: &str,
        schema: Option<&NamespaceSchema>,
    ) -> Result<(), MigrateError> {
        self.events
            .lock()
            .unwrap()
            .push(format!("namespace:{namespace}"));
        self.schemas
            .lock()
            .unwrap()
            .insert(namespace.to_string(), schema.cloned());
        Ok(())
    }

    fn ensure_synonym_set(&self, name: &str, rules: &[String]) -> Result<(), MigrateError> {
        self.events.lock().unwrap().push(format!("synonym:{name}"));
        self.synonym_sets
            .lock()
            .unwrap()
            .insert(name.to_string(), rules.to_vec());
        Ok(())
    }

    fn write_batch(
        &self,
        namespace: &str,
        documents: &[Document],
    ) -> Result<(u64, u64), MigrateError> {
        let call = self.write_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(limit) = self.fail_after_writes {
            if call > limit {
                return Err(MigrateError::Sink("simulated crash".into()));
            }
        }
        let mut guard = self.docs.lock().unwrap();
        let entry = guard.entry(namespace.to_string()).or_default();
        for d in documents {
            entry.insert(d.id.0.clone(), d.clone());
        }
        Ok((documents.len() as u64, 0))
    }

    fn flush(&self, _namespace: &str) -> Result<(), MigrateError> {
        Ok(())
    }

    fn namespace_stats(&self, namespace: &str) -> Result<NamespaceStats, MigrateError> {
        Ok(NamespaceStats {
            document_count: self.doc_count(namespace) as u64,
            segment_count: 1,
        })
    }
}

// ─── 1. Qdrant connector test ───────────────────────────────────────────────

#[test]
fn qdrant_inspect_stream_named_and_sparse_vectors_and_resume() {
    let points = [
        json!({
            "id": 1,
            "vector": {
                "dense": [0.1, 0.2, 0.3, 0.4],
                "bm25": { "indices": [1, 7], "values": [0.8, 0.4] }
            },
            "payload": {
                "title": "First doc",
                "category": "news",
                "views": 42,
                "loc": { "lat": 37.77, "lon": -122.41 }
            }
        }),
        json!({
            "id": 2,
            "vector": {
                "dense": [0.2, 0.3, 0.4, 0.5],
                "bm25": { "indices": [2, 9], "values": [0.5, 0.9] }
            },
            "payload": { "title": "Second doc", "category": "tech", "views": 100 }
        }),
        json!({
            "id": 3,
            "vector": { "dense": [0.3, 0.4, 0.5, 0.6] },
            "payload": { "title": "Third doc", "category": "news", "views": 7 }
        }),
        json!({
            "id": 4,
            "vector": { "dense": [0.4, 0.5, 0.6, 0.7] },
            "payload": { "title": "Fourth doc", "category": "books", "views": 12 }
        }),
        json!({
            "id": 5,
            "vector": { "dense": [0.5, 0.6, 0.7, 0.8] },
            "payload": { "title": "Fifth doc", "category": "books", "views": 99 }
        }),
    ];

    let server = MockHttpServer::start(move |req| {
        assert_eq!(
            req.headers.get("api-key").map(String::as_str),
            Some("qdrant-secret")
        );
        match (req.method.as_str(), req.path.as_str()) {
            ("GET", "/collections/articles") => MockResponse::json(json!({
                "result": {
                    "points_count": points.len(),
                    "config": {
                        "params": {
                            "vectors": {
                                "dense": { "size": 4, "distance": "Dot" }
                            },
                            "sparse_vectors": {
                                "bm25": {}
                            }
                        }
                    },
                    "payload_schema": {
                        "category": { "data_type": "keyword" },
                        "views": { "data_type": "integer" },
                        "loc": { "data_type": "geo" }
                    }
                }
            })),
            ("POST", "/collections/articles/points/scroll") => {
                let body: Value = serde_json::from_str(&req.body).unwrap();
                let limit = body.get("limit").and_then(Value::as_u64).unwrap_or(10) as usize;
                let start_idx = body
                    .get("offset")
                    .and_then(Value::as_u64)
                    .map(|id| {
                        points
                            .iter()
                            .position(|p| p["id"].as_u64() == Some(id))
                            .unwrap_or(points.len())
                    })
                    .unwrap_or(0);
                let end_idx = (start_idx + limit).min(points.len());
                let slice = points[start_idx..end_idx].to_vec();
                let next_offset = if end_idx < points.len() {
                    points[end_idx]["id"].clone()
                } else {
                    Value::Null
                };
                MockResponse::json(json!({
                    "result": {
                        "points": slice,
                        "next_page_offset": next_offset
                    }
                }))
            }
            _ => MockResponse::not_found(format!("unexpected {} {}", req.method, req.path)),
        }
    });

    let mut cfg = QdrantConfig::new(&server.url, "articles", FieldMappingConfig::default());
    cfg.api_key = Some("qdrant-secret".into());
    cfg.page_size = 2;
    let connector = QdrantConnector::new(cfg).unwrap();

    // 1) Inspect
    let report = connector.inspect().unwrap();
    assert_eq!(report.source_kind, "qdrant");
    assert_eq!(report.estimated_rows, Some(5));
    assert_eq!(report.schema.vector_dims.get("dense"), Some(&4));
    assert!(report.schema.fields.contains_key("bm25"));
    assert!(report.schema.fields.contains_key("category"));
    assert!(report.schema.fields.contains_key("loc"));
    assert!(report.warnings.iter().any(|w| w.contains("Dot")));

    // 2) Simulated mid-run crash + checkpoint resume
    let dir = TempDir::new().unwrap();
    let ckpt = dir.path().join("qdrant.ckpt.json");

    let sink_fail = TestSink::with_fail_after(1);
    let mut mcfg = MigrationConfig::new("articles_ns");
    mcfg.batch_size = 2;
    mcfg.workers = 1;
    mcfg.checkpoint_file = Some(ckpt.clone());
    mcfg.quiet = true;
    assert!(MigrationEngine::run(&connector, Some(&sink_fail), &mcfg).is_err());
    assert_eq!(sink_fail.doc_count("articles_ns"), 2);

    // Resume into fresh sink carrying over already-written docs.
    let sink_resume = TestSink::new();
    {
        let mut dst = sink_resume.docs.lock().unwrap();
        *dst = sink_fail.docs.lock().unwrap().clone();
    }
    mcfg.resume = true;
    let res = MigrationEngine::run(&connector, Some(&sink_resume), &mcfg).unwrap();
    assert_eq!(res.docs_written, 3);
    assert_eq!(res.count_verified, Some(true));
    assert_eq!(sink_resume.doc_count("articles_ns"), 5);

    let d1 = sink_resume.get_doc("articles_ns", "1").unwrap();
    assert!(d1
        .fields
        .iter()
        .any(|f| f.name == "dense" && f.field_type == FieldType::Vector));
    let sparse_f = d1
        .fields
        .iter()
        .find(|f| f.name == "bm25" && f.field_type == FieldType::SparseVector)
        .expect("bm25 sparse vector");
    let sv: SparseVector = serde_json::from_str(&sparse_f.value).unwrap();
    assert_eq!(sv.indices, vec![1, 7]);
    assert!(d1
        .fields
        .iter()
        .any(|f| f.name == "category" && f.field_type == FieldType::Keyword && f.value == "news"));
    assert!(d1
        .fields
        .iter()
        .any(|f| f.name == "loc" && f.field_type == FieldType::GeoPoint));
}

// ─── 2. Pinecone online connector test ──────────────────────────────────────

#[test]
fn pinecone_online_multi_namespace_sparse_and_resume() {
    let mut ns_data: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    ns_data.insert(
        "ns-a".into(),
        vec![
            json!({
                "id": "a1",
                "values": [0.1, 0.2, 0.3, 0.4],
                "sparseValues": { "indices": [3, 10], "values": [1.0, 0.5] },
                "metadata": { "category": "ml", "year": 2025 }
            }),
            json!({
                "id": "a2",
                "values": [0.2, 0.3, 0.4, 0.5],
                "metadata": { "category": "db", "year": 2024 }
            }),
            json!({
                "id": "a3",
                "values": [0.3, 0.4, 0.5, 0.6],
                "metadata": { "category": "ml", "year": 2026 }
            }),
        ],
    );
    ns_data.insert(
        "ns-b".into(),
        vec![
            json!({
                "id": "b1",
                "values": [0.9, 0.8, 0.7, 0.6],
                "metadata": { "category": "ops", "year": 2025 }
            }),
            json!({
                "id": "b2",
                "values": [0.8, 0.7, 0.6, 0.5],
                "metadata": { "category": "ops", "year": 2026 }
            }),
        ],
    );

    let server = MockHttpServer::start(move |req| {
        assert_eq!(
            req.headers.get("api-key").map(String::as_str),
            Some("pc-key")
        );
        if req.method == "POST" && req.path == "/describe_index_stats" {
            return MockResponse::json(json!({
                "dimension": 4,
                "metric": "dotproduct",
                "totalVectorCount": 5,
                "namespaces": {
                    "ns-a": { "vectorCount": 3 },
                    "ns-b": { "vectorCount": 2 }
                }
            }));
        }
        if req.method == "GET" && req.path.starts_with("/vectors/list") {
            let ns = query_param(&req.path, "namespace").unwrap_or_default();
            let limit: usize = query_param(&req.path, "limit")
                .and_then(|s| s.parse().ok())
                .unwrap_or(100);
            let start: usize = query_param(&req.path, "paginationToken")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let items = ns_data.get(&ns).cloned().unwrap_or_default();
            let end = (start + limit).min(items.len());
            let vecs: Vec<Value> = items[start..end]
                .iter()
                .map(|v| json!({ "id": v["id"] }))
                .collect();
            let pagination = if end < items.len() {
                json!({ "next": end.to_string() })
            } else {
                json!({})
            };
            return MockResponse::json(json!({
                "vectors": vecs,
                "pagination": pagination,
                "namespace": ns
            }));
        }
        if req.method == "GET" && req.path.starts_with("/vectors/fetch") {
            let ns = query_param(&req.path, "namespace").unwrap_or_default();
            let wanted: Vec<String> = query_params(&req.path)
                .into_iter()
                .filter(|(k, _)| k == "ids")
                .map(|(_, v)| v)
                .collect();
            let mut map = serde_json::Map::new();
            if let Some(items) = ns_data.get(&ns) {
                for item in items {
                    let id = item["id"].as_str().unwrap();
                    if wanted.iter().any(|w| w == id) {
                        map.insert(id.to_string(), item.clone());
                    }
                }
            }
            return MockResponse::json(json!({ "vectors": map, "namespace": ns }));
        }
        MockResponse::not_found(format!("unexpected {} {}", req.method, req.path))
    });

    let mut cfg = PineconeConfig::new(&server.url, FieldMappingConfig::default());
    cfg.api_key = Some("pc-key".into());
    cfg.list_page_size = 2;
    cfg.fetch_batch_size = 2;
    let connector = PineconeConnector::new(cfg).unwrap();

    let inspect = connector.inspect().unwrap();
    assert_eq!(inspect.source_kind, "pinecone");
    assert_eq!(inspect.partitions.len(), 2);
    assert_eq!(inspect.estimated_rows, Some(5));
    assert_eq!(inspect.schema.vector_dims.get("vector"), Some(&4));
    assert!(inspect.schema.fields.contains_key("sparse_values"));
    assert!(inspect.schema.fields.contains_key("pinecone_namespace"));
    assert!(inspect.warnings.iter().any(|w| w.contains("dotproduct")));

    // Crash after 1 write batch, then resume.
    let dir = TempDir::new().unwrap();
    let ckpt = dir.path().join("pinecone.ckpt.json");

    let sink_fail = TestSink::with_fail_after(1);
    let mut mcfg = MigrationConfig::new("pc_ns");
    mcfg.batch_size = 2;
    mcfg.workers = 1;
    mcfg.checkpoint_file = Some(ckpt.clone());
    mcfg.quiet = true;
    assert!(MigrationEngine::run(&connector, Some(&sink_fail), &mcfg).is_err());
    assert_eq!(sink_fail.doc_count("pc_ns"), 2);

    let sink_resume = TestSink::new();
    {
        let mut dst = sink_resume.docs.lock().unwrap();
        *dst = sink_fail.docs.lock().unwrap().clone();
    }
    mcfg.resume = true;
    let res = MigrationEngine::run(&connector, Some(&sink_resume), &mcfg).unwrap();
    assert_eq!(res.docs_written, 3);
    assert_eq!(res.count_verified, Some(true));
    assert_eq!(sink_resume.doc_count("pc_ns"), 5);

    let a1 = sink_resume.get_doc("pc_ns", "a1").unwrap();
    assert!(a1
        .fields
        .iter()
        .any(|f| f.name == "vector" && f.field_type == FieldType::Vector));
    assert!(a1
        .fields
        .iter()
        .any(|f| f.name == "sparse_values" && f.field_type == FieldType::SparseVector));
    assert!(a1
        .fields
        .iter()
        .any(|f| f.name == "pinecone_namespace" && f.value == "ns-a"));
    assert!(a1
        .fields
        .iter()
        .any(|f| f.name == "year" && f.field_type == FieldType::Integer && f.value == "2025"));
}

// ─── 3. Pinecone offline Parquet connector test ─────────────────────────────

fn write_pinecone_parquet_fixture(path: &Path) {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Utf8, false),
        ArrowField::new(
            "values",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float32, true)),
                4,
            ),
            false,
        ),
        ArrowField::new("sparse_values", DataType::Utf8, true),
        ArrowField::new("metadata", DataType::Utf8, true),
    ]));

    let make_batch = |ids: &[&str], vecs: &[[f32; 4]], sparse: &[Option<&str>], meta: &[&str]| {
        let mut vb = FixedSizeListBuilder::new(Float32Builder::new(), 4);
        for v in vecs {
            for x in v {
                vb.values().append_value(*x);
            }
            vb.append(true);
        }
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(ids.to_vec())),
                Arc::new(vb.finish()),
                Arc::new(StringArray::from(sparse.to_vec())),
                Arc::new(StringArray::from(meta.to_vec())),
            ],
        )
        .unwrap()
    };

    let props = WriterProperties::builder()
        .set_max_row_group_size(2)
        .build();
    let file = File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).unwrap();
    writer
        .write(&make_batch(
            &["p1", "p2"],
            &[[0.1, 0.2, 0.3, 0.4], [0.2, 0.3, 0.4, 0.5]],
            &[Some(r#"{"indices":[1,5],"values":[0.7,0.3]}"#), None],
            &[
                r#"{"category":"tech","score":9.5}"#,
                r#"{"category":"science","score":8.0}"#,
            ],
        ))
        .unwrap();
    writer
        .write(&make_batch(
            &["p3", "p4"],
            &[[0.3, 0.4, 0.5, 0.6], [0.4, 0.5, 0.6, 0.7]],
            &[None, Some(r#"{"indices":[2],"values":[1.0]}"#)],
            &[
                r#"{"category":"tech","score":7.2}"#,
                r#"{"category":"art","score":6.1}"#,
            ],
        ))
        .unwrap();
    writer.close().unwrap();
}

#[test]
fn pinecone_offline_parquet_fixture_and_resume() {
    let dir = TempDir::new().unwrap();
    let pq_path = dir.path().join("export.parquet");
    write_pinecone_parquet_fixture(&pq_path);

    let mut mapping = FieldMappingConfig::default();
    mapping.keyword_fields.insert("category".into());
    let cfg = PineconeConfig::new(pq_path.to_str().unwrap(), mapping);
    let connector = PineconeConnector::new(cfg).unwrap();

    let inspect = connector.inspect().unwrap();
    assert_eq!(inspect.source_kind, "pinecone");
    assert_eq!(inspect.partitions.len(), 2);
    assert_eq!(inspect.estimated_rows, Some(4));
    assert_eq!(inspect.schema.vector_dims.get("values"), Some(&4));
    assert!(inspect
        .fields
        .iter()
        .any(|f| f.target_name == "sparse_values" && f.kosha_type == FieldType::SparseVector));
    assert!(inspect
        .fields
        .iter()
        .any(|f| f.target_name == "category" && f.kosha_type == FieldType::Keyword));

    let ckpt = dir.path().join("pc_pq.ckpt.json");
    let sink_fail = TestSink::with_fail_after(1);
    let mut mcfg = MigrationConfig::new("pc_offline");
    mcfg.batch_size = 2;
    mcfg.workers = 1;
    mcfg.checkpoint_file = Some(ckpt.clone());
    mcfg.quiet = true;
    assert!(MigrationEngine::run(&connector, Some(&sink_fail), &mcfg).is_err());
    assert_eq!(sink_fail.doc_count("pc_offline"), 2);

    let sink_resume = TestSink::new();
    {
        let mut dst = sink_resume.docs.lock().unwrap();
        *dst = sink_fail.docs.lock().unwrap().clone();
    }
    mcfg.resume = true;
    let res = MigrationEngine::run(&connector, Some(&sink_resume), &mcfg).unwrap();
    assert_eq!(res.docs_written, 2);
    assert_eq!(res.partitions_skipped_resumed, 1);
    assert_eq!(res.count_verified, Some(true));
    assert_eq!(sink_resume.doc_count("pc_offline"), 4);

    let p1 = sink_resume.get_doc("pc_offline", "p1").unwrap();
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "values" && f.field_type == FieldType::Vector));
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "sparse_values" && f.field_type == FieldType::SparseVector));
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "category" && f.field_type == FieldType::Keyword && f.value == "tech"));
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "score" && f.field_type == FieldType::Float));
}

// ─── 4. Weaviate connector test ─────────────────────────────────────────────

#[test]
fn weaviate_inspect_schema_vectors_cursor_and_resume() {
    let objects = [
        json!({
            "id": "00000000-0000-0000-0000-000000000001",
            "class": "Article",
            "vector": [0.1, 0.2, 0.3, 0.4],
            "properties": {
                "title": "Intro to Kosha",
                "slug": "intro-kosha",
                "likes": 10,
                "rating": 4.8,
                "published": true,
                "createdAt": "2026-01-01T00:00:00Z",
                "location": { "latitude": 37.77, "longitude": -122.41 }
            }
        }),
        json!({
            "id": "00000000-0000-0000-0000-000000000002",
            "class": "Article",
            "vector": [0.2, 0.3, 0.4, 0.5],
            "properties": { "title": "Second", "slug": "second", "likes": 20, "published": false }
        }),
        json!({
            "id": "00000000-0000-0000-0000-000000000003",
            "class": "Article",
            "vector": [0.3, 0.4, 0.5, 0.6],
            "properties": { "title": "Third", "slug": "third", "likes": 30, "published": true }
        }),
        json!({
            "id": "00000000-0000-0000-0000-000000000004",
            "class": "Article",
            "vector": [0.4, 0.5, 0.6, 0.7],
            "properties": { "title": "Fourth", "slug": "fourth", "likes": 40, "published": true }
        }),
        json!({
            "id": "00000000-0000-0000-0000-000000000005",
            "class": "Article",
            "vector": [0.5, 0.6, 0.7, 0.8],
            "properties": { "title": "Fifth", "slug": "fifth", "likes": 50, "published": true }
        }),
    ];

    let server = MockHttpServer::start(move |req| {
        assert_eq!(
            req.headers.get("authorization").map(String::as_str),
            Some("Bearer weav-key")
        );
        if req.method == "GET" && req.path == "/v1/schema/Article" {
            return MockResponse::json(json!({
                "class": "Article",
                "vectorIndexConfig": { "distance": "cosine" },
                "properties": [
                    { "name": "title", "dataType": ["text"], "tokenization": "word" },
                    { "name": "slug", "dataType": ["text"], "tokenization": "field" },
                    { "name": "likes", "dataType": ["int"] },
                    { "name": "rating", "dataType": ["number"] },
                    { "name": "published", "dataType": ["boolean"] },
                    { "name": "createdAt", "dataType": ["date"] },
                    { "name": "location", "dataType": ["geoCoordinates"] }
                ]
            }));
        }
        if req.method == "GET" && req.path.starts_with("/v1/objects") {
            assert_eq!(query_param(&req.path, "class").as_deref(), Some("Article"));
            assert_eq!(query_param(&req.path, "tenant").as_deref(), Some("acme"));
            let limit: usize = query_param(&req.path, "limit")
                .and_then(|s| s.parse().ok())
                .unwrap_or(25);
            let start = match query_param(&req.path, "after") {
                Some(after_id) => objects
                    .iter()
                    .position(|o| o["id"].as_str() == Some(after_id.as_str()))
                    .map(|idx| idx + 1)
                    .unwrap_or(objects.len()),
                None => 0,
            };
            let end = (start + limit).min(objects.len());
            return MockResponse::json(json!({ "objects": objects[start..end] }));
        }
        MockResponse::not_found(format!("unexpected {} {}", req.method, req.path))
    });

    let mut cfg = WeaviateConfig::new(&server.url, "Article", FieldMappingConfig::default());
    cfg.api_key = Some("weav-key".into());
    cfg.tenant = Some("acme".into());
    cfg.page_size = 2;
    let connector = WeaviateConnector::new(cfg).unwrap();

    let inspect = connector.inspect().unwrap();
    assert_eq!(inspect.source_kind, "weaviate");
    assert_eq!(inspect.schema.vector_dims.get("vector"), Some(&4));
    assert!(inspect
        .fields
        .iter()
        .any(|f| f.target_name == "slug" && f.kosha_type == FieldType::Keyword));
    assert!(inspect
        .fields
        .iter()
        .any(|f| f.target_name == "location" && f.kosha_type == FieldType::GeoPoint));

    let dir = TempDir::new().unwrap();
    let ckpt = dir.path().join("weav.ckpt.json");

    let sink_fail = TestSink::with_fail_after(1);
    let mut mcfg = MigrationConfig::new("weav_ns");
    mcfg.batch_size = 2;
    mcfg.workers = 1;
    mcfg.checkpoint_file = Some(ckpt.clone());
    mcfg.quiet = true;
    assert!(MigrationEngine::run(&connector, Some(&sink_fail), &mcfg).is_err());
    assert_eq!(sink_fail.doc_count("weav_ns"), 2);

    let sink_resume = TestSink::new();
    {
        let mut dst = sink_resume.docs.lock().unwrap();
        *dst = sink_fail.docs.lock().unwrap().clone();
    }
    mcfg.resume = true;
    let res = MigrationEngine::run(&connector, Some(&sink_resume), &mcfg).unwrap();
    assert_eq!(res.docs_written, 3);
    assert_eq!(res.count_verified, Some(true));
    assert_eq!(sink_resume.doc_count("weav_ns"), 5);

    let o1 = sink_resume
        .get_doc("weav_ns", "00000000-0000-0000-0000-000000000001")
        .unwrap();
    assert!(o1
        .fields
        .iter()
        .any(|f| f.name == "vector" && f.field_type == FieldType::Vector));
    assert!(o1
        .fields
        .iter()
        .any(|f| f.name == "slug" && f.field_type == FieldType::Keyword));
    assert!(o1
        .fields
        .iter()
        .any(|f| f.name == "location" && f.field_type == FieldType::GeoPoint));
}

// ─── 5. Meilisearch connector test ──────────────────────────────────────────

#[test]
fn meilisearch_inspect_settings_synonyms_vectors_and_resume() {
    let docs = [
        json!({
            "movie_id": "m1",
            "title": "Dune",
            "genre": "sci-fi",
            "year": 2021,
            "_geo": { "lat": 34.05, "lng": -118.24 },
            "_vectors": { "default": [0.1, 0.2, 0.3, 0.4] }
        }),
        json!({ "movie_id": "m2", "title": "Arrival", "genre": "sci-fi", "year": 2016 }),
        json!({ "movie_id": "m3", "title": "Interstellar", "genre": "sci-fi", "year": 2014 }),
        json!({ "movie_id": "m4", "title": "Blade Runner", "genre": "noir", "year": 1982 }),
        json!({ "movie_id": "m5", "title": "Solaris", "genre": "drama", "year": 1972 }),
    ];

    let server = MockHttpServer::start(move |req| {
        assert_eq!(
            req.headers.get("authorization").map(String::as_str),
            Some("Bearer meili-key")
        );
        match req.path.as_str() {
            "/indexes/movies" => MockResponse::json(json!({
                "uid": "movies",
                "primaryKey": "movie_id"
            })),
            "/indexes/movies/settings" => MockResponse::json(json!({
                "searchableAttributes": ["title"],
                "filterableAttributes": ["genre", "year"],
                "sortableAttributes": ["year"],
                "synonyms": {
                    "scifi": ["sci-fi"],
                    "sci-fi": ["scifi"],
                    "film": ["movie", "flick"]
                }
            })),
            "/indexes/movies/stats" => MockResponse::json(json!({
                "numberOfDocuments": docs.len(),
                "fieldDistribution": { "movie_id": 5, "title": 5, "genre": 5, "year": 5 }
            })),
            p if p.starts_with("/indexes/movies/documents") => {
                let offset: usize = query_param(p, "offset")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                let limit: usize = query_param(p, "limit")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(20);
                let start = offset.min(docs.len());
                let end = (start + limit).min(docs.len());
                MockResponse::json(json!({
                    "results": docs[start..end],
                    "offset": offset,
                    "limit": limit,
                    "total": docs.len()
                }))
            }
            _ => MockResponse::not_found(format!("unexpected {} {}", req.method, req.path)),
        }
    });

    let mut cfg = MeilisearchConfig::new(&server.url, "movies", FieldMappingConfig::default());
    cfg.api_key = Some("meili-key".into());
    cfg.page_size = 2;
    let connector = MeilisearchConnector::new(cfg).unwrap();

    let inspect = connector.inspect().unwrap();
    assert_eq!(inspect.source_kind, "meilisearch");
    assert_eq!(inspect.estimated_rows, Some(5));
    assert!(inspect
        .fields
        .iter()
        .any(|f| f.target_name == "genre" && f.kosha_type == FieldType::Keyword));
    assert!(inspect
        .fields
        .iter()
        .any(|f| f.target_name == "title" && f.kosha_type == FieldType::Text));
    assert!(inspect
        .fields
        .iter()
        .any(|f| f.target_name == "_geo" && f.kosha_type == FieldType::GeoPoint));
    assert_eq!(inspect.schema.vector_dims.get("vector"), Some(&4));

    let syn_rules = inspect
        .synonym_sets
        .get("movies-synonyms")
        .expect("movies-synonyms set");
    assert!(syn_rules.iter().any(|r| r == "sci-fi, scifi"));
    assert!(syn_rules.iter().any(|r| r == "film => film, movie, flick"));
    assert_eq!(
        inspect.schema.default_search_analyzer,
        vec![
            "standard".to_string(),
            "synonym:movies-synonyms".to_string()
        ]
    );

    // Run with crash + resume, verifying synonym set is created BEFORE namespace.
    let dir = TempDir::new().unwrap();
    let ckpt = dir.path().join("meili.ckpt.json");

    let sink_fail = TestSink::with_fail_after(1);
    let mut mcfg = MigrationConfig::new("movies_ns");
    mcfg.batch_size = 2;
    mcfg.workers = 1;
    mcfg.checkpoint_file = Some(ckpt.clone());
    mcfg.quiet = true;
    assert!(MigrationEngine::run(&connector, Some(&sink_fail), &mcfg).is_err());
    let events = sink_fail.events.lock().unwrap().clone();
    assert_eq!(events[0], "synonym:movies-synonyms");
    assert_eq!(events[1], "namespace:movies_ns");
    assert_eq!(sink_fail.doc_count("movies_ns"), 2);

    let sink_resume = TestSink::new();
    {
        let mut dst = sink_resume.docs.lock().unwrap();
        *dst = sink_fail.docs.lock().unwrap().clone();
    }
    mcfg.resume = true;
    let res = MigrationEngine::run(&connector, Some(&sink_resume), &mcfg).unwrap();
    assert_eq!(res.docs_written, 3);
    assert_eq!(res.count_verified, Some(true));
    assert_eq!(sink_resume.doc_count("movies_ns"), 5);

    let m1 = sink_resume.get_doc("movies_ns", "m1").unwrap();
    assert!(m1
        .fields
        .iter()
        .any(|f| f.name == "vector" && f.field_type == FieldType::Vector));
    assert!(m1
        .fields
        .iter()
        .any(|f| f.name == "_geo" && f.field_type == FieldType::GeoPoint));
    assert!(m1
        .fields
        .iter()
        .any(|f| f.name == "genre" && f.field_type == FieldType::Keyword && f.value == "sci-fi"));
}

// ─── 6. Typesense connector test ────────────────────────────────────────────

#[test]
fn typesense_inspect_schema_synonyms_jsonl_export_and_resume() {
    let export_lines = [
        json!({ "id": "p1", "name": "Trail Runner", "brand": "Acme", "price": 129.5, "embedding": [0.1, 0.2, 0.3, 0.4], "location": [40.71, -74.00] }),
        json!({ "id": "p2", "name": "City Sneaker", "brand": "Acme", "price": 89.0, "embedding": [0.2, 0.3, 0.4, 0.5] }),
        json!({ "id": "p3", "name": "Wool Blazer", "brand": "North", "price": 240.0, "embedding": [0.3, 0.4, 0.5, 0.6] }),
        json!({ "id": "p4", "name": "Rain Coat", "brand": "North", "price": 199.0, "embedding": [0.4, 0.5, 0.6, 0.7] }),
    ];
    let jsonl_body = export_lines
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");

    let server = MockHttpServer::start(move |req| {
        assert_eq!(
            req.headers.get("x-typesense-api-key").map(String::as_str),
            Some("ts-key")
        );
        match req.path.as_str() {
            "/collections/products" => MockResponse::json(json!({
                "name": "products",
                "num_documents": 4,
                "fields": [
                    { "name": "name", "type": "string", "facet": false },
                    { "name": "brand", "type": "string", "facet": true },
                    { "name": "price", "type": "float" },
                    { "name": "embedding", "type": "float[]", "num_dim": 4 },
                    { "name": "location", "type": "geopoint", "optional": true }
                ]
            })),
            "/collections/products/synonyms" => MockResponse::json(json!({
                "synonyms": [
                    { "id": "shoe-syn", "synonyms": ["sneaker", "trainer"] },
                    { "id": "coat-syn", "root": "blazer", "synonyms": ["coat", "jacket"] }
                ]
            })),
            "/collections/products/documents/export" => MockResponse::text(jsonl_body.clone()),
            _ => MockResponse::not_found(format!("unexpected {} {}", req.method, req.path)),
        }
    });

    let mut cfg = TypesenseConfig::new(&server.url, "products", FieldMappingConfig::default());
    cfg.api_key = Some("ts-key".into());
    let connector = TypesenseConnector::new(cfg).unwrap();

    let inspect = connector.inspect().unwrap();
    assert_eq!(inspect.source_kind, "typesense");
    assert_eq!(inspect.estimated_rows, Some(4));
    assert_eq!(inspect.schema.vector_dims.get("embedding"), Some(&4));
    assert!(inspect
        .fields
        .iter()
        .any(|f| f.target_name == "brand" && f.kosha_type == FieldType::Keyword));
    assert!(inspect
        .fields
        .iter()
        .any(|f| f.target_name == "location" && f.kosha_type == FieldType::GeoPoint));

    let syn_rules = inspect
        .synonym_sets
        .get("products-synonyms")
        .expect("products-synonyms set");
    assert_eq!(
        syn_rules,
        &vec![
            "sneaker, trainer".to_string(),
            "blazer => blazer, coat, jacket".to_string()
        ]
    );
    assert_eq!(
        inspect.schema.default_search_analyzer,
        vec![
            "standard".to_string(),
            "synonym:products-synonyms".to_string()
        ]
    );

    let dir = TempDir::new().unwrap();
    let ckpt = dir.path().join("ts.ckpt.json");

    let sink_fail = TestSink::with_fail_after(1);
    let mut mcfg = MigrationConfig::new("ts_ns");
    mcfg.batch_size = 2;
    mcfg.workers = 1;
    mcfg.checkpoint_file = Some(ckpt.clone());
    mcfg.quiet = true;
    assert!(MigrationEngine::run(&connector, Some(&sink_fail), &mcfg).is_err());
    let events = sink_fail.events.lock().unwrap().clone();
    assert_eq!(events[0], "synonym:products-synonyms");
    assert_eq!(events[1], "namespace:ts_ns");
    assert_eq!(sink_fail.doc_count("ts_ns"), 2);

    let sink_resume = TestSink::new();
    {
        let mut dst = sink_resume.docs.lock().unwrap();
        *dst = sink_fail.docs.lock().unwrap().clone();
    }
    mcfg.resume = true;
    let res = MigrationEngine::run(&connector, Some(&sink_resume), &mcfg).unwrap();
    assert_eq!(res.docs_written, 2);
    assert_eq!(res.count_verified, Some(true));
    assert_eq!(sink_resume.doc_count("ts_ns"), 4);

    let p1 = sink_resume.get_doc("ts_ns", "p1").unwrap();
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "embedding" && f.field_type == FieldType::Vector));
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "location" && f.field_type == FieldType::GeoPoint));
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "brand" && f.field_type == FieldType::Keyword && f.value == "Acme"));
}
