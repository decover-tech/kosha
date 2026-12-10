//! Integration tests for the Elasticsearch/OpenSearch connector, schema mapper,
//! PIT + scroll fallback, checkpoint/resume, delta catch-up, delete
//! reconciliation, and `analyze-queries` (#963).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use chrono::{TimeZone, Utc};
use kosha_core::{Document, FieldType, NamespaceSchema};
use kosha_migrate::{
    analyze_query_log_file, format_query_analysis_report, sign_aws_sigv4, CompatMatrixNotes,
    ElasticsearchConnector, EsAuth, EsConnectorConfig, EsFlavor, EsObjectMode, EsReadMode,
    KoshaSink, MigrateError, MigrationConfig, MigrationEngine, NamespaceStats, QueryCompatibility,
    SourceConnector,
};
use serde_json::{json, Value};
use tempfile::TempDir;
use url::Url;

// ---------------------------------------------------------------------------
// Thread-safe in-memory KoshaSink supporting list_doc_ids & delete_doc_ids
// ---------------------------------------------------------------------------

#[derive(Default)]
struct MemorySink {
    schemas: Mutex<BTreeMap<String, Option<NamespaceSchema>>>,
    docs: Mutex<BTreeMap<String, BTreeMap<String, Document>>>,
    flushed: AtomicU64,
    write_calls: AtomicU64,
    fail_after_writes: Option<u64>,
}

impl MemorySink {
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
            .map(|m| m.len())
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

    fn schema(&self, ns: &str) -> Option<NamespaceSchema> {
        self.schemas.lock().unwrap().get(ns).and_then(|s| s.clone())
    }
}

impl KoshaSink for MemorySink {
    fn ensure_namespace(
        &self,
        namespace: &str,
        schema: Option<&NamespaceSchema>,
    ) -> Result<(), MigrateError> {
        self.schemas
            .lock()
            .unwrap()
            .insert(namespace.to_string(), schema.cloned());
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
                return Err(MigrateError::Sink("simulated sink failure".into()));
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
        self.flushed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn namespace_stats(&self, namespace: &str) -> Result<NamespaceStats, MigrateError> {
        Ok(NamespaceStats {
            document_count: self.doc_count(namespace) as u64,
            segment_count: 1,
        })
    }

    fn list_doc_ids(&self, namespace: &str) -> Result<BTreeSet<String>, MigrateError> {
        let guard = self.docs.lock().unwrap();
        Ok(guard
            .get(namespace)
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default())
    }

    fn delete_doc_ids(&self, namespace: &str, ids: &[String]) -> Result<u64, MigrateError> {
        let mut guard = self.docs.lock().unwrap();
        let Some(entry) = guard.get_mut(namespace) else {
            return Ok(0);
        };
        let mut deleted = 0u64;
        for id in ids {
            if entry.remove(id).is_some() {
                deleted += 1;
            }
        }
        Ok(deleted)
    }
}

// ---------------------------------------------------------------------------
// Minimal local mock Elasticsearch / OpenSearch HTTP server
// ---------------------------------------------------------------------------

type ScrollCursorEntry = (Vec<(String, Value)>, usize, bool);
type ScrollCursorMap = Arc<Mutex<BTreeMap<String, ScrollCursorEntry>>>;

#[derive(Clone)]
struct MockEsState {
    index: String,
    mappings: Value,
    settings: Value,
    docs: Arc<Mutex<Vec<(String, Value)>>>,
    pit_mode: MockPitMode,
    expected_auth_header: Option<String>,
    seen_headers: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
    pit_opens: Arc<AtomicU64>,
    pit_closes: Arc<AtomicU64>,
    scroll_starts: Arc<AtomicU64>,
    scroll_clears: Arc<AtomicU64>,
    scroll_cursors: ScrollCursorMap,
    next_cursor_id: Arc<AtomicU64>,
    /// When set, PIT `_search` pages report one failed shard (HTTP 200).
    partial_shards: Arc<AtomicBool>,
    /// PIT `_search` requests that carried a `slice`.
    sliced_searches: Arc<AtomicU64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum MockPitMode {
    Elasticsearch,
    OpenSearch,
    Disabled,
}

struct MockEsServer {
    url: String,
    state: MockEsState,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockEsServer {
    fn start(
        index: &str,
        mappings: Value,
        settings: Value,
        docs: Vec<(String, Value)>,
        pit_mode: MockPitMode,
        expected_auth_header: Option<String>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();

        let state = MockEsState {
            index: index.to_string(),
            mappings,
            settings,
            docs: Arc::new(Mutex::new(docs)),
            pit_mode,
            expected_auth_header,
            seen_headers: Arc::new(Mutex::new(Vec::new())),
            pit_opens: Arc::new(AtomicU64::new(0)),
            pit_closes: Arc::new(AtomicU64::new(0)),
            scroll_starts: Arc::new(AtomicU64::new(0)),
            scroll_clears: Arc::new(AtomicU64::new(0)),
            scroll_cursors: Arc::new(Mutex::new(BTreeMap::new())),
            next_cursor_id: Arc::new(AtomicU64::new(1)),
            partial_shards: Arc::new(AtomicBool::new(false)),
            sliced_searches: Arc::new(AtomicU64::new(0)),
        };

        let stop = Arc::new(AtomicBool::new(false));
        let stop_clone = Arc::clone(&stop);
        let st = state.clone();

        let handle = thread::spawn(move || {
            while !stop_clone.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        handle_http_conn(&mut stream, &st);
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            url: format!("http://127.0.0.1:{}", addr.port()),
            state,
            stop,
            handle: Some(handle),
        }
    }
}

impl Drop for MockEsServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn handle_http_conn(stream: &mut std::net::TcpStream, st: &MockEsState) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut req_line = String::new();
    if reader.read_line(&mut req_line).unwrap_or(0) == 0 {
        return;
    }
    let parts: Vec<&str> = req_line.split_whitespace().collect();
    if parts.len() < 2 {
        return;
    }
    let method = parts[0];
    let target = parts[1];

    let mut headers = BTreeMap::new();
    let mut content_len = 0usize;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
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
                content_len = val.parse().unwrap_or(0);
            }
            headers.insert(key, val);
        }
    }
    st.seen_headers.lock().unwrap().push(headers.clone());

    let mut body_bytes = vec![0u8; content_len];
    if content_len > 0 {
        let _ = reader.read_exact(&mut body_bytes);
    }
    let body_json: Value = if body_bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body_bytes).unwrap_or(Value::Null)
    };

    // Auth check if configured.
    if let Some(expected) = &st.expected_auth_header {
        let actual = headers
            .get("authorization")
            .map(String::as_str)
            .unwrap_or("");
        if actual != expected {
            send_json(stream, 401, &json!({ "error": "unauthorized" }));
            return;
        }
    }

    let (path, query_str) = target.split_once('?').unwrap_or((target, ""));
    let idx = &st.index;

    if method == "GET" && path == format!("/{idx}/_mapping") {
        send_json(stream, 200, &json!({ idx: { "mappings": st.mappings } }));
        return;
    }
    if method == "GET" && path == format!("/{idx}/_settings") {
        send_json(stream, 200, &json!({ idx: { "settings": st.settings } }));
        return;
    }
    if method == "POST" && path == format!("/{idx}/_count") {
        let docs = filter_docs(&st.docs.lock().unwrap(), body_json.get("query"));
        send_json(stream, 200, &json!({ "count": docs.len() }));
        return;
    }

    // Open PIT
    if method == "POST" && path == format!("/{idx}/_pit") {
        if st.pit_mode == MockPitMode::Elasticsearch {
            let id = format!(
                "pit-es-{}",
                st.next_cursor_id.fetch_add(1, Ordering::SeqCst)
            );
            st.pit_opens.fetch_add(1, Ordering::SeqCst);
            send_json(stream, 200, &json!({ "id": id }));
        } else {
            send_json(stream, 404, &json!({ "error": "pit not supported" }));
        }
        return;
    }
    if method == "POST" && path == format!("/{idx}/_search/point_in_time") {
        if st.pit_mode == MockPitMode::OpenSearch {
            let id = format!(
                "pit-os-{}",
                st.next_cursor_id.fetch_add(1, Ordering::SeqCst)
            );
            st.pit_opens.fetch_add(1, Ordering::SeqCst);
            send_json(stream, 200, &json!({ "pit_id": id }));
        } else {
            send_json(stream, 404, &json!({ "error": "pit not supported" }));
        }
        return;
    }

    // Close PIT
    if method == "DELETE" && (path == "/_pit" || path == "/_search/point_in_time") {
        st.pit_closes.fetch_add(1, Ordering::SeqCst);
        send_json(stream, 200, &json!({ "succeeded": true }));
        return;
    }

    // PIT _search
    if method == "POST" && path == "/_search" {
        if body_json.get("slice").is_some() {
            st.sliced_searches.fetch_add(1, Ordering::SeqCst);
        }
        let docs = filter_docs(&st.docs.lock().unwrap(), body_json.get("query"));
        let sliced = apply_slice(&docs, body_json.get("slice"));
        let size = body_json.get("size").and_then(Value::as_u64).unwrap_or(10) as usize;
        let source_enabled = body_json
            .get("_source")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let start_idx = body_json
            .get("search_after")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
            .and_then(Value::as_u64)
            .map(|n| n as usize + 1)
            .unwrap_or(0);

        let hits: Vec<Value> = sliced
            .into_iter()
            .enumerate()
            .skip(start_idx)
            .take(size)
            .map(|(i, (id, src))| {
                let mut h = json!({ "_id": id, "sort": [i as u64] });
                if source_enabled {
                    h["_source"] = src;
                }
                h
            })
            .collect();
        let shards = if st.partial_shards.load(Ordering::SeqCst) {
            json!({ "total": 2, "successful": 1, "failed": 1,
                    "failures": [{ "shard": 1, "reason": { "type": "node_disconnected" } }] })
        } else {
            json!({ "total": 2, "successful": 2, "failed": 0 })
        };
        send_json(
            stream,
            200,
            &json!({ "_shards": shards, "timed_out": false, "hits": { "hits": hits } }),
        );
        return;
    }

    // Initial Scroll _search
    if method == "POST" && path == format!("/{idx}/_search") && query_str.contains("scroll=") {
        st.scroll_starts.fetch_add(1, Ordering::SeqCst);
        let docs = filter_docs(&st.docs.lock().unwrap(), body_json.get("query"));
        let sliced = apply_slice(&docs, body_json.get("slice"));
        let size = body_json.get("size").and_then(Value::as_u64).unwrap_or(10) as usize;
        let source_enabled = body_json
            .get("_source")
            .and_then(Value::as_bool)
            .unwrap_or(true);

        let page: Vec<Value> = sliced
            .iter()
            .take(size)
            .map(|(id, src)| {
                let mut h = json!({ "_id": id });
                if source_enabled {
                    h["_source"] = src.clone();
                }
                h
            })
            .collect();
        let sid = format!(
            "scroll-{}",
            st.next_cursor_id.fetch_add(1, Ordering::SeqCst)
        );
        let remaining = sliced.into_iter().skip(size).collect::<Vec<_>>();
        let partial = u64::from(st.partial_shards.load(Ordering::SeqCst));
        st.scroll_cursors
            .lock()
            .unwrap()
            .insert(sid.clone(), (remaining, size, source_enabled));
        send_json(
            stream,
            200,
            &json!({
                "_scroll_id": sid,
                "_shards": { "total": 2, "successful": 2 - partial, "failed": partial },
                "hits": { "hits": page }
            }),
        );
        return;
    }

    // Continue Scroll
    if method == "POST" && path == "/_search/scroll" {
        let sid = body_json
            .get("scroll_id")
            .and_then(Value::as_str)
            .unwrap_or("");
        let mut cursors = st.scroll_cursors.lock().unwrap();
        let hits = if let Some((rem, size, source_enabled)) = cursors.get_mut(sid) {
            let take_n = (*size).min(rem.len());
            let batch: Vec<(String, Value)> = rem.drain(..take_n).collect();
            batch
                .into_iter()
                .map(|(id, src)| {
                    let mut h = json!({ "_id": id });
                    if *source_enabled {
                        h["_source"] = src;
                    }
                    h
                })
                .collect()
        } else {
            Vec::new()
        };
        send_json(
            stream,
            200,
            &json!({ "_scroll_id": sid, "hits": { "hits": hits } }),
        );
        return;
    }

    // Clear Scroll
    if method == "DELETE" && path == "/_search/scroll" {
        st.scroll_clears.fetch_add(1, Ordering::SeqCst);
        send_json(stream, 200, &json!({ "succeeded": true }));
        return;
    }

    send_json(
        stream,
        404,
        &json!({ "error": format!("not found: {method} {target}") }),
    );
}

fn filter_docs(docs: &[(String, Value)], query: Option<&Value>) -> Vec<(String, Value)> {
    let Some(range) = query
        .and_then(|q| q.get("range"))
        .and_then(Value::as_object)
    else {
        return docs.to_vec();
    };
    let Some((field, bounds)) = range.iter().next() else {
        return docs.to_vec();
    };
    let Some(gte) = bounds.get("gte").and_then(Value::as_str) else {
        return docs.to_vec();
    };
    docs.iter()
        .filter(|(_, src)| {
            src.get(field)
                .and_then(Value::as_str)
                .is_some_and(|v| v >= gte)
        })
        .cloned()
        .collect()
}

fn apply_slice(docs: &[(String, Value)], slice: Option<&Value>) -> Vec<(String, Value)> {
    let Some(s) = slice.and_then(Value::as_object) else {
        return docs.to_vec();
    };
    let id = s.get("id").and_then(Value::as_u64).unwrap_or(0) as usize;
    let max = s.get("max").and_then(Value::as_u64).unwrap_or(1).max(1) as usize;
    docs.iter()
        .enumerate()
        .filter(|(i, _)| i % max == id)
        .map(|(_, d)| d.clone())
        .collect()
}

fn send_json(stream: &mut std::net::TcpStream, status: u16, body: &Value) {
    let payload = serde_json::to_vec(body).unwrap();
    let header = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    let _ = stream.write_all(header.as_bytes());
    let _ = stream.write_all(&payload);
    let _ = stream.flush();
}

fn sample_mappings_and_settings() -> (Value, Value) {
    let mappings = json!({
        "properties": {
            "title": {
                "type": "text",
                "analyzer": "english",
                "fields": {
                    "keyword": { "type": "keyword" }
                }
            },
            "path": {
                "type": "text",
                "analyzer": "custom_path"
            },
            "sku": { "type": "keyword" },
            "price_cents": { "type": "long" },
            "rating": { "type": "double" },
            "in_stock": { "type": "boolean" },
            "created_at": { "type": "date" },
            "precise_ts": { "type": "date_nanos" },
            "location": { "type": "geo_point" },
            "embedding": {
                "type": "dense_vector",
                "dims": 4,
                "similarity": "cosine"
            },
            "alt_vec": {
                "type": "knn_vector",
                "dimension": 4,
                "space_type": "l2"
            },
            "author": {
                "type": "object",
                "properties": {
                    "name": { "type": "text" },
                    "country": { "type": "keyword" }
                }
            },
            "tags_nested": {
                "type": "nested",
                "properties": {
                    "key": { "type": "keyword" },
                    "val": { "type": "keyword" }
                }
            },
            "updated_at": { "type": "date" }
        }
    });

    let settings = json!({
        "index": {
            "analysis": {
                "tokenizer": {
                    "path_tok": { "type": "path_hierarchy" }
                },
                "filter": {
                    "custom_stop": { "type": "stop", "stopwords": ["the", "of"] }
                },
                "analyzer": {
                    "custom_path": {
                        "type": "custom",
                        "tokenizer": "path_tok",
                        "filter": ["lowercase", "custom_stop"]
                    }
                }
            }
        }
    });

    (mappings, settings)
}

fn sample_docs() -> Vec<(String, Value)> {
    vec![
        (
            "doc-1".to_string(),
            json!({
                "title": "Brass Desk Lamp",
                "path": "/Home/Lighting/Desk",
                "sku": "LMP-001",
                "price_cents": 4999,
                "rating": 4.8,
                "in_stock": true,
                "created_at": 1733011200000_i64,
                "precise_ts": 1733011200000000000_i64,
                "location": { "lat": 37.7749, "lon": -122.4194 },
                "embedding": [0.1, 0.2, 0.3, 0.4],
                "alt_vec": [0.5, 0.5, 0.5, 0.5],
                "author": { "name": "Alice", "country": "US" },
                "tags_nested": [{ "key": "color", "val": "brass" }],
                "updated_at": "2026-12-01T10:00:00Z"
            }),
        ),
        (
            "doc-2".to_string(),
            json!({
                "title": "Ceramic Coffee Mug",
                "path": "/Home/Kitchen/Mugs",
                "sku": "MUG-002",
                "price_cents": 1599,
                "rating": 4.5,
                "in_stock": true,
                "created_at": "2026-12-02T00:00:00Z",
                "precise_ts": "2026-12-02T00:00:00.123456789Z",
                "location": [-73.9857, 40.7484],
                "embedding": [0.4, 0.3, 0.2, 0.1],
                "alt_vec": [0.1, 0.2, 0.3, 0.4],
                "author": { "name": "Bob", "country": "CA" },
                "tags_nested": [{ "key": "color", "val": "white" }],
                "updated_at": "2026-12-02T10:00:00Z"
            }),
        ),
        (
            "doc-3".to_string(),
            json!({
                "title": "Standing Oak Desk",
                "path": "/Home/Office/Desks",
                "sku": "DSK-003",
                "price_cents": 69900,
                "rating": 4.9,
                "in_stock": false,
                "created_at": "2026-12-03T00:00:00Z",
                "precise_ts": "2026-12-03T00:00:00Z",
                "location": "51.5074,-0.1278",
                "embedding": [0.2, 0.4, 0.6, 0.8],
                "alt_vec": [0.8, 0.6, 0.4, 0.2],
                "author": { "name": "Cara", "country": "UK" },
                "tags_nested": [{ "key": "material", "val": "oak" }],
                "updated_at": "2026-12-03T10:00:00Z"
            }),
        ),
        (
            "doc-4".to_string(),
            json!({
                "title": "Wool Throw Blanket",
                "path": "/Home/Living/Textiles",
                "sku": "BLK-004",
                "price_cents": 8900,
                "rating": 4.7,
                "in_stock": true,
                "created_at": "2026-12-04T00:00:00Z",
                "precise_ts": "2026-12-04T00:00:00Z",
                "location": { "lat": 48.8566, "lon": 2.3522 },
                "embedding": [0.9, 0.1, 0.2, 0.3],
                "alt_vec": [0.3, 0.2, 0.1, 0.9],
                "author": { "name": "Dan", "country": "FR" },
                "tags_nested": [{ "key": "material", "val": "wool" }],
                "updated_at": "2026-12-04T10:00:00Z"
            }),
        ),
    ]
}

// ---------------------------------------------------------------------------
// 1. Full schema mapping + PIT + sliced parallelism end-to-end test
// ---------------------------------------------------------------------------

#[test]
fn es_schema_mapping_and_pit_migration_end_to_end() {
    let (mappings, settings) = sample_mappings_and_settings();
    let server = MockEsServer::start(
        "products",
        mappings,
        settings,
        sample_docs(),
        MockPitMode::Elasticsearch,
        Some("ApiKey dXNlcjprZXk=".to_string()),
    );

    let mut cfg = EsConnectorConfig::new(&server.url, "products", EsFlavor::Elasticsearch);
    cfg.auth = EsAuth::ApiKey("user:key".to_string());
    cfg.slices = 2;
    cfg.page_size = 1;
    let connector = ElasticsearchConnector::new(cfg).unwrap();

    // Verify inspect() schema translation
    let inspect = connector.inspect().unwrap();
    assert_eq!(inspect.estimated_rows, Some(4));
    assert_eq!(inspect.partitions.len(), 2);

    let title_schema = inspect.schema.fields.get("title").unwrap();
    assert_eq!(
        title_schema.analyzer,
        vec!["standard", "lowercase", "stop", "stem"]
    );
    assert!(inspect.schema.fields.contains_key("title.keyword"));

    let path_schema = inspect.schema.fields.get("path").unwrap();
    assert_eq!(
        path_schema.analyzer,
        vec!["path_hierarchy", "lowercase", "stop"]
    );
    assert_eq!(
        path_schema.stopwords.as_deref(),
        Some(&["the".to_string(), "of".to_string()][..])
    );

    assert_eq!(inspect.schema.vector_dims.get("embedding"), Some(&4));
    assert_eq!(inspect.schema.vector_dims.get("alt_vec"), Some(&4));
    // Non-cosine l2 vector triggers a compatibility warning.
    assert!(
        inspect
            .warnings
            .iter()
            .any(|w| w.contains("alt_vec") && w.contains("l2")),
        "expected warning for l2 similarity, got: {:?}",
        inspect.warnings
    );
    // Flattened object subfields appear in schema.
    assert!(inspect.schema.fields.contains_key("author.name"));
    assert!(inspect.schema.fields.contains_key("author.country"));
    // Nested stored as Keyword under default Flatten mode.
    assert!(inspect.schema.fields.contains_key("tags_nested"));

    // Run full migration via MigrationEngine
    let sink = MemorySink::new();
    let mut mcfg = MigrationConfig::new("products");
    mcfg.workers = 2;
    mcfg.batch_size = 2;
    mcfg.quiet = true;

    let report = MigrationEngine::run(&connector, Some(&sink), &mcfg).unwrap();
    assert_eq!(report.docs_written, 4);
    assert_eq!(report.count_verified, Some(true));
    assert_eq!(sink.doc_count("products"), 4);
    assert!(sink.schema("products").is_some());

    // PIT was opened and closed for each slice.
    assert_eq!(server.state.pit_opens.load(Ordering::SeqCst), 2);
    assert_eq!(server.state.pit_closes.load(Ordering::SeqCst), 2);
    assert_eq!(server.state.scroll_starts.load(Ordering::SeqCst), 0);

    // Verify field types and multi-fields on migrated documents.
    let d1 = sink.get_doc("products", "doc-1").unwrap();
    assert!(d1
        .fields
        .iter()
        .any(|f| f.name == "title" && f.field_type == FieldType::Text));
    assert!(d1.fields.iter().any(|f| f.name == "title.keyword"
        && f.field_type == FieldType::Keyword
        && f.value == "Brass Desk Lamp"));
    assert!(d1.fields.iter().any(|f| f.name == "created_at"
        && f.field_type == FieldType::Date
        && f.value.starts_with("2024-12-01")));
    assert!(d1.fields.iter().any(|f| f.name == "precise_ts"
        && f.field_type == FieldType::Date
        && f.value.starts_with("2024-12-01")));
    assert!(d1
        .fields
        .iter()
        .any(|f| f.name == "location" && f.field_type == FieldType::GeoPoint));
    assert!(d1
        .fields
        .iter()
        .any(|f| f.name == "embedding" && f.field_type == FieldType::Vector));
    assert!(d1.fields.iter().any(|f| f.name == "author.country"
        && f.field_type == FieldType::Keyword
        && f.value == "US"));

    // GeoPoint [lon, lat] array on doc-2 and "lat,lon" string on doc-3.
    let d2 = sink.get_doc("products", "doc-2").unwrap();
    assert!(d2
        .fields
        .iter()
        .any(|f| f.name == "location" && f.field_type == FieldType::GeoPoint));
    let d3 = sink.get_doc("products", "doc-3").unwrap();
    assert!(d3
        .fields
        .iter()
        .any(|f| f.name == "location" && f.field_type == FieldType::GeoPoint));
}

// ---------------------------------------------------------------------------
// 2. OpenSearch PIT + FlattenAll nested objects
// ---------------------------------------------------------------------------

#[test]
fn opensearch_pit_and_flatten_all_nested() {
    let (mappings, settings) = sample_mappings_and_settings();
    let server = MockEsServer::start(
        "products",
        mappings,
        settings,
        sample_docs(),
        MockPitMode::OpenSearch,
        Some("Bearer tok-123".to_string()),
    );

    let mut cfg =
        EsConnectorConfig::new(format!("{}/products", server.url), "", EsFlavor::OpenSearch);
    cfg.auth = EsAuth::Bearer("tok-123".to_string());
    cfg.object_mode = EsObjectMode::FlattenAll;
    let connector = ElasticsearchConnector::new(cfg).unwrap();

    let inspect = connector.inspect().unwrap();
    assert!(inspect.schema.fields.contains_key("tags_nested.key"));
    assert!(inspect.schema.fields.contains_key("tags_nested.val"));

    let sink = MemorySink::new();
    let mut mcfg = MigrationConfig::new("products");
    mcfg.workers = 1;
    mcfg.quiet = true;
    let report = MigrationEngine::run(&connector, Some(&sink), &mcfg).unwrap();
    assert_eq!(report.docs_written, 4);
    assert_eq!(server.state.pit_opens.load(Ordering::SeqCst), 1);
    assert_eq!(server.state.pit_closes.load(Ordering::SeqCst), 1);

    let d1 = sink.get_doc("products", "doc-1").unwrap();
    assert!(d1
        .fields
        .iter()
        .any(|f| f.name == "tags_nested.val" && f.value == "brass"));
}

// ---------------------------------------------------------------------------
// 3. Automatic scroll fallback when PIT is unsupported
// ---------------------------------------------------------------------------

#[test]
fn auto_falls_back_to_sliced_scroll_when_pit_unsupported() {
    let (mappings, settings) = sample_mappings_and_settings();
    let server = MockEsServer::start(
        "products",
        mappings,
        settings,
        sample_docs(),
        MockPitMode::Disabled,
        None,
    );

    // Also exercise URL userinfo Basic auth parsing (ignored since expected_auth_header is None)
    let url_with_auth = server.url.replace("http://", "http://admin:s3cr3t@");
    let mut cfg = EsConnectorConfig::new(url_with_auth, "products", EsFlavor::Elasticsearch);
    cfg.read_mode = EsReadMode::Auto;
    cfg.slices = 2;
    cfg.page_size = 1;
    let connector = ElasticsearchConnector::new(cfg).unwrap();

    let sink = MemorySink::new();
    let mut mcfg = MigrationConfig::new("products");
    mcfg.workers = 2;
    mcfg.quiet = true;
    let report = MigrationEngine::run(&connector, Some(&sink), &mcfg).unwrap();
    assert_eq!(report.docs_written, 4);
    assert_eq!(sink.doc_count("products"), 4);
    assert_eq!(server.state.pit_opens.load(Ordering::SeqCst), 0);
    assert_eq!(server.state.scroll_starts.load(Ordering::SeqCst), 2);
    assert_eq!(server.state.scroll_clears.load(Ordering::SeqCst), 2);

    // Verify Basic Authorization header was sent.
    let headers = server.state.seen_headers.lock().unwrap();
    assert!(headers
        .iter()
        .any(|h| h.get("authorization").map(String::as_str) == Some("Basic YWRtaW46czNjcjN0")));
}

// ---------------------------------------------------------------------------
// 4. Checkpoint / resume after mid-run sink failure
// ---------------------------------------------------------------------------

#[test]
fn es_migration_checkpoint_and_resume() {
    let (mappings, settings) = sample_mappings_and_settings();
    let server = MockEsServer::start(
        "products",
        mappings,
        settings,
        sample_docs(),
        MockPitMode::Elasticsearch,
        None,
    );

    let tmp = TempDir::new().unwrap();
    let ckpt_path = tmp.path().join("es.ckpt.json");

    let mut cfg = EsConnectorConfig::new(&server.url, "products", EsFlavor::Elasticsearch);
    cfg.slices = 1;
    cfg.page_size = 2;
    let connector = ElasticsearchConnector::new(cfg).unwrap();

    // First attempt fails after 1st batch (2 docs written, 2 remaining).
    let failing_sink = MemorySink::with_fail_after(1);
    let mut mcfg = MigrationConfig::new("products");
    mcfg.workers = 1;
    mcfg.batch_size = 2;
    mcfg.checkpoint_file = Some(ckpt_path.clone());
    mcfg.quiet = true;
    assert!(MigrationEngine::run(&connector, Some(&failing_sink), &mcfg).is_err());
    assert_eq!(failing_sink.doc_count("products"), 2);

    // Resume into a healthy sink pre-populated with the first 2 docs.
    let resumed_sink = MemorySink::new();
    {
        let prev = failing_sink.docs.lock().unwrap().clone();
        *resumed_sink.docs.lock().unwrap() = prev;
    }
    mcfg.resume = true;
    let report = MigrationEngine::run(&connector, Some(&resumed_sink), &mcfg).unwrap();
    assert_eq!(report.docs_written, 2);
    assert_eq!(resumed_sink.doc_count("products"), 4);
    assert_eq!(report.count_verified, Some(true));
}

// ---------------------------------------------------------------------------
// 5. Incremental delta catch-up + ID-diff delete reconciliation
// ---------------------------------------------------------------------------

#[test]
fn es_delta_sync_and_delete_reconciliation() {
    let (mappings, settings) = sample_mappings_and_settings();
    let server = MockEsServer::start(
        "products",
        mappings,
        settings,
        sample_docs(),
        MockPitMode::Elasticsearch,
        None,
    );

    let sink = MemorySink::new();

    // Step 1: initial full backfill of 4 docs.
    let initial_conn = ElasticsearchConnector::new(EsConnectorConfig::new(
        &server.url,
        "products",
        EsFlavor::Elasticsearch,
    ))
    .unwrap();
    let mut mcfg = MigrationConfig::new("products");
    mcfg.workers = 1;
    mcfg.quiet = true;
    let r1 = MigrationEngine::run(&initial_conn, Some(&sink), &mcfg).unwrap();
    assert_eq!(r1.docs_written, 4);
    assert_eq!(sink.doc_count("products"), 4);

    // Step 2: mutate source — update doc-1, add doc-5, delete doc-2 & doc-3.
    {
        let mut docs = server.state.docs.lock().unwrap();
        docs.retain(|(id, _)| id != "doc-2" && id != "doc-3");
        for (id, src) in docs.iter_mut() {
            if id == "doc-1" {
                src["title"] = json!("Brass Desk Lamp v2");
                src["updated_at"] = json!("2026-12-06T12:00:00Z");
            }
        }
        docs.push((
            "doc-5".to_string(),
            json!({
                "title": "Linen Table Runner",
                "sku": "RNR-005",
                "price_cents": 3500,
                "updated_at": "2026-12-06T15:00:00Z"
            }),
        ));
    }

    // Step 3: incremental delta catch-up (--since-field updated_at --since 2026-12-05T00:00:00Z)
    let mut delta_cfg = EsConnectorConfig::new(&server.url, "products", EsFlavor::Elasticsearch);
    delta_cfg.since_field = Some("updated_at".to_string());
    delta_cfg.since = Some("2026-12-05T00:00:00Z".to_string());
    let delta_conn = ElasticsearchConnector::new(delta_cfg).unwrap();

    mcfg.allow_extra = true;
    let r2 = MigrationEngine::run(&delta_conn, Some(&sink), &mcfg).unwrap();
    assert_eq!(r2.docs_written, 2); // doc-1 (updated) + doc-5 (new)
    assert_eq!(sink.doc_count("products"), 5); // still has stale doc-2 & doc-3
    let updated_d1 = sink.get_doc("products", "doc-1").unwrap();
    assert!(updated_d1
        .fields
        .iter()
        .any(|f| f.name == "title" && f.value == "Brass Desk Lamp v2"));

    // Step 4: ID-diff delete reconciliation removes stale doc-2 & doc-3.
    let rec = delta_conn
        .reconcile_deletes(&sink, "products", 100)
        .unwrap();
    assert_eq!(rec.source_ids_count, 3); // doc-1, doc-4, doc-5
    assert_eq!(rec.kosha_ids_count, 5);
    assert_eq!(rec.deleted_count, 2);
    assert_eq!(sink.doc_count("products"), 3);
    assert!(sink.get_doc("products", "doc-2").is_none());
    assert!(sink.get_doc("products", "doc-3").is_none());
    assert!(sink.get_doc("products", "doc-5").is_some());
}

#[test]
fn reconcile_deletes_reads_one_unsliced_snapshot_with_many_workers() {
    let (mappings, settings) = sample_mappings_and_settings();
    let server = MockEsServer::start(
        "products",
        mappings,
        settings,
        sample_docs(),
        MockPitMode::Elasticsearch,
        None,
    );
    let sink = MemorySink::new();
    let mut cfg = EsConnectorConfig::new(&server.url, "products", EsFlavor::Elasticsearch);
    cfg.slices = 4;
    let conn = ElasticsearchConnector::new(cfg).unwrap();
    let mut mcfg = MigrationConfig::new("products");
    mcfg.workers = 4;
    mcfg.quiet = true;
    MigrationEngine::run(&conn, Some(&sink), &mcfg).unwrap();
    assert_eq!(sink.doc_count("products"), 4);

    let opens_before = server.state.pit_opens.load(Ordering::SeqCst);
    let sliced_before = server.state.sliced_searches.load(Ordering::SeqCst);
    let rec = conn.reconcile_deletes(&sink, "products", 100).unwrap();
    assert_eq!(rec.source_ids_count, 4);
    assert_eq!(rec.deleted_count, 0);
    assert_eq!(
        server.state.pit_opens.load(Ordering::SeqCst) - opens_before,
        1
    );
    assert_eq!(
        server.state.sliced_searches.load(Ordering::SeqCst),
        sliced_before
    );
}

#[test]
fn partial_shard_results_abort_reconcile_without_deleting() {
    let (mappings, settings) = sample_mappings_and_settings();
    let server = MockEsServer::start(
        "products",
        mappings,
        settings,
        sample_docs(),
        MockPitMode::Elasticsearch,
        None,
    );
    let sink = MemorySink::new();
    let conn = ElasticsearchConnector::new(EsConnectorConfig::new(
        &server.url,
        "products",
        EsFlavor::Elasticsearch,
    ))
    .unwrap();
    let mut mcfg = MigrationConfig::new("products");
    mcfg.workers = 1;
    mcfg.quiet = true;
    MigrationEngine::run(&conn, Some(&sink), &mcfg).unwrap();
    assert_eq!(sink.doc_count("products"), 4);

    server.state.partial_shards.store(true, Ordering::SeqCst);
    let err = conn
        .reconcile_deletes(&sink, "products", 100)
        .unwrap_err()
        .to_string();
    assert!(err.contains("shard(s) failed"), "{err}");
    assert_eq!(sink.doc_count("products"), 4);
    assert!(MigrationEngine::run(&conn, Some(&sink), &mcfg).is_err());
}

#[test]
fn partial_scroll_page_errors_and_clears_its_cursor() {
    let (mappings, settings) = sample_mappings_and_settings();
    let server = MockEsServer::start(
        "products",
        mappings,
        settings,
        sample_docs(),
        MockPitMode::Disabled,
        None,
    );
    server.state.partial_shards.store(true, Ordering::SeqCst);
    let mut cfg = EsConnectorConfig::new(&server.url, "products", EsFlavor::Elasticsearch);
    cfg.read_mode = EsReadMode::Scroll;
    let conn = ElasticsearchConnector::new(cfg).unwrap();
    let sink = MemorySink::new();
    let err = conn
        .reconcile_deletes(&sink, "products", 100)
        .unwrap_err()
        .to_string();
    assert!(err.contains("shard(s) failed"), "{err}");
    assert_eq!(server.state.scroll_starts.load(Ordering::SeqCst), 1);
    assert_eq!(server.state.scroll_clears.load(Ordering::SeqCst), 1);
}

// ---------------------------------------------------------------------------
// 6. AWS SigV4 signing headers
// ---------------------------------------------------------------------------

#[test]
fn aws_sigv4_produces_valid_authorization_and_amz_headers() {
    let url =
        Url::parse("https://search-demo.us-east-1.es.amazonaws.com/products/_search?scroll=2m")
            .unwrap();
    let now = Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 0).unwrap();
    let headers = sign_aws_sigv4(
        "POST",
        &url,
        br#"{"size":10}"#,
        "us-east-1",
        "es",
        "AKIAIOSFODNN7EXAMPLE",
        "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        Some("session-tok"),
        now,
    );
    let map: BTreeMap<String, String> = headers.into_iter().collect();
    assert_eq!(
        map.get("x-amz-date").map(String::as_str),
        Some("20261209T120000Z")
    );
    assert_eq!(
        map.get("x-amz-security-token").map(String::as_str),
        Some("session-tok")
    );
    assert!(map.contains_key("x-amz-content-sha256"));
    let auth = map.get("Authorization").unwrap();
    assert!(auth.starts_with(
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20261209/us-east-1/es/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature="
    ));
    let sig = auth.rsplit("Signature=").next().unwrap();
    assert_eq!(sig.len(), 64);
    assert!(sig.chars().all(|c| c.is_ascii_hexdigit()));
}

// ---------------------------------------------------------------------------
// 7. Query-log compatibility analyzer (`analyze-queries`)
// ---------------------------------------------------------------------------

#[test]
fn analyze_queries_classifies_supported_partial_and_unsupported_with_hints() {
    let tmp = TempDir::new().unwrap();
    let log_path = tmp.path().join("queries.jsonl");

    let lines = [
        // 2x Supported: bool + match + term filter + terms agg
        json!({
            "query": {
                "bool": {
                    "must": [{ "match": { "title": "lamp" } }],
                    "filter": [{ "term": { "sku": "LMP-001" } }]
                }
            },
            "aggs": { "by_cat": { "terms": { "field": "category" } } }
        })
        .to_string(),
        json!({
            "body": {
                "query": {
                    "bool": {
                        "must": [{ "match": { "title": "desk" } }],
                        "filter": [{ "term": { "sku": "DSK-003" } }]
                    }
                },
                "aggs": { "by_cat": { "terms": { "field": "category" } } }
            }
        })
        .to_string(),
        // 1x Supported: match_all
        json!({ "query": { "match_all": {} }, "size": 20 }).to_string(),
        // 1x Partial: multi_match (best_fields) + post_filter
        json!({
            "query": {
                "multi_match": {
                    "query": "oak desk",
                    "fields": ["title^3", "body"],
                    "type": "best_fields"
                }
            },
            "post_filter": { "term": { "in_stock": true } }
        })
        .to_string(),
        // 1x Partial: ignored explain/timeout body keys
        json!({
            "query": { "match": { "title": "mug" } },
            "explain": true,
            "timeout": "5s"
        })
        .to_string(),
        // 1x Unsupported: has_child join
        json!({
            "query": {
                "has_child": {
                    "type": "review",
                    "query": { "match": { "text": "great" } }
                }
            }
        })
        .to_string(),
        // 1x Unsupported: geo_shape
        json!({
            "query": {
                "geo_shape": {
                    "area": { "shape": { "type": "envelope", "coordinates": [[0, 1], [1, 0]] } }
                }
            }
        })
        .to_string(),
        // 1x Unsupported: constant_score
        json!({
            "query": {
                "constant_score": {
                    "filter": { "term": { "sku": "X" } }
                }
            }
        })
        .to_string(),
        // 1x malformed JSON line
        "{not-valid-json".to_string(),
    ];

    std::fs::write(&log_path, lines.join("\n") + "\n").unwrap();

    // Load the real docs/compat/opensearch.json from the repository.
    let matrix_path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../docs/compat/opensearch.json");
    assert!(
        matrix_path.exists(),
        "expected compat matrix at {}",
        matrix_path.display()
    );
    let _loaded = CompatMatrixNotes::from_file(&matrix_path).unwrap();

    let report = analyze_query_log_file(&log_path, "elasticsearch", Some(&matrix_path)).unwrap();
    assert_eq!(report.total_queries, 8);
    assert_eq!(report.parse_errors, 1);
    assert_eq!(report.fully_supported_count, 3);
    assert_eq!(report.partial_count, 2);
    assert_eq!(report.unsupported_count, 3);

    // Top shape should be the grouped 2x bool(must+filter)+aggs query.
    assert_eq!(report.shapes[0].count, 2);
    assert_eq!(report.shapes[0].status, QueryCompatibility::Supported);

    // Every partial and unsupported shape must carry concrete rewrite hints.
    for shape in &report.shapes {
        if shape.status != QueryCompatibility::Supported {
            assert!(
                !shape.findings.is_empty(),
                "shape {} should have findings",
                shape.shape
            );
            for f in &shape.findings {
                assert!(!f.rewrite_hint.trim().is_empty());
            }
        }
    }

    // Human-readable output & JSON round-trip.
    let human = format_query_analysis_report(&report);
    assert!(human.contains("Fully supported:"));
    assert!(human.contains("Partial:"));
    assert!(human.contains("Unsupported:"));
    assert!(human.contains("hint:"));
    let json_str = serde_json::to_string_pretty(&report).unwrap();
    assert!(json_str.contains("\"fully_supported_pct\""));
}
