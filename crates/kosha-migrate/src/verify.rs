//! Unified 3-level parity & recall verifier (`kosha migrate verify`, #966).
//!
//! Validates data completeness, field fidelity, search relevance, kNN recall,
//! filter/aggregation parity, and latency before flipping production traffic to Kosha.
//!
//! - **Level 1 (Count & schema):** compares total document counts and verifies expected
//!   schema fields, field types, and vector dimensions exist in Kosha.
//! - **Level 2 (Sampled document fidelity):** fetches N random or stratified doc IDs
//!   from both source and Kosha and diffs scalar values, array membership, date
//!   normalization, and vector L2/cosine equivalence.
//! - **Level 3 (Query replay & relevance/recall gate):** replays captured queries
//!   against source (or recorded responses) and Kosha, reporting BM25/hybrid top-k
//!   overlap, NDCG@k, tie-tolerant rank diff, kNN recall@k (integrating with
//!   Kosha's `_debug/recall`), score correlation, filter/aggregation parity, and
//!   latency p50/p95/p99.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use chrono::{DateTime, NaiveDate, Utc};
use kosha_core::{Document, FieldType, NamespaceSchema};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::SeedableRng;
use reqwest::blocking::Client as HttpClient;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::connector::{MigrateError, SourceConnector};
use crate::schema::{parse_schema_field_type, FieldMappingConfig};
use crate::sources::{build_file_connector, FileSourceKind};
use crate::writer::NamespaceStats;

const TIE_EPSILON: f64 = 1e-6;

// ─── Configuration & Thresholds ────────────────────────────────────────────

/// Pass/fail gate thresholds for `kosha migrate verify`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyThresholds {
    /// Maximum allowed absolute difference between source and Kosha doc counts (default: 0).
    pub max_doc_diff: u64,
    /// If true, allow Kosha to hold more documents than the source without failing Level 1.
    pub allow_extra_docs: bool,
    /// Maximum allowed sampled documents with field diffs or missing in Kosha (default: 0).
    pub max_field_diffs: u64,
    /// Minimum mean kNN recall@k (and `_debug/recall` avg_recall when enabled; default: 0.95).
    pub min_recall: f64,
    /// Minimum mean BM25/hybrid top-k overlap (default: 0.90).
    pub min_overlap: f64,
    /// Minimum mean BM25/hybrid NDCG@k (default: 0.90).
    pub min_ndcg: f64,
    /// If Some(n), fail when tie-tolerant rank mismatches exceed n.
    pub max_rank_mismatches: Option<usize>,
    /// Maximum allowed filter/count parity mismatches (default: 0).
    pub max_filter_mismatches: usize,
    /// Maximum allowed aggregation parity mismatches (default: 0).
    pub max_agg_mismatches: usize,
    /// Relative score tolerance for grouping tied lexical scores (default: 0.01 = 1%).
    pub score_tolerance: f64,
    /// Absolute/relative tolerance for numeric field comparisons (default: 1e-5).
    pub float_tolerance: f64,
    /// Minimum cosine similarity for vector field equivalence (default: 0.9999).
    pub vector_cosine_min: f64,
    /// Maximum L2 distance for vector field equivalence (default: 1e-3).
    pub vector_l2_max: f64,
}

impl Default for VerifyThresholds {
    fn default() -> Self {
        Self {
            max_doc_diff: 0,
            allow_extra_docs: false,
            max_field_diffs: 0,
            min_recall: 0.95,
            min_overlap: 0.90,
            min_ndcg: 0.90,
            max_rank_mismatches: None,
            max_filter_mismatches: 0,
            max_agg_mismatches: 0,
            score_tolerance: 0.01,
            float_tolerance: 1e-5,
            vector_cosine_min: 0.9999,
            vector_l2_max: 1e-3,
        }
    }
}

/// Runtime options for `Verifier::run`.
#[derive(Debug, Clone)]
pub struct VerifyConfig {
    pub namespace: String,
    /// Number of documents to sample in Level 2 (0 disables Level 2).
    pub sample: usize,
    /// Optional field name for stratified sampling in Level 2.
    pub stratify_field: Option<String>,
    /// Deterministic RNG seed for sampling.
    pub seed: u64,
    /// Optional JSONL file of queries for Level 3 replay.
    pub queries_path: Option<PathBuf>,
    /// Default top-k cutoff for overlap, NDCG, and recall metrics.
    pub top_k: usize,
    /// Whether to invoke Kosha's `POST /v1/namespaces/{ns}/_debug/recall` in Level 3.
    pub debug_recall: bool,
    /// Vector field name for `_debug/recall` (auto-detected from schema if None).
    pub debug_recall_field: Option<String>,
    /// Number of queries `_debug/recall` should sample when no explicit vectors are passed.
    pub debug_recall_num: usize,
    /// Gate thresholds.
    pub thresholds: VerifyThresholds,
    /// HTTP timeout for remote calls.
    pub timeout: Duration,
}

impl VerifyConfig {
    pub fn new(namespace: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            sample: 0,
            stratify_field: None,
            seed: 42,
            queries_path: None,
            top_k: 10,
            debug_recall: false,
            debug_recall_field: None,
            debug_recall_num: 20,
            thresholds: VerifyThresholds::default(),
            timeout: Duration::from_secs(60),
        }
    }
}

// ─── Normalized Source / Target Data Models ────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExpectedField {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field_type: Option<FieldType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_dim: Option<usize>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SourceSchema {
    pub fields: BTreeMap<String, ExpectedField>,
}

impl SourceSchema {
    pub fn from_namespace_schema(schema: &NamespaceSchema) -> Self {
        let mut fields = BTreeMap::new();
        for (name, fs) in &schema.fields {
            let ft = fs.field_type.as_ref().and_then(parse_schema_field_type);
            let dim = schema.vector_dims.get(name).map(|&d| d as usize);
            fields.insert(
                name.clone(),
                ExpectedField {
                    name: name.clone(),
                    field_type: ft,
                    vector_dim: dim,
                },
            );
        }
        for (name, &dim) in &schema.vector_dims {
            let dim = dim as usize;
            fields
                .entry(name.clone())
                .and_modify(|e| {
                    e.vector_dim = Some(dim);
                    if e.field_type.is_none() {
                        e.field_type = Some(FieldType::Vector);
                    }
                })
                .or_insert_with(|| ExpectedField {
                    name: name.clone(),
                    field_type: Some(FieldType::Vector),
                    vector_dim: Some(dim),
                });
        }
        Self { fields }
    }
}

/// Normalized document representation shared between source and Kosha during Level 2 diffing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NormalizedDoc {
    pub id: String,
    pub fields: BTreeMap<String, Value>,
}

impl NormalizedDoc {
    pub fn from_kosha_document(doc: &Document) -> Self {
        let mut fields: BTreeMap<String, Value> = BTreeMap::new();
        for f in &doc.fields {
            let decoded = decode_kosha_field_value(&f.value, Some(f.field_type));
            insert_field_value(&mut fields, &f.name, decoded);
        }
        Self {
            id: doc.id.0.clone(),
            fields,
        }
    }
}

fn insert_field_value(map: &mut BTreeMap<String, Value>, name: &str, val: Value) {
    if name == "id" {
        return;
    }
    match map.get_mut(name) {
        None => {
            map.insert(name.to_string(), val);
        }
        Some(existing) => match existing {
            Value::Array(arr) => arr.push(val),
            other => {
                let prev = std::mem::replace(other, Value::Null);
                *other = Value::Array(vec![prev, val]);
            }
        },
    }
}

/// A single search hit `(id, score)`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HitEntry {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score: Option<f64>,
}

/// Normalized query response for Level 3 comparison.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QueryResult {
    #[serde(default)]
    pub hits: Vec<HitEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aggregations: Option<Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryKind {
    Bm25,
    Hybrid,
    Knn,
    Filter,
    Aggregation,
    Count,
}

/// One Level 3 verification query.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyQuery {
    pub name: String,
    pub kind: QueryKind,
    /// Native Kosha `/v1/namespaces/{ns}/search` request body.
    pub kosha_query: Value,
    /// Optional source-native query body (e.g. ES `_search` body) for live comparison.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_query: Option<Value>,
    /// Optional pre-recorded expected result (used when no live source is queried).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected: Option<QueryResult>,
    /// Top-k cutoff for this query.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_k: Option<usize>,
}

/// Response from `POST /v1/namespaces/{ns}/_debug/recall`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DebugRecallResult {
    pub field: String,
    pub avg_recall: f64,
    pub avg_ann_count: f64,
    pub avg_exhaustive_count: f64,
    pub queries: usize,
}

// ─── Traits for Kosha Target & Verification Sources ────────────────────────

/// Abstraction over Kosha's read/verify HTTP endpoints so the verifier can be
/// tested against in-memory mocks as well as live Kosha clusters.
pub trait KoshaVerifyClient: Send + Sync {
    fn namespace_stats(&self, namespace: &str) -> Result<NamespaceStats, MigrateError>;
    fn namespace_schema(&self, namespace: &str) -> Result<NamespaceSchema, MigrateError>;
    fn fetch_documents(
        &self,
        namespace: &str,
        ids: &[String],
    ) -> Result<BTreeMap<String, NormalizedDoc>, MigrateError>;
    fn search(&self, namespace: &str, body: &Value) -> Result<(QueryResult, f64), MigrateError>;
    fn debug_recall(
        &self,
        namespace: &str,
        field: &str,
        num: usize,
        top_k: usize,
        queries: Option<&[Vec<f32>]>,
    ) -> Result<DebugRecallResult, MigrateError>;
}

/// Abstraction over a migration source (Elasticsearch/OpenSearch, Turbopuffer
/// recording, Parquet/Arrow/JSONL/CSV/LanceDB fixture) for parity verification.
pub trait VerifySource: Send + Sync {
    fn kind(&self) -> &'static str;
    fn uri(&self) -> &str;
    fn doc_count(&self) -> Result<u64, MigrateError>;
    fn expected_schema(&self) -> Result<SourceSchema, MigrateError>;
    fn sample_documents(
        &self,
        n: usize,
        stratify_field: Option<&str>,
        seed: u64,
    ) -> Result<Vec<NormalizedDoc>, MigrateError>;

    /// Pre-recorded queries bundled with the source (e.g. Turbopuffer JSONL recording).
    fn recorded_queries(&self) -> Result<Vec<VerifyQuery>, MigrateError> {
        Ok(Vec::new())
    }

    /// Execute a live query against the source (e.g. Elasticsearch `_search`).
    fn execute_query(
        &self,
        _query: &VerifyQuery,
    ) -> Result<Option<(QueryResult, f64)>, MigrateError> {
        Ok(None)
    }
}

// ─── HTTP Kosha Verify Client ──────────────────────────────────────────────

pub struct HttpKoshaVerifyClient {
    http: HttpClient,
    host: String,
    api_key: Option<String>,
}

impl HttpKoshaVerifyClient {
    pub fn new(
        host: impl Into<String>,
        api_key: Option<String>,
        timeout: Duration,
    ) -> Result<Self, MigrateError> {
        let http = HttpClient::builder()
            .timeout(timeout)
            .build()
            .map_err(|e| MigrateError::Verification(format!("build HTTP client: {e}")))?;
        Ok(Self {
            http,
            host: host.into().trim_end_matches('/').to_string(),
            api_key,
        })
    }

    fn request(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(Value, f64), MigrateError> {
        let url = format!("{}{}", self.host, path);
        let mut req = self
            .http
            .request(method.clone(), &url)
            .header("content-type", "application/json");
        if let Some(key) = &self.api_key {
            req = req
                .header("Authorization", format!("Bearer {key}"))
                .header("X-Api-Key", key);
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let start = Instant::now();
        let resp = req
            .send()
            .map_err(|e| MigrateError::Verification(format!("{method} {path}: {e}")))?;
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        let status = resp.status();
        let text = resp.text().unwrap_or_default();
        if !status.is_success() {
            return Err(MigrateError::Verification(format!(
                "{method} {path} -> HTTP {}: {}",
                status.as_u16(),
                text.chars().take(300).collect::<String>()
            )));
        }
        let parsed = if text.trim().is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text)
                .map_err(|e| MigrateError::Verification(format!("parse {path} JSON: {e}")))?
        };
        Ok((parsed, elapsed_ms))
    }
}

impl KoshaVerifyClient for HttpKoshaVerifyClient {
    fn namespace_stats(&self, namespace: &str) -> Result<NamespaceStats, MigrateError> {
        let path = format!("/v1/namespaces/{}/stats", urlencoding::encode(namespace));
        let (val, _) = self.request(Method::GET, &path, None)?;
        let doc_count = val
            .get("documents")
            .or_else(|| val.get("live_docs"))
            .or_else(|| val.get("document_count"))
            .or_else(|| val.get("total_docs"))
            .or_else(|| val.get("num_docs"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let segment_count = val
            .get("segments")
            .or_else(|| val.get("segment_count"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        Ok(NamespaceStats {
            document_count: doc_count,
            segment_count,
        })
    }

    fn namespace_schema(&self, namespace: &str) -> Result<NamespaceSchema, MigrateError> {
        let path = format!("/v1/namespaces/{}/schema", urlencoding::encode(namespace));
        let (val, _) = self.request(Method::GET, &path, None)?;
        let schema_val = val.get("schema").cloned().unwrap_or(val);
        serde_json::from_value(schema_val)
            .map_err(|e| MigrateError::Verification(format!("parse Kosha schema: {e}")))
    }

    fn fetch_documents(
        &self,
        namespace: &str,
        ids: &[String],
    ) -> Result<BTreeMap<String, NormalizedDoc>, MigrateError> {
        let mut out = BTreeMap::new();
        if ids.is_empty() {
            return Ok(out);
        }
        let path = format!("/v1/namespaces/{}/search", urlencoding::encode(namespace));
        // Batch in chunks of 100 to stay well within request/result limits.
        for chunk in ids.chunks(100) {
            let body = json!({
                "query_text": "",
                "filter": { "ids": { "values": chunk } },
                "max_results": chunk.len(),
            });
            let (val, _) = self.request(Method::POST, &path, Some(&body))?;
            if let Some(results) = val.get("results").and_then(|v| v.as_array()) {
                for hit in results {
                    if let Some(doc) = parse_kosha_hit_doc(hit) {
                        out.insert(doc.id.clone(), doc);
                    }
                }
            }
        }
        Ok(out)
    }

    fn search(&self, namespace: &str, body: &Value) -> Result<(QueryResult, f64), MigrateError> {
        let path = format!("/v1/namespaces/{}/search", urlencoding::encode(namespace));
        let (val, latency_ms) = self.request(Method::POST, &path, Some(body))?;
        Ok((parse_kosha_search_response(&val), latency_ms))
    }

    fn debug_recall(
        &self,
        namespace: &str,
        field: &str,
        num: usize,
        top_k: usize,
        queries: Option<&[Vec<f32>]>,
    ) -> Result<DebugRecallResult, MigrateError> {
        let path = format!(
            "/v1/namespaces/{}/_debug/recall",
            urlencoding::encode(namespace)
        );
        let mut body = json!({
            "field": field,
            "top_k": top_k,
        });
        if let Some(qs) = queries {
            body["queries"] = json!(qs);
        } else {
            body["num"] = json!(num);
        }
        let (val, _) = self.request(Method::POST, &path, Some(&body))?;
        Ok(DebugRecallResult {
            field: field.to_string(),
            avg_recall: val
                .get("avg_recall")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0),
            avg_ann_count: val
                .get("avg_ann_count")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0),
            avg_exhaustive_count: val
                .get("avg_exhaustive_count")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0),
            queries: val.get("queries").and_then(|v| v.as_u64()).unwrap_or(0) as usize,
        })
    }
}

fn parse_kosha_hit_doc(hit: &Value) -> Option<NormalizedDoc> {
    let doc_id = hit.get("doc_id").and_then(|v| v.as_str())?.to_string();
    let mut fields = BTreeMap::new();
    if let Some(arr) = hit.get("fields").and_then(|v| v.as_array()) {
        for f in arr {
            let Some(name) = f.get("name").and_then(|v| v.as_str()) else {
                continue;
            };
            let ft = f.get("field_type").and_then(parse_schema_field_type);
            let val = match f.get("value") {
                Some(Value::String(s)) => decode_kosha_field_value(s, ft),
                Some(other) => other.clone(),
                None => Value::Null,
            };
            insert_field_value(&mut fields, name, val);
        }
    }
    Some(NormalizedDoc { id: doc_id, fields })
}

fn decode_kosha_field_value(raw: &str, ft: Option<FieldType>) -> Value {
    match ft {
        Some(FieldType::Integer) => raw
            .parse::<i64>()
            .map(Value::from)
            .unwrap_or_else(|_| Value::String(raw.to_string())),
        Some(FieldType::Float) => raw
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(Value::Number)
            .unwrap_or_else(|| Value::String(raw.to_string())),
        Some(FieldType::Boolean) => Value::Bool(raw == "true"),
        Some(FieldType::Vector | FieldType::Keyword | FieldType::GeoPoint) => {
            let trimmed = raw.trim();
            if trimmed.starts_with('[') || trimmed.starts_with('{') {
                serde_json::from_str(trimmed).unwrap_or_else(|_| Value::String(raw.to_string()))
            } else {
                Value::String(raw.to_string())
            }
        }
        _ => Value::String(raw.to_string()),
    }
}

pub fn parse_kosha_search_response(val: &Value) -> QueryResult {
    let hits = val
        .get("results")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|h| {
                    let id = h.get("doc_id").and_then(|v| v.as_str())?.to_string();
                    let score = h
                        .get("score")
                        .or_else(|| h.get("fused_score"))
                        .and_then(|v| v.as_f64());
                    Some(HitEntry { id, score })
                })
                .collect()
        })
        .unwrap_or_default();
    let total = val.get("total_hits").and_then(|v| v.as_u64());
    let aggregations = val.get("aggregations").cloned().filter(|v| !v.is_null());
    QueryResult {
        hits,
        total,
        aggregations,
    }
}

// ─── Report Types ──────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaTypeMismatch {
    pub field: String,
    pub expected: String,
    pub actual: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorDimMismatch {
    pub field: String,
    pub expected_dim: usize,
    pub actual_dim: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Level1Report {
    pub passed: bool,
    pub source_doc_count: u64,
    pub kosha_doc_count: u64,
    pub doc_count_diff: u64,
    pub doc_count_delta: i64,
    pub missing_fields: Vec<String>,
    pub type_mismatches: Vec<SchemaTypeMismatch>,
    pub vector_dim_mismatches: Vec<VectorDimMismatch>,
    pub failures: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FieldDiff {
    pub field: String,
    pub kind: String,
    pub detail: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cosine_similarity: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub l2_distance: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DocDiff {
    pub doc_id: String,
    pub missing_in_kosha: bool,
    pub field_diffs: Vec<FieldDiff>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Level2Report {
    pub passed: bool,
    pub sampled_count: usize,
    pub matched_count: usize,
    pub missing_count: usize,
    pub mismatched_count: usize,
    pub missing_doc_ids: Vec<String>,
    pub diffs: Vec<DocDiff>,
    pub failures: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencySummary {
    pub count: usize,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub mean_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueryReplayEntry {
    pub name: String,
    pub kind: QueryKind,
    pub passed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_k_overlap: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ndcg_at_k: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub knn_recall_at_k: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score_correlation: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank_mismatch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_mismatch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agg_mismatch: Option<String>,
    pub kosha_latency_ms: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_latency_ms: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Level3Report {
    pub passed: bool,
    pub total_queries: usize,
    pub bm25_hybrid_queries: usize,
    pub knn_queries: usize,
    pub filter_queries: usize,
    pub agg_queries: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_top_k_overlap: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_ndcg_at_k: Option<f64>,
    pub tie_tolerant_rank_mismatches: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_knn_recall_at_k: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_score_correlation: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debug_recall: Option<DebugRecallResult>,
    pub filter_mismatches: usize,
    pub agg_mismatches: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kosha_latency: Option<LatencySummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_latency: Option<LatencySummary>,
    pub entries: Vec<QueryReplayEntry>,
    pub failures: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyReport {
    pub passed: bool,
    pub source_kind: String,
    pub source_uri: String,
    pub namespace: String,
    pub elapsed_secs: f64,
    pub thresholds: VerifyThresholds,
    pub level1: Level1Report,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level2: Option<Level2Report>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level3: Option<Level3Report>,
    pub failures: Vec<String>,
}

impl VerifyReport {
    /// Compact human-readable summary table for terminal / CI logs.
    pub fn render_summary_table(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!(
            "Kosha Migration Verify: {} ({}) -> namespace {} [{:.2}s]\n",
            self.source_kind, self.source_uri, self.namespace, self.elapsed_secs
        ));
        out.push_str(&format!("{:<28} {:<10} {}\n", "CHECK", "STATUS", "DETAILS"));
        out.push_str(&"-".repeat(78));
        out.push('\n');

        // Level 1
        let l1 = &self.level1;
        out.push_str(&format!(
            "{:<28} {:<10} source={} kosha={} diff={:+} schema_issues={}\n",
            "Level 1: Count & Schema",
            if l1.passed { "PASS" } else { "FAIL" },
            l1.source_doc_count,
            l1.kosha_doc_count,
            l1.doc_count_delta,
            l1.missing_fields.len() + l1.type_mismatches.len() + l1.vector_dim_mismatches.len(),
        ));

        // Level 2
        if let Some(l2) = &self.level2 {
            out.push_str(&format!(
                "{:<28} {:<10} sampled={} matched={} missing={} mismatched={}\n",
                "Level 2: Doc Fidelity",
                if l2.passed { "PASS" } else { "FAIL" },
                l2.sampled_count,
                l2.matched_count,
                l2.missing_count,
                l2.mismatched_count,
            ));
        }

        // Level 3
        if let Some(l3) = &self.level3 {
            let mut parts = vec![format!("queries={}", l3.total_queries)];
            if let Some(ov) = l3.mean_top_k_overlap {
                parts.push(format!("overlap={ov:.3}"));
            }
            if let Some(ndcg) = l3.mean_ndcg_at_k {
                parts.push(format!("ndcg={ndcg:.3}"));
            }
            if let Some(rec) = l3.mean_knn_recall_at_k {
                parts.push(format!("knn_recall={rec:.3}"));
            }
            if let Some(dr) = &l3.debug_recall {
                parts.push(format!("debug_recall={:.3}", dr.avg_recall));
            }
            if l3.filter_queries > 0 || l3.agg_queries > 0 {
                parts.push(format!(
                    "filter_err={} agg_err={}",
                    l3.filter_mismatches, l3.agg_mismatches
                ));
            }
            if let Some(lat) = &l3.kosha_latency {
                parts.push(format!(
                    "kosha_p50={:.1}ms p95={:.1}ms p99={:.1}ms",
                    lat.p50_ms, lat.p95_ms, lat.p99_ms
                ));
            }
            out.push_str(&format!(
                "{:<28} {:<10} {}\n",
                "Level 3: Query & Recall",
                if l3.passed { "PASS" } else { "FAIL" },
                parts.join(" "),
            ));
        }

        out.push_str(&"-".repeat(78));
        out.push('\n');
        out.push_str(&format!(
            "OVERALL: {}\n",
            if self.passed { "PASS" } else { "FAIL" }
        ));
        if !self.failures.is_empty() {
            out.push_str("\nFailures:\n");
            for f in &self.failures {
                out.push_str(&format!("  - {f}\n"));
            }
        }
        out
    }

    /// Markdown report suitable for attaching to a cutover PR or CI summary.
    pub fn render_markdown(&self) -> String {
        let mut md = String::new();
        let status = if self.passed { "PASS" } else { "FAIL" };
        md.push_str(&format!(
            "# Kosha Migration Verification Report: {status}\n\n"
        ));
        md.push_str(&format!(
            "- **Source:** `{}` (`{}`)\n- **Target Namespace:** `{}`\n- **Duration:** {:.2}s\n\n",
            self.source_kind, self.source_uri, self.namespace, self.elapsed_secs
        ));

        md.push_str("## Summary\n\n");
        md.push_str("| Level | Status | Key Metrics |\n");
        md.push_str("| --- | --- | --- |\n");
        let l1 = &self.level1;
        md.push_str(&format!(
            "| Level 1: Count & Schema | {} | source={}, kosha={}, diff={:+}, missing_fields={}, type_mismatches={}, vector_dim_mismatches={} |\n",
            if l1.passed { "PASS" } else { "FAIL" },
            l1.source_doc_count,
            l1.kosha_doc_count,
            l1.doc_count_delta,
            l1.missing_fields.len(),
            l1.type_mismatches.len(),
            l1.vector_dim_mismatches.len(),
        ));
        if let Some(l2) = &self.level2 {
            md.push_str(&format!(
                "| Level 2: Document Fidelity | {} | sampled={}, matched={}, missing={}, mismatched={} |\n",
                if l2.passed { "PASS" } else { "FAIL" },
                l2.sampled_count,
                l2.matched_count,
                l2.missing_count,
                l2.mismatched_count,
            ));
        }
        if let Some(l3) = &self.level3 {
            let mut metrics = vec![format!("queries={}", l3.total_queries)];
            if let Some(ov) = l3.mean_top_k_overlap {
                metrics.push(format!("overlap={ov:.4}"));
            }
            if let Some(ndcg) = l3.mean_ndcg_at_k {
                metrics.push(format!("NDCG@k={ndcg:.4}"));
            }
            if let Some(rec) = l3.mean_knn_recall_at_k {
                metrics.push(format!("kNN recall@k={rec:.4}"));
            }
            if let Some(corr) = l3.mean_score_correlation {
                metrics.push(format!("score_corr={corr:.4}"));
            }
            if let Some(dr) = &l3.debug_recall {
                metrics.push(format!("_debug/recall({})={:.4}", dr.field, dr.avg_recall));
            }
            metrics.push(format!(
                "rank_mismatches={}",
                l3.tie_tolerant_rank_mismatches
            ));
            metrics.push(format!("filter_mismatches={}", l3.filter_mismatches));
            metrics.push(format!("agg_mismatches={}", l3.agg_mismatches));
            md.push_str(&format!(
                "| Level 3: Query & Recall | {} | {} |\n",
                if l3.passed { "PASS" } else { "FAIL" },
                metrics.join(", ")
            ));
        }

        if let Some(l3) = &self.level3 {
            if l3.kosha_latency.is_some() || l3.source_latency.is_some() {
                md.push_str("\n## Latency (ms)\n\n");
                md.push_str("| Engine | Queries | p50 | p95 | p99 | Mean |\n");
                md.push_str("| --- | ---: | ---: | ---: | ---: | ---: |\n");
                if let Some(s) = &l3.source_latency {
                    md.push_str(&format!(
                        "| Source | {} | {:.2} | {:.2} | {:.2} | {:.2} |\n",
                        s.count, s.p50_ms, s.p95_ms, s.p99_ms, s.mean_ms
                    ));
                }
                if let Some(k) = &l3.kosha_latency {
                    md.push_str(&format!(
                        "| Kosha | {} | {:.2} | {:.2} | {:.2} | {:.2} |\n",
                        k.count, k.p50_ms, k.p95_ms, k.p99_ms, k.mean_ms
                    ));
                }
            }
        }

        if !self.failures.is_empty() {
            md.push_str("\n## Failures\n\n");
            for f in &self.failures {
                md.push_str(&format!("- {f}\n"));
            }
        }

        if let Some(l2) = &self.level2 {
            if !l2.diffs.is_empty() {
                md.push_str("\n## Sampled Document Diffs (first 20)\n\n");
                for d in l2.diffs.iter().take(20) {
                    if d.missing_in_kosha {
                        md.push_str(&format!("- `{}`: **missing in Kosha**\n", d.doc_id));
                    } else {
                        for fd in &d.field_diffs {
                            md.push_str(&format!(
                                "- `{}`.`{}` ({}): {}\n",
                                d.doc_id, fd.field, fd.kind, fd.detail
                            ));
                        }
                    }
                }
            }
        }

        md
    }

    pub fn write_json(&self, path: &Path) -> Result<(), MigrateError> {
        let json = serde_json::to_string_pretty(self)
            .map_err(|e| MigrateError::Verification(format!("serialize JSON report: {e}")))?;
        std::fs::write(path, format!("{json}\n"))?;
        Ok(())
    }

    pub fn write_markdown(&self, path: &Path) -> Result<(), MigrateError> {
        std::fs::write(path, self.render_markdown())?;
        Ok(())
    }
}

// ─── Verifier Engine ───────────────────────────────────────────────────────

pub struct Verifier;

impl Verifier {
    pub fn run(
        source: &dyn VerifySource,
        kosha: &dyn KoshaVerifyClient,
        cfg: &VerifyConfig,
    ) -> Result<VerifyReport, MigrateError> {
        let start = Instant::now();
        let mut all_failures = Vec::new();

        // ── Level 1: Count & Schema ──
        let source_count = source.doc_count()?;
        let source_schema = source.expected_schema()?;
        let kosha_stats = kosha.namespace_stats(&cfg.namespace)?;
        let kosha_schema = kosha.namespace_schema(&cfg.namespace)?;

        let level1 = evaluate_level1(
            source_count,
            kosha_stats.document_count,
            &source_schema,
            &kosha_schema,
            &cfg.thresholds,
        );
        all_failures.extend(level1.failures.iter().cloned());

        // ── Level 2: Sampled Document Fidelity ──
        let level2 = if cfg.sample > 0 {
            let sampled =
                source.sample_documents(cfg.sample, cfg.stratify_field.as_deref(), cfg.seed)?;
            let ids: Vec<String> = sampled.iter().map(|d| d.id.clone()).collect();
            let kosha_docs = kosha.fetch_documents(&cfg.namespace, &ids)?;
            let l2 = evaluate_level2(&sampled, &kosha_docs, &source_schema, &cfg.thresholds);
            all_failures.extend(l2.failures.iter().cloned());
            Some(l2)
        } else {
            None
        };

        // ── Level 3: Query Replay & Recall Gate ──
        let mut queries = Vec::new();
        if let Some(qpath) = &cfg.queries_path {
            queries.extend(load_queries_jsonl(qpath, cfg.top_k)?);
        } else {
            queries.extend(source.recorded_queries()?);
        }

        let vector_field_for_debug = cfg.debug_recall_field.clone().or_else(|| {
            source_schema
                .fields
                .values()
                .find(|f| f.field_type == Some(FieldType::Vector) || f.vector_dim.is_some())
                .map(|f| f.name.clone())
                .or_else(|| kosha_schema.vector_dims.keys().next().cloned())
        });

        let should_run_l3 = !queries.is_empty() || cfg.debug_recall;
        let level3 = if should_run_l3 {
            let l3 = evaluate_level3(
                source,
                kosha,
                &cfg.namespace,
                &queries,
                cfg.top_k,
                cfg.debug_recall,
                vector_field_for_debug.as_deref(),
                cfg.debug_recall_num,
                &cfg.thresholds,
            )?;
            all_failures.extend(l3.failures.iter().cloned());
            Some(l3)
        } else {
            None
        };

        let passed = level1.passed
            && level2.as_ref().is_none_or(|l| l.passed)
            && level3.as_ref().is_none_or(|l| l.passed);

        Ok(VerifyReport {
            passed,
            source_kind: source.kind().to_string(),
            source_uri: redact_uri_credentials(source.uri()),
            namespace: cfg.namespace.clone(),
            elapsed_secs: start.elapsed().as_secs_f64(),
            thresholds: cfg.thresholds.clone(),
            level1,
            level2,
            level3,
            failures: all_failures,
        })
    }
}

/// Masks the userinfo of a URL (`https://user:pass@host` becomes
/// `https://***:***@host`) so reports can be shared without leaking source
/// credentials. Values that are not URLs (local paths) are returned unchanged.
pub fn redact_uri_credentials(uri: &str) -> String {
    match url::Url::parse(uri) {
        Ok(mut parsed) if !parsed.username().is_empty() || parsed.password().is_some() => {
            if !parsed.username().is_empty() {
                let _ = parsed.set_username("***");
            }
            if parsed.password().is_some() {
                let _ = parsed.set_password(Some("***"));
            }
            parsed.to_string()
        }
        _ => uri.to_string(),
    }
}

fn evaluate_level1(
    source_count: u64,
    kosha_count: u64,
    source_schema: &SourceSchema,
    kosha_schema: &NamespaceSchema,
    thresholds: &VerifyThresholds,
) -> Level1Report {
    let delta = kosha_count as i64 - source_count as i64;
    let abs_diff = delta.unsigned_abs();
    let mut failures = Vec::new();

    let count_ok = if thresholds.allow_extra_docs {
        kosha_count >= source_count || (source_count - kosha_count) <= thresholds.max_doc_diff
    } else {
        abs_diff <= thresholds.max_doc_diff
    };
    if !count_ok {
        failures.push(format!(
            "Level 1 count mismatch: source={source_count}, kosha={kosha_count}, diff={delta:+} (max_doc_diff={})",
            thresholds.max_doc_diff
        ));
    }

    let mut missing_fields = Vec::new();
    let mut type_mismatches = Vec::new();
    let mut vector_dim_mismatches = Vec::new();

    for (name, exp) in &source_schema.fields {
        let actual_fs = kosha_schema.fields.get(name);
        let actual_dim = kosha_schema.vector_dims.get(name).map(|&d| d as usize);
        let actual_type = actual_fs
            .and_then(|fs| fs.field_type.as_ref())
            .and_then(parse_schema_field_type)
            .or_else(|| actual_dim.map(|_| FieldType::Vector));

        if actual_fs.is_none() && actual_dim.is_none() {
            missing_fields.push(name.clone());
            continue;
        }
        if let (Some(exp_ft), Some(act_ft)) = (exp.field_type, actual_type) {
            if exp_ft != act_ft {
                type_mismatches.push(SchemaTypeMismatch {
                    field: name.clone(),
                    expected: format!("{exp_ft:?}"),
                    actual: format!("{act_ft:?}"),
                });
            }
        }
        if let Some(exp_dim) = exp.vector_dim {
            if actual_dim != Some(exp_dim) {
                vector_dim_mismatches.push(VectorDimMismatch {
                    field: name.clone(),
                    expected_dim: exp_dim,
                    actual_dim,
                });
            }
        }
    }

    if !missing_fields.is_empty() {
        failures.push(format!(
            "Level 1 missing schema fields in Kosha: {}",
            missing_fields.join(", ")
        ));
    }
    for m in &type_mismatches {
        failures.push(format!(
            "Level 1 schema type mismatch on '{}': expected {}, got {}",
            m.field, m.expected, m.actual
        ));
    }
    for m in &vector_dim_mismatches {
        failures.push(format!(
            "Level 1 vector dimension mismatch on '{}': expected {}, got {:?}",
            m.field, m.expected_dim, m.actual_dim
        ));
    }

    Level1Report {
        passed: failures.is_empty(),
        source_doc_count: source_count,
        kosha_doc_count: kosha_count,
        doc_count_diff: abs_diff,
        doc_count_delta: delta,
        missing_fields,
        type_mismatches,
        vector_dim_mismatches,
        failures,
    }
}

fn evaluate_level2(
    sampled: &[NormalizedDoc],
    kosha_docs: &BTreeMap<String, NormalizedDoc>,
    source_schema: &SourceSchema,
    thresholds: &VerifyThresholds,
) -> Level2Report {
    let mut missing_doc_ids = Vec::new();
    let mut diffs = Vec::new();
    let mut matched_count = 0usize;
    let mut mismatched_count = 0usize;

    for src_doc in sampled {
        let Some(k_doc) = kosha_docs.get(&src_doc.id) else {
            missing_doc_ids.push(src_doc.id.clone());
            diffs.push(DocDiff {
                doc_id: src_doc.id.clone(),
                missing_in_kosha: true,
                field_diffs: Vec::new(),
            });
            continue;
        };

        let mut field_diffs = Vec::new();
        let all_keys: BTreeSet<&String> =
            src_doc.fields.keys().chain(k_doc.fields.keys()).collect();

        for key in all_keys {
            if key == "id" {
                continue;
            }
            let src_val = src_doc.fields.get(key);
            let k_val = k_doc.fields.get(key);
            let expected_ft = source_schema.fields.get(key).and_then(|e| e.field_type);
            let is_vector = expected_ft == Some(FieldType::Vector)
                || source_schema
                    .fields
                    .get(key)
                    .and_then(|e| e.vector_dim)
                    .is_some();
            if let Some(fd) =
                diff_field_values(key, src_val, k_val, expected_ft, is_vector, thresholds)
            {
                field_diffs.push(fd);
            }
        }

        if field_diffs.is_empty() {
            matched_count += 1;
        } else {
            mismatched_count += 1;
            diffs.push(DocDiff {
                doc_id: src_doc.id.clone(),
                missing_in_kosha: false,
                field_diffs,
            });
        }
    }

    let total_bad = (missing_doc_ids.len() + mismatched_count) as u64;
    let mut failures = Vec::new();
    if total_bad > thresholds.max_field_diffs {
        if !missing_doc_ids.is_empty() {
            failures.push(format!(
                "Level 2 missing {} sampled doc(s) in Kosha (e.g. {})",
                missing_doc_ids.len(),
                missing_doc_ids
                    .iter()
                    .take(5)
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        if mismatched_count > 0 {
            failures.push(format!(
                "Level 2 field value mismatch in {mismatched_count}/{} sampled doc(s) (max_field_diffs={})",
                sampled.len(),
                thresholds.max_field_diffs
            ));
        }
    }

    Level2Report {
        passed: failures.is_empty(),
        sampled_count: sampled.len(),
        matched_count,
        missing_count: missing_doc_ids.len(),
        mismatched_count,
        missing_doc_ids,
        diffs,
        failures,
    }
}

fn diff_field_values(
    field: &str,
    src: Option<&Value>,
    kosha: Option<&Value>,
    expected_ft: Option<FieldType>,
    is_vector: bool,
    thresholds: &VerifyThresholds,
) -> Option<FieldDiff> {
    match (src, kosha) {
        (None, None) | (Some(Value::Null), None) | (None, Some(Value::Null)) => None,
        (Some(s), None) => Some(FieldDiff {
            field: field.to_string(),
            kind: "missing_in_kosha".into(),
            detail: format!("expected {}, missing in Kosha", summarize_val(s)),
            cosine_similarity: None,
            l2_distance: None,
        }),
        (None, Some(k)) => Some(FieldDiff {
            field: field.to_string(),
            kind: "extra_in_kosha".into(),
            detail: format!("unexpected field in Kosha: {}", summarize_val(k)),
            cosine_similarity: None,
            l2_distance: None,
        }),
        (Some(s), Some(k)) => {
            // Vector comparison (L2 + cosine equivalence)
            if is_vector {
                if let (Some(sv), Some(kv)) = (as_f64_vec(s), as_f64_vec(k)) {
                    if sv.len() != kv.len() {
                        return Some(FieldDiff {
                            field: field.to_string(),
                            kind: "vector_dim_mismatch".into(),
                            detail: format!("expected dim {}, got {}", sv.len(), kv.len()),
                            cosine_similarity: None,
                            l2_distance: None,
                        });
                    }
                    let l2 = l2_distance(&sv, &kv);
                    let cos = cosine_similarity(&sv, &kv);
                    if l2 > thresholds.vector_l2_max || cos < thresholds.vector_cosine_min {
                        return Some(FieldDiff {
                            field: field.to_string(),
                            kind: "vector_mismatch".into(),
                            detail: format!(
                                "cosine={cos:.6} (min {:.6}), l2={l2:.6} (max {:.6})",
                                thresholds.vector_cosine_min, thresholds.vector_l2_max
                            ),
                            cosine_similarity: Some(cos),
                            l2_distance: Some(l2),
                        });
                    }
                    return None;
                }
            }

            // Date normalization comparison
            if expected_ft == Some(FieldType::Date) || (is_date_like_val(s) && is_date_like_val(k))
            {
                if let (Some(ts_s), Some(ts_k)) = (parse_date_epoch_ms(s), parse_date_epoch_ms(k)) {
                    if ts_s == ts_k {
                        return None;
                    }
                    return Some(FieldDiff {
                        field: field.to_string(),
                        kind: "date_mismatch".into(),
                        detail: format!(
                            "source={} ({ts_s}ms) != kosha={} ({ts_k}ms)",
                            summarize_val(s),
                            summarize_val(k)
                        ),
                        cosine_similarity: None,
                        l2_distance: None,
                    });
                }
            }

            // Array membership comparison (order-insensitive multiset)
            if let (Value::Array(sa), Value::Array(ka)) = (s, k) {
                if arrays_equivalent(sa, ka, thresholds.float_tolerance) {
                    return None;
                }
                return Some(FieldDiff {
                    field: field.to_string(),
                    kind: "array_mismatch".into(),
                    detail: format!("source={} != kosha={}", summarize_val(s), summarize_val(k)),
                    cosine_similarity: None,
                    l2_distance: None,
                });
            }

            // Scalar equivalence
            if scalars_equivalent(s, k, thresholds.float_tolerance) {
                None
            } else {
                Some(FieldDiff {
                    field: field.to_string(),
                    kind: "value_mismatch".into(),
                    detail: format!("source={} != kosha={}", summarize_val(s), summarize_val(k)),
                    cosine_similarity: None,
                    l2_distance: None,
                })
            }
        }
    }
}

fn summarize_val(v: &Value) -> String {
    let s = v.to_string();
    if s.len() > 80 {
        format!("{}...", &s[..77])
    } else {
        s
    }
}

fn as_f64_vec(v: &Value) -> Option<Vec<f64>> {
    let arr = v.as_array()?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        out.push(item.as_f64()?);
    }
    Some(out)
}

pub fn l2_distance(a: &[f64], b: &[f64]) -> f64 {
    a.iter()
        .zip(b.iter())
        .map(|(x, y)| {
            let d = x - y;
            d * d
        })
        .sum::<f64>()
        .sqrt()
}

pub fn cosine_similarity(a: &[f64], b: &[f64]) -> f64 {
    let mut dot = 0.0;
    let mut na = 0.0;
    let mut nb = 0.0;
    for (x, y) in a.iter().zip(b.iter()) {
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    let denom = na.sqrt() * nb.sqrt();
    if denom == 0.0 {
        if na == 0.0 && nb == 0.0 {
            1.0
        } else {
            0.0
        }
    } else {
        dot / denom
    }
}

fn is_date_like_val(v: &Value) -> bool {
    match v {
        Value::String(s) => {
            s.len() >= 10
                && s.as_bytes().get(4) == Some(&b'-')
                && s.as_bytes().get(7) == Some(&b'-')
        }
        _ => false,
    }
}

/// Normalize ISO-8601 / RFC3339 / YYYY-MM-DD strings or epoch-ms integers to UTC epoch milliseconds.
pub fn parse_date_epoch_ms(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => {
            let trimmed = s.trim();
            if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
                return Some(dt.with_timezone(&Utc).timestamp_millis());
            }
            if let Ok(d) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
                return d
                    .and_hms_opt(0, 0, 0)
                    .map(|ndt| ndt.and_utc().timestamp_millis());
            }
            trimmed.parse::<i64>().ok()
        }
        _ => None,
    }
}

fn scalars_equivalent(a: &Value, b: &Value, float_tol: f64) -> bool {
    match (a, b) {
        (Value::Number(na), Value::Number(nb)) => match (na.as_f64(), nb.as_f64()) {
            (Some(fa), Some(fb)) => {
                (fa - fb).abs() <= float_tol.max(float_tol * fa.abs().max(fb.abs()))
            }
            _ => na == nb,
        },
        (Value::String(sa), Value::String(sb)) => sa == sb,
        (Value::Bool(ba), Value::Bool(bb)) => ba == bb,
        (Value::Null, Value::Null) => true,
        _ => a == b,
    }
}

fn arrays_equivalent(a: &[Value], b: &[Value], float_tol: f64) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut used = vec![false; b.len()];
    for item_a in a {
        let mut found = false;
        for (j, item_b) in b.iter().enumerate() {
            if !used[j] && scalars_equivalent(item_a, item_b, float_tol) {
                used[j] = true;
                found = true;
                break;
            }
        }
        if !found {
            return false;
        }
    }
    true
}

// ─── Level 3: Query Replay & Relevance / Recall Metrics ────────────────────

#[allow(clippy::too_many_arguments)]
fn evaluate_level3(
    source: &dyn VerifySource,
    kosha: &dyn KoshaVerifyClient,
    namespace: &str,
    queries: &[VerifyQuery],
    default_top_k: usize,
    run_debug_recall: bool,
    debug_recall_field: Option<&str>,
    debug_recall_num: usize,
    thresholds: &VerifyThresholds,
) -> Result<Level3Report, MigrateError> {
    let mut entries = Vec::with_capacity(queries.len());
    let mut bm25_overlaps = Vec::new();
    let mut bm25_ndcgs = Vec::new();
    let mut knn_recalls = Vec::new();
    let mut score_corrs = Vec::new();
    let mut kosha_latencies = Vec::new();
    let mut source_latencies = Vec::new();
    let mut rank_mismatches = 0usize;
    let mut filter_mismatches = 0usize;
    let mut agg_mismatches = 0usize;
    let mut bm25_hybrid_queries = 0usize;
    let mut knn_queries = 0usize;
    let mut filter_queries = 0usize;
    let mut agg_queries = 0usize;

    for q in queries {
        let k = q.top_k.unwrap_or(default_top_k).max(1);
        let (expected_res, src_lat) = match (&q.expected, q.source_query.is_some()) {
            (Some(exp), _) => (exp.clone(), None),
            (None, true) => match source.execute_query(q)? {
                Some((res, lat)) => (res, Some(lat)),
                None => (QueryResult::default(), None),
            },
            (None, false) => (QueryResult::default(), None),
        };
        if let Some(sl) = src_lat {
            source_latencies.push(sl);
        }

        let (kosha_res, kosha_lat) = kosha.search(namespace, &q.kosha_query)?;
        kosha_latencies.push(kosha_lat);

        let mut entry = QueryReplayEntry {
            name: q.name.clone(),
            kind: q.kind,
            passed: true,
            top_k_overlap: None,
            ndcg_at_k: None,
            knn_recall_at_k: None,
            score_correlation: None,
            rank_mismatch: None,
            filter_mismatch: None,
            agg_mismatch: None,
            kosha_latency_ms: kosha_lat,
            source_latency_ms: src_lat,
        };

        match q.kind {
            QueryKind::Bm25 | QueryKind::Hybrid => {
                bm25_hybrid_queries += 1;
                let ov = top_k_overlap(&expected_res.hits, &kosha_res.hits, k);
                let ndcg = ndcg_at_k(&expected_res.hits, &kosha_res.hits, k);
                let corr = hit_score_correlation(&expected_res.hits, &kosha_res.hits);
                let rm = tie_tolerant_rank_mismatch(
                    &expected_res.hits,
                    &kosha_res.hits,
                    thresholds.score_tolerance,
                );
                bm25_overlaps.push(ov);
                bm25_ndcgs.push(ndcg);
                if let Some(c) = corr {
                    score_corrs.push(c);
                }
                if rm.is_some() {
                    rank_mismatches += 1;
                }
                if ov < thresholds.min_overlap || ndcg < thresholds.min_ndcg {
                    entry.passed = false;
                }
                if thresholds.max_rank_mismatches == Some(0) && rm.is_some() {
                    entry.passed = false;
                }
                entry.top_k_overlap = Some(ov);
                entry.ndcg_at_k = Some(ndcg);
                entry.score_correlation = corr;
                entry.rank_mismatch = rm;
            }
            QueryKind::Knn => {
                knn_queries += 1;
                let rec = knn_recall_at_k(
                    &expected_res.hits,
                    &kosha_res.hits,
                    k,
                    thresholds.score_tolerance,
                );
                let corr = hit_score_correlation(&expected_res.hits, &kosha_res.hits);
                knn_recalls.push(rec);
                if let Some(c) = corr {
                    score_corrs.push(c);
                }
                if rec < thresholds.min_recall {
                    entry.passed = false;
                }
                entry.knn_recall_at_k = Some(rec);
                entry.score_correlation = corr;
            }
            QueryKind::Filter | QueryKind::Count => {
                filter_queries += 1;
                if let Some(exp_total) = expected_res.total {
                    let got_total = kosha_res.total.unwrap_or(kosha_res.hits.len() as u64);
                    if exp_total != got_total {
                        filter_mismatches += 1;
                        entry.passed = false;
                        entry.filter_mismatch =
                            Some(format!("expected total {exp_total}, got {got_total}"));
                    }
                }
                if !expected_res.hits.is_empty() {
                    let ov = top_k_overlap(&expected_res.hits, &kosha_res.hits, k);
                    entry.top_k_overlap = Some(ov);
                }
            }
            QueryKind::Aggregation => {
                agg_queries += 1;
                if let Some(exp_aggs) = &expected_res.aggregations {
                    match &kosha_res.aggregations {
                        Some(got_aggs)
                            if aggs_equivalent(exp_aggs, got_aggs, thresholds.float_tolerance) => {}
                        Some(got_aggs) => {
                            agg_mismatches += 1;
                            entry.passed = false;
                            entry.agg_mismatch = Some(format!(
                                "expected {}, got {}",
                                summarize_val(exp_aggs),
                                summarize_val(got_aggs)
                            ));
                        }
                        None => {
                            agg_mismatches += 1;
                            entry.passed = false;
                            entry.agg_mismatch = Some("Kosha returned no aggregations".into());
                        }
                    }
                }
            }
        }

        // Also check aggregations if attached to any query kind
        if q.kind != QueryKind::Aggregation {
            if let Some(exp_aggs) = &expected_res.aggregations {
                agg_queries += 1;
                match &kosha_res.aggregations {
                    Some(got_aggs)
                        if aggs_equivalent(exp_aggs, got_aggs, thresholds.float_tolerance) => {}
                    Some(got_aggs) => {
                        agg_mismatches += 1;
                        entry.passed = false;
                        entry.agg_mismatch = Some(format!(
                            "expected {}, got {}",
                            summarize_val(exp_aggs),
                            summarize_val(got_aggs)
                        ));
                    }
                    None => {
                        agg_mismatches += 1;
                        entry.passed = false;
                        entry.agg_mismatch = Some("Kosha returned no aggregations".into());
                    }
                }
            }
        }

        entries.push(entry);
    }

    let debug_recall = if run_debug_recall {
        if let Some(field) = debug_recall_field {
            Some(kosha.debug_recall(namespace, field, debug_recall_num, default_top_k, None)?)
        } else {
            None
        }
    } else {
        None
    };

    let mean_top_k_overlap = mean_opt(&bm25_overlaps);
    let mean_ndcg_at_k = mean_opt(&bm25_ndcgs);
    let mean_knn_recall_at_k = mean_opt(&knn_recalls);
    let mean_score_correlation = mean_opt(&score_corrs);

    let mut failures = Vec::new();
    if let Some(ov) = mean_top_k_overlap {
        if ov < thresholds.min_overlap {
            failures.push(format!(
                "Level 3 BM25/hybrid top-k overlap {ov:.4} < min_overlap {:.4}",
                thresholds.min_overlap
            ));
        }
    }
    if let Some(ndcg) = mean_ndcg_at_k {
        if ndcg < thresholds.min_ndcg {
            failures.push(format!(
                "Level 3 BM25/hybrid NDCG@k {ndcg:.4} < min_ndcg {:.4}",
                thresholds.min_ndcg
            ));
        }
    }
    if let Some(max_rm) = thresholds.max_rank_mismatches {
        if rank_mismatches > max_rm {
            failures.push(format!(
                "Level 3 tie-tolerant rank mismatches {rank_mismatches} > max_rank_mismatches {max_rm}"
            ));
        }
    }
    if let Some(rec) = mean_knn_recall_at_k {
        if rec < thresholds.min_recall {
            failures.push(format!(
                "Level 3 kNN recall@k {rec:.4} < min_recall {:.4}",
                thresholds.min_recall
            ));
        }
    }
    if let Some(dr) = &debug_recall {
        if dr.avg_recall < thresholds.min_recall {
            failures.push(format!(
                "Level 3 _debug/recall({}) avg_recall {:.4} < min_recall {:.4}",
                dr.field, dr.avg_recall, thresholds.min_recall
            ));
        }
    }
    if filter_mismatches > thresholds.max_filter_mismatches {
        failures.push(format!(
            "Level 3 filter/count parity mismatches {filter_mismatches} > max_filter_mismatches {}",
            thresholds.max_filter_mismatches
        ));
    }
    if agg_mismatches > thresholds.max_agg_mismatches {
        failures.push(format!(
            "Level 3 aggregation parity mismatches {agg_mismatches} > max_agg_mismatches {}",
            thresholds.max_agg_mismatches
        ));
    }

    Ok(Level3Report {
        passed: failures.is_empty(),
        total_queries: queries.len(),
        bm25_hybrid_queries,
        knn_queries,
        filter_queries,
        agg_queries,
        mean_top_k_overlap,
        mean_ndcg_at_k,
        tie_tolerant_rank_mismatches: rank_mismatches,
        mean_knn_recall_at_k,
        mean_score_correlation,
        debug_recall,
        filter_mismatches,
        agg_mismatches,
        kosha_latency: compute_latency_summary(&kosha_latencies),
        source_latency: compute_latency_summary(&source_latencies),
        entries,
        failures,
    })
}

fn mean_opt(values: &[f64]) -> Option<f64> {
    if values.is_empty() {
        None
    } else {
        Some(values.iter().sum::<f64>() / values.len() as f64)
    }
}

pub fn compute_latency_summary(samples: &[f64]) -> Option<LatencySummary> {
    if samples.is_empty() {
        return None;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let mean = sorted.iter().sum::<f64>() / sorted.len() as f64;
    Some(LatencySummary {
        count: sorted.len(),
        p50_ms: percentile(&sorted, 50.0),
        p95_ms: percentile(&sorted, 95.0),
        p99_ms: percentile(&sorted, 99.0),
        mean_ms: mean,
    })
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((p / 100.0) * (sorted.len() - 1) as f64).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

pub fn top_k_overlap(expected: &[HitEntry], actual: &[HitEntry], k: usize) -> f64 {
    let exp: Vec<&str> = expected.iter().take(k).map(|h| h.id.as_str()).collect();
    if exp.is_empty() {
        return if actual.is_empty() { 1.0 } else { 0.0 };
    }
    let exp_set: HashSet<&str> = exp.iter().copied().collect();
    let hits = actual
        .iter()
        .take(k)
        .filter(|h| exp_set.contains(h.id.as_str()))
        .count();
    (hits as f64 / exp.len() as f64).min(1.0)
}

/// Graded NDCG@k using ideal relevance derived from the expected ranking
/// (`rel = (k - rank)` so rank 0 has highest relevance).
pub fn ndcg_at_k(expected: &[HitEntry], actual: &[HitEntry], k: usize) -> f64 {
    let exp_slice = &expected[..expected.len().min(k)];
    if exp_slice.is_empty() {
        return if actual.is_empty() { 1.0 } else { 0.0 };
    }
    let n = exp_slice.len();
    let rel_map: HashMap<&str, f64> = exp_slice
        .iter()
        .enumerate()
        .map(|(i, h)| (h.id.as_str(), (n - i) as f64))
        .collect();

    let dcg: f64 = actual
        .iter()
        .take(k)
        .enumerate()
        .map(|(i, h)| {
            let rel = rel_map.get(h.id.as_str()).copied().unwrap_or(0.0);
            rel / ((i + 2) as f64).log2()
        })
        .sum();

    let idcg: f64 = (0..n)
        .map(|i| ((n - i) as f64) / ((i + 2) as f64).log2())
        .sum();

    if idcg == 0.0 {
        1.0
    } else {
        (dcg / idcg).min(1.0)
    }
}

fn scores_close(a: f64, b: f64, rel_tol: f64) -> bool {
    (a - b).abs() <= rel_tol * a.abs().max(b.abs()).max(TIE_EPSILON)
}

fn tie_groups(rows: &[HitEntry], tolerance: f64) -> Vec<Vec<&HitEntry>> {
    let mut groups: Vec<Vec<&HitEntry>> = Vec::new();
    for row in rows {
        let same_group = groups
            .last()
            .and_then(|g| g.last())
            .and_then(|last| match (last.score, row.score) {
                (Some(ls), Some(s)) => Some(scores_close(s, ls, tolerance)),
                _ => None,
            })
            .unwrap_or(false);
        if same_group {
            groups.last_mut().unwrap().push(row);
        } else {
            groups.push(vec![row]);
        }
    }
    groups
}

/// Tie-tolerant rank comparison (mirrors `scripts/turbopuffer_replay/replay.py`).
pub fn tie_tolerant_rank_mismatch(
    expected: &[HitEntry],
    actual: &[HitEntry],
    tolerance: f64,
) -> Option<String> {
    if expected.len() != actual.len() {
        return Some(format!(
            "expected {} rows, got {}",
            expected.len(),
            actual.len()
        ));
    }
    let groups = tie_groups(expected, tolerance);
    let mut at = 0usize;
    for (gi, group) in groups.iter().enumerate() {
        let want: BTreeSet<&str> = group.iter().map(|r| r.id.as_str()).collect();
        let got_rows = &actual[at..at + group.len()];
        let got: BTreeSet<&str> = got_rows.iter().map(|r| r.id.as_str()).collect();
        let start_rank = at;
        at += group.len();
        if want == got {
            continue;
        }
        let boundary = gi == groups.len() - 1 && group.len() > 1;
        let scores: Vec<f64> = got_rows.iter().filter_map(|r| r.score).collect();
        if boundary && scores.len() == got_rows.len() {
            let min_s = scores.iter().copied().fold(f64::INFINITY, f64::min);
            let max_s = scores.iter().copied().fold(f64::NEG_INFINITY, f64::max);
            if scores_close(max_s, min_s, tolerance) {
                continue;
            }
        }
        return Some(format!("rank {start_rank}: expected {want:?}, got {got:?}"));
    }
    None
}

/// Tie-tolerant kNN recall@k (mirrors `scripts/turbopuffer_replay/replay.py`).
pub fn knn_recall_at_k(
    expected: &[HitEntry],
    actual: &[HitEntry],
    k: usize,
    tolerance: f64,
) -> f64 {
    let exp = &expected[..expected.len().min(k)];
    if exp.is_empty() {
        return 1.0;
    }
    let exp_ids: HashSet<&str> = exp.iter().map(|r| r.id.as_str()).collect();
    let act = &actual[..actual.len().min(k)];
    let mut hits = act
        .iter()
        .filter(|r| exp_ids.contains(r.id.as_str()))
        .count();
    let groups = tie_groups(exp, tolerance);
    if let Some(last_group) = groups.last() {
        if last_group.len() > 1 && exp.len() == k {
            let act_ids: HashSet<&str> = act.iter().map(|r| r.id.as_str()).collect();
            let missing_tail = last_group
                .iter()
                .filter(|r| !act_ids.contains(r.id.as_str()))
                .count();
            let outsiders = act
                .iter()
                .filter(|r| !exp_ids.contains(r.id.as_str()))
                .count();
            hits += missing_tail.min(outsiders);
        }
    }
    (hits.min(exp.len()) as f64) / (exp.len() as f64)
}

/// Pearson correlation across scores of documents present in both hit lists.
pub fn hit_score_correlation(expected: &[HitEntry], actual: &[HitEntry]) -> Option<f64> {
    let exp_scores: HashMap<&str, f64> = expected
        .iter()
        .filter_map(|h| h.score.map(|s| (h.id.as_str(), s)))
        .collect();
    let mut xs = Vec::new();
    let mut ys = Vec::new();
    for h in actual {
        if let (Some(&es), Some(as_)) = (exp_scores.get(h.id.as_str()), h.score) {
            xs.push(es);
            ys.push(as_);
        }
    }
    if xs.len() < 2 {
        return None;
    }
    let n = xs.len() as f64;
    let mx = xs.iter().sum::<f64>() / n;
    let my = ys.iter().sum::<f64>() / n;
    let mut num = 0.0;
    let mut dx2 = 0.0;
    let mut dy2 = 0.0;
    for (x, y) in xs.iter().zip(ys.iter()) {
        let dx = x - mx;
        let dy = y - my;
        num += dx * dy;
        dx2 += dx * dx;
        dy2 += dy * dy;
    }
    let denom = (dx2 * dy2).sqrt();
    if denom == 0.0 {
        None
    } else {
        Some(num / denom)
    }
}

fn aggs_equivalent(expected: &Value, actual: &Value, float_tol: f64) -> bool {
    match (expected, actual) {
        (Value::Object(ea), Value::Object(aa)) => {
            if ea.len() != aa.len() {
                return false;
            }
            for (k, ev) in ea {
                let Some(av) = aa.get(k) else {
                    return false;
                };
                if !aggs_equivalent(ev, av, float_tol) {
                    return false;
                }
            }
            true
        }
        (Value::Array(ea), Value::Array(aa)) => {
            if ea.len() != aa.len() {
                return false;
            }
            let mut used = vec![false; aa.len()];
            for ev in ea {
                let mut matched = false;
                for (j, av) in aa.iter().enumerate() {
                    if !used[j] && aggs_equivalent(ev, av, float_tol) {
                        used[j] = true;
                        matched = true;
                        break;
                    }
                }
                if !matched {
                    return false;
                }
            }
            true
        }
        (a, b) => scalars_equivalent(a, b, float_tol),
    }
}

// ─── Query JSONL Loader ────────────────────────────────────────────────────

pub fn load_queries_jsonl(
    path: &Path,
    default_top_k: usize,
) -> Result<Vec<VerifyQuery>, MigrateError> {
    let file = File::open(path).map_err(|e| {
        MigrateError::Config(format!(
            "failed to open queries file {}: {e}",
            path.display()
        ))
    })?;
    let reader = BufReader::new(file);
    let mut out = Vec::new();
    for (idx, line) in reader.lines().enumerate() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let val: Value = serde_json::from_str(trimmed).map_err(|e| {
            MigrateError::Config(format!(
                "invalid JSON on line {} of {}: {e}",
                idx + 1,
                path.display()
            ))
        })?;
        // Auto-detect Turbopuffer recording lines
        if let Some(kind_str) = val.get("kind").and_then(|v| v.as_str()) {
            if kind_str == "write" {
                continue;
            }
            if kind_str == "query" || kind_str == "multi_query" {
                out.extend(parse_turbopuffer_query_record(&val, idx + 1)?);
                continue;
            }
        }
        // Standard VerifyQuery format
        if val.get("kosha_query").is_some() {
            let q: VerifyQuery = serde_json::from_value(val).map_err(|e| {
                MigrateError::Config(format!(
                    "invalid VerifyQuery on line {} of {}: {e}",
                    idx + 1,
                    path.display()
                ))
            })?;
            out.push(q);
            continue;
        }
        // Shorthand query object: { query_text?, knn?, filter?, aggs?, max_results?, expected? }
        let name = val
            .get("name")
            .and_then(|v| v.as_str())
            .map(str::to_string)
            .unwrap_or_else(|| format!("query-{}", idx + 1));
        let kind = if val.get("knn").is_some()
            && val
                .get("query_text")
                .and_then(|v| v.as_str())
                .is_some_and(|s| !s.is_empty())
        {
            QueryKind::Hybrid
        } else if val.get("knn").is_some() {
            QueryKind::Knn
        } else if val.get("aggs").is_some() || val.get("aggregations").is_some() {
            QueryKind::Aggregation
        } else if val
            .get("query_text")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .is_empty()
            && val.get("filter").is_some()
        {
            QueryKind::Filter
        } else {
            QueryKind::Bm25
        };
        let top_k = val
            .get("max_results")
            .or_else(|| val.get("top_k"))
            .and_then(|v| v.as_u64())
            .map(|n| n as usize)
            .unwrap_or(default_top_k);
        let mut kosha_body = serde_json::Map::new();
        for key in [
            "query_text",
            "filter",
            "knn",
            "aggs",
            "aggregations",
            "fields",
            "sort",
            "max_results",
        ] {
            if let Some(v) = val.get(key) {
                kosha_body.insert(key.to_string(), v.clone());
            }
        }
        kosha_body
            .entry("query_text".to_string())
            .or_insert_with(|| Value::String(String::new()));
        kosha_body
            .entry("max_results".to_string())
            .or_insert_with(|| json!(top_k));
        let expected = val
            .get("expected")
            .cloned()
            .and_then(|v| serde_json::from_value::<QueryResult>(v).ok());
        let source_query = val.get("source_query").cloned();
        out.push(VerifyQuery {
            name,
            kind,
            kosha_query: Value::Object(kosha_body),
            source_query,
            expected,
            top_k: Some(top_k),
        });
    }
    Ok(out)
}

// ─── Source 1: Elasticsearch / OpenSearch HTTP Source ──────────────────────

pub struct EsVerifySource {
    http: HttpClient,
    host: String,
    index: String,
    auth_header: Option<String>,
}

impl EsVerifySource {
    pub fn new(
        host: impl Into<String>,
        index: impl Into<String>,
        auth_header: Option<String>,
        timeout: Duration,
    ) -> Result<Self, MigrateError> {
        let http = HttpClient::builder()
            .timeout(timeout)
            .build()
            .map_err(|e| MigrateError::Source(format!("build ES HTTP client: {e}")))?;
        Ok(Self {
            http,
            host: host.into().trim_end_matches('/').to_string(),
            index: index.into(),
            auth_header,
        })
    }

    fn es_request(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(Value, f64), MigrateError> {
        let url = format!("{}{}", self.host, path);
        let mut req = self
            .http
            .request(method.clone(), &url)
            .header("content-type", "application/json");
        if let Some(auth) = &self.auth_header {
            req = req.header("Authorization", auth);
        }
        if let Some(b) = body {
            req = req.json(b);
        }
        let start = Instant::now();
        let resp = req
            .send()
            .map_err(|e| MigrateError::Source(format!("ES {method} {path}: {e}")))?;
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        let status = resp.status();
        let text = resp.text().unwrap_or_default();
        if !status.is_success() {
            return Err(MigrateError::Source(format!(
                "ES {method} {path} -> HTTP {}: {}",
                status.as_u16(),
                text.chars().take(300).collect::<String>()
            )));
        }
        let val: Value = serde_json::from_str(&text)
            .map_err(|e| MigrateError::Source(format!("parse ES {path} JSON: {e}")))?;
        Ok((val, elapsed_ms))
    }
}

impl VerifySource for EsVerifySource {
    fn kind(&self) -> &'static str {
        "elasticsearch"
    }

    fn uri(&self) -> &str {
        &self.host
    }

    fn doc_count(&self) -> Result<u64, MigrateError> {
        let path = format!("/{}/_count", urlencoding::encode(&self.index));
        let (val, _) = self.es_request(Method::GET, &path, None)?;
        val.get("count")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| MigrateError::Source(format!("missing 'count' in ES {path}")))
    }

    fn expected_schema(&self) -> Result<SourceSchema, MigrateError> {
        let path = format!("/{}/_mapping", urlencoding::encode(&self.index));
        let (val, _) = self.es_request(Method::GET, &path, None)?;
        let mut fields = BTreeMap::new();
        // ES returns `{ "<index>": { "mappings": { "properties": { ... } } } }`
        let props = val
            .get(&self.index)
            .or_else(|| val.as_object().and_then(|m| m.values().next()))
            .and_then(|idx| idx.get("mappings"))
            .and_then(|m| m.get("properties"))
            .and_then(|p| p.as_object());
        if let Some(props) = props {
            collect_es_mapping_properties("", props, &mut fields);
        }
        Ok(SourceSchema { fields })
    }

    fn sample_documents(
        &self,
        n: usize,
        stratify_field: Option<&str>,
        seed: u64,
    ) -> Result<Vec<NormalizedDoc>, MigrateError> {
        let path = format!("/{}/_search", urlencoding::encode(&self.index));
        let fetch_size = if stratify_field.is_some() {
            (n * 4).max(n)
        } else {
            n
        };
        let body = json!({
            "size": fetch_size,
            "query": {
                "function_score": {
                    "query": { "match_all": {} },
                    "random_score": { "seed": seed, "field": "_seq_no" }
                }
            }
        });
        let (val, _) = match self.es_request(Method::POST, &path, Some(&body)) {
            Ok(v) => v,
            Err(_) => {
                // Fallback for minimal mock or older ES without function_score
                let fallback = json!({ "size": fetch_size, "query": { "match_all": {} } });
                self.es_request(Method::POST, &path, Some(&fallback))?
            }
        };
        let mut docs = Vec::new();
        if let Some(hits) = val
            .get("hits")
            .and_then(|h| h.get("hits"))
            .and_then(|h| h.as_array())
        {
            for hit in hits {
                let Some(id) = hit.get("_id").and_then(|v| v.as_str()) else {
                    continue;
                };
                let mut fields = BTreeMap::new();
                if let Some(src) = hit.get("_source").and_then(|v| v.as_object()) {
                    for (k, v) in src {
                        if k != "id" {
                            fields.insert(k.clone(), v.clone());
                        }
                    }
                }
                docs.push(NormalizedDoc {
                    id: id.to_string(),
                    fields,
                });
            }
        }
        Ok(select_sample(docs, n, stratify_field, seed))
    }

    fn execute_query(
        &self,
        query: &VerifyQuery,
    ) -> Result<Option<(QueryResult, f64)>, MigrateError> {
        let Some(src_q) = &query.source_query else {
            return Ok(None);
        };
        let path = format!("/{}/_search", urlencoding::encode(&self.index));
        let (val, latency_ms) = self.es_request(Method::POST, &path, Some(src_q))?;
        let hits = val
            .get("hits")
            .and_then(|h| h.get("hits"))
            .and_then(|h| h.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|h| {
                        let id = h.get("_id").and_then(|v| v.as_str())?.to_string();
                        let score = h.get("_score").and_then(|v| v.as_f64());
                        Some(HitEntry { id, score })
                    })
                    .collect()
            })
            .unwrap_or_default();
        let total = val.get("hits").and_then(|h| h.get("total")).and_then(|t| {
            t.as_u64()
                .or_else(|| t.get("value").and_then(|v| v.as_u64()))
        });
        let aggregations = val.get("aggregations").cloned().filter(|v| !v.is_null());
        Ok(Some((
            QueryResult {
                hits,
                total,
                aggregations,
            },
            latency_ms,
        )))
    }
}

fn collect_es_mapping_properties(
    prefix: &str,
    props: &serde_json::Map<String, Value>,
    out: &mut BTreeMap<String, ExpectedField>,
) {
    for (name, spec) in props {
        let full = if prefix.is_empty() {
            name.clone()
        } else {
            format!("{prefix}.{name}")
        };
        if let Some(es_type) = spec.get("type").and_then(|v| v.as_str()) {
            let ft = match es_type {
                "text" | "match_only_text" => Some(FieldType::Text),
                "keyword" | "constant_keyword" => Some(FieldType::Keyword),
                "long" | "integer" | "short" | "byte" => Some(FieldType::Integer),
                "double" | "float" | "half_float" | "scaled_float" => Some(FieldType::Float),
                "boolean" => Some(FieldType::Boolean),
                "date" | "date_nanos" => Some(FieldType::Date),
                "dense_vector" | "knn_vector" => Some(FieldType::Vector),
                "geo_point" => Some(FieldType::GeoPoint),
                _ => None,
            };
            let vector_dim = if ft == Some(FieldType::Vector) {
                spec.get("dims")
                    .or_else(|| spec.get("dimension"))
                    .and_then(|v| v.as_u64())
                    .map(|d| d as usize)
            } else {
                None
            };
            if ft.is_some() {
                out.insert(
                    full.clone(),
                    ExpectedField {
                        name: full.clone(),
                        field_type: ft,
                        vector_dim,
                    },
                );
            }
            // Handle `fields.keyword` multi-field
            if let Some(sub) = spec.get("fields").and_then(|v| v.as_object()) {
                if let Some(kw) = sub.get("keyword") {
                    if kw.get("type").and_then(|v| v.as_str()) == Some("keyword") {
                        let kw_name = format!("{full}.keyword");
                        out.insert(
                            kw_name.clone(),
                            ExpectedField {
                                name: kw_name,
                                field_type: Some(FieldType::Keyword),
                                vector_dim: None,
                            },
                        );
                    }
                }
            }
        }
        if let Some(sub_props) = spec.get("properties").and_then(|v| v.as_object()) {
            collect_es_mapping_properties(&full, sub_props, out);
        }
    }
}

// ─── Source 2: Turbopuffer Recording Source ────────────────────────────────

pub struct TurbopufferRecordingSource {
    uri: String,
    docs: BTreeMap<String, NormalizedDoc>,
    schema: SourceSchema,
    queries: Vec<VerifyQuery>,
}

impl TurbopufferRecordingSource {
    pub fn from_files(
        recording_path: &Path,
        schema_path: Option<&Path>,
    ) -> Result<Self, MigrateError> {
        let mut schema = SourceSchema::default();
        if let Some(sp) = schema_path {
            let raw = std::fs::read_to_string(sp).map_err(|e| {
                MigrateError::Source(format!("read tpuf schema {}: {e}", sp.display()))
            })?;
            let val: Value = serde_json::from_str(&raw).map_err(|e| {
                MigrateError::Source(format!("parse tpuf schema {}: {e}", sp.display()))
            })?;
            if let Some(obj) = val.as_object() {
                for (name, spec) in obj {
                    let ft = parse_tpuf_field_type(spec);
                    schema.fields.insert(
                        name.clone(),
                        ExpectedField {
                            name: name.clone(),
                            field_type: ft,
                            vector_dim: None,
                        },
                    );
                }
            }
        }

        let file = File::open(recording_path).map_err(|e| {
            MigrateError::Source(format!(
                "open tpuf recording {}: {e}",
                recording_path.display()
            ))
        })?;
        let reader = BufReader::new(file);
        let mut docs: BTreeMap<String, NormalizedDoc> = BTreeMap::new();
        let mut queries = Vec::new();

        for (idx, line) in reader.lines().enumerate() {
            let line = line?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let rec: Value = serde_json::from_str(trimmed).map_err(|e| {
                MigrateError::Source(format!(
                    "invalid JSON on line {} of {}: {e}",
                    idx + 1,
                    recording_path.display()
                ))
            })?;
            let kind = rec.get("kind").and_then(|v| v.as_str()).unwrap_or("");
            match kind {
                "write" => {
                    if let Some(req) = rec.get("request") {
                        apply_tpuf_write(req, &mut docs, &mut schema);
                    }
                }
                "query" | "multi_query" => {
                    queries.extend(parse_turbopuffer_query_record(&rec, idx + 1)?);
                }
                _ => {}
            }
        }

        Ok(Self {
            uri: recording_path.display().to_string(),
            docs,
            schema,
            queries,
        })
    }
}

impl VerifySource for TurbopufferRecordingSource {
    fn kind(&self) -> &'static str {
        "turbopuffer"
    }

    fn uri(&self) -> &str {
        &self.uri
    }

    fn doc_count(&self) -> Result<u64, MigrateError> {
        Ok(self.docs.len() as u64)
    }

    fn expected_schema(&self) -> Result<SourceSchema, MigrateError> {
        Ok(self.schema.clone())
    }

    fn sample_documents(
        &self,
        n: usize,
        stratify_field: Option<&str>,
        seed: u64,
    ) -> Result<Vec<NormalizedDoc>, MigrateError> {
        let all: Vec<NormalizedDoc> = self.docs.values().cloned().collect();
        Ok(select_sample(all, n, stratify_field, seed))
    }

    fn recorded_queries(&self) -> Result<Vec<VerifyQuery>, MigrateError> {
        Ok(self.queries.clone())
    }
}

fn parse_tpuf_field_type(spec: &Value) -> Option<FieldType> {
    if let Some(obj) = spec.as_object() {
        if obj
            .get("full_text_search")
            .is_some_and(|v| v.as_bool() == Some(true) || v.is_object())
        {
            return Some(FieldType::Text);
        }
        if let Some(t) = obj.get("type").and_then(|v| v.as_str()) {
            return tpuf_type_str(t);
        }
    } else if let Some(t) = spec.as_str() {
        return tpuf_type_str(t);
    }
    None
}

fn tpuf_type_str(t: &str) -> Option<FieldType> {
    let base = t.trim_start_matches("[]").to_ascii_lowercase();
    match base.as_str() {
        "text" => Some(FieldType::Text),
        "keyword" | "string" | "uuid" => Some(FieldType::Keyword),
        "integer" | "int" | "uint" => Some(FieldType::Integer),
        "float" | "double" => Some(FieldType::Float),
        "boolean" | "bool" => Some(FieldType::Boolean),
        "date" | "datetime" => Some(FieldType::Date),
        "vector" => Some(FieldType::Vector),
        "geopoint" | "geo_point" => Some(FieldType::GeoPoint),
        _ => None,
    }
}

fn apply_tpuf_write(
    req: &Value,
    docs: &mut BTreeMap<String, NormalizedDoc>,
    schema: &mut SourceSchema,
) {
    if let Some(rows) = req.get("upsert_rows").and_then(|v| v.as_array()) {
        for row in rows {
            let Some(obj) = row.as_object() else {
                continue;
            };
            let Some(id) = obj.get("id").and_then(value_to_id_string) else {
                continue;
            };
            let mut fields = BTreeMap::new();
            for (k, v) in obj {
                if k == "id" {
                    continue;
                }
                if k == "vector" {
                    if let Some(arr) = v.as_array() {
                        let entry =
                            schema
                                .fields
                                .entry(k.clone())
                                .or_insert_with(|| ExpectedField {
                                    name: k.clone(),
                                    field_type: Some(FieldType::Vector),
                                    vector_dim: Some(arr.len()),
                                });
                        entry.field_type = Some(FieldType::Vector);
                        entry.vector_dim = Some(arr.len());
                    }
                } else {
                    schema
                        .fields
                        .entry(k.clone())
                        .or_insert_with(|| ExpectedField {
                            name: k.clone(),
                            field_type: infer_simple_field_type(v),
                            vector_dim: None,
                        });
                }
                fields.insert(k.clone(), v.clone());
            }
            docs.insert(id.clone(), NormalizedDoc { id, fields });
        }
    }
    if let Some(dels) = req.get("deletes").and_then(|v| v.as_array()) {
        for d in dels {
            if let Some(id) = value_to_id_string(d) {
                docs.remove(&id);
            }
        }
    }
}

fn value_to_id_string(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn infer_simple_field_type(v: &Value) -> Option<FieldType> {
    match v {
        Value::Bool(_) => Some(FieldType::Boolean),
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                Some(FieldType::Integer)
            } else {
                Some(FieldType::Float)
            }
        }
        Value::String(_) => Some(FieldType::Text),
        _ => None,
    }
}

fn parse_turbopuffer_query_record(
    rec: &Value,
    line_no: usize,
) -> Result<Vec<VerifyQuery>, MigrateError> {
    let kind = rec.get("kind").and_then(|v| v.as_str()).unwrap_or("");
    let pairs: Vec<(&Value, &Value)> = if kind == "query" {
        match (rec.get("request"), rec.get("response")) {
            (Some(q), Some(r)) => vec![(q, r)],
            _ => Vec::new(),
        }
    } else if kind == "multi_query" {
        let qs = rec
            .get("request")
            .and_then(|r| r.get("queries"))
            .and_then(|v| v.as_array());
        let rs = rec
            .get("response")
            .and_then(|r| r.get("results"))
            .and_then(|v| v.as_array());
        match (qs, rs) {
            (Some(q_arr), Some(r_arr)) => q_arr.iter().zip(r_arr.iter()).collect(),
            _ => Vec::new(),
        }
    } else {
        Vec::new()
    };

    let mut out = Vec::new();
    for (sub_i, (q, r)) in pairs.into_iter().enumerate() {
        let name = if pairs_len_gt1(kind) {
            format!("tpuf-L{line_no}-{sub_i}")
        } else {
            format!("tpuf-L{line_no}")
        };
        let (qkind, kosha_body, top_k) = translate_tpuf_query(q);
        let expected = parse_tpuf_response(q, r, qkind);
        out.push(VerifyQuery {
            name,
            kind: qkind,
            kosha_query: kosha_body,
            source_query: None,
            expected: Some(expected),
            top_k: Some(top_k),
        });
    }
    Ok(out)
}

fn pairs_len_gt1(kind: &str) -> bool {
    kind == "multi_query"
}

fn translate_tpuf_query(q: &Value) -> (QueryKind, Value, usize) {
    let top_k = q
        .get("top_k")
        .and_then(|v| v.as_u64())
        .map(|n| n as usize)
        .unwrap_or(10);
    let mut body = serde_json::Map::new();
    body.insert("query_text".into(), Value::String(String::new()));
    body.insert("max_results".into(), json!(top_k));

    if let Some(f) = q.get("filters") {
        if let Some(kf) = translate_tpuf_filter(f) {
            body.insert("filter".into(), kf);
        }
    }

    if let Some(aggs) = q.get("aggregate_by").and_then(|v| v.as_object()) {
        if let Some(group_by) = q.get("group_by").and_then(|v| v.as_array()) {
            if let Some(field) = group_by.first().and_then(|v| v.as_str()) {
                body.insert("max_results".into(), json!(0));
                body.insert(
                    "aggs".into(),
                    json!({
                        "groups": {
                            "terms": { "field": field, "size": 1000 }
                        }
                    }),
                );
                return (QueryKind::Aggregation, Value::Object(body), top_k);
            }
        }
        if !aggs.is_empty() {
            body.insert("max_results".into(), json!(0));
            return (QueryKind::Count, Value::Object(body), top_k);
        }
    }

    if let Some(rank_by) = q.get("rank_by").and_then(|v| v.as_array()) {
        if rank_by.len() == 3 {
            let field = rank_by[0].as_str().unwrap_or("");
            let op = rank_by[1].as_str().unwrap_or("");
            if op == "ANN" {
                body.insert(
                    "knn".into(),
                    json!({
                        "field": field,
                        "vector": rank_by[2],
                        "k": top_k
                    }),
                );
                return (QueryKind::Knn, Value::Object(body), top_k);
            } else if op == "BM25" {
                let text = rank_by[2].as_str().unwrap_or("");
                body.insert("query_text".into(), Value::String(text.to_string()));
                body.insert("fields".into(), json!([field]));
                return (QueryKind::Bm25, Value::Object(body), top_k);
            }
        } else if rank_by.len() == 2 {
            let head = rank_by[0].as_str().unwrap_or("");
            if head == "Sum" || head == "Max" {
                if let Some(terms) = rank_by[1].as_array() {
                    let mut fields = Vec::new();
                    let mut query_parts = Vec::new();
                    for t in terms {
                        if let Some(arr) = t.as_array() {
                            if arr.len() == 3 && arr[1].as_str() == Some("BM25") {
                                if let Some(f) = arr[0].as_str() {
                                    fields.push(f.to_string());
                                }
                                if let Some(qt) = arr[2].as_str() {
                                    query_parts.push(qt.to_string());
                                }
                            }
                        }
                    }
                    body.insert("query_text".into(), Value::String(query_parts.join(" ")));
                    if !fields.is_empty() {
                        body.insert("fields".into(), json!(fields));
                    }
                    return (QueryKind::Bm25, Value::Object(body), top_k);
                }
            } else if let Some(dir) = rank_by[1].as_str() {
                if dir == "asc" || dir == "desc" {
                    body.insert("sort".into(), json!([{ head: { "order": dir } }]));
                    return (QueryKind::Filter, Value::Object(body), top_k);
                }
            }
        }
    }

    (QueryKind::Bm25, Value::Object(body), top_k)
}

fn translate_tpuf_filter(f: &Value) -> Option<Value> {
    let arr = f.as_array()?;
    if arr.len() == 2 {
        let op = arr[0].as_str()?;
        match op {
            "And" => {
                let clauses: Vec<Value> = arr[1]
                    .as_array()?
                    .iter()
                    .filter_map(translate_tpuf_filter)
                    .collect();
                return Some(json!({ "bool": { "must": clauses } }));
            }
            "Or" => {
                let clauses: Vec<Value> = arr[1]
                    .as_array()?
                    .iter()
                    .filter_map(translate_tpuf_filter)
                    .collect();
                return Some(json!({ "bool": { "should": clauses } }));
            }
            "Not" => {
                let inner = translate_tpuf_filter(&arr[1])?;
                return Some(json!({ "bool": { "must_not": [inner] } }));
            }
            _ => return None,
        }
    }
    if arr.len() == 3 {
        let field = arr[0].as_str()?;
        let op = arr[1].as_str()?;
        let val = &arr[2];
        return match op {
            "Eq" => Some(json!({ "term": { field: value_to_filter_str(val) } })),
            "NotEq" => Some(
                json!({ "bool": { "must_not": [{ "term": { field: value_to_filter_str(val) } }] } }),
            ),
            "In" => {
                let vals: Vec<String> = val
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(value_to_filter_str)
                    .collect();
                Some(json!({ "terms": { field: vals } }))
            }
            "Lt" => Some(json!({ "range": { field: { "lt": val } } })),
            "Lte" => Some(json!({ "range": { field: { "lte": val } } })),
            "Gt" => Some(json!({ "range": { field: { "gt": val } } })),
            "Gte" => Some(json!({ "range": { field: { "gte": val } } })),
            _ => None,
        };
    }
    None
}

fn value_to_filter_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn parse_tpuf_response(q: &Value, r: &Value, qkind: QueryKind) -> QueryResult {
    let hits = r
        .get("rows")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|row| {
                    let id = row.get("id").and_then(value_to_id_string)?;
                    let score = row
                        .get("$score")
                        .or_else(|| row.get("$dist"))
                        .or_else(|| row.get("score"))
                        .or_else(|| row.get("dist"))
                        .and_then(|v| v.as_f64());
                    Some(HitEntry { id, score })
                })
                .collect()
        })
        .unwrap_or_default();

    let total = if qkind == QueryKind::Count {
        r.get("aggregations")
            .and_then(|a| a.as_object())
            .and_then(|m| m.values().next())
            .and_then(|v| v.as_u64())
    } else {
        None
    };

    let aggregations = if qkind == QueryKind::Aggregation {
        let attr = q
            .get("group_by")
            .and_then(|g| g.as_array())
            .and_then(|a| a.first())
            .and_then(|v| v.as_str());
        let agg_name = q
            .get("aggregate_by")
            .and_then(|a| a.as_object())
            .and_then(|m| m.keys().next())
            .map(String::as_str);
        if let (Some(attr), Some(agg_name), Some(groups)) = (
            attr,
            agg_name,
            r.get("aggregation_groups").and_then(|v| v.as_array()),
        ) {
            let buckets: Vec<Value> = groups
                .iter()
                .filter_map(|g| {
                    let key = g.get(attr).map(value_to_filter_str)?;
                    let count = g.get(agg_name).and_then(|v| v.as_u64())?;
                    Some(json!({ "key": key, "doc_count": count }))
                })
                .collect();
            Some(json!({ "groups": { "buckets": buckets } }))
        } else {
            r.get("aggregations").cloned()
        }
    } else {
        None
    };

    QueryResult {
        hits,
        total,
        aggregations,
    }
}

// ─── Source 3: File / LanceDB Fixture Source ───────────────────────────────

/// Verification source backed by any `SourceConnector` (Parquet, Arrow IPC,
/// JSONL, CSV, or LanceDB fixture datasets).
pub struct FixtureVerifySource {
    kind: &'static str,
    uri: String,
    docs: Vec<NormalizedDoc>,
    schema: SourceSchema,
}

impl FixtureVerifySource {
    pub fn from_connector(
        connector: &dyn SourceConnector,
        explicit_schema: Option<&NamespaceSchema>,
    ) -> Result<Self, MigrateError> {
        let inspect = connector.inspect()?;
        let mut schema = match explicit_schema {
            Some(s) => SourceSchema::from_namespace_schema(s),
            None => SourceSchema::from_namespace_schema(&inspect.schema),
        };
        for f in &inspect.fields {
            if let Some(dim) = f.vector_dim {
                schema
                    .fields
                    .entry(f.target_name.clone())
                    .and_modify(|e| {
                        e.vector_dim = Some(dim);
                        if e.field_type.is_none() {
                            e.field_type = Some(f.kosha_type);
                        }
                    })
                    .or_insert_with(|| ExpectedField {
                        name: f.target_name.clone(),
                        field_type: Some(f.kosha_type),
                        vector_dim: Some(dim),
                    });
            }
        }

        let mut docs = Vec::new();
        for part in &inspect.partitions {
            connector.read_partition(part, 0, &mut |_offset, res| {
                if let Ok(doc) = res {
                    docs.push(NormalizedDoc::from_kosha_document(&doc));
                }
                Ok(true)
            })?;
        }

        Ok(Self {
            kind: connector.kind(),
            uri: inspect.source_uri,
            docs,
            schema,
        })
    }

    /// Convenience builder from a file kind and URI (supports Parquet, Arrow, JSONL, CSV,
    /// and LanceDB fixture directories containing Parquet/Arrow/JSONL data).
    pub fn from_file(
        kind: FileSourceKind,
        uri: &str,
        mapping: FieldMappingConfig,
        csv_delimiter: Option<u8>,
    ) -> Result<Self, MigrateError> {
        let explicit = mapping.explicit_schema.clone();
        let connector = build_file_connector(kind, uri, mapping, csv_delimiter)?;
        Self::from_connector(connector.as_ref(), explicit.as_ref())
    }
}

impl VerifySource for FixtureVerifySource {
    fn kind(&self) -> &'static str {
        self.kind
    }

    fn uri(&self) -> &str {
        &self.uri
    }

    fn doc_count(&self) -> Result<u64, MigrateError> {
        Ok(self.docs.len() as u64)
    }

    fn expected_schema(&self) -> Result<SourceSchema, MigrateError> {
        Ok(self.schema.clone())
    }

    fn sample_documents(
        &self,
        n: usize,
        stratify_field: Option<&str>,
        seed: u64,
    ) -> Result<Vec<NormalizedDoc>, MigrateError> {
        Ok(select_sample(self.docs.clone(), n, stratify_field, seed))
    }
}

// ─── Deterministic Random / Stratified Sampler ─────────────────────────────

fn select_sample(
    mut docs: Vec<NormalizedDoc>,
    n: usize,
    stratify_field: Option<&str>,
    seed: u64,
) -> Vec<NormalizedDoc> {
    if n == 0 || docs.is_empty() {
        return Vec::new();
    }
    let mut rng = StdRng::seed_from_u64(seed);
    let Some(field) = stratify_field else {
        docs.shuffle(&mut rng);
        docs.truncate(n);
        return docs;
    };

    // Stratified round-robin sampling across distinct values of `field`.
    let mut buckets: BTreeMap<String, Vec<NormalizedDoc>> = BTreeMap::new();
    for doc in docs {
        let key = doc
            .fields
            .get(field)
            .map(value_to_filter_str)
            .unwrap_or_else(|| "__null__".to_string());
        buckets.entry(key).or_default().push(doc);
    }
    for group in buckets.values_mut() {
        group.shuffle(&mut rng);
    }
    let mut out = Vec::with_capacity(n);
    let mut keys: Vec<String> = buckets.keys().cloned().collect();
    keys.shuffle(&mut rng);
    while out.len() < n {
        let mut progressed = false;
        for k in &keys {
            if out.len() >= n {
                break;
            }
            if let Some(doc) = buckets.get_mut(k).and_then(|v| v.pop()) {
                out.push(doc);
                progressed = true;
            }
        }
        if !progressed {
            break;
        }
    }
    out
}
