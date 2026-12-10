//! Pinecone source connector (`--from pinecone`, #967).
//!
//! Supports two modes selected automatically from `uri`:
//! - **Online mode** (`http://` or `https://`): reads index stats via
//!   `POST /describe_index_stats`, partitions by Pinecone namespace, paginates
//!   vector IDs via `GET /vectors/list`, and fetches batches via
//!   `GET /vectors/fetch`.
//! - **Offline S3/Parquet mode** (local path, `file://`, `s3://`, `gs://`):
//!   reuses [`ParquetConnector`] (#962) to stream Pinecone's S3/Parquet export
//!   format, mapping `values` (dense vector), `sparse_values` (sparse vector),
//!   and JSON/struct `metadata` into Kosha fields.

use std::collections::BTreeMap;
use std::time::Duration;

use kosha_core::{Document, DocumentId, Field, FieldType};
use serde_json::{json, Value};

use crate::connector::{
    FieldMappingInfo, InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError,
    SourceConnector,
};
use crate::schema::{
    field_schema_for, infer_json_value_type, json_value_to_fields, FieldMappingConfig,
};
use crate::sources::http_util::{
    parse_dense_vector_field, parse_sparse_vector_field, SourceHttpClient,
};
use crate::sources::parquet::ParquetConnector;

const DEFAULT_VECTOR_FIELD: &str = "vector";
const DEFAULT_SPARSE_FIELD: &str = "sparse_values";
const DEFAULT_NAMESPACE_FIELD: &str = "pinecone_namespace";
const DEFAULT_LIST_PAGE_SIZE: usize = 100;
const DEFAULT_FETCH_BATCH_SIZE: usize = 100;

/// Configuration for [`PineconeConnector`].
#[derive(Debug, Clone)]
pub struct PineconeConfig {
    /// Pinecone index host URL (`https://<index>.svc.<env>.pinecone.io`) for
    /// online export, OR local/S3/GCS path for offline Parquet export.
    pub uri: String,
    pub api_key: Option<String>,
    /// Optional subset of Pinecone namespaces to export (online mode). Empty
    /// exports every namespace reported by `/describe_index_stats`.
    pub namespaces: Vec<String>,
    pub list_page_size: usize,
    pub fetch_batch_size: usize,
    pub timeout: Duration,
    pub mapping: FieldMappingConfig,
}

impl PineconeConfig {
    pub fn new(uri: impl Into<String>, mapping: FieldMappingConfig) -> Self {
        Self {
            uri: uri.into(),
            api_key: None,
            namespaces: Vec::new(),
            list_page_size: DEFAULT_LIST_PAGE_SIZE,
            fetch_batch_size: DEFAULT_FETCH_BATCH_SIZE,
            timeout: Duration::from_secs(120),
            mapping,
        }
    }
}

enum PineconeMode {
    Online(Box<PineconeOnline>),
    Parquet(Box<PineconeParquet>),
}

pub struct PineconeConnector {
    mode: PineconeMode,
}

impl PineconeConnector {
    pub fn new(cfg: PineconeConfig) -> Result<Self, MigrateError> {
        let trimmed = cfg.uri.trim();
        if trimmed.is_empty() {
            return Err(MigrateError::Config(
                "Pinecone URI (index host URL or Parquet export path) must not be empty".into(),
            ));
        }
        if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
            Ok(Self {
                mode: PineconeMode::Online(Box::new(PineconeOnline::new(cfg)?)),
            })
        } else {
            Ok(Self {
                mode: PineconeMode::Parquet(Box::new(PineconeParquet::new(cfg)?)),
            })
        }
    }
}

impl SourceConnector for PineconeConnector {
    fn kind(&self) -> &'static str {
        "pinecone"
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        match &self.mode {
            PineconeMode::Online(o) => o.inspect(),
            PineconeMode::Parquet(p) => p.inspect(),
        }
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        match &self.mode {
            PineconeMode::Online(o) => o.partitions(),
            PineconeMode::Parquet(p) => p.partitions(),
        }
    }

    fn read_partition(
        &self,
        partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        match &self.mode {
            PineconeMode::Online(o) => o.read_partition(partition, resume_after_offset, on_record),
            PineconeMode::Parquet(p) => p.read_partition(partition, resume_after_offset, on_record),
        }
    }
}

// ─── Online mode ────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
struct IndexStats {
    dimension: Option<usize>,
    metric: Option<String>,
    total_vectors: Option<u64>,
    namespaces: BTreeMap<String, u64>,
}

struct PineconeOnline {
    cfg: PineconeConfig,
    http: SourceHttpClient,
}

impl PineconeOnline {
    fn new(cfg: PineconeConfig) -> Result<Self, MigrateError> {
        let mut headers = vec![("content-type".to_string(), "application/json".to_string())];
        if let Some(key) = &cfg.api_key {
            headers.push(("Api-Key".to_string(), key.clone()));
        }
        let http = SourceHttpClient::new(&cfg.uri, headers, cfg.timeout)?;
        Ok(Self { cfg, http })
    }

    fn describe_index_stats(&self) -> Result<IndexStats, MigrateError> {
        let resp = self.http.post_json("/describe_index_stats", &json!({}))?;
        let dimension = resp
            .get("dimension")
            .and_then(Value::as_u64)
            .map(|d| d as usize);
        let metric = resp
            .get("metric")
            .and_then(Value::as_str)
            .map(str::to_string);
        let total_vectors = resp.get("totalVectorCount").and_then(Value::as_u64);

        let mut namespaces = BTreeMap::new();
        if let Some(ns_map) = resp.get("namespaces").and_then(Value::as_object) {
            for (name, info) in ns_map {
                let count = info.get("vectorCount").and_then(Value::as_u64).unwrap_or(0);
                namespaces.insert(name.clone(), count);
            }
        }
        if namespaces.is_empty() {
            namespaces.insert(String::new(), total_vectors.unwrap_or(0));
        }

        if !self.cfg.namespaces.is_empty() {
            let allowed: std::collections::BTreeSet<&str> =
                self.cfg.namespaces.iter().map(String::as_str).collect();
            namespaces.retain(|k, _| allowed.contains(k.as_str()));
        }

        Ok(IndexStats {
            dimension,
            metric,
            total_vectors,
            namespaces,
        })
    }

    fn list_ids(
        &self,
        namespace: &str,
        limit: usize,
        pagination_token: Option<&str>,
    ) -> Result<(Vec<String>, Option<String>), MigrateError> {
        let mut path = format!("/vectors/list?limit={}", limit.max(1));
        if !namespace.is_empty() {
            path.push_str(&format!("&namespace={}", urlencoding::encode(namespace)));
        }
        if let Some(tok) = pagination_token {
            path.push_str(&format!("&paginationToken={}", urlencoding::encode(tok)));
        }
        let resp = self.http.get_json(&path)?;
        let ids = resp
            .get("vectors")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.get("id").and_then(Value::as_str).map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let next = resp
            .pointer("/pagination/next")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        Ok((ids, next))
    }

    fn fetch_vectors(
        &self,
        namespace: &str,
        ids: &[String],
    ) -> Result<BTreeMap<String, Value>, MigrateError> {
        if ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let mut path = String::from("/vectors/fetch?");
        if !namespace.is_empty() {
            path.push_str(&format!("namespace={}&", urlencoding::encode(namespace)));
        }
        for (i, id) in ids.iter().enumerate() {
            if i > 0 {
                path.push('&');
            }
            path.push_str(&format!("ids={}", urlencoding::encode(id)));
        }
        let resp = self.http.get_json(&path)?;
        let mut out = BTreeMap::new();
        if let Some(map) = resp.get("vectors").and_then(Value::as_object) {
            for (k, v) in map {
                out.insert(k.clone(), v.clone());
            }
        }
        Ok(out)
    }

    fn vector_to_document(
        &self,
        namespace: &str,
        vec_obj: &Value,
    ) -> Result<Document, RecordError> {
        let id = vec_obj
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| RecordError::new(None, "Pinecone vector missing 'id'", None))?
            .to_string();

        let mut fields = Vec::new();

        if let Some(values) = vec_obj.get("values").and_then(Value::as_array) {
            if !values.is_empty() && self.cfg.mapping.should_include(DEFAULT_VECTOR_FIELD) {
                let target = self.cfg.mapping.target_name(DEFAULT_VECTOR_FIELD);
                let f = parse_dense_vector_field(target, values)
                    .map_err(|reason| RecordError::new(Some(id.clone()), reason, None))?;
                fields.push(f);
            }
        }

        if let Some(sparse) = vec_obj.get("sparseValues").filter(|v| !v.is_null()) {
            if self.cfg.mapping.should_include(DEFAULT_SPARSE_FIELD) {
                let target = self.cfg.mapping.target_name(DEFAULT_SPARSE_FIELD);
                let f = parse_sparse_vector_field(target, sparse)
                    .map_err(|reason| RecordError::new(Some(id.clone()), reason, None))?;
                fields.push(f);
            }
        }

        if !namespace.is_empty() && self.cfg.mapping.should_include(DEFAULT_NAMESPACE_FIELD) {
            let target = self.cfg.mapping.target_name(DEFAULT_NAMESPACE_FIELD);
            fields.push(Field::keyword(target, namespace));
        }

        if let Some(meta) = vec_obj.get("metadata").and_then(Value::as_object) {
            for (src_name, val) in meta {
                if val.is_null() || !self.cfg.mapping.should_include(src_name) {
                    continue;
                }
                let target_name = self.cfg.mapping.target_name(src_name);
                let target_type = self
                    .cfg
                    .mapping
                    .explicit_type(src_name, target_name)
                    .or_else(|| {
                        infer_json_value_type(val, self.cfg.mapping.min_vector_dim)
                            .map(|(ft, _)| ft)
                    })
                    .unwrap_or(FieldType::Text);
                let converted = json_value_to_fields(target_name, val, target_type)
                    .map_err(|reason| RecordError::new(Some(id.clone()), reason, None))?;
                fields.extend(converted);
            }
        }

        Ok(Document {
            id: DocumentId(id),
            fields,
        })
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let stats = self.describe_index_stats()?;
        let mut schema = self.cfg.mapping.explicit_schema.clone().unwrap_or_default();
        let mut fields_info = Vec::new();
        let mut warnings = Vec::new();

        // Dense vector field.
        if self.cfg.mapping.should_include(DEFAULT_VECTOR_FIELD) {
            let target = self
                .cfg
                .mapping
                .target_name(DEFAULT_VECTOR_FIELD)
                .to_string();
            let kosha_type = self
                .cfg
                .mapping
                .explicit_type(DEFAULT_VECTOR_FIELD, &target)
                .unwrap_or(FieldType::Vector);
            if let Some(dim) = stats.dimension {
                if kosha_type == FieldType::Vector && dim > 0 {
                    schema.vector_dims.insert(target.clone(), dim as u32);
                }
            }
            let mut note = None;
            if let Some(metric) = &stats.metric {
                if !metric.eq_ignore_ascii_case("cosine") {
                    let msg = format!(
                        "Pinecone metric {metric:?}; Kosha vector search uses cosine similarity"
                    );
                    warnings.push(msg.clone());
                    note = Some(msg);
                }
            }
            schema
                .fields
                .entry(target.clone())
                .or_insert_with(|| field_schema_for(kosha_type));
            fields_info.push(FieldMappingInfo {
                source_name: DEFAULT_VECTOR_FIELD.to_string(),
                target_name: target,
                source_type: stats
                    .dimension
                    .map(|d| format!("dense_vector({d})"))
                    .unwrap_or_else(|| "dense_vector".to_string()),
                kosha_type,
                vector_dim: stats.dimension,
                note,
            });
        }

        // Sample up to 8 vectors from the first namespace to infer metadata + sparseValues.
        let mut has_sparse = false;
        let mut meta_types: BTreeMap<String, FieldType> = BTreeMap::new();
        if let Some(first_ns) = stats.namespaces.keys().next() {
            if let Ok((sample_ids, _)) = self.list_ids(first_ns, 8, None) {
                if let Ok(fetched) = self.fetch_vectors(first_ns, &sample_ids) {
                    for v in fetched.values() {
                        if v.get("sparseValues").is_some_and(|s| !s.is_null()) {
                            has_sparse = true;
                        }
                        if let Some(meta) = v.get("metadata").and_then(Value::as_object) {
                            for (k, val) in meta {
                                if meta_types.contains_key(k) {
                                    continue;
                                }
                                if let Some((ft, _)) =
                                    infer_json_value_type(val, self.cfg.mapping.min_vector_dim)
                                {
                                    meta_types.insert(k.clone(), ft);
                                }
                            }
                        }
                    }
                }
            }
        }

        if has_sparse && self.cfg.mapping.should_include(DEFAULT_SPARSE_FIELD) {
            let target = self
                .cfg
                .mapping
                .target_name(DEFAULT_SPARSE_FIELD)
                .to_string();
            let kosha_type = self
                .cfg
                .mapping
                .explicit_type(DEFAULT_SPARSE_FIELD, &target)
                .unwrap_or(FieldType::SparseVector);
            schema
                .fields
                .entry(target.clone())
                .or_insert_with(|| field_schema_for(kosha_type));
            fields_info.push(FieldMappingInfo {
                source_name: DEFAULT_SPARSE_FIELD.to_string(),
                target_name: target,
                source_type: "sparse_values".to_string(),
                kosha_type,
                vector_dim: None,
                note: None,
            });
        }

        if stats.namespaces.keys().any(|ns| !ns.is_empty())
            && self.cfg.mapping.should_include(DEFAULT_NAMESPACE_FIELD)
        {
            let target = self
                .cfg
                .mapping
                .target_name(DEFAULT_NAMESPACE_FIELD)
                .to_string();
            schema
                .fields
                .entry(target.clone())
                .or_insert_with(|| field_schema_for(FieldType::Keyword));
            fields_info.push(FieldMappingInfo {
                source_name: DEFAULT_NAMESPACE_FIELD.to_string(),
                target_name: target,
                source_type: "namespace".to_string(),
                kosha_type: FieldType::Keyword,
                vector_dim: None,
                note: None,
            });
        }

        for (src_name, inferred_ft) in meta_types {
            if !self.cfg.mapping.should_include(&src_name) {
                continue;
            }
            let target = self.cfg.mapping.target_name(&src_name).to_string();
            let kosha_type = self
                .cfg
                .mapping
                .explicit_type(&src_name, &target)
                .unwrap_or(inferred_ft);
            schema
                .fields
                .entry(target.clone())
                .or_insert_with(|| field_schema_for(kosha_type));
            fields_info.push(FieldMappingInfo {
                source_name: src_name,
                target_name: target,
                source_type: "metadata".to_string(),
                kosha_type,
                vector_dim: None,
                note: None,
            });
        }

        let partitions = self.partitions_from_stats(&stats);
        let est_rows = stats
            .total_vectors
            .or_else(|| Some(stats.namespaces.values().sum()));

        Ok(InspectReport {
            source_kind: "pinecone".to_string(),
            source_uri: self.http.base_url().to_string(),
            partitions,
            estimated_rows: est_rows,
            estimated_bytes: None,
            fields: fields_info,
            schema,
            synonym_sets: BTreeMap::new(),
            warnings,
        })
    }

    fn partitions_from_stats(&self, stats: &IndexStats) -> Vec<Partition> {
        stats
            .namespaces
            .iter()
            .map(|(ns, count)| Partition {
                id: if ns.is_empty() {
                    "pinecone:__default__".to_string()
                } else {
                    format!("pinecone:{ns}")
                },
                uri: ns.clone(),
                sub_index: None,
                estimated_rows: Some(*count),
                estimated_bytes: None,
            })
            .collect()
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        let stats = self.describe_index_stats()?;
        Ok(self.partitions_from_stats(&stats))
    }

    fn read_partition(
        &self,
        partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        let ns = &partition.uri;
        let list_limit = self.cfg.list_page_size.max(1);
        let fetch_batch = self.cfg.fetch_batch_size.max(1);
        let mut token: Option<String> = None;
        let mut seen: u64 = 0;
        let mut summary = PartitionReadSummary::default();

        loop {
            let (ids, next_token) = self.list_ids(ns, list_limit, token.as_deref())?;
            if ids.is_empty() {
                break;
            }

            // Collect `(offset, id)` pairs strictly past `resume_after_offset`.
            let mut to_fetch: Vec<(u64, String)> = Vec::new();
            for id in ids {
                seen += 1;
                if seen > resume_after_offset {
                    to_fetch.push((seen, id));
                }
            }

            for chunk in to_fetch.chunks(fetch_batch) {
                let batch_ids: Vec<String> = chunk.iter().map(|(_, id)| id.clone()).collect();
                let fetched = self.fetch_vectors(ns, &batch_ids)?;
                for (offset, id) in chunk {
                    let rec = match fetched.get(id) {
                        Some(vec_obj) => self.vector_to_document(ns, vec_obj),
                        None => Err(RecordError::new(
                            Some(id.clone()),
                            format!("Pinecone /vectors/fetch did not return listed ID {id:?}"),
                            None,
                        )),
                    };
                    match &rec {
                        Ok(_) => summary.rows_read += 1,
                        Err(_) => summary.rows_failed += 1,
                    }
                    summary.last_offset = *offset;
                    if !on_record(*offset, rec)? {
                        return Ok(summary);
                    }
                }
            }

            match next_token {
                Some(t) => token = Some(t),
                None => break,
            }
        }

        Ok(summary)
    }
}

// ─── Offline S3/Parquet mode (reusing ParquetConnector) ─────────────────────

struct PineconeParquet {
    parquet: ParquetConnector,
    mapping: FieldMappingConfig,
}

impl PineconeParquet {
    fn new(cfg: PineconeConfig) -> Result<Self, MigrateError> {
        let parquet = ParquetConnector::new(&cfg.uri, cfg.mapping.clone())?;
        Ok(Self {
            parquet,
            mapping: cfg.mapping,
        })
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let mut report = self.parquet.inspect()?;
        report.source_kind = "pinecone".to_string();

        // Upgrade `sparse_values` column from Keyword (Arrow Struct/Utf8) to
        // Kosha SparseVector.
        let sparse_target = self.mapping.target_name(DEFAULT_SPARSE_FIELD).to_string();
        for f in &mut report.fields {
            if f.source_name == DEFAULT_SPARSE_FIELD || f.target_name == sparse_target {
                f.kosha_type = FieldType::SparseVector;
                f.note = Some("Pinecone Parquet sparse_values mapped to SparseVector".into());
                report.schema.fields.insert(
                    f.target_name.clone(),
                    field_schema_for(FieldType::SparseVector),
                );
            }
        }

        // If a `metadata` column exists, sample up to 8 rows to discover
        // flattened metadata keys for the Kosha schema.
        let has_metadata_col = report.fields.iter().any(|f| f.source_name == "metadata");
        if has_metadata_col {
            let mut discovered: BTreeMap<String, FieldType> = BTreeMap::new();
            if let Some(first_part) = report.partitions.first() {
                let mut count = 0usize;
                let _ = self.parquet.read_partition(first_part, 0, &mut |_, res| {
                    if let Ok(doc) = res {
                        for field in &doc.fields {
                            if field.name == "metadata" {
                                if let Ok(Value::Object(map)) =
                                    serde_json::from_str::<Value>(&field.value)
                                {
                                    for (k, v) in map {
                                        if discovered.contains_key(&k) {
                                            continue;
                                        }
                                        if let Some((ft, _)) =
                                            infer_json_value_type(&v, self.mapping.min_vector_dim)
                                        {
                                            discovered.insert(k, ft);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    count += 1;
                    Ok(count < 8)
                });
            }

            if !discovered.is_empty() {
                report.fields.retain(|f| f.source_name != "metadata");
                report.schema.fields.remove("metadata");
                for (k, inferred_ft) in discovered {
                    if !self.mapping.should_include(&k) {
                        continue;
                    }
                    let target = self.mapping.target_name(&k).to_string();
                    let kosha_type = self
                        .mapping
                        .explicit_type(&k, &target)
                        .unwrap_or(inferred_ft);
                    report
                        .schema
                        .fields
                        .entry(target.clone())
                        .or_insert_with(|| field_schema_for(kosha_type));
                    report.fields.push(FieldMappingInfo {
                        source_name: format!("metadata.{k}"),
                        target_name: target,
                        source_type: "pinecone_metadata".to_string(),
                        kosha_type,
                        vector_dim: None,
                        note: None,
                    });
                }
            }
        }

        Ok(report)
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        self.parquet.partitions()
    }

    fn read_partition(
        &self,
        partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        let sparse_target = self.mapping.target_name(DEFAULT_SPARSE_FIELD).to_string();
        let mapping = &self.mapping;

        self.parquet
            .read_partition(partition, resume_after_offset, &mut |offset, res| {
                let transformed = match res {
                    Ok(doc) => transform_pinecone_parquet_doc(doc, &sparse_target, mapping),
                    Err(e) => Err(e),
                };
                on_record(offset, transformed)
            })
    }
}

fn transform_pinecone_parquet_doc(
    doc: Document,
    sparse_target: &str,
    mapping: &FieldMappingConfig,
) -> Result<Document, RecordError> {
    let mut new_fields = Vec::with_capacity(doc.fields.len());
    for field in doc.fields {
        if field.name == sparse_target || field.name == DEFAULT_SPARSE_FIELD {
            let val: Value = serde_json::from_str(&field.value).map_err(|e| {
                RecordError::new(
                    Some(doc.id.0.clone()),
                    format!("invalid sparse_values JSON: {e}"),
                    None,
                )
            })?;
            let sparse = parse_sparse_vector_field(&field.name, &val)
                .map_err(|reason| RecordError::new(Some(doc.id.0.clone()), reason, None))?;
            new_fields.push(sparse);
        } else if field.name == "metadata" {
            if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&field.value) {
                for (k, v) in map {
                    if v.is_null() || !mapping.should_include(&k) {
                        continue;
                    }
                    let target = mapping.target_name(&k);
                    let target_type = mapping
                        .explicit_type(&k, target)
                        .or_else(|| {
                            infer_json_value_type(&v, mapping.min_vector_dim).map(|(ft, _)| ft)
                        })
                        .unwrap_or(FieldType::Text);
                    let converted = json_value_to_fields(target, &v, target_type)
                        .map_err(|reason| RecordError::new(Some(doc.id.0.clone()), reason, None))?;
                    new_fields.extend(converted);
                }
            } else {
                new_fields.push(field);
            }
        } else {
            new_fields.push(field);
        }
    }
    Ok(Document {
        id: doc.id,
        fields: new_fields,
    })
}
