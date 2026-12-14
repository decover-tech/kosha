//! Qdrant source connector (`--from qdrant`, #967).
//!
//! Reads collection config (unnamed/named dense vectors, sparse vectors, and
//! payload schema) via `GET /collections/{collection}` and streams points via
//! `POST /collections/{collection}/points/scroll` with checkpointed pagination.

use std::collections::{BTreeMap, BTreeSet};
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
    json_id_to_string, parse_dense_vector_field, parse_sparse_vector_field, SourceHttpClient,
};

const DEFAULT_VECTOR_FIELD: &str = "vector";
const DEFAULT_PAGE_SIZE: usize = 250;

/// Configuration for [`QdrantConnector`].
#[derive(Debug, Clone)]
pub struct QdrantConfig {
    pub url: String,
    pub collection: String,
    pub api_key: Option<String>,
    pub page_size: usize,
    pub timeout: Duration,
    /// Optional starting Qdrant point-ID offset for scroll pagination.
    pub start_offset: Option<Value>,
    pub mapping: FieldMappingConfig,
}

impl QdrantConfig {
    pub fn new(
        url: impl Into<String>,
        collection: impl Into<String>,
        mapping: FieldMappingConfig,
    ) -> Self {
        Self {
            url: url.into(),
            collection: collection.into(),
            api_key: None,
            page_size: DEFAULT_PAGE_SIZE,
            timeout: Duration::from_secs(120),
            start_offset: None,
            mapping,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct QdrantCollectionMeta {
    points_count: Option<u64>,
    /// Dense vector configs: `field_name -> (dim, distance)`.
    dense_vectors: BTreeMap<String, (usize, Option<String>)>,
    /// Sparse vector field names.
    sparse_vectors: BTreeSet<String>,
    /// Payload schema field name -> `(source_type, kosha_type)`.
    payload_types: BTreeMap<String, (String, FieldType)>,
}

pub struct QdrantConnector {
    cfg: QdrantConfig,
    http: SourceHttpClient,
}

impl QdrantConnector {
    pub fn new(cfg: QdrantConfig) -> Result<Self, MigrateError> {
        if cfg.url.trim().is_empty() {
            return Err(MigrateError::Config("Qdrant URL must not be empty".into()));
        }
        if cfg.collection.trim().is_empty() {
            return Err(MigrateError::Config(
                "Qdrant collection name is required (pass --source-collection)".into(),
            ));
        }
        let mut headers = vec![("content-type".to_string(), "application/json".to_string())];
        if let Some(key) = &cfg.api_key {
            headers.push(("api-key".to_string(), key.clone()));
        }
        let http = SourceHttpClient::new(&cfg.url, headers, cfg.timeout)?;
        Ok(Self { cfg, http })
    }

    fn collection_path(&self) -> String {
        format!("/collections/{}", urlencoding::encode(&self.cfg.collection))
    }

    fn fetch_collection_meta(&self) -> Result<QdrantCollectionMeta, MigrateError> {
        let resp = self.http.get_json(&self.collection_path())?;
        let result = resp.get("result").unwrap_or(&resp);
        let mut meta = QdrantCollectionMeta {
            points_count: result
                .get("points_count")
                .or_else(|| result.get("vectors_count"))
                .and_then(Value::as_u64),
            ..Default::default()
        };

        let params = result.pointer("/config/params").unwrap_or(&Value::Null);

        // Dense vectors: either single unnamed `{"size": N, "distance": "..."}`
        // or named map `{"text": {"size": N, "distance": "..."}, ...}`.
        if let Some(vectors) = params.get("vectors").and_then(Value::as_object) {
            if let Some(size) = vectors.get("size").and_then(Value::as_u64) {
                let dist = vectors
                    .get("distance")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                meta.dense_vectors
                    .insert(DEFAULT_VECTOR_FIELD.to_string(), (size as usize, dist));
            } else {
                for (name, vcfg) in vectors {
                    if let Some(size) = vcfg.get("size").and_then(Value::as_u64) {
                        let dist = vcfg
                            .get("distance")
                            .and_then(Value::as_str)
                            .map(str::to_string);
                        meta.dense_vectors
                            .insert(name.clone(), (size as usize, dist));
                    }
                }
            }
        }

        // Sparse vectors: `{"bm25": {}, ...}`.
        if let Some(sparse) = params.get("sparse_vectors").and_then(Value::as_object) {
            for name in sparse.keys() {
                meta.sparse_vectors.insert(name.clone());
            }
        }

        // Indexed payload schema: `{"category": {"data_type": "keyword", ...}}`.
        if let Some(ps) = result.get("payload_schema").and_then(Value::as_object) {
            for (name, spec) in ps {
                let raw_type = spec
                    .get("data_type")
                    .and_then(Value::as_str)
                    .unwrap_or("keyword");
                meta.payload_types.insert(
                    name.clone(),
                    (raw_type.to_string(), qdrant_payload_type_to_kosha(raw_type)),
                );
            }
        }

        Ok(meta)
    }

    fn scroll_page(
        &self,
        offset: Option<&Value>,
        limit: usize,
        with_payload: bool,
        with_vector: bool,
    ) -> Result<(Vec<Value>, Option<Value>), MigrateError> {
        let mut body = json!({
            "limit": limit.max(1),
            "with_payload": with_payload,
            "with_vector": with_vector,
        });
        if let Some(off) = offset {
            body["offset"] = off.clone();
        }
        let path = format!("{}/points/scroll", self.collection_path());
        let resp = self.http.post_json(&path, &body)?;
        let result = resp.get("result").unwrap_or(&resp);
        let points = result
            .get("points")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let next = result
            .get("next_page_offset")
            .filter(|v| !v.is_null())
            .cloned();
        Ok((points, next))
    }

    fn point_to_document(
        &self,
        point: &Value,
        meta: &QdrantCollectionMeta,
    ) -> Result<Document, RecordError> {
        let id = point
            .get("id")
            .and_then(json_id_to_string)
            .ok_or_else(|| RecordError::new(None, "Qdrant point missing 'id'", None))?;

        let mut fields: Vec<Field> = Vec::new();

        // Map dense and sparse vectors.
        if let Some(vec_val) = point.get("vector") {
            match vec_val {
                Value::Array(arr) => {
                    if self.cfg.mapping.should_include(DEFAULT_VECTOR_FIELD) {
                        let target = self.cfg.mapping.target_name(DEFAULT_VECTOR_FIELD);
                        let f = parse_dense_vector_field(target, arr)
                            .map_err(|reason| RecordError::new(Some(id.clone()), reason, None))?;
                        fields.push(f);
                    }
                }
                Value::Object(map) => {
                    for (name, val) in map {
                        if !self.cfg.mapping.should_include(name) {
                            continue;
                        }
                        let target = self.cfg.mapping.target_name(name);
                        match val {
                            Value::Array(arr) => {
                                let f =
                                    parse_dense_vector_field(target, arr).map_err(|reason| {
                                        RecordError::new(Some(id.clone()), reason, None)
                                    })?;
                                fields.push(f);
                            }
                            Value::Object(obj)
                                if obj.contains_key("indices") && obj.contains_key("values") =>
                            {
                                let f =
                                    parse_sparse_vector_field(target, val).map_err(|reason| {
                                        RecordError::new(Some(id.clone()), reason, None)
                                    })?;
                                fields.push(f);
                            }
                            Value::Null => {}
                            other => {
                                return Err(RecordError::new(
                                    Some(id.clone()),
                                    format!(
                                        "unsupported Qdrant vector value for {name:?}: {other}"
                                    ),
                                    None,
                                ));
                            }
                        }
                    }
                }
                Value::Null => {}
                other => {
                    return Err(RecordError::new(
                        Some(id.clone()),
                        format!("unexpected Qdrant 'vector' shape: {other}"),
                        None,
                    ));
                }
            }
        }

        // Map payload fields.
        if let Some(payload) = point.get("payload").and_then(Value::as_object) {
            for (src_name, val) in payload {
                if val.is_null() || !self.cfg.mapping.should_include(src_name) {
                    continue;
                }
                let target_name = self.cfg.mapping.target_name(src_name);
                let target_type = self
                    .cfg
                    .mapping
                    .explicit_type(src_name, target_name)
                    .or_else(|| meta.payload_types.get(src_name).map(|(_, ft)| *ft))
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
}

impl SourceConnector for QdrantConnector {
    fn kind(&self) -> &'static str {
        "qdrant"
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let mut meta = self.fetch_collection_meta()?;
        let mut schema = self.cfg.mapping.explicit_schema.clone().unwrap_or_default();
        let mut fields_info = Vec::new();
        let mut warnings = Vec::new();

        // Sample up to 16 points to discover unindexed payload keys.
        if let Ok((sample_points, _)) =
            self.scroll_page(self.cfg.start_offset.as_ref(), 16, true, false)
        {
            for pt in &sample_points {
                if let Some(payload) = pt.get("payload").and_then(Value::as_object) {
                    for (k, v) in payload {
                        if meta.payload_types.contains_key(k) {
                            continue;
                        }
                        if let Some((ft, _)) =
                            infer_json_value_type(v, self.cfg.mapping.min_vector_dim)
                        {
                            meta.payload_types
                                .insert(k.clone(), ("inferred".to_string(), ft));
                        }
                    }
                }
            }
        }

        for (src_name, (dim, dist)) in &meta.dense_vectors {
            if !self.cfg.mapping.should_include(src_name) {
                continue;
            }
            let target_name = self.cfg.mapping.target_name(src_name).to_string();
            let kosha_type = self
                .cfg
                .mapping
                .explicit_type(src_name, &target_name)
                .unwrap_or(FieldType::Vector);
            let mut note = None;
            if let Some(d) = dist {
                if !d.eq_ignore_ascii_case("cosine") {
                    let msg = format!(
                        "Qdrant distance metric {d:?} on {src_name:?}; Kosha vector search uses cosine similarity"
                    );
                    warnings.push(msg.clone());
                    note = Some(msg);
                }
            }
            if kosha_type == FieldType::Vector && *dim > 0 {
                schema.vector_dims.insert(target_name.clone(), *dim as u32);
            }
            schema
                .fields
                .entry(target_name.clone())
                .or_insert_with(|| field_schema_for(kosha_type));
            fields_info.push(FieldMappingInfo {
                source_name: src_name.clone(),
                target_name,
                source_type: format!("dense_vector({dim})"),
                kosha_type,
                vector_dim: Some(*dim),
                note,
            });
        }

        for src_name in &meta.sparse_vectors {
            if !self.cfg.mapping.should_include(src_name) {
                continue;
            }
            let target_name = self.cfg.mapping.target_name(src_name).to_string();
            let kosha_type = self
                .cfg
                .mapping
                .explicit_type(src_name, &target_name)
                .unwrap_or(FieldType::SparseVector);
            schema
                .fields
                .entry(target_name.clone())
                .or_insert_with(|| field_schema_for(kosha_type));
            fields_info.push(FieldMappingInfo {
                source_name: src_name.clone(),
                target_name,
                source_type: "sparse_vector".to_string(),
                kosha_type,
                vector_dim: None,
                note: None,
            });
        }

        for (src_name, (src_type, inferred_ft)) in &meta.payload_types {
            if !self.cfg.mapping.should_include(src_name) {
                continue;
            }
            let target_name = self.cfg.mapping.target_name(src_name).to_string();
            let kosha_type = self
                .cfg
                .mapping
                .explicit_type(src_name, &target_name)
                .unwrap_or(*inferred_ft);
            schema
                .fields
                .entry(target_name.clone())
                .or_insert_with(|| field_schema_for(kosha_type));
            fields_info.push(FieldMappingInfo {
                source_name: src_name.clone(),
                target_name,
                source_type: src_type.clone(),
                kosha_type,
                vector_dim: None,
                note: None,
            });
        }

        let partitions = vec![Partition {
            id: format!("qdrant:{}", self.cfg.collection),
            uri: format!("{}{}", self.http.base_url(), self.collection_path()),
            sub_index: None,
            estimated_rows: meta.points_count,
            estimated_bytes: None,
        }];

        Ok(InspectReport {
            source_kind: self.kind().to_string(),
            source_uri: format!("{}{}", self.http.base_url(), self.collection_path()),
            partitions,
            estimated_rows: meta.points_count,
            estimated_bytes: None,
            fields: fields_info,
            schema,
            synonym_sets: BTreeMap::new(),
            warnings,
        })
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        let meta = self.fetch_collection_meta()?;
        Ok(vec![Partition {
            id: format!("qdrant:{}", self.cfg.collection),
            uri: format!("{}{}", self.http.base_url(), self.collection_path()),
            sub_index: None,
            estimated_rows: meta.points_count,
            estimated_bytes: None,
        }])
    }

    fn read_partition(
        &self,
        _partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        let meta = self.fetch_collection_meta()?;
        let page_size = self.cfg.page_size.max(1);
        let mut cursor = self.cfg.start_offset.clone();
        let mut seen: u64 = 0;
        let mut summary = PartitionReadSummary::default();

        loop {
            // Fast-forward pages strictly below `resume_after_offset` without
            // transferring vectors or payloads.
            let remaining_to_skip = resume_after_offset.saturating_sub(seen);
            let fast_forward = remaining_to_skip >= page_size as u64;
            let limit = if fast_forward {
                (remaining_to_skip as usize).min(page_size)
            } else {
                page_size
            };

            let (points, next_offset) =
                self.scroll_page(cursor.as_ref(), limit, !fast_forward, !fast_forward)?;
            if points.is_empty() {
                break;
            }

            for pt in &points {
                seen += 1;
                if seen <= resume_after_offset {
                    continue;
                }
                let rec = self.point_to_document(pt, &meta);
                match &rec {
                    Ok(_) => summary.rows_read += 1,
                    Err(_) => summary.rows_failed += 1,
                }
                summary.last_offset = seen;
                if !on_record(seen, rec)? {
                    return Ok(summary);
                }
            }

            match next_offset {
                Some(next) => cursor = Some(next),
                None => break,
            }
        }

        Ok(summary)
    }
}

fn qdrant_payload_type_to_kosha(raw: &str) -> FieldType {
    match raw.trim().to_ascii_lowercase().as_str() {
        "keyword" => FieldType::Keyword,
        "integer" => FieldType::Integer,
        "float" => FieldType::Float,
        "geo" => FieldType::GeoPoint,
        "text" => FieldType::Text,
        "bool" | "boolean" => FieldType::Boolean,
        "datetime" => FieldType::Date,
        "uuid" => FieldType::Uuid,
        _ => FieldType::Keyword,
    }
}
