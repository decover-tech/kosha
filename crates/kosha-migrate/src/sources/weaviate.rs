//! Weaviate source connector (`--from weaviate`, #967).
//!
//! Reads class schema via `GET /v1/schema/{class_name}` and streams objects
//! plus dense/named vectors via cursor-based pagination
//! (`GET /v1/objects?class=...&limit=...&include=vector&after=<id>`).

use std::collections::BTreeMap;
use std::time::Duration;

use kosha_core::{Document, DocumentId, Field, FieldType};
use serde_json::Value;

use crate::connector::{
    FieldMappingInfo, InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError,
    SourceConnector,
};
use crate::schema::{
    field_schema_for, infer_json_value_type, json_value_to_fields, FieldMappingConfig,
};
use crate::sources::http_util::{parse_dense_vector_field, SourceHttpClient};

const DEFAULT_VECTOR_FIELD: &str = "vector";
const DEFAULT_PAGE_SIZE: usize = 250;

/// Configuration for [`WeaviateConnector`].
#[derive(Debug, Clone)]
pub struct WeaviateConfig {
    pub url: String,
    pub class_name: String,
    pub api_key: Option<String>,
    /// Optional Weaviate multi-tenancy tenant name.
    pub tenant: Option<String>,
    pub page_size: usize,
    pub timeout: Duration,
    pub mapping: FieldMappingConfig,
}

impl WeaviateConfig {
    pub fn new(
        url: impl Into<String>,
        class_name: impl Into<String>,
        mapping: FieldMappingConfig,
    ) -> Self {
        Self {
            url: url.into(),
            class_name: class_name.into(),
            api_key: None,
            tenant: None,
            page_size: DEFAULT_PAGE_SIZE,
            timeout: Duration::from_secs(120),
            mapping,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct WeaviateClassMeta {
    /// Property name -> `(source_type, kosha_type, optional_note)`.
    properties: BTreeMap<String, (String, FieldType, Option<String>)>,
    /// Distance metric from `vectorIndexConfig.distance` (if present).
    distance: Option<String>,
    /// Named vector configs from `vectorConfig` (Weaviate v1.24+): `name -> distance`.
    named_vectors: BTreeMap<String, Option<String>>,
}

pub struct WeaviateConnector {
    cfg: WeaviateConfig,
    http: SourceHttpClient,
}

impl WeaviateConnector {
    pub fn new(cfg: WeaviateConfig) -> Result<Self, MigrateError> {
        if cfg.url.trim().is_empty() {
            return Err(MigrateError::Config(
                "Weaviate URL must not be empty".into(),
            ));
        }
        if cfg.class_name.trim().is_empty() {
            return Err(MigrateError::Config(
                "Weaviate class name is required (pass --source-collection)".into(),
            ));
        }
        let mut headers = vec![("content-type".to_string(), "application/json".to_string())];
        if let Some(key) = &cfg.api_key {
            headers.push(("Authorization".to_string(), format!("Bearer {key}")));
        }
        let http = SourceHttpClient::new(&cfg.url, headers, cfg.timeout)?;
        Ok(Self { cfg, http })
    }

    fn fetch_class_meta(&self) -> Result<WeaviateClassMeta, MigrateError> {
        let path = format!("/v1/schema/{}", urlencoding::encode(&self.cfg.class_name));
        let resp = self.http.get_json(&path)?;
        let mut meta = WeaviateClassMeta {
            distance: resp
                .pointer("/vectorIndexConfig/distance")
                .and_then(Value::as_str)
                .map(str::to_string),
            ..Default::default()
        };

        if let Some(props) = resp.get("properties").and_then(Value::as_array) {
            for prop in props {
                let Some(name) = prop.get("name").and_then(Value::as_str) else {
                    continue;
                };
                let raw_dt = prop
                    .get("dataType")
                    .and_then(Value::as_array)
                    .and_then(|a| a.first())
                    .and_then(Value::as_str)
                    .unwrap_or("text");
                let tokenization = prop.get("tokenization").and_then(Value::as_str);
                let (ft, note) = weaviate_type_to_kosha(raw_dt, tokenization);
                meta.properties
                    .insert(name.to_string(), (raw_dt.to_string(), ft, note));
            }
        }

        if let Some(vc) = resp.get("vectorConfig").and_then(Value::as_object) {
            for (name, cfg_val) in vc {
                let dist = cfg_val
                    .pointer("/vectorIndexConfig/distance")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                meta.named_vectors.insert(name.clone(), dist);
            }
        }

        Ok(meta)
    }

    fn fetch_objects_page(
        &self,
        limit: usize,
        after: Option<&str>,
        include_vector: bool,
    ) -> Result<Vec<Value>, MigrateError> {
        let mut path = format!(
            "/v1/objects?class={}&limit={}",
            urlencoding::encode(&self.cfg.class_name),
            limit.max(1)
        );
        if include_vector {
            path.push_str("&include=vector");
        }
        if let Some(cursor) = after {
            path.push_str(&format!("&after={}", urlencoding::encode(cursor)));
        }
        if let Some(tenant) = &self.cfg.tenant {
            path.push_str(&format!("&tenant={}", urlencoding::encode(tenant)));
        }
        let resp = self.http.get_json(&path)?;
        Ok(resp
            .get("objects")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    fn partition_id(&self) -> String {
        match &self.cfg.tenant {
            Some(t) => format!("weaviate:{}:{t}", self.cfg.class_name),
            None => format!("weaviate:{}", self.cfg.class_name),
        }
    }

    fn object_to_document(
        &self,
        obj: &Value,
        meta: &WeaviateClassMeta,
    ) -> Result<Document, RecordError> {
        let id = obj
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| RecordError::new(None, "Weaviate object missing 'id'", None))?
            .to_string();

        let mut fields = Vec::new();

        // Single unnamed vector.
        if let Some(vec_arr) = obj.get("vector").and_then(Value::as_array) {
            if !vec_arr.is_empty() && self.cfg.mapping.should_include(DEFAULT_VECTOR_FIELD) {
                let target = self.cfg.mapping.target_name(DEFAULT_VECTOR_FIELD);
                let f = parse_dense_vector_field(target, vec_arr)
                    .map_err(|reason| RecordError::new(Some(id.clone()), reason, None))?;
                fields.push(f);
            }
        }

        // Named vectors (`vectors: {"title": [...], ...}`).
        if let Some(vecs) = obj.get("vectors").and_then(Value::as_object) {
            for (name, val) in vecs {
                if !self.cfg.mapping.should_include(name) {
                    continue;
                }
                if let Some(arr) = val.as_array() {
                    if !arr.is_empty() {
                        let target = self.cfg.mapping.target_name(name);
                        let f = parse_dense_vector_field(target, arr)
                            .map_err(|reason| RecordError::new(Some(id.clone()), reason, None))?;
                        fields.push(f);
                    }
                }
            }
        }

        // Properties.
        if let Some(props) = obj.get("properties").and_then(Value::as_object) {
            for (src_name, val) in props {
                if val.is_null() || !self.cfg.mapping.should_include(src_name) {
                    continue;
                }
                let target_name = self.cfg.mapping.target_name(src_name);
                let target_type = self
                    .cfg
                    .mapping
                    .explicit_type(src_name, target_name)
                    .or_else(|| meta.properties.get(src_name).map(|(_, ft, _)| *ft))
                    .or_else(|| {
                        infer_json_value_type(val, self.cfg.mapping.min_vector_dim)
                            .map(|(ft, _)| ft)
                    })
                    .unwrap_or(FieldType::Text);

                if target_type == FieldType::GeoPoint {
                    if let Some((lat, lon)) = parse_weaviate_geo(val) {
                        fields.push(Field::geo_point(target_name, lat, lon));
                        continue;
                    }
                }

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

impl SourceConnector for WeaviateConnector {
    fn kind(&self) -> &'static str {
        "weaviate"
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let meta = self.fetch_class_meta()?;
        let mut schema = self.cfg.mapping.explicit_schema.clone().unwrap_or_default();
        let mut fields_info = Vec::new();
        let mut warnings = Vec::new();

        // Sample 1 object with vector to discover vector dimensions.
        let mut discovered_vec_dims: BTreeMap<String, usize> = BTreeMap::new();
        if let Ok(sample) = self.fetch_objects_page(1, None, true) {
            if let Some(first) = sample.first() {
                if let Some(arr) = first.get("vector").and_then(Value::as_array) {
                    if !arr.is_empty() {
                        discovered_vec_dims.insert(DEFAULT_VECTOR_FIELD.to_string(), arr.len());
                    }
                }
                if let Some(vecs) = first.get("vectors").and_then(Value::as_object) {
                    for (name, val) in vecs {
                        if let Some(arr) = val.as_array() {
                            if !arr.is_empty() {
                                discovered_vec_dims.insert(name.clone(), arr.len());
                            }
                        }
                    }
                }
            }
        }

        // Named vectors from schema or sample.
        if !meta.named_vectors.is_empty() {
            for (name, dist) in &meta.named_vectors {
                if !self.cfg.mapping.should_include(name) {
                    continue;
                }
                let target = self.cfg.mapping.target_name(name).to_string();
                let dim = discovered_vec_dims.get(name).copied();
                let mut note = None;
                if let Some(d) = dist {
                    if !d.eq_ignore_ascii_case("cosine") {
                        let msg = format!(
                            "Weaviate distance metric {d:?} on {name:?}; Kosha vector search uses cosine similarity"
                        );
                        warnings.push(msg.clone());
                        note = Some(msg);
                    }
                }
                if let Some(d) = dim {
                    schema.vector_dims.insert(target.clone(), d as u32);
                }
                schema
                    .fields
                    .entry(target.clone())
                    .or_insert_with(|| field_schema_for(FieldType::Vector));
                fields_info.push(FieldMappingInfo {
                    source_name: name.clone(),
                    target_name: target,
                    source_type: dim
                        .map(|d| format!("vector({d})"))
                        .unwrap_or_else(|| "vector".to_string()),
                    kosha_type: FieldType::Vector,
                    vector_dim: dim,
                    note,
                });
            }
        } else if (discovered_vec_dims.contains_key(DEFAULT_VECTOR_FIELD)
            || meta.distance.is_some())
            && self.cfg.mapping.should_include(DEFAULT_VECTOR_FIELD)
        {
            let target = self
                .cfg
                .mapping
                .target_name(DEFAULT_VECTOR_FIELD)
                .to_string();
            let dim = discovered_vec_dims.get(DEFAULT_VECTOR_FIELD).copied();
            let mut note = None;
            if let Some(d) = &meta.distance {
                if !d.eq_ignore_ascii_case("cosine") {
                    let msg = format!(
                        "Weaviate distance metric {d:?}; Kosha vector search uses cosine similarity"
                    );
                    warnings.push(msg.clone());
                    note = Some(msg);
                }
            }
            if let Some(d) = dim {
                schema.vector_dims.insert(target.clone(), d as u32);
            }
            schema
                .fields
                .entry(target.clone())
                .or_insert_with(|| field_schema_for(FieldType::Vector));
            fields_info.push(FieldMappingInfo {
                source_name: DEFAULT_VECTOR_FIELD.to_string(),
                target_name: target,
                source_type: dim
                    .map(|d| format!("vector({d})"))
                    .unwrap_or_else(|| "vector".to_string()),
                kosha_type: FieldType::Vector,
                vector_dim: dim,
                note,
            });
        }

        for (src_name, (src_type, inferred_ft, note)) in &meta.properties {
            if !self.cfg.mapping.should_include(src_name) {
                continue;
            }
            let target = self.cfg.mapping.target_name(src_name).to_string();
            let kosha_type = self
                .cfg
                .mapping
                .explicit_type(src_name, &target)
                .unwrap_or(*inferred_ft);
            if let Some(n) = note {
                warnings.push(format!("property {src_name:?}: {n}"));
            }
            schema
                .fields
                .entry(target.clone())
                .or_insert_with(|| field_schema_for(kosha_type));
            fields_info.push(FieldMappingInfo {
                source_name: src_name.clone(),
                target_name: target,
                source_type: src_type.clone(),
                kosha_type,
                vector_dim: None,
                note: note.clone(),
            });
        }

        let partitions = self.partitions()?;
        Ok(InspectReport {
            source_kind: self.kind().to_string(),
            source_uri: format!(
                "{}/v1/schema/{}",
                self.http.base_url(),
                urlencoding::encode(&self.cfg.class_name)
            ),
            partitions,
            estimated_rows: None,
            estimated_bytes: None,
            fields: fields_info,
            schema,
            synonym_sets: BTreeMap::new(),
            warnings,
        })
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        Ok(vec![Partition {
            id: self.partition_id(),
            uri: format!(
                "{}/v1/objects?class={}",
                self.http.base_url(),
                urlencoding::encode(&self.cfg.class_name)
            ),
            sub_index: None,
            estimated_rows: None,
            estimated_bytes: None,
        }])
    }

    fn read_partition(
        &self,
        _partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        let meta = self.fetch_class_meta()?;
        let page_size = self.cfg.page_size.max(1);
        let mut after: Option<String> = None;
        let mut seen: u64 = 0;
        let mut summary = PartitionReadSummary::default();

        loop {
            let remaining_to_skip = resume_after_offset.saturating_sub(seen);
            let fast_forward = remaining_to_skip >= page_size as u64;
            let limit = if fast_forward {
                (remaining_to_skip as usize).min(page_size)
            } else {
                page_size
            };

            let objects = self.fetch_objects_page(limit, after.as_deref(), !fast_forward)?;
            if objects.is_empty() {
                break;
            }

            let last_id = objects
                .last()
                .and_then(|o| o.get("id"))
                .and_then(Value::as_str)
                .map(str::to_string);

            for obj in &objects {
                seen += 1;
                if seen <= resume_after_offset {
                    continue;
                }
                let rec = self.object_to_document(obj, &meta);
                match &rec {
                    Ok(_) => summary.rows_read += 1,
                    Err(_) => summary.rows_failed += 1,
                }
                summary.last_offset = seen;
                if !on_record(seen, rec)? {
                    return Ok(summary);
                }
            }

            if objects.len() < limit {
                break;
            }
            match last_id {
                Some(id) if after.as_deref() != Some(id.as_str()) => after = Some(id),
                _ => break,
            }
        }

        Ok(summary)
    }
}

fn weaviate_type_to_kosha(
    data_type: &str,
    tokenization: Option<&str>,
) -> (FieldType, Option<String>) {
    let dt = data_type.trim();
    match dt {
        "text" | "text[]" => {
            if matches!(tokenization, Some("field")) {
                (FieldType::Keyword, None)
            } else {
                (FieldType::Text, None)
            }
        }
        "string" | "string[]" => (FieldType::Keyword, None),
        "int" | "int[]" => (FieldType::Integer, None),
        "number" | "number[]" => (FieldType::Float, None),
        "boolean" | "boolean[]" => (FieldType::Boolean, None),
        "date" | "date[]" => (FieldType::Date, None),
        "geoCoordinates" => (FieldType::GeoPoint, None),
        "uuid" | "uuid[]" => (FieldType::Uuid, None),
        "object" | "object[]" | "blob" | "phoneNumber" => (
            FieldType::Keyword,
            Some(format!("Weaviate type {dt:?} serialized as JSON Keyword")),
        ),
        other => (
            FieldType::Keyword,
            Some(format!(
                "Weaviate cross-reference or custom type {other:?} mapped to Keyword"
            )),
        ),
    }
}

fn parse_weaviate_geo(val: &Value) -> Option<(f64, f64)> {
    let obj = val.as_object()?;
    let lat = obj.get("latitude").or_else(|| obj.get("lat"))?.as_f64()?;
    let lon = obj
        .get("longitude")
        .or_else(|| obj.get("lon"))
        .or_else(|| obj.get("lng"))?
        .as_f64()?;
    Some((lat, lon))
}
