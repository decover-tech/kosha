//! Typesense source connector (`--from typesense`, #967).
//!
//! Exports collection schema (`GET /collections/{collection}`) and synonyms
//! (`GET /collections/{collection}/synonyms`) into Kosha namespaces + #947
//! synonym sets, and streams documents via the JSONL export endpoint
//! (`GET /collections/{collection}/documents/export`).

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::time::Duration;

use kosha_core::synonyms::validate_and_normalize_rules;
use kosha_core::{Document, DocumentId, Field, FieldType};
use serde_json::Value;

use crate::connector::{
    FieldMappingInfo, InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError,
    SourceConnector,
};
use crate::schema::{
    field_schema_for, infer_json_value_type, json_value_to_fields, FieldMappingConfig,
};
use crate::sources::http_util::{
    json_id_to_string, parse_dense_vector_field, sanitize_synonym_set_name, SourceHttpClient,
};

/// Configuration for [`TypesenseConnector`].
#[derive(Debug, Clone)]
pub struct TypesenseConfig {
    pub url: String,
    pub collection: String,
    pub api_key: Option<String>,
    /// Optional target Kosha synonym set name (defaults to `<collection>-synonyms`).
    pub synonym_set_name: Option<String>,
    pub timeout: Duration,
    pub mapping: FieldMappingConfig,
}

impl TypesenseConfig {
    pub fn new(
        url: impl Into<String>,
        collection: impl Into<String>,
        mapping: FieldMappingConfig,
    ) -> Self {
        Self {
            url: url.into(),
            collection: collection.into(),
            api_key: None,
            synonym_set_name: None,
            timeout: Duration::from_secs(300),
            mapping,
        }
    }
}

#[derive(Debug, Clone)]
struct TypesenseFieldMeta {
    source_type: String,
    kosha_type: FieldType,
    vector_dim: Option<usize>,
    note: Option<String>,
}

#[derive(Debug, Clone, Default)]
struct TypesenseCollectionMeta {
    num_documents: Option<u64>,
    fields: BTreeMap<String, TypesenseFieldMeta>,
}

pub struct TypesenseConnector {
    cfg: TypesenseConfig,
    http: SourceHttpClient,
}

impl TypesenseConnector {
    pub fn new(cfg: TypesenseConfig) -> Result<Self, MigrateError> {
        if cfg.url.trim().is_empty() {
            return Err(MigrateError::Config(
                "Typesense URL must not be empty".into(),
            ));
        }
        if cfg.collection.trim().is_empty() {
            return Err(MigrateError::Config(
                "Typesense collection name is required (pass --source-collection)".into(),
            ));
        }
        let mut headers = Vec::new();
        if let Some(key) = &cfg.api_key {
            headers.push(("X-TYPESENSE-API-KEY".to_string(), key.clone()));
        }
        let http = SourceHttpClient::new(&cfg.url, headers, cfg.timeout)?;
        Ok(Self { cfg, http })
    }

    fn collection_path(&self) -> String {
        format!("/collections/{}", urlencoding::encode(&self.cfg.collection))
    }

    fn fetch_collection_meta(&self) -> Result<TypesenseCollectionMeta, MigrateError> {
        let resp = self.http.get_json(&self.collection_path())?;
        let mut meta = TypesenseCollectionMeta {
            num_documents: resp.get("num_documents").and_then(Value::as_u64),
            ..Default::default()
        };

        if let Some(fields) = resp.get("fields").and_then(Value::as_array) {
            for f in fields {
                let Some(name) = f.get("name").and_then(Value::as_str) else {
                    continue;
                };
                // Skip Typesense wildcard auto-schema patterns like `.*`.
                if name.contains('*') {
                    continue;
                }
                let raw_type = f.get("type").and_then(Value::as_str).unwrap_or("string");
                let facet = f.get("facet").and_then(Value::as_bool).unwrap_or(false);
                let num_dim = f
                    .get("num_dim")
                    .and_then(Value::as_u64)
                    .filter(|&d| d > 0)
                    .map(|d| d as usize);
                let (kosha_type, vector_dim, note) =
                    typesense_type_to_kosha(raw_type, facet, num_dim);
                meta.fields.insert(
                    name.to_string(),
                    TypesenseFieldMeta {
                        source_type: raw_type.to_string(),
                        kosha_type,
                        vector_dim,
                        note,
                    },
                );
            }
        }

        Ok(meta)
    }

    fn fetch_synonyms(&self) -> Vec<String> {
        let path = format!("{}/synonyms", self.collection_path());
        let Ok(resp) = self.http.get_json(&path) else {
            return Vec::new();
        };
        let Some(entries) = resp.get("synonyms").and_then(Value::as_array) else {
            return Vec::new();
        };

        let mut rules = Vec::new();
        for entry in entries {
            let root = entry
                .get("root")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let terms: Vec<String> = entry
                .get("synonyms")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();

            if let Some(root_term) = root {
                let mut rhs = vec![root_term.to_string()];
                for t in terms {
                    if !rhs.iter().any(|e| e == &t) {
                        rhs.push(t);
                    }
                }
                if rhs.len() >= 2 {
                    rules.push(format!("{root_term} => {}", rhs.join(", ")));
                }
            } else if terms.len() >= 2 {
                rules.push(terms.join(", "));
            }
        }
        rules
    }

    fn line_to_document(
        &self,
        line: &str,
        meta: &TypesenseCollectionMeta,
        offset: u64,
    ) -> Result<Document, RecordError> {
        let val: Value = serde_json::from_str(line).map_err(|e| {
            RecordError::new(
                None,
                format!("invalid JSON in Typesense export at line {offset}: {e}"),
                Some(line.chars().take(200).collect()),
            )
        })?;
        let obj = val.as_object().ok_or_else(|| {
            RecordError::new(
                None,
                format!("Typesense export line {offset} is not a JSON object"),
                None,
            )
        })?;

        let id_col = self.cfg.mapping.id_col();
        let id = obj
            .get(id_col)
            .and_then(json_id_to_string)
            .unwrap_or_else(|| format!("{}-{offset}", self.cfg.collection));

        let mut fields = Vec::new();
        for (src_name, v) in obj {
            if src_name == id_col || v.is_null() || !self.cfg.mapping.should_include(src_name) {
                continue;
            }
            let target = self.cfg.mapping.target_name(src_name);
            let target_type = self
                .cfg
                .mapping
                .explicit_type(src_name, target)
                .or_else(|| meta.fields.get(src_name).map(|f| f.kosha_type))
                .or_else(|| {
                    infer_json_value_type(v, self.cfg.mapping.min_vector_dim).map(|(ft, _)| ft)
                })
                .unwrap_or(FieldType::Text);

            if target_type == FieldType::GeoPoint {
                if let Some((lat, lon)) = parse_typesense_geopoint(v) {
                    fields.push(Field::geo_point(target, lat, lon));
                    continue;
                }
            }
            if target_type == FieldType::Vector {
                if let Some(arr) = v.as_array() {
                    let f = parse_dense_vector_field(target, arr)
                        .map_err(|reason| RecordError::new(Some(id.clone()), reason, None))?;
                    fields.push(f);
                    continue;
                }
            }

            let converted = json_value_to_fields(target, v, target_type)
                .map_err(|reason| RecordError::new(Some(id.clone()), reason, None))?;
            fields.extend(converted);
        }

        Ok(Document {
            id: DocumentId(id),
            fields,
        })
    }
}

impl SourceConnector for TypesenseConnector {
    fn kind(&self) -> &'static str {
        "typesense"
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let meta = self.fetch_collection_meta()?;
        let mut schema = self.cfg.mapping.explicit_schema.clone().unwrap_or_default();
        let mut fields_info = Vec::new();
        let mut warnings = Vec::new();
        let mut synonym_sets = BTreeMap::new();

        for (src_name, fm) in &meta.fields {
            if !self.cfg.mapping.should_include(src_name) {
                continue;
            }
            let target = self.cfg.mapping.target_name(src_name).to_string();
            let kosha_type = self
                .cfg
                .mapping
                .explicit_type(src_name, &target)
                .unwrap_or(fm.kosha_type);
            if let Some(dim) = fm.vector_dim {
                if kosha_type == FieldType::Vector {
                    schema.vector_dims.insert(target.clone(), dim as u32);
                }
            }
            if let Some(n) = &fm.note {
                warnings.push(format!("field {src_name:?}: {n}"));
            }
            schema
                .fields
                .entry(target.clone())
                .or_insert_with(|| field_schema_for(kosha_type));
            fields_info.push(FieldMappingInfo {
                source_name: src_name.clone(),
                target_name: target,
                source_type: fm.source_type.clone(),
                kosha_type,
                vector_dim: (kosha_type == FieldType::Vector)
                    .then_some(fm.vector_dim)
                    .flatten(),
                note: fm.note.clone(),
            });
        }

        let raw_rules = self.fetch_synonyms();
        if !raw_rules.is_empty() {
            let set_name = self
                .cfg
                .synonym_set_name
                .as_deref()
                .map(sanitize_synonym_set_name)
                .unwrap_or_else(|| {
                    sanitize_synonym_set_name(&format!("{}-synonyms", self.cfg.collection))
                });
            match validate_and_normalize_rules(&raw_rules) {
                Ok((normalized, _)) => {
                    synonym_sets.insert(set_name.clone(), normalized);
                    if schema.default_search_analyzer.is_empty() {
                        schema.default_search_analyzer =
                            vec!["standard".to_string(), format!("synonym:{set_name}")];
                    }
                }
                Err(e) => {
                    warnings.push(format!(
                        "skipped Typesense synonyms due to Kosha rule validation error: {e}"
                    ));
                }
            }
        }

        let partitions = vec![Partition {
            id: format!("typesense:{}", self.cfg.collection),
            uri: format!(
                "{}{}/documents/export",
                self.http.base_url(),
                self.collection_path()
            ),
            sub_index: None,
            estimated_rows: meta.num_documents,
            estimated_bytes: None,
        }];

        Ok(InspectReport {
            source_kind: self.kind().to_string(),
            source_uri: format!("{}{}", self.http.base_url(), self.collection_path()),
            partitions,
            estimated_rows: meta.num_documents,
            estimated_bytes: None,
            fields: fields_info,
            schema,
            synonym_sets,
            warnings,
        })
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        let meta = self.fetch_collection_meta()?;
        Ok(vec![Partition {
            id: format!("typesense:{}", self.cfg.collection),
            uri: format!(
                "{}{}/documents/export",
                self.http.base_url(),
                self.collection_path()
            ),
            sub_index: None,
            estimated_rows: meta.num_documents,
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
        let path = format!("{}/documents/export", self.collection_path());
        let resp = self.http.get_stream(&path)?;
        let reader = BufReader::new(resp);

        let mut offset: u64 = 0;
        let mut summary = PartitionReadSummary::default();

        for line_res in reader.lines() {
            let line = line_res
                .map_err(|e| MigrateError::Source(format!("read Typesense export stream: {e}")))?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            offset += 1;
            if offset <= resume_after_offset {
                continue;
            }
            let rec = self.line_to_document(trimmed, &meta, offset);
            match &rec {
                Ok(_) => summary.rows_read += 1,
                Err(_) => summary.rows_failed += 1,
            }
            summary.last_offset = offset;
            if !on_record(offset, rec)? {
                break;
            }
        }

        Ok(summary)
    }
}

fn typesense_type_to_kosha(
    raw_type: &str,
    facet: bool,
    num_dim: Option<usize>,
) -> (FieldType, Option<usize>, Option<String>) {
    match raw_type.trim() {
        "string" => {
            if facet {
                (FieldType::Keyword, None, None)
            } else {
                (FieldType::Text, None, None)
            }
        }
        "string[]" => (FieldType::Keyword, None, None),
        "int32" | "int64" | "int32[]" | "int64[]" => (FieldType::Integer, None, None),
        "float[]" if num_dim.is_some() => (FieldType::Vector, num_dim, None),
        "float" | "float[]" => (FieldType::Float, None, None),
        "bool" | "bool[]" => (FieldType::Boolean, None, None),
        "geopoint" => (FieldType::GeoPoint, None, None),
        "geopoint[]" => (
            FieldType::GeoPoint,
            None,
            Some("Typesense geopoint[] mapped to multi-valued GeoPoint".into()),
        ),
        "object" | "object[]" | "auto" | "string*" | "image" => (
            FieldType::Keyword,
            None,
            Some(format!("Typesense type {raw_type:?} serialized as Keyword")),
        ),
        other => (
            FieldType::Keyword,
            None,
            Some(format!("Typesense type {other:?} mapped to Keyword")),
        ),
    }
}

fn parse_typesense_geopoint(val: &Value) -> Option<(f64, f64)> {
    if let Some(arr) = val.as_array() {
        if arr.len() == 2 {
            let lat = arr[0].as_f64()?;
            let lon = arr[1].as_f64()?;
            return Some((lat, lon));
        }
    }
    None
}
