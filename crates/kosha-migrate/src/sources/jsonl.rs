//! JSONL / NDJSON source connector supporting local paths, globs, `s3://`, and `gs://` (#962).

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Cursor};

use kosha_core::{Document, DocumentId, FieldType};
use serde_json::Value;

use crate::connector::{
    FieldMappingInfo, InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError,
    SourceConnector,
};
use crate::schema::{
    field_schema_for, infer_json_value_type, json_value_to_fields, FieldMappingConfig,
};
use crate::sources::storage::{ResolvedObject, StorageSource};

const SAMPLE_LINES_FOR_INFERENCE: usize = 200;

pub struct JsonlConnector {
    storage: StorageSource,
    objects: Vec<ResolvedObject>,
    mapping: FieldMappingConfig,
}

type InferredJsonFields = BTreeMap<String, (FieldType, Option<usize>)>;

impl JsonlConnector {
    pub fn new(uri: &str, mapping: FieldMappingConfig) -> Result<Self, MigrateError> {
        let storage = StorageSource::open(uri)?;
        let objects = storage.list_objects(&["jsonl", "ndjson", "json"])?;
        Ok(Self {
            storage,
            objects,
            mapping,
        })
    }

    fn find_object(&self, uri: &str) -> Result<&ResolvedObject, MigrateError> {
        self.objects
            .iter()
            .find(|o| o.uri == uri)
            .ok_or_else(|| MigrateError::Source(format!("unknown partition URI {uri:?}")))
    }

    fn infer_types(&self) -> Result<(InferredJsonFields, Vec<String>), MigrateError> {
        let first = self
            .objects
            .first()
            .ok_or_else(|| MigrateError::Source("no JSONL files found".into()))?;
        let bytes = self.storage.read_bytes(first)?;
        let reader = BufReader::new(Cursor::new(bytes.as_ref()));

        let mut inferred: BTreeMap<String, (FieldType, Option<usize>)> = BTreeMap::new();
        let mut warnings = Vec::new();
        let mut sampled = 0usize;
        let mut saw_id = false;

        for line_res in reader.lines() {
            let line = line_res?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            sampled += 1;
            let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                warnings.push(format!("sample line {sampled} is not valid JSON"));
                continue;
            };
            // Native Kosha document shape `{"id": ..., "fields": [...]}`
            if let Some(fields) = val.get("fields").and_then(|f| f.as_array()) {
                saw_id = true;
                for f in fields {
                    if let (Some(name), Some(ft_str)) = (
                        f.get("name").and_then(|v| v.as_str()),
                        f.get("field_type").and_then(|v| v.as_str()),
                    ) {
                        if let Some(ft) = crate::schema::parse_schema_field_type(&Value::String(
                            ft_str.to_string(),
                        )) {
                            inferred.entry(name.to_string()).or_insert((ft, None));
                        }
                    }
                }
            } else if let Some(obj) = val.as_object() {
                if obj.contains_key(self.mapping.id_col()) {
                    saw_id = true;
                }
                for (k, v) in obj {
                    if !self.mapping.should_include(k) {
                        continue;
                    }
                    if let Some((ft, dim)) = infer_json_value_type(v, self.mapping.min_vector_dim) {
                        inferred
                            .entry(k.clone())
                            .and_modify(|existing| {
                                // Widen Integer -> Float if mixed.
                                if existing.0 == FieldType::Integer && ft == FieldType::Float {
                                    existing.0 = FieldType::Float;
                                }
                            })
                            .or_insert((ft, dim));
                    }
                }
            }
            if sampled >= SAMPLE_LINES_FOR_INFERENCE {
                break;
            }
        }

        if sampled > 0 && !saw_id {
            warnings.push(format!(
                "ID key {:?} not seen in first {sampled} lines; synthetic partition-offset IDs will be generated",
                self.mapping.id_col()
            ));
        }

        Ok((inferred, warnings))
    }
}

impl SourceConnector for JsonlConnector {
    fn kind(&self) -> &'static str {
        "jsonl"
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let (inferred, warnings) = self.infer_types()?;
        let mut schema = self.mapping.explicit_schema.clone().unwrap_or_default();
        let mut fields_info = Vec::new();

        for (src_name, (inferred_ft, dim)) in inferred {
            let target_name = self.mapping.target_name(&src_name).to_string();
            let kosha_type = self
                .mapping
                .explicit_type(&src_name, &target_name)
                .unwrap_or(inferred_ft);
            if let Some(d) = dim {
                if kosha_type == FieldType::Vector {
                    schema.vector_dims.insert(target_name.clone(), d as u32);
                }
            }
            schema
                .fields
                .entry(target_name.clone())
                .or_insert_with(|| field_schema_for(kosha_type));
            fields_info.push(FieldMappingInfo {
                source_name: src_name,
                target_name,
                source_type: "json".to_string(),
                kosha_type,
                vector_dim: (kosha_type == FieldType::Vector).then_some(dim).flatten(),
                note: None,
            });
        }

        let partitions = self.partitions()?;
        let estimated_bytes: u64 = self.objects.iter().map(|o| o.size_bytes).sum();

        Ok(InspectReport {
            source_kind: self.kind().to_string(),
            source_uri: self.storage.uri().to_string(),
            partitions,
            estimated_rows: None,
            estimated_bytes: Some(estimated_bytes),
            fields: fields_info,
            schema,
            synonym_sets: std::collections::BTreeMap::new(),
            warnings,
        })
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        Ok(self
            .objects
            .iter()
            .map(|o| Partition {
                id: o.uri.clone(),
                uri: o.uri.clone(),
                sub_index: None,
                estimated_rows: None,
                estimated_bytes: Some(o.size_bytes),
            })
            .collect())
    }

    fn read_partition(
        &self,
        partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        let obj = self.find_object(&partition.uri)?;
        let bytes = self.storage.read_bytes(obj)?;
        let reader = BufReader::new(Cursor::new(bytes.as_ref()));

        let mut summary = PartitionReadSummary::default();
        let mut offset = 0u64;

        for line_res in reader.lines() {
            let line = line_res?;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            offset += 1;
            if offset <= resume_after_offset {
                continue;
            }

            let record = parse_jsonl_line(trimmed, &self.mapping, &partition.id, offset);
            if record.is_ok() {
                summary.rows_read += 1;
            } else {
                summary.rows_failed += 1;
            }
            summary.last_offset = offset;
            if !on_record(offset, record)? {
                return Ok(summary);
            }
        }

        Ok(summary)
    }
}

fn parse_jsonl_line(
    line: &str,
    mapping: &FieldMappingConfig,
    partition_id: &str,
    offset: u64,
) -> Result<Document, RecordError> {
    let val: Value = serde_json::from_str(line).map_err(|e| {
        RecordError::new(None, format!("invalid JSON: {e}"), Some(line.to_string()))
    })?;

    // Native Kosha document format passthrough
    if val.get("fields").is_some() && val.get("id").is_some() {
        return serde_json::from_value::<Document>(val).map_err(|e| {
            RecordError::new(
                None,
                format!("invalid native Kosha document: {e}"),
                Some(line.to_string()),
            )
        });
    }

    let Some(obj) = val.as_object() else {
        return Err(RecordError::new(
            None,
            "JSONL line must be a JSON object",
            Some(line.to_string()),
        ));
    };

    let doc_id = match obj.get(mapping.id_col()) {
        Some(Value::String(s)) if !s.is_empty() => s.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(Value::Null) | Some(Value::String(_)) => {
            return Err(RecordError::new(
                None,
                format!("empty/null ID field {:?}", mapping.id_col()),
                Some(line.to_string()),
            ));
        }
        Some(other) => other.to_string(),
        None => format!("{partition_id}:{offset}"),
    };

    let mut fields = Vec::with_capacity(obj.len());
    for (src_name, v) in obj {
        if !mapping.should_include(src_name) || v.is_null() {
            continue;
        }
        let target_name = mapping.target_name(src_name);
        let inferred = infer_json_value_type(v, mapping.min_vector_dim)
            .map(|(ft, _)| ft)
            .unwrap_or(FieldType::Text);
        let target_type = mapping
            .explicit_type(src_name, target_name)
            .unwrap_or(inferred);
        match json_value_to_fields(target_name, v, target_type) {
            Ok(fs) => fields.extend(fs),
            Err(reason) => {
                return Err(RecordError::new(
                    Some(doc_id),
                    reason,
                    Some(line.to_string()),
                ));
            }
        }
    }

    Ok(Document {
        id: DocumentId(doc_id),
        fields,
    })
}
