//! CSV / TSV source connector supporting local paths, globs, `s3://`, and `gs://` (#962).

use std::collections::BTreeMap;
use std::io::Cursor;

use kosha_core::{Document, DocumentId, Field, FieldType};

use crate::connector::{
    FieldMappingInfo, InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError,
    SourceConnector,
};
use crate::schema::{field_schema_for, looks_like_iso8601, FieldMappingConfig};
use crate::sources::storage::{ResolvedObject, StorageSource};

const SAMPLE_ROWS_FOR_INFERENCE: usize = 200;

pub struct CsvConnector {
    storage: StorageSource,
    objects: Vec<ResolvedObject>,
    mapping: FieldMappingConfig,
    delimiter: u8,
}

type InferredCsvColumns = Vec<(String, FieldType, Option<usize>)>;

impl CsvConnector {
    pub fn new(
        uri: &str,
        mapping: FieldMappingConfig,
        delimiter: u8,
    ) -> Result<Self, MigrateError> {
        let storage = StorageSource::open(uri)?;
        let objects = storage.list_objects(&["csv", "tsv"])?;
        Ok(Self {
            storage,
            objects,
            mapping,
            delimiter,
        })
    }

    fn find_object(&self, uri: &str) -> Result<&ResolvedObject, MigrateError> {
        self.objects
            .iter()
            .find(|o| o.uri == uri)
            .ok_or_else(|| MigrateError::Source(format!("unknown partition URI {uri:?}")))
    }

    fn infer_columns(&self) -> Result<(InferredCsvColumns, Vec<String>), MigrateError> {
        let first = self
            .objects
            .first()
            .ok_or_else(|| MigrateError::Source("no CSV files found".into()))?;
        let bytes = self.storage.read_bytes(first)?;
        let mut rdr = csv::ReaderBuilder::new()
            .delimiter(self.delimiter)
            .has_headers(true)
            .from_reader(Cursor::new(bytes.as_ref()));

        let headers: Vec<String> = rdr
            .headers()
            .map_err(|e| MigrateError::Source(format!("read CSV header {}: {e}", first.uri)))?
            .iter()
            .map(|h| h.to_string())
            .collect();

        let mut warnings = Vec::new();
        if !headers.iter().any(|h| h == self.mapping.id_col()) {
            warnings.push(format!(
                "ID column {:?} not found in CSV headers; synthetic partition-offset IDs will be generated",
                self.mapping.id_col()
            ));
        }

        let mut samples: Vec<Vec<String>> = vec![Vec::new(); headers.len()];
        for (i, rec_res) in rdr.records().enumerate() {
            if i >= SAMPLE_ROWS_FOR_INFERENCE {
                break;
            }
            if let Ok(rec) = rec_res {
                for (col_idx, cell) in rec.iter().enumerate() {
                    if col_idx < samples.len() && !cell.trim().is_empty() {
                        samples[col_idx].push(cell.trim().to_string());
                    }
                }
            }
        }

        let mut out = Vec::new();
        for (idx, name) in headers.into_iter().enumerate() {
            let (inferred_ft, dim) =
                infer_csv_column_type(&samples[idx], self.mapping.min_vector_dim);
            out.push((name, inferred_ft, dim));
        }
        Ok((out, warnings))
    }
}

impl SourceConnector for CsvConnector {
    fn kind(&self) -> &'static str {
        "csv"
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let (cols, warnings) = self.infer_columns()?;
        let mut schema = self.mapping.explicit_schema.clone().unwrap_or_default();
        let mut fields_info = Vec::new();

        for (src_name, inferred_ft, dim) in cols {
            if !self.mapping.should_include(&src_name) {
                continue;
            }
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
                source_type: "csv".to_string(),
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
        let (inferred_cols, _) = self.infer_columns()?;
        let inferred_map: BTreeMap<String, FieldType> = inferred_cols
            .into_iter()
            .map(|(n, ft, _)| (n, ft))
            .collect();

        let obj = self.find_object(&partition.uri)?;
        let bytes = self.storage.read_bytes(obj)?;
        let mut rdr = csv::ReaderBuilder::new()
            .delimiter(self.delimiter)
            .has_headers(true)
            .from_reader(Cursor::new(bytes.as_ref()));

        let headers: Vec<String> = rdr
            .headers()
            .map_err(|e| MigrateError::Source(format!("read CSV header {}: {e}", obj.uri)))?
            .iter()
            .map(|h| h.to_string())
            .collect();
        let id_col_idx = headers.iter().position(|h| h == self.mapping.id_col());

        let mut col_specs: Vec<(usize, String, FieldType)> = Vec::new();
        for (idx, h) in headers.iter().enumerate() {
            if !self.mapping.should_include(h) {
                continue;
            }
            let target = self.mapping.target_name(h).to_string();
            let inferred = inferred_map.get(h).copied().unwrap_or(FieldType::Text);
            let ft = self.mapping.explicit_type(h, &target).unwrap_or(inferred);
            col_specs.push((idx, target, ft));
        }

        let mut summary = PartitionReadSummary::default();
        let mut offset = 0u64;

        for rec_res in rdr.records() {
            offset += 1;
            if offset <= resume_after_offset {
                continue;
            }
            let record = match rec_res {
                Ok(rec) => parse_csv_row(&rec, id_col_idx, &col_specs, &partition.id, offset),
                Err(e) => Err(RecordError::new(
                    None,
                    format!("malformed CSV row {offset}: {e}"),
                    None,
                )),
            };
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

fn parse_csv_row(
    rec: &csv::StringRecord,
    id_col_idx: Option<usize>,
    col_specs: &[(usize, String, FieldType)],
    partition_id: &str,
    offset: u64,
) -> Result<Document, RecordError> {
    let doc_id = match id_col_idx {
        Some(idx) => {
            let v = rec.get(idx).unwrap_or("").trim();
            if v.is_empty() {
                return Err(RecordError::new(
                    None,
                    format!("CSV row {offset} has empty ID"),
                    Some(rec.iter().collect::<Vec<_>>().join(",")),
                ));
            }
            v.to_string()
        }
        None => format!("{partition_id}:{offset}"),
    };

    let mut fields = Vec::with_capacity(col_specs.len());
    for (idx, name, ft) in col_specs {
        let raw = rec.get(*idx).unwrap_or("").trim();
        if raw.is_empty() {
            continue;
        }
        let field = match ft {
            FieldType::Text => Field::text(name, raw),
            FieldType::Keyword => Field::keyword(name, raw),
            FieldType::Integer => {
                let v: i64 = raw.parse().map_err(|_| {
                    RecordError::new(
                        Some(doc_id.clone()),
                        format!("column {name:?}: expected integer, got {raw:?}"),
                        None,
                    )
                })?;
                Field::integer(name, v)
            }
            FieldType::Float => {
                let v: f64 = raw.parse().map_err(|_| {
                    RecordError::new(
                        Some(doc_id.clone()),
                        format!("column {name:?}: expected float, got {raw:?}"),
                        None,
                    )
                })?;
                Field::float_val(name, v)
            }
            FieldType::Boolean => {
                let b = match raw.to_ascii_lowercase().as_str() {
                    "true" | "1" | "yes" => true,
                    "false" | "0" | "no" => false,
                    _ => {
                        return Err(RecordError::new(
                            Some(doc_id.clone()),
                            format!("column {name:?}: expected boolean, got {raw:?}"),
                            None,
                        ))
                    }
                };
                Field::boolean(name, b)
            }
            FieldType::Date => Field::date_val(name, raw),
            FieldType::Vector => {
                let vec: Vec<f32> = serde_json::from_str(raw).map_err(|e| {
                    RecordError::new(
                        Some(doc_id.clone()),
                        format!("column {name:?}: invalid JSON float vector: {e}"),
                        None,
                    )
                })?;
                Field::vector(name, vec)
            }
            other => Field {
                name: name.clone(),
                field_type: *other,
                value: raw.to_string(),
            },
        };
        fields.push(field);
    }

    Ok(Document {
        id: DocumentId(doc_id),
        fields,
    })
}

fn infer_csv_column_type(samples: &[String], min_vector_dim: usize) -> (FieldType, Option<usize>) {
    if samples.is_empty() {
        return (FieldType::Text, None);
    }
    if samples.iter().all(|s| s.parse::<i64>().is_ok()) {
        return (FieldType::Integer, None);
    }
    if samples.iter().all(|s| s.parse::<f64>().is_ok()) {
        return (FieldType::Float, None);
    }
    if samples
        .iter()
        .all(|s| matches!(s.to_ascii_lowercase().as_str(), "true" | "false"))
    {
        return (FieldType::Boolean, None);
    }
    if samples.iter().all(|s| looks_like_iso8601(s)) {
        return (FieldType::Date, None);
    }
    if let Some(first) = samples.first() {
        if first.starts_with('[') && first.ends_with(']') {
            if let Ok(v) = serde_json::from_str::<Vec<f32>>(first) {
                if v.len() >= min_vector_dim {
                    return (FieldType::Vector, Some(v.len()));
                }
            }
        }
    }
    (FieldType::Text, None)
}
