//! Parquet and Arrow IPC source connectors (#962).
//!
//! `ParquetConnector` splits each Parquet file by row group so multi-GB files
//! stream in parallel across worker threads and checkpoint at row-group + row
//! granularity.

use std::io::Cursor;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Date64Type, Float16Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    Int8Type, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use arrow_array::{Array, ArrayRef, FixedSizeListArray, LargeListArray, ListArray, RecordBatch};
use arrow_ipc::reader::{FileReader as IpcFileReader, StreamReader as IpcStreamReader};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use chrono::{DateTime, NaiveDate, Utc};
use kosha_core::{Document, DocumentId, Field, FieldType};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Map, Value};

use crate::connector::{
    InspectReport, MigrateError, Partition, PartitionReadSummary, RecordError, SourceConnector,
};
use crate::schema::{arrow_type_to_kosha, infer_from_arrow_schema, FieldMappingConfig};
use crate::sources::storage::{ResolvedObject, StorageSource};

pub struct ParquetConnector {
    storage: StorageSource,
    objects: Vec<ResolvedObject>,
    mapping: FieldMappingConfig,
}

impl ParquetConnector {
    pub fn new(uri: &str, mapping: FieldMappingConfig) -> Result<Self, MigrateError> {
        let storage = StorageSource::open(uri)?;
        let objects = storage.list_objects(&["parquet", "pq"])?;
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
}

impl SourceConnector for ParquetConnector {
    fn kind(&self) -> &'static str {
        "parquet"
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let first = self
            .objects
            .first()
            .ok_or_else(|| MigrateError::Source("no Parquet files found".into()))?;
        let first_bytes = self.storage.read_bytes(first)?;
        let first_builder = ParquetRecordBatchReaderBuilder::try_new(first_bytes)
            .map_err(|e| MigrateError::Source(format!("open {}: {e}", first.uri)))?;
        let arrow_schema = first_builder.schema().clone();

        let partitions = self.partitions()?;
        let estimated_rows: u64 = partitions.iter().filter_map(|p| p.estimated_rows).sum();
        let estimated_bytes: u64 = self.objects.iter().map(|o| o.size_bytes).sum();
        let (fields, schema, warnings) = infer_from_arrow_schema(&arrow_schema, &self.mapping);

        Ok(InspectReport {
            source_kind: self.kind().to_string(),
            source_uri: self.storage.uri().to_string(),
            partitions,
            estimated_rows: Some(estimated_rows),
            estimated_bytes: Some(estimated_bytes),
            fields,
            schema,
            synonym_sets: std::collections::BTreeMap::new(),
            warnings,
        })
    }

    fn partitions(&self) -> Result<Vec<Partition>, MigrateError> {
        let mut out = Vec::new();
        for obj in &self.objects {
            let bytes = self.storage.read_bytes(obj)?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).map_err(|e| {
                MigrateError::Source(format!("read parquet metadata {}: {e}", obj.uri))
            })?;
            let meta = builder.metadata();
            let num_rgs = meta.num_row_groups();
            if num_rgs == 0 {
                out.push(Partition {
                    id: format!("{}#rg=0", obj.uri),
                    uri: obj.uri.clone(),
                    sub_index: Some(0),
                    estimated_rows: Some(0),
                    estimated_bytes: Some(obj.size_bytes),
                });
            } else {
                for rg in 0..num_rgs {
                    let rg_meta = meta.row_group(rg);
                    out.push(Partition {
                        id: format!("{}#rg={rg}", obj.uri),
                        uri: obj.uri.clone(),
                        sub_index: Some(rg),
                        estimated_rows: Some(rg_meta.num_rows().max(0) as u64),
                        estimated_bytes: Some(rg_meta.total_byte_size().max(0) as u64),
                    });
                }
            }
        }
        Ok(out)
    }

    fn read_partition(
        &self,
        partition: &Partition,
        resume_after_offset: u64,
        on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
    ) -> Result<PartitionReadSummary, MigrateError> {
        let obj = self.find_object(&partition.uri)?;
        let bytes = self.storage.read_bytes(obj)?;
        let mut builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
            .map_err(|e| MigrateError::Source(format!("open {}: {e}", obj.uri)))?;
        if let Some(rg) = partition.sub_index {
            if rg >= builder.metadata().num_row_groups() {
                return Ok(PartitionReadSummary::default());
            }
            builder = builder.with_row_groups(vec![rg]);
        }
        let reader = builder
            .with_batch_size(1024)
            .build()
            .map_err(|e| MigrateError::Source(format!("build parquet reader {}: {e}", obj.uri)))?;

        stream_arrow_batches(
            reader,
            &partition.id,
            &self.mapping,
            resume_after_offset,
            on_record,
        )
    }
}

pub struct ArrowIpcConnector {
    storage: StorageSource,
    objects: Vec<ResolvedObject>,
    mapping: FieldMappingConfig,
}

impl ArrowIpcConnector {
    pub fn new(uri: &str, mapping: FieldMappingConfig) -> Result<Self, MigrateError> {
        let storage = StorageSource::open(uri)?;
        let objects = storage.list_objects(&["arrow", "ipc", "feather"])?;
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

    fn read_ipc_schema(&self, obj: &ResolvedObject) -> Result<SchemaRef, MigrateError> {
        let bytes = self.storage.read_bytes(obj)?;
        if let Ok(reader) = IpcFileReader::try_new(Cursor::new(bytes.as_ref()), None) {
            return Ok(reader.schema());
        }
        let reader = IpcStreamReader::try_new(Cursor::new(bytes.as_ref()), None)
            .map_err(|e| MigrateError::Source(format!("open Arrow IPC {}: {e}", obj.uri)))?;
        Ok(reader.schema())
    }
}

impl SourceConnector for ArrowIpcConnector {
    fn kind(&self) -> &'static str {
        "arrow"
    }

    fn inspect(&self) -> Result<InspectReport, MigrateError> {
        let first = self
            .objects
            .first()
            .ok_or_else(|| MigrateError::Source("no Arrow IPC files found".into()))?;
        let arrow_schema = self.read_ipc_schema(first)?;
        let partitions = self.partitions()?;
        let estimated_bytes: u64 = self.objects.iter().map(|o| o.size_bytes).sum();
        let (fields, schema, warnings) = infer_from_arrow_schema(&arrow_schema, &self.mapping);

        Ok(InspectReport {
            source_kind: self.kind().to_string(),
            source_uri: self.storage.uri().to_string(),
            partitions,
            estimated_rows: None,
            estimated_bytes: Some(estimated_bytes),
            fields,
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
        if let Ok(reader) = IpcFileReader::try_new(Cursor::new(bytes.as_ref()), None) {
            return stream_arrow_batches(
                reader,
                &partition.id,
                &self.mapping,
                resume_after_offset,
                on_record,
            );
        }
        let reader = IpcStreamReader::try_new(Cursor::new(bytes.as_ref()), None)
            .map_err(|e| MigrateError::Source(format!("open Arrow IPC {}: {e}", obj.uri)))?;
        stream_arrow_batches(
            reader,
            &partition.id,
            &self.mapping,
            resume_after_offset,
            on_record,
        )
    }
}

fn stream_arrow_batches<I>(
    batches: I,
    partition_id: &str,
    mapping: &FieldMappingConfig,
    resume_after_offset: u64,
    on_record: &mut dyn FnMut(u64, Result<Document, RecordError>) -> Result<bool, MigrateError>,
) -> Result<PartitionReadSummary, MigrateError>
where
    I: Iterator<Item = Result<RecordBatch, arrow_schema::ArrowError>>,
{
    let mut summary = PartitionReadSummary::default();
    let mut offset = 0u64;

    for batch_res in batches {
        let batch = batch_res.map_err(|e| {
            MigrateError::Source(format!("read Arrow batch in {partition_id}: {e}"))
        })?;
        let schema = batch.schema();
        let id_col_idx = schema.index_of(mapping.id_col()).ok();

        // Precompute column target metadata once per batch.
        let mut col_specs: Vec<(usize, String, FieldType)> = Vec::new();
        for (idx, field) in schema.fields().iter().enumerate() {
            let src = field.name();
            if !mapping.should_include(src) {
                continue;
            }
            let target = mapping.target_name(src).to_string();
            let (inferred, _, _) = arrow_type_to_kosha(field.data_type());
            let ft = mapping.explicit_type(src, &target).unwrap_or(inferred);
            col_specs.push((idx, target, ft));
        }

        for row in 0..batch.num_rows() {
            offset += 1;
            if offset <= resume_after_offset {
                continue;
            }
            let record = extract_row(&batch, row, id_col_idx, &col_specs, partition_id, offset);
            if record.is_ok() {
                summary.rows_read += 1;
            } else {
                summary.rows_failed += 1;
            }
            summary.last_offset = offset;
            let keep_going = on_record(offset, record)?;
            if !keep_going {
                return Ok(summary);
            }
        }
    }

    Ok(summary)
}

fn extract_row(
    batch: &RecordBatch,
    row: usize,
    id_col_idx: Option<usize>,
    col_specs: &[(usize, String, FieldType)],
    partition_id: &str,
    offset: u64,
) -> Result<Document, RecordError> {
    let doc_id = match id_col_idx {
        Some(idx) => {
            let col = batch.column(idx);
            if col.is_null(row) {
                return Err(RecordError::new(
                    None,
                    format!("row {offset} has null ID column"),
                    None,
                ));
            }
            arrow_scalar_to_string(col, row).ok_or_else(|| {
                RecordError::new(
                    None,
                    format!(
                        "row {offset} ID column type {:?} not convertible to string",
                        col.data_type()
                    ),
                    None,
                )
            })?
        }
        None => format!("{partition_id}:{offset}"),
    };

    let mut fields = Vec::with_capacity(col_specs.len());
    for (col_idx, target_name, target_type) in col_specs {
        let col = batch.column(*col_idx);
        if col.is_null(row) {
            continue;
        }
        match arrow_cell_to_fields(col, row, target_name, *target_type) {
            Ok(fs) => fields.extend(fs),
            Err(reason) => {
                return Err(RecordError::new(Some(doc_id), reason, None));
            }
        }
    }

    Ok(Document {
        id: DocumentId(doc_id),
        fields,
    })
}

fn arrow_cell_to_fields(
    col: &ArrayRef,
    row: usize,
    name: &str,
    target_type: FieldType,
) -> Result<Vec<Field>, String> {
    if target_type == FieldType::Vector {
        let vec = extract_float_vector(col, row).ok_or_else(|| {
            format!(
                "column {name:?}: expected float vector, got {:?}",
                col.data_type()
            )
        })?;
        return Ok(vec![Field::vector(name, vec)]);
    }

    match col.data_type() {
        DataType::List(_) => {
            let list = col.as_any().downcast_ref::<ListArray>().unwrap();
            let values = list.value(row);
            extract_list_fields(&values, name, target_type)
        }
        DataType::LargeList(_) => {
            let list = col.as_any().downcast_ref::<LargeListArray>().unwrap();
            let values = list.value(row);
            extract_list_fields(&values, name, target_type)
        }
        DataType::FixedSizeList(_, _) => {
            let list = col.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
            let values = list.value(row);
            extract_list_fields(&values, name, target_type)
        }
        DataType::Struct(_) => {
            let json_val = arrow_struct_to_json(col, row);
            Ok(vec![Field {
                name: name.to_string(),
                field_type: target_type,
                value: serde_json::to_string(&json_val).unwrap_or_default(),
            }])
        }
        _ => {
            let s = arrow_scalar_to_string(col, row).ok_or_else(|| {
                format!(
                    "column {name:?}: unsupported Arrow type {:?}",
                    col.data_type()
                )
            })?;
            Ok(vec![Field {
                name: name.to_string(),
                field_type: target_type,
                value: s,
            }])
        }
    }
}

fn extract_list_fields(
    values: &ArrayRef,
    name: &str,
    target_type: FieldType,
) -> Result<Vec<Field>, String> {
    let mut out = Vec::with_capacity(values.len());
    for i in 0..values.len() {
        if values.is_null(i) {
            continue;
        }
        if let Some(s) = arrow_scalar_to_string(values, i) {
            out.push(Field {
                name: name.to_string(),
                field_type: target_type,
                value: s,
            });
        }
    }
    Ok(out)
}

fn extract_float_vector(col: &ArrayRef, row: usize) -> Option<Vec<f32>> {
    match col.data_type() {
        DataType::FixedSizeList(_, _) => {
            let list = col.as_any().downcast_ref::<FixedSizeListArray>()?;
            let values = list.value(row);
            array_to_f32_vec(&values)
        }
        DataType::List(_) => {
            let list = col.as_any().downcast_ref::<ListArray>()?;
            let values = list.value(row);
            array_to_f32_vec(&values)
        }
        DataType::LargeList(_) => {
            let list = col.as_any().downcast_ref::<LargeListArray>()?;
            let values = list.value(row);
            array_to_f32_vec(&values)
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let s = arrow_scalar_to_string(col, row)?;
            serde_json::from_str::<Vec<f32>>(&s).ok()
        }
        _ => None,
    }
}

fn array_to_f32_vec(arr: &ArrayRef) -> Option<Vec<f32>> {
    match arr.data_type() {
        DataType::Float32 => {
            let a = arr.as_primitive::<Float32Type>();
            Some((0..a.len()).map(|i| a.value(i)).collect())
        }
        DataType::Float64 => {
            let a = arr.as_primitive::<Float64Type>();
            Some((0..a.len()).map(|i| a.value(i) as f32).collect())
        }
        DataType::Float16 => {
            let a = arr.as_primitive::<Float16Type>();
            Some((0..a.len()).map(|i| a.value(i).to_f32()).collect())
        }
        _ => None,
    }
}

fn arrow_struct_to_json(col: &ArrayRef, row: usize) -> Value {
    let Some(s) = col.as_struct_opt() else {
        return Value::Null;
    };
    let mut map = Map::new();
    for (field, child) in s.fields().iter().zip(s.columns().iter()) {
        if child.is_null(row) {
            continue;
        }
        if let Some(v) = arrow_scalar_to_string(child, row) {
            map.insert(field.name().clone(), Value::String(v));
        }
    }
    Value::Object(map)
}

fn arrow_scalar_to_string(col: &ArrayRef, row: usize) -> Option<String> {
    match col.data_type() {
        DataType::Utf8 => Some(col.as_string::<i32>().value(row).to_string()),
        DataType::LargeUtf8 => Some(col.as_string::<i64>().value(row).to_string()),
        DataType::Utf8View => Some(col.as_string_view().value(row).to_string()),
        DataType::Int8 => Some(col.as_primitive::<Int8Type>().value(row).to_string()),
        DataType::Int16 => Some(col.as_primitive::<Int16Type>().value(row).to_string()),
        DataType::Int32 => Some(col.as_primitive::<Int32Type>().value(row).to_string()),
        DataType::Int64 => Some(col.as_primitive::<Int64Type>().value(row).to_string()),
        DataType::UInt8 => Some(col.as_primitive::<UInt8Type>().value(row).to_string()),
        DataType::UInt16 => Some(col.as_primitive::<UInt16Type>().value(row).to_string()),
        DataType::UInt32 => Some(col.as_primitive::<UInt32Type>().value(row).to_string()),
        DataType::UInt64 => Some(col.as_primitive::<UInt64Type>().value(row).to_string()),
        DataType::Float16 => Some(
            col.as_primitive::<Float16Type>()
                .value(row)
                .to_f32()
                .to_string(),
        ),
        DataType::Float32 => Some(col.as_primitive::<Float32Type>().value(row).to_string()),
        DataType::Float64 => Some(col.as_primitive::<Float64Type>().value(row).to_string()),
        DataType::Boolean => Some(col.as_boolean().value(row).to_string()),
        DataType::Date32 => {
            let days = col.as_primitive::<Date32Type>().value(row);
            let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)?;
            let date = epoch + chrono::Duration::days(days as i64);
            Some(date.format("%Y-%m-%dT00:00:00Z").to_string())
        }
        DataType::Date64 => {
            let ms = col.as_primitive::<Date64Type>().value(row);
            let dt = DateTime::<Utc>::from_timestamp_millis(ms)?;
            Some(dt.to_rfc3339())
        }
        DataType::Timestamp(unit, _) => {
            let dt = match unit {
                TimeUnit::Second => DateTime::<Utc>::from_timestamp(
                    col.as_primitive::<TimestampSecondType>().value(row),
                    0,
                )?,
                TimeUnit::Millisecond => DateTime::<Utc>::from_timestamp_millis(
                    col.as_primitive::<TimestampMillisecondType>().value(row),
                )?,
                TimeUnit::Microsecond => DateTime::<Utc>::from_timestamp_micros(
                    col.as_primitive::<TimestampMicrosecondType>().value(row),
                )?,
                TimeUnit::Nanosecond => DateTime::<Utc>::from_timestamp_nanos(
                    col.as_primitive::<TimestampNanosecondType>().value(row),
                ),
            };
            Some(dt.to_rfc3339())
        }
        DataType::Dictionary(key_type, _) => {
            use arrow_array::cast::as_dictionary_array;
            macro_rules! dict_str {
                ($kty:ty) => {{
                    let dict = as_dictionary_array::<$kty>(col);
                    let idx = dict.keys().value(row) as usize;
                    arrow_scalar_to_string(dict.values(), idx)
                }};
            }
            match key_type.as_ref() {
                DataType::Int8 => dict_str!(Int8Type),
                DataType::Int16 => dict_str!(Int16Type),
                DataType::Int32 => dict_str!(Int32Type),
                DataType::Int64 => dict_str!(Int64Type),
                DataType::UInt8 => dict_str!(UInt8Type),
                DataType::UInt16 => dict_str!(UInt16Type),
                DataType::UInt32 => dict_str!(UInt32Type),
                DataType::UInt64 => dict_str!(UInt64Type),
                _ => None,
            }
        }
        _ => None,
    }
}
