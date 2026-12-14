//! Comprehensive unit and integration tests for `kosha-migrate` (#961, #962).

use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::builder::{FixedSizeListBuilder, Float32Builder, ListBuilder, StringBuilder};
use arrow_array::{
    BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray,
};
use arrow_ipc::writer::FileWriter as IpcFileWriter;
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema, TimeUnit};
use kosha_core::{Document, FieldType, NamespaceSchema};
use kosha_migrate::{
    build_file_connector, FieldMappingConfig, FileSourceKind, KoshaSink, MigrateError,
    MigrationConfig, MigrationEngine, NamespaceStats,
};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use tempfile::TempDir;

/// Thread-safe in-memory `KoshaSink` for testing migration engine behaviors.
#[derive(Default)]
struct MemorySink {
    schemas: Mutex<BTreeMap<String, Option<NamespaceSchema>>>,
    docs: Mutex<BTreeMap<String, BTreeMap<String, Document>>>,
    flushed: AtomicU64,
    write_calls: AtomicU64,
    fail_after_writes: Option<u64>,
    reported_segments: AtomicU64,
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
                return Err(MigrateError::Sink("simulated mid-run sink failure".into()));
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
            segment_count: self.reported_segments.load(Ordering::Relaxed),
        })
    }
}

fn build_sample_batch(start_id: usize, count: usize) -> (Arc<ArrowSchema>, RecordBatch) {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("doc_id", DataType::Utf8, false),
        ArrowField::new("title", DataType::Utf8, false),
        ArrowField::new("category", DataType::Utf8, false),
        ArrowField::new("views", DataType::Int64, false),
        ArrowField::new("rating", DataType::Float64, true),
        ArrowField::new("active", DataType::Boolean, false),
        ArrowField::new(
            "created_at",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
        ),
        ArrowField::new(
            "tags",
            DataType::List(Arc::new(ArrowField::new("item", DataType::Utf8, true))),
            true,
        ),
        ArrowField::new(
            "embedding",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float32, true)),
                4,
            ),
            false,
        ),
    ]));

    let ids: Vec<String> = (start_id..start_id + count)
        .map(|i| format!("doc-{i:04}"))
        .collect();
    let titles: Vec<String> = (start_id..start_id + count)
        .map(|i| format!("Document number {i} about distributed search"))
        .collect();
    let cats: Vec<String> = (start_id..start_id + count)
        .map(|i| if i % 2 == 0 { "search" } else { "vector" }.to_string())
        .collect();
    let views: Vec<i64> = (start_id..start_id + count)
        .map(|i| (i * 10) as i64)
        .collect();
    let ratings: Vec<Option<f64>> = (start_id..start_id + count)
        .map(|i| if i % 5 == 0 { None } else { Some(4.5) })
        .collect();
    let active: Vec<bool> = (start_id..start_id + count).map(|i| i % 2 == 0).collect();
    let ts: Vec<i64> = (start_id..start_id + count)
        .map(|i| 1_700_000_000_000 + (i as i64) * 1000)
        .collect();

    let mut tag_builder = ListBuilder::new(StringBuilder::new());
    for i in start_id..start_id + count {
        tag_builder.values().append_value("rust");
        tag_builder
            .values()
            .append_value(if i % 2 == 0 { "even" } else { "odd" });
        tag_builder.append(true);
    }

    let mut vec_builder = FixedSizeListBuilder::new(Float32Builder::new(), 4);
    for i in start_id..start_id + count {
        let base = (i as f32) * 0.1;
        vec_builder.values().append_value(base);
        vec_builder.values().append_value(base + 1.0);
        vec_builder.values().append_value(base + 2.0);
        vec_builder.values().append_value(base + 3.0);
        vec_builder.append(true);
    }

    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(StringArray::from(titles)),
            Arc::new(StringArray::from(cats)),
            Arc::new(Int64Array::from(views)),
            Arc::new(Float64Array::from(ratings)),
            Arc::new(BooleanArray::from(active)),
            Arc::new(TimestampMillisecondArray::from(ts).with_timezone("UTC")),
            Arc::new(tag_builder.finish()),
            Arc::new(vec_builder.finish()),
        ],
    )
    .unwrap();

    (schema, batch)
}

fn write_multi_row_group_parquet(path: &Path, total_rows: usize, rows_per_rg: usize) {
    let (schema, _) = build_sample_batch(0, 1);
    let props = WriterProperties::builder()
        .set_max_row_group_size(rows_per_rg)
        .build();
    let file = File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, Some(props)).unwrap();
    let mut offset = 0;
    while offset < total_rows {
        let n = (total_rows - offset).min(rows_per_rg);
        let (_, batch) = build_sample_batch(offset, n);
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
        offset += n;
    }
    writer.close().unwrap();
}

#[test]
fn parquet_dry_run_emit_schema_and_full_migration() {
    let tmp = TempDir::new().unwrap();
    let pq_path = tmp.path().join("items.parquet");
    write_multi_row_group_parquet(&pq_path, 30, 10);

    let mut mapping = FieldMappingConfig {
        id_column: Some("doc_id".into()),
        ..Default::default()
    };
    mapping.keyword_fields.insert("category".into());
    mapping.rename.insert("title".into(), "headline".into());
    mapping.exclude.insert("active".into());

    let connector = build_file_connector(
        FileSourceKind::Parquet,
        pq_path.to_str().unwrap(),
        mapping,
        None,
    )
    .unwrap();

    // 1. Dry-run writes schema file and touches no sink.
    let schema_out = tmp.path().join("schema.json");
    let mut dry_cfg = MigrationConfig::new("products");
    dry_cfg.dry_run = true;
    dry_cfg.emit_schema = Some(schema_out.clone());
    dry_cfg.quiet = true;

    let dry_report = MigrationEngine::run(connector.as_ref(), None, &dry_cfg).unwrap();
    assert!(dry_report.dry_run);
    assert_eq!(dry_report.partitions_total, 3);
    assert_eq!(dry_report.docs_written, 0);
    let inspect = dry_report.inspect.unwrap();
    assert_eq!(inspect.estimated_rows, Some(30));
    assert_eq!(inspect.schema.vector_dims.get("embedding"), Some(&4));
    assert!(schema_out.is_file());
    let loaded_schema = FieldMappingConfig::load_schema_file(&schema_out).unwrap();
    assert!(loaded_schema.fields.contains_key("headline"));
    assert!(loaded_schema.fields.contains_key("category"));
    assert!(!loaded_schema.fields.contains_key("active"));

    // 2. Full parallel migration.
    let sink = MemorySink::new();
    let mut run_cfg = MigrationConfig::new("products");
    run_cfg.workers = 3;
    run_cfg.batch_size = 7;
    run_cfg.quiet = true;

    let report = MigrationEngine::run(connector.as_ref(), Some(&sink), &run_cfg).unwrap();
    assert_eq!(report.docs_written, 30);
    assert_eq!(report.docs_failed, 0);
    assert_eq!(report.partitions_completed, 3);
    assert_eq!(report.count_verified, Some(true));
    assert_eq!(report.verified_kosha_docs, Some(30));
    assert_eq!(sink.doc_count("products"), 30);

    // Inspect a migrated document for field types, rename, exclusion, null-skip, multi-value tags, and vector.
    let d0 = sink.get_doc("products", "doc-0000").unwrap();
    assert!(d0
        .fields
        .iter()
        .any(|f| f.name == "headline" && f.field_type == FieldType::Text));
    assert!(d0.fields.iter().any(|f| f.name == "category"
        && f.field_type == FieldType::Keyword
        && f.value == "search"));
    assert!(d0
        .fields
        .iter()
        .any(|f| f.name == "views" && f.field_type == FieldType::Integer && f.value == "0"));
    assert!(d0
        .fields
        .iter()
        .any(|f| f.name == "created_at" && f.field_type == FieldType::Date));
    assert_eq!(
        d0.fields.iter().filter(|f| f.name == "tags").count(),
        2,
        "list column should emit two multi-valued Keyword fields"
    );
    assert!(d0
        .fields
        .iter()
        .any(|f| f.name == "embedding" && f.field_type == FieldType::Vector));
    assert!(!d0.fields.iter().any(|f| f.name == "active"));
    assert!(
        !d0.fields.iter().any(|f| f.name == "rating"),
        "null cell on doc-0000 should be omitted"
    );

    let d1 = sink.get_doc("products", "doc-0001").unwrap();
    assert!(d1
        .fields
        .iter()
        .any(|f| f.name == "rating" && f.field_type == FieldType::Float && f.value == "4.5"));
}

#[test]
fn arrow_ipc_connector_migrates_vectors_and_scalars() {
    let tmp = TempDir::new().unwrap();
    let ipc_path = tmp.path().join("shard.arrow");
    let (schema, batch) = build_sample_batch(0, 12);
    {
        let file = File::create(&ipc_path).unwrap();
        let mut writer = IpcFileWriter::try_new(file, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }

    let mapping = FieldMappingConfig {
        id_column: Some("doc_id".into()),
        ..Default::default()
    };
    let connector = build_file_connector(
        FileSourceKind::Arrow,
        ipc_path.to_str().unwrap(),
        mapping,
        None,
    )
    .unwrap();
    let sink = MemorySink::new();
    let mut cfg = MigrationConfig::new("arrow-ns");
    cfg.quiet = true;

    let report = MigrationEngine::run(connector.as_ref(), Some(&sink), &cfg).unwrap();
    assert_eq!(report.docs_written, 12);
    assert_eq!(report.count_verified, Some(true));
    let doc = sink.get_doc("arrow-ns", "doc-0005").unwrap();
    assert!(doc
        .fields
        .iter()
        .any(|f| f.name == "embedding" && f.field_type == FieldType::Vector));
}

#[test]
fn jsonl_dlq_captures_malformed_lines_and_migrates_valid_docs() {
    let tmp = TempDir::new().unwrap();
    let jsonl_path = tmp.path().join("docs.jsonl");
    let dlq_path = tmp.path().join("dlq.jsonl");

    std::fs::write(
        &jsonl_path,
        concat!(
            "{\"id\":\"a1\",\"body\":\"hello world\",\"score\":10,\"vec\":[0.1,0.2,0.3,0.4,0.5,0.6,0.7,0.8]}\n",
            "{not valid json\n",
            "{\"id\":\"\",\"body\":\"empty id should fail\"}\n",
            "{\"id\":\"a2\",\"fields\":[{\"name\":\"body\",\"field_type\":\"Text\",\"value\":\"native doc\"}]}\n",
        ),
    )
    .unwrap();

    let connector = build_file_connector(
        FileSourceKind::Jsonl,
        jsonl_path.to_str().unwrap(),
        FieldMappingConfig::default(),
        None,
    )
    .unwrap();

    // Without DLQ, migration fails fast.
    let sink_fail = MemorySink::new();
    let mut cfg_no_dlq = MigrationConfig::new("jsonl-ns");
    cfg_no_dlq.quiet = true;
    assert!(MigrationEngine::run(connector.as_ref(), Some(&sink_fail), &cfg_no_dlq).is_err());

    // With DLQ, 2 valid docs succeed and 2 malformed records land in DLQ.
    let sink = MemorySink::new();
    let mut cfg = MigrationConfig::new("jsonl-ns");
    cfg.dlq_file = Some(dlq_path.clone());
    cfg.quiet = true;

    let report = MigrationEngine::run(connector.as_ref(), Some(&sink), &cfg).unwrap();
    assert_eq!(report.docs_written, 2);
    assert_eq!(report.docs_failed, 2);
    assert_eq!(report.count_verified, Some(true));
    assert!(sink.get_doc("jsonl-ns", "a1").is_some());
    assert!(sink.get_doc("jsonl-ns", "a2").is_some());

    let dlq_lines: Vec<String> = std::fs::read_to_string(&dlq_path)
        .unwrap()
        .lines()
        .map(String::from)
        .collect();
    assert_eq!(dlq_lines.len(), 2);
    assert!(dlq_lines[0].contains("invalid JSON"));
    assert!(dlq_lines[1].contains("empty/null ID"));
}

#[test]
fn csv_connector_infers_types_and_parses_vectors() {
    let tmp = TempDir::new().unwrap();
    let csv_path = tmp.path().join("items.csv");
    std::fs::write(
        &csv_path,
        "id,name,sku,count,price,in_stock,created,emb\n\
         p1,Desk Lamp,SKU-1,42,19.99,true,2026-12-01T00:00:00Z,\"[0.1,0.2,0.3,0.4,0.5,0.6,0.7,0.8]\"\n\
         p2,Floor Lamp,SKU-2,7,49.50,false,2026-12-02T00:00:00Z,\"[0.8,0.7,0.6,0.5,0.4,0.3,0.2,0.1]\"\n",
    )
    .unwrap();

    let mut mapping = FieldMappingConfig::default();
    mapping.keyword_fields.insert("sku".into());

    let connector = build_file_connector(
        FileSourceKind::Csv,
        csv_path.to_str().unwrap(),
        mapping,
        Some(b','),
    )
    .unwrap();

    let sink = MemorySink::new();
    let mut cfg = MigrationConfig::new("csv-ns");
    cfg.quiet = true;

    let report = MigrationEngine::run(connector.as_ref(), Some(&sink), &cfg).unwrap();
    assert_eq!(report.docs_written, 2);
    assert_eq!(report.count_verified, Some(true));

    let p1 = sink.get_doc("csv-ns", "p1").unwrap();
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "sku" && f.field_type == FieldType::Keyword));
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "count" && f.field_type == FieldType::Integer));
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "price" && f.field_type == FieldType::Float));
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "in_stock" && f.field_type == FieldType::Boolean));
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "created" && f.field_type == FieldType::Date));
    assert!(p1
        .fields
        .iter()
        .any(|f| f.name == "emb" && f.field_type == FieldType::Vector));
}

#[test]
fn checkpoint_resume_recovers_after_mid_run_failure_with_no_missing_docs() {
    let tmp = TempDir::new().unwrap();
    let pq_path = tmp.path().join("big.parquet");
    write_multi_row_group_parquet(&pq_path, 40, 10); // 4 row-group partitions
    let ckpt_path = tmp.path().join("state.ckpt.json");

    let mapping = FieldMappingConfig {
        id_column: Some("doc_id".into()),
        ..Default::default()
    };
    let connector = build_file_connector(
        FileSourceKind::Parquet,
        pq_path.to_str().unwrap(),
        mapping,
        None,
    )
    .unwrap();

    // Run 1: single worker, fails on the 3rd write_batch call (after 2 batches = 10 docs = 1 completed partition).
    let failing_sink = MemorySink::with_fail_after(2);
    let mut cfg1 = MigrationConfig::new("resume-ns");
    cfg1.workers = 1;
    cfg1.batch_size = 5;
    cfg1.checkpoint_file = Some(ckpt_path.clone());
    cfg1.quiet = true;

    let err = MigrationEngine::run(connector.as_ref(), Some(&failing_sink), &cfg1).unwrap_err();
    assert!(err.to_string().contains("simulated mid-run sink failure"));
    assert_eq!(failing_sink.doc_count("resume-ns"), 10);
    assert!(ckpt_path.is_file());

    // Run 2: resume into a sink that already has the first 10 docs; partition 0 is skipped!
    let resumed_sink = MemorySink::new();
    {
        let prev = failing_sink.docs.lock().unwrap().clone();
        *resumed_sink.docs.lock().unwrap() = prev;
    }
    let mut cfg2 = MigrationConfig::new("resume-ns");
    cfg2.workers = 2;
    cfg2.batch_size = 5;
    cfg2.checkpoint_file = Some(ckpt_path);
    cfg2.resume = true;
    cfg2.quiet = true;

    let report = MigrationEngine::run(connector.as_ref(), Some(&resumed_sink), &cfg2).unwrap();
    assert_eq!(report.partitions_skipped_resumed, 1);
    assert_eq!(
        report.docs_written, 30,
        "only remaining 30 docs should be written on resume"
    );
    assert_eq!(resumed_sink.doc_count("resume-ns"), 40);
    assert_eq!(report.count_verified, Some(true));
}

#[test]
fn segment_sprawl_guardrail_throttles_and_warns() {
    let tmp = TempDir::new().unwrap();
    let pq_path = tmp.path().join("sprawl.parquet");
    write_multi_row_group_parquet(&pq_path, 40, 40);

    let mapping = FieldMappingConfig {
        id_column: Some("doc_id".into()),
        ..Default::default()
    };
    let connector = build_file_connector(
        FileSourceKind::Parquet,
        pq_path.to_str().unwrap(),
        mapping,
        None,
    )
    .unwrap();

    let sink = MemorySink::new();
    sink.reported_segments.store(500, Ordering::Relaxed);

    let mut cfg = MigrationConfig::new("sprawl-ns");
    cfg.workers = 1;
    cfg.batch_size = 2; // 20 batches -> triggers stats check at batch 16
    cfg.max_segments_before_throttle = 256;
    cfg.throttle_sleep = Duration::from_millis(1);
    cfg.quiet = true;

    let report = MigrationEngine::run(connector.as_ref(), Some(&sink), &cfg).unwrap();
    assert!(report.sprawl_throttles >= 1);
    assert!(report
        .warnings
        .iter()
        .any(|w| w.contains("kosha-build-segments")));
}
