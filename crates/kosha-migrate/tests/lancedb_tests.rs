//! Automated unit and integration tests for the LanceDB connector (#965):
//! - Multi-table discovery & migration (vectors + text + keywords + scalars + lists + nested structs)
//! - Native Lance binary manifest (`LANC` 16-byte footer + IndexSection) & Lance v2 binary data file (`LANC` 40-byte footer)
//! - Deterministic `_rowid` fallback when `--id-column` is absent
//! - Deletion vector (`_deletions/*.arrow`) filtering
//! - Checkpoint & resume after simulated sink failure
//! - `--from-version V1 --to-version V2` incremental delta sync
//! - S3-compatible (MinIO-style) `s3://` reading via `AWS_ENDPOINT_URL`

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use arrow_array::builder::{
    FixedSizeListBuilder, Float16Builder, Float32Builder, ListBuilder, StringBuilder,
};
use arrow_array::{
    BooleanArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray, StructArray,
    TimestampMillisecondArray, UInt32Array,
};
use arrow_ipc::writer::FileWriter as IpcFileWriter;
use arrow_schema::{DataType, Field as ArrowField, Fields, Schema as ArrowSchema, TimeUnit};
use kosha_core::{Document, FieldType, NamespaceSchema};
use kosha_migrate::sources::lancedb::{
    encode_lance_manifest, LanceDataFileDef, LanceDeletionFileDef, LanceFieldDef, LanceFragmentDef,
    LanceIndexDef, LanceManifest,
};
use kosha_migrate::{
    list_lancedb_tables, FieldMappingConfig, KoshaSink, LanceDbConfig, LanceDbConnector,
    MigrateError, MigrationConfig, MigrationEngine, NamespaceStats, SourceConnector, StructMode,
};
use tempfile::TempDir;

#[derive(Default)]
struct MemorySink {
    schemas: Mutex<BTreeMap<String, Option<NamespaceSchema>>>,
    docs: Mutex<BTreeMap<String, BTreeMap<String, Document>>>,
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

    fn get_schema(&self, ns: &str) -> Option<NamespaceSchema> {
        self.schemas.lock().unwrap().get(ns).cloned().flatten()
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
        Ok(())
    }

    fn namespace_stats(&self, namespace: &str) -> Result<NamespaceStats, MigrateError> {
        Ok(NamespaceStats {
            document_count: self.doc_count(namespace) as u64,
            segment_count: 1,
        })
    }
}

fn write_ipc_file(path: &Path, batch: &RecordBatch) {
    if let Some(p) = path.parent() {
        fs::create_dir_all(p).unwrap();
    }
    let file = File::create(path).unwrap();
    let mut writer = IpcFileWriter::try_new(file, &batch.schema()).unwrap();
    writer.write(batch).unwrap();
    writer.finish().unwrap();
}

fn build_articles_batch(start: usize, count: usize) -> RecordBatch {
    let inner_stats_fields = Fields::from(vec![ArrowField::new("views", DataType::Int64, false)]);
    let meta_fields = Fields::from(vec![
        ArrowField::new("author", DataType::Utf8, false),
        ArrowField::new("stats", DataType::Struct(inner_stats_fields.clone()), false),
    ]);
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("doc_id", DataType::Utf8, false),
        ArrowField::new("body", DataType::Utf8, false),
        ArrowField::new("category", DataType::Utf8, false),
        ArrowField::new("score", DataType::Float64, false),
        ArrowField::new("published", DataType::Boolean, false),
        ArrowField::new("pub_date", DataType::Date32, false),
        ArrowField::new(
            "created_at",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
        ),
        ArrowField::new(
            "tags",
            DataType::List(Arc::new(ArrowField::new("item", DataType::Utf8, true))),
            false,
        ),
        ArrowField::new("meta", DataType::Struct(meta_fields.clone()), false),
        ArrowField::new(
            "embedding",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float32, true)),
                4,
            ),
            false,
        ),
    ]));

    let ids = StringArray::from(
        (start..start + count)
            .map(|i| format!("art-{i:03}"))
            .collect::<Vec<_>>(),
    );
    let bodies = StringArray::from(
        (start..start + count)
            .map(|i| format!("Distributed vector search article {i}"))
            .collect::<Vec<_>>(),
    );
    let cats = StringArray::from(
        (start..start + count)
            .map(|i| if i % 2 == 0 { "systems" } else { "ml" })
            .collect::<Vec<_>>(),
    );
    let scores = Float64Array::from(
        (start..start + count)
            .map(|i| 0.5 + (i as f64) * 0.1)
            .collect::<Vec<_>>(),
    );
    let published = BooleanArray::from(
        (start..start + count)
            .map(|i| i % 2 == 0)
            .collect::<Vec<_>>(),
    );
    let pub_dates = Date32Array::from(
        (start..start + count)
            .map(|i| 20_000 + i as i32)
            .collect::<Vec<_>>(),
    );
    let created_at = TimestampMillisecondArray::from(
        (start..start + count)
            .map(|i| 1_700_000_000_000 + (i as i64) * 1000)
            .collect::<Vec<_>>(),
    )
    .with_timezone("UTC");

    let mut tags = ListBuilder::new(StringBuilder::new());
    for i in start..start + count {
        tags.values().append_value("lance");
        tags.values().append_value(format!("t{}", i % 3));
        tags.append(true);
    }

    let authors = StringArray::from(
        (start..start + count)
            .map(|i| format!("author-{}", i % 4))
            .collect::<Vec<_>>(),
    );
    let views = Int64Array::from(
        (start..start + count)
            .map(|i| (i as i64 + 1) * 100)
            .collect::<Vec<_>>(),
    );
    let stats_struct =
        StructArray::try_new(inner_stats_fields, vec![Arc::new(views)], None).unwrap();
    let meta_struct = StructArray::try_new(
        meta_fields,
        vec![Arc::new(authors), Arc::new(stats_struct)],
        None,
    )
    .unwrap();

    let mut emb = FixedSizeListBuilder::new(Float32Builder::new(), 4);
    for i in start..start + count {
        let f = (i as f32 + 1.0) / 100.0;
        emb.values().append_value(f);
        emb.values().append_value(1.0 - f);
        emb.values().append_value(0.25);
        emb.values().append_value(0.5);
        emb.append(true);
    }

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(ids),
            Arc::new(bodies),
            Arc::new(cats),
            Arc::new(scores),
            Arc::new(published),
            Arc::new(pub_dates),
            Arc::new(created_at),
            Arc::new(tags.finish()),
            Arc::new(meta_struct),
            Arc::new(emb.finish()),
        ],
    )
    .unwrap()
}

fn build_products_f16_batch(count: usize) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("name", DataType::Utf8, false),
        ArrowField::new("price", DataType::Int64, false),
        ArrowField::new(
            "vec_f16",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float16, true)),
                4,
            ),
            false,
        ),
    ]));
    let names = StringArray::from(
        (0..count)
            .map(|i| format!("Widget {i}"))
            .collect::<Vec<_>>(),
    );
    let prices = Int64Array::from((0..count).map(|i| (i as i64 + 1) * 25).collect::<Vec<_>>());
    let mut emb = FixedSizeListBuilder::new(Float16Builder::new(), 4);
    for i in 0..count {
        let f = (i as f32 + 1.0) / 10.0;
        for v in [f, 0.5, 0.25, 0.125] {
            emb.values().append_value(
                <arrow_array::types::Float16Type as arrow_array::ArrowPrimitiveType>::Native::from_f32(v),
            );
        }
        emb.append(true);
    }
    RecordBatch::try_new(
        schema,
        vec![Arc::new(names), Arc::new(prices), Arc::new(emb.finish())],
    )
    .unwrap()
}

#[test]
fn multi_table_lancedb_migration_with_structs_lists_f16_and_index_metadata() {
    let tmp = TempDir::new().unwrap();
    let db_dir = tmp.path().join("my.lancedb");

    // Table 1: articles.lance (2 fragments, FTS index on body, L2 vector index on embedding)
    let art_dir = db_dir.join("articles.lance");
    let b0 = build_articles_batch(0, 6);
    let b1 = build_articles_batch(6, 4);
    write_ipc_file(&art_dir.join("data/frag0.lance"), &b0);
    write_ipc_file(&art_dir.join("data/frag1.lance"), &b1);

    let art_manifest = LanceManifest {
        version: 1,
        fields: Vec::new(),
        fragments: vec![
            LanceFragmentDef {
                id: 0,
                files: vec![LanceDataFileDef {
                    path: "frag0.lance".into(),
                    fields: Vec::new(),
                }],
                deletion_file: None,
                physical_rows: 6,
            },
            LanceFragmentDef {
                id: 1,
                files: vec![LanceDataFileDef {
                    path: "frag1.lance".into(),
                    fields: Vec::new(),
                }],
                deletion_file: None,
                physical_rows: 4,
            },
        ],
        indices: vec![
            LanceIndexDef {
                name: "body_fts_idx".into(),
                fields: vec![1], // "body"
                is_fts: true,
                is_vector: false,
                metric: None,
            },
            LanceIndexDef {
                name: "embedding_ivf_pq".into(),
                fields: vec![9], // "embedding"
                is_fts: false,
                is_vector: true,
                metric: Some("l2".into()),
            },
        ],
    };
    fs::create_dir_all(art_dir.join("_versions")).unwrap();
    fs::write(
        art_dir.join("_versions/1.manifest"),
        encode_lance_manifest(&art_manifest),
    )
    .unwrap();

    // Table 2: products.lance (no ID column -> deterministic _rowid fallback, Float16 vectors)
    let prod_dir = db_dir.join("products.lance");
    let pb = build_products_f16_batch(5);
    write_ipc_file(&prod_dir.join("data/p0.lance"), &pb);
    let prod_manifest = LanceManifest {
        version: 1,
        fields: Vec::new(),
        fragments: vec![LanceFragmentDef {
            id: 2,
            files: vec![LanceDataFileDef {
                path: "p0.lance".into(),
                fields: Vec::new(),
            }],
            deletion_file: None,
            physical_rows: 5,
        }],
        indices: Vec::new(),
    };
    fs::create_dir_all(prod_dir.join("_versions")).unwrap();
    fs::write(
        prod_dir.join("_versions/1.manifest"),
        encode_lance_manifest(&prod_manifest),
    )
    .unwrap();

    // 1. Enumerate tables
    let tables = list_lancedb_tables(db_dir.to_str().unwrap(), &LanceDbConfig::default()).unwrap();
    assert_eq!(tables, vec!["articles", "products"]);

    // 2. Migrate articles with Flatten struct mode
    let sink = MemorySink::new();
    let art_mapping = FieldMappingConfig {
        id_column: Some("doc_id".into()),
        ..Default::default()
    };
    let art_conn = LanceDbConnector::new(
        db_dir.to_str().unwrap(),
        LanceDbConfig {
            table: Some("articles".into()),
            struct_mode: StructMode::Flatten,
            ..Default::default()
        },
        art_mapping,
    )
    .unwrap();

    let inspect = art_conn.inspect().unwrap();
    assert_eq!(inspect.schema.vector_dims.get("embedding"), Some(&4));
    // FTS index on body -> body=Text, non-FTS category=Keyword
    let body_info = inspect
        .fields
        .iter()
        .find(|f| f.target_name == "body")
        .unwrap();
    assert_eq!(body_info.kosha_type, FieldType::Text);
    let cat_info = inspect
        .fields
        .iter()
        .find(|f| f.target_name == "category")
        .unwrap();
    assert_eq!(cat_info.kosha_type, FieldType::Keyword);
    // Nested structs flattened to dotted names
    assert!(inspect
        .fields
        .iter()
        .any(|f| f.target_name == "meta.author"));
    assert!(inspect
        .fields
        .iter()
        .any(|f| f.target_name == "meta.stats.views"));
    // L2 metric detected and surfaced as compatibility warning
    assert!(inspect.warnings.iter().any(|w| w.contains("metric=l2")));

    let report =
        MigrationEngine::run(&art_conn, Some(&sink), &MigrationConfig::new("articles")).unwrap();
    assert_eq!(report.docs_written, 10);
    assert_eq!(report.count_verified, Some(true));
    assert_eq!(sink.doc_count("articles"), 10);

    let d0 = sink.get_doc("articles", "art-000").unwrap();
    assert!(d0
        .fields
        .iter()
        .any(|f| f.name == "meta.author" && f.value == "author-0"));
    assert!(d0
        .fields
        .iter()
        .any(|f| f.name == "meta.stats.views" && f.value == "100"));
    assert_eq!(
        d0.fields.iter().filter(|f| f.name == "tags").count(),
        2,
        "list elements should expand to multi-valued fields"
    );
    assert!(d0
        .fields
        .iter()
        .any(|f| f.name == "embedding" && f.field_type == FieldType::Vector));

    // 3. Migrate products (no ID column -> deterministic _rowid = (2 << 32) | row_idx, Float16 vectors)
    let prod_conn = LanceDbConnector::new(
        db_dir.to_str().unwrap(),
        LanceDbConfig {
            table: Some("products".into()),
            metric: Some("cosine".into()),
            ..Default::default()
        },
        FieldMappingConfig::default(),
    )
    .unwrap();
    let prod_report =
        MigrationEngine::run(&prod_conn, Some(&sink), &MigrationConfig::new("products")).unwrap();
    assert_eq!(prod_report.docs_written, 5);
    assert_eq!(sink.doc_count("products"), 5);
    assert_eq!(
        sink.get_schema("products")
            .unwrap()
            .vector_dims
            .get("vec_f16"),
        Some(&4)
    );
    let expected_first_rowid = (2u64 << 32).to_string();
    assert!(
        sink.get_doc("products", &expected_first_rowid).is_some(),
        "expected deterministic Lance _rowid {expected_first_rowid}"
    );
}

#[test]
fn lancedb_version_diff_incremental_sync_and_deletions() {
    let tmp = TempDir::new().unwrap();
    let table_dir = tmp.path().join("events.lance");
    fs::create_dir_all(table_dir.join("_versions")).unwrap();
    fs::create_dir_all(table_dir.join("_deletions")).unwrap();

    // Version 1: fragment 0 with 8 rows
    let b0 = build_articles_batch(0, 8);
    write_ipc_file(&table_dir.join("data/f0.lance"), &b0);
    let v1 = LanceManifest {
        version: 1,
        fields: Vec::new(),
        fragments: vec![LanceFragmentDef {
            id: 0,
            files: vec![LanceDataFileDef {
                path: "f0.lance".into(),
                fields: Vec::new(),
            }],
            deletion_file: None,
            physical_rows: 8,
        }],
        indices: Vec::new(),
    };
    fs::write(
        table_dir.join("_versions/1.manifest"),
        encode_lance_manifest(&v1),
    )
    .unwrap();

    // Version 2: fragment 0 has 1 deleted row (row offset 3) + new fragment 1 with 4 rows (1 deleted: row offset 1)
    let b1 = build_articles_batch(8, 4);
    write_ipc_file(&table_dir.join("data/f1.lance"), &b1);

    let del_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "row_id",
        DataType::UInt32,
        false,
    )]));
    let del0 = RecordBatch::try_new(
        Arc::clone(&del_schema),
        vec![Arc::new(UInt32Array::from(vec![3u32]))],
    )
    .unwrap();
    write_ipc_file(&table_dir.join("_deletions/0-2-1.arrow"), &del0);

    let del1 =
        RecordBatch::try_new(del_schema, vec![Arc::new(UInt32Array::from(vec![1u32]))]).unwrap();
    write_ipc_file(&table_dir.join("_deletions/1-2-1.arrow"), &del1);

    let v2 = LanceManifest {
        version: 2,
        fields: Vec::new(),
        fragments: vec![
            LanceFragmentDef {
                id: 0,
                files: vec![LanceDataFileDef {
                    path: "f0.lance".into(),
                    fields: Vec::new(),
                }],
                deletion_file: Some(LanceDeletionFileDef {
                    file_type: 0,
                    read_version: 2,
                    id: 1,
                    num_deleted_rows: 1,
                }),
                physical_rows: 8,
            },
            LanceFragmentDef {
                id: 1,
                files: vec![LanceDataFileDef {
                    path: "f1.lance".into(),
                    fields: Vec::new(),
                }],
                deletion_file: Some(LanceDeletionFileDef {
                    file_type: 0,
                    read_version: 2,
                    id: 1,
                    num_deleted_rows: 1,
                }),
                physical_rows: 4,
            },
        ],
        indices: Vec::new(),
    };
    fs::write(
        table_dir.join("_versions/2.manifest"),
        encode_lance_manifest(&v2),
    )
    .unwrap();

    let sink = MemorySink::new();
    let mapping = FieldMappingConfig {
        id_column: Some("doc_id".into()),
        ..Default::default()
    };

    // Step 1: Initial snapshot at version 1 -> 8 rows
    let conn_v1 = LanceDbConnector::new(
        table_dir.to_str().unwrap(),
        LanceDbConfig {
            to_version: Some(1),
            ..Default::default()
        },
        mapping.clone(),
    )
    .unwrap();
    let r1 = MigrationEngine::run(&conn_v1, Some(&sink), &MigrationConfig::new("events")).unwrap();
    assert_eq!(r1.docs_written, 8);
    assert_eq!(sink.doc_count("events"), 8);

    // Step 2: Incremental delta sync from version 1 -> 2
    // Only fragment 1 is streamed, minus its 1 deleted row (art-009) = 3 delta docs!
    let conn_delta = LanceDbConnector::new(
        table_dir.to_str().unwrap(),
        LanceDbConfig {
            from_version: Some(1),
            to_version: Some(2),
            ..Default::default()
        },
        mapping.clone(),
    )
    .unwrap();
    let mut delta_cfg = MigrationConfig::new("events");
    delta_cfg.allow_extra = true;
    let r2 = MigrationEngine::run(&conn_delta, Some(&sink), &delta_cfg).unwrap();
    assert_eq!(
        r2.partitions_total, 1,
        "unchanged fragment 0 must be skipped"
    );
    assert_eq!(
        r2.docs_written, 3,
        "only 3 non-deleted delta rows from fragment 1"
    );
    assert!(sink.get_doc("events", "art-008").is_some());
    assert!(
        sink.get_doc("events", "art-009").is_none(),
        "row 1 in frag 1 was deleted"
    );
    assert!(sink.get_doc("events", "art-010").is_some());
    assert!(sink.get_doc("events", "art-011").is_some());
    assert!(
        r2.warnings.iter().any(|w| w.contains("deleted row")),
        "should warn about deletions between v1 and v2"
    );
    assert_eq!(sink.doc_count("events"), 11);

    // Step 3: No-op delta sync v2 -> v2 streams 0 rows
    let conn_noop = LanceDbConnector::new(
        table_dir.to_str().unwrap(),
        LanceDbConfig {
            from_version: Some(2),
            to_version: Some(2),
            ..Default::default()
        },
        mapping,
    )
    .unwrap();
    let r3 = MigrationEngine::run(&conn_noop, Some(&sink), &delta_cfg).unwrap();
    assert_eq!(r3.partitions_total, 0);
    assert_eq!(r3.docs_written, 0);
}

#[test]
fn lancedb_checkpoint_and_resume_across_fragments() {
    let tmp = TempDir::new().unwrap();
    let table_dir = tmp.path().join("resumable.lance");
    fs::create_dir_all(table_dir.join("_versions")).unwrap();

    let mut fragments = Vec::new();
    for f in 0..3u64 {
        let batch = build_articles_batch((f as usize) * 5, 5);
        let fname = format!("f{f}.lance");
        write_ipc_file(&table_dir.join("data").join(&fname), &batch);
        fragments.push(LanceFragmentDef {
            id: f,
            files: vec![LanceDataFileDef {
                path: fname,
                fields: Vec::new(),
            }],
            deletion_file: None,
            physical_rows: 5,
        });
    }
    let manifest = LanceManifest {
        version: 1,
        fields: Vec::new(),
        fragments,
        indices: Vec::new(),
    };
    fs::write(
        table_dir.join("_versions/1.manifest"),
        encode_lance_manifest(&manifest),
    )
    .unwrap();

    let ckpt = tmp.path().join("lance.ckpt.json");
    let mapping = FieldMappingConfig {
        id_column: Some("doc_id".into()),
        ..Default::default()
    };
    let conn = LanceDbConnector::new(
        table_dir.to_str().unwrap(),
        LanceDbConfig::default(),
        mapping,
    )
    .unwrap();

    // First run fails after 1 write batch (batch_size=5 -> completes frag 0, fails on frag 1)
    let failing_sink = MemorySink::with_fail_after(1);
    let mut cfg = MigrationConfig::new("resumable");
    cfg.workers = 1;
    cfg.batch_size = 5;
    cfg.checkpoint_file = Some(ckpt.clone());
    let err = MigrationEngine::run(&conn, Some(&failing_sink), &cfg);
    assert!(err.is_err());
    assert_eq!(failing_sink.doc_count("resumable"), 5);

    // Resume on a healthy sink (seeded with already-written docs from run 1)
    let resume_sink = MemorySink::new();
    {
        let prev = failing_sink.docs.lock().unwrap().clone();
        *resume_sink.docs.lock().unwrap() = prev;
    }
    cfg.resume = true;
    let report = MigrationEngine::run(&conn, Some(&resume_sink), &cfg).unwrap();
    assert_eq!(report.partitions_skipped_resumed, 1);
    assert_eq!(report.docs_written, 10);
    assert_eq!(resume_sink.doc_count("resumable"), 15);
}

#[test]
fn lancedb_native_v2_binary_file_and_struct_json_mode() {
    let tmp = TempDir::new().unwrap();
    let table_dir = tmp.path().join("v2native.lance");
    fs::create_dir_all(table_dir.join("_versions")).unwrap();
    fs::create_dir_all(table_dir.join("data")).unwrap();

    // Build a genuine Lance v2 binary data file (40-byte footer ending with "LANC")
    // with 2 columns: id (int64) and vec (fixed_size_list<float32, 2>)
    let mut file = Vec::new();
    // Column 0 buffer: 3 int64 values [10, 20, 30]
    let c0_off = file.len() as u64;
    for v in [10i64, 20, 30] {
        file.extend_from_slice(&v.to_le_bytes());
    }
    let c0_len = file.len() as u64 - c0_off;

    // Column 1 buffer: 3 x 2 float32 values
    let c1_off = file.len() as u64;
    for v in [1.0f32, 0.0, 0.0, 1.0, 0.5, 0.5] {
        file.extend_from_slice(&v.to_le_bytes());
    }
    let c1_len = file.len() as u64 - c1_off;

    fn varint(out: &mut Vec<u8>, mut v: u64) {
        loop {
            let mut b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            out.push(b);
            if v == 0 {
                break;
            }
        }
    }
    fn page_proto(off: u64, sz: u64, len: u64) -> Vec<u8> {
        let mut p = Vec::new();
        p.push(1 << 3);
        varint(&mut p, off);
        p.push(2 << 3);
        varint(&mut p, sz);
        p.push(3 << 3);
        varint(&mut p, len);
        let mut col = Vec::new();
        col.push((2 << 3) | 2);
        varint(&mut col, p.len() as u64);
        col.extend_from_slice(&p);
        col
    }

    let col_meta_start = file.len() as u64;
    let cm0 = page_proto(c0_off, c0_len, 3);
    let cm0_pos = file.len() as u64;
    file.extend_from_slice(&cm0);

    let cm1 = page_proto(c1_off, c1_len, 3);
    let cm1_pos = file.len() as u64;
    file.extend_from_slice(&cm1);

    let col_meta_offsets_start = file.len() as u64;
    file.extend_from_slice(&cm0_pos.to_le_bytes());
    file.extend_from_slice(&(cm0.len() as u64).to_le_bytes());
    file.extend_from_slice(&cm1_pos.to_le_bytes());
    file.extend_from_slice(&(cm1.len() as u64).to_le_bytes());

    let global_buff_offsets_start = file.len() as u64;
    // 40-byte Lance v2 footer
    file.extend_from_slice(&col_meta_start.to_le_bytes());
    file.extend_from_slice(&col_meta_offsets_start.to_le_bytes());
    file.extend_from_slice(&global_buff_offsets_start.to_le_bytes());
    file.extend_from_slice(&0u32.to_le_bytes()); // num_global_buffers
    file.extend_from_slice(&2u32.to_le_bytes()); // num_columns
    file.extend_from_slice(&2u16.to_le_bytes()); // major
    file.extend_from_slice(&0u16.to_le_bytes()); // minor
    file.extend_from_slice(b"LANC");

    fs::write(table_dir.join("data/v2.lance"), &file).unwrap();

    let manifest = LanceManifest {
        version: 1,
        fields: vec![
            LanceFieldDef {
                id: 0,
                parent_id: -1,
                name: "id".into(),
                logical_type: "int64".into(),
                nullable: false,
                metadata: BTreeMap::new(),
            },
            LanceFieldDef {
                id: 1,
                parent_id: -1,
                name: "vec".into(),
                logical_type: "fixed_size_list:2".into(),
                nullable: false,
                metadata: BTreeMap::new(),
            },
            LanceFieldDef {
                id: 2,
                parent_id: 1,
                name: "item".into(),
                logical_type: "float".into(),
                nullable: false,
                metadata: BTreeMap::new(),
            },
        ],
        fragments: vec![LanceFragmentDef {
            id: 0,
            files: vec![LanceDataFileDef {
                path: "v2.lance".into(),
                fields: vec![0, 1],
            }],
            deletion_file: None,
            physical_rows: 3,
        }],
        indices: Vec::new(),
    };
    fs::write(
        table_dir.join("_versions/1.manifest"),
        encode_lance_manifest(&manifest),
    )
    .unwrap();

    let conn = LanceDbConnector::new(
        table_dir.to_str().unwrap(),
        LanceDbConfig {
            struct_mode: StructMode::Json,
            ..Default::default()
        },
        FieldMappingConfig::default(),
    )
    .unwrap();
    let sink = MemorySink::new();
    let report =
        MigrationEngine::run(&conn, Some(&sink), &MigrationConfig::new("v2native")).unwrap();
    assert_eq!(report.docs_written, 3);
    assert!(sink.get_doc("v2native", "10").is_some());
    assert!(sink.get_doc("v2native", "20").is_some());
    assert!(sink.get_doc("v2native", "30").is_some());
}

#[test]
fn lancedb_s3_compatible_endpoint_migration() {
    // Prepare a real Lance table in memory as S3 objects under bucket "lance-bucket"
    let tmp = TempDir::new().unwrap();
    let batch = build_articles_batch(0, 4);
    let ipc_path = tmp.path().join("f0.lance");
    write_ipc_file(&ipc_path, &batch);
    let ipc_bytes = fs::read(&ipc_path).unwrap();
    let manifest_bytes = encode_lance_manifest(&LanceManifest {
        version: 1,
        fields: Vec::new(),
        fragments: vec![LanceFragmentDef {
            id: 0,
            files: vec![LanceDataFileDef {
                path: "f0.lance".into(),
                fields: Vec::new(),
            }],
            deletion_file: None,
            physical_rows: 4,
        }],
        indices: Vec::new(),
    });

    let mut objects: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    objects.insert(
        "db/articles.lance/_versions/1.manifest".into(),
        manifest_bytes,
    );
    objects.insert("db/articles.lance/data/f0.lance".into(), ipc_bytes);

    // Spawn a minimal S3-compatible HTTP server (ListObjectsV2 + GetObject)
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let objects = Arc::new(objects);
    let objs_bg = Arc::clone(&objects);

    let server = thread::spawn(move || {
        while !stop_bg.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let mut buf = [0u8; 4096];
                    let n = stream.read(&mut buf).unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    let target = first_line.split_whitespace().nth(1).unwrap_or("/");
                    let (path_part, query_part) = target.split_once('?').unwrap_or((target, ""));

                    if query_part.contains("list-type=2") {
                        let prefix = query_part
                            .split('&')
                            .find_map(|kv| kv.strip_prefix("prefix="))
                            .map(|v| urlencoding::decode(v).unwrap_or_default().into_owned())
                            .unwrap_or_default();
                        let mut contents = String::new();
                        for (k, v) in objs_bg.iter() {
                            if k.starts_with(&prefix) {
                                contents.push_str(&format!(
                                    "<Contents><Key>{k}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>\"0\"</ETag><Size>{}</Size></Contents>",
                                    v.len()
                                ));
                            }
                        }
                        let xml = format!(
                            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>lance-bucket</Name><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"
                        );
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            xml.len(),
                            xml
                        );
                        let _ = stream.write_all(resp.as_bytes());
                    } else {
                        // Path-style or virtual-host style: strip leading /lance-bucket/ or /
                        let key = path_part
                            .trim_start_matches('/')
                            .strip_prefix("lance-bucket/")
                            .unwrap_or_else(|| path_part.trim_start_matches('/'));
                        if let Some(data) = objs_bg.get(key) {
                            let hdr = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"0\"\r\nConnection: close\r\n\r\n",
                                data.len()
                            );
                            let _ = stream.write_all(hdr.as_bytes());
                            let _ = stream.write_all(data);
                        } else {
                            let _ = stream.write_all(
                                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            );
                        }
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });

    std::env::set_var("AWS_ENDPOINT_URL", format!("http://{addr}"));
    std::env::set_var("AWS_ACCESS_KEY_ID", "test");
    std::env::set_var("AWS_SECRET_ACCESS_KEY", "test");
    std::env::set_var("AWS_REGION", "us-east-1");
    std::env::set_var("AWS_S3_ADDRESSING_STYLE", "path");

    let tables = list_lancedb_tables("s3://lance-bucket/db", &LanceDbConfig::default()).unwrap();
    assert_eq!(tables, vec!["articles"]);

    let conn = LanceDbConnector::new(
        "s3://lance-bucket/db",
        LanceDbConfig {
            table: Some("articles".into()),
            ..Default::default()
        },
        FieldMappingConfig {
            id_column: Some("doc_id".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let sink = MemorySink::new();
    let report =
        MigrationEngine::run(&conn, Some(&sink), &MigrationConfig::new("s3-articles")).unwrap();
    assert_eq!(report.docs_written, 4);
    assert_eq!(sink.doc_count("s3-articles"), 4);

    stop.store(true, Ordering::Relaxed);
    let _ = server.join();
}
