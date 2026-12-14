//! Integration test for `kosha-build-segments --input-format lancedb` (#965).

use std::fs::{self, File};
use std::process::Command;
use std::sync::Arc;

use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use kosha_migrate::sources::lancedb::{
    encode_lance_manifest, LanceDataFileDef, LanceFragmentDef, LanceManifest,
};
use kosha_segment::SegmentReader;
use parquet::arrow::ArrowWriter;
use tempfile::TempDir;

#[test]
fn builds_valid_segments_from_lancedb_table() {
    let tmp = TempDir::new().unwrap();
    let db_dir = tmp.path().join("my.lancedb");
    let table_dir = db_dir.join("catalog.lance");
    fs::create_dir_all(table_dir.join("_versions")).unwrap();
    fs::create_dir_all(table_dir.join("data")).unwrap();
    let out_dir = tmp.path().join("segments");
    let schema_out = tmp.path().join("inferred-schema.json");

    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("doc_id", DataType::Utf8, false),
        ArrowField::new("title", DataType::Utf8, false),
        ArrowField::new("category", DataType::Utf8, false),
        ArrowField::new("price", DataType::Int64, false),
        ArrowField::new(
            "embedding",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float32, true)),
                4,
            ),
            false,
        ),
    ]));

    let mut fragments = Vec::new();
    for frag_idx in 0..2u64 {
        let start = (frag_idx as usize) * 12;
        let ids = StringArray::from(
            (start..start + 12)
                .map(|i| format!("item-{i:03}"))
                .collect::<Vec<_>>(),
        );
        let titles = StringArray::from(
            (start..start + 12)
                .map(|i| format!("LanceDB offline segment item {i}"))
                .collect::<Vec<_>>(),
        );
        let cats = StringArray::from(
            (start..start + 12)
                .map(|i| if i % 2 == 0 { "books" } else { "hardware" })
                .collect::<Vec<_>>(),
        );
        let prices = Int64Array::from(
            (start..start + 12)
                .map(|i| 15 + (i as i64) * 3)
                .collect::<Vec<_>>(),
        );

        let mut vec_builder = FixedSizeListBuilder::new(Float32Builder::new(), 4);
        for i in start..start + 12 {
            let v = (i as f32 + 1.0) / 30.0;
            vec_builder.values().append_value(v);
            vec_builder.values().append_value(1.0 - v);
            vec_builder.values().append_value(0.5);
            vec_builder.values().append_value(0.25);
            vec_builder.append(true);
        }

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(ids),
                Arc::new(titles),
                Arc::new(cats),
                Arc::new(prices),
                Arc::new(vec_builder.finish()),
            ],
        )
        .unwrap();

        let fname = format!("frag-{frag_idx}.lance");
        let file = File::create(table_dir.join("data").join(&fname)).unwrap();
        let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        fragments.push(LanceFragmentDef {
            id: frag_idx,
            files: vec![LanceDataFileDef {
                path: fname,
                fields: Vec::new(),
            }],
            deletion_file: None,
            physical_rows: 12,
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

    let bin = env!("CARGO_BIN_EXE_kosha-build-segments");
    let status = Command::new(bin)
        .args([
            "--input-format",
            "lancedb",
            "--input-uri",
            db_dir.to_str().unwrap(),
            "--table",
            "catalog",
            "--namespace",
            "catalog",
            "--out-dir",
            out_dir.to_str().unwrap(),
            "--id-column",
            "doc_id",
            "--keyword-field",
            "category",
            "--emit-schema",
            schema_out.to_str().unwrap(),
            "--docs-per-segment",
            "10",
            "--threads",
            "2",
        ])
        .status()
        .expect("spawn kosha-build-segments");
    assert!(
        status.success(),
        "kosha-build-segments exited with {status}"
    );
    assert!(schema_out.is_file());

    // Expect 3 segments: 10 + 10 + 4 = 24 docs.
    let ns_dir = out_dir.join("catalog");
    let mut seg_dirs: Vec<_> = fs::read_dir(&ns_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    seg_dirs.sort();
    assert_eq!(seg_dirs.len(), 3);

    let mut total_docs = 0u64;
    for seg in seg_dirs {
        let reader = SegmentReader::open(seg).expect("open built segment");
        total_docs += reader.doc_count() as u64;
    }
    assert_eq!(total_docs, 24);
}
