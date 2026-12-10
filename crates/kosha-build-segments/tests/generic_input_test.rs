//! Integration test for `kosha-build-segments --input-format parquet` (#962).

use std::fs::File;
use std::process::Command;
use std::sync::Arc;

use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use kosha_segment::SegmentReader;
use parquet::arrow::ArrowWriter;
use tempfile::TempDir;

#[test]
fn builds_valid_segments_from_arbitrary_parquet_dataset() {
    let tmp = TempDir::new().unwrap();
    let pq_path = tmp.path().join("corpus.parquet");
    let out_dir = tmp.path().join("segments");
    let schema_out = tmp.path().join("inferred-schema.json");

    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("doc_id", DataType::Utf8, false),
        ArrowField::new("title", DataType::Utf8, false),
        ArrowField::new("category", DataType::Utf8, false),
        ArrowField::new("price", DataType::Int64, false),
        ArrowField::new(
            "emb",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float32, true)),
                4,
            ),
            false,
        ),
    ]));

    let ids = StringArray::from((0..25).map(|i| format!("p-{i:03}")).collect::<Vec<_>>());
    let titles = StringArray::from(
        (0..25)
            .map(|i| format!("Rust search engine item {i}"))
            .collect::<Vec<_>>(),
    );
    let cats = StringArray::from(
        (0..25)
            .map(|i| if i % 2 == 0 { "books" } else { "tools" })
            .collect::<Vec<_>>(),
    );
    let prices = Int64Array::from((0..25).map(|i| 10 + i * 5).collect::<Vec<_>>());

    let mut vec_builder = FixedSizeListBuilder::new(Float32Builder::new(), 4);
    for i in 0..25 {
        let v = (i as f32 + 1.0) / 25.0;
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

    let file = File::create(&pq_path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let bin = env!("CARGO_BIN_EXE_kosha-build-segments");
    let status = Command::new(bin)
        .args([
            "--input-format",
            "parquet",
            "--input-uri",
            pq_path.to_str().unwrap(),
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
            "15",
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

    // Expect 2 segments: 15 docs + 10 docs = 25 total.
    let ns_dir = out_dir.join("catalog");
    let mut seg_dirs: Vec<_> = std::fs::read_dir(&ns_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    seg_dirs.sort();
    assert_eq!(seg_dirs.len(), 2);

    let mut total_docs = 0u64;
    for seg in seg_dirs {
        let reader = SegmentReader::open(seg).expect("open built segment");
        total_docs += reader.doc_count() as u64;
    }
    assert_eq!(total_docs, 25);
}
