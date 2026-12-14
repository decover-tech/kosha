//! Resident heap of a decoded filter column against its encoded size
//! (OS3). A query node charges a loaded column at its file size
//! (`approx_segment_bytes` in kosha-query), so the decoded form must stay
//! close to that size. Haven-shaped segments (284K documents) measured a
//! low-cardinality keyword column at 0.35 MiB on disk and 2.6 MiB in heap:
//! the reader expanded the 1-byte ordinals to `u32` and materialised a
//! `u32` doc_seq per entry that the file never stores. Its own test binary
//! so the allocator counter only sees these columns.

use kosha_core::FilterColumnKind;
use kosha_segment::filter_columns::{
    decode_column, encode_column, FilterColumn, NumericColumn, StringColumn,
};

#[global_allocator]
static ALLOC: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

/// Documents per segment in the Haven measurement.
const DOCS: u32 = 284_000;

struct Measured {
    name: &'static str,
    file: usize,
    heap: usize,
}

/// Encode `column`, then decode it and report the live heap the decoded
/// column keeps (transients of the decode are freed before measuring).
fn measure(name: &'static str, column: FilterColumn) -> Measured {
    let kind = column.kind();
    let bytes = encode_column(&column, DOCS);
    drop(column);
    let base = ALLOC.allocated();
    let decoded = decode_column(&bytes, kind, DOCS, name).unwrap();
    let heap = ALLOC.allocated().saturating_sub(base);
    let m = Measured {
        name,
        file: bytes.len(),
        heap,
    };
    drop(decoded);
    eprintln!(
        "{:<28} file {:>9} B  heap {:>9} B  x{:.2}",
        m.name,
        m.file,
        m.heap,
        m.heap as f64 / m.file as f64
    );
    m
}

fn strings(entries: Vec<(u32, String)>) -> FilterColumn {
    FilterColumn::String(StringColumn::from_entries(&entries).unwrap())
}

#[test]
fn decoded_filter_columns_stay_close_to_their_encoded_size() {
    let mut cases = Vec::new();
    // matterId / isHot / userId: one value per document from a handful.
    cases.push(measure(
        "low-card keyword, dense",
        strings((0..DOCS).map(|d| (d, format!("m{}", d % 3))).collect()),
    ));
    // A keyword only some documents carry (sentAt on emails only).
    cases.push(measure(
        "low-card keyword, sparse",
        strings(
            (0..DOCS)
                .filter(|d| d % 3 != 0)
                .map(|d| (d, format!("t{}", d % 40)))
                .collect(),
        ),
    ));
    // id: unique per document, 3-byte ordinals on disk.
    cases.push(measure(
        "unique keyword, dense",
        strings((0..DOCS).map(|d| (d, format!("{d:08x}"))).collect()),
    ));
    // docBucket / pageNumber / v.
    cases.push(measure(
        "integer, dense",
        FilterColumn::Integer(NumericColumn::from_entries(
            &(0..DOCS).map(|d| (d, (d % 977) as i64)).collect::<Vec<_>>(),
        )),
    ));
    cases.push(measure(
        "float, sparse",
        FilterColumn::Float(NumericColumn::from_entries(
            &(0..DOCS)
                .filter(|d| d % 5 != 0)
                .map(|d| (d, d as f64 / 7.0))
                .collect::<Vec<_>>(),
        )),
    ));
    // Multi-valued: the file stores a doc_seq per entry, so does the heap.
    cases.push(measure(
        "low-card keyword, 2 per doc",
        strings(
            (0..DOCS)
                .flat_map(|d| [(d, format!("a{}", d % 5)), (d, format!("b{}", d % 7))])
                .collect(),
        ),
    ));
    // Fixed slack for the presence bitmap's in-memory containers and Vec
    // headers; everything else must be within 10% of the file.
    const SLACK: usize = 96 * 1024;
    for m in &cases {
        assert!(
            m.heap <= m.file + m.file / 10 + SLACK,
            "{}: decoded column holds {} B of heap for a {} B file (x{:.2})",
            m.name,
            m.heap,
            m.file,
            m.heap as f64 / m.file as f64
        );
    }
    let _ = FilterColumnKind::String;
}
