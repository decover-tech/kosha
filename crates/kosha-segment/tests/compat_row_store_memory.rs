//! Heap held by the row-shaped compatibility `FilterStore` of a columnar
//! segment (#244) as a query node loads its filter columns one at a time
//! (OS5). The columns cost about a byte per document on disk; the row
//! store holds a `(u32, String)` per entry (32 B tuple + the string's own
//! allocation), was kept for the reader's lifetime outside the segment
//! cache's ledger, and each newly loaded column cloned the whole merged
//! store. Its own test binary so the allocator counter only sees this.

use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};
use kosha_segment::{SegmentReader, SegmentWriter};
use std::collections::BTreeSet;
use std::path::Path;

#[global_allocator]
static ALLOC: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

fn live() -> usize {
    ALLOC.allocated()
}

/// Process-wide high-water mark (`cap` cannot reset it), so the segment is
/// built in a child process and this process only ever reads it.
fn peak() -> usize {
    ALLOC.max_allocated()
}

const FIXTURE_ENV: &str = "KOSHA_OS5_FIXTURE_DIR";

/// Documents per segment in the Haven measurement.
const DOCS: u32 = 284_000;
/// Low-cardinality keyword columns (matterId, isHot, fileType, custodian, ...).
const COLUMNS: u32 = 10;

fn build_fixture(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
    let mut w = SegmentWriter::new(SegmentId("os5".into()), dir.to_path_buf())
        .with_filters_write_version(2);
    for d in 0..DOCS {
        let mut fields = Vec::with_capacity(COLUMNS as usize + 1);
        fields.push(Field::text("body", "x"));
        for c in 0..COLUMNS {
            fields.push(Field::keyword(
                format!("c{c}"),
                format!("v{}", d % (3 + 4 * c)),
            ));
        }
        w.add_document(DocumentId(format!("d{d:06}")), fields);
    }
    w.finalize(Bm25Params::default()).unwrap();
}

/// Builds the fixture when run as the child of
/// [`loading_filter_columns_keeps_no_row_store`]; a no-op otherwise.
#[test]
fn build_fixture_in_child() {
    if let Ok(dir) = std::env::var(FIXTURE_ENV) {
        build_fixture(Path::new(&dir));
    }
}

#[test]
fn loading_filter_columns_keeps_no_row_store() {
    let dir = std::env::temp_dir().join(format!("kosha-os5-row-store-{}", std::process::id()));
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "build_fixture_in_child", "--test-threads", "1"])
        .env(FIXTURE_ENV, &dir)
        .status()
        .unwrap();
    assert!(status.success());
    let file_bytes: u64 = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            let n = e.file_name();
            let n = n.to_string_lossy();
            n.starts_with("filters-") || n == "filters.pack"
        })
        .map(|e| e.metadata().unwrap().len())
        .sum();

    let reader = SegmentReader::open(dir.clone()).unwrap();
    assert!(reader.has_filter_columns());
    let base = live();
    let mut worst_step_peak = 0usize;
    let mut prev_peak = peak();
    for c in 0..COLUMNS {
        let fields: BTreeSet<String> = [format!("c{c}")].into_iter().collect();
        let before = live();
        let store = reader.filter_store_for(&fields).unwrap();
        assert_eq!(store.string_fields[&format!("c{c}")].len(), DOCS as usize);
        let held = live() - before;
        drop(store);
        // The high-water mark moved only if this call went above every
        // earlier one; otherwise this step peaked at most at `prev_peak`.
        let step_peak = peak().max(prev_peak) - before;
        prev_peak = peak();
        worst_step_peak = worst_step_peak.max(step_peak);
        eprintln!(
            "column {:>2}: retained {:>11} B  held during call {:>11} B  step peak {:>11} B",
            c + 1,
            live() - base,
            held,
            step_peak
        );
    }
    let retained = live() - base;
    let entries = DOCS as usize * COLUMNS as usize;
    eprintln!(
        "{COLUMNS} columns x {DOCS} docs: files {file_bytes} B, retained {retained} B \
         ({:.1} B/entry), worst step peak {worst_step_peak} B ({:.1} B per column-entry)",
        retained as f64 / entries as f64,
        worst_step_peak as f64 / DOCS as f64
    );
    // Retained: nothing. The store is built per call and dropped by the
    // caller; columns decoded only for it are not cached (filter evaluation
    // caches its own). A row store kept by the reader would retain
    // >= 32 B per entry (34.4 measured on a2982f74). 256 KiB covers the
    // TOC and allocator noise.
    assert!(
        retained <= 256 * 1024,
        "reader retains {retained} B after {entries} entries were read: a row store is resident"
    );
    // One call's peak is bounded by one column: its decode and the
    // one-column row store handed to the caller (32 B tuple +
    // ~16 B string allocation per entry), never a copy of every column
    // loaded before it.
    assert!(
        worst_step_peak <= DOCS as usize * 80,
        "one column load peaked at {worst_step_peak} B: earlier columns were copied"
    );
    assert_eq!(reader.columnar_row_store_builds(), COLUMNS as u64);
    drop(reader);

    // What `rank_by` keeps instead (kosha-query `rank_by_rows`): the shared
    // decoded columns of `filter_column`, cached for the reader's life and
    // charged by the query node at file size. On this base the decoded form
    // is a u32 doc_seq + u32 ordinal per entry plus the serialized bitmaps
    // (OS3 brings it down to about the file size).
    let reader = SegmentReader::open(dir.clone()).unwrap();
    let base = live();
    for c in 0..COLUMNS {
        reader
            .filter_column(&format!("c{c}"), kosha_core::FilterColumnKind::String)
            .unwrap()
            .unwrap();
    }
    let cached = live() - base;
    eprintln!(
        "decoded column cache after {COLUMNS} columns: {cached} B ({:.1} B/entry; files {file_bytes} B)",
        cached as f64 / entries as f64
    );
    assert!(cached <= entries * 12, "decoded columns hold {cached} B");
    assert_eq!(reader.columnar_row_store_builds(), 0);
    drop(reader);
    let _ = std::fs::remove_dir_all(&dir);
}
