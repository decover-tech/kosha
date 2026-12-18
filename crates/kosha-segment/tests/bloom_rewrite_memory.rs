//! Peak heap of the admin filter-bloom rewrite (`rebuild-filter-blooms`,
//! `SegmentReader::rewrite_filter_blooms`) on a columnar segment. It used
//! to build the row-shaped compatibility `FilterStore` of every column at
//! once — a `(u32, String)` per entry, ~34 B/entry against about a byte on
//! disk — only to hash each string column's distinct values. It now reads
//! one string column at a time and hashes its dictionary. Its own test
//! binary so the allocator counter only sees this.

use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};
use kosha_segment::{SegmentReader, SegmentWriter};
use std::hash::{Hash, Hasher};
use std::path::Path;

#[global_allocator]
static ALLOC: cap::Cap<std::alloc::System> = cap::Cap::new(std::alloc::System, usize::MAX);

const FIXTURE_ENV: &str = "KOSHA_BLOOM_REWRITE_FIXTURE_DIR";

/// Documents per segment in the Haven measurement (as in
/// `compat_row_store_memory`).
const DOCS: u32 = 284_000;
/// Low-cardinality keyword columns, plus one integer column.
const COLUMNS: u32 = 10;

fn build_fixture(dir: &Path) {
    let _ = std::fs::remove_dir_all(dir);
    let mut w = SegmentWriter::new(SegmentId("bloom".into()), dir.to_path_buf())
        .with_filters_write_version(2);
    for d in 0..DOCS {
        let mut fields = Vec::with_capacity(COLUMNS as usize + 2);
        fields.push(Field::text("body", "x"));
        fields.push(Field::integer("n", d as i64));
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
/// [`bloom_rewrite_reads_one_column_at_a_time`]; a no-op otherwise.
#[test]
fn build_fixture_in_child() {
    if let Ok(dir) = std::env::var(FIXTURE_ENV) {
        build_fixture(Path::new(&dir));
    }
}

#[test]
fn bloom_rewrite_reads_one_column_at_a_time() {
    let dir = std::env::temp_dir().join(format!("kosha-bloom-rewrite-{}", std::process::id()));
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "build_fixture_in_child", "--test-threads", "1"])
        .env(FIXTURE_ENV, &dir)
        .status()
        .unwrap();
    assert!(status.success());
    let written = SegmentReader::read_footer(&dir).unwrap();
    assert!(written.filter_columns.is_some());

    let before = ALLOC.allocated();
    // `cap` cannot reset its high-water mark; the fixture was built in a
    // child, so this process has not been above `before` by more than
    // test-harness noise yet.
    let peak_before = ALLOC.max_allocated();
    let footer = SegmentReader::rewrite_filter_blooms(&dir).unwrap();
    let peak = ALLOC.max_allocated().max(peak_before) - before;
    let blooms = footer.filter_blooms.expect("blooms rebuilt");

    // Identity of the rewritten blooms, printed so the same fixture can be
    // compared across commits (the writer's blooms are the reference here).
    let mut names: Vec<&String> = blooms.keys().collect();
    names.sort();
    let mut h = std::collections::hash_map::DefaultHasher::new();
    for name in &names {
        name.hash(&mut h);
        serde_json::to_string(&blooms[*name]).unwrap().hash(&mut h);
    }
    eprintln!(
        "{COLUMNS} string columns x {DOCS} docs: rewrite peak {peak} B ({:.1} B per column-entry, \
         {:.2} B per entry of all columns); blooms hash {:016x}",
        peak as f64 / DOCS as f64,
        peak as f64 / (DOCS as f64 * COLUMNS as f64),
        h.finish()
    );
    // The keyword columns and `body` (text fields get a string column too).
    assert_eq!(names.len(), COLUMNS as usize + 1);
    assert_eq!(Some(&blooms), written.filter_blooms.as_ref());

    // One string column at a time: its decode (u32 doc_seq + u32 ordinal
    // per entry, built by growing vectors, plus its serialized bitmaps),
    // its raw bytes and the footer JSON. MEASURED here: 20.6 B per entry
    // of one column (5.84 MB). The row store of every column was >= 32 B
    // per entry of *all* columns (34.4 B measured on a2982f74: > 100 MB
    // for these 11 columns). 32 B per entry of one column is ~1.5x the
    // measured one-column cost and ~11x under the old peak.
    assert!(
        peak <= DOCS as usize * 32,
        "bloom rewrite peaked at {peak} B: more than one column's rows were resident"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
