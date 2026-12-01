//! One segment over a namespace with thousands of distinct fields (#704):
//! log events whose dynamic attributes (`attrs.*`) spread across
//! `KOSHA_BENCH_FIELDS` names, each document carrying a sparse handful.
//! Reports the flush time, `footer.json` and total segment bytes, the time to
//! read the footer and open the segment, RSS growth from holding the open
//! readers, and a `term` filter's evaluation time on one of the fields, so a
//! change to how the footer or filter columns scale with field count shows
//! up as a number. Run with `KOSHA_FILTERS_WRITE_VERSION=2` to measure the
//! columnar filter layout. Same conventions as `sustained_concurrent_flush`
//! (`KOSHA_BENCH_*` knobs, `KOSHA_BENCH_JSON` for a machine-readable report).
//!
//! ```text
//! cargo bench -p kosha-write --bench wide_schema
//! KOSHA_BENCH_FIELDS=10000 KOSHA_FILTERS_WRITE_VERSION=2 \
//!   cargo bench -p kosha-write --bench wide_schema
//! ```

use std::path::{Path, PathBuf};
use std::time::Instant;

use kosha_core::{Document, DocumentId, Field, FilterClause, NamespaceId};
use kosha_segment::SegmentReader;
use kosha_write::Indexer;

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Resident set size from `/proc/self/status`; `None` off Linux.
fn rss_bytes() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("VmRSS:"))?;
    let kb: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb * 1024)
}

fn dir_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .filter_map(|e| e.metadata().ok())
                .filter(|m| m.is_file())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0)
}

/// Field `f` of the namespace: even fields are keywords, odd ones integers,
/// so both filter-column kinds grow with the field count.
fn attr(f: usize, doc: usize) -> Field {
    let name = format!("attrs.f{f:05}");
    if f.is_multiple_of(2) {
        Field::keyword(name, format!("v{}", doc % 17))
    } else {
        Field::integer(name, (doc % 1000) as i64)
    }
}

fn main() {
    let fields = env_usize("KOSHA_BENCH_FIELDS", 5000).max(1);
    let docs = env_usize("KOSHA_BENCH_DOCS", 20_000);
    let fields_per_doc = env_usize("KOSHA_BENCH_FIELDS_PER_DOC", 10).min(fields);
    let opens = env_usize("KOSHA_BENCH_OPENS", 20).max(1);

    let root: PathBuf =
        std::env::temp_dir().join(format!("kosha-bench-wide-schema-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let idx = Indexer::new(root.clone())
        .with_wal(false)
        .with_flush_threshold(usize::MAX)
        .with_max_concurrent_flush_writers(1);
    let ns = NamespaceId("wide".into());
    eprintln!(
        "wide schema: {fields} distinct fields, {docs} docs x {fields_per_doc} fields each, \
         filters_write_version={}",
        std::env::var("KOSHA_FILTERS_WRITE_VERSION").unwrap_or_else(|_| "default".into())
    );

    // Every field is used at least once: document `d` starts at field
    // `d * fields_per_doc`, wrapping around.
    let batch: Vec<Document> = (0..docs)
        .map(|d| {
            let mut doc_fields = vec![
                Field::date_val("@timestamp", format!("2026-12-01T00:00:{:02}Z", d % 60)),
                Field::keyword("service", format!("svc-{}", d % 8)),
                Field::text("message", format!("event {d} from wide schema bench")),
            ];
            doc_fields
                .extend((0..fields_per_doc).map(|i| attr((d * fields_per_doc + i) % fields, d)));
            Document {
                id: DocumentId(format!("d{d}")),
                fields: doc_fields,
            }
        })
        .collect();
    idx.index_documents(ns.clone(), batch).unwrap();
    let t = Instant::now();
    idx.flush_namespace(&ns).unwrap();
    let flush_ms = t.elapsed().as_secs_f64() * 1e3;

    let manifest = idx.manifest(&ns).unwrap();
    assert_eq!(manifest.segments.len(), 1, "expected one segment");
    let seg_dir = manifest.segment_dir(&root, &ns, &manifest.segments[0].segment_id);
    let footer_bytes = std::fs::metadata(seg_dir.join("footer.json")).map_or(0, |m| m.len());
    let segment_bytes = dir_bytes(&seg_dir);

    let t = Instant::now();
    for _ in 0..opens {
        SegmentReader::read_footer(&seg_dir).unwrap();
    }
    let read_footer_ms = t.elapsed().as_secs_f64() * 1e3 / opens as f64;

    let rss_before = rss_bytes();
    let mut open_ms = Vec::with_capacity(opens);
    let mut readers = Vec::with_capacity(opens);
    for _ in 0..opens {
        let t = Instant::now();
        readers.push(SegmentReader::open(seg_dir.clone()).unwrap());
        open_ms.push(t.elapsed().as_secs_f64() * 1e3);
    }
    let rss_after = rss_bytes();
    let rss_per_reader = match (rss_before, rss_after) {
        (Some(before), Some(after)) => Some(after.saturating_sub(before) / opens as u64),
        _ => None,
    };
    open_ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let open_first_ms = open_ms[0];
    let open_p50_ms = open_ms[open_ms.len() / 2];

    let filter: FilterClause = serde_json::from_str(r#"{"term": {"attrs.f00000": "v3"}}"#).unwrap();
    let t = Instant::now();
    let matched = readers[0].evaluate_filter(&filter).unwrap().iter().count();
    let filter_ms = t.elapsed().as_secs_f64() * 1e3;
    drop(readers);

    let mb = |b: u64| b as f64 / (1024.0 * 1024.0);
    println!();
    println!("flush:            {flush_ms:>10.1} ms");
    println!("footer.json:      {:>10.2} MB", mb(footer_bytes));
    println!("segment total:    {:>10.2} MB", mb(segment_bytes));
    println!("read_footer:      {read_footer_ms:>10.2} ms");
    println!("open:             {open_p50_ms:>10.2} ms p50 (fastest {open_first_ms:.2} ms, {opens} opens)");
    println!(
        "rss per reader:   {:>10}",
        rss_per_reader.map_or("n/a".to_string(), |b| format!("{:.2} MB", mb(b)))
    );
    println!("term filter:      {filter_ms:>10.2} ms ({matched} matches)");

    if let Ok(path) = std::env::var("KOSHA_BENCH_JSON") {
        let report = serde_json::json!({
            "schema": 1,
            "config": {
                "fields": fields,
                "docs": docs,
                "fields_per_doc": fields_per_doc,
                "opens": opens,
                "filters_write_version": std::env::var("KOSHA_FILTERS_WRITE_VERSION").ok(),
            },
            "flush_ms": flush_ms,
            "footer_bytes": footer_bytes,
            "segment_bytes": segment_bytes,
            "read_footer_ms": read_footer_ms,
            "open_p50_ms": open_p50_ms,
            "open_fastest_ms": open_first_ms,
            "rss_per_reader_bytes": rss_per_reader,
            "term_filter_ms": filter_ms,
            "term_filter_matches": matched,
        });
        std::fs::write(&path, serde_json::to_string_pretty(&report).unwrap())
            .unwrap_or_else(|e| panic!("write KOSHA_BENCH_JSON={path}: {e}"));
        eprintln!("wrote JSON report to {path}");
    }
    let _ = std::fs::remove_dir_all(&root);
}
