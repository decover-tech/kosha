//! Resident heap of an open segment's doc index (`doc_store.offsets`) and
//! the latency of the paths that read it: scoring metadata (`doc_meta`),
//! result-page hydration (`page_doc_record`) and the whole-segment scan
//! compaction does (`iter_doc_records`).
//!
//! Builds one Haven-shaped segment (ids `<uuid>:<page>:<seq>`, ~20 chunks
//! per document, zstd doc store with a 64 KiB dictionary as the server
//! writes it) once into `KOSHA_BENCH_DIR` and reuses it, so two builds of
//! this bench (before/after a change) read the identical files. Reports:
//!   - held heap after `SegmentReader::open` (doc store loaded), from a
//!     counting allocator, and the `doc_store.offsets` size;
//!   - `doc_meta` over every document (the scoring path);
//!   - page hydration p50/p99 for pages of 10/100/1000 random documents;
//!   - `iter_doc_records` over the whole segment;
//!   - an FNV-1a digest of every `doc_meta`, `doc_span` and stored record,
//!     which must be identical before and after a change.
//!   - a sort of every document by id through `doc_meta` (the shape of the
//!     score-tie breaks that compare ids across a whole candidate list).
//!
//! Held heap is read two ways: `cap` (net bytes requested) and jemalloc's
//! `stats.allocated` (the server's allocator, which `cap` wraps here).
//! `KOSHA_DOC_IDS_MMAP=1` runs the mapped doc-id mode (G1).
//!
//! ```text
//! KOSHA_BENCH_DOCS=284000 KOSHA_BENCH_DIR=/tmp/kosha-doc-index \
//!   cargo bench -p kosha-segment --bench doc_index_open
//! ```

use std::path::{Path, PathBuf};
use std::time::Instant;

use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};
use kosha_segment::{DocStoreZstdConfig, PageSpans, SegmentReader, SegmentWriter};

#[global_allocator]
static ALLOC: cap::Cap<tikv_jemallocator::Jemalloc> =
    cap::Cap::new(tikv_jemallocator::Jemalloc, usize::MAX);

/// jemalloc's `stats.allocated`, refreshed.
fn jemalloc_allocated() -> usize {
    tikv_jemalloc_ctl::epoch::advance().unwrap();
    tikv_jemalloc_ctl::stats::allocated::read().unwrap()
}

const MIB: f64 = 1024.0 * 1024.0;

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 11
    }
}

fn uuid(rng: &mut Lcg) -> String {
    let (a, b) = (rng.next(), rng.next());
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        a & 0xffff_ffff,
        (a >> 32) & 0xffff,
        b & 0xffff,
        (b >> 16) & 0xffff,
        rng.next() & 0xffff_ffff_ffff
    )
}

fn build(dir: &Path, docs: usize) {
    let mut rng = Lcg(0x5EED);
    let words: Vec<String> = (0..20_000).map(|i| format!("w{i}")).collect();
    let mut w = SegmentWriter::new(SegmentId("bench".into()), dir.to_path_buf())
        .with_doc_store_zstd(Some(DocStoreZstdConfig::default()));
    let mut parent = uuid(&mut rng);
    for i in 0..docs {
        if i % 20 == 0 {
            parent = uuid(&mut rng);
        }
        let (page, seq) = (i % 20 / 4, i % 4);
        let text: Vec<&str> = (0..88)
            .map(|_| words[(rng.next() % 20_000) as usize].as_str())
            .collect();
        w.add_document(
            DocumentId(format!("{parent}:{page}:{seq}")),
            vec![
                Field::text("content", text.join(" ")),
                Field::keyword("documentId", parent.clone()),
                Field::integer("pageNumber", page as i64),
            ],
        );
    }
    w.finalize(Bm25Params::default()).unwrap();
}

fn fnv(h: &mut u64, bytes: &[u8]) {
    for b in bytes {
        *h ^= u64::from(*b);
        *h = h.wrapping_mul(0x100000001b3);
    }
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    sorted[((sorted.len() as f64 - 1.0) * p).round() as usize]
}

fn main() {
    let docs = env_usize("KOSHA_BENCH_DOCS", 284_000);
    let root = std::env::var("KOSHA_BENCH_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("kosha-doc-index-bench"));
    let dir = root.join(format!("seg-{docs}"));
    if !dir.join("footer.json").is_file() {
        let _ = std::fs::remove_dir_all(&dir);
        let t = Instant::now();
        build(&dir, docs);
        println!("built {docs} docs in {:.1}s", t.elapsed().as_secs_f64());
    }
    let offsets = std::fs::metadata(dir.join("doc_store.offsets"))
        .unwrap()
        .len();

    // Held heap: open twice, keep the second; the first warms the page
    // cache and any process-wide lazy statics.
    drop(SegmentReader::open(dir.clone()).unwrap());
    let mut opens = Vec::new();
    let mut held = 0;
    let mut held_je = 0;
    let mut reader = None;
    for _ in 0..5 {
        drop(reader.take());
        let base = ALLOC.allocated();
        let base_je = jemalloc_allocated();
        let t = Instant::now();
        let r = SegmentReader::open(dir.clone()).unwrap();
        opens.push(t.elapsed().as_secs_f64() * 1e3);
        held = ALLOC.allocated() - base;
        held_je = jemalloc_allocated() as i64 - base_je as i64;
        reader = Some(r);
    }
    let reader = reader.unwrap();
    opens.sort_by(f64::total_cmp);
    println!(
        "doc_store.offsets {:.2} MiB on disk; held heap after open {:.2} MiB ({:.1} B/doc); open p50 {:.1} ms",
        offsets as f64 / MIB,
        held as f64 / MIB,
        held as f64 / docs as f64,
        pct(&opens, 0.5)
    );
    println!(
        "held heap (jemalloc stats.allocated) {:.2} MiB; doc index heap {:.2} MiB; mapped {:.2} MiB",
        held_je as f64 / MIB,
        reader.doc_index_heap_bytes() as f64 / MIB,
        kosha_segment::doc_ids_mapped_bytes() as f64 / MIB
    );

    // Scoring path: doc_meta over every doc.
    let mut runs = Vec::new();
    let mut sink = 0u64;
    for _ in 0..5 {
        let t = Instant::now();
        for seq in 0..docs as u32 {
            let m = reader.doc_meta(seq).unwrap();
            sink = sink.wrapping_add(u64::from(m.field_length) + m.doc_id.len() as u64);
        }
        runs.push(t.elapsed().as_secs_f64() * 1e9 / docs as f64);
    }
    runs.sort_by(f64::total_cmp);
    println!(
        "doc_meta all docs: p50 {:.2} ns/doc (sink {sink})",
        pct(&runs, 0.5)
    );

    // Every document sorted by id through doc_meta: the score-tie-break
    // comparator shape (`doc_meta(a).doc_id.cmp(doc_meta(b).doc_id)`).
    let mut runs = Vec::new();
    let mut order: Vec<u32> = Vec::new();
    for _ in 0..3 {
        order = (0..docs as u32).rev().collect();
        let t = Instant::now();
        order.sort_unstable_by(|&a, &b| {
            reader
                .doc_meta(a)
                .unwrap()
                .doc_id
                .cmp(reader.doc_meta(b).unwrap().doc_id)
        });
        runs.push(t.elapsed().as_secs_f64() * 1e3);
    }
    runs.sort_by(f64::total_cmp);
    sink = sink.wrapping_add(u64::from(order[docs / 2]));
    println!(
        "sort all docs by id: p50 {:.1} ms ({:.1} ns/doc)",
        pct(&runs, 0.5),
        pct(&runs, 0.5) * 1e6 / docs as f64
    );
    drop(order);

    // The same sort through `doc_id_bytes`, which the query comparators use.
    let mut runs = Vec::new();
    let mut order: Vec<u32> = Vec::new();
    for _ in 0..3 {
        order = (0..docs as u32).rev().collect();
        let t = Instant::now();
        order.sort_unstable_by(|&a, &b| {
            reader
                .doc_id_bytes(a)
                .unwrap()
                .cmp(reader.doc_id_bytes(b).unwrap())
        });
        runs.push(t.elapsed().as_secs_f64() * 1e3);
    }
    runs.sort_by(f64::total_cmp);
    sink = sink.wrapping_add(u64::from(order[docs / 2]));
    println!(
        "sort all docs by id bytes (query comparators): p50 {:.1} ms ({:.1} ns/doc)",
        pct(&runs, 0.5),
        pct(&runs, 0.5) * 1e6 / docs as f64
    );
    drop(order);

    // Span lookups alone (what hydration adds per document), random order.
    let mut rng = Lcg(7);
    let seqs: Vec<u32> = (0..200_000)
        .map(|_| (rng.next() % docs as u64) as u32)
        .collect();
    let mut runs = Vec::new();
    for _ in 0..5 {
        let t = Instant::now();
        for &s in &seqs {
            sink = sink.wrapping_add(reader.doc_span(s).unwrap().0);
        }
        runs.push(t.elapsed().as_secs_f64() * 1e9 / seqs.len() as f64);
    }
    runs.sort_by(f64::total_cmp);
    println!("doc_span random: p50 {:.1} ns/doc", pct(&runs, 0.5));

    // Page hydration, random docs.
    rng = Lcg(42);
    for page in [10usize, 100, 1000] {
        let iters = (20_000 / page).max(20);
        let mut lat = Vec::with_capacity(iters);
        for _ in 0..iters {
            let seqs: Vec<u32> = (0..page)
                .map(|_| (rng.next() % docs as u64) as u32)
                .collect();
            let t = Instant::now();
            let mut spans = PageSpans::default();
            for &s in &seqs {
                let r = reader
                    .page_doc_record(s, true, &mut spans)
                    .unwrap()
                    .unwrap();
                sink = sink.wrapping_add(r.fields.len() as u64);
            }
            lat.push(t.elapsed().as_secs_f64() * 1e6);
        }
        lat.sort_by(f64::total_cmp);
        println!(
            "page {page:>4}: p50 {:>9.1} us  p99 {:>9.1} us  ({iters} pages)",
            pct(&lat, 0.5),
            pct(&lat, 0.99)
        );
    }

    // Whole-segment scan (compaction / export shape).
    let t = Instant::now();
    let mut n = 0;
    for r in reader.iter_doc_records() {
        sink = sink.wrapping_add(r.unwrap().fields.len() as u64);
        n += 1;
    }
    println!(
        "iter_doc_records: {n} docs in {:.1} ms ({:.2} us/doc)",
        t.elapsed().as_secs_f64() * 1e3,
        t.elapsed().as_secs_f64() * 1e6 / n as f64
    );

    // Digest of everything the doc index answers.
    let mut h = 0xcbf29ce484222325u64;
    for seq in 0..docs as u32 {
        let m = reader.doc_meta(seq).unwrap();
        fnv(&mut h, m.doc_id.as_bytes());
        fnv(&mut h, &m.field_length.to_le_bytes());
        let (off, len) = reader.doc_span(seq).unwrap();
        fnv(&mut h, &off.to_le_bytes());
        fnv(&mut h, &len.to_le_bytes());
    }
    fnv(&mut h, &reader.doc_store_len().unwrap().to_le_bytes());
    for r in reader.iter_doc_records() {
        let r = r.unwrap();
        fnv(&mut h, r.doc_id.0.as_bytes());
        for f in &r.fields {
            fnv(&mut h, f.name.as_bytes());
            fnv(&mut h, f.value.as_bytes());
        }
    }
    println!("digest {h:016x} (sink {sink})");
}
