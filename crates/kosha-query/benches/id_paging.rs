//! Keyset paging in `_id` order over a few large, fully overlapping
//! segments: the shape a client walking a namespace page by page sends
//! (the turbopuffer port's `iter_rows`: `filter: id > cursor`, `sort: _id
//! asc`; an OpenSearch client: `search_after: [cursor]`, `sort: _id asc`).
//!
//! Each segment holds random ids, so every segment spans the whole id
//! space and no range pruning can drop one. Reports the warm per-page wall
//! time at several positions of the walk (first page, middle, near the
//! end): work proportional to the rows still ahead of the cursor shows as
//! a first page much slower than the last.
//!
//! Run:
//! ```text
//! KOSHA_BENCH_SEGS=5 KOSHA_BENCH_DOCS=2000000 KOSHA_BENCH_PAGE=10000 \
//!   cargo bench -p kosha-query --bench id_paging
//! ```

use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use kosha_core::{
    Bm25Params, DocumentId, Field, Manifest, ManifestEntry, NamespaceId, SearchQuery, SegmentId,
};
use kosha_query::Searcher;
use kosha_segment::SegmentWriter;

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn median_ms(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

/// splitmix64: a fixed pseudo-random id per (segment, doc).
fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn id_of(s: usize, d: usize) -> String {
    format!("{:016x}", mix(((s as u64) << 32) | d as u64))
}

fn build(work: &Path, ns: &NamespaceId, segs: usize, docs: usize) -> Manifest {
    let mut entries = Vec::with_capacity(segs);
    let marker = work.join(format!("built-v2-{segs}x{docs}"));
    let reuse = marker.exists();
    if !reuse {
        let _ = std::fs::remove_dir_all(work);
    }
    for s in 0..segs {
        let seg_id = SegmentId(format!("s{s}"));
        if !reuse {
            let t = Instant::now();
            let seg_dir = work.join(&ns.0).join(&seg_id.0);
            // Columnar filters, as prod writes them (`KOSHA_FILTERS_WRITE_VERSION=2`).
            let mut w = SegmentWriter::new(seg_id.clone(), seg_dir).with_filters_write_version(2);
            for d in 0..docs {
                let id = id_of(s, d);
                w.add_document(
                    DocumentId(id.clone()),
                    vec![
                        Field::keyword("id", id),
                        Field::integer("v", (d % 1000) as i64),
                    ],
                );
            }
            w.finalize(Bm25Params::default()).unwrap();
            eprintln!(
                "  built s{s}: {docs} docs in {:.1}s",
                t.elapsed().as_secs_f64()
            );
        }
        entries.push(ManifestEntry {
            segment_id: seg_id,
            doc_count: docs as u32,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
    }
    if !reuse {
        std::fs::write(&marker, b"").unwrap();
    }
    Manifest {
        version: 1,
        segments: entries,
        ..Default::default()
    }
}

fn query(shape: &str, cursor: Option<&str>, page: usize) -> SearchQuery {
    let mut body = serde_json::json!({
        "query_text": "",
        "max_results": page,
        "source_includes": ["id"],
        "sort": [{"_id": {"order": "asc"}}],
    });
    match (shape, cursor) {
        ("filter", Some(c)) => body["filter"] = serde_json::json!({"range": {"id": {"gt": c}}}),
        ("search_after", Some(c)) => {
            body["filter"] = serde_json::json!({"match_all": {}});
            body["search_after"] = serde_json::json!([c]);
        }
        _ => body["filter"] = serde_json::json!({"match_all": {}}),
    }
    serde_json::from_value(body).unwrap()
}

/// `doc_read::seek_id`'s body before (`seek`) and after (`ids`).
fn get_query(shape: &str, id: &str) -> SearchQuery {
    let body = if shape == "seek" {
        serde_json::json!({"query_text": "", "max_results": 1,
            "filter": {"match_all": {}}, "sort": [{"_id": {"order": "desc"}}],
            "search_after": [format!("{id}\0")], "source_includes": ["id"]})
    } else {
        serde_json::json!({"query_text": "", "max_results": 1,
            "filter": {"ids": {"values": [id]}}, "source_includes": ["id"]})
    };
    serde_json::from_value(body).unwrap()
}

fn main() {
    let segs = env_usize("KOSHA_BENCH_SEGS", 5);
    let docs = env_usize("KOSHA_BENCH_DOCS", 200_000);
    let page = env_usize("KOSHA_BENCH_PAGE", 10_000);
    let iters = env_usize("KOSHA_BENCH_ITERS", 5);
    let work = std::env::temp_dir().join("kosha-bench-id-paging");
    let ns = NamespaceId("bench".into());
    let manifest = build(&work, &ns, segs, docs);
    let total = segs * docs;
    let mut all: Vec<String> = (0..segs)
        .flat_map(|s| (0..docs).map(move |d| id_of(s, d)))
        .collect();
    all.sort_unstable();
    println!("\n  {segs} segs x {docs} docs = {total} rows, page = {page}");
    // `KOSHA_BENCH_GET=1`: get by id only (`doc_read::seek_id`'s old body,
    // a `search_after` seek, and its new `ids` filter), warm, 200 random
    // ids each.
    if std::env::var("KOSHA_BENCH_GET").is_ok_and(|v| v == "1") {
        let searcher = Searcher::new(work.clone());
        let t = Instant::now();
        searcher
            .search(&ns, &manifest, &get_query("ids", &all[0]), None)
            .unwrap();
        println!(
            "    cold first get (segment opens): {:.1} ms",
            t.elapsed().as_secs_f64() * 1e3
        );
        // Gets use an id column only once an `id` range page has loaded
        // and verified it (a get never loads or checks one): first without
        // (the general path), then after one such page.
        for (phase, shape) in [
            ("cold", "seek"),
            ("cold", "ids"),
            ("paged", "seek"),
            ("paged", "ids"),
        ] {
            if phase == "paged" && shape == "seek" {
                let page: SearchQuery = serde_json::from_value(serde_json::json!({
                    "query_text": "", "max_results": 1, "sort": [{"_id": {"order": "asc"}}],
                    "filter": {"range": {"id": {"gt": ""}}}}))
                .unwrap();
                let t = Instant::now();
                searcher.search(&ns, &manifest, &page, None).unwrap();
                println!(
                    "    first id page (column load + check): {:.1} ms",
                    t.elapsed().as_secs_f64() * 1e3
                );
            }
            let mut ms = Vec::new();
            for i in 0..200usize {
                let id = &all[(mix(i as u64 ^ 0xABCD) as usize) % total];
                let t = Instant::now();
                let r = searcher
                    .search(&ns, &manifest, &get_query(shape, id), None)
                    .unwrap();
                ms.push(t.elapsed().as_secs_f64() * 1e3);
                assert_eq!(r.results.len(), 1, "{shape} {id}");
                assert_eq!(&r.results[0].doc_id.0, id);
            }
            let p50 = median_ms(ms.clone());
            ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
            println!(
                "    get by id {phase:>5} {shape:>4}: p50 {p50:>8.3} ms, p95 {:>8.3} ms",
                ms[ms.len() * 95 / 100]
            );
        }
        return;
    }
    // `KOSHA_BENCH_PATHS=general|id-order` runs one path only, so a
    // process-level peak RSS (`/usr/bin/time -l`) is that path's.
    let paths = std::env::var("KOSHA_BENCH_PATHS").unwrap_or_default();
    for (label, on) in [("general path (main)", false), ("id-order paging", true)] {
        if (paths == "general" && on) || (paths == "id-order" && !on) {
            continue;
        }
        println!("  -- {label}");
        let searcher = Searcher::new(work.clone()).with_id_order_paging(on);
        // First query on a fresh searcher: segment opens, plus (id-order)
        // the one-time id-column check of each segment.
        let t = Instant::now();
        let first = query("filter", Some(all[total / 2].as_str()), page);
        searcher
            .search_with_stats(&ns, &manifest, &first, None)
            .unwrap();
        println!(
            "    cold first page (opens + id-column check): {:.1} ms",
            t.elapsed().as_secs_f64() * 1e3
        );
        run(&searcher, &ns, &manifest, &all, page, iters);
    }
}

fn run(
    searcher: &Searcher,
    ns: &NamespaceId,
    manifest: &Manifest,
    all: &[String],
    page: usize,
    iters: usize,
) {
    let total = all.len();
    for shape in ["filter", "search_after"] {
        for frac in [0.0f64, 0.5, 0.99] {
            let pos = ((total as f64) * frac) as usize;
            // Each timed page starts one row later than the last, so no
            // segment's filter-set cache already holds its `id > cursor`
            // set: every page of a real walk has a new cursor.
            let mut samples = Vec::with_capacity(iters);
            let mut score = Vec::with_capacity(iters);
            let mut mat = Vec::with_capacity(iters);
            let mut visited = 0;
            for i in 0..=iters {
                let p = (pos + i).min(total - 1);
                let q = query(shape, (p > 0).then(|| all[p - 1].as_str()), page);
                let t = Instant::now();
                let (r, st) = searcher.search_with_stats(ns, manifest, &q, None).unwrap();
                let ms = t.elapsed().as_secs_f64() * 1e3;
                let want = &all[p..(p + page).min(total)];
                let got: Vec<&str> = r.results.iter().map(|h| h.doc_id.0.as_str()).collect();
                assert_eq!(got.len(), want.len(), "{shape} page at {p}");
                assert!(
                    got.iter().zip(want).all(|(a, b)| a == b),
                    "{shape} page at {p}"
                );
                if i > 0 {
                    // The first query (i == 0) only warms the segments.
                    samples.push(ms);
                    score.push(st.score_wall_ms);
                    mat.push(st.materialize_wall_ms);
                    visited = st.id_order_docs_visited;
                }
                black_box(r);
            }
            println!(
                "    {shape:>12} cursor at {:>3.0}% ({:>9} rows ahead): page {:>8.2} ms, score {:>8.2} ms, materialize {:>8.2} ms, seek visited {visited}",
                frac * 100.0,
                total - pos,
                median_ms(samples),
                median_ms(score),
                median_ms(mat),
            );
        }
    }
}
