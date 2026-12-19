//! Scan paths over every match, heap vs mapped doc ids (`KOSHA_DOC_IDS_MMAP`).
//!
//! A broad filter-only search visits every matching document of every
//! segment: `filter_scan` (score order: each match's field length) and
//! `filter_id_topk` (`_id` order: each match's id). With mapped doc ids
//! (G1) each visit used to read the id from the mapped `doc_store.offsets`
//! and re-check it as UTF-8. Reports the warm median wall time and the
//! summed `lexical` step per path and mode, and checks both modes answer
//! the same.
//!
//! Run:
//! ```text
//! KOSHA_BENCH_SEGS=8 KOSHA_BENCH_DOCS=200000 cargo bench -p kosha-query --bench doc_ids_scan
//! ```
//! `KOSHA_BENCH_MODE=heap|mapped` runs one mode only, so a process peak RSS
//! (`/usr/bin/time -l`) is that mode's.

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

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn build(work: &Path, ns: &NamespaceId, segs: usize, docs: usize) -> Manifest {
    let marker = work.join(format!("built-v1-{segs}x{docs}"));
    let reuse = marker.exists();
    if !reuse {
        let _ = std::fs::remove_dir_all(work);
    }
    let mut entries = Vec::with_capacity(segs);
    for s in 0..segs {
        let seg_id = SegmentId(format!("s{s}"));
        if !reuse {
            let seg_dir = work.join(&ns.0).join(&seg_id.0);
            let mut w = SegmentWriter::new(seg_id.clone(), seg_dir).with_filters_write_version(2);
            for d in 0..docs {
                // Ids as the harness writes them: ~30 bytes.
                let id = format!("doc-{:016x}-{:08}", mix(((s as u64) << 32) | d as u64), d);
                w.add_document(
                    DocumentId(id),
                    vec![
                        Field::integer("u", (mix(d as u64 ^ 0x55) % 10) as i64),
                        Field::text("body", "lorem ipsum"),
                    ],
                );
            }
            w.finalize(Bm25Params::default()).unwrap();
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

fn query(path: &str) -> SearchQuery {
    let mut body = serde_json::json!({
        "query_text": "",
        "max_results": 10,
        "filter": {"range": {"u": {"lt": "5"}}},
    });
    if path == "filter_id_topk" {
        body["sort"] = serde_json::json!([{"_id": {"order": "asc"}}]);
    }
    serde_json::from_value(body).unwrap()
}

fn main() {
    let segs = env_usize("KOSHA_BENCH_SEGS", 8);
    let docs = env_usize("KOSHA_BENCH_DOCS", 200_000);
    let iters = env_usize("KOSHA_BENCH_ITERS", 15);
    let only = std::env::var("KOSHA_BENCH_MODE").unwrap_or_default();
    let work = std::env::temp_dir().join("kosha-bench-doc-ids-scan");
    let ns = NamespaceId("bench".into());
    let manifest = build(&work, &ns, segs, docs);
    println!(
        "\n  {segs} segs x {docs} docs, filter u < 5 (~50% match), page 10, {iters} warm runs"
    );
    let mut answers: Vec<(String, Vec<String>)> = Vec::new();
    for (mode, mapped) in [("heap", false), ("mapped", true)] {
        if !only.is_empty() && only != mode {
            continue;
        }
        kosha_segment::set_doc_ids_mmap(Some(mapped));
        let searcher = Searcher::new(work.clone()).with_id_order_paging(true);
        for path in ["filter_scan", "filter_id_topk"] {
            let q = query(path);
            let t = Instant::now();
            let (first, st) = searcher
                .search_with_stats(&ns, &manifest, &q, None)
                .unwrap();
            let cold = t.elapsed().as_secs_f64() * 1e3;
            let path_idx = kosha_query::instr::SEGMENT_PATHS
                .iter()
                .position(|p| *p == path)
                .unwrap();
            assert!(
                st.instr.segment_paths[path_idx] > 0,
                "{path}: query did not take the path: {:?}",
                st.instr.segment_paths
            );
            for _ in 0..3 {
                searcher
                    .search_with_stats(&ns, &manifest, &q, None)
                    .unwrap();
            }
            let mut wall = Vec::with_capacity(iters);
            let mut lexical = Vec::with_capacity(iters);
            for _ in 0..iters {
                let t = Instant::now();
                let (r, st) = searcher
                    .search_with_stats(&ns, &manifest, &q, None)
                    .unwrap();
                wall.push(t.elapsed().as_secs_f64() * 1e3);
                lexical.push(st.instr.lexical_ms);
                std::hint::black_box(r);
            }
            println!(
                "    {mode:>6} {path:<15} first {cold:>7.2} ms | warm median {:>7.2} ms | \
                 lexical (summed over threads) {:>7.2} ms",
                median(wall),
                median(lexical)
            );
            let ids: Vec<String> = first.results.iter().map(|h| h.doc_id.0.clone()).collect();
            answers.push((path.to_string(), ids));
        }
    }
    kosha_segment::set_doc_ids_mmap(None);
    // Both modes answer each path the same.
    for path in ["filter_scan", "filter_id_topk"] {
        let all: Vec<&Vec<String>> = answers
            .iter()
            .filter(|(p, _)| p == path)
            .map(|(_, ids)| ids)
            .collect();
        if all.len() == 2 {
            assert_eq!(all[0], all[1], "{path}: heap and mapped differ");
        }
    }
    if let Ok(rss) = std::fs::read_to_string("/proc/self/status") {
        if let Some(line) = rss.lines().find(|l| l.starts_with("VmHWM")) {
            println!("    {line}");
        }
    }
}
