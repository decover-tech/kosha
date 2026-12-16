//! The Decover backend's keyword request shapes at 1M documents in ~20
//! segments: warm p50 / p95 per shape and page size, with explain's
//! counters (docs scored, segments skipped), to A/B the namespace-wide
//! top-k floor for per-field shapes against its parent commit.
//!
//! Shapes (backend `common/index/tpuf/keyword.py` / `kosha_backend.py`):
//! A `fields: [content__t]` OR; B `rank_by.sum` of BM25 over the four token
//! fields; C B plus four constant filter boosts (the wildcard boosts; a
//! `matter` term stands in for `ContainsAnyToken`); D `rank_by.max` of two
//! BM25 clauses. Each with and without a top-level filter.
//!
//! The corpus is written once to `KOSHA_BENCH_DIR` and reused, so two
//! builds of the bench read byte-identical segments.
//!
//! ```text
//! KOSHA_BENCH_DIR=/path cargo bench -p kosha-query --bench field_wand_1m
//! ```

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

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    /// Zipf-ish word id in `0..vocab`.
    fn word(&mut self, vocab: u64) -> u64 {
        let u = (self.next() % 1_000_000) as f64 / 1_000_000.0;
        ((vocab as f64).powf(u) - 1.0) as u64
    }
    fn text(&mut self, words: usize, vocab: u64, topic: Option<&str>) -> String {
        let mut out: Vec<String> = (0..words)
            .map(|_| format!("w{}", self.word(vocab)))
            .collect();
        // Topic-skewed term: frequent in its own segment only.
        if let Some(topic) = topic {
            if self.next().is_multiple_of(4) && !out.is_empty() {
                let at = (self.next() % out.len() as u64) as usize;
                out[at] = topic.to_string();
            }
        }
        out.join(" ")
    }
}

const FIELDS: [&str; 4] = ["content__t", "title__t", "sender__t", "recipients__t"];

fn manifest_for(counts: &[u32]) -> Manifest {
    Manifest {
        version: 1,
        segments: counts
            .iter()
            .enumerate()
            .map(|(s, &doc_count)| ManifestEntry {
                segment_id: SegmentId(format!("s{s:02}")),
                doc_count,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
                key_bounds: None,
                arrival: None,
                level: None,
                row_ids: None,
            })
            .collect(),
        ..Default::default()
    }
}

fn build(root: &Path, docs: usize, segments: usize) -> Manifest {
    let marker = root.join("counts.json");
    if let Ok(raw) = std::fs::read_to_string(&marker) {
        let counts: Vec<u32> = serde_json::from_str(&raw).unwrap();
        if counts.iter().map(|&c| c as usize).sum::<usize>() == docs {
            println!("reusing corpus at {}", root.display());
            return manifest_for(&counts);
        }
    }
    let _ = std::fs::remove_dir_all(root);
    let start = Instant::now();
    let per = docs / segments;
    let mut counts = Vec::new();
    let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
    for s in 0..segments {
        let id = format!("s{s:02}");
        let topic = format!("topic{s}");
        let mut w = SegmentWriter::new(SegmentId(id.clone()), root.join("ns").join(&id));
        for i in 0..per {
            let n = 30 + (rng.next() % 90) as usize;
            let fields = vec![
                Field::text("content__t", rng.text(n, 50_000, Some(&topic))),
                Field::text("title__t", rng.text(6, 5_000, Some(&topic))),
                Field::text("sender__t", rng.text(2, 2_000, None)),
                Field::text("recipients__t", rng.text(4, 2_000, None)),
                Field::keyword("matter", format!("m{}", rng.next() % 4)),
            ];
            w.add_document(DocumentId(format!("d{s:02}-{i:07}")), fields);
        }
        let footer = w.finalize(Bm25Params::default()).unwrap();
        counts.push(footer.doc_count);
    }
    std::fs::write(&marker, serde_json::to_string(&counts).unwrap()).unwrap();
    println!(
        "built {docs} docs in {segments} segments in {:.0} s",
        start.elapsed().as_secs_f64()
    );
    manifest_for(&counts)
}

fn bm25(field: &str, text: &str) -> serde_json::Value {
    serde_json::json!({"bm25": {"field": field, "query": text}})
}

fn shape(name: &str, text: &str, k: usize, filter: bool) -> SearchQuery {
    let sum4: Vec<_> = FIELDS.iter().map(|f| bm25(f, text)).collect();
    let mut body = match name {
        "A" => serde_json::json!({"query_text": text, "fields": ["content__t"], "operator": "or"}),
        "B" => serde_json::json!({"query_text": "", "rank_by": {"sum": sum4}}),
        "C" => {
            let mut clauses = sum4;
            for m in ["m0", "m1", "m2", "m3"] {
                clauses.push(serde_json::json!({"filter": {"term": {"matter": m}}, "weight": 1.0}));
            }
            serde_json::json!({"query_text": "", "rank_by": {"sum": clauses}})
        }
        "D" => serde_json::json!({"query_text": "",
            "rank_by": {"max": [bm25("content__t", text), bm25("title__t", text)]}}),
        _ => unreachable!(),
    };
    body["max_results"] = serde_json::json!(k);
    body["no_cache"] = serde_json::json!(true);
    if filter {
        body["filter"] = serde_json::json!({"bool": {"must_not": [{"term": {"matter": "m3"}}]}});
    }
    serde_json::from_value(body).unwrap()
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    sorted[((sorted.len() as f64 - 1.0) * p).round() as usize]
}

fn main() {
    let docs = env_usize("KOSHA_BENCH_DOCS", 1_000_000);
    let segments = env_usize("KOSHA_BENCH_SEGS", 20);
    let runs = env_usize("KOSHA_BENCH_RUNS", 9);
    let root = std::env::var("KOSHA_BENCH_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::env::temp_dir().join("kosha-field-wand-1m"));
    let manifest = build(&root, docs, segments);
    let ns = NamespaceId("ns".into());
    let searcher = Searcher::new(root.clone());
    // Two-word queries: common/common, common/rare, and topic-skewed.
    let texts = [
        "w3 w40",
        "w12 w700",
        "w5 w2000",
        "w90 w4000",
        "topic3 w40",
        "topic7 w900",
        "topic11 w15",
        "w1 w8",
    ];
    println!(
        "{:<6} {:>6} {:>4} {:>9} {:>9} {:>12} {:>8} {:>10} {:>11}",
        "shape", "k", "flt", "p50 ms", "p95 ms", "docs scored", "skipped", "strategy", "Σmin ms"
    );
    for name in ["A", "B", "C", "D"] {
        for k in [10, 100, 1000] {
            for filter in [false, true] {
                let mut samples = Vec::new();
                let (mut scored, mut skipped) = (0usize, 0usize);
                // Sum over the queries of each one's fastest run: the
                // statistic least moved by other load on the machine.
                let mut sum_min = 0.0;
                for text in texts {
                    let mut best = f64::INFINITY;
                    let q = shape(name, text, k, filter);
                    searcher.search(&ns, &manifest, &q, None).unwrap();
                    for _ in 0..runs {
                        let t = Instant::now();
                        let (r, stats) = searcher
                            .search_with_stats(&ns, &manifest, &q, None)
                            .unwrap();
                        let ms = t.elapsed().as_secs_f64() * 1e3;
                        best = best.min(ms);
                        samples.push(ms);
                        std::hint::black_box(r);
                        scored += stats.wand_docs_scored;
                        skipped += stats.wand_segments_skipped;
                    }
                    sum_min += best;
                }
                samples.sort_by(|a, b| a.total_cmp(b));
                let n = (texts.len() * runs) as f64;
                println!(
                    "{:<6} {:>6} {:>4} {:>9.2} {:>9.2} {:>12.0} {:>8.2} {:>10} {:>11.2}",
                    name,
                    k,
                    if filter { "y" } else { "n" },
                    pct(&samples, 0.5),
                    pct(&samples, 0.95),
                    scored as f64 / n,
                    skipped as f64 / n,
                    if scored + skipped > 0 {
                        "wand"
                    } else {
                        "exhaustive"
                    },
                    sum_min
                );
            }
        }
    }
}
