//! #716: `spans` filter cost on one 1M-document segment, next to the
//! `contains_token_sequence` phrase it generalizes.
//!
//! Each document has a 30-token `body` over a Zipfian 5,000-word
//! vocabulary (`w0` most common). Times `SegmentReader::evaluate_filter`
//! per clause, as a segment's filter-set cache miss does; prints p50 and
//! p99 over the iterations.
//!
//! Run:
//! ```text
//! cargo bench -p kosha-segment --bench span_queries_1m
//! KOSHA_BENCH_DOCS=200000 cargo bench -p kosha-segment --bench span_queries_1m
//! ```

use std::time::Instant;

use kosha_core::{Bm25Params, DocumentId, Field, FilterClause, SegmentId};
use kosha_segment::{SegmentReader, SegmentWriter};
use serde_json::json;

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let docs = env_usize("KOSHA_BENCH_DOCS", 1_000_000);
    let iters = env_usize("KOSHA_BENCH_ITERS", 50);
    let dir = std::env::temp_dir().join(format!(
        "kosha-bench-span-queries-1m-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);

    let vocab = 5_000usize;
    // Zipf (s = 1) CDF over the vocabulary.
    let weights: Vec<f64> = (1..=vocab).map(|r| 1.0 / r as f64).collect();
    let total: f64 = weights.iter().sum();
    let mut cdf = Vec::with_capacity(vocab);
    let mut acc = 0.0;
    for w in &weights {
        acc += w / total;
        cdf.push(acc);
    }
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut word = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let u = (state >> 11) as f64 / (1u64 << 53) as f64;
        cdf.partition_point(|&c| c < u).min(vocab - 1)
    };

    let t = Instant::now();
    let mut w = SegmentWriter::new(SegmentId("s0".into()), dir.clone()).with_field_index(true);
    for d in 0..docs {
        let body: Vec<String> = (0..30).map(|_| format!("w{}", word())).collect();
        w.add_document(
            DocumentId(format!("d{d}")),
            vec![Field::text("body", body.join(" "))],
        );
    }
    w.finalize(Bm25Params::default()).unwrap();
    let reader = SegmentReader::open(dir.clone()).unwrap();
    eprintln!("built {docs} docs in {:.1}s", t.elapsed().as_secs_f64());

    let spans = |q: serde_json::Value| json!({"spans": {"field": "body", "query": q}});
    let cases: Vec<(&str, serde_json::Value)> = vec![
        (
            "phrase       w10 w20 (contains_token_sequence)",
            json!({"contains_token_sequence": {"field": "body", "tokens": ["w10", "w20"], "slop": 3}}),
        ),
        (
            "near ordered w10 w20 slop 3",
            spans(
                json!({"near": {"clauses": [{"term": "w10"}, {"term": "w20"}], "slop": 3, "in_order": true}}),
            ),
        ),
        (
            "near unordered w10 w20 slop 3",
            spans(json!({"near": {"clauses": [{"term": "w10"}, {"term": "w20"}], "slop": 3}})),
        ),
        (
            "near common  w0 w1 slop 2",
            spans(
                json!({"near": {"clauses": [{"term": "w0"}, {"term": "w1"}], "slop": 2, "in_order": true}}),
            ),
        ),
        (
            "near rare    w1000 w2000 slop 5",
            spans(json!({"near": {"clauses": [{"term": "w1000"}, {"term": "w2000"}], "slop": 5}})),
        ),
        (
            "near w10 + prefix w12* (111 terms)",
            spans(
                json!({"near": {"clauses": [{"term": "w10"}, {"prefix": {"value": "w12"}}], "slop": 3, "in_order": true}}),
            ),
        ),
        (
            "near w10 + wildcard w4?? (100 terms)",
            spans(
                json!({"near": {"clauses": [{"term": "w10"}, {"wildcard": {"value": "w4??"}}], "slop": 3}}),
            ),
        ),
        (
            "nested (w10 near w20) near (w30|w40)",
            spans(json!({"near": {"clauses": [
                {"near": {"clauses": [{"term": "w10"}, {"term": "w20"}], "slop": 2}},
                {"or": [{"term": "w30"}, {"term": "w40"}]}], "slop": 5, "in_order": true}})),
        ),
    ];
    println!(
        "{:<44} {:>8} {:>9} {:>9}",
        "clause", "hits", "p50 ms", "p99 ms"
    );
    for (name, c) in cases {
        let clause: FilterClause = serde_json::from_value(c).unwrap();
        let hits = reader.evaluate_filter(&clause).unwrap().count();
        let mut samples: Vec<f64> = (0..iters)
            .map(|_| {
                let t = Instant::now();
                std::hint::black_box(reader.evaluate_filter(&clause).unwrap());
                t.elapsed().as_secs_f64() * 1e3
            })
            .collect();
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let pct = |p: f64| samples[((samples.len() as f64 * p).ceil() as usize).saturating_sub(1)];
        println!("{name:<44} {hits:>8} {:>9.2} {:>9.2}", pct(0.5), pct(0.99));
    }
    let _ = std::fs::remove_dir_all(&dir);
}
