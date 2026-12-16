//! Type-ahead latency benchmark at 1M scale (issue #945).
//!
//! Measures warm p50 / p99 latency for 1-, 2-, and 3-character prefix queries
//! across:
//! * `match_bool_prefix` (single-token and multi-token, exact and fuzzy last term,
//!   default `max_expansions = 50`, reporting `prefix_expansions_truncated`)
//! * `edge_ngram:1:15` field with `match_bool_prefix` (exact-prefix fast path)
//!   and plain `query_text`
//! * `match_phrase` with `last_as_prefix: true`
//! * `Searcher::complete` over columnar filter columns with `weight_field`
//!
//! ```text
//! KOSHA_BENCH_DOCS=1000000 cargo bench -p kosha-query --bench type_ahead_1m
//! KOSHA_BENCH_DOCS=100000  cargo bench -p kosha-query --bench type_ahead_1m
//! ```

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;

use kosha_core::analysis::{AnalysisConfig, AnalyzerSpec};
use kosha_core::{
    Bm25Params, CompleteRequest, DocumentId, Field, Manifest, ManifestEntry, NamespaceId,
    SearchQuery, SegmentId,
};
use kosha_query::Searcher;
use kosha_segment::SegmentWriter;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn zipf(&mut self, n: u64) -> u64 {
        let u = (self.next() % 1_000_000) as f64 / 1_000_000.0;
        ((n as f64).powf(u) - 1.0) as u64
    }
}

const ADJECTIVES: [&str; 24] = [
    "spicy", "crispy", "smoky", "roasted", "grilled", "steamed", "braised", "truffle", "garlic",
    "sesame", "ginger", "honey", "savory", "creamy", "charred", "golden", "fresh", "wild",
    "classic", "house", "sweet", "tangy", "seared", "butter",
];

const DISHES: [&str; 32] = [
    "ramen",
    "risotto",
    "ravioli",
    "ragu",
    "roast",
    "roll",
    "salmon",
    "sashimi",
    "soba",
    "soup",
    "salad",
    "sandwich",
    "steak",
    "sushi",
    "tacos",
    "tempura",
    "teriyaki",
    "tikka",
    "tiramisu",
    "tonkotsu",
    "udon",
    "curry",
    "dumplings",
    "gnocchi",
    "gyoza",
    "katsu",
    "lasagna",
    "noodles",
    "padthai",
    "paella",
    "pho",
    "pizza",
];

const CATEGORIES: [&str; 12] = [
    "japanese",
    "italian",
    "thai",
    "mexican",
    "indian",
    "korean",
    "french",
    "chinese",
    "american",
    "mediterranean",
    "vietnamese",
    "bakery",
];

const ONSETS: [&str; 16] = [
    "b", "c", "d", "f", "g", "l", "m", "n", "p", "r", "s", "t", "v", "st", "pr", "tr",
];
const VOWELS: [&str; 6] = ["a", "e", "i", "o", "u", "ie"];
const CODAS: [&str; 6] = ["", "n", "r", "s", "t", "ve"];

/// Deterministic Zipfian vocabulary word so every prefix letter has thousands
/// of distinct dictionary terms at 1M scale.
fn vocab_word(id: u64) -> String {
    let mut x = id.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ 0x5851_f42d_4c95_7f2d;
    let mut next = |n: usize| {
        x ^= x >> 29;
        x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        (x >> 32) as usize % n
    };
    let syllables = 2 + next(3);
    let mut w = String::new();
    for _ in 0..syllables {
        w.push_str(ONSETS[next(ONSETS.len())]);
        w.push_str(VOWELS[next(VOWELS.len())]);
    }
    w.push_str(CODAS[next(CODAS.len())]);
    w
}

const SEGMENTS: usize = 8;
const EXTRA_VOCAB: u64 = 100_000;

fn build_corpus(root: &Path, docs: usize, blocked_v9: bool) -> Manifest {
    let _ = std::fs::remove_dir_all(root);
    let mut field_analyzers = BTreeMap::new();
    field_analyzers.insert(
        "title_edge".to_string(),
        AnalyzerSpec::resolve(&["standard@2".into(), "edge_ngram:1:15".into()], None).unwrap(),
    );
    let analysis = AnalysisConfig {
        default: AnalyzerSpec::resolve(&["standard@2".into()], None).unwrap(),
        fields: field_analyzers,
        embedding_models: Default::default(),
        unindexed: Default::default(),
        ..Default::default()
    };

    let mut manifest = Manifest {
        version: 1,
        segments: Vec::new(),
        ..Default::default()
    };
    let mut rng = Rng(0x2545_f491_4f6c_dd1d);
    let per_segment = docs / SEGMENTS;

    // 20,000 realistic distinct venue/dish titles for /complete testing.
    let catalog: Vec<String> = (0..20_000u64)
        .map(|i| {
            let adj = ADJECTIVES[(i as usize) % ADJECTIVES.len()];
            let dish = DISHES[((i / 24) as usize) % DISHES.len()];
            let tag = vocab_word(i % 5_000);
            format!("{adj} {dish} {tag}")
        })
        .collect();

    for s in 0..SEGMENTS {
        let id = SegmentId(format!("s{s}"));
        let mut writer = SegmentWriter::new(id.clone(), root.join("ns").join(&id.0))
            .with_analysis(&analysis)
            .with_filters_write_version(2)
            .with_inverted_prefix_index(blocked_v9);

        for i in 0..per_segment {
            let entry = &catalog[rng.zipf(catalog.len() as u64) as usize];
            let extra1 = vocab_word(rng.zipf(EXTRA_VOCAB));
            let extra2 = vocab_word(rng.zipf(EXTRA_VOCAB));
            let extra3 = vocab_word(rng.zipf(EXTRA_VOCAB));
            let cat = CATEGORIES[(rng.next() as usize) % CATEGORIES.len()];
            let pop = 100.0 / (1.0 + rng.zipf(10_000) as f64);

            let title = format!("{entry} {extra1}");
            let body = format!("{entry} {extra1} {extra2} {extra3} {cat} kitchen");

            writer.add_document(
                DocumentId(format!("d{s}-{i}")),
                vec![
                    Field::text("title", title.clone()),
                    Field::text("title_edge", title),
                    Field::text("body", body),
                    Field::keyword("suggest", entry.clone()),
                    Field::keyword("category", cat),
                    Field::float_val("popularity", pop),
                ],
            );
        }

        let footer = writer.finalize(Bm25Params::default()).unwrap();
        manifest.segments.push(ManifestEntry {
            segment_id: id,
            doc_count: footer.doc_count,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: blocked_v9,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
    }
    manifest
}

fn time_search(
    searcher: &Searcher,
    manifest: &Manifest,
    q: &SearchQuery,
    runs: usize,
) -> (f64, f64, usize, bool) {
    let ns = NamespaceId("ns".into());
    let warm = searcher.search(&ns, manifest, q, None).unwrap();
    let hits = warm.total_hits;
    let truncated = warm.prefix_expansions_truncated.unwrap_or(false);
    let mut samples: Vec<f64> = (0..runs)
        .map(|_| {
            let start = Instant::now();
            std::hint::black_box(searcher.search(&ns, manifest, q, None).unwrap());
            start.elapsed().as_secs_f64() * 1e3
        })
        .collect();
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p50 = samples[samples.len() / 2];
    let p99 = samples[((samples.len() as f64 * 0.99).ceil() as usize)
        .saturating_sub(1)
        .min(samples.len() - 1)];
    (p50, p99, hits, truncated)
}

fn time_complete(
    searcher: &Searcher,
    manifest: &Manifest,
    req: &CompleteRequest,
    runs: usize,
) -> (f64, f64, usize, bool) {
    let ns = NamespaceId("ns".into());
    let warm = searcher.complete(&ns, manifest, req, None).unwrap();
    let count = warm.completions.len();
    let truncated = warm.truncated;
    let mut samples: Vec<f64> = (0..runs)
        .map(|_| {
            let start = Instant::now();
            std::hint::black_box(searcher.complete(&ns, manifest, req, None).unwrap());
            start.elapsed().as_secs_f64() * 1e3
        })
        .collect();
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p50 = samples[samples.len() / 2];
    let p99 = samples[((samples.len() as f64 * 0.99).ceil() as usize)
        .saturating_sub(1)
        .min(samples.len() - 1)];
    (p50, p99, count, truncated)
}

fn main() {
    let docs: usize = std::env::var("KOSHA_BENCH_DOCS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000_000);
    let runs: usize = std::env::var("KOSHA_BENCH_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(15);
    let blocked_v9 = std::env::var("KOSHA_BENCH_V9")
        .ok()
        .map(|v| v != "0" && v != "false")
        .unwrap_or(true);

    let root = std::env::temp_dir().join(format!("kosha-typeahead-bench-{}", std::process::id()));
    let t = Instant::now();
    let manifest = build_corpus(&root, docs, blocked_v9);
    println!(
        "Built {docs} docs across {SEGMENTS} segments (v9_blocked={blocked_v9}) in {:.1}s",
        t.elapsed().as_secs_f64()
    );

    let searcher = Searcher::new(root.clone());

    let queries: Vec<(&str, SearchQuery)> = vec![
        (
            "match_bool_prefix 1-char ('s')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_bool_prefix": {"field": "title", "query": "s"}
            }))
            .unwrap(),
        ),
        (
            "match_bool_prefix 2-char ('sp')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_bool_prefix": {"field": "title", "query": "sp"}
            }))
            .unwrap(),
        ),
        (
            "match_bool_prefix 3-char ('spi')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_bool_prefix": {"field": "title", "query": "spi"}
            }))
            .unwrap(),
        ),
        (
            "match_bool_prefix 2-word 1-char ('spicy r')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_bool_prefix": {"field": "title", "query": "spicy r", "operator": "and"}
            }))
            .unwrap(),
        ),
        (
            "match_bool_prefix 2-word 2-char ('spicy ra')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_bool_prefix": {"field": "title", "query": "spicy ra", "operator": "and"}
            }))
            .unwrap(),
        ),
        (
            "match_bool_prefix 2-word 3-char ('spicy ram')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_bool_prefix": {"field": "title", "query": "spicy ram", "operator": "and"}
            }))
            .unwrap(),
        ),
        (
            "match_bool_prefix fuzzy 1 ('spicy rmen')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_bool_prefix": {
                    "field": "title",
                    "query": "spicy rmen",
                    "operator": "and",
                    "fuzziness": 1,
                    "prefix_length": 1
                }
            }))
            .unwrap(),
        ),
        (
            "edge_ngram match_bool_prefix 1-char ('s')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_bool_prefix": {"field": "title_edge", "query": "s"}
            }))
            .unwrap(),
        ),
        (
            "edge_ngram match_bool_prefix 2-char ('sp')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_bool_prefix": {"field": "title_edge", "query": "sp"}
            }))
            .unwrap(),
        ),
        (
            "edge_ngram match_bool_prefix 3-char ('spi')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_bool_prefix": {"field": "title_edge", "query": "spi"}
            }))
            .unwrap(),
        ),
        (
            "edge_ngram 2-word ('spicy ram')",
            serde_json::from_value(serde_json::json!({
                "query_text": "spicy ram",
                "fields": ["title_edge"],
                "operator": "and",
                "max_results": 10,
                "no_cache": true
            }))
            .unwrap(),
        ),
        (
            "match_phrase_prefix 1-char ('spicy r')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_phrase": {"field": "title", "phrase": "spicy r", "last_as_prefix": true}
            }))
            .unwrap(),
        ),
        (
            "match_phrase_prefix 2-char ('spicy ra')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_phrase": {"field": "title", "phrase": "spicy ra", "last_as_prefix": true}
            }))
            .unwrap(),
        ),
        (
            "match_phrase_prefix 3-char ('spicy ram')",
            serde_json::from_value(serde_json::json!({
                "query_text": "",
                "max_results": 10,
                "no_cache": true,
                "match_phrase": {"field": "title", "phrase": "spicy ram", "last_as_prefix": true}
            }))
            .unwrap(),
        ),
    ];

    println!();
    println!(
        "{:<48} {:>9} {:>9} {:>10} {:>10}",
        "query", "p50 ms", "p99 ms", "hits", "truncated"
    );
    println!("{}", "-".repeat(90));
    for (label, q) in &queries {
        let (p50, p99, hits, trunc) = time_search(&searcher, &manifest, q, runs);
        println!("{label:<48} {p50:>9.2} {p99:>9.2} {hits:>10} {trunc:>10}");
    }

    let complete_cases: Vec<(&str, CompleteRequest)> = vec![
        (
            "complete 1-char ('s', weighted)",
            serde_json::from_value(serde_json::json!({
                "field": "suggest",
                "prefix": "s",
                "size": 10,
                "weight_field": "popularity"
            }))
            .unwrap(),
        ),
        (
            "complete 2-char ('sp', weighted)",
            serde_json::from_value(serde_json::json!({
                "field": "suggest",
                "prefix": "sp",
                "size": 10,
                "weight_field": "popularity"
            }))
            .unwrap(),
        ),
        (
            "complete 3-char ('spi', weighted)",
            serde_json::from_value(serde_json::json!({
                "field": "suggest",
                "prefix": "spi",
                "size": 10,
                "weight_field": "popularity"
            }))
            .unwrap(),
        ),
        (
            "complete 2-char ('sp', filtered japanese)",
            serde_json::from_value(serde_json::json!({
                "field": "suggest",
                "prefix": "sp",
                "size": 10,
                "weight_field": "popularity",
                "filter": {"term": {"category": "japanese"}}
            }))
            .unwrap(),
        ),
    ];

    println!();
    println!(
        "{:<48} {:>9} {:>9} {:>10} {:>10}",
        "complete", "p50 ms", "p99 ms", "items", "truncated"
    );
    println!("{}", "-".repeat(90));
    for (label, req) in &complete_cases {
        let (p50, p99, count, trunc) = time_complete(&searcher, &manifest, req, runs);
        println!("{label:<48} {p50:>9.2} {p99:>9.2} {count:>10} {trunc:>10}");
    }

    let _ = std::fs::remove_dir_all(&root);
}
