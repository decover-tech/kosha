//! `KOSHA_VECTOR_COMPACTION=centroids` against main's default `lire` on the
//! normal (single-output) merge path, end to end through the real
//! `Indexer` and `Searcher`.
//!
//! The same documents, updates and merges are replayed in both modes (one
//! variable): 4 flushes merged into one segment, then 3 more rounds of
//! "new flushes + updates of old ids, then a full merge", so the big
//! segment is rebuilt by 3 successive merges. kNN recall@10 is measured at
//! the namespace's 5% probe floor (`num_candidates` 1, no exact scoring)
//! against brute force over the live documents, on two corpora: a mixture
//! of overlapping clusters, and uniform random vectors.
//!
//! Non-kNN reads (BM25 text, keyword filter) must return the same
//! documents with the same scores in both modes: only the vector index's
//! partition differs.

use std::collections::{HashMap, HashSet};

use kosha_core::{Document, DocumentId, Field, Manifest, NamespaceId, SearchQuery};
use kosha_query::Searcher;
use kosha_segment::VectorCompactionMode;
use kosha_write::{CompactOptions, Indexer};

const DIM: usize = 64;
const CENTRES: usize = 256;
/// Each flush is under `CENTROID_SEED_MIN_SOURCE_VECTORS` (8,192) so the
/// first merge takes the `lire` path in both modes; from the second merge
/// on, the previous output (>= 20K vectors) covers more than half of the
/// column and the `centroids` mode builds from its centroids.
const FLUSH_DOCS: u64 = 5_000;
const FIRST_FLUSHES: u64 = 4;
const ROUNDS: usize = 3;
const FLUSHES_PER_ROUND: u64 = 2;
const UPDATES_PER_ROUND: u64 = 300;
const QUERIES: usize = 150;

struct XorShift(u64);
impl XorShift {
    fn unit(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 40) as f32 / (1u64 << 24) as f32
    }
}

#[derive(Clone, Copy, Debug)]
enum Corpus {
    /// 256 random directions, jittered so clusters overlap.
    Clustered,
    /// Uniform in [-1, 1]^DIM: no structure for a partition to find.
    Random,
}

fn centres() -> Vec<Vec<f32>> {
    let mut rng = XorShift(0xC0FF_EE11);
    (0..CENTRES)
        .map(|_| (0..DIM).map(|_| rng.unit() * 2.0 - 1.0).collect())
        .collect()
}

fn point(corpus: Corpus, centres: &[Vec<f32>], rng: &mut XorShift) -> Vec<f32> {
    match corpus {
        Corpus::Clustered => {
            let c = &centres[(rng.unit() * centres.len() as f32) as usize % centres.len()];
            c.iter().map(|x| x + (rng.unit() * 3.2 - 1.6)).collect()
        }
        Corpus::Random => (0..DIM).map(|_| rng.unit() * 2.0 - 1.0).collect(),
    }
}

fn doc(id: u64, v: Vec<f32>) -> Document {
    Document {
        id: DocumentId(format!("d{id}")),
        fields: vec![
            Field::text("body", format!("doc {id} w{} w{}", id % 37, id % 101)),
            Field::keyword("k", format!("k{}", id % 13)),
            Field::vector("emb", v),
        ],
    }
}

fn cos(a: &[f32], b: &[f32]) -> f64 {
    let dot: f64 = a.iter().zip(b).map(|(x, y)| *x as f64 * *y as f64).sum();
    let na: f64 = a.iter().map(|x| (*x as f64).powi(2)).sum::<f64>().sqrt();
    let nb: f64 = b.iter().map(|x| (*x as f64).powi(2)).sum::<f64>().sqrt();
    dot / (na * nb)
}

struct Outcome {
    recall: f64,
    /// Build path of the output's vector column, per merge.
    paths: Vec<Vec<&'static str>>,
    /// Non-kNN query results: (doc id, score bits) per query.
    non_knn: Vec<Vec<(String, u64)>>,
    segments: usize,
    /// Postings of the final segment's vector column (probe work at the 5%
    /// floor scales with it).
    postings: usize,
}

fn run(mode: VectorCompactionMode, corpus: Corpus, seed: u64) -> Outcome {
    let dir = std::env::temp_dir().join(format!(
        "kosha-centroid-recall-{mode:?}-{corpus:?}-{seed}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let ns = NamespaceId("cr".into());
    let idx = Indexer::new(dir.clone()).with_flush_threshold(FLUSH_DOCS as usize + 1);
    let cs = centres();
    let mut rng = XorShift(0x1234_5678 ^ seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut live: HashMap<u64, Vec<f32>> = HashMap::new();
    let mut next_id = 0u64;
    let mut flush =
        |idx: &Indexer, live: &mut HashMap<u64, Vec<f32>>, rng: &mut XorShift, updates: u64| {
            let mut docs = Vec::new();
            let old_ids = next_id;
            for _ in 0..FLUSH_DOCS - updates {
                let v = point(corpus, &cs, rng);
                live.insert(next_id, v.clone());
                docs.push(doc(next_id, v));
                next_id += 1;
            }
            // Updates of existing ids: their old versions become tombstones
            // in the merged segment, so its remap drops members.
            let mut seen = HashSet::new();
            while (seen.len() as u64) < updates {
                let id = (rng.unit() * old_ids as f32) as u64 % old_ids;
                if !seen.insert(id) {
                    continue;
                }
                let v = point(corpus, &cs, rng);
                live.insert(id, v.clone());
                docs.push(doc(id, v));
            }
            idx.index_documents(ns.clone(), docs).unwrap();
            idx.flush_namespace(&ns).unwrap();
        };
    let mut paths = Vec::new();
    let mut merge = |idx: &Indexer| {
        let r = idx
            .compact_namespace_with_options(&ns, CompactOptions::full().with_vector_index(mode))
            .unwrap();
        assert!(r.merged);
        paths.push(r.vector_build_paths.clone());
    };
    for _ in 0..FIRST_FLUSHES {
        flush(&idx, &mut live, &mut rng, 0);
    }
    merge(&idx);
    for _ in 0..ROUNDS {
        for f in 0..FLUSHES_PER_ROUND {
            let updates = if f == 0 { UPDATES_PER_ROUND } else { 0 };
            flush(&idx, &mut live, &mut rng, updates);
        }
        merge(&idx);
    }
    let m = idx.manifest(&ns).unwrap();
    // Every live vector sits in exactly one posting.
    let mut postings = 0;
    for e in &m.segments {
        let reader =
            kosha_segment::SegmentReader::open(dir.join(&ns.0).join(&e.segment_id.0)).unwrap();
        let layout = reader.vector_posting_layout("emb").unwrap().unwrap();
        postings += layout.postings.len();
        let mut seqs: Vec<u32> = layout
            .postings
            .iter()
            .flat_map(|p| p.doc_seqs.iter().copied())
            .collect();
        seqs.sort_unstable();
        assert_eq!(seqs, (0..e.doc_count).collect::<Vec<_>>());
    }
    let live: Vec<(String, Vec<f32>)> = live
        .into_iter()
        .map(|(id, v)| (format!("d{id}"), v))
        .collect();
    let mut qrng = XorShift(0xABCD_EF01 ^ seed);
    let queries: Vec<Vec<f32>> = (0..QUERIES)
        .map(|_| point(corpus, &cs, &mut qrng))
        .collect();
    let recall = knn_recall(&dir, &ns, &m, &live, &queries);
    let non_knn = non_knn_results(&dir, &ns, &m);
    let _ = std::fs::remove_dir_all(&dir);
    Outcome {
        recall,
        paths,
        non_knn,
        segments: m.segments.len(),
        postings,
    }
}

/// Mean recall@10 at the 5% probe floor, against brute force over `live`.
fn knn_recall(
    dir: &std::path::Path,
    ns: &NamespaceId,
    m: &Manifest,
    live: &[(String, Vec<f32>)],
    queries: &[Vec<f32>],
) -> f64 {
    let searcher = Searcher::new(dir.to_path_buf());
    let mut total = 0.0;
    for q in queries {
        let mut truth: Vec<(&str, f64)> = live
            .iter()
            .map(|(id, v)| (id.as_str(), cos(q, v)))
            .collect();
        truth.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap());
        let truth: HashSet<&str> = truth[..10].iter().map(|(id, _)| *id).collect();
        let q: SearchQuery = serde_json::from_value(serde_json::json!({
            "query_text": "",
            "max_results": 10,
            "knn": {"field": "emb", "vector": q, "k": 10, "num_candidates": 1},
        }))
        .unwrap();
        let r = searcher.search(ns, m, &q, Some(&m.tombstones)).unwrap();
        assert_eq!(r.knn_degraded_segments.unwrap_or(0), 0);
        total += r
            .results
            .iter()
            .filter(|d| truth.contains(d.doc_id.0.as_str()))
            .count() as f64
            / 10.0;
    }
    total / queries.len() as f64
}

fn non_knn_results(
    dir: &std::path::Path,
    ns: &NamespaceId,
    m: &Manifest,
) -> Vec<Vec<(String, u64)>> {
    let searcher = Searcher::new(dir.to_path_buf());
    let queries = [
        serde_json::json!({"query_text": "w7", "max_results": 50}),
        serde_json::json!({"query_text": "w3 w55", "max_results": 50}),
        serde_json::json!({"query_text": "doc", "max_results": 20,
                           "filter": {"term": {"k": "k5"}}}),
    ];
    queries
        .into_iter()
        .map(|q| {
            let q: SearchQuery = serde_json::from_value(q).unwrap();
            let r = searcher.search(ns, m, &q, Some(&m.tombstones)).unwrap();
            assert!(!r.results.is_empty());
            r.results
                .iter()
                .map(|d| (d.doc_id.0.clone(), d.score.to_bits()))
                .collect()
        })
        .collect()
}

#[test]
fn centroid_seeded_merges_keep_at_least_lire_recall_and_identical_non_knn_results() {
    let mut report = Vec::new();
    for corpus in [Corpus::Clustered, Corpus::Random] {
        let (mut lire_sum, mut cent_sum) = (0.0, 0.0);
        let seeds = 2u64;
        for seed in 0..seeds {
            let lire = run(VectorCompactionMode::Lire, corpus, seed);
            let cent = run(VectorCompactionMode::Centroids, corpus, seed);
            assert_eq!(lire.segments, 1);
            assert_eq!(cent.segments, 1);
            // First merge: flush-sized inputs offer no centroids -> lire in
            // both; every later merge: centroids in centroid mode only.
            assert_eq!(lire.paths, vec![vec!["lire"]; ROUNDS + 1], "{corpus:?}");
            let mut expected = vec![vec!["lire"]];
            expected.extend(vec![vec!["centroids"]; ROUNDS]);
            assert_eq!(cent.paths, expected, "{corpus:?}");
            assert_eq!(
                lire.non_knn, cent.non_knn,
                "{corpus:?} non-kNN results differ"
            );
            eprintln!(
                "{corpus:?} seed {seed}: recall@10 at the 5% floor lire {:.4} ({} postings) \
                 centroids {:.4} ({} postings)",
                lire.recall, lire.postings, cent.recall, cent.postings
            );
            lire_sum += lire.recall;
            cent_sum += cent.recall;
        }
        let (lire, cent) = (lire_sum / seeds as f64, cent_sum / seeds as f64);
        report.push(format!("{corpus:?}: lire {lire:.4} centroids {cent:.4}"));
        // SE of a 150-query recall@10 mean is ~0.01-0.02 here.
        assert!(
            cent >= lire - 0.02,
            "{corpus:?}: centroids recall@10 {cent:.4} below lire {lire:.4} - 0.02"
        );
        // The point of the mode: on clustered data it must beat lire by a
        // margin far outside noise (measured gap 0.25, SE of the difference
        // ~0.02), so a build that silently fell back to lire or scratch
        // quality while still labelled `centroids` fails here.
        if matches!(corpus, Corpus::Clustered) {
            assert!(
                cent >= lire + 0.10,
                "clustered: centroids recall@10 {cent:.4} not >= lire {lire:.4} + 0.10"
            );
        }
    }
    eprintln!("recall@10 after 1 + {ROUNDS} merges: {}", report.join("; "));
}
