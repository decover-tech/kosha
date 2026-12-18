//! Exact filtered kNN without a whole local `doc_vectors.bin`.
//!
//! A query node never promotes an f32 segment's sidecar whole (it is as
//! large as the f32 vector index and no f32 reader needs all of it), so
//! exact filtered kNN (#252) reads the candidates' vectors by range. These
//! tests pin that the ranged read returns exactly what the whole file does
//! — same documents, same score bits — and that a segment with a quantized
//! column is still the one that keeps the whole file.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use kosha_core::{Bm25Params, DocumentId, Field, SegmentId, VectorQuantization};
use kosha_segment::{
    doc_vectors_header_len, doc_vectors_kept_whole, span_cache, ExactKnnSource, SegmentReader,
    SegmentWriter, VectorQuantizationConfig, VectorStoreMode, DOC_VECTORS_FILE,
};

fn temp_dir(name: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "kosha-dv-remote-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Deterministic pseudo-random vector in `[-1, 1)^dim`.
fn vector(seed: u64, dim: usize) -> Vec<f32> {
    let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03;
    (0..dim)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 40) as f32 / (1u64 << 23) as f32 - 1.0
        })
        .collect()
}

/// A sidecar segment of `n` documents with a `dim`-dimensional `emb` and a
/// small second vector field, so the sidecar interleaves two fields.
fn write(
    dir: &Path,
    n: usize,
    dim: usize,
    quantization: VectorQuantizationConfig,
) -> kosha_core::Footer {
    let mut w = SegmentWriter::new(SegmentId("dv".into()), dir.to_path_buf())
        .with_vector_store_mode(VectorStoreMode::Sidecar)
        .with_vector_quantization(quantization);
    for i in 0..n {
        w.add_document(
            DocumentId(format!("doc-{i:05}")),
            vec![
                Field::text("body", format!("document {i}")),
                Field::vector("emb", vector(i as u64, dim)),
                Field::vector("title_emb", vector(1_000_000 + i as u64, 8)),
            ],
        );
    }
    w.finalize(Bm25Params::default()).unwrap()
}

/// A copy of `seg` as a query node holds it after this change: every file
/// but `doc_vectors.bin`, whose header alone sits in the span cache (the
/// scoring hydration fetches it for a filtered kNN).
fn node_copy(seg: &Path, name: &str, with_header: bool) -> PathBuf {
    let node = temp_dir(name);
    for entry in std::fs::read_dir(seg).unwrap().flatten() {
        let file = entry.file_name();
        if file == DOC_VECTORS_FILE || entry.path().is_dir() {
            continue;
        }
        std::fs::copy(entry.path(), node.join(&file)).unwrap();
    }
    if with_header {
        let all = std::fs::read(seg.join(DOC_VECTORS_FILE)).unwrap();
        let len = doc_vectors_header_len(&all).unwrap().unwrap() as usize;
        put_span(&node, 0, &all[..len]);
    }
    node
}

fn put_span(node: &Path, start: u64, bytes: &[u8]) {
    let dir = span_cache::spans_dir(node, DOC_VECTORS_FILE);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join(span_cache::span_file_name(
            start,
            start + bytes.len() as u64,
        )),
        bytes,
    )
    .unwrap();
}

/// Hits as `(doc_seq, score bits)`: equal only if bit-identical.
fn bits(hits: &[(u32, f64)]) -> Vec<(u32, u64)> {
    hits.iter().map(|&(id, s)| (id, s.to_bits())).collect()
}

/// Every eleventh document passes (a sparse matter), or all of them.
fn exact_is_identical_without_the_whole_file(n: usize, dim: usize, every: u32) {
    let seg = temp_dir("seg");
    write(&seg, n, dim, VectorQuantizationConfig::default());
    let file_len = std::fs::metadata(seg.join(DOC_VECTORS_FILE)).unwrap().len();
    let candidates: Vec<u32> = (0..n as u32).filter(|i| i % every == 0).collect();
    let query = vector(424_242, dim);

    let whole = SegmentReader::open(seg.clone()).unwrap();
    let want = whole
        .knn_exact_filtered("emb", &query, 10, &candidates)
        .unwrap()
        .unwrap();
    assert_eq!(want.source, ExactKnnSource::Sidecar);
    assert_eq!(want.hits.len(), 10);

    // The node fetches ranges from the "remote" segment into its span cache.
    let node = node_copy(&seg, "node", true);
    let remote = std::fs::read(seg.join(DOC_VECTORS_FILE)).unwrap();
    let fetched = AtomicU64::new(0);
    let max_range = AtomicU64::new(0);
    let fetch = |dir: &Path, file: &str, ranges: &[(u64, u64)]| {
        assert_eq!(file, DOC_VECTORS_FILE);
        for &(s, e) in ranges {
            fetched.fetch_add(e - s, Ordering::Relaxed);
            max_range.fetch_max(e - s, Ordering::Relaxed);
            put_span(dir, s, &remote[s as usize..e as usize]);
        }
        kosha_segment::span_cache::SpanHolds::new()
    };
    let reader = SegmentReader::open(node.clone()).unwrap();
    let (cold_bytes, requests) = reader
        .exact_vector_read_cost("emb", &candidates, 0)
        .unwrap();
    assert!(requests > 0);
    let got = reader
        .knn_exact_filtered_fetching("emb", &query, 10, &candidates, Some(&fetch))
        .unwrap()
        .unwrap();
    assert_eq!(cold_bytes, fetched.load(Ordering::Relaxed));
    assert_eq!(
        reader.exact_vector_read_cost("emb", &candidates, 0),
        Some((0, 0))
    );
    assert!(!node.join(DOC_VECTORS_FILE).exists(), "never fetched whole");
    assert_eq!(got.source, ExactKnnSource::Sidecar, "not the posting scan");
    assert_eq!(got.postings_hydrated, 0);
    assert_eq!(got.vectors_scored, want.vectors_scored);
    assert_eq!(bits(&got.hits), bits(&want.hits), "bit-identical hits");
    let fetched = fetched.load(Ordering::Relaxed);
    assert!(
        fetched > 0 && fetched <= file_len,
        "{fetched} of {file_len}"
    );
    assert!(
        max_range.load(Ordering::Relaxed) <= kosha_segment::DocVectors::MAX_RUN_BYTES,
        "one run never asks for more than MAX_RUN_BYTES"
    );

    // A warm repeat reads the cached ranges: no fetch, same answer.
    let again = SegmentReader::open(node.clone()).unwrap();
    let no_fetch = |_: &Path, _: &str, r: &[(u64, u64)]| panic!("warm repeat fetched {r:?}");
    let warm = again
        .knn_exact_filtered_fetching("emb", &query, 10, &candidates, Some(&no_fetch))
        .unwrap()
        .unwrap();
    assert_eq!(bits(&warm.hits), bits(&want.hits));

    for dir in [seg, node] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// A fetch whose spans are only held in memory (the server's span write
/// queue was full, so nothing reaches disk): the exact path reads them
/// while it holds them and answers from the sidecar, bit-identical. If the
/// reader let the holds go before reading, the ranges would vanish and it
/// would fall back to scoring postings.
#[test]
fn exact_filtered_knn_reads_spans_that_are_only_held_in_memory() {
    let (n, dim) = (1_200, 32);
    let seg = temp_dir("seg");
    write(&seg, n, dim, VectorQuantizationConfig::default());
    let candidates: Vec<u32> = (0..n as u32).filter(|i| i % 5 == 0).collect();
    let query = vector(777, dim);
    let want = SegmentReader::open(seg.clone())
        .unwrap()
        .knn_exact_filtered("emb", &query, 10, &candidates)
        .unwrap()
        .unwrap();

    let node = node_copy(&seg, "held", true);
    let remote = std::fs::read(seg.join(DOC_VECTORS_FILE)).unwrap();
    let held = std::sync::Arc::new(AtomicU64::new(0));
    let fetch = |dir: &Path, file: &str, ranges: &[(u64, u64)]| {
        ranges
            .iter()
            .map(|&(s, e)| {
                span_cache::PendingSpan::register_held(
                    dir,
                    file,
                    s,
                    remote[s as usize..e as usize].to_vec(),
                    held.clone(),
                )
            })
            .collect::<span_cache::SpanHolds>()
    };
    let got = SegmentReader::open(node.clone())
        .unwrap()
        .knn_exact_filtered_fetching("emb", &query, 10, &candidates, Some(&fetch))
        .unwrap()
        .unwrap();
    assert_eq!(got.source, ExactKnnSource::Sidecar, "not the posting scan");
    assert_eq!(bits(&got.hits), bits(&want.hits));
    assert_eq!(held.load(Ordering::Relaxed), 0, "released once read");
    assert!(
        span_cache::SpanIndex::load(&node, DOC_VECTORS_FILE)
            .spans()
            .len()
            == 1,
        "nothing but the header on disk"
    );
    for dir in [seg, node] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[test]
fn exact_filtered_knn_reads_sparse_candidates_by_range_with_identical_hits() {
    exact_is_identical_without_the_whole_file(3_000, 64, 11);
}

#[test]
fn split_exact_windows_preserve_cached_gaps_and_fail_on_missing_ranges() {
    let seg = temp_dir("split");
    write(&seg, 1000, 64, VectorQuantizationConfig::default());
    let node = node_copy(&seg, "split-node", true);
    let ids = [0, 300, 600, 900];
    let query = vector(23, 64);
    let want = SegmentReader::open(seg.clone())
        .unwrap()
        .knn_exact_filtered("emb", &query, 2, &ids)
        .unwrap()
        .unwrap();
    let reader = SegmentReader::open(node.clone()).unwrap();
    let remote = std::fs::read(seg.join(DOC_VECTORS_FILE)).unwrap();
    let plan = reader
        .plan_exact_vectors("emb", &ids, 0)
        .unwrap()
        .1
        .unwrap();
    assert_eq!(plan.missing().len(), 4);
    for i in [1, 3] {
        let (lo, hi) = plan.missing()[i];
        put_span(&node, lo, &remote[lo as usize..hi as usize]);
    }
    let plan = reader
        .plan_exact_vectors("emb", &ids, 0)
        .unwrap()
        .1
        .unwrap();
    assert_eq!(plan.missing().len(), 2);
    let held = std::sync::Arc::new(AtomicU64::new(0));
    let part = |i| {
        let (lo, hi) = plan.missing()[i];
        assert!(plan.score(i..i + 1, &query, 2).is_err());
        let _hold = span_cache::PendingSpan::register_held(
            &node,
            DOC_VECTORS_FILE,
            lo,
            remote[lo as usize..hi as usize].to_vec(),
            held.clone(),
        );
        plan.score(i..i + 1, &query, 2).unwrap()
    };
    let mut result = part(0usize);
    assert_eq!(held.load(Ordering::Relaxed), 0);
    result.merge_sidecar(part(1), 2);
    assert_eq!(result.vectors_scored, ids.len());
    assert_eq!(bits(&result.hits), bits(&want.hits));
    for dir in [seg, node] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// Every document passes (a one-matter segment): one dense run per
/// `MAX_RUN_BYTES`, not one read the size of the file.
#[test]
fn exact_filtered_knn_reads_a_dense_set_in_bounded_runs_with_identical_hits() {
    // 2,100 x 1024-dim f32 vectors = 8.6 MB > MAX_RUN_BYTES (8 MiB).
    exact_is_identical_without_the_whole_file(2_100, 1024, 1);
}

/// With neither the whole file nor its header (a shed header fetch) the
/// exact path still answers, from the vector postings, as before.
#[test]
fn exact_filtered_knn_without_the_header_scores_postings() {
    let seg = temp_dir("seg");
    write(&seg, 600, 32, VectorQuantizationConfig::default());
    let node = node_copy(&seg, "node", false);
    let candidates: Vec<u32> = (0..600).filter(|i| i % 7 == 0).collect();
    let query = vector(99, 32);
    let reader = SegmentReader::open(node.clone()).unwrap();
    assert_eq!(reader.exact_vector_read_cost("emb", &candidates, 0), None);
    let no_fetch = |_: &Path, _: &str, _: &[(u64, u64)]| panic!("unexpected posting scan");
    assert!(reader
        .knn_exact_filtered_with_fallback("emb", &query, 5, &candidates, Some(&no_fetch), false)
        .unwrap()
        .is_err());
    let got = reader
        .knn_exact_filtered("emb", &query, 5, &candidates)
        .unwrap()
        .unwrap();
    assert_eq!(got.source, ExactKnnSource::Postings);
    assert_eq!(got.hits.len(), 5);
    let want = SegmentReader::open(seg.clone())
        .unwrap()
        .knn_exact_filtered("emb", &query, 5, &candidates)
        .unwrap()
        .unwrap();
    assert_eq!(
        got.hits.iter().map(|h| h.0).collect::<Vec<_>>(),
        want.hits.iter().map(|h| h.0).collect::<Vec<_>>()
    );
    for dir in [seg, node] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[test]
fn rescore_recovers_when_promotion_replaces_ranges_during_fetch() {
    let seg = temp_dir("promote");
    write(
        &seg,
        600,
        32,
        VectorQuantizationConfig::all(VectorQuantization::I8),
    );
    let node = node_copy(&seg, "promote-node", true);
    let reader = SegmentReader::open(node.clone()).unwrap();
    let query = vector(99, 32);
    let candidates = [1, 30, 599];
    let promote = |dir: &Path, file: &str, _: &[(u64, u64)]| {
        assert_eq!(file, DOC_VECTORS_FILE);
        std::fs::copy(seg.join(file), dir.join(file)).unwrap();
        std::fs::remove_dir_all(span_cache::spans_dir(dir, file)).unwrap();
        span_cache::SpanHolds::new()
    };
    let result = reader.knn_exact_scores_fetching("emb", &query, &candidates, Some(&promote));
    assert_eq!(result.unavailable, 0);
    assert_eq!(result.scores.len(), candidates.len());
    assert!(result.ranged_spans > 0);
    for dir in [seg, node] {
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Only a quantized column's segment keeps `doc_vectors.bin` whole: its
/// per-segment rescoring reads it (by range when it is not whole).
#[test]
fn only_quantized_columns_keep_the_sidecar_whole() {
    let f32_seg = temp_dir("f32");
    let f32_footer = write(&f32_seg, 50, 16, VectorQuantizationConfig::default());
    assert!(f32_footer.doc_vectors);
    assert!(!doc_vectors_kept_whole(&f32_footer));
    assert!(!kosha_segment::segment_keeps_doc_vectors_whole(&f32_seg));

    let i8_seg = temp_dir("i8");
    let i8_footer = write(
        &i8_seg,
        50,
        16,
        VectorQuantizationConfig::default().with_field("emb", VectorQuantization::I8),
    );
    assert!(doc_vectors_kept_whole(&i8_footer));
    assert!(kosha_segment::segment_keeps_doc_vectors_whole(&i8_seg));

    // A legacy footer listing no columns cannot say: kept whole, as before.
    let legacy = kosha_core::Footer {
        vector_fields: None,
        ..f32_footer.clone()
    };
    assert!(doc_vectors_kept_whole(&legacy));
    // No sidecar at all: nothing to keep.
    let inline = kosha_core::Footer {
        doc_vectors: false,
        ..i8_footer
    };
    assert!(!doc_vectors_kept_whole(&inline));
    for dir in [f32_seg, i8_seg] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// What the doc-store promoter does to a query node's segment: land the
/// whole `doc_vectors.bin`, then drop its spans (`finish_promotion`).
fn promote(seg: &Path, node: &Path) {
    std::fs::copy(seg.join(DOC_VECTORS_FILE), node.join(DOC_VECTORS_FILE)).unwrap();
    std::fs::remove_dir_all(span_cache::spans_dir(node, DOC_VECTORS_FILE)).unwrap();
}

fn i8_emb() -> VectorQuantizationConfig {
    VectorQuantizationConfig::default().with_field("emb", VectorQuantization::I8)
}

/// The race behind the cold-pass 503: the span listing is taken, the
/// promoter lands the whole file and drops the spans, then the vectors are
/// read. The read must find them in the whole file, not fail.
#[test]
fn cached_vector_read_survives_a_promotion_after_the_listing() {
    let (n, dim) = (800, 32);
    let seg = temp_dir("seg");
    write(&seg, n, dim, i8_emb());
    let node = node_copy(&seg, "promoted-after-listing", false);
    let all = std::fs::read(seg.join(DOC_VECTORS_FILE)).unwrap();
    let header_len = doc_vectors_header_len(&all).unwrap().unwrap() as usize;
    let dv = kosha_segment::DocVectors::from_prefix(node.clone(), &all[..header_len])
        .unwrap()
        .unwrap();
    let candidates: Vec<u32> = (0..n as u32).filter(|i| i % 3 == 0).collect();
    for (s, e) in dv.field_vector_ranges("emb", &candidates) {
        put_span(&node, s, &all[s as usize..e as usize]);
    }
    let whole = kosha_segment::DocVectors::open(seg.join(DOC_VECTORS_FILE)).unwrap();
    let mut want: Vec<(u32, Vec<u32>)> = Vec::new();
    whole
        .visit_field_vectors("emb", &candidates, |d, v| {
            want.push((d, v.iter().map(|x| x.to_bits()).collect()))
        })
        .unwrap();

    let spans = span_cache::SpanIndex::load(&node, DOC_VECTORS_FILE);
    assert!(!spans.is_empty());
    promote(&seg, &node);
    let mut got: Vec<(u32, Vec<u32>)> = Vec::new();
    dv.visit_field_vectors_cached(&spans, "emb", &candidates, |d, v| {
        got.push((d, v.iter().map(|x| x.to_bits()).collect()))
    })
    .expect("spans dropped by a promotion are read from the whole file");
    assert_eq!(got, want);
    for dir in [seg, node] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// End to end on a quantized column: the promotion lands while exact
/// filtered kNN fetches the candidates' ranges (so before its second
/// listing). It must still answer from the sidecar, bit-identical to the
/// whole-file run — scoring postings here is what the query layer turned
/// into a 503 "lost segment".
#[test]
fn exact_filtered_knn_survives_a_promotion_during_its_fetch() {
    let (n, dim) = (1_000, 32);
    let seg = temp_dir("seg");
    write(&seg, n, dim, i8_emb());
    let candidates: Vec<u32> = (0..n as u32).filter(|i| i % 7 == 0).collect();
    let query = vector(31_337, dim);
    let want = SegmentReader::open(seg.clone())
        .unwrap()
        .knn_exact_filtered("emb", &query, 10, &candidates)
        .unwrap()
        .unwrap();
    assert_eq!(want.source, ExactKnnSource::Sidecar);

    let node = node_copy(&seg, "promoted-during-fetch", true);
    let remote = std::fs::read(seg.join(DOC_VECTORS_FILE)).unwrap();
    let promoted = AtomicU64::new(0);
    let fetch = |dir: &Path, file: &str, ranges: &[(u64, u64)]| {
        assert_eq!(file, DOC_VECTORS_FILE);
        for &(s, e) in ranges {
            put_span(dir, s, &remote[s as usize..e as usize]);
        }
        promote(&seg, dir);
        promoted.fetch_add(1, Ordering::Relaxed);
        span_cache::SpanHolds::new()
    };
    let got = SegmentReader::open(node.clone())
        .unwrap()
        .knn_exact_filtered_fetching("emb", &query, 10, &candidates, Some(&fetch))
        .unwrap()
        .unwrap();
    assert_eq!(promoted.load(Ordering::Relaxed), 1);
    assert_eq!(got.source, ExactKnnSource::Sidecar, "not the posting scan");
    assert_eq!(got.postings_hydrated, 0);
    assert_eq!(bits(&got.hits), bits(&want.hits), "bit-identical hits");
    for dir in [seg, node] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// A quantized column whose header is not local (its best-effort
/// pre-fetch was shed or failed) fetches it on demand and answers exactly
/// from the sidecar; an f32 column, whose postings are exact, still scores
/// them as before (no extra fetch).
#[test]
fn exact_filtered_knn_fetches_a_missing_header_on_demand_for_a_quantized_column() {
    let (n, dim) = (900, 32);
    let candidates: Vec<u32> = (0..n as u32).filter(|i| i % 9 == 0).collect();
    let query = vector(4_242, dim);
    for quantized in [true, false] {
        let seg = temp_dir("seg");
        let config = if quantized {
            i8_emb()
        } else {
            VectorQuantizationConfig::default()
        };
        write(&seg, n, dim, config);
        let want = SegmentReader::open(seg.clone())
            .unwrap()
            .knn_exact_filtered("emb", &query, 10, &candidates)
            .unwrap()
            .unwrap();
        let node = node_copy(&seg, "no-header", false);
        let remote = std::fs::read(seg.join(DOC_VECTORS_FILE)).unwrap();
        let header_asks = AtomicU64::new(0);
        let fetch = |dir: &Path, file: &str, ranges: &[(u64, u64)]| {
            if file == DOC_VECTORS_FILE {
                for &(s, e) in ranges {
                    if s == 0 {
                        header_asks.fetch_add(1, Ordering::Relaxed);
                    }
                    let e = (e as usize).min(remote.len());
                    put_span(dir, s, &remote[s as usize..e]);
                }
            } else {
                // Vector postings: the f32 column's scan reads them whole.
                let src = seg.join(file);
                if !dir.join(file).exists() {
                    std::fs::copy(src, dir.join(file)).unwrap();
                }
            }
            span_cache::SpanHolds::new()
        };
        let got = SegmentReader::open(node.clone())
            .unwrap()
            .knn_exact_filtered_fetching("emb", &query, 10, &candidates, Some(&fetch))
            .unwrap()
            .unwrap();
        if quantized {
            assert_eq!(header_asks.load(Ordering::Relaxed), 1);
            assert_eq!(got.source, ExactKnnSource::Sidecar, "not the posting scan");
            assert_eq!(bits(&got.hits), bits(&want.hits), "bit-identical hits");
        } else {
            assert_eq!(
                header_asks.load(Ordering::Relaxed),
                0,
                "f32: no header fetch"
            );
            assert_eq!(got.source, ExactKnnSource::Postings, "f32: as before");
        }
        for dir in [seg, node] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// Global rescoring's ranged read (#381) under the same race: the
/// promotion lands during its fetch, so its second listing already lacks
/// the spans. Every vector must still be read (from the whole file).
#[test]
fn exact_rescore_survives_a_promotion_during_its_fetch() {
    let (n, dim) = (700, 32);
    let seg = temp_dir("seg");
    write(&seg, n, dim, i8_emb());
    let doc_seqs: Vec<u32> = (0..n as u32).filter(|i| i % 4 == 0).collect();
    let query = vector(8_080, dim);
    let mut want = SegmentReader::open(seg.clone())
        .unwrap()
        .knn_exact_scores_fetching("emb", &query, &doc_seqs, None);
    assert_eq!(want.unavailable, 0);

    let node = node_copy(&seg, "rescore-promoted", true);
    let remote = std::fs::read(seg.join(DOC_VECTORS_FILE)).unwrap();
    let fetch = |dir: &Path, _: &str, ranges: &[(u64, u64)]| {
        for &(s, e) in ranges {
            put_span(dir, s, &remote[s as usize..e as usize]);
        }
        promote(&seg, dir);
        span_cache::SpanHolds::new()
    };
    let mut got = SegmentReader::open(node.clone())
        .unwrap()
        .knn_exact_scores_fetching("emb", &query, &doc_seqs, Some(&fetch));
    assert!(got.ranged);
    assert_eq!(got.unavailable, 0, "{:?}", got.reason);
    want.scores.sort_unstable_by_key(|s| s.0);
    got.scores.sort_unstable_by_key(|s| s.0);
    assert_eq!(bits(&got.scores), bits(&want.scores));
    for dir in [seg, node] {
        let _ = std::fs::remove_dir_all(dir);
    }
}
