//! Segment-cache replacement policy under the access pattern a search
//! makes: every search touches every segment of its namespace, so a
//! namespace whose working set is larger than the cache is a cyclic scan.
//! Runs real searches through `Searcher` (admission, pins, every pass) and
//! counts cold opens.

use super::*;

/// `segs` segments of `docs` text documents with a 4-d vector each, the
/// same text in every segment so every search reads every segment.
fn corpus(dir: &std::path::Path, ns: &str, segs: usize, docs: usize) -> Manifest {
    let mut entries = Vec::new();
    for s in 0..segs {
        let seg = format!("s{s:03}");
        let mut w = SegmentWriter::new(SegmentId(seg.clone()), dir.join(ns).join(&seg));
        for i in 0..docs {
            let n = (s * docs + i) as f32;
            let angle = n * std::f32::consts::PI / (segs * docs) as f32;
            w.add_document(
                DocumentId(format!("{seg}-d{i}")),
                vec![
                    Field::text(
                        "t",
                        format!(
                            "alpha beta gamma doc{i} seg{s} filler words {} {} {}",
                            i % 7,
                            i % 13,
                            i % 29
                        ),
                    ),
                    Field::vector("emb", vec![angle.cos(), angle.sin(), 0.0, 0.0]),
                ],
            );
        }
        w.finalize(Bm25Params::default()).unwrap();
        entries.push(ManifestEntry {
            segment_id: SegmentId(seg),
            doc_count: docs as u32,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
        });
    }
    Manifest {
        version: 1,
        segments: entries,
        ..Default::default()
    }
}

fn kw(i: usize) -> SearchQuery {
    let mut q = mk_query(["alpha", "beta", "gamma", "alpha beta"][i % 4], 10);
    q.no_cache = Some(true);
    q
}

/// Bytes the cache charges to hold every segment of `manifest` (keyword
/// searches), measured with an unbounded cache.
fn working_set(dir: &std::path::Path, ns: &NamespaceId, manifest: &Manifest) -> u64 {
    let searcher = Searcher::with_segment_cache_limits(dir.to_path_buf(), 4096, u64::MAX);
    searcher.search(ns, manifest, &kw(0), None).unwrap();
    searcher.segment_cache_bytes()
}

/// Mean cold opens per search over `n` searches after `warm` searches.
fn cold_per_search(
    searcher: &Searcher,
    ns: &NamespaceId,
    manifest: &Manifest,
    warm: usize,
    n: usize,
) -> f64 {
    for i in 0..warm {
        searcher.search(ns, manifest, &kw(i), None).unwrap();
    }
    let mut cold = 0usize;
    for i in 0..n {
        let (_, stats) = searcher
            .search_with_stats(ns, manifest, &kw(i), None)
            .unwrap();
        cold += stats.open_cold;
    }
    cold as f64 / n as f64
}

#[test]
fn baseline_cyclic_scan_cold_opens() {
    let dir = tempfile::tempdir().unwrap();
    let ns = NamespaceId("acme/docs".into());
    const SEGS: usize = 8;
    let manifest = corpus(dir.path(), &ns.0, SEGS, 300);
    let ws = working_set(dir.path(), &ns, &manifest);
    for pct in [90u64, 50] {
        let searcher =
            Searcher::with_segment_cache_limits(dir.path().to_path_buf(), 4096, ws * pct / 100);
        let cold = cold_per_search(&searcher, &ns, &manifest, 5, 40);
        println!(
            "cache {pct}% of {ws} B: cold opens/search {cold:.2} of {SEGS}, hit rate {:.1}%",
            100.0 * (1.0 - cold / SEGS as f64)
        );
    }
}

fn knn(i: usize) -> SearchQuery {
    let mut q = mk_query("", 10);
    q.no_cache = Some(true);
    let a = i as f32 * 0.37;
    q.knn = Some(kosha_core::KnnQuery {
        query_text: None,
        embedding_model: None,
        field: "emb".into(),
        vector: vec![a.cos(), a.sin(), 0.0, 0.0],
        k: 10,
        num_candidates: 50,
        filter: None,
        vectors: None,
        scoring: None,
        exact: false,
    });
    q
}

fn run(searcher: &Searcher, ns: &NamespaceId, m: &Manifest, q: &SearchQuery) -> usize {
    searcher.search_with_stats(ns, m, q, None).unwrap().1.open_cold
}

#[test]
fn baseline_other_shapes() {
    let dir = tempfile::tempdir().unwrap();
    let a = NamespaceId("acme/a".into());
    let b = NamespaceId("acme/b".into());
    const SEGS: usize = 8;
    let ma = corpus(dir.path(), &a.0, SEGS, 300);
    let mb = corpus(dir.path(), &b.0, SEGS, 300);
    // kNN + keyword working set of one namespace.
    let full = {
        let s = Searcher::with_segment_cache_limits(dir.path().to_path_buf(), 4096, u64::MAX);
        run(&s, &a, &ma, &kw(0));
        run(&s, &a, &ma, &knn(0));
        s.segment_cache_bytes()
    };
    for pct in [90u64, 50] {
        let s = Searcher::with_segment_cache_limits(dir.path().to_path_buf(), 4096, full * pct / 100);
        let (mut c, mut n) = (0, 0);
        for i in 0..40 {
            let q = if i % 2 == 0 { kw(i) } else { knn(i) };
            let x = run(&s, &a, &ma, &q);
            if i >= 6 { c += x; n += 1; }
        }
        println!("mix kw/knn {pct}%: cold/search {:.2}", c as f64 / n as f64);
    }
    // Two namespaces alternating, cache = 90% of both keyword sets.
    let ws = working_set(dir.path(), &a, &ma) * 2;
    for pct in [90u64, 50] {
        let s = Searcher::with_segment_cache_limits(dir.path().to_path_buf(), 4096, ws * pct / 100);
        let (mut c, mut n) = (0, 0);
        for i in 0..40 {
            let x = if i % 2 == 0 { run(&s, &a, &ma, &kw(i)) } else { run(&s, &b, &mb, &kw(i)) };
            if i >= 6 { c += x; n += 1; }
        }
        println!("two ns alternating {pct}% of both: cold/search {:.2}", c as f64 / n as f64);
    }
    // Four concurrent searchers on one namespace.
    let ws1 = working_set(dir.path(), &a, &ma);
    for pct in [90u64, 50] {
        let s = Searcher::with_segment_cache_limits(dir.path().to_path_buf(), 4096, ws1 * pct / 100);
        let cold = AtomicUsize::new(0);
        std::thread::scope(|sc| {
            for t in 0..4 {
                let (s, a, ma, cold) = (&s, &a, &ma, &cold);
                sc.spawn(move || {
                    for i in 0..20 {
                        cold.fetch_add(run(s, a, ma, &kw(i + t)), Ordering::Relaxed);
                    }
                });
            }
        });
        println!("4 concurrent {pct}%: cold/search {:.2}", cold.load(Ordering::Relaxed) as f64 / 80.0);
    }
}
