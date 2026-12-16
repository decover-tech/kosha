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
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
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

const LRU: SegmentCachePolicy = SegmentCachePolicy::Lru;
const LFU: SegmentCachePolicy = SegmentCachePolicy::WTinyLfu;

fn searcher(dir: &std::path::Path, max_bytes: u64, policy: SegmentCachePolicy) -> Searcher {
    Searcher::with_segment_cache_limits(dir.to_path_buf(), 4096, max_bytes)
        .with_segment_cache_policy(policy)
}

/// Cold opens of one search.
fn run(searcher: &Searcher, ns: &NamespaceId, m: &Manifest, q: &SearchQuery) -> usize {
    match searcher.search_with_stats(ns, m, q, None) {
        Ok((_, stats)) => stats.open_cold,
        Err(e) => panic!("search failed ({:?}): {e}", searcher.segment_cache_policy()),
    }
}

/// Segments of `ns` resident in the cache.
fn resident(searcher: &Searcher, ns: &str) -> usize {
    searcher
        .segment_cache
        .entries
        .lock()
        .unwrap()
        .keys()
        .filter(|key| key.0 == ns)
        .count()
}

struct Shapes {
    _dir: tempfile::TempDir,
    a: NamespaceId,
    b: NamespaceId,
    ma: Manifest,
    mb: Manifest,
    /// Keyword working set of one namespace, bytes.
    ws: u64,
}

const SEGS: usize = 8;

fn shapes() -> Shapes {
    let dir = tempfile::tempdir().unwrap();
    let a = NamespaceId("acme/a".into());
    let b = NamespaceId("acme/b".into());
    let ma = corpus(dir.path(), &a.0, SEGS, 300);
    let mb = corpus(dir.path(), &b.0, SEGS, 300);
    let ws = working_set(dir.path(), &a, &ma);
    Shapes {
        _dir: dir,
        a,
        b,
        ma,
        mb,
        ws,
    }
}

/// Hit rate (1 - cold opens / segments read) of `searches` searches after
/// `warm`, each `step(i)` returning (cold opens, segments read).
fn hit_rate(warm: usize, searches: usize, mut step: impl FnMut(usize) -> (usize, usize)) -> f64 {
    for i in 0..warm {
        step(i);
    }
    let (mut cold, mut read) = (0, 0);
    for i in warm..warm + searches {
        let (c, r) = step(i);
        cold += c;
        read += r;
    }
    1.0 - cold as f64 / read as f64
}

/// The best hit rate a cache of `budget` bytes can have on a cyclic scan
/// of `manifest`: the most segments that fit, over the segments read.
fn optimal(s: &Shapes, budget: u64) -> f64 {
    let searcher = searcher(s._dir.path(), u64::MAX, LRU);
    run(&searcher, &s.a, &s.ma, &kw(0));
    let mut sizes: Vec<u64> = searcher
        .segment_cache
        .entries
        .lock()
        .unwrap()
        .values()
        .map(|(_, size)| *size)
        .collect();
    sizes.sort_unstable();
    let (mut sum, mut fit) = (0, 0);
    for size in sizes {
        sum += size;
        if sum > budget {
            break;
        }
        fit += 1;
    }
    fit as f64 / SEGS as f64
}

fn one_ns(s: &Shapes, pct: u64, policy: SegmentCachePolicy) -> f64 {
    let searcher = searcher(s._dir.path(), s.ws * pct / 100, policy);
    hit_rate(6, 40, |i| (run(&searcher, &s.a, &s.ma, &kw(i)), SEGS))
}

fn mixed(s: &Shapes, pct: u64, policy: SegmentCachePolicy) -> f64 {
    // Budget against the keyword + vector working set.
    let full = {
        let s1 = searcher(s._dir.path(), u64::MAX, LRU);
        run(&s1, &s.a, &s.ma, &kw(0));
        run(&s1, &s.a, &s.ma, &knn(0));
        s1.segment_cache_bytes()
    };
    let searcher = searcher(s._dir.path(), full * pct / 100, policy);
    hit_rate(6, 40, |i| {
        let q = if i % 2 == 0 { kw(i) } else { knn(i) };
        (run(&searcher, &s.a, &s.ma, &q), SEGS)
    })
}

fn two_ns(s: &Shapes, pct: u64, policy: SegmentCachePolicy) -> f64 {
    let searcher = searcher(s._dir.path(), 2 * s.ws * pct / 100, policy);
    hit_rate(6, 40, |i| {
        let cold = if i % 2 == 0 {
            run(&searcher, &s.a, &s.ma, &kw(i))
        } else {
            run(&searcher, &s.b, &s.mb, &kw(i))
        };
        (cold, SEGS)
    })
}

/// `threads` searchers on one namespace. Returns the hit rate and how
/// many searches admission shed (the default 2x live-bytes watermark, a 2 s
/// admission timeout so a shed costs 2 s, not 15). A shed search is retried
/// and not counted in the hit rate.
fn concurrent(s: &Shapes, pct: u64, policy: SegmentCachePolicy, threads: usize) -> (f64, usize) {
    let max = s.ws * pct / 100;
    let searcher = Searcher::with_memory_limits(
        s._dir.path().to_path_buf(),
        4096,
        max,
        max * DEFAULT_LIVE_BYTES_FACTOR,
        Duration::from_secs(2),
    )
    .with_segment_cache_policy(policy);
    for i in 0..6 {
        run(&searcher, &s.a, &s.ma, &kw(i));
    }
    let (cold, done, shed) = (
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
    );
    const PER: usize = 20;
    std::thread::scope(|sc| {
        for t in 0..threads {
            let (searcher, s, cold, done, shed) = (&searcher, s, &cold, &done, &shed);
            sc.spawn(move || {
                for i in 0..PER {
                    match searcher.search_with_stats(&s.a, &s.ma, &kw(i + t), None) {
                        Ok((_, stats)) => {
                            cold.fetch_add(stats.open_cold, Ordering::Relaxed);
                            done.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(KoshaError::Overloaded(_)) => {
                            shed.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => panic!("search failed: {e}"),
                    }
                }
            });
        }
    });
    let read = done.load(Ordering::Relaxed) * SEGS;
    (
        1.0 - cold.load(Ordering::Relaxed) as f64 / read.max(1) as f64,
        shed.load(Ordering::Relaxed),
    )
}

/// (a) The hit-rate table for every shape, both policies, printed for the
/// handoff, with the bars the policy has to clear.
#[test]
fn cyclic_scan_hit_rates_lru_vs_wtinylfu() {
    let s = shapes();
    let mut rows = Vec::new();
    for pct in [90u64, 50] {
        rows.push((
            format!("1 ns serial kw   {pct}%"),
            one_ns(&s, pct, LRU),
            one_ns(&s, pct, LFU),
        ));
        rows.push((
            format!("1 ns kw/kNN mix  {pct}%"),
            mixed(&s, pct, LRU),
            mixed(&s, pct, LFU),
        ));
        rows.push((
            format!("2 ns alternating {pct}%"),
            two_ns(&s, pct, LRU),
            two_ns(&s, pct, LFU),
        ));
        let (lru, lru_shed) = concurrent(&s, pct, LRU, 4);
        let (lfu, lfu_shed) = concurrent(&s, pct, LFU, 4);
        println!("4 concurrent {pct}%: searches shed lru {lru_shed} wtinylfu {lfu_shed} (of 80)");
        rows.push((format!("4 concurrent     {pct}%"), lru, lfu));
    }
    for pct in [90u64, 50] {
        println!(
            "optimal 1 ns {pct}%: {:.1}%",
            optimal(&s, s.ws * pct / 100) * 100.0
        );
    }
    for (shape, lru, lfu) in &rows {
        println!(
            "hit rate  {shape}:  lru {:5.1}%  wtinylfu {:5.1}%",
            lru * 100.0,
            lfu * 100.0
        );
    }
    let get = |name: &str| rows.iter().find(|(n, ..)| n.starts_with(name)).unwrap();
    // The single-namespace serial scans: no worse than LRU (which RC4
    // pinning already makes optimal: 7 of 8 fit at 90%, 4 of 8 at 50%).
    for name in ["1 ns serial kw   90", "1 ns kw/kNN mix  90"] {
        let (_, lru, lfu) = get(name);
        assert!(*lfu >= lru - 0.05, "{name}: wtinylfu {lfu} vs lru {lru}");
    }
    let (_, _, lfu) = get("1 ns serial kw   90");
    assert!(*lfu >= 0.85, "90% of the working set: ~90% hits, got {lfu}");
    let (_, _, lfu) = get("1 ns serial kw   50");
    let (_, lru, _) = get("1 ns serial kw   50");
    let best = optimal(&s, s.ws / 2);
    assert!(
        // Ties keep whichever segments got in first, which need not be
        // the smallest: at least all but one of the optimal count.
        *lfu >= best - 1.0 / SEGS as f64 - 0.01,
        "50% of the working set: {lfu} vs lru {lru}, optimal {best}"
    );
    // Where LRU collapses. (Margins hold with the whole suite running in
    // parallel on a loaded machine; the printed table is the measurement.)
    let (_, lru, lfu) = get("2 ns alternating 50");
    assert!(
        *lfu >= 0.35 && *lfu > lru + 0.25,
        "2 ns at 50%: lru {lru} wtinylfu {lfu}"
    );
    let (_, lru, lfu) = get("4 concurrent     50");
    assert!(
        *lfu >= 0.25 && *lfu > lru + 0.15,
        "4 concurrent at 50%: lru {lru} wtinylfu {lfu}"
    );
    let (_, _, lfu) = get("2 ns alternating 90");
    assert!(*lfu >= 0.80, "2 ns at 90%: {lfu}");
}

/// (b) Workload switch: after A has been hot, B takes the cache over.
/// Counted in searches until a B search opens nothing cold.
#[test]
fn workload_switch_takes_over_within_two_cache_fulls() {
    let s = shapes();
    let mut took = Vec::new();
    for policy in [LRU, LFU] {
        // Fits one namespace (and a bit), not both.
        let searcher = searcher(s._dir.path(), s.ws * 110 / 100, policy);
        for i in 0..30 {
            run(&searcher, &s.a, &s.ma, &kw(i));
        }
        let mut n = 0;
        loop {
            n += 1;
            if run(&searcher, &s.b, &s.mb, &kw(n)) == 0 || n > 50 {
                break;
            }
        }
        // The first all-hit search is search `n`: n - 1 searches loaded B.
        println!(
            "switch {policy:?}: B fully resident after {} search(es)",
            n - 1
        );
        took.push(n - 1);
    }
    // One cache-full = one search over B's 8 segments here. Frequency
    // admission is slower to switch than LRU by construction (A's scores
    // must fade first): the bar is ~2 cache-fulls after the first.
    assert!(took[1] <= 3, "wtinylfu took {} vs lru {}", took[1], took[0]);
}

/// The switch and the cyclic shapes for halving windows of 1, 2 and 10 ×
/// the cached segment count (the constant is 2; the paper samples 10×).
#[test]
fn halving_window_sweep() {
    let s = shapes();
    for per in [1u64, 2, 10] {
        let mk = |max: u64| {
            let searcher = searcher(s._dir.path(), max, LFU);
            searcher
                .segment_cache
                .lfu
                .as_ref()
                .unwrap()
                .scores
                .set_halving_per_segment(per);
            searcher
        };
        let sw = mk(s.ws * 110 / 100);
        for i in 0..30 {
            run(&sw, &s.a, &s.ma, &kw(i));
        }
        let mut n = 0;
        while run(&sw, &s.b, &s.mb, &kw(n)) != 0 && n < 60 {
            n += 1;
        }
        let two = mk(s.ws);
        let two_ns = hit_rate(6, 40, |i| {
            let (ns, m) = if i % 2 == 0 {
                (&s.a, &s.ma)
            } else {
                (&s.b, &s.mb)
            };
            (run(&two, ns, m, &kw(i)), SEGS)
        });
        let one = mk(s.ws * 9 / 10);
        let one_ns = hit_rate(6, 40, |i| (run(&one, &s.a, &s.ma, &kw(i)), SEGS));
        println!(
            "halving every {per}x cached: switch takes {n} searches; 2 ns at 50% {:.1}%; \
             1 ns at 90% {:.1}%",
            two_ns * 100.0,
            one_ns * 100.0
        );
    }
}

/// (c) Two namespaces competing for a cache that fits 1.5 of them: both
/// keep a stable resident share (judged as the next search start would),
/// hit rates at least LRU's, and no more evictions than misses.
#[test]
fn two_matters_competing_keep_stable_shares() {
    let s = shapes();
    let mut results = Vec::new();
    for policy in [LRU, LFU] {
        let searcher = searcher(s._dir.path(), s.ws * 3 / 2, policy);
        let evictions = |searcher: &Searcher| -> u64 {
            searcher
                .segment_cache_tenant_stats()
                .iter()
                .map(|t| t.evictions)
                .sum()
        };
        let (mut cold, mut early) = ((0, 0), 0);
        let mut shares = Vec::new();
        for i in 0..60 {
            if i == 30 {
                early = evictions(&searcher);
            }
            let ca = run(&searcher, &s.a, &s.ma, &kw(i));
            let cb = run(&searcher, &s.b, &s.mb, &kw(i));
            if i >= 30 {
                cold.0 += ca;
                cold.1 += cb;
                searcher.segment_cache.enforce_budget();
                shares.push((resident(&searcher, &s.a.0), resident(&searcher, &s.b.0)));
            }
        }
        let late = evictions(&searcher) - early;
        let hit = |c: usize| 100.0 * (1.0 - c as f64 / (30 * SEGS) as f64);
        let span = |f: fn(&(usize, usize)) -> usize| {
            (
                shares.iter().map(f).min().unwrap(),
                shares.iter().map(f).max().unwrap(),
            )
        };
        let (a, b) = (span(|x| x.0), span(|x| x.1));
        println!(
            "competing {policy:?}: hit a {:.1}% b {:.1}%; resident a {a:?} b {b:?}; \
             evictions {late} in 30 rounds",
            hit(cold.0),
            hit(cold.1)
        );
        results.push(((hit(cold.0) + hit(cold.1)) / 2.0, late, a.0.min(b.0)));
    }
    let (lru, lfu) = (results[0], results[1]);
    assert!(
        lfu.2 >= 3,
        "both keep a share of at least 3 segments: {lfu:?}"
    );
    assert!(
        lfu.0 >= 50.0 && lfu.0 >= lru.0 + 10.0,
        "hit rate {lfu:?} vs lru {lru:?}"
    );
    assert!(
        lfu.1 < lru.1,
        "fewer evictions than LRU: {lfu:?} vs {lru:?}"
    );
}

/// (d) One large segment against many small cached ones it is no more used
/// than: it must not displace them all.
#[test]
fn one_big_candidate_does_not_flush_many_small_segments() {
    let s = shapes();
    let big = NamespaceId("acme/big".into());
    let mbig = corpus(s._dir.path(), &big.0, 1, 300 * 5);
    let big_bytes = working_set(s._dir.path(), &big, &mbig);
    assert!(
        big_bytes > s.ws / 2,
        "the big segment is over half the small set"
    );
    for policy in [LRU, LFU] {
        // Holds the small namespace and a bit, not both.
        let searcher = searcher(s._dir.path(), s.ws * 105 / 100, policy);
        let small_hits = hit_rate(4, 30, |i| {
            let cold = run(&searcher, &s.a, &s.ma, &kw(i));
            run(&searcher, &big, &mbig, &kw(i));
            (cold, SEGS)
        });
        println!(
            "big vs small {policy:?}: small namespace hit rate {:.1}%",
            small_hits * 100.0
        );
        if policy == LFU {
            assert!(
                small_hits >= 0.9,
                "small segments keep their place: {small_hits}"
            );
        }
    }
}

/// (e) A warmed namespace is not displaced by the first searches of
/// another; a namespace that stays busy then takes the cache over.
#[test]
fn warmed_segments_survive_a_burst_then_yield_to_a_busy_matter() {
    let s = shapes();
    for policy in [LRU, LFU] {
        let searcher = searcher(s._dir.path(), s.ws * 110 / 100, policy);
        searcher.warm_segments(&s.a, &s.ma, false, None).unwrap();
        assert_eq!(resident(&searcher, &s.a.0), SEGS);
        run(&searcher, &s.b, &s.mb, &kw(0));
        // The next search start judges what the burst left.
        searcher.segment_cache.enforce_budget();
        let after_one = resident(&searcher, &s.a.0);
        let mut n = 1;
        while resident(&searcher, &s.b.0) < SEGS - 1 && n < 50 {
            run(&searcher, &s.b, &s.mb, &kw(n));
            n += 1;
        }
        println!(
            "warm {policy:?}: warmed segments left after one other search {after_one}; \
             busy namespace resident after {n} searches"
        );
        if policy == LFU {
            assert!(
                after_one >= SEGS - 1,
                "warm set kept through one search: {after_one}"
            );
            assert!(n <= 6, "a busy namespace takes over: {n} searches");
        }
    }
}

/// (f) Pinned entries are never victims, nor judged as candidates.
#[test]
fn pinned_segments_are_never_evicted() {
    let s = shapes();
    let searcher = searcher(s._dir.path(), u64::MAX, LFU);
    run(&searcher, &s.a, &s.ma, &kw(0));
    run(&searcher, &s.b, &s.mb, &kw(0));
    let pins: Vec<_> =
        s.ma.segments
            .iter()
            .map(|e| {
                searcher
                    .cached_segment_reader(&s.a.0, &e.segment_id.0)
                    .unwrap()
            })
            .collect();
    // Shrink the budget to nothing and walk.
    let cache = SegmentCache::with_policy(4096, 0, LFU);
    for (i, reader) in pins.iter().enumerate() {
        cache.insert(("acme/a".into(), format!("p{i}")), Arc::clone(reader), 10);
    }
    let idle = searcher
        .cached_segment_reader(&s.b.0, &s.mb.segments[0].segment_id.0)
        .unwrap();
    cache.insert(("acme/b".into(), "idle".into()), idle, 10);
    // `idle` moved in: the cache's Arc plus the searcher's — drop the
    // searcher so the cache holds the only reference.
    drop(searcher);
    cache.enforce_budget();
    let entries = cache.entries.lock().unwrap();
    assert_eq!(
        entries.len(),
        SEGS,
        "every pinned entry stays, the idle one goes"
    );
    assert!(entries.keys().all(|k| k.0 == "acme/a"));
}

/// (g) Selecting `lru` explicitly is the cache as before, and (h) the
/// policy never changes a search result.
#[test]
fn lru_is_unchanged_and_results_do_not_depend_on_the_policy() {
    let s = shapes();
    let budget = s.ws / 2;
    let default = Searcher::with_segment_cache_limits(s._dir.path().to_path_buf(), 4096, budget);
    // The default is the setting, `lru` when unset (the suite also runs
    // with KOSHA_SEGMENT_CACHE_POLICY=wtinylfu).
    assert_eq!(
        default.segment_cache_policy(),
        SegmentCachePolicy::from_env()
    );
    if std::env::var_os("KOSHA_SEGMENT_CACHE_POLICY").is_none() {
        assert_eq!(default.segment_cache_policy(), LRU);
        assert!(default.segment_cache.lfu.is_none());
    }
    let lru = searcher(s._dir.path(), budget, LRU);
    let lfu = searcher(s._dir.path(), budget, LFU);
    let key = |r: &SearchResult| {
        r.results
            .iter()
            .map(|h| (h.doc_id.0.clone(), h.score.to_bits()))
            .collect::<Vec<_>>()
    };
    for i in 0..24 {
        let (ns, m) = if i % 3 == 0 {
            (&s.b, &s.mb)
        } else {
            (&s.a, &s.ma)
        };
        let q = if i % 2 == 0 { kw(i) } else { knn(i) };
        // (Cold-open counts are not compared: parallel passes stamp
        // recency in thread order, so even two LRU runs differ.)
        let (r0, _) = default.search_with_stats(ns, m, &q, None).unwrap();
        let (r1, _) = lru.search_with_stats(ns, m, &q, None).unwrap();
        let (r2, _) = lfu.search_with_stats(ns, m, &q, None).unwrap();
        assert_eq!(key(&r0), key(&r1));
        assert_eq!(key(&r0), key(&r2), "search {i}: results differ by policy");
        assert_eq!(r0.total_hits, r2.total_hits);
    }
}

/// (i) Per-access overhead and contention: 16 threads searching a fully
/// cached namespace, LRU vs W-TinyLFU, and the raw cost of one score
/// update. Timing only; run with `--ignored --nocapture` (release build for
/// meaningful numbers).
#[test]
#[ignore]
fn bench_concurrency_overhead() {
    let s = shapes();
    for policy in [LRU, LFU, LRU, LFU] {
        let searcher = searcher(s._dir.path(), u64::MAX, policy);
        run(&searcher, &s.a, &s.ma, &kw(0));
        let started = Instant::now();
        std::thread::scope(|sc| {
            for t in 0..16 {
                let (searcher, s) = (&searcher, &s);
                sc.spawn(move || {
                    for i in 0..50 {
                        run(searcher, &s.a, &s.ma, &kw(i + t));
                    }
                });
            }
        });
        let el = started.elapsed();
        println!(
            "16 threads x 50 searches {policy:?}: {:.1} ms total, {:.1} us/search",
            el.as_secs_f64() * 1e3,
            el.as_secs_f64() * 1e6 / 800.0
        );
    }
    let scores = cache_policy::UsageScores::default();
    scores.set_cached(1000);
    let segs: Vec<String> = (0..776).map(|i| format!("s{i}")).collect();
    scores.observe("acme/a", 1, segs.iter().map(|s| s.as_str()));
    for threads in [1usize, 16] {
        let n = 200_000;
        let started = Instant::now();
        std::thread::scope(|sc| {
            for t in 0..threads {
                let (scores, segs) = (&scores, &segs);
                sc.spawn(move || {
                    for i in 0..n / threads {
                        scores.record("acme/a", &segs[(i * 7 + t) % segs.len()]);
                    }
                });
            }
        });
        println!(
            "score record x{n} on {threads} thread(s): {:.0} ns/access (wall/access)",
            started.elapsed().as_nanos() as f64 / n as f64
        );
    }
}

/// The kNN self-heal forgets a segment to reopen it: its usage score must
/// survive, and the reopened segment keeps counting.
#[test]
fn forgetting_a_segment_for_a_reopen_keeps_its_score() {
    let s = shapes();
    let searcher = searcher(s._dir.path(), u64::MAX, LFU);
    for i in 0..3 {
        run(&searcher, &s.a, &s.ma, &kw(i));
    }
    let scores = &searcher.segment_cache.lfu.as_ref().unwrap().scores;
    let seg = &s.ma.segments[0].segment_id;
    let before = scores.score(&s.a.0, &seg.0);
    assert!(before > 0);
    searcher.forget_segment(&s.a, seg);
    assert_eq!(
        scores.score(&s.a.0, &seg.0),
        before,
        "a reopen keeps the score"
    );
    assert_eq!(run(&searcher, &s.a, &s.ma, &kw(9)), 1, "reopened once");
    assert!(
        scores.score(&s.a.0, &seg.0) > before.min(1),
        "still counted"
    );
    // Retiring (local GC) drops it.
    assert!(!searcher.release_segment(&s.a.0, &seg.0));
    assert_eq!(scores.score(&s.a.0, &seg.0), 0);
}

/// Once every search has ended, the cache is back within its byte budget
/// and its region map is exactly its entries.
#[test]
fn settles_within_budget_with_regions_matching_entries() {
    let s = shapes();
    let searcher = searcher(s._dir.path(), s.ws / 2, LFU);
    std::thread::scope(|sc| {
        for t in 0..4 {
            let (searcher, s) = (&searcher, &s);
            sc.spawn(move || {
                for i in 0..15 {
                    let (ns, m) = if (i + t) % 2 == 0 {
                        (&s.a, &s.ma)
                    } else {
                        (&s.b, &s.mb)
                    };
                    let q = if i % 3 == 0 { knn(i) } else { kw(i) };
                    run(searcher, ns, m, &q);
                }
            });
        }
    });
    let cache = &searcher.segment_cache;
    assert!(
        cache.total_bytes.load(Ordering::Relaxed) <= cache.max_bytes,
        "within budget after the searches end"
    );
    let entries = cache.entries.lock().unwrap();
    let regions = cache.lfu.as_ref().unwrap().regions.lock().unwrap();
    assert_eq!(entries.len(), regions.len());
    assert!(entries.keys().all(|k| regions.contains_key(k)));
    assert!(
        regions.values().all(|(r, _)| *r != Region::Rejected),
        "no rejected left"
    );
    let stats = searcher.segment_cache_policy_stats();
    println!("settled: {stats:?}");
    assert_eq!((stats.rejected_in_use, stats.rejected_in_use_bytes), (0, 0));
    assert!(stats.rejected > 0);
}

/// Eviction-heavy bench at thousands of cache entries: 2 namespaces x
/// 1,500 small segments, cache at 50% of both, 4 threads alternating
/// namespaces. Reports search latency p50/p99, hit rate and the duration of
/// every cache walk (the time it holds the cache locks, `get` included).
/// Run in release: `--release -- --ignored --nocapture bench_eviction_heavy`.
#[test]
#[ignore]
fn bench_eviction_heavy() {
    let dir = tempfile::tempdir().unwrap();
    const N: usize = 1500;
    let a = NamespaceId("acme/a".into());
    let b = NamespaceId("acme/b".into());
    let ma = corpus(dir.path(), &a.0, N, 3);
    let mb = corpus(dir.path(), &b.0, N, 3);
    let ws = working_set(dir.path(), &a, &ma) + working_set(dir.path(), &b, &mb);
    for policy in [LRU, LFU] {
        let searcher = searcher(dir.path(), ws / 2, policy);
        let lat = Mutex::new(Vec::new());
        let cold = AtomicUsize::new(0);
        std::thread::scope(|sc| {
            for t in 0..4 {
                let (searcher, a, b, ma, mb, lat, cold) =
                    (&searcher, &a, &b, &ma, &mb, &lat, &cold);
                sc.spawn(move || {
                    for i in 0..12 {
                        let (ns, m) = if (i + t) % 2 == 0 { (a, ma) } else { (b, mb) };
                        let started = Instant::now();
                        let c = run(searcher, ns, m, &kw(i));
                        lat.lock()
                            .unwrap()
                            .push(started.elapsed().as_secs_f64() * 1e3);
                        if i >= 2 {
                            cold.fetch_add(c, Ordering::Relaxed);
                        }
                    }
                });
            }
        });
        let mut lat = lat.into_inner().unwrap();
        lat.sort_by(|x, y| x.partial_cmp(y).unwrap());
        let mut walks = searcher.segment_cache.walk_nanos.lock().unwrap().clone();
        walks.sort_unstable();
        let q = |v: &[u64], p: f64| v[((v.len() - 1) as f64 * p) as usize] as f64 / 1e3;
        let total_walk_ms: f64 = walks.iter().sum::<u64>() as f64 / 1e6;
        println!(
            "eviction-heavy {policy:?}: search p50 {:.1} ms p99 {:.1} ms; hit {:.1}%; \
             walks {} p50 {:.1} us p99 {:.1} us max {:.1} us total {:.0} ms",
            lat[lat.len() / 2],
            lat[((lat.len() - 1) as f64 * 0.99) as usize],
            100.0 * (1.0 - cold.load(Ordering::Relaxed) as f64 / (4 * 10 * N) as f64),
            walks.len(),
            q(&walks, 0.5),
            q(&walks, 0.99),
            q(&walks, 1.0),
            total_walk_ms
        );
    }
}
