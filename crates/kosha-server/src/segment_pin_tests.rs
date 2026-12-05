//! A search pins only what it reads in the disk cache.
//!
//! All Decover matters share one namespace and a matter is a filter, so a
//! search that pinned every segment of its namespace (#414) stopped every
//! eviction there while it ran: under steady traffic the cache grew past
//! `KOSHA_CACHE_MAX_BYTES` without bound. These tests run real cold
//! searches against a fake bucket (see `doc_store_fallback_tests`) on a
//! query node whose cache cap is smaller than the namespace.

use super::doc_store_fallback_tests::{cold_node, temp_dir, FakeS3};
use super::*;
use kosha_core::{Document, DocumentId, Field};
use std::fs;

const NS: &str = "segment-pins";
/// One segment per matter; each matter's documents hold a word no other
/// matter's do, so a search for it in its matter prunes the other segments
/// by filter bloom and by term bloom (no namespace-`df` reads either).
const MATTERS: [(&str, &str); 4] = [
    ("m0", "alpha"),
    ("m1", "beta"),
    ("m2", "gamma"),
    ("m3", "delta"),
];
const DOCS_PER_MATTER: usize = 40;

/// The namespace, uploaded to a fresh fake bucket, and its manifest.
fn uploaded_matters() -> (FakeS3, kosha_core::Manifest) {
    let writer_dir = temp_dir("pins-writer");
    let state = AppState::new(writer_dir.clone());
    let ns = NamespaceId(NS.into());
    for (matter, word) in MATTERS {
        let docs = (0..DOCS_PER_MATTER)
            .map(|i| Document {
                id: DocumentId(format!("{word}-{i}")),
                fields: vec![
                    Field::text(
                        "text",
                        format!("{word} document number {i} of the {matter} matter"),
                    ),
                    Field::keyword("matter_id", matter),
                ],
            })
            .collect();
        state.indexer.index_documents(ns.clone(), docs).unwrap();
        state.indexer.flush_namespace(&ns).unwrap();
    }
    let manifest = state.indexer.manifest_cloned(&ns).unwrap();
    assert_eq!(
        manifest.segments.len(),
        MATTERS.len(),
        "one segment per matter"
    );
    let bucket_root = temp_dir("pins-bucket");
    for entry in &manifest.segments {
        let src = writer_dir.join(NS).join(&entry.segment_id.0);
        let dst = bucket_root.join(NS).join(&entry.segment_id.0);
        fs::create_dir_all(&dst).unwrap();
        for file in fs::read_dir(&src).unwrap().flatten() {
            if file.path().is_file() {
                fs::copy(file.path(), dst.join(file.file_name())).unwrap();
            }
        }
    }
    (FakeS3::start(bucket_root), manifest)
}

/// A cold query node over the uploaded namespace, its disk cache capped at
/// `cap` bytes (`None`: unbounded).
fn node(s3: &FakeS3, manifest: &kosha_core::Manifest, cap: Option<u64>) -> AppState {
    let mut state = cold_node(s3, NS, manifest.clone());
    state.cache = Cache::with_max_bytes(state.data_dir.clone(), cap);
    state
}

/// Search `word`, filtered to `matter` when given; the status and hit ids.
fn search(state: &AppState, word: &str, matter: Option<&str>) -> (u16, Vec<String>) {
    let mut body = serde_json::json!({"query_text": word});
    if let Some(matter) = matter {
        body["filter"] = serde_json::json!({"term": {"matter_id": matter}});
    }
    post(state, body)
}

/// POST `body` (plus the namespace, a page size and `no_cache`) as a
/// search; the status and sorted hit ids. Every pin the search took is
/// released by the time it returns.
fn post(state: &AppState, mut body: serde_json::Value) -> (u16, Vec<String>) {
    body["namespace"] = NS.into();
    body["max_results"] = 500.into();
    body["no_cache"] = true.into();
    let response = handle_search_post(body.to_string().as_bytes(), state);
    let manifest = state
        .indexer
        .manifest_cloned(&NamespaceId(NS.into()))
        .unwrap();
    for entry in &manifest.segments {
        let dir = format!("{NS}/{}", entry.segment_id.0);
        for key in [dir.clone(), format!("{dir}/footer.json")] {
            assert!(!state.cache.is_pinned(&key), "{key} still pinned");
        }
    }
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status: u16 = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap();
    let body: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
    let mut ids: Vec<String> = body["results"]
        .as_array()
        .unwrap_or(&Vec::new())
        .iter()
        .filter_map(|h| h["doc_id"].as_str().map(str::to_string))
        .collect();
    ids.sort();
    (status, ids)
}

fn expected(word: &str) -> Vec<String> {
    let mut ids: Vec<String> = (0..DOCS_PER_MATTER)
        .map(|i| format!("{word}-{i}"))
        .collect();
    ids.sort();
    ids
}

/// Bytes cached under segment `i`'s directory.
fn segment_bytes(state: &AppState, manifest: &kosha_core::Manifest, i: usize) -> u64 {
    fn walk(dir: &Path) -> u64 {
        fs::read_dir(dir).map_or(0, |entries| {
            entries
                .flatten()
                .map(|e| {
                    let path = e.path();
                    if path.is_dir() {
                        walk(&path)
                    } else {
                        e.metadata().map_or(0, |m| m.len())
                    }
                })
                .sum()
        })
    }
    walk(
        &state
            .data_dir
            .join(NS)
            .join(&manifest.segments[i].segment_id.0),
    )
}

/// What one filtered search of each matter adds to an unbounded cold cache,
/// in `MATTERS` order (searching m1, m2, m3, then m0).
fn bytes_per_matter(s3: &FakeS3, manifest: &kosha_core::Manifest) -> Vec<u64> {
    let state = node(s3, manifest, None);
    let mut added = vec![0u64; MATTERS.len()];
    for i in [1, 2, 3, 0] {
        let (matter, word) = MATTERS[i];
        let before = state.cache.total_size();
        let (status, ids) = search(&state, word, Some(matter));
        assert_eq!(status, 200);
        assert_eq!(ids, expected(word));
        added[i] = state.cache.total_size() - before;
        assert!(added[i] > 0, "a cold search fetches its segment");
    }
    added
}

/// While a search that prunes to one segment is in flight, the other
/// segments' files stay evictable: an eviction pass that runs meanwhile
/// (the background evictor, which every write over the cap wakes) takes
/// them. With every segment of the namespace pinned for the request
/// (#414), nothing could be evicted until the search ended, and under
/// steady traffic the cache grew past its cap without bound.
#[test]
fn a_pruned_search_leaves_other_segments_evictable() {
    let (s3, manifest) = uploaded_matters();
    let added = bytes_per_matter(&s3, &manifest);
    // Half of what matters 1-3 hold: over the cap before matter 0 is
    // searched (writes never evict on their own thread).
    let cap = (added[1] + added[2] + added[3]) / 2;
    let state = node(&s3, &manifest, Some(cap));
    for i in [1, 2, 3] {
        let (matter, word) = MATTERS[i];
        assert_eq!(search(&state, word, Some(matter)), (200, expected(word)));
    }
    let others_before: u64 = (1..4).map(|i| segment_bytes(&state, &manifest, i)).sum();
    assert!(state.cache.total_size() > cap, "test setup: over the cap");

    // A slow bucket keeps the matter-0 search in flight while a pass runs.
    *s3.latency.lock().unwrap() = Duration::from_millis(150);
    let searched = format!("{NS}/{}", manifest.segments[0].segment_id.0);
    let (matter, word) = MATTERS[0];
    let (answer, others_during) = std::thread::scope(|scope| {
        let running = scope.spawn(|| search(&state, word, Some(matter)));
        let started = Instant::now();
        while !(state.cache.is_pinned(&searched)
            || state.cache.is_pinned(&format!("{searched}/footer.json")))
        {
            assert!(!running.is_finished(), "the search ended before it pinned");
            assert!(started.elapsed() < Duration::from_secs(30));
            std::thread::sleep(Duration::from_millis(1));
        }
        let pass = state.cache.evict_over_budget(u64::MAX);
        let during: u64 = (1..4).map(|i| segment_bytes(&state, &manifest, i)).sum();
        assert!(
            !running.is_finished(),
            "test setup: the pass must run while the search is in flight ({pass:?})"
        );
        (running.join().unwrap(), during)
    });
    *s3.latency.lock().unwrap() = Duration::ZERO;
    assert_eq!(answer, (200, expected(word)));
    assert!(
        others_during < others_before,
        "files of the pruned segments were evicted while the search ran \
         ({others_before} -> {others_during} bytes)"
    );
    state.cache.evict_over_budget(u64::MAX);
    assert!(
        state.cache.total_size() <= cap,
        "size {} cap {cap}",
        state.cache.total_size()
    );
}

/// A filtered search on a cold node whose cap is smaller than the namespace
/// still answers every matter in full, and so does an unfiltered search:
/// whatever a search reads stays pinned while it runs, so its own fetches
/// cannot evict a file it has checked (the #414 failure: "segment hydration
/// failed" although the segment was in S3).
#[test]
fn searches_succeed_when_the_cache_is_smaller_than_the_namespace() {
    let (s3, manifest) = uploaded_matters();
    let added = bytes_per_matter(&s3, &manifest);
    let namespace: u64 = added.iter().sum();
    let cap = *added.iter().max().unwrap() + 1;
    assert!(cap < namespace);
    let state = node(&s3, &manifest, Some(cap));
    for round in 0..2 {
        for (matter, word) in MATTERS {
            assert_eq!(
                search(&state, word, Some(matter)),
                (200, expected(word)),
                "round {round}, matter {matter}"
            );
        }
    }
    // Reads every segment: held over the cap while it runs, then evictable.
    let (status, ids) = search(&state, "document", None);
    assert_eq!(status, 200);
    assert_eq!(ids.len(), MATTERS.len() * DOCS_PER_MATTER);
    let (matter, word) = MATTERS[2];
    assert_eq!(search(&state, word, Some(matter)), (200, expected(word)));
}

/// The warm path (a cached hydration verdict) fetches postings only for the
/// segments the search reads. A fuzzy query reads whole posting shards and
/// is pruned by term bloom: in its matter's segment only, here. Fetching
/// the shards of the segments it skips cost GETs and disk for nothing, and,
/// unpinned, they could be evicted before the presence check and fail the
/// search with "segment hydration failed" for a segment it never reads.
#[test]
fn the_warm_path_fetches_no_postings_of_skipped_segments() {
    let (s3, manifest) = uploaded_matters();
    let state = node(&s3, &manifest, None);
    // Unfiltered and without terms (nothing to prune on): hydrates every
    // segment's scoring set and caches the verdict that sends later
    // searches down the warm path.
    let (status, _) = post(&state, serde_json::json!({"query_text": ""}));
    assert_eq!(status, 200);
    assert!(
        !state.completed_hydrations.lock().unwrap().is_empty(),
        "the verdict is cached"
    );
    let fetched_before = s3.gets.lock().unwrap().len();

    let (_, word) = MATTERS[0];
    let fuzzy = serde_json::json!({
        "query_text": "",
        "fuzzy": {"value": "alpah", "fuzziness": 1},
    });
    assert_eq!(post(&state, fuzzy), (200, expected(word)));

    let skipped: Vec<String> = manifest.segments[1..]
        .iter()
        .map(|entry| format!("{NS}/{}/", entry.segment_id.0))
        .collect();
    let fetched: Vec<String> = s3.gets.lock().unwrap()[fetched_before..]
        .iter()
        .filter(|key| skipped.iter().any(|prefix| key.starts_with(prefix)))
        .cloned()
        .collect();
    assert!(
        fetched.is_empty(),
        "fetched for segments the search skips: {fetched:?}"
    );
}

/// A request that crosses its hydration ceiling while fetching the
/// stats-only segments' postings on the warm path is shed (429), as on the
/// cold path, not answered 200 with per-segment statistics.
#[test]
fn a_shed_during_warm_stats_postings_is_a_429() {
    let (s3, manifest) = uploaded_matters();
    let mut state = node(&s3, &manifest, None);
    // Caches the verdict that sends the searches below down the warm path.
    assert_eq!(post(&state, serde_json::json!({"query_text": ""})).0, 200);
    // "alpha document": only matter 0's segment scores (AND term pruning);
    // the others hold "document", so namespace statistics read them for
    // its `df`, and per-segment statistics do not.
    let query = |stats: &str| serde_json::json!({"query_text": "alpha document", "bm25_params": {"stats": stats}});
    assert_eq!(post(&state, query("segment")), (200, expected("alpha")));
    // Everything the scored segment needs is local now: a request may
    // fetch nothing more, so only the stats-only postings can shed it.
    state.hydrate_request_max_bytes = 0;
    assert_eq!(post(&state, query("segment")), (200, expected("alpha")));
    assert_eq!(post(&state, query("namespace")).0, 429);
}
