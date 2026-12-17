//! Startup and steady state of a bounded disk cache on a writing node
//! (#854).
//!
//! An ingest node turned on `KOSHA_CACHE_MAX_BYTES` over a cache already
//! larger than the bound. Building the cache then evicted synchronously,
//! before the node knew which local segments were durable in S3, and an
//! ingest node's own segments were never registered with the cache at all,
//! so nothing bounded its disk. These tests build the server state over an
//! over-budget data dir and run a writer against the fake bucket of
//! `doc_store_fallback_tests`.

use super::doc_store_fallback_tests::{temp_dir, FakeS3};
use super::*;
use kosha_core::{Document, DocumentId, Field};
use std::fs;

/// Wait up to `limit` for `done`, polling.
fn wait_for(limit: Duration, mut done: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < limit {
        if done() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    done()
}

fn segment_file(dir: &Path, ns: &str, segment: usize) -> PathBuf {
    dir.join(ns)
        .join(format!("seg-{segment:02}"))
        .join("doc_store.bin")
}

/// An ingest node starting over a data dir of twelve 1,000-byte segment
/// files with a 5,000-byte bound finishes startup without evicting
/// anything, then a background evictor brings the cache under the bound,
/// least recently used first, without touching the segments that are not
/// durable in S3.
#[test]
fn startup_over_an_over_budget_cache_returns_then_evicts_durable_files_in_the_background() {
    const NS: &str = "cache-startup";
    const SEGMENTS: usize = 12;
    const NOT_DURABLE: [usize; 3] = [0, 10, 11];
    let dir = temp_dir("cache-startup");
    for i in 0..SEGMENTS {
        let file = segment_file(&dir, NS, i);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(&file, vec![7u8; 1000]).unwrap();
        fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000 + i as u64))
            .unwrap();
    }

    let (tx, rx) = std::sync::mpsc::channel();
    let build_dir = dir.clone();
    std::thread::spawn(move || {
        let state = AppState::with_options(
            build_dir,
            StateOptions {
                role: Some(role::Role::Ingest),
                cache_max_bytes: Some(5_000),
                ..Default::default()
            },
        );
        let _ = tx.send(state);
    });
    let state = Arc::new(
        rx.recv_timeout(Duration::from_secs(60))
            .expect("startup over an over-budget cache did not finish"),
    );
    assert_eq!(state.cache.total_size(), 12_000, "every file indexed");
    assert_eq!(state.cache.over_budget_bytes(), 7_000);
    for i in 0..SEGMENTS {
        assert!(
            segment_file(&dir, NS, i).exists(),
            "startup evicted seg-{i:02}"
        );
    }

    // What the boot reconciliation found durable in S3: everything but
    // the oldest segment and the two newest (an unpublished flush).
    {
        let mut synced = state.synced_segments.lock().unwrap();
        for i in (0..SEGMENTS).filter(|i| !NOT_DURABLE.contains(i)) {
            synced.insert((
                NamespaceId(NS.into()),
                kosha_core::SegmentId(format!("seg-{i:02}")),
            ));
        }
    }
    state.spawn_cache_evictor();
    assert!(
        wait_for(Duration::from_secs(30), || state.cache.total_size()
            <= 5_000),
        "background eviction left {} bytes",
        state.cache.total_size()
    );
    for i in NOT_DURABLE {
        assert!(
            segment_file(&dir, NS, i).exists(),
            "seg-{i:02} is not durable in S3 and must never be evicted"
        );
    }
    // Least recently used durable files went first: seg-01..seg-07 (seven
    // files) bring 12,000 bytes down to 5,000; seg-08 and seg-09 stay.
    for i in 1..=7 {
        assert!(
            !segment_file(&dir, NS, i).exists(),
            "seg-{i:02} should have been evicted"
        );
    }
    for i in 8..=9 {
        assert!(segment_file(&dir, NS, i).exists(), "seg-{i:02} evicted");
    }
}

/// A writer's own segments count toward the bound once they are durable
/// in S3, and are evicted like fetched files; a segment it has flushed but
/// not uploaded is never touched; evicted data still answers searches.
#[test]
fn a_writers_published_segments_are_bounded_and_its_unpublished_ones_kept() {
    const NS: &str = "cache-writer";
    const CAP: u64 = 60_000;
    let s3 = FakeS3::start(temp_dir("cache-writer-bucket"));
    let state = Arc::new(s3.attach(AppState::with_options(
        temp_dir("cache-writer"),
        StateOptions {
            role: Some(role::Role::Standalone),
            cache_max_bytes: Some(CAP),
            ..Default::default()
        },
    )));
    let ns = NamespaceId(NS.into());
    drop(state.ensure_writable(&ns).unwrap());
    // Text that does not compress away: each segment's doc store is tens
    // of KB, so six of them are well over the cap.
    let filler = |seed: usize| -> String {
        (0..400)
            .map(|j| format!("w{:x}", (seed * 7919 + j * 104_729) % 1_000_003))
            .collect::<Vec<_>>()
            .join(" ")
    };
    let flush = |round: usize| {
        let docs = (0..10)
            .map(|i| Document {
                id: DocumentId(format!("r{round}-d{i}")),
                fields: vec![Field::text(
                    "text",
                    format!("round{round} {}", filler(round * 100 + i)),
                )],
            })
            .collect();
        state.indexer.index_documents(ns.clone(), docs).unwrap();
        state.indexer.flush_namespace(&ns).unwrap();
    };
    for round in 0..6 {
        flush(round);
    }
    assert_eq!(
        state.cache.total_size(),
        0,
        "a writer's flushed segment is untracked until it is durable"
    );
    state.publish_namespace(&ns).unwrap();
    let published = state.indexer.manifest_cloned(&ns).unwrap();
    let published_bytes: u64 = published
        .segments
        .iter()
        .map(|e| {
            let mut files = Vec::new();
            collect_test_files(
                &published.segment_dir(&state.data_dir, &ns, &e.segment_id),
                &mut files,
            );
            files.iter().map(|(_, len)| len).sum::<u64>()
        })
        .sum();
    assert!(
        published_bytes > CAP,
        "test setup: {published_bytes} published bytes must exceed the {CAP}-byte cap"
    );
    assert_eq!(
        state.cache.total_size(),
        published_bytes,
        "published segments are tracked once durable"
    );

    // One more flush, not published: its files are the only copy.
    flush(6);
    let unpublished = state
        .indexer
        .manifest_cloned(&ns)
        .unwrap()
        .segments
        .into_iter()
        .find(|e| {
            !published
                .segments
                .iter()
                .any(|p| p.segment_id == e.segment_id)
        })
        .expect("the unpublished segment");
    let unpublished_dir = published.segment_dir(&state.data_dir, &ns, &unpublished.segment_id);
    let mut unpublished_files = Vec::new();
    collect_test_files(&unpublished_dir, &mut unpublished_files);
    assert!(!unpublished_files.is_empty());

    state.spawn_cache_evictor();
    assert!(
        wait_for(Duration::from_secs(30), || state.cache.total_size() <= CAP),
        "background eviction left {} bytes over a {CAP}-byte cap",
        state.cache.total_size()
    );
    for (file, len) in &unpublished_files {
        assert_eq!(
            fs::metadata(file).map(|m| m.len()).ok(),
            Some(*len),
            "{} is not durable in S3 and must never be evicted",
            file.display()
        );
    }
    assert!(
        state.cache.eviction_generation() > 0,
        "something published was evicted"
    );

    // Every document is still found: evicted files come back from S3.
    let body = serde_json::json!({
        "namespace": NS,
        "query_text": "round0",
        "max_results": 20,
        "no_cache": true,
    });
    let response = handle_search_post(body.to_string().as_bytes(), &state);
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(head.contains(" 200 "), "{head}\n{body}");
    let hits: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(hits["total_hits"], 10, "{head}");
}

fn collect_test_files(dir: &Path, out: &mut Vec<(PathBuf, u64)>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            collect_test_files(&entry.path(), out);
        } else {
            out.push((entry.path(), meta.len()));
        }
    }
}

/// The eviction filter's key parsing: a key is durable when some
/// `{namespace}/{segment}` prefix of it is synced, whatever the depth of
/// the namespace; root files and unsynced segments are not.
#[test]
fn segment_of_key_is_synced_matches_any_namespace_depth() {
    let mut synced = SyncedSegments::new();
    assert!(!segment_of_key_is_synced(&synced, "ns/seg/doc_store.bin"));
    synced.insert((
        NamespaceId("ns".into()),
        kosha_core::SegmentId("seg".into()),
    ));
    synced.insert((
        NamespaceId("tenant/ns".into()),
        kosha_core::SegmentId("s2".into()),
    ));
    assert!(segment_of_key_is_synced(&synced, "ns/seg/doc_store.bin"));
    assert!(segment_of_key_is_synced(&synced, "/ns/seg/doc_store.bin"));
    assert!(segment_of_key_is_synced(
        &synced,
        "ns/seg/doc_store.bin.spans/0-4096"
    ));
    assert!(segment_of_key_is_synced(
        &synced,
        "tenant/ns/s2/inverted.idx"
    ));
    assert!(!segment_of_key_is_synced(&synced, "ns/other/doc_store.bin"));
    assert!(!segment_of_key_is_synced(&synced, "ns/seg"));
    assert!(!segment_of_key_is_synced(&synced, "warm_set.json"));
    assert!(!segment_of_key_is_synced(&synced, "tenant/s2/inverted.idx"));
}

/// OS2 fixture: a standalone node over a fake bucket holding namespace
/// `ns` in two published segments of 40 documents each (ids
/// `r{segment}-doc-{i:03}`, also a keyword field `id`, all matching
/// "shared"). The bucket must outlive
/// the state.
fn two_segment_node(ns: &str) -> (FakeS3, Arc<AppState>, Vec<PathBuf>) {
    let s3 = FakeS3::start(temp_dir(&format!("{ns}-bucket")));
    let state = Arc::new(s3.attach(AppState::with_options(
        temp_dir(ns),
        StateOptions {
            role: Some(role::Role::Standalone),
            ..Default::default()
        },
    )));
    let id = NamespaceId(ns.into());
    drop(state.ensure_writable(&id).unwrap());
    for round in 0..2 {
        let docs = (0..40)
            .map(|i| {
                let id = format!("r{round}-doc-{i:03}");
                Document {
                    id: DocumentId(id.clone()),
                    fields: vec![
                        Field::text(
                            "text",
                            format!("shared round{round} body {i} {}", "word ".repeat(i % 9)),
                        ),
                        Field::keyword("id", id),
                    ],
                }
            })
            .collect();
        state.indexer.index_documents(id.clone(), docs).unwrap();
        state.indexer.flush_namespace(&id).unwrap();
    }
    state.publish_namespace(&id).unwrap();
    let manifest = state.indexer.manifest_cloned(&id).unwrap();
    let seg_dirs: Vec<PathBuf> = manifest
        .segments
        .iter()
        .map(|e| manifest.segment_dir(&state.data_dir, &id, &e.segment_id))
        .collect();
    assert_eq!(seg_dirs.len(), 2, "test setup: two segments");
    (s3, state, seg_dirs)
}

/// The hits of a hydrating search for "shared" (with `_source`), after
/// asserting a 200. Timing fields differ per call; the documents must not.
fn shared_hits(state: &AppState, ns: &str) -> serde_json::Value {
    let body = serde_json::json!({
        "namespace": ns,
        "query_text": "shared",
        "max_results": 100,
        "no_cache": true,
    });
    let response = handle_search_post(body.to_string().as_bytes(), state);
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(head.contains(" 200 "), "{head}\n{body}");
    let mut hits: serde_json::Value = serde_json::from_str(body).unwrap();
    hits["results"].take()
}

/// Evict `seg_dir`'s `doc_store.offsets` through the disk cache, as LRU
/// eviction does, and return its path.
fn evict_offsets_sidecar(state: &AppState, seg_dir: &Path) -> PathBuf {
    let offsets = seg_dir.join("doc_store.offsets");
    let key = offsets
        .strip_prefix(state.cache.root())
        .unwrap()
        .to_string_lossy()
        .into_owned();
    state.cache.evict(&key).unwrap();
    assert!(!offsets.exists());
    // With KOSHA_DOC_IDS_MMAP=1 (G1) the reader maps the sidecar: it keeps
    // reading the unlinked inode and wants nothing fetched.
    assert_eq!(
        kosha_segment::doc_index_sidecar_wanted(seg_dir),
        !kosha_segment::doc_ids_mmap_enabled(),
        "a cached reader lost its sidecar (unless it maps it)"
    );
    offsets
}

/// Bytes of every `doc_store.offsets` under the namespace dir against the
/// segments' own: one copy of each on disk, none duplicated.
fn assert_one_sidecar_copy_each(state: &AppState, ns: &str, seg_dirs: &[PathBuf]) {
    let mut on_disk = Vec::new();
    collect_test_files(&state.data_dir.join(ns), &mut on_disk);
    let sidecar_bytes: u64 = on_disk
        .iter()
        .filter(|(p, _)| p.file_name().is_some_and(|n| n == "doc_store.offsets"))
        .map(|(_, len)| len)
        .sum();
    let expected: u64 = seg_dirs
        .iter()
        .map(|d| fs::metadata(d.join("doc_store.offsets")).unwrap().len())
        .sum();
    assert_eq!(sidecar_bytes, expected, "one copy of each sidecar on disk");
}

/// OS2: an open reader reads record spans from `doc_store.offsets` on
/// demand. When the disk cache evicts that file while the reader is cached,
/// the reader closes its handle (the disk is freed), and the next hydrating
/// search fetches the sidecar again before planning spans. Later searches
/// all answer 200 with the same documents, and the cache's tracked size and
/// the bytes on disk agree again (no unlinked copy held beside the new one).
#[test]
fn evicting_a_cached_readers_offsets_sidecar_is_refetched_by_the_next_search() {
    const NS: &str = "os2-evict-offsets";
    let (_s3, state, seg_dirs) = two_segment_node(NS);
    let before = shared_hits(&state, NS);
    assert_eq!(before.as_array().unwrap().len(), 80);
    let tracked_before = state.cache.total_size();

    let offsets = evict_offsets_sidecar(&state, &seg_dirs[0]);
    for pass in 0..3 {
        assert_eq!(
            shared_hits(&state, NS),
            before,
            "pass {pass}: same documents after eviction"
        );
    }
    assert!(!kosha_segment::doc_index_sidecar_wanted(&seg_dirs[0]));
    if kosha_segment::doc_ids_mmap_enabled() {
        // G1 trade-off: the mapped reader serves from the unlinked inode,
        // so no search fetches the file again; its blocks stay allocated
        // (outside the cache's tracked size) until the reader drops.
        assert!(!offsets.exists(), "nothing fetched a second copy");
        return;
    }
    assert!(offsets.is_file(), "the search fetched the sidecar again");
    assert_eq!(state.cache.total_size(), tracked_before);
    assert_one_sidecar_copy_each(&state, NS, &seg_dirs);
}

/// OS2, the write side: a delete by filter reads the matching records'
/// spans (byte stats) through the cached readers. After the sidecar of a
/// cached segment is evicted, the write hydration
/// (`ensure_segments_local`) counts that segment as incomplete and fetches
/// the sidecar, so the delete succeeds instead of failing until a search
/// happens to fetch it, and later searches see exactly the delete.
#[test]
fn evicting_a_cached_readers_offsets_sidecar_is_refetched_by_the_next_write() {
    const NS: &str = "os2-evict-offsets-write";
    let (_s3, state, seg_dirs) = two_segment_node(NS);
    // Cache the segments' readers, writer side included.
    let first = serde_json::json!({
        "namespace": NS,
        "filter": {"term": {"id": "r0-doc-001"}},
    });
    let reply = handle_delete(first.to_string().as_bytes(), &state);
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    state.publish_namespace(&NamespaceId(NS.into())).unwrap();
    let before = shared_hits(&state, NS);
    assert_eq!(before.as_array().unwrap().len(), 79);

    let offsets = evict_offsets_sidecar(&state, &seg_dirs[0]);
    let second = serde_json::json!({
        "namespace": NS,
        "filter": {"term": {"id": "r0-doc-002"}},
    });
    let reply = handle_delete(second.to_string().as_bytes(), &state);
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
    // A mapped reader (KOSHA_DOC_IDS_MMAP=1) wants nothing fetched: the
    // write reads spans from the unlinked inode it maps.
    assert_eq!(
        offsets.is_file(),
        !kosha_segment::doc_ids_mmap_enabled(),
        "the write fetched the sidecar again (only an unmapped reader needs it)"
    );
    assert!(!kosha_segment::doc_index_sidecar_wanted(&seg_dirs[0]));
    state.publish_namespace(&NamespaceId(NS.into())).unwrap();

    // Scores may move with the corpus statistics; the documents may not.
    let ids = |hits: &serde_json::Value| -> Vec<String> {
        let mut ids: Vec<String> = hits
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["doc_id"].as_str().unwrap().to_string())
            .collect();
        ids.sort();
        ids
    };
    let mut expected = ids(&before);
    expected.retain(|id| id != "r0-doc-002");
    assert_eq!(expected.len(), 78, "the delete matched one live document");
    assert_eq!(ids(&shared_hits(&state, NS)), expected);
    if !kosha_segment::doc_ids_mmap_enabled() {
        assert_one_sidecar_copy_each(&state, NS, &seg_dirs);
    }
}
