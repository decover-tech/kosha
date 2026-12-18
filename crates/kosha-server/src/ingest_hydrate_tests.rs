//! Writes that read flushed segments on an ingest node whose disk cache is
//! smaller than what they read.
//!
//! A delete by filter, a replace (and its size estimate) and a conditional
//! field lookup read existing segments. The ingest made every segment they
//! might read local in one pinned batch first, then checked that each was
//! complete. The batch pinned only the files it fetched: the files of the
//! namespace already local stayed evictable, so fetching the missing part
//! pushed the cache over its bound and the evictor took other segments of
//! the same namespace, and the write failed with 503 `hydration_failed`,
//! on every retry. A namespace larger than the cache could never be local
//! in full at all. Now the writer holds each segment local (pinned) only
//! while it reads it, so the cache bounds the write.
//!
//! These run an ingest node against the fake bucket from
//! `doc_store_fallback_tests`, with the background evictor running.

use super::doc_store_fallback_tests::{cold_node, temp_dir, FakeS3};
use super::*;
use kosha_core::{Document, DocumentId, Field};
use std::fs;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const NS: &str = "ingest-beyond-cache";
const SEGMENTS: usize = 8;
const PER_SEGMENT: u32 = 60;
/// How long the fake bucket takes to serve one file of the segment the
/// write fetches: keeps the fetch in flight while the evictor runs.
const SLOW_FILE: Duration = Duration::from_millis(400);

fn ns() -> NamespaceId {
    NamespaceId(NS.into())
}

fn docs(segment: usize) -> Vec<Document> {
    (0..PER_SEGMENT)
        .map(|i| Document {
            id: DocumentId(format!("s{segment}-{i}")),
            fields: vec![
                Field::text(
                    "text",
                    format!(
                        "segment {segment} document {i} with enough body text to give the \
                         doc store some weight in the disk cache"
                    ),
                ),
                Field::keyword("parity", if i % 2 == 0 { "even" } else { "odd" }),
                Field::keyword("tag", "old"),
            ],
        })
        .collect()
}

fn dir_bytes(dir: &Path) -> u64 {
    fs::read_dir(dir).map_or(0, |entries| {
        entries
            .flatten()
            .map(|e| {
                if e.path().is_dir() {
                    dir_bytes(&e.path())
                } else {
                    e.metadata().map_or(0, |m| m.len())
                }
            })
            .sum()
    })
}

/// `SEGMENTS` segments uploaded to a fresh fake bucket, the committed
/// manifest (its `size_bytes` set, as a publication records them), each
/// segment's bytes, and the bytes of all their id files.
fn uploaded() -> (FakeS3, kosha_core::Manifest, Vec<u64>, u64) {
    let writer_dir = temp_dir("beyond-writer");
    let writer = kosha_write::Indexer::new(writer_dir.clone());
    for s in 0..SEGMENTS {
        writer.index_documents(ns(), docs(s)).unwrap();
        writer.flush_namespace(&ns()).unwrap();
    }
    let (_, mut manifest) = writer.publication_snapshot(&ns()).unwrap();
    let (_, prepared) = writer.prepare_publication(&ns()).unwrap().unwrap();
    writer.acknowledge_manifest(&ns(), &prepared).unwrap();
    assert_eq!(manifest.segments.len(), SEGMENTS);
    let bucket = temp_dir("beyond-bucket");
    let mut sizes = Vec::new();
    let mut id_files = 0;
    for entry in &mut manifest.segments {
        let src = writer_dir.join(NS).join(&entry.segment_id.0);
        let dst = bucket.join(NS).join(&entry.segment_id.0);
        fs::create_dir_all(&dst).unwrap();
        for file in fs::read_dir(&src).unwrap().flatten() {
            if file.path().is_file() {
                fs::copy(file.path(), dst.join(file.file_name())).unwrap();
            }
        }
        let bytes = dir_bytes(&dst);
        id_files += kosha_segment::DOC_ID_FILES
            .iter()
            .chain(&[segment_commit::COMMIT_FILE])
            .map(|f| fs::metadata(dst.join(f)).map_or(0, |m| m.len()))
            .sum::<u64>();
        entry.size_bytes = Some(bytes);
        sizes.push(bytes);
    }
    (FakeS3::start(bucket), manifest, sizes, id_files)
}

/// A cold ingest node over the uploaded namespace, its disk cache capped at
/// `cap` bytes (`None`: unbounded), its segments known as published.
fn ingest(s3: &FakeS3, manifest: &kosha_core::Manifest, cap: Option<u64>) -> Arc<AppState> {
    let mut state = cold_node(s3, NS, manifest.clone());
    state.cache = Cache::with_max_bytes(state.data_dir.clone(), cap);
    let state = Arc::new(state);
    state.install_doc_id_fetcher();
    state
        .controller
        .lock()
        .unwrap()
        .compare_and_swap_manifest(&ns(), 0, manifest.clone())
        .unwrap();
    let mut synced = state.synced_segments.lock().unwrap();
    for entry in &manifest.segments {
        synced.insert(synced_key(manifest, &ns(), &entry.segment_id));
    }
    drop(synced);
    state
}

fn seg_dir(state: &AppState, manifest: &kosha_core::Manifest, i: usize) -> PathBuf {
    manifest.segment_dir(&state.data_dir, &ns(), &manifest.segments[i].segment_id)
}

/// Run `op` with the server's background evictor running, sampling the
/// disk cache's size meanwhile; `op`'s result and the largest size seen.
fn with_evictor<R>(state: &AppState, op: impl FnOnce() -> R) -> (R, u64) {
    let done = AtomicBool::new(false);
    let peak = AtomicU64::new(state.cache.total_size());
    let result = std::thread::scope(|scope| {
        let (done, peak) = (&done, &peak);
        scope.spawn(move || {
            let stop = || done.load(Ordering::SeqCst);
            state.run_cache_evictor(Some(&stop))
        });
        scope.spawn(move || {
            while !done.load(Ordering::SeqCst) {
                peak.fetch_max(state.cache.total_size(), Ordering::SeqCst);
                std::thread::sleep(Duration::from_micros(200));
            }
        });
        let result = op();
        done.store(true, Ordering::SeqCst);
        // The evictor waits on the pressure signal; wake it to see `done`.
        state.cache.evict_over_budget(1);
        result
    });
    peak.fetch_max(state.cache.total_size(), Ordering::SeqCst);
    (result, peak.load(Ordering::SeqCst))
}

fn status_and_body(response: &str) -> (u16, serde_json::Value) {
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap();
    (status, serde_json::from_str(body).unwrap_or_default())
}

fn delete_even(state: &AppState) -> (u16, serde_json::Value) {
    let body = serde_json::json!({"namespace": NS, "filter": {"term": {"parity": "even"}}});
    status_and_body(&handle_delete(body.to_string().as_bytes(), state))
}

/// Odd (never deleted by [`delete_even`]) documents each replace touches
/// in every segment, interleaved across segments in the request.
const REPLACED: [u32; 3] = [1, 3, 5];

/// Replace `REPLACED` documents of every segment, adding a field to them.
fn replace_one_per_segment(state: &AppState) -> (u16, serde_json::Value) {
    let documents: Vec<serde_json::Value> = REPLACED
        .iter()
        .flat_map(|i| (0..SEGMENTS).map(move |s| (s, *i)))
        .map(|(s, i)| {
            serde_json::json!({
                "id": format!("s{s}-{i}"),
                "fields": [{"name": "tag", "field_type": "Keyword", "value": "new"}],
            })
        })
        .collect();
    let body = serde_json::json!({"namespace": NS, "documents": documents});
    status_and_body(&handle_replace(body.to_string().as_bytes(), state))
}

/// Every segment's tombstoned doc seqs, by the segment's position in
/// `manifest` (the reference node runs on its own bucket, whose segment ids
/// differ: a bucket shared with it would hold its deletion vectors).
fn tombstones(state: &AppState, manifest: &kosha_core::Manifest) -> Vec<(usize, Vec<u32>)> {
    let position = |seg: &kosha_core::SegmentId| {
        manifest
            .segments
            .iter()
            .position(|e| &e.segment_id == seg)
            .unwrap_or(usize::MAX)
    };
    let mut out: Vec<(usize, Vec<u32>)> = state
        .indexer
        .get_tombstones(&ns())
        .unwrap_or_default()
        .into_iter()
        .map(|(seg, seqs)| {
            let mut seqs: Vec<u32> = seqs.into_iter().collect();
            seqs.sort_unstable();
            (position(&seg), seqs)
        })
        .collect();
    out.sort();
    out
}

/// The production failure: a namespace that fits the ingest's disk cache,
/// most of it local, the cache full of another namespace's files. A delete
/// by filter fetches the one segment that was evicted; the fetch pins only
/// the files it fetches, so the evictor makes room by taking other
/// segments of the same namespace, already local and unpinned, and the
/// delete failed 503 `hydration_failed` — on every retry, since each retry
/// evicts another. The delete now succeeds and tombstones exactly what an
/// unbounded node does.
#[test]
fn a_delete_whose_fetch_evicts_its_own_segments_still_succeeds() {
    let (s3, manifest, sizes, _) = uploaded();
    let total: u64 = sizes.iter().sum();
    let cap = total * 5 / 2;

    let (ref_s3, ref_manifest, _, _) = uploaded();
    let reference = ingest(&ref_s3, &ref_manifest, None);
    let (status, body) = delete_even(&reference);
    assert_eq!(status, 200, "{body}");
    let expected = tombstones(&reference, &ref_manifest);
    assert_eq!(
        expected.iter().map(|(_, s)| s.len()).sum::<usize>(),
        SEGMENTS * PER_SEGMENT as usize / 2
    );

    let state = ingest(&s3, &manifest, Some(cap));
    // Every segment but the first local, then another namespace's files
    // fill the cache to its bound (written after, so less recently used
    // is this namespace).
    let dirs: Vec<PathBuf> = (1..SEGMENTS)
        .map(|i| seg_dir(&state, &manifest, i))
        .collect();
    assert!(state.ensure_segments_local(&dirs, false).missing.is_empty());
    let filler = vec![7u8; 4096];
    let mut n = 0;
    while state.cache.total_size() + filler.len() as u64 <= cap {
        state
            .cache
            .put_bytes(&format!("other-ns/seg-{}/file", n), &filler)
            .unwrap();
        n += 1;
    }
    assert!(!seg_dir(&state, &manifest, 0).exists());
    // The first segment's doc store is slow: the rest of the fetch lands,
    // and the evictor runs, while it is in flight.
    let slow = format!("{}/doc_store.bin", manifest.segments[0].segment_id.0);
    s3.slow.lock().unwrap().push((slow, SLOW_FILE));

    let ((status, body), _) = with_evictor(&state, || delete_even(&state));
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["deleted"],
        serde_json::json!(SEGMENTS * PER_SEGMENT as usize / 2)
    );
    assert_eq!(tombstones(&state, &manifest), expected);
}

/// A namespace three times the size of the ingest's disk cache. A delete
/// by filter and a replace that read every segment succeed with the same
/// outcome as on an unbounded node, and the cache never holds more than
/// its bound plus the one segment being read. Before, the write made the
/// whole namespace local in one pinned batch first: the cache grew to the
/// namespace's size (on a pod, past the disk), and once released the
/// evictor could take segments before the write read them.
#[test]
fn writes_reading_a_namespace_larger_than_the_cache_stay_within_it() {
    let (s3, manifest, sizes, id_files) = uploaded();
    let total: u64 = sizes.iter().sum();
    let largest = *sizes.iter().max().unwrap();
    let cap = total / 3;

    let (ref_s3, ref_manifest, _, _) = uploaded();
    let reference = ingest(&ref_s3, &ref_manifest, None);
    let (status, body) = delete_even(&reference);
    assert_eq!(status, 200, "{body}");
    let (status, body) = replace_one_per_segment(&reference);
    assert_eq!(status, 200, "{body}");
    let expected = tombstones(&reference, &ref_manifest);

    let state = ingest(&s3, &manifest, Some(cap));
    // Slow files keep each fetch in flight long enough to sample.
    for entry in &manifest.segments {
        let slow = format!("{}/doc_store.bin", entry.segment_id.0);
        s3.slow
            .lock()
            .unwrap()
            .push((slow, Duration::from_millis(50)));
    }
    let (deleted, delete_peak) = with_evictor(&state, || delete_even(&state));
    s3.gets.lock().unwrap().clear();
    let (replaced, replace_peak) = with_evictor(&state, || replace_one_per_segment(&state));
    // The replace reads each segment once for all its documents (one hold
    // per segment): per-document holds released the segment after each
    // document, and at a full cache it could be evicted and fetched again.
    let gets = s3.gets.lock().unwrap().clone();
    for entry in &manifest.segments {
        let doc_store = format!("{}/doc_store.bin", entry.segment_id.0);
        let fetched = gets.iter().filter(|g| g.ends_with(&doc_store)).count();
        assert!(
            fetched <= 1,
            "{doc_store} fetched {fetched} times by one replace"
        );
    }
    let peak = delete_peak.max(replace_peak);
    assert_eq!(deleted.0, 200, "{}", deleted.1);
    assert_eq!(
        deleted.1["deleted"],
        serde_json::json!(SEGMENTS * PER_SEGMENT as usize / 2)
    );
    assert_eq!(replaced.0, 200, "{}", replaced.1);
    assert_eq!(tombstones(&state, &manifest), expected);
    // The replaced documents carry their old fields plus the new value
    // (read back through the writer, which holds each segment it reads).
    let ids: Vec<DocumentId> = (0..SEGMENTS)
        .flat_map(|s| REPLACED.map(|i| DocumentId(format!("s{s}-{i}"))))
        .collect();
    let latest = state.indexer.latest_fields_for(&ns(), &ids, None).unwrap();
    for id in &ids {
        let s: usize = id.0[1..id.0.find('-').unwrap()].parse().unwrap();
        let fields = &latest[id];
        let field = |name: &str| {
            fields
                .iter()
                .find(|f| f.name == name)
                .map(|f| f.value.clone())
        };
        assert_eq!(field("tag").as_deref(), Some("new"));
        assert_eq!(field("parity").as_deref(), Some("odd"));
        assert!(field("text").is_some_and(|t| t.contains(&format!("segment {s} "))));
    }
    // The replace's id index build holds every segment's id files at
    // once (fewer segments than one batch), before it holds a segment.
    assert!(
        peak <= cap + largest + id_files,
        "disk cache peaked at {peak} bytes, bound {cap} + one segment {largest} + id files {id_files}"
    );
}

/// A delete by filter that reads its segments from remote storage does not
/// hold the namespace's `state` while it does: the namespace's manifest
/// (publication, stats, reads of the unindexed tail) and `/stats` answer
/// at once throughout. It held `state` for the whole scan, so on a large
/// namespace everything else on it waited minutes.
///
/// Asserted as a count, not a latency: while the delete fetches its
/// `SEGMENTS` slow segments (>= `SEGMENTS` x `SLOW`), a probe of the manifest
/// and `/stats` repeats every 20 ms. Not blocked, it completes dozens of
/// times even on a loaded host; blocked behind the scan, as before, it
/// completes once or twice (each waits out the rest of the scan). A
/// 250 ms wall-clock bound on the slowest probe missed once under host
/// load (342 ms) while proving nothing more.
#[test]
fn a_streaming_delete_leaves_the_namespace_readable() {
    const SLOW: Duration = Duration::from_millis(300);
    let (s3, manifest, sizes, _) = uploaded();
    let total: u64 = sizes.iter().sum();
    let state = ingest(&s3, &manifest, Some(total / 3));
    for entry in &manifest.segments {
        let slow = format!("{}/doc_store.bin", entry.segment_id.0);
        s3.slow.lock().unwrap().push((slow, SLOW));
    }
    let done = AtomicBool::new(false);
    let ((status, body), took, slowest, probes) = std::thread::scope(|scope| {
        let delete = scope.spawn(|| {
            let started = Instant::now();
            let answer = delete_even(&state);
            done.store(true, Ordering::SeqCst);
            (answer, started.elapsed())
        });
        let mut slowest = Duration::ZERO;
        let mut probes = 0u32;
        std::thread::sleep(SLOW / 2);
        while !done.load(Ordering::SeqCst) {
            probes += 1;
            let started = Instant::now();
            assert!(state.indexer.manifest_cloned(&ns()).is_some());
            assert!(state.indexer.manifest_shared(&ns()).is_some());
            assert!(handle_stats(&state).starts_with("HTTP/1.1 200"));
            slowest = slowest.max(started.elapsed());
            std::thread::sleep(Duration::from_millis(20));
        }
        let (answer, took) = delete.join().unwrap();
        (answer, took, slowest, probes)
    });
    assert_eq!(status, 200, "{body}");
    assert!(
        took >= SLOW * SEGMENTS as u32,
        "test setup: the delete fetched every segment ({took:?})"
    );
    assert!(
        probes >= SEGMENTS as u32,
        "the namespace's manifest / stats answered only {probes} time(s) during a delete \
         of {took:?} (slowest {slowest:?}): they waited behind it"
    );
    // Its segments were fetched with no namespace write lock held: every
    // other write to the namespace waits on those.
    let deletes = traces_of(&state.ingest_stats.take_traces(), WriteKind::DeleteByFilter);
    assert_eq!(deletes.len(), 1, "{deletes:?}");
    assert!(deletes[0].fetch_unlocked_bytes > 0, "{deletes:?}");
    assert_eq!(deletes[0].fetches_locked, 0, "{deletes:?}");
    assert!(deletes[0].lock_hold < SLOW, "{deletes:?}");
}

/// A conditional upsert (`condition: {field: "tag", op: "lt"}`) of
/// `CONDITIONED` documents of every segment: odd ones (`"zzz"` > the stored
/// `"old"`) are applied, the others (`"aaa"`) skipped, which the write can
/// only decide by reading each document's stored `tag`.
fn conditional_upsert_every_segment(state: &AppState) -> (u16, serde_json::Value) {
    let documents: Vec<Document> = CONDITIONED
        .iter()
        .flat_map(|i| (0..SEGMENTS).map(move |s| (s, *i)))
        .map(|(s, i)| Document {
            id: DocumentId(format!("s{s}-{i}")),
            fields: vec![Field::keyword(
                "tag",
                if i % 2 == 1 { "zzz" } else { "aaa" },
            )],
        })
        .collect();
    let body = serde_json::json!({
        "namespace": NS,
        "documents": documents,
        "condition": {"field": "tag", "op": "lt"},
    });
    status_and_body(&handle_index(body.to_string().as_bytes(), state))
}

/// Documents of each segment [`conditional_upsert_every_segment`] writes.
const CONDITIONED: [u32; 4] = [1, 2, 3, 4];

/// The D1-C failure (`diag-evictor-hydration.md`): a conditional write
/// whose lookup hydrates the segments holding its ids, on an ingest whose
/// disk cache sits at its bound. The fetch pinned only for its own duration
/// what it listed; between its return and the completeness check (and the
/// field read after it) the evictor, already signalled by every landing
/// file, took files of those segments, and the write failed 503
/// `hydration_failed` with a working set far below the cache. Now the
/// segment directories are pinned before the fetch until the last lookup.
///
/// Run twice: the segments fit the cache together (up-front batch, held),
/// and they do not (each held by the writer while it reads it). Another
/// namespace keeps writing into the cache throughout, with the evictor
/// running.
#[test]
fn a_conditional_write_whose_lookup_hydrates_under_eviction_pressure_succeeds() {
    for fits in [true, false] {
        // A fresh bucket per run: a bucket shared with an earlier node holds
        // its deletion vectors at the same paths (see the replace test).
        let (s3, manifest, sizes, _) = uploaded();
        let total: u64 = sizes.iter().sum();
        let cap = if fits { total * 5 / 2 } else { total / 3 };
        let state = ingest(&s3, &manifest, Some(cap));
        // Every segment but the first local, then another namespace fills
        // the cache to its bound.
        let dirs: Vec<PathBuf> = (1..SEGMENTS)
            .map(|i| seg_dir(&state, &manifest, i))
            .collect();
        state.ensure_segments_local(&dirs, false);
        let filler = vec![7u8; 4096];
        let mut n = 0;
        while state.cache.total_size() + filler.len() as u64 <= cap {
            state
                .cache
                .put_bytes(&format!("other-ns/seg-{n}/file"), &filler)
                .unwrap();
            n += 1;
        }
        // Every doc store is slow: the rest of each fetch lands, and the
        // evictor runs, while it is in flight.
        s3.slow.lock().unwrap().clear();
        for entry in &manifest.segments {
            let slow = format!("{}/doc_store.bin", entry.segment_id.0);
            s3.slow.lock().unwrap().push((slow, SLOW_FILE / 4));
        }

        let done = AtomicBool::new(false);
        let ((status, body), _) = with_evictor(&state, || {
            std::thread::scope(|scope| {
                // Concurrent pressure: another namespace's writes keep
                // pushing the cache over its bound.
                scope.spawn(|| {
                    let mut m = 0;
                    while !done.load(Ordering::SeqCst) {
                        let key = format!("pressure-ns/seg-{m}/file");
                        state.cache.put_bytes(&key, &filler).unwrap();
                        m += 1;
                        std::thread::sleep(Duration::from_millis(1));
                    }
                });
                let answer = conditional_upsert_every_segment(&state);
                done.store(true, Ordering::SeqCst);
                answer
            })
        });
        assert_eq!(status, 200, "cap {cap} of {total}: {body}");
        let results = body["results"]
            .as_array()
            .unwrap_or_else(|| panic!("cap {cap}: {body}"));
        assert_eq!(results.len(), CONDITIONED.len() * SEGMENTS);
        for result in results {
            let id = result["id"].as_str().unwrap();
            let i: u32 = id[id.find('-').unwrap() + 1..].parse().unwrap();
            let expected = if i % 2 == 1 { "applied" } else { "skipped" };
            assert_eq!(result["status"], expected, "cap {cap}: {id} in {body}");
        }
    }
}

/// The tester's write benchmark shape (config E: 1M docs, 5.3 GB against a
/// 4 GiB ingest cache): `/replace` patches of random ids, one request after
/// another, over a namespace three times the disk cache, with another
/// namespace writing into the cache throughout and the evictor running.
/// Each request reads the latest copy of its ids from whichever segments
/// hold them. The ingest made the whole namespace local first, which never
/// fit (503 `hydration_failed`), and what it did make local was evictable
/// before the merge read it (500 `replacement error: I/O error: No such
/// file or directory`). Now every request succeeds and every patch keeps
/// the document's other fields. Every third request takes the `if_exists`
/// path (`replace_into_with_options`).
#[test]
fn random_id_patches_over_a_namespace_larger_than_the_cache_all_succeed() {
    let (s3, manifest, sizes, _) = uploaded();
    let total: u64 = sizes.iter().sum();
    let cap = total / 3;
    let state = ingest(&s3, &manifest, Some(cap));
    for entry in &manifest.segments {
        let slow = format!("{}/doc_store.bin", entry.segment_id.0);
        s3.slow
            .lock()
            .unwrap()
            .push((slow, Duration::from_millis(20)));
    }
    const REQUESTS: u32 = 24;
    const PER_REQUEST: usize = 4;
    let mut rng: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut next = move || {
        rng = rng
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (rng >> 33) as usize
    };
    let requests: Vec<Vec<String>> = (0..REQUESTS)
        .map(|_| {
            let mut ids: Vec<String> = Vec::new();
            while ids.len() < PER_REQUEST {
                let id = format!("s{}-{}", next() % SEGMENTS, next() % PER_SEGMENT as usize);
                if !ids.contains(&id) {
                    ids.push(id);
                }
            }
            ids
        })
        .collect();
    let filler = vec![7u8; 4096];
    let done = AtomicBool::new(false);
    let (statuses, _) = with_evictor(&state, || {
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut m = 0;
                while !done.load(Ordering::SeqCst) {
                    let key = format!("pressure-ns/seg-{m}/file");
                    state.cache.put_bytes(&key, &filler).unwrap();
                    m += 1;
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
            let statuses: Vec<(u16, serde_json::Value)> = requests
                .iter()
                .enumerate()
                .map(|(k, ids)| {
                    let documents: Vec<serde_json::Value> = ids
                        .iter()
                        .map(|id| {
                            serde_json::json!({
                                "id": id,
                                "fields": [{"name": "tag", "field_type": "Keyword", "value": format!("p{k}")}],
                            })
                        })
                        .collect();
                    let body = serde_json::json!({
                        "namespace": NS,
                        "documents": documents,
                        "if_exists": k % 3 == 0,
                    });
                    status_and_body(&handle_replace(body.to_string().as_bytes(), &state))
                })
                .collect();
            done.store(true, Ordering::SeqCst);
            statuses
        })
    });
    let failed: Vec<String> = statuses
        .iter()
        .enumerate()
        .filter(|(_, (status, _))| *status != 200)
        .map(|(k, (status, body))| format!("request {k}: {status} {body}"))
        .collect();
    assert!(
        failed.is_empty(),
        "{} of {REQUESTS} patches failed (cap {cap} of {total}):\n{}",
        failed.len(),
        failed.join("\n")
    );
    // The last patch of each id wins, and the patch kept the rest.
    let mut expected: HashMap<String, String> = HashMap::new();
    for (k, ids) in requests.iter().enumerate() {
        for id in ids {
            expected.insert(id.clone(), format!("p{k}"));
        }
    }
    let ids: Vec<DocumentId> = expected.keys().map(|id| DocumentId(id.clone())).collect();
    let latest = state.indexer.latest_fields_for(&ns(), &ids, None).unwrap();
    for id in &ids {
        let fields = &latest[id];
        let field = |name: &str| {
            fields
                .iter()
                .find(|f| f.name == name)
                .map(|f| f.value.clone())
        };
        assert_eq!(field("tag"), Some(expected[&id.0].clone()), "{}", id.0);
        assert!(field("parity").is_some(), "{} lost parity", id.0);
        assert!(field("text").is_some(), "{} lost text", id.0);
    }
}

/// Holding a segment under a write's namespace locks never waits for disk
/// room: with the cache over its bound only from bytes no pass can free
/// (pinned here; on an ingest pod, not yet uploaded), each hold waited up
/// to 100 ms (20 x 5 ms) before fetching, with the write locks held: a
/// patch whose bases span 200 segments held them 20 s longer.
#[test]
fn holding_segments_never_waits_for_room_the_evictor_cannot_make() {
    let (s3, manifest, sizes, _) = uploaded();
    let total: u64 = sizes.iter().sum();
    let state = ingest(&s3, &manifest, Some(total / 3));
    let dirs: Vec<PathBuf> = (0..SEGMENTS)
        .map(|i| seg_dir(&state, &manifest, i))
        .collect();
    assert!(state.ensure_segments_local(&dirs, false).missing.is_empty());
    // Nothing of the namespace is evictable, and the cache is over its
    // bound.
    state.cache.pin(NS);
    assert!(state.cache.over_budget_bytes() > 0);
    let started = Instant::now();
    for dir in &dirs {
        drop(state.hold_segment_local(dir).unwrap());
    }
    let took = started.elapsed();
    state.cache.unpin(NS);
    assert!(
        took < Duration::from_millis(200),
        "{SEGMENTS} holds of local segments over an unfreeable bound took {took:?}"
    );
}

/// The up-front batches of every write in flight share one budget of half
/// the disk cache, across namespaces: batches that each fit alone no
/// longer add up without limit (`handle_flush` held one per namespace).
#[test]
fn up_front_batches_share_one_budget_of_half_the_cache() {
    let (s3, manifest, sizes, _) = uploaded();
    let total: u64 = sizes.iter().sum();
    // The namespace is exactly half the cache: one batch of it fits.
    let state = ingest(&s3, &manifest, Some(total * 2));
    let first = state.reserve_prefetch(&manifest.segments);
    assert!(first.is_some());
    assert!(
        state.reserve_prefetch(&manifest.segments).is_none(),
        "a second whole-namespace batch must not fit while the first is pinned"
    );
    assert!(state.reserve_prefetch(&manifest.segments[..0]).is_some());
    drop(first);
    assert!(state.reserve_prefetch(&manifest.segments).is_some());
    // Without a bound every batch fits.
    let unbounded = ingest(&s3, &manifest, None);
    let a = unbounded.reserve_prefetch(&manifest.segments);
    let b = unbounded.reserve_prefetch(&manifest.segments);
    assert!(a.is_some() && b.is_some());
}

/// Traces of `kind` among `traces`.
fn traces_of(
    traces: &[(NamespaceId, WriteKind, kosha_write::write_stats::WriteTrace)],
    kind: WriteKind,
) -> Vec<kosha_write::write_stats::WriteTrace> {
    traces
        .iter()
        .filter(|(n, k, _)| *n == ns() && *k == kind)
        .map(|(_, _, t)| t.clone())
        .collect()
}

/// Plain upserts of new ids, one request each, `every` apart until `done`;
/// how many ran.
fn upserts_until(state: &AppState, done: &AtomicBool, every: Duration, from: usize) -> usize {
    let mut k = from;
    while !done.load(Ordering::SeqCst) {
        upsert_one(state, k);
        k += 1;
        std::thread::sleep(every);
    }
    k - from
}

/// One plain upsert of the new id `u{k}`.
fn upsert_one(state: &AppState, k: usize) {
    let body = serde_json::json!({
        "namespace": NS,
        "documents": [{
            "id": format!("u{k}"),
            "fields": [{"name": "tag", "field_type": "Keyword", "value": "plain"}],
        }],
    });
    let (status, answer) = status_and_body(&handle_index(body.to_string().as_bytes(), state));
    assert_eq!(status, 200, "{answer}");
}

/// The big-test regression (`test-big-main-vs-fixes.md` §2): a `/replace`
/// patch whose bases are in cold segments fetched them under the
/// namespace's write locks, and every plain upsert to the namespace waited
/// for the fetch (upsert p99 1.8 s -> 13.7 s). Now the bases' records are
/// fetched before the locks: upserts running alongside the patch wait for
/// the locks no longer than with no patch at all, the patch fetched
/// nothing under a lock, and it still merged onto every stored copy.
#[test]
fn a_patch_over_cold_segments_does_not_stall_concurrent_upserts() {
    const SLOW: Duration = Duration::from_millis(400);
    let (s3, manifest, _, _) = uploaded();
    let state = ingest(&s3, &manifest, None);
    let stats = Arc::clone(&state.ingest_stats);
    // Warm: the id index and the vector dims are built.
    upsert_one(&state, 0);
    let baseline_done = AtomicBool::new(false);
    let ran = std::thread::scope(|scope| {
        let upserts =
            scope.spawn(|| upserts_until(&state, &baseline_done, Duration::from_millis(10), 1_000));
        std::thread::sleep(Duration::from_millis(400));
        baseline_done.store(true, Ordering::SeqCst);
        upserts.join().unwrap()
    });
    assert!(ran >= 5, "test setup: {ran} baseline upserts");
    let baseline = traces_of(&stats.take_traces(), WriteKind::Upsert);
    let baseline_wait = baseline.iter().map(|t| t.lock_wait).max().unwrap();

    // Every segment's records are slow to fetch from now on.
    for entry in &manifest.segments {
        for file in ["doc_store.bin", "doc_store.offsets"] {
            let slow = format!("{}/{file}", entry.segment_id.0);
            s3.slow.lock().unwrap().push((slow, SLOW));
        }
    }
    let patch_done = AtomicBool::new(false);
    let ((status, body), during) = std::thread::scope(|scope| {
        let upserts =
            scope.spawn(|| upserts_until(&state, &patch_done, Duration::from_millis(10), 2_000));
        let answer = replace_one_per_segment(&state);
        patch_done.store(true, Ordering::SeqCst);
        (answer, upserts.join().unwrap())
    });
    assert_eq!(status, 200, "{body}");
    let traces = stats.take_traces();
    let patches = traces_of(&traces, WriteKind::Patch);
    assert_eq!(patches.len(), 1, "{patches:?}");
    let patch = &patches[0];
    assert!(
        patch.elapsed >= SLOW,
        "test setup: the patch fetched its cold bases ({patch:?})"
    );
    assert!(patch.fetch_unlocked_bytes > 0, "{patch:?}");
    assert_eq!(patch.fetches_locked, 0, "fetched under a lock: {patch:?}");
    assert_eq!(patch.fetch_locked_bytes, 0, "{patch:?}");
    assert!(patch.segments_hydrated as usize >= SEGMENTS, "{patch:?}");
    // The patch's locks are held only for the local merge, never a fetch.
    assert!(
        patch.lock_hold < SLOW,
        "the patch held its write locks {:?} (fetch {:?})",
        patch.lock_hold,
        patch.fetch()
    );
    let upserts = traces_of(&traces, WriteKind::Upsert);
    assert!(
        during >= 5 && upserts.len() == during,
        "test setup: {during} upserts during the patch, {} traced",
        upserts.len()
    );
    let worst = upserts.iter().map(|t| t.lock_wait).max().unwrap();
    eprintln!(
        "patch: total {:?}, fetch {:?} unlocked ({} B) / {:?} locked, lock hold {:?}, \
         {} retries; {} upserts alongside, worst lock wait {worst:?} (no patch: {baseline_wait:?})",
        patch.elapsed,
        patch.fetch_unlocked,
        patch.fetch_unlocked_bytes,
        patch.fetch_locked,
        patch.lock_hold,
        patch.resolve_retries,
        upserts.len()
    );
    // Behind a fetch under the locks, an upsert waited up to the whole
    // fetch (>= SLOW); free of it, no longer than with no patch running
    // plus the patch's own (fetch-free) hold.
    assert!(
        worst < baseline_wait + patch.lock_hold + Duration::from_millis(150),
        "an upsert waited {worst:?} for the namespace's write locks during the patch \
         (no patch: {baseline_wait:?}; patch fetch {:?})",
        patch.fetch()
    );
    // The patch merged onto each stored copy.
    let ids: Vec<DocumentId> = (0..SEGMENTS)
        .flat_map(|s| REPLACED.map(|i| DocumentId(format!("s{s}-{i}"))))
        .collect();
    s3.slow.lock().unwrap().clear();
    let latest = state.indexer.latest_fields_for(&ns(), &ids, None).unwrap();
    for id in &ids {
        let field = |name: &str| {
            latest[id]
                .iter()
                .find(|f| f.name == name)
                .map(|f| f.value.clone())
        };
        assert_eq!(field("tag").as_deref(), Some("new"), "{}", id.0);
        assert_eq!(field("parity").as_deref(), Some("odd"), "{}", id.0);
        assert!(field("text").is_some(), "{} lost text", id.0);
    }
}

/// The conditional-write lock's counterpart: a conditional upsert whose
/// lookup reads cold segments fetched them under the namespace's
/// conditional-write lock, which every delete by ids (and every other
/// conditional write or replace) to the namespace waits for. Now the
/// records are fetched before the lock: deletes by ids running alongside
/// wait no longer than with no conditional write running, and the
/// condition is still decided on each stored value.
#[test]
fn a_conditional_upsert_over_cold_segments_does_not_stall_deletes_by_id() {
    const SLOW: Duration = Duration::from_millis(400);
    let (s3, manifest, _, _) = uploaded();
    let state = ingest(&s3, &manifest, None);
    let stats = Arc::clone(&state.ingest_stats);
    let delete = |k: usize| {
        let body = serde_json::json!({"namespace": NS, "ids": [format!("absent-{k}")]});
        let (status, answer) = status_and_body(&handle_delete(body.to_string().as_bytes(), &state));
        assert_eq!(status, 200, "{answer}");
    };
    let deletes_until = |done: &AtomicBool, from: usize| {
        let mut k = from;
        while !done.load(Ordering::SeqCst) {
            delete(k);
            k += 1;
            std::thread::sleep(Duration::from_millis(10));
        }
        k - from
    };
    // Warm, then the baseline with no conditional write running.
    delete(0);
    let baseline_done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let deletes = scope.spawn(|| deletes_until(&baseline_done, 1));
        std::thread::sleep(Duration::from_millis(300));
        baseline_done.store(true, Ordering::SeqCst);
        deletes.join().unwrap();
    });
    let baseline = traces_of(&stats.take_traces(), WriteKind::Delete);
    assert!(
        baseline.len() >= 5,
        "test setup: {} baseline deletes",
        baseline.len()
    );
    let baseline_wait = baseline.iter().map(|t| t.lock_wait).max().unwrap();

    for entry in &manifest.segments {
        for file in ["doc_store.bin", "doc_store.offsets"] {
            let slow = format!("{}/{file}", entry.segment_id.0);
            s3.slow.lock().unwrap().push((slow, SLOW));
        }
    }
    let write_done = AtomicBool::new(false);
    let ((status, body), during) = std::thread::scope(|scope| {
        let deletes = scope.spawn(|| deletes_until(&write_done, 1_000));
        let answer = conditional_upsert_every_segment(&state);
        write_done.store(true, Ordering::SeqCst);
        (answer, deletes.join().unwrap())
    });
    assert_eq!(status, 200, "{body}");
    let traces = stats.take_traces();
    let writes = traces_of(&traces, WriteKind::ConditionalUpsert);
    assert_eq!(writes.len(), 1, "{writes:?}");
    let write = &writes[0];
    assert!(write.elapsed >= SLOW, "test setup: cold lookup ({write:?})");
    assert!(write.fetch_unlocked_bytes > 0, "{write:?}");
    assert_eq!(write.fetches_locked, 0, "fetched under a lock: {write:?}");
    let deletes = traces_of(&traces, WriteKind::Delete);
    assert!(during >= 5, "test setup: {during} deletes during the write");
    let worst = deletes.iter().map(|t| t.lock_wait).max().unwrap();
    eprintln!(
        "conditional upsert: total {:?}, fetch {:?} unlocked ({} B) / {:?} locked, lock hold \
         {:?}; {} deletes alongside, worst lock wait {worst:?} (none running: {baseline_wait:?})",
        write.elapsed,
        write.fetch_unlocked,
        write.fetch_unlocked_bytes,
        write.fetch_locked,
        write.lock_hold,
        deletes.len()
    );
    // A delete waits at most for what the conditional write held its lock
    // for, which is its own write and publication, no fetch (asserted
    // above); behind a fetch under the lock it waited for the whole fetch.
    assert!(
        worst < baseline_wait + write.lock_hold + Duration::from_millis(150),
        "a delete by id waited {worst:?} for the namespace's write locks during the \
         conditional upsert (none running: {baseline_wait:?}; its fetch {:?}, its hold {:?})",
        write.fetch(),
        write.lock_hold
    );
    // Odd ids applied, even ones skipped: decided on the stored `tag`.
    let results = body["results"].as_array().unwrap();
    assert_eq!(results.len(), CONDITIONED.len() * SEGMENTS);
    for result in results {
        let id = result["id"].as_str().unwrap();
        let i: u32 = id[id.find('-').unwrap() + 1..].parse().unwrap();
        let expected = if i % 2 == 1 { "applied" } else { "skipped" };
        assert_eq!(result["status"], expected, "{id}");
    }
}
