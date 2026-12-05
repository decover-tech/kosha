//! An ingest writer catching its id index up after an indexer's compaction.
//!
//! An ingest pod whose namespace a separate indexer keeps compacting adopts
//! every compaction output. Before this fix the next write to the namespace
//! made every segment local first, which for a compaction output meant
//! downloading the whole merged segment (multi-GB on a large namespace,
//! ~13 s each), and rebuilt the id index from every segment; writes to the
//! namespace queued behind both. Now the writer fetches only the merged
//! segment's id files (`footer.json`, `doc_store.offsets`, plus `_COMMIT`
//! to check them), outside the namespace's write lock.
//!
//! These tests run an ingest node against the fake bucket from
//! `doc_store_fallback_tests`, which records every GET and can make some
//! of them slow.

use super::doc_store_fallback_tests::{cold_node, temp_dir, FakeS3};
use super::*;
use kosha_core::{Document, DocumentId, Field};
use std::collections::HashSet;
use std::fs;
use std::time::Duration;

const NS: &str = "id-index-catch-up";
/// How long the fake bucket takes to serve a merged segment's doc store:
/// a stand-in for a multi-GB download.
const SLOW_DOC_STORE: Duration = Duration::from_secs(3);

fn docs(prefix: &str, range: std::ops::Range<u32>) -> Vec<Document> {
    range
        .map(|i| Document {
            id: DocumentId(format!("{prefix}-{i}")),
            fields: vec![Field::text(
                "text",
                format!("{prefix} document {i} with some body text to give the doc store weight"),
            )],
        })
        .collect()
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Commit `idx`'s current snapshot as if the control-store CAS succeeded.
fn commit(idx: &kosha_write::Indexer, ns: &NamespaceId) -> kosha_core::Manifest {
    let (_, hydrated) = idx.publication_snapshot(ns).unwrap();
    let (_, prepared) = idx.prepare_publication(ns).unwrap().unwrap();
    idx.acknowledge_manifest(ns, &prepared).unwrap();
    hydrated
}

fn dir_bytes(dir: &Path) -> u64 {
    fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.metadata().map(|m| m.len()).unwrap_or(0))
        .sum()
}

/// The production shape at small scale: an ingest node holding a namespace
/// of `SEGMENTS` flushed segments, already taking writes (its id index is
/// built), adopts an indexer's compaction of all of them while concurrent
/// writes run. No write waits for the merged segment's doc store (the fake
/// bucket takes `SLOW_DOC_STORE` to serve it), the only objects fetched
/// are the merged segment's id files, and an upsert of an id that now
/// lives only in the merged segment still deletes that copy.
#[test]
fn writes_after_an_adopted_compaction_fetch_only_its_id_files() {
    const SEGMENTS: u32 = 6;
    const PER_SEGMENT: u32 = 400;
    let ns = NamespaceId(NS.into());

    // The segments the ingest node wrote (and published) earlier.
    let writer_dir = temp_dir("id-writer");
    let writer = kosha_write::Indexer::new(writer_dir.clone());
    for s in 0..SEGMENTS {
        writer
            .index_documents(
                ns.clone(),
                docs("old", s * PER_SEGMENT..(s + 1) * PER_SEGMENT),
            )
            .unwrap();
        writer.flush_namespace(&ns).unwrap();
    }
    let base = commit(&writer, &ns);
    assert_eq!(base.segments.len(), SEGMENTS as usize);

    // An indexer pod compacts them all and publishes the merged segment.
    let compactor_dir = temp_dir("id-compactor");
    copy_dir(&writer_dir.join(NS), &compactor_dir.join(NS));
    let compactor = kosha_write::Indexer::new(compactor_dir.clone());
    compactor.restore_manifest(ns.clone(), base.clone());
    assert!(
        compactor
            .compact_namespace_with_options(&ns, kosha_write::CompactOptions::full())
            .unwrap()
            .merged
    );
    let remote = commit(&compactor, &ns);
    assert_eq!(remote.segments.len(), 1);
    let merged = remote.segments[0].segment_id.clone();

    // The bucket holds every segment; the merged one's doc store is slow.
    let bucket = temp_dir("id-bucket");
    copy_dir(&writer_dir.join(NS), &bucket.join(NS));
    copy_dir(
        &remote.segment_dir(&compactor_dir, &ns, &merged),
        &bucket.join(NS).join(&merged.0),
    );
    let s3 = FakeS3::start(bucket.clone());
    s3.slow
        .lock()
        .unwrap()
        .push(("doc_store.bin".into(), SLOW_DOC_STORE));

    // The ingest node: its own segments are local, the merged one is not.
    let ingest = Arc::new(cold_node(&s3, NS, base.clone()));
    ingest.install_doc_id_fetcher();
    copy_dir(&writer_dir.join(NS), &ingest.data_dir.join(NS));
    // The control store holds what was published; the writes below add
    // no segment, so their publications upload nothing (the fake bucket
    // takes no PUTs) and only swap the manifest.
    ingest
        .controller
        .lock()
        .unwrap()
        .compare_and_swap_manifest(&ns, 0, base.clone())
        .unwrap();
    {
        let mut synced = ingest.synced_segments.lock().unwrap();
        for entry in &base.segments {
            synced.insert(synced_key(&base, &ns, &entry.segment_id));
        }
    }
    index_into(&ingest, &ns, docs("warm", 0..1)).unwrap();
    assert!(ingest.indexer.append_ready(&ns));
    s3.gets.lock().unwrap().clear();

    // Concurrent writers; the compaction is adopted while they run.
    const WRITERS: u32 = 4;
    const WRITES: u32 = 12;
    let latencies: Vec<Duration> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..WRITERS)
            .map(|w| {
                let (ingest, ns) = (Arc::clone(&ingest), ns.clone());
                scope.spawn(move || {
                    (0..WRITES)
                        .map(|i| {
                            let started = Instant::now();
                            index_into(&ingest, &ns, docs(&format!("new{w}"), i..i + 1)).unwrap();
                            let took = started.elapsed();
                            std::thread::sleep(Duration::from_millis(10));
                            took
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(30));
        // The indexer's publication lands in the control store, and the
        // ingest node adopts it, as its next publication conflict would.
        let lock = ingest.publication_lock(&ns);
        let _publishing = lock.lock().unwrap();
        let mut published = remote.clone();
        let stored = ingest
            .controller
            .lock()
            .unwrap()
            .manifest_version(&ns)
            .unwrap()
            .unwrap();
        published.version = published.version.max(stored + 1);
        ingest
            .controller
            .lock()
            .unwrap()
            .compare_and_swap_manifest(&ns, stored, published.clone())
            .unwrap();
        ingest.rebase_write_manifest(&ns, published).unwrap();
        drop(_publishing);
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    let slowest = latencies.iter().max().copied().unwrap();
    assert!(
        slowest < SLOW_DOC_STORE,
        "a write waited for the merged segment's doc store: {slowest:?}"
    );

    // Only the merged segment's id files (and its _COMMIT, absent from
    // this bucket) were fetched: no doc store, postings or vectors.
    let gets = s3.gets.lock().unwrap().clone();
    let mut fetched: Vec<&str> = gets
        .iter()
        .map(|key| {
            assert!(
                key.starts_with(&format!("{NS}/{}/", merged.0)),
                "fetched outside the merged segment: {key}"
            );
            key.rsplit('/').next().unwrap()
        })
        .collect();
    fetched.sort_unstable();
    fetched.dedup();
    assert_eq!(fetched, ["_COMMIT", "doc_store.offsets", "footer.json"]);
    let merged_bytes = dir_bytes(&bucket.join(NS).join(&merged.0));
    let fetched_bytes: u64 = kosha_segment::DOC_ID_FILES
        .iter()
        .map(|f| {
            fs::metadata(bucket.join(NS).join(&merged.0).join(f))
                .unwrap()
                .len()
        })
        .sum();
    eprintln!(
        "merged segment: {merged_bytes} bytes in the bucket, {fetched_bytes} fetched for the id \
         index; slowest of {} writes {slowest:?}",
        latencies.len()
    );
    assert!(fetched_bytes * 4 < merged_bytes);

    // Upsert an id whose only copy is in the merged segment: that copy is
    // deleted, read from the id files alone.
    let merged_dir = remote.segment_dir(&ingest.data_dir, &ns, &merged);
    assert!(!merged_dir.join("doc_store.bin").exists());
    let ids = kosha_segment::segment_doc_ids(&merged_dir).unwrap();
    let (_, seq) = ids.iter().find(|(id, _)| &**id == "old-7").unwrap();
    ingest
        .indexer
        .index_documents(ns.clone(), docs("old", 7..8))
        .unwrap();
    let snapshot = ingest.indexer.publication_snapshot(&ns).unwrap().1;
    assert_eq!(
        snapshot.tombstones.get(&merged),
        Some(&HashSet::from([*seq])),
        "the upsert deletes exactly the merged copy"
    );
    assert!(gets_of(&s3, "doc_store.bin").is_empty());
    let _ = fs::remove_dir_all(writer_dir);
    let _ = fs::remove_dir_all(compactor_dir);
}

fn gets_of(s3: &FakeS3, suffix: &str) -> Vec<String> {
    s3.gets
        .lock()
        .unwrap()
        .iter()
        .filter(|k| k.ends_with(suffix))
        .cloned()
        .collect()
}

/// A segment without `doc_store.offsets` in storage (written before the
/// sidecar existed) has no id file: the writer falls back to fetching that
/// segment (without vectors), as before, and still indexes its ids.
#[test]
fn a_segment_without_an_id_file_is_fetched_whole() {
    let ns = NamespaceId(format!("{NS}-legacy"));
    let writer_dir = temp_dir("id-legacy-writer");
    let writer = kosha_write::Indexer::new(writer_dir.clone());
    writer
        .index_documents(ns.clone(), docs("legacy", 0..20))
        .unwrap();
    writer.flush_namespace(&ns).unwrap();
    let base = commit(&writer, &ns);
    let segment = base.segments[0].segment_id.clone();

    let bucket = temp_dir("id-legacy-bucket");
    copy_dir(&writer_dir.join(&ns.0), &bucket.join(&ns.0));
    fs::remove_file(
        bucket
            .join(&ns.0)
            .join(&segment.0)
            .join("doc_store.offsets"),
    )
    .unwrap();
    let s3 = FakeS3::start(bucket);
    let ingest = Arc::new(cold_node(&s3, &ns.0, base.clone()));
    ingest.install_doc_id_fetcher();

    let dir = base.segment_dir(&ingest.data_dir, &ns, &segment);
    let outcome = ingest.ensure_doc_ids_local(std::slice::from_ref(&dir));
    assert!(outcome.missing.is_empty(), "{:?}", outcome.missing);
    assert!(
        dir.join("doc_store.bin").exists(),
        "fell back to the doc store"
    );
    assert_eq!(kosha_segment::segment_doc_ids(&dir).unwrap().len(), 20);
    assert_eq!(
        ingest
            .indexer
            .existing_ids(&ns, &[DocumentId("legacy-3".into())])
            .unwrap()
            .len(),
        1
    );
    let _ = fs::remove_dir_all(writer_dir);
}

fn search_ids(state: &AppState, ns: &str, text: &str) -> Vec<String> {
    let body = serde_json::json!({
        "namespace": ns,
        "query_text": text,
        "max_results": 200,
        "no_cache": true,
    });
    let response = handle_search_post(body.to_string().as_bytes(), state);
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    assert!(head.starts_with("HTTP/1.1 200"), "{response}");
    let body: serde_json::Value = serde_json::from_str(body).unwrap();
    let mut ids: Vec<String> = body["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["doc_id"].as_str().unwrap().to_string())
        .collect();
    ids.sort();
    ids
}

fn tagged_docs(prefix: &str, range: std::ops::Range<u32>, extra: &str) -> Vec<Document> {
    range
        .map(|i| Document {
            id: DocumentId(format!("{prefix}-{i}")),
            fields: vec![
                Field::text("text", format!("{prefix} tok{i} body {extra}")),
                Field::vector("emb", vec![i as f32, 1.0, 0.5, 0.25]),
            ],
        })
        .collect()
}

/// The first writes after an ingest restart. The pod restored a namespace
/// whose segments live in the bucket only (its disk cache did not keep
/// them), and the write path used to make every one of them local, vectors
/// included, before the write could build the id index it needed: on a
/// namespace larger than the disk cache no write completed. Now the first
/// writes, run concurrently, share one preparation that fetches only each
/// segment's id files and footer; an upsert of an id that lives in a
/// segment that is not local still deletes that copy, and searches see
/// exactly one copy of every id.
#[test]
fn first_writes_after_a_restart_fetch_only_id_files_once() {
    const SEGMENTS: u32 = 3;
    const PER_SEGMENT: u32 = 20;
    let ns_name = format!("{NS}-restart");
    let ns = NamespaceId(ns_name.clone());

    // The segments the pod wrote and published before it restarted.
    let writer_dir = temp_dir("id-restart-writer");
    let writer = kosha_write::Indexer::new(writer_dir.clone());
    for s in 0..SEGMENTS {
        writer
            .index_documents(
                ns.clone(),
                tagged_docs("old", s * PER_SEGMENT..(s + 1) * PER_SEGMENT, "original"),
            )
            .unwrap();
        writer.flush_namespace(&ns).unwrap();
    }
    // As the control store holds it: no cached footers.
    let base: kosha_core::Manifest =
        serde_json::from_str(&serde_json::to_string(&commit(&writer, &ns)).unwrap()).unwrap();
    assert_eq!(base.segments.len(), SEGMENTS as usize);
    assert!(base.segment_footers.is_empty());
    let bucket = temp_dir("id-restart-bucket");
    copy_dir(&writer_dir.join(&ns.0), &bucket.join(&ns.0));
    let s3 = FakeS3::start(bucket.clone());

    // The restarted pod: the manifest restored, nothing of it local.
    let ingest = Arc::new(cold_node(&s3, &ns_name, base.clone()));
    ingest.install_doc_id_fetcher();
    ingest
        .controller
        .lock()
        .unwrap()
        .compare_and_swap_manifest(&ns, 0, base.clone())
        .unwrap();
    {
        let mut synced = ingest.synced_segments.lock().unwrap();
        for entry in &base.segments {
            synced.insert(synced_key(&base, &ns, &entry.segment_id));
        }
    }
    assert!(!ingest.indexer.append_ready(&ns));
    // Every request takes a while, so the concurrent first writes overlap.
    *s3.latency.lock().unwrap() = Duration::from_millis(50);

    // Concurrent first writes: one upserts "old-7" (its only copy is in a
    // segment that is not local) and adds a new id; the others add ids.
    let barrier = std::sync::Barrier::new(3);
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..3u32)
            .map(|w| {
                let (ingest, ns, barrier) = (Arc::clone(&ingest), ns.clone(), &barrier);
                scope.spawn(move || {
                    let mut batch = tagged_docs(&format!("new{w}"), 0..1, "fresh");
                    if w == 0 {
                        batch.extend(tagged_docs("old", 7..8, "replaced"));
                    }
                    let expected = batch.len();
                    barrier.wait();
                    assert_eq!(index_into(&ingest, &ns, batch).unwrap(), expected);
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
    });
    assert!(ingest.indexer.append_ready(&ns));
    *s3.latency.lock().unwrap() = Duration::ZERO;

    // Only id files and footers were fetched, each once: one preparation.
    let gets = s3.gets.lock().unwrap().clone();
    let mut names: Vec<&str> = gets.iter().map(|k| k.rsplit('/').next().unwrap()).collect();
    names.sort_unstable();
    names.dedup();
    assert_eq!(
        names,
        ["_COMMIT", "doc_store.offsets", "footer.json"],
        "{gets:?}"
    );
    // (`_COMMIT` is absent from this bucket, so its GET is retried.)
    for file in kosha_segment::DOC_ID_FILES {
        assert_eq!(
            gets_of(&s3, file).len(),
            SEGMENTS as usize,
            "{file} fetched more than once per segment: {gets:?}"
        );
    }
    // No segment directory holds more than its id files and footer (and
    // the deletion vector the upsert's publication wrote, not fetched).
    for entry in &base.segments {
        let dir = base.segment_dir(&ingest.data_dir, &ns, &entry.segment_id);
        for file in fs::read_dir(&dir).unwrap().flatten() {
            let name = file.file_name().to_string_lossy().into_owned();
            assert!(
                ["doc_store.offsets", "footer.json", "_COMMIT"].contains(&name.as_str())
                    || name.starts_with("deletes-"),
                "{} was made local: {name}",
                entry.segment_id.0
            );
        }
    }
    // The upsert deleted the old copy by position.
    let snapshot = ingest.indexer.publication_snapshot(&ns).unwrap().1;
    let tombstoned: usize = snapshot.tombstones.values().map(HashSet::len).sum();
    assert_eq!(tombstoned, 1, "{:?}", snapshot.tombstones);

    // Searches (which hydrate what they score) see one copy of each id:
    // the replacement of "old-7", not the original.
    assert_eq!(search_ids(&ingest, &ns_name, "tok7"), ["old-7"]);
    assert_eq!(search_ids(&ingest, &ns_name, "replaced"), ["old-7"]);
    let original = search_ids(&ingest, &ns_name, "original");
    assert_eq!(original.len(), (SEGMENTS * PER_SEGMENT - 1) as usize);
    assert!(!original.contains(&"old-7".to_string()));
    let mut expected: Vec<String> = (0..SEGMENTS * PER_SEGMENT)
        .map(|i| format!("old-{i}"))
        .chain((0..3).map(|w| format!("new{w}-0")))
        .collect();
    expected.sort();
    assert_eq!(search_ids(&ingest, &ns_name, "body"), expected);
    let _ = fs::remove_dir_all(writer_dir);
}
