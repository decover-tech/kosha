//! Publication with a backlog of unpublished segments (publish wedge,
//! 12-03), against the in-process fake S3: segments upload ahead of the
//! publication lock, each exactly once, each `_COMMIT` after its own files,
//! and no manifest is committed naming a segment that is not durable.

use super::*;
use crate::doc_store_fallback_tests::{temp_dir, FakeS3};
use kosha_core::{Document, DocumentId, Field};
use std::fs;

const NS: &str = "backlog";

/// A writer on a fresh fake bucket holding the lease of [`NS`], with
/// `segments` flushed segments none of which is published or uploaded.
fn writer_with_backlog(segments: usize) -> (Arc<AppState>, FakeS3, NamespaceId) {
    let s3 = FakeS3::start(temp_dir("backlog-bucket"));
    let state = Arc::new(s3.attach(AppState::new(temp_dir("backlog-writer"))));
    let ns = NamespaceId(NS.into());
    state.ensure_writable(&ns).unwrap();
    for i in 0..segments {
        let doc = Document {
            id: DocumentId(format!("d{i}")),
            fields: vec![Field::text("text", format!("document {i}"))],
        };
        state
            .indexer
            .index_documents(ns.clone(), vec![doc])
            .unwrap();
        state.indexer.flush_namespace(&ns).unwrap();
    }
    assert_eq!(
        state.indexer.manifest_cloned(&ns).unwrap().segments.len(),
        segments
    );
    (state, s3, ns)
}

fn unsynced(state: &AppState, ns: &NamespaceId) -> usize {
    let manifest = state.indexer.manifest_shared(ns).unwrap();
    state.count_unsynced(ns, &manifest)
}

/// Each segment's `_COMMIT` was PUT exactly once, after every data file of
/// that segment.
fn assert_committed_once_after_files(s3: &FakeS3, manifest: &kosha_core::Manifest) {
    let puts = s3.puts.lock().unwrap().clone();
    for entry in &manifest.segments {
        let prefix = format!("{NS}/{}/", entry.segment_id.0);
        let commit = format!("{prefix}_COMMIT");
        let commits: Vec<usize> = (0..puts.len()).filter(|&i| puts[i] == commit).collect();
        assert_eq!(
            commits.len(),
            1,
            "{commit} put {} times: {puts:?}",
            commits.len()
        );
        let last_file = (0..puts.len())
            .filter(|&i| puts[i].starts_with(&prefix) && puts[i] != commit)
            .max()
            .expect("data files uploaded");
        assert!(
            last_file < commits[0],
            "{commit} before its files: {puts:?}"
        );
    }
}

/// A backlog uploads without the publication lock: a thread waiting on
/// that lock (another publication, a quota check on main) is not held for
/// the upload. On main the upload ran only inside the locked pass, one
/// segment at a time.
#[test]
fn a_backlog_uploads_ahead_of_the_publication_lock() {
    let (state, s3, ns) = writer_with_backlog(6);
    assert_eq!(unsynced(&state, &ns), 6);
    let lock = state.publication_lock(&ns);
    let held = lock.lock().unwrap();
    let uploader = {
        let (state, ns) = (Arc::clone(&state), ns.clone());
        std::thread::spawn(move || state.upload_ahead(&ns, true))
    };
    let start = Instant::now();
    while !uploader.is_finished() {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "uploading ahead waited for the publication lock"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    uploader.join().unwrap();
    assert_eq!(unsynced(&state, &ns), 0, "uploaded while the lock was held");
    assert!(
        state
            .controller
            .lock()
            .unwrap()
            .manifest_cloned(&ns)
            .is_none(),
        "nothing is committed without the lock"
    );
    assert!(
        state.publication_lag.rate(&ns).is_some(),
        "upload rate measured"
    );
    drop(held);

    let uploads_before = s3.puts.lock().unwrap().len();
    state.publish_namespace(&ns).unwrap();
    let committed = state
        .controller
        .lock()
        .unwrap()
        .manifest_cloned(&ns)
        .unwrap();
    assert_eq!(committed.segments.len(), 6);
    assert_eq!(
        s3.puts.lock().unwrap().len(),
        uploads_before,
        "the publication re-uploaded segments already durable"
    );
    assert_committed_once_after_files(&s3, &committed);
    assert!(!state.publication_behind(&ns));
}

/// A publication whose snapshot names a segment another thread is still
/// uploading waits for that upload instead of uploading it again, and does
/// not commit the manifest until it is durable.
#[test]
fn a_publication_waits_for_a_segment_uploading_ahead_and_never_commits_it_early() {
    let (state, s3, ns) = writer_with_backlog(3);
    let slow = state.indexer.manifest_cloned(&ns).unwrap().segments[1]
        .segment_id
        .0
        .clone();
    s3.hold_puts(&format!("{slow}/_COMMIT"));
    let ahead = {
        let (state, ns) = (Arc::clone(&state), ns.clone());
        std::thread::spawn(move || state.upload_ahead(&ns, true))
    };
    // The other two segments land; the held one is claimed and in flight.
    let start = Instant::now();
    while unsynced(&state, &ns) > 1 {
        assert!(start.elapsed() < Duration::from_secs(20), "uploads stalled");
        std::thread::sleep(Duration::from_millis(10));
    }
    let publisher = {
        let (state, ns) = (Arc::clone(&state), ns.clone());
        std::thread::spawn(move || state.publish_namespace(&ns))
    };
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        !publisher.is_finished(),
        "published past a segment not yet durable"
    );
    assert!(
        state
            .controller
            .lock()
            .unwrap()
            .manifest_cloned(&ns)
            .is_none(),
        "a manifest named a segment whose _COMMIT has not landed"
    );
    s3.release_puts();
    ahead.join().unwrap();
    publisher.join().unwrap().unwrap();
    let committed = state
        .controller
        .lock()
        .unwrap()
        .manifest_cloned(&ns)
        .unwrap();
    assert_eq!(committed.segments.len(), 3);
    assert_committed_once_after_files(&s3, &committed);
}

/// A segment whose upload failed ahead of the publication is uploaded by
/// the publication itself: the error is not lost, and the manifest still
/// never names a segment that is not durable.
#[test]
fn a_failed_upload_ahead_is_retried_by_the_publication() {
    let (state, s3, ns) = writer_with_backlog(2);
    // A required file missing locally fails that segment's upload.
    let manifest = state.indexer.manifest_cloned(&ns).unwrap();
    let broken = manifest.segment_dir(&state.data_dir, &ns, &manifest.segments[0].segment_id);
    let footer = broken.join("footer.json");
    let saved = fs::read(&footer).unwrap();
    fs::remove_file(&footer).unwrap();
    state.upload_ahead(&ns, true);
    assert_eq!(unsynced(&state, &ns), 1, "the healthy segment uploaded");
    assert!(
        state.publish_namespace(&ns).is_err(),
        "published a broken segment"
    );
    assert!(state
        .controller
        .lock()
        .unwrap()
        .manifest_cloned(&ns)
        .is_none());
    fs::write(&footer, saved).unwrap();
    state.publish_namespace(&ns).unwrap();
    let committed = state
        .controller
        .lock()
        .unwrap()
        .manifest_cloned(&ns)
        .unwrap();
    assert_eq!(committed.segments.len(), 2);
    assert_committed_once_after_files(&s3, &committed);
}
