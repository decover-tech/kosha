//! Boot-time durability from the pending-upload journal (#857), against
//! the fake bucket of `doc_store_fallback_tests`.

use super::doc_store_fallback_tests::{temp_dir, FakeS3};
use super::*;
use kosha_core::{Document, DocumentId, Field};

fn writer(tag: &str) -> (FakeS3, Arc<AppState>, NamespaceId) {
    let s3 = FakeS3::start(temp_dir(&format!("{tag}-bucket")));
    let state = Arc::new(s3.attach(AppState::with_options(
        temp_dir(tag),
        StateOptions {
            role: Some(role::Role::Standalone),
            ..Default::default()
        },
    )));
    let ns = NamespaceId(tag.into());
    state.ensure_writable(&ns).unwrap();
    (s3, state, ns)
}

fn flush(state: &AppState, ns: &NamespaceId, round: usize) {
    let docs = (0..5)
        .map(|i| Document {
            id: DocumentId(format!("r{round}-d{i}")),
            fields: vec![Field::text("text", format!("round{round} doc{i}"))],
        })
        .collect();
    state.indexer.index_documents(ns.clone(), docs).unwrap();
    state.indexer.flush_namespace(ns).unwrap();
}

/// `ns`'s committed segments: their `synced_segments` key and directory.
fn boot_segments(state: &AppState, ns: &NamespaceId) -> Vec<(SyncedKey, String)> {
    let manifest = state.indexer.manifest_cloned(ns).unwrap();
    manifest
        .segments
        .iter()
        .map(|e| {
            (
                synced_key(&manifest, ns, &e.segment_id),
                manifest.segment_rel_dir(ns, &e.segment_id),
            )
        })
        .collect()
}

type SyncedKey = (NamespaceId, kosha_core::SegmentId);

/// The boot restore of `ns` on a writer, journal-only or `full`.
fn boot(state: &AppState, ns: &NamespaceId, full: bool) -> boot_restore::Restored {
    let manifest = state.indexer.manifest_cloned(ns).unwrap();
    boot_restore::BootRestore {
        data_dir: &state.data_dir,
        s3: state.s3_storage.as_ref(),
        reconcile: true,
        journal: &pending_uploads::PendingUploads::new(&state.data_dir),
        full,
        concurrency: 1,
    }
    .run(vec![(ns.clone(), manifest)])
}

fn s3_requests(s3: &FakeS3) -> usize {
    s3.gets.lock().unwrap().len() + s3.lists.lock().unwrap().len() + s3.puts.lock().unwrap().len()
}

fn committed_in_bucket(s3: &FakeS3, rel: &str) -> bool {
    s3.root
        .join(rel)
        .join(segment_commit::COMMIT_FILE)
        .is_file()
}

#[test]
fn boot_durability_sweep_values() {
    for (value, want) in [
        (None, BootDurabilitySweep::Journal),
        (Some(""), BootDurabilitySweep::Journal),
        (Some("journal"), BootDurabilitySweep::Journal),
        (Some("full"), BootDurabilitySweep::Full),
        (Some(" background "), BootDurabilitySweep::Background),
    ] {
        assert_eq!(BootDurabilitySweep::parse(value), Ok(want), "{value:?}");
    }
    assert!(BootDurabilitySweep::parse(Some("all")).is_err());
}

/// An upload records its segments before it starts and clears them as
/// each `_COMMIT` lands, so a published namespace leaves nothing behind.
#[test]
fn an_upload_is_journaled_until_its_commit_lands() {
    let (s3, state, ns) = writer("journal-publish");
    flush(&state, &ns, 0);
    flush(&state, &ns, 1);
    let journal = pending_uploads::PendingUploads::new(&state.data_dir);
    s3.hold_puts(segment_commit::COMMIT_FILE);
    let publisher = {
        let (state, ns) = (Arc::clone(&state), ns.clone());
        std::thread::spawn(move || state.publish_namespace(&ns))
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while journal.entries().len() < 2 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let pending: Vec<_> = journal.entries().into_iter().map(|e| e.segment).collect();
    s3.release_puts();
    publisher.join().unwrap().unwrap();
    let manifest = state.indexer.manifest_cloned(&ns).unwrap();
    let mut segments: Vec<_> = manifest
        .segments
        .iter()
        .map(|e| e.segment_id.clone())
        .collect();
    segments.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        pending, segments,
        "journaled while the upload was in flight"
    );
    assert!(
        journal.entries().is_empty(),
        "a normal publish empties the journal"
    );
    for e in &manifest.segments {
        assert!(committed_in_bucket(
            &s3,
            &manifest.segment_rel_dir(&ns, &e.segment_id)
        ));
    }
}

/// With an empty journal, boot marks every committed segment synced
/// without a single S3 request; `full` still checks each one.
#[test]
fn a_clean_boot_makes_no_per_segment_s3_calls() {
    let (s3, state, ns) = writer("journal-clean");
    flush(&state, &ns, 0);
    flush(&state, &ns, 1);
    state.publish_namespace(&ns).unwrap();
    let keys: SyncedSegments = boot_segments(&state, &ns)
        .into_iter()
        .map(|(key, _)| key)
        .collect();
    let before = s3_requests(&s3);
    let restored = boot(&state, &ns, false);
    assert_eq!(restored.reconciled_missing, 0);
    assert_eq!(s3_requests(&s3), before, "no S3 request at boot");
    assert_eq!(restored.synced, keys, "every committed segment is synced");

    let lists = s3.lists.lock().unwrap().len();
    let restored = boot(&state, &ns, true);
    assert_eq!(
        s3.lists.lock().unwrap().len(),
        lists + keys.len(),
        "full checks each segment"
    );
    assert_eq!(restored.synced, keys);
}

/// A crash after a segment was built but before its upload committed
/// leaves its journal entry on disk; the next boot checks exactly that
/// segment, re-uploads it, and clears the entry. An entry no manifest
/// names is dropped without asking S3.
#[test]
fn a_crash_before_the_upload_committed_is_repaired_at_boot() {
    let (s3, state, ns) = writer("journal-crash");
    flush(&state, &ns, 0);
    flush(&state, &ns, 1);
    state.publish_namespace(&ns).unwrap();
    let segments = boot_segments(&state, &ns);
    let (lost_key, lost_rel) = segments[0].clone();
    std::fs::remove_dir_all(s3.root.join(&lost_rel)).unwrap();
    assert!(!committed_in_bucket(&s3, &lost_rel));
    let journal = pending_uploads::PendingUploads::new(&state.data_dir);
    journal
        .record(&[
            pending_uploads::PendingUpload {
                namespace: lost_key.0.clone(),
                segment: lost_key.1.clone(),
                rel_dir: lost_rel.clone(),
            },
            pending_uploads::PendingUpload {
                namespace: ns.clone(),
                segment: kosha_core::SegmentId("compacted-away".into()),
                rel_dir: format!("{}/compacted-away", ns.0),
            },
        ])
        .unwrap();
    // The process restarts: a new journal over the same directory.
    let journal = pending_uploads::PendingUploads::new(&state.data_dir);
    assert_eq!(
        journal.entries().len(),
        2,
        "the journal survives the restart"
    );
    let keys: SyncedSegments = segments.into_iter().map(|(key, _)| key).collect();
    let lists = s3.lists.lock().unwrap().len();
    let restored = boot(&state, &ns, false);
    assert_eq!(restored.reconciled_missing, 1);
    assert!(committed_in_bucket(&s3, &lost_rel), "re-uploaded");
    assert_eq!(
        s3.lists.lock().unwrap().len(),
        lists + 1,
        "only the journaled segment checked"
    );
    assert!(journal.entries().is_empty());
    assert_eq!(restored.synced, keys);
}
