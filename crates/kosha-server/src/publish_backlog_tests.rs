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
    drop(state.ensure_writable(&ns).unwrap());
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

/// Every file under `dir`.
fn files_under(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                out.extend(files_under(&path));
            } else {
                out.push(path);
            }
        }
    }
    out
}

/// Review of #831: a namespace deleted while a publication of it uploads
/// ahead of the publication lock. The delete holds that lock but the
/// upload does not, so before the upload gate the in-flight PUTs landed
/// after the delete erased the prefix, leaving objects (`doc_store.bin`,
/// `_COMMIT`, ...) under a namespace whose deletion record said
/// reclaimed. The erasure must wait for the upload, and nothing may be
/// left once both finish.
#[test]
fn no_segment_object_lands_under_a_namespace_after_its_delete() {
    let (state, s3, ns) = writer_with_backlog(2);
    let held = state.indexer.manifest_cloned(&ns).unwrap().segments[1]
        .segment_id
        .0
        .clone();
    s3.hold_puts(&format!("{held}/"));
    let publisher = {
        let (state, ns) = (Arc::clone(&state), ns.clone());
        std::thread::spawn(move || state.publish_namespace(&ns))
    };
    // Segment 0 lands; segment 1's files are in flight, held by the bucket.
    let start = Instant::now();
    while unsynced(&state, &ns) > 1 {
        assert!(start.elapsed() < Duration::from_secs(20), "uploads stalled");
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(200));
    let deleter = {
        let (state, ns) = (Arc::clone(&state), ns.clone());
        std::thread::spawn(move || {
            state
                .delete_namespace_recorded(&ns, None)
                .map(|deleted| deleted.storage_reclaimed)
        })
    };
    std::thread::sleep(Duration::from_millis(1500));
    let returned_mid_upload = deleter.is_finished();
    s3.release_puts();
    // The publication may fail or find the namespace gone; either is fine.
    let _ = publisher.join().unwrap();
    let reclaimed = deleter.join().unwrap();
    let left = files_under(&s3.root.join(NS));
    assert!(
        !returned_mid_upload,
        "the delete erased {NS}/ while a segment upload under it was in flight"
    );
    assert_eq!(
        reclaimed,
        Ok(true),
        "the deletion did not report its storage reclaimed"
    );
    assert!(
        left.is_empty(),
        "objects left under deleted {NS}/: {left:?}"
    );
}

/// Review of #831 (823fde44): deleting an unrelated namespace while a
/// publication of [`NS`] sits between taking its upload ticket (before its
/// snapshot) and uploading must not fail that publication. With one
/// process-wide epoch it failed, as a non-retryable 500, and a tenant
/// delete (one erasure per namespace) could fail long publications
/// repeatedly. Only an erasure covering the namespace's own prefix refuses
/// its upload. The window is opened directly (ticket, real delete, upload)
/// rather than with a failpoint, which the crash-point harness arms
/// concurrently.
#[test]
fn deleting_another_namespace_does_not_fail_a_publication() {
    let (state, s3, ns) = writer_with_backlog(1);
    let other = NamespaceId("unrelated".into());
    drop(state.ensure_writable(&other).unwrap());
    let doc = Document {
        id: DocumentId("x".into()),
        fields: vec![Field::text("text", "x")],
    };
    state
        .indexer
        .index_documents(other.clone(), vec![doc])
        .unwrap();
    state.indexer.flush_namespace(&other).unwrap();
    state.publish_namespace(&other).unwrap();

    let ticket = state.upload_gate.ticket();
    let manifest = state.indexer.manifest_cloned(&ns).unwrap();
    let deleted = state.delete_namespace_recorded(&other, None).unwrap();
    assert!(deleted.storage_reclaimed);
    state
        .sync_manifest_to_s3(&ns, &manifest, &ticket)
        .expect("an unrelated delete refused this namespace's upload");
    drop(ticket);
    state.publish_namespace(&ns).unwrap();
    let committed = state
        .controller
        .lock()
        .unwrap()
        .manifest_cloned(&ns)
        .unwrap();
    assert_eq!(committed.segments.len(), 1);
    assert_committed_once_after_files(&s3, &committed);
}

/// The refusal that remains, an erasure of the namespace's own prefix after
/// its publication's snapshot, is a conflict the caller may retry (409), not
/// a server error.
#[test]
fn an_upload_refused_for_its_own_erased_prefix_is_a_retryable_conflict() {
    let (state, _s3, ns) = writer_with_backlog(1);
    let ticket = state.upload_gate.ticket();
    let manifest = state.indexer.manifest_cloned(&ns).unwrap();
    drop(state.upload_gate.erase(NS));
    let error = state
        .sync_manifest_to_s3(&ns, &manifest, &ticket)
        .unwrap_err();
    assert!(
        matches!(error, KoshaError::ManifestConflict { .. }),
        "{error:?}"
    );
    let response = publication_error("publication failed", &error);
    assert!(response.starts_with("HTTP/1.1 409"), "{response}");
    assert!(response.contains("\"retryable\":true"), "{response}");
}

fn kms_storage_for_fake_s3(
    s3: &FakeS3,
    data_dir: &std::path::Path,
    lookup: impl Fn(&str) -> Result<Option<String>, KoshaError> + Send + Sync + 'static,
) -> s3_storage::S3Storage {
    let sse = s3_storage::SseConfig::from_lookup(|name| match name {
        "KOSHA_S3_SSE" => Some("aws:kms".into()),
        "KOSHA_S3_SSE_KMS_KEY_ID" => Some("arn:aws:kms:us-east-1:111122223333:key/default".into()),
        "KOSHA_S3_SSE_BUCKET_KEY" => Some("true".into()),
        _ => None,
    })
    .unwrap();
    let cfg = s3_storage::S3Config {
        gcs: false,
        bucket: "kosha-test".into(),
        prefix: String::new(),
        endpoint: Some(s3.endpoint().to_string()),
        force_path_style: true,
        access_key: Some("test".into()),
        secret_key: Some("test".into()),
        region: Some("us-east-1".into()),
        sse,
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut storage = rt
        .block_on(s3_storage::S3Storage::new(data_dir.to_path_buf(), cfg))
        .unwrap();
    storage.set_tenant_kms_key_lookup_for_test(lookup);
    storage
}

/// Regression for kosha-saas 0.9.0/0.9.1: a flush worker that panics while
/// publishing one namespace must not die or wedge the namespace's queue slot,
/// and other namespaces must keep publishing normally.
#[test]
fn flush_workers_survive_panic_and_keep_publishing_other_namespaces() {
    let s3 = FakeS3::start(temp_dir("panic-worker-bucket"));
    let mut state = AppState::new(temp_dir("panic-worker-writer"));
    let storage = kms_storage_for_fake_s3(&s3, &state.data_dir, |tenant| {
        if tenant == "boom" {
            panic!("injected publish panic");
        }
        Ok(None)
    });
    state.s3_storage = Some(storage);
    let state = Arc::new(state);
    state.spawn_flush_workers();

    let boom = NamespaceId("boom/ns".into());
    let ok = NamespaceId("ok/ns".into());
    for ns in [&boom, &ok] {
        drop(state.ensure_writable(ns).unwrap());
        state
            .indexer
            .index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId("d1".into()),
                    fields: vec![Field::text("text", "hello")],
                }],
            )
            .unwrap();
        state.indexer.flush_namespace(ns).unwrap();
    }

    // Trigger panics repeatedly (more than worker count) to verify workers
    // stay alive and clear `publishing` on unwind.
    for _ in 0..8 {
        state.flush_queue.push_publish(&boom);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !state.flush_queue.idle() {
            assert!(
                Instant::now() < deadline,
                "flush queue wedged after worker panic"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    // An unrelated namespace still publishes cleanly on the surviving workers.
    state.flush_queue.push_publish(&ok);
    let deadline = Instant::now() + Duration::from_secs(10);
    while state.publication_behind(&ok) || !state.flush_queue.idle() {
        assert!(
            Instant::now() < deadline,
            "surviving flush workers did not publish ok/ns"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        state
            .controller
            .lock()
            .unwrap()
            .manifest_cloned(&ok)
            .unwrap()
            .segments
            .len(),
        1
    );
}

/// Regression for kosha-saas 0.9.0 -> 0.9.1 rollout: a panic flushing one
/// namespace during graceful shutdown must not abort `finish_shutdown` before
/// other namespaces flush and `writer_leases.release_all` hands back leases.
#[test]
fn finish_shutdown_releases_writer_leases_even_when_a_flush_panics() {
    let s3 = FakeS3::start(temp_dir("panic-shutdown-bucket"));
    let mut state = AppState::new(temp_dir("panic-shutdown-writer"));
    let storage = kms_storage_for_fake_s3(&s3, &state.data_dir, |tenant| {
        if tenant == "boom" {
            panic!("injected shutdown publish panic");
        }
        Ok(None)
    });
    state.s3_storage = Some(storage);

    let boom = NamespaceId("boom/ns".into());
    let ok = NamespaceId("ok/ns".into());
    for ns in [&boom, &ok] {
        drop(state.ensure_writable(ns).unwrap());
        state
            .indexer
            .index_documents(
                ns.clone(),
                vec![Document {
                    id: DocumentId("d1".into()),
                    fields: vec![Field::text("text", "hello")],
                }],
            )
            .unwrap();
    }

    let report = finish_shutdown(&state, Instant::now() + Duration::from_secs(10));
    assert_eq!(report.flushed, 1, "ok/ns still flushed: {report:?}");
    assert_eq!(
        report.released, 2,
        "both writer leases released despite boom/ns panicking: {report:?}"
    );
    assert!(
        state.writer_leases.held_namespaces().is_empty(),
        "no held leases left after shutdown"
    );
    assert_eq!(
        state
            .controller
            .lock()
            .unwrap()
            .manifest_cloned(&ok)
            .unwrap()
            .segments
            .len(),
        1
    );
}

/// A delete by ids publishes after it lets go of the namespace's
/// conditional-write lock. While its publication waits (here behind the
/// publication lock another pass holds), the delete is already applied, the
/// lock is free for the next conditional write, replace or delete by ids,
/// and a plain upsert completes. Before (perf 12-18) the delete held the
/// lock through the whole publication: 73 % of its hold in the 12-19 repro.
#[test]
fn a_delete_by_ids_publishes_without_holding_the_conditional_write_lock() {
    let (state, _s3, ns) = writer_with_backlog(3);
    state.publish_namespace(&ns).unwrap();
    let version = state.indexer.manifest_version(&ns).unwrap();
    let publication = state.publication_lock(&ns);
    let held = publication.lock().unwrap();
    let deleter = {
        let (state, ns) = (Arc::clone(&state), ns.clone());
        std::thread::spawn(move || {
            delete_ids_in(&state, &ns, &ns, false, &[DocumentId("d0".into())], None)
        })
    };
    // Applied (the manifest moved), its publication waiting on the lock.
    let start = Instant::now();
    while state.indexer.manifest_version(&ns) == Some(version) {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "delete never applied"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        !deleter.is_finished(),
        "the delete waits for its publication"
    );
    // The conditional-write lock is free while the delete publishes.
    let conditional = conditional_write_mutex(&ns);
    let start = Instant::now();
    loop {
        if conditional.try_lock().is_ok() {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "the delete holds the conditional-write lock through its publication"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!deleter.is_finished());
    // A plain upsert to the namespace does not wait for the delete either.
    let upsert = {
        let (state, ns) = (Arc::clone(&state), ns.clone());
        std::thread::spawn(move || {
            index_into(
                &state,
                &ns,
                vec![Document {
                    id: DocumentId("u1".into()),
                    fields: vec![Field::text("text", "upserted while a delete publishes")],
                }],
            )
        })
    };
    let start = Instant::now();
    while !upsert.is_finished() {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "an upsert waited behind the delete's publication"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(upsert.join().unwrap().unwrap(), 1);
    assert!(!deleter.is_finished());
    drop(held);
    assert_eq!(deleter.join().unwrap().unwrap().0, 1);
    assert!(state
        .indexer
        .existing_ids(&ns, &[DocumentId("d0".into())])
        .map(|ids| ids.is_empty())
        .unwrap_or(true));
}
