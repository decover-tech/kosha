//! Lazy per-namespace deletion data (#858): boot installs manifests
//! without reading a deletion object, and the first use reads the
//! namespace's one snapshot, shared by concurrent first requests.

use super::doc_store_fallback_tests::{temp_dir, FakeS3};
use super::tests::SharedManifestStore;
use super::*;
use kosha_core::{Document, DocumentId, Field};

fn node(s3: &FakeS3, dir: PathBuf, control: &SharedManifestStore) -> Arc<AppState> {
    Arc::new_cyclic(|weak| {
        let mut state = s3.attach(AppState::with_options(
            dir,
            StateOptions {
                role: Some(role::Role::Standalone),
                control_store: Some(Box::new(control.clone())),
                ..Default::default()
            },
        ));
        state.wire_self_ref(weak);
        state
    })
}

fn index(state: &AppState, ns: &NamespaceId, ids: &[&str]) {
    let docs = ids
        .iter()
        .map(|id| Document {
            id: DocumentId((*id).into()),
            fields: vec![Field::text("text", "survivor"), Field::keyword("id", *id)],
        })
        .collect();
    state.indexer.index_documents(ns.clone(), docs).unwrap();
    state.indexer.flush_namespace(ns).unwrap();
}

fn deletion_reads(s3: &FakeS3) -> (usize, usize) {
    let gets = s3.gets.lock().unwrap();
    (
        gets.iter().filter(|k| k.ends_with(".snapshot")).count(),
        gets.iter().filter(|k| k.ends_with(".roaring")).count(),
    )
}

/// Drop the local copies of deletion objects, so loading them takes S3.
fn forget_local_deletes(dir: &std::path::Path) {
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            forget_local_deletes(&path);
        } else if path
            .extension()
            .is_some_and(|e| e == "roaring" || e == "snapshot")
        {
            std::fs::remove_file(path).unwrap();
        }
    }
}

fn hits(state: &AppState, ns: &NamespaceId) -> String {
    let body = format!(r#"{{"namespace":"{}","query_text":"survivor"}}"#, ns.0);
    handle_search_post(body.as_bytes(), state)
}

#[test]
fn boot_reads_no_deletes_and_first_searches_share_one_snapshot_read() {
    let s3 = FakeS3::start(temp_dir("lazy-deletes-bucket"));
    let dir = temp_dir("lazy-deletes");
    let control = SharedManifestStore::new(Arc::new(Mutex::new(kosha_control::Controller::new())));
    let ns = NamespaceId("t/lazy".into());
    {
        let first = node(&s3, dir.clone(), &control);
        drop(first.ensure_writable(&ns).unwrap());
        index(&first, &ns, &["a", "b", "c"]);
        index(&first, &ns, &["d", "e"]);
        for id in ["b", "e"] {
            let body = format!(
                r#"{{"namespace":"{}","filter":{{"term":{{"id":"{id}"}}}}}}"#,
                ns.0
            );
            let reply = handle_delete(body.as_bytes(), &first);
            assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");
        }
        first.publish_namespace(&ns).unwrap();
    }
    let manifest = control.manifest_cloned(&ns).unwrap();
    assert_eq!(manifest.deletion_vectors.len(), 2);
    let snapshot = manifest
        .deletion_snapshot
        .clone()
        .expect("published with a snapshot");
    assert!(s3.root.join(snapshot.path(&ns).unwrap()).is_file());

    // A restart: deletion data is read through S3 either way.
    forget_local_deletes(&dir);
    s3.gets.lock().unwrap().clear();
    let second = node(&s3, dir, &control);
    assert_eq!(deletion_reads(&s3), (0, 0), "boot reads no deletion object");
    assert!(second.indexer.deletes_pending(&ns));
    let replies: Vec<String> = std::thread::scope(|scope| {
        let searches: Vec<_> = (0..8).map(|_| scope.spawn(|| hits(&second, &ns))).collect();
        searches.into_iter().map(|s| s.join().unwrap()).collect()
    });
    for reply in &replies {
        assert!(reply.contains("\"total_hits\":3"), "{reply}");
    }
    assert_eq!(
        deletion_reads(&s3),
        (1, 0),
        "one snapshot read, no bitmap reads"
    );
    assert!(!second.indexer.deletes_pending(&ns));
    assert_eq!(second.indexer.deletes_loads(), 1);
    assert_eq!(
        second.metrics.deletion_load_counts(),
        (2, 0, 1),
        "(from snapshot, read on their own, loads)"
    );

    // The next publish keeps the deletes and re-uploads none of them.
    s3.puts.lock().unwrap().clear();
    index(&second, &ns, &["f"]);
    second.publish_namespace(&ns).unwrap();
    assert!(hits(&second, &ns).contains("\"total_hits\":4"));
    let republished = control.manifest_cloned(&ns).unwrap();
    assert_eq!(republished.deletion_vectors, manifest.deletion_vectors);
    assert_eq!(republished.deletion_snapshot, manifest.deletion_snapshot);
    assert!(
        !s3.puts
            .lock()
            .unwrap()
            .iter()
            .any(|k| k.ends_with(".roaring") || k.ends_with(".snapshot")),
        "{:?}",
        s3.puts.lock().unwrap()
    );
}

/// The first write to an unloaded namespace loads its deletes before it
/// applies, so a delete is never resurrected; a manifest without a
/// snapshot (written before #858) loads from its bitmaps.
#[test]
fn a_first_write_loads_the_deletes_and_old_manifests_fall_back_to_bitmaps() {
    let s3 = FakeS3::start(temp_dir("lazy-write-bucket"));
    let dir = temp_dir("lazy-write");
    let control = SharedManifestStore::new(Arc::new(Mutex::new(kosha_control::Controller::new())));
    let ns = NamespaceId("t/lazy-write".into());
    {
        let first = node(&s3, dir.clone(), &control);
        drop(first.ensure_writable(&ns).unwrap());
        index(&first, &ns, &["a", "b", "c"]);
        let body = format!(
            r#"{{"namespace":"{}","filter":{{"term":{{"id":"b"}}}}}}"#,
            ns.0
        );
        assert!(handle_delete(body.as_bytes(), &first).starts_with("HTTP/1.1 200"));
        first.publish_namespace(&ns).unwrap();
    }
    // As a pre-#858 writer would have published it.
    let mut old = control.manifest_cloned(&ns).unwrap();
    let path = old.deletion_snapshot.take().unwrap().path(&ns).unwrap();
    std::fs::remove_file(s3.root.join(path)).unwrap();
    old.version += 1;
    let expected = old.version - 1;
    control
        .clone()
        .compare_and_swap_manifest(&ns, expected, old)
        .unwrap();

    forget_local_deletes(&dir);
    s3.gets.lock().unwrap().clear();
    let second = node(&s3, dir, &control);
    assert!(second.indexer.deletes_pending(&ns));
    drop(second.ensure_writable(&ns).unwrap());
    assert_eq!(deletion_reads(&s3), (0, 1), "the old manifest's one bitmap");
    assert_eq!(second.metrics.deletion_load_counts(), (0, 1, 1));
    index(&second, &ns, &["d"]);
    second.publish_namespace(&ns).unwrap();
    assert!(hits(&second, &ns).contains("\"total_hits\":3"));
    let republished = control.manifest_cloned(&ns).unwrap();
    assert_eq!(republished.deletion_vectors.len(), 1, "the delete survives");
    assert!(republished.deletion_snapshot.is_some());
}

/// A snapshot that cannot be decoded costs only the per-bitmap reads: the
/// load falls back to each bitmap's own object and keeps every delete.
#[test]
fn a_corrupt_snapshot_falls_back_to_each_bitmap() {
    let s3 = FakeS3::start(temp_dir("lazy-corrupt-bucket"));
    let dir = temp_dir("lazy-corrupt");
    let control = SharedManifestStore::new(Arc::new(Mutex::new(kosha_control::Controller::new())));
    let ns = NamespaceId("t/lazy-corrupt".into());
    {
        let first = node(&s3, dir.clone(), &control);
        drop(first.ensure_writable(&ns).unwrap());
        index(&first, &ns, &["a", "b", "c"]);
        index(&first, &ns, &["d", "e"]);
        for id in ["b", "e"] {
            let body = format!(
                r#"{{"namespace":"{}","filter":{{"term":{{"id":"{id}"}}}}}}"#,
                ns.0
            );
            assert!(handle_delete(body.as_bytes(), &first).starts_with("HTTP/1.1 200"));
        }
        first.publish_namespace(&ns).unwrap();
    }
    let manifest = control.manifest_cloned(&ns).unwrap();
    let path = manifest
        .deletion_snapshot
        .clone()
        .unwrap()
        .path(&ns)
        .unwrap();
    std::fs::write(s3.root.join(path), b"not a snapshot").unwrap();

    forget_local_deletes(&dir);
    s3.gets.lock().unwrap().clear();
    let second = node(&s3, dir, &control);
    assert!(hits(&second, &ns).contains("\"total_hits\":3"));
    assert_eq!(
        deletion_reads(&s3),
        (1, 2),
        "the snapshot, then each bitmap"
    );
    assert_eq!(second.metrics.deletion_load_counts(), (0, 2, 1));
}
