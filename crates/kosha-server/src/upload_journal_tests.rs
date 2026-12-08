//! The confirmed-upload journal (#857) across real restarts: a writer on
//! the fake bucket of `doc_store_fallback_tests` publishes, its state is
//! dropped, and a new one boots over the same data dir, control plane and
//! bucket.

use super::doc_store_fallback_tests::{temp_dir, FakeS3};
use super::tests::{shared_store, SharedManifestStore};
use super::upload_journal::{self, Loaded, SweepMode};
use super::*;
use kosha_core::{Document, DocumentId, Field};
use std::collections::HashSet;
use std::fs;
use std::sync::atomic::Ordering;

const NS: &str = "journal/ns";

struct Node {
    dir: PathBuf,
    control: SharedManifestStore,
    s3: FakeS3,
}

impl Node {
    fn new() -> Self {
        Self {
            dir: temp_dir("upload-journal-node"),
            control: shared_store(),
            s3: FakeS3::start(temp_dir("upload-journal-bucket")),
        }
    }

    /// A writer over this node's dir, control plane and bucket, as after a
    /// restart.
    fn open(&self, sweep: SweepMode) -> AppState {
        AppState::with_options(
            self.dir.clone(),
            StateOptions {
                role: Some(role::Role::Standalone),
                control_store: Some(Box::new(self.control.clone())),
                s3_storage: Some(self.s3.storage(&self.dir)),
                durability_sweep: Some(sweep),
                ..Default::default()
            },
        )
    }

    /// GETs of a `_COMMIT` so far: one per durability probe of a segment
    /// listed in the bucket.
    fn commit_gets(&self) -> usize {
        self.s3
            .gets
            .lock()
            .unwrap()
            .iter()
            .filter(|key| key.ends_with(segment_commit::COMMIT_FILE))
            .count()
    }

    fn requests(&self) -> usize {
        self.s3.requests.load(Ordering::SeqCst)
    }

    /// Segment prefixes whose `_COMMIT` was PUT.
    fn committed_puts(&self) -> HashSet<String> {
        self.s3
            .puts
            .lock()
            .unwrap()
            .iter()
            .filter_map(|key| key.strip_suffix(&format!("/{}", segment_commit::COMMIT_FILE)))
            .map(str::to_string)
            .collect()
    }

    fn journal(&self, storage: &AppState) -> HashSet<upload_journal::Key> {
        let identity = storage.s3_storage.as_ref().unwrap().journal_identity();
        match upload_journal::load(&self.dir, &identity) {
            Loaded::Read { confirmed, .. } => confirmed,
            other => panic!("journal not readable: {other:?}"),
        }
    }
}

fn ns() -> NamespaceId {
    NamespaceId(NS.into())
}

/// Flush one segment of `count` documents.
fn flush(state: &AppState, round: usize, count: usize) {
    let docs = (0..count)
        .map(|i| Document {
            id: DocumentId(format!("r{round}-d{i}")),
            fields: vec![Field::text("text", format!("round{round} journal doc {i}"))],
        })
        .collect();
    state.indexer.index_documents(ns(), docs).unwrap();
    state.indexer.flush_namespace(&ns()).unwrap();
}

/// The segment keys and bucket prefixes of the committed manifest.
fn committed(node: &Node) -> Vec<(upload_journal::Key, String)> {
    let manifest = node.control.manifest_cloned(&ns()).expect("committed");
    manifest
        .segments
        .iter()
        .map(|e| {
            (
                synced_key(&manifest, &ns(), &e.segment_id),
                manifest.segment_rel_dir(&ns(), &e.segment_id),
            )
        })
        .collect()
}

fn synced(state: &AppState) -> HashSet<upload_journal::Key> {
    state.synced_segments.lock().unwrap().clone()
}

/// A writer that published cleanly restarts without probing a single
/// segment: the journal confirms them all, and they are synced (so
/// evictable) at once.
#[test]
fn a_restart_after_clean_publishes_probes_no_segment() {
    let node = Node::new();
    let first = node.open(SweepMode::Journal);
    drop(first.ensure_writable(&ns()).unwrap());
    for round in 0..3 {
        flush(&first, round, 5);
        first.publish_namespace(&ns()).unwrap();
    }
    let segments = committed(&node);
    assert_eq!(segments.len(), 3);
    let keys: HashSet<_> = segments.iter().map(|(k, _)| k.clone()).collect();
    assert_eq!(node.journal(&first), keys, "every upload is recorded");
    drop(first);

    let (gets, requests) = (node.commit_gets(), node.requests());
    let second = node.open(SweepMode::Journal);
    assert_eq!(node.commit_gets(), gets, "no segment probed");
    assert_eq!(node.requests(), requests, "no S3 request at boot");
    assert_eq!(synced(&second), keys);
    assert_eq!(node.journal(&second), keys, "rewritten at boot");

    // The opt-in full sweep still checks every one.
    drop(second);
    let gets = node.commit_gets();
    let third = node.open(SweepMode::Full);
    assert_eq!(node.commit_gets(), gets + 3);
    assert_eq!(synced(&third), keys);
}

/// The first boot of a binary with the journal (none on disk yet), or a
/// boot whose journal was deleted, checks every segment as before; the
/// boot after that checks none.
#[test]
fn a_missing_journal_falls_back_to_checking_every_segment() {
    let node = Node::new();
    let first = node.open(SweepMode::Journal);
    drop(first.ensure_writable(&ns()).unwrap());
    for round in 0..2 {
        flush(&first, round, 4);
    }
    first.publish_namespace(&ns()).unwrap();
    let keys: HashSet<_> = committed(&node).into_iter().map(|(k, _)| k).collect();
    drop(first);
    fs::remove_dir_all(node.dir.join(upload_journal::DIR)).unwrap();

    let gets = node.commit_gets();
    let second = node.open(SweepMode::Journal);
    assert_eq!(node.commit_gets(), gets + 2, "every segment checked");
    assert_eq!(synced(&second), keys);
    assert_eq!(node.journal(&second), keys, "the checks are recorded");
    drop(second);

    let gets = node.commit_gets();
    let third = node.open(SweepMode::Journal);
    assert_eq!(node.commit_gets(), gets);
    assert_eq!(synced(&third), keys);
}

/// A journal that is garbage, or was written against another object
/// store, is not trusted: every segment is checked, and the journal is
/// replaced.
#[test]
fn an_unreadable_or_foreign_journal_is_not_trusted() {
    let node = Node::new();
    let first = node.open(SweepMode::Journal);
    drop(first.ensure_writable(&ns()).unwrap());
    flush(&first, 0, 4);
    first.publish_namespace(&ns()).unwrap();
    let keys: HashSet<_> = committed(&node).into_iter().map(|(k, _)| k).collect();
    drop(first);

    let file = node.dir.join(upload_journal::DIR).join("confirmed-uploads");
    fs::write(&file, b"not a journal at all").unwrap();
    let gets = node.commit_gets();
    let second = node.open(SweepMode::Journal);
    assert_eq!(node.commit_gets(), gets + 1);
    assert_eq!(node.journal(&second), keys);
    drop(second);

    // Every key confirmed, but for another bucket.
    upload_journal::UploadJournal::create(&node.dir, "s3://another-bucket/", &keys).unwrap();
    let gets = node.commit_gets();
    let third = node.open(SweepMode::Journal);
    assert_eq!(node.commit_gets(), gets + 1);
    assert_eq!(node.journal(&third), keys);
}

/// A segment a committed manifest names but the journal does not confirm
/// (the writer died between its `_COMMIT` landing and the record, or the
/// record was torn off by a crash) is checked at boot; one that is not in
/// the bucket after all is re-uploaded from local disk. A torn record at
/// the journal's end costs only that check.
#[test]
fn an_unconfirmed_segment_is_checked_and_reuploaded_at_boot() {
    let node = Node::new();
    let first = node.open(SweepMode::Journal);
    drop(first.ensure_writable(&ns()).unwrap());
    for round in 0..3 {
        flush(&first, round, 5);
        first.publish_namespace(&ns()).unwrap();
    }
    let segments = committed(&node);
    let keys: HashSet<_> = segments.iter().map(|(k, _)| k.clone()).collect();
    let identity = first.s3_storage.as_ref().unwrap().journal_identity();
    drop(first);

    // The last segment's record never reached the journal, and its upload
    // is gone from the bucket (a protocol bug, or a copy lost): the
    // journal must not let it pass as durable.
    let (lost_key, lost_rel) = segments.last().unwrap().clone();
    let recorded: HashSet<_> = keys.iter().filter(|k| **k != lost_key).cloned().collect();
    upload_journal::UploadJournal::create(&node.dir, &identity, &recorded).unwrap();
    // A torn append after the last whole record.
    let file = node.dir.join(upload_journal::DIR).join("confirmed-uploads");
    let mut torn = fs::read(&file).unwrap();
    torn.extend_from_slice(&[40, 0, 0, 0, 1, 2, 3]);
    fs::write(&file, torn).unwrap();
    fs::remove_dir_all(node.s3.root.join(&lost_rel)).unwrap();
    node.s3.puts.lock().unwrap().clear();

    let second = node.open(SweepMode::Journal);
    assert_eq!(
        node.committed_puts(),
        HashSet::from([lost_rel.clone()]),
        "only the unconfirmed segment is re-uploaded"
    );
    assert!(node
        .s3
        .root
        .join(&lost_rel)
        .join(segment_commit::COMMIT_FILE)
        .is_file());
    assert_eq!(synced(&second), keys);
    assert_eq!(node.journal(&second), keys, "now confirmed");
}

/// A writer that flushed a segment but died before its upload confirmed
/// never records it: after the restart it is not synced, so the disk
/// cache never evicts its only copy.
#[test]
fn a_segment_whose_upload_never_confirmed_is_not_synced_after_a_restart() {
    let node = Node::new();
    let first = node.open(SweepMode::Journal);
    drop(first.ensure_writable(&ns()).unwrap());
    flush(&first, 0, 5);
    first.publish_namespace(&ns()).unwrap();
    let published: HashSet<_> = committed(&node).into_iter().map(|(k, _)| k).collect();
    flush(&first, 1, 5);
    // Its upload fails, so its publication does.
    node.s3.fail(
        "PUT",
        "",
        super::doc_store_fallback_tests::Fault::Status("403 Forbidden", "AccessDenied"),
        1_000,
    );
    assert!(first.publish_namespace(&ns()).is_err());
    let local = first.indexer.manifest_cloned(&ns()).unwrap();
    let unconfirmed: HashSet<_> = local
        .segments
        .iter()
        .map(|e| synced_key(&local, &ns(), &e.segment_id))
        .filter(|k| !published.contains(k))
        .collect();
    assert_eq!(unconfirmed.len(), 1);
    assert_eq!(node.journal(&first), published);
    // A process death: nothing runs on the way out.
    std::mem::forget(first);
    node.s3.clear_faults();

    let second = node.open(SweepMode::Journal);
    let synced = synced(&second);
    for key in &unconfirmed {
        assert!(!synced.contains(key), "{key:?} was never durable");
    }
    assert!(node.journal(&second).is_disjoint(&unconfirmed));
}
