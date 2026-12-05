//! Split mode (#254): an indexer commits the ingest's WAL records while
//! the ingest still holds them somewhere other than its buffer, which
//! the adoption's trim (#853) cannot see:
//!
//! - in a flush round that has taken them out of the buffer
//!   (`flush.snapshot_taken`), which then succeeds or fails;
//! - durable in the WAL but not applied to the buffer yet
//!   (`wal.append.after_fsync`).
//!
//! Each test adopts the indexer's commit at that seam, in-process, and
//! checks the ingest neither publishes a second copy nor keeps counting
//! the committed documents as unindexed.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use kosha_core::{Document, DocumentId, Field, Manifest, NamespaceId};
use kosha_write::{Indexer, RebaseOutcome};

/// Failpoints are process-wide: one scenario at a time.
static SERIAL: Mutex<()> = Mutex::new(());

fn temp(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("kosha-{name}-{}", uuid::Uuid::new_v4()))
}

fn doc(id: &str) -> Document {
    Document {
        id: DocumentId(id.into()),
        fields: vec![Field::text("text", id)],
    }
}

fn publish(idx: &Indexer, ns: &NamespaceId) -> Manifest {
    let (_, manifest) = idx.prepare_publication(ns).unwrap().unwrap();
    idx.acknowledge_manifest(ns, &manifest).unwrap();
    manifest
}

/// Every live document id of `manifest`, sorted.
fn live_ids(dir: &Path, ns: &NamespaceId, manifest: &Manifest) -> Vec<String> {
    // A published manifest carries its deletes as deletion vectors.
    let mut manifest = manifest.clone();
    kosha_core::deletes::hydrate(&mut manifest, |segment, vector| {
        Ok(std::fs::read(dir.join(vector.path(ns, segment)?))?)
    })
    .unwrap();
    let manifest = &manifest;
    let mut ids: Vec<String> = manifest
        .segments
        .iter()
        .flat_map(|entry| {
            let dead = manifest.tombstones.get(&entry.segment_id);
            kosha_segment::SegmentReader::open(manifest.segment_dir(dir, ns, &entry.segment_id))
                .unwrap()
                .iter_doc_records()
                .map(|r| r.unwrap())
                .filter(|r| !dead.is_some_and(|d| d.contains(&r.doc_seq)))
                .map(|r| r.doc_id.0)
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort();
    ids
}

/// An indexer commits the ingest's WAL records of `ns` through the
/// highest durable one, stamped with the ingest's origin; its segments
/// are copied into the ingest's data dir (what hydration would do).
fn commit_by_indexer(
    ingest_dir: &Path,
    indexer: &Indexer,
    indexer_dir: &Path,
    ns: &NamespaceId,
    origin: &str,
) -> Manifest {
    let records: Vec<_> = kosha_write::wal::WalWriter::recover_sequenced(&ingest_dir.join("_wal"))
        .unwrap()
        .into_iter()
        .filter(|(_, record)| &record.namespace == ns)
        .collect();
    assert!(indexer.index_wal_records(ns, origin, &records).unwrap());
    let committed = publish(indexer, ns);
    copy_tree(&indexer_dir.join(&ns.0), &ingest_dir.join(&ns.0));
    committed
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let path = entry.unwrap().path();
        let target = to.join(path.file_name().unwrap());
        if path.is_dir() {
            copy_tree(&path, &target);
        } else {
            std::fs::copy(&path, &target).unwrap();
        }
    }
}

/// Run `action` the first time `seam` is reached on this thread while
/// armed.
fn at_seam(seam: &'static str, action: impl FnOnce() + Send + 'static) -> Arc<AtomicBool> {
    let fired = Arc::new(AtomicBool::new(false));
    let action = Mutex::new(Some(action));
    let me = std::thread::current().id();
    let flag = Arc::clone(&fired);
    fail::cfg_callback(seam, move || {
        if std::thread::current().id() != me {
            return;
        }
        // Taken before running: the action's own flushes (the indexer's)
        // reach the same seam on this thread.
        let action = action.lock().unwrap().take();
        if let Some(action) = action {
            action();
            flag.store(true, Ordering::SeqCst);
        }
    })
    .unwrap();
    fired
}

struct Split {
    dir: PathBuf,
    indexer_dir: PathBuf,
    ns: NamespaceId,
    ingest: Arc<Indexer>,
    indexer: Arc<Indexer>,
    origin: String,
}

impl Split {
    fn new(name: &str) -> Self {
        Self::with_buffered_upserts(name, false)
    }

    fn with_buffered_upserts(name: &str, buffered_upserts: bool) -> Self {
        let dir = temp(name);
        let indexer_dir = temp(&format!("{name}-idx"));
        let ns = NamespaceId("ns".into());
        let ingest = Arc::new(
            Indexer::new(dir.clone())
                .with_flush_threshold(1000)
                .with_buffered_upserts(buffered_upserts),
        );
        let origin = ingest.wal_origin_for(&ns).to_owned();
        let indexer = Arc::new(Indexer::new(indexer_dir.clone()));
        Self {
            dir,
            indexer_dir,
            ns,
            ingest,
            indexer,
            origin,
        }
    }

    /// The indexer commits everything durable; the ingest adopts it.
    fn adopt(&self) -> impl FnOnce() + Send + 'static {
        let (dir, indexer_dir) = (self.dir.clone(), self.indexer_dir.clone());
        let (ns, origin) = (self.ns.clone(), self.origin.clone());
        let (ingest, indexer) = (Arc::clone(&self.ingest), Arc::clone(&self.indexer));
        move || {
            let committed = commit_by_indexer(&dir, &indexer, &indexer_dir, &ns, &origin);
            assert_eq!(
                ingest.rebase_onto(&ns, committed).unwrap(),
                RebaseOutcome::Adopted
            );
        }
    }

    fn live(&self) -> Vec<String> {
        live_ids(&self.dir, &self.ns, &publish(&self.ingest, &self.ns))
    }
}

impl Drop for Split {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
        let _ = std::fs::remove_dir_all(&self.indexer_dir);
    }
}

/// The refresher adopts the indexer's commit of `a` and `b` while a flush
/// round that took them is writing its segment: the round's segment
/// must not publish them a second time.
#[test]
fn adoption_during_a_flush_round_publishes_no_second_copy() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scenario = fail::FailScenario::setup();
    let split = Split::new("split-midflush");
    for id in ["a", "b"] {
        split
            .ingest
            .index_documents(split.ns.clone(), vec![doc(id)])
            .unwrap();
    }
    let fired = at_seam("flush.snapshot_taken", split.adopt());
    split.ingest.flush_namespace(&split.ns).unwrap();
    assert!(fired.load(Ordering::SeqCst));
    scenario.teardown();
    assert_eq!(split.live(), ["a", "b"]);
    assert_eq!(split.ingest.unindexed_usage(&split.ns).0, 0);
}

/// Same adoption, but the round then fails to write its segment and puts
/// its documents back: the indexer has committed them, so they must not
/// return to the buffer (counted as unindexed, flushed again later).
#[test]
fn failed_flush_round_restores_nothing_the_adoption_covered() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scenario = fail::FailScenario::setup();
    let split = Split::new("split-failedflush");
    for id in ["a", "b"] {
        split
            .ingest
            .index_documents(split.ns.clone(), vec![doc(id)])
            .unwrap();
    }
    let adopt = split.adopt();
    // Replace the namespace directory with a file once adopted, so the
    // round cannot create its segment directory (fails for root too).
    let ns_dir = split.dir.join(&split.ns.0);
    let aside = split.dir.join("ns-aside");
    let (from, to) = (ns_dir.clone(), aside.clone());
    let fired = at_seam("flush.snapshot_taken", move || {
        adopt();
        std::fs::rename(&from, &to).unwrap();
        std::fs::write(&from, b"not a directory").unwrap();
    });
    assert!(split.ingest.flush_namespace(&split.ns).is_err());
    assert!(fired.load(Ordering::SeqCst));
    scenario.teardown();
    std::fs::remove_file(&ns_dir).unwrap();
    std::fs::rename(&aside, &ns_dir).unwrap();
    assert_eq!(
        split.ingest.unindexed_usage(&split.ns).0,
        0,
        "the failed round restored documents the indexer committed"
    );
    split.ingest.flush_namespace(&split.ns).unwrap();
    assert_eq!(split.live(), ["a", "b"]);
}

/// A write's WAL record is durable and the indexer commits it and the
/// ingest adopts that commit before the write reaches the buffer: it must
/// not be buffered at a position the adopted checkpoint already covers.
/// Buffered upserts on (as split mode runs them): the write's id is in
/// the adopted segments now, so with them off it would take the
/// synchronous upsert path instead, which builds a segment of its own.
#[test]
fn write_adopted_before_it_is_applied_is_not_buffered() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scenario = fail::FailScenario::setup();
    let split = Split::with_buffered_upserts("split-apply", true);
    let fired = at_seam("wal.append.after_fsync", split.adopt());
    split
        .ingest
        .index_documents(split.ns.clone(), vec![doc("a")])
        .unwrap();
    assert!(fired.load(Ordering::SeqCst));
    scenario.teardown();
    assert_eq!(
        split.ingest.unindexed_usage(&split.ns).0,
        0,
        "the write is buffered though the adopted commit covers it"
    );
    split.ingest.flush_namespace(&split.ns).unwrap();
    assert_eq!(split.live(), ["a"]);
}

/// An adoption that goes back: after the indexer's commit covers the
/// in-flight write, an admin import installs a version that commits none
/// of this writer's stream (here an empty one). The write is no longer in
/// the namespace's manifest, so it must be buffered and published, not
/// skipped against the checkpoint of the version the import replaced.
#[test]
fn import_of_a_lower_checkpoint_stops_skipping_writes_it_does_not_hold() {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let scenario = fail::FailScenario::setup();
    let split = Split::with_buffered_upserts("split-import", true);
    let adopt = split.adopt();
    let (ingest, ns) = (Arc::clone(&split.ingest), split.ns.clone());
    let fired = at_seam("wal.append.after_fsync", move || {
        adopt();
        let version = ingest.manifest_cloned(&ns).unwrap().version;
        ingest.restore_manifest(ns.clone(), Manifest::empty(version + 10));
    });
    split
        .ingest
        .index_documents(split.ns.clone(), vec![doc("a")])
        .unwrap();
    assert!(fired.load(Ordering::SeqCst));
    scenario.teardown();
    assert_eq!(
        split.ingest.unindexed_usage(&split.ns).0,
        1,
        "the write was skipped though the installed manifest does not hold it"
    );
    split.ingest.flush_namespace(&split.ns).unwrap();
    assert_eq!(split.live(), ["a"]);
}
