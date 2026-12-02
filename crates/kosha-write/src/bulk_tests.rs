//! Shared WAL commits and the byte flush trigger (#785).
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Condvar, Mutex};
use std::time::{Duration, Instant};

use kosha_core::{Document, DocumentId, Field, KoshaError, NamespaceId};

use crate::wal::{self, WalStore};
use crate::Indexer;

/// A WAL store whose appends block while the gate is closed, take `delay`
/// each, and count how many group commits (files, or PUTs) they made.
#[derive(Debug)]
struct GatedWalStore {
    inner: wal::LocalWalStore,
    open: Mutex<bool>,
    changed: Condvar,
    appends: AtomicUsize,
    blocked: AtomicUsize,
    delay: Duration,
    fail_next: AtomicBool,
}

impl GatedWalStore {
    fn new(dir: PathBuf, open: bool, delay: Duration) -> Arc<Self> {
        std::fs::create_dir_all(&dir).unwrap();
        Arc::new(Self {
            inner: wal::LocalWalStore::new(dir),
            open: Mutex::new(open),
            changed: Condvar::new(),
            appends: AtomicUsize::new(0),
            blocked: AtomicUsize::new(0),
            delay,
            fail_next: AtomicBool::new(false),
        })
    }

    fn set_open(&self, open: bool) {
        *self.open.lock().unwrap() = open;
        self.changed.notify_all();
    }

    fn wait_blocked(&self) {
        let start = Instant::now();
        while self.blocked.load(Ordering::SeqCst) == 0 {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "no append started"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn appends(&self) -> usize {
        self.appends.load(Ordering::SeqCst)
    }
}

impl WalStore for GatedWalStore {
    fn append_batch(&self, first_lsn: u64, bytes: &[u8]) -> Result<(), KoshaError> {
        self.blocked.fetch_add(1, Ordering::SeqCst);
        drop(
            self.changed
                .wait_while(self.open.lock().unwrap(), |open| !*open)
                .unwrap(),
        );
        std::thread::sleep(self.delay);
        self.blocked.fetch_sub(1, Ordering::SeqCst);
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err(std::io::Error::other("injected WAL commit failure").into());
        }
        self.appends.fetch_add(1, Ordering::SeqCst);
        self.inner.append_batch(first_lsn, bytes)
    }
    fn list(&self) -> Result<Vec<u64>, KoshaError> {
        self.inner.list()
    }
    fn read(&self, first_lsn: u64) -> Result<Vec<u8>, KoshaError> {
        self.inner.read(first_lsn)
    }
    fn delete(&self, first_lsns: &[u64]) -> Result<(), KoshaError> {
        self.inner.delete(first_lsns)
    }
    fn truncate_torn_tail(&self, first_lsn: u64, len: usize) -> Result<(), KoshaError> {
        self.inner.truncate_torn_tail(first_lsn, len)
    }
    fn read_meta(&self, name: &str) -> Result<Option<Vec<u8>>, KoshaError> {
        self.inner.read_meta(name)
    }
    fn write_meta(&self, name: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        self.inner.write_meta(name, bytes)
    }
}

fn temp_dir(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("kosha-bulk-{name}-{}", uuid::Uuid::new_v4()))
}

fn doc(id: &str, text: &str) -> Document {
    Document {
        id: DocumentId(id.into()),
        fields: vec![Field::text("text", text)],
    }
}

/// Every unindexed document of `ns`: id -> text.
fn tail(idx: &Indexer, ns: &NamespaceId) -> HashMap<String, String> {
    idx.unindexed_tail(ns, None, None)
        .unwrap()
        .map(|tail| {
            tail.documents
                .into_iter()
                .map(|doc| (doc.id.0, doc.fields[0].value.clone()))
                .collect()
        })
        .unwrap_or_default()
}

/// Concurrent writers to ONE namespace share a WAL group commit instead of
/// taking turns at a full commit each, and every write is acknowledged and
/// buffered.
#[test]
fn concurrent_writes_to_one_namespace_share_wal_commits() {
    let dir = temp_dir("share");
    let store = GatedWalStore::new(dir.join("wal"), true, Duration::from_millis(150));
    let idx = Arc::new(
        Indexer::with_wal_store(dir.join("data"), store.clone())
            .unwrap()
            .with_flush_threshold(usize::MAX),
    );
    let ns = NamespaceId("t/bulk".into());
    let writers = 8;
    let barrier = Arc::new(Barrier::new(writers));
    let handles: Vec<_> = (0..writers)
        .map(|w| {
            let (idx, ns, barrier) = (idx.clone(), ns.clone(), barrier.clone());
            std::thread::spawn(move || {
                barrier.wait();
                idx.index_documents(ns, vec![doc(&format!("d{w}"), "x")])
                    .unwrap()
            })
        })
        .collect();
    for handle in handles {
        assert_eq!(handle.join().unwrap(), 1);
    }
    // Serialized on the namespace, 8 writes took 8 commits. Shared, the
    // first may go alone and the rest ride the next one or two.
    assert!(store.appends() <= 3, "{} commits", store.appends());
    assert_eq!(idx.pending_doc_count(&ns), writers);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Releasing `writes` during the commit must not acknowledge or expose a
/// write before it is durable; a failed commit leaves nothing of its write
/// behind and does not wedge the namespace.
#[test]
fn write_is_neither_acked_nor_visible_before_its_wal_commit() {
    let dir = temp_dir("durable");
    let store = GatedWalStore::new(dir.join("wal"), false, Duration::ZERO);
    let idx = Arc::new(Indexer::with_wal_store(dir.join("data"), store.clone()).unwrap());
    let ns = NamespaceId("t/durable".into());
    let acked = Arc::new(AtomicBool::new(false));
    let first = {
        let (idx, ns, acked) = (idx.clone(), ns.clone(), acked.clone());
        std::thread::spawn(move || {
            let result = idx.index_documents(ns, vec![doc("a", "one")]);
            acked.store(true, Ordering::SeqCst);
            result
        })
    };
    store.wait_blocked();
    // A second write is queued while the first commit is in flight: it is
    // not stuck behind the first on the namespace's write lock.
    let second = {
        let (idx, ns) = (idx.clone(), ns.clone());
        std::thread::spawn(move || idx.index_documents(ns, vec![doc("b", "two")]))
    };
    let start = Instant::now();
    while idx.wal.stripe_for(&ns).last_sequence() < 2 {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "second write stuck"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(!acked.load(Ordering::SeqCst), "acked before durable");
    assert_eq!(idx.pending_doc_count(&ns), 0, "buffered before durable");
    assert!(tail(&idx, &ns).is_empty(), "visible before durable");

    store.set_open(true);
    assert_eq!(first.join().unwrap().unwrap(), 1);
    assert_eq!(second.join().unwrap().unwrap(), 1);
    assert_eq!(idx.pending_doc_count(&ns), 2);

    // A failed commit: the write errors and leaves nothing behind.
    store.fail_next.store(true, Ordering::SeqCst);
    assert!(idx
        .index_documents(ns.clone(), vec![doc("c", "lost")])
        .is_err());
    assert_eq!(idx.pending_doc_count(&ns), 2);
    assert!(!tail(&idx, &ns).contains_key("c"));
    // The namespace still takes writes, and work that drains in-flight
    // writes first does not hang on the failed one.
    idx.index_documents(ns.clone(), vec![doc("d", "four")])
        .unwrap();
    assert!(idx.while_quiesced(&ns, |local| local.unwrap().unpublished));
    idx.flush_namespace(&ns).unwrap();
    assert_eq!(idx.pending_doc_count(&ns), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Concurrent writes of the SAME id land in the buffer in WAL order, so the
/// live version is the one WAL replay rebuilds after a restart.
#[test]
fn concurrent_same_id_writes_apply_in_wal_order() {
    for round in 0..4 {
        let dir = temp_dir("order");
        let store = GatedWalStore::new(dir.join("wal"), true, Duration::from_millis(5));
        let idx = Arc::new(
            Indexer::with_wal_store(dir.join("data"), store.clone())
                .unwrap()
                .with_flush_threshold(usize::MAX),
        );
        let ns = NamespaceId("t/order".into());
        let handles: Vec<_> = (0..12)
            .map(|w| {
                let (idx, ns) = (idx.clone(), ns.clone());
                std::thread::spawn(move || {
                    for n in 0..4 {
                        idx.index_documents(ns.clone(), vec![doc("same", &format!("{w}-{n}"))])
                            .unwrap();
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
        let live = tail(&idx, &ns);
        assert_eq!(live.len(), 1);
        drop(idx);
        let replayed = Indexer::with_wal_store(dir.join("replayed"), store.clone()).unwrap();
        assert_eq!(
            live,
            tail(&replayed, &ns),
            "round {round}: the live buffer and WAL replay disagree"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// `KOSHA_FLUSH_BYTES` flushes a buffer of large documents long before the
/// document threshold; `0` turns it off.
#[test]
fn byte_threshold_flushes_before_the_document_threshold() {
    let dir = temp_dir("bytes");
    let ns = NamespaceId("t/bytes".into());
    let big = "y".repeat(10 * 1024);
    let idx = Indexer::new(dir.join("on"))
        .with_flush_threshold(1_000_000)
        .with_flush_bytes(64 * 1024);
    for i in 0..6 {
        idx.index_documents(ns.clone(), vec![doc(&format!("d{i}"), &big)])
            .unwrap();
    }
    assert_eq!(idx.segment_count(&ns), Some(0), "60 KiB buffered");
    idx.index_documents(ns.clone(), vec![doc("d6", &big)])
        .unwrap();
    assert_eq!(idx.segment_count(&ns), Some(1), "flushed past 64 KiB");
    assert_eq!(idx.pending_doc_count(&ns), 0);
    // The count restarts after the flush.
    idx.index_documents(ns.clone(), vec![doc("d7", &big)])
        .unwrap();
    assert_eq!(idx.segment_count(&ns), Some(1));

    let idx = Indexer::new(dir.join("off"))
        .with_flush_threshold(1_000_000)
        .with_flush_bytes(0);
    for i in 0..20 {
        idx.index_documents(ns.clone(), vec![doc(&format!("d{i}"), &big)])
            .unwrap();
    }
    assert_eq!(idx.segment_count(&ns), Some(0));
    let _ = std::fs::remove_dir_all(&dir);
}
