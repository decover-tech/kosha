//! Timings of the write path, reported to an observer the server installs
//! (#785). `kosha-write` keeps no metrics of its own: the server turns these
//! callbacks into Prometheus series and per-namespace `/stats` figures.
//!
//! Every callback runs on the writing thread after the timed work, so an
//! observer must be cheap (atomic adds, a short map update). Without an
//! observer the cost is one `OnceLock` load per stage.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use kosha_core::NamespaceId;

/// A step of [`Indexer::index_documents`](crate::Indexer::index_documents)
/// whose time a write request pays.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteStage {
    /// Waiting for the namespace's `writes` lock: other writes to the same
    /// namespace, each holding it through its WAL append.
    LockWait,
    /// The WAL append until durable (an fsync, or an S3 PUT in s3 mode),
    /// including waiting behind groups committed ahead of this record.
    WalAppend,
    /// A flush the write ran (or joined) because the buffer crossed the
    /// flush threshold.
    Flush,
    /// Bringing the namespace's id index up to date before the write takes
    /// its lock: after a compaction (or another manifest change) replaced
    /// segments, reading the document ids of the segments it has not seen,
    /// fetching just their id files from storage when they are not local.
    IdIndex,
}

impl WriteStage {
    pub const ALL: [WriteStage; 4] = [Self::LockWait, Self::WalAppend, Self::Flush, Self::IdIndex];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::LockWait => "lock_wait",
            Self::WalAppend => "wal_append",
            Self::Flush => "flush",
            Self::IdIndex => "id_index",
        }
    }
}

/// One WAL group commit: the records of concurrent appends persisted as one
/// file (one S3 PUT in s3 mode).
#[derive(Clone, Copy, Debug)]
pub struct WalGroup {
    pub records: usize,
    /// Encoded (possibly compressed) bytes of the group.
    pub bytes: usize,
    /// Time to persist the group: the PUT or the fsync.
    pub persist: Duration,
    pub ok: bool,
}

/// One flush pass of a namespace: the segments it wrote locally (published
/// separately).
#[derive(Clone, Copy, Debug)]
pub struct FlushPass {
    pub segments: usize,
    pub documents: usize,
    pub elapsed: Duration,
}

/// Receives write-path timings. Every method defaults to doing nothing.
pub trait WriteObserver: Send + Sync {
    fn stage(&self, _namespace: &NamespaceId, _stage: WriteStage, _elapsed: Duration) {}
    fn wal_group(&self, _group: &WalGroup) {}
    fn flush_pass(&self, _namespace: &NamespaceId, _pass: &FlushPass) {}
}

/// An observer slot, set at most once.
#[derive(Default)]
pub(crate) struct ObserverSlot(OnceLock<Arc<dyn WriteObserver>>);

impl ObserverSlot {
    /// Install `observer`; a second call is ignored (returns false).
    pub(crate) fn set(&self, observer: Arc<dyn WriteObserver>) -> bool {
        self.0.set(observer).is_ok()
    }

    pub(crate) fn get(&self) -> Option<&Arc<dyn WriteObserver>> {
        self.0.get()
    }
}

impl std::fmt::Debug for ObserverSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(if self.0.get().is_some() {
            "ObserverSlot(set)"
        } else {
            "ObserverSlot(unset)"
        })
    }
}
