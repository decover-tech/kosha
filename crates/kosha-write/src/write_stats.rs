//! Timings of the write path, reported to an observer the server installs
//! (#785). `kosha-write` keeps no metrics of its own: the server turns these
//! callbacks into Prometheus series and per-namespace `/stats` figures.
//!
//! Every callback runs on the writing thread after the timed work, so an
//! observer must be cheap (atomic adds, a short map update). Without an
//! observer the cost is one `OnceLock` load per stage.

use std::cell::{Cell, RefCell};
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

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
    /// One write request finished ([`WriteTrace`]): its namespace write
    /// locks and its fetches from storage.
    fn write_request(&self, _namespace: &NamespaceId, _kind: WriteKind, _trace: &WriteTrace) {}
}

/// The kind of write request a [`WriteTrace`] describes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WriteKind {
    Upsert,
    ConditionalUpsert,
    /// A partial replacement (`/replace`, a merge upsert), conditional or
    /// not.
    Patch,
    /// A delete by ids, versioned or not.
    Delete,
    DeleteByFilter,
}

impl WriteKind {
    pub const ALL: [WriteKind; 5] = [
        Self::Upsert,
        Self::ConditionalUpsert,
        Self::Patch,
        Self::Delete,
        Self::DeleteByFilter,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Upsert => "upsert",
            Self::ConditionalUpsert => "conditional_upsert",
            Self::Patch => "patch",
            Self::Delete => "delete",
            Self::DeleteByFilter => "delete_by_filter",
        }
    }

    pub fn index(self) -> usize {
        Self::ALL.iter().position(|k| *k == self).unwrap_or(0)
    }
}

/// What one write request spent on its namespace's write locks (`writes`,
/// `compact`, `mutation`, and the server's conditional-write mutex) and on
/// fetching from storage. Collected on the request's thread between
/// [`TraceScope::begin`] and the scope's drop.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriteTrace {
    /// The whole request, from the outermost scope's start to its end.
    pub elapsed: Duration,
    /// Time spent waiting to acquire namespace write locks.
    pub lock_wait: Duration,
    /// Time at least one namespace write lock was held.
    pub lock_hold: Duration,
    /// Fetches that moved bytes with no namespace write lock held.
    pub fetch_unlocked: Duration,
    pub fetch_unlocked_bytes: u64,
    /// Fetches that moved bytes under a namespace write lock. Every other
    /// write to the namespace waits for these: they should stay at zero.
    pub fetch_locked: Duration,
    pub fetch_locked_bytes: u64,
    pub fetches_locked: u32,
    /// Segments some of whose bytes were fetched (locked or not).
    pub segments_hydrated: u32,
    /// Times the request let go of its locks to fetch what moved (a flush,
    /// compaction or rebase between its lookup and its locks) and resolved
    /// again.
    pub resolve_retries: u32,
    /// instr (perf branch): of `lock_hold`, the time in each
    /// [`HoldStage`] (exclusive: a nested stage's time is its own). The
    /// rest of the hold is `lock_hold` minus their sum.
    pub hold_stages: [Duration; HoldStage::ALL.len()],
    /// Segments a lookup under the lock opened or scanned.
    pub hold_segments: u32,
}

/// instr: what a write does while it holds a namespace write lock (see
/// [`hold_stage`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HoldStage {
    /// Resolving the request's ids: the id index, buffered copies, the
    /// conditional lookup of stored versions.
    IdLookup = 0,
    /// Opening or scanning segments for the request's documents (delete
    /// candidates, stored byte spans).
    SegmentScan = 1,
    /// Appending the request's record to the WAL (group commit included).
    WalAppend = 2,
    /// Applying the change to the namespace state (buffer, tombstones,
    /// manifest).
    Apply = 3,
    /// Publishing the manifest (waiting for the publication lock, uploads,
    /// compare-and-swap) while a write lock is still held.
    Publish = 4,
    /// Writing the request's documents as a segment of their own (a patch,
    /// an upsert of already-flushed ids with buffered upserts off).
    SegmentWrite = 5,
}

impl HoldStage {
    pub const ALL: [HoldStage; 6] = [
        Self::IdLookup,
        Self::SegmentScan,
        Self::WalAppend,
        Self::Apply,
        Self::Publish,
        Self::SegmentWrite,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::IdLookup => "id_lookup",
            Self::SegmentScan => "segment_scan",
            Self::WalAppend => "wal_append",
            Self::Apply => "apply",
            Self::Publish => "publish",
            Self::SegmentWrite => "segment_write",
        }
    }
}

impl WriteTrace {
    pub fn fetch(&self) -> Duration {
        self.fetch_unlocked + self.fetch_locked
    }

    pub fn fetch_bytes(&self) -> u64 {
        self.fetch_unlocked_bytes + self.fetch_locked_bytes
    }
}

thread_local! {
    /// The trace of the write request running on this thread, if any.
    static TRACE: RefCell<Option<WriteTrace>> = const { RefCell::new(None) };
    /// Namespace write locks this thread holds ([`lock_timed`]).
    static LOCK_DEPTH: Cell<u32> = const { Cell::new(0) };
    /// When the first of them was taken.
    static HOLD_SINCE: Cell<Option<Instant>> = const { Cell::new(None) };
    /// The innermost [`HoldStage`] running on this thread, and since when
    /// its time was last credited.
    static STAGE: Cell<Option<(HoldStage, Instant)>> = const { Cell::new(None) };
}

/// Credit `d` to `stage` on the current trace, if a namespace write lock is
/// held now (time outside the hold is not part of it).
fn credit(stage: HoldStage, d: Duration) {
    if holds_write_lock() {
        with_trace(|trace| trace.hold_stages[stage as usize] += d);
    }
}

/// instr: the time until the returned guard drops is `stage`'s, on the
/// current write request's trace, for the part of it a namespace write lock
/// is held. Stages nest: the inner one's time is not also the outer one's.
/// Without a trace (no write request on this thread) it records nothing.
#[must_use]
pub struct HoldStageScope {
    stage: HoldStage,
    outer: Option<HoldStage>,
}

pub fn hold_stage(stage: HoldStage) -> HoldStageScope {
    let now = Instant::now();
    let outer = STAGE
        .with(|s| s.replace(Some((stage, now))))
        .map(|(outer, since)| {
            credit(outer, now - since);
            outer
        });
    HoldStageScope { stage, outer }
}

impl Drop for HoldStageScope {
    fn drop(&mut self) {
        let now = Instant::now();
        let current = STAGE.with(|s| s.replace(self.outer.map(|outer| (outer, now))));
        if let Some((stage, since)) = current {
            debug_assert_eq!(stage, self.stage);
            credit(stage, now - since);
        }
    }
}

/// instr: a lookup under the write lock opened or scanned `n` segments.
pub fn note_hold_segments(n: usize) {
    with_trace(|trace| {
        trace.hold_segments = trace
            .hold_segments
            .saturating_add(u32::try_from(n).unwrap_or(u32::MAX))
    });
}

/// Collects a [`WriteTrace`] for the write request on this thread until
/// dropped, then reports it to the observer. Nested scopes (a server
/// request calling into the indexer) add to the outermost one, whose kind
/// wins.
#[must_use]
pub struct TraceScope {
    owner: Option<ScopeOwner>,
}

struct ScopeOwner {
    observer: Option<Arc<dyn WriteObserver>>,
    namespace: NamespaceId,
    kind: WriteKind,
    started: Instant,
}

impl TraceScope {
    pub fn begin(
        observer: Option<Arc<dyn WriteObserver>>,
        namespace: &NamespaceId,
        kind: WriteKind,
    ) -> Self {
        let outermost = TRACE.with(|t| {
            let mut t = t.borrow_mut();
            if t.is_some() {
                return false;
            }
            *t = Some(WriteTrace::default());
            true
        });
        Self {
            owner: outermost.then(|| ScopeOwner {
                observer,
                namespace: namespace.clone(),
                kind,
                started: Instant::now(),
            }),
        }
    }
}

impl Drop for TraceScope {
    fn drop(&mut self) {
        let Some(owner) = self.owner.take() else {
            return;
        };
        let Some(mut trace) = TRACE.with(|t| t.borrow_mut().take()) else {
            return;
        };
        trace.elapsed = owner.started.elapsed();
        if let Some(observer) = owner.observer {
            observer.write_request(&owner.namespace, owner.kind, &trace);
        }
    }
}

fn with_trace(f: impl FnOnce(&mut WriteTrace)) {
    TRACE.with(|t| {
        if let Some(trace) = t.borrow_mut().as_mut() {
            f(trace);
        }
    });
}

/// Whether this thread holds a namespace write lock ([`lock_timed`]).
pub fn holds_write_lock() -> bool {
    LOCK_DEPTH.with(Cell::get) > 0
}

/// Record a fetch from storage of `bytes` over `segments` segments that took
/// `elapsed`, on the current write request's trace (nothing without one):
/// under a namespace write lock or not, as this thread holds one now. A
/// fetch that found everything local (`bytes` 0) is not a fetch.
pub fn note_fetch(bytes: u64, segments: usize, elapsed: Duration) {
    if bytes == 0 {
        return;
    }
    let locked = holds_write_lock();
    with_trace(|trace| {
        if locked {
            trace.fetch_locked += elapsed;
            trace.fetch_locked_bytes += bytes;
            trace.fetches_locked += 1;
        } else {
            trace.fetch_unlocked += elapsed;
            trace.fetch_unlocked_bytes += bytes;
        }
        trace.segments_hydrated = trace
            .segments_hydrated
            .saturating_add(u32::try_from(segments).unwrap_or(u32::MAX));
    });
}

/// Record that the current write request let go of its locks to fetch what
/// moved and resolved again.
pub fn note_resolve_retry() {
    with_trace(|trace| trace.resolve_retries += 1);
}

/// A namespace write lock taken through [`lock_timed`]: the wait was added
/// to this thread's trace, and the hold (from the first such lock this
/// thread took to the last it releases) is when it drops.
pub struct TimedGuard<'a, T> {
    guard: MutexGuard<'a, T>,
}

/// Lock `mutex`, a namespace write lock, timing the wait and the hold on
/// the current write request's [`WriteTrace`], and counting it for
/// [`holds_write_lock`] (which says whether a fetch happened under one).
/// Panics if the mutex is poisoned, as `lock().unwrap()`.
pub fn lock_timed<T>(mutex: &Mutex<T>) -> TimedGuard<'_, T> {
    let waited = Instant::now();
    let guard = mutex.lock().unwrap();
    timed(guard, waited)
}

/// [`lock_timed`], taking a poisoned mutex as it is.
pub fn lock_timed_poisoned_ok<T>(mutex: &Mutex<T>) -> TimedGuard<'_, T> {
    let waited = Instant::now();
    let guard = mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    timed(guard, waited)
}

/// Time `guard`, taken (with whatever else the caller waited for) since
/// `waited`, as [`lock_timed`] does.
pub fn timed_since<T>(guard: MutexGuard<'_, T>, waited: Instant) -> TimedGuard<'_, T> {
    timed(guard, waited)
}

fn timed<T>(guard: MutexGuard<'_, T>, waited: Instant) -> TimedGuard<'_, T> {
    let now = Instant::now();
    with_trace(|trace| trace.lock_wait += now - waited);
    LOCK_DEPTH.with(|depth| {
        if depth.get() == 0 {
            HOLD_SINCE.with(|since| since.set(Some(now)));
        }
        depth.set(depth.get() + 1);
    });
    TimedGuard { guard }
}

impl<T> Deref for TimedGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.guard
    }
}

impl<T> DerefMut for TimedGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.guard
    }
}

impl<T> Drop for TimedGuard<'_, T> {
    fn drop(&mut self) {
        LOCK_DEPTH.with(|depth| {
            let left = depth.get().saturating_sub(1);
            depth.set(left);
            if left == 0 {
                if let Some(since) = HOLD_SINCE.with(Cell::take) {
                    let held = since.elapsed();
                    with_trace(|trace| trace.lock_hold += held);
                }
            }
        });
    }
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
