//! Attribution instrumentation (perf/latency-instrumentation only; never PR'd
//! to main). Lets a test split a search's `hydrate` stage and the disk
//! cache's churn by mechanism:
//!
//! - per thread, the time spent waiting for the cache's own locks
//!   (`recency`, `pinned`, `tracked`, the policy state, the eviction log)
//!   and the time spent inside eviction passes ([`thread_clock`]): a search
//!   reads both before and after its `hydrate` stage;
//! - per cache, evictions by caller (the thread's [`Caller`], set by the
//!   server: search, warmer, background evictor, writer) and by file kind,
//!   whether a budget pass chose them or an explicit removal took them;
//! - per cache, resident bytes by file kind and bytes admitted by purpose
//!   (the server's S3 purpose of the thread that reported the file).
//!
//! Recording is relaxed atomic adds and thread-local cells. A lock is timed
//! only when `try_lock` finds it held, so an uncontended lock costs what it
//! did before; nothing here changes what the cache evicts or keeps.

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LockResult, Mutex, MutexGuard, TryLockError};
use std::time::Instant;

/// Who runs the cache call on this thread, as the server tagged it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Caller {
    /// Not tagged.
    Other = 0,
    /// A search request (its hydration and pins).
    Search = 1,
    /// The background warmer.
    Warmer = 2,
    /// The background eviction loop.
    Evictor = 3,
    /// A write path: ingest, flush, compaction, a write's segment holds.
    Writer = 4,
}

/// Label values of [`Caller`], in its order.
pub const CALLERS: [&str; 5] = ["other", "search", "warmer", "evictor", "writer"];

/// How an eviction happened: a budget pass chose the victim (LRU / policy),
/// or a caller removed the key by name (a superseded segment, a deleted
/// namespace, a span directory replaced).
pub const EVICTION_PATHS: [&str; 2] = ["pass", "explicit"];

/// File kinds, by cache key (see [`file_kind`]).
pub const FILE_KINDS: [&str; 13] = [
    "footer",
    "inverted",
    "postings",
    "doc_store",
    "doc_offsets",
    "filters",
    "vectors",
    "doc_vectors",
    "deletes",
    "spans",
    "term_maxima",
    "dir",
    "other",
];

const KIND_DIR: usize = 11;
const KIND_OTHER: usize = 12;

/// Slots of [`set_purpose`]: 0 = untagged, 1..=15 the server's purposes.
pub const PURPOSE_SLOTS: usize = 16;

thread_local! {
    static CALLER: Cell<u8> = const { Cell::new(0) };
    static PURPOSE: Cell<u8> = const { Cell::new(0) };
    /// Nanoseconds this thread waited for a contended cache lock.
    static LOCK_WAIT_NS: Cell<u64> = const { Cell::new(0) };
    /// Nanoseconds this thread spent in eviction passes that did work.
    static EVICT_NS: Cell<u64> = const { Cell::new(0) };
}

/// Restores the thread's previous caller when dropped.
#[must_use]
pub struct CallerScope(u8);

impl Drop for CallerScope {
    fn drop(&mut self) {
        CALLER.with(|c| c.set(self.0));
    }
}

/// Tag this thread's cache calls with `caller` until the guard drops.
pub fn caller(caller: Caller) -> CallerScope {
    CallerScope(CALLER.with(|c| c.replace(caller as u8)))
}

/// [`caller`] unless an enclosing scope already tagged the thread.
pub fn caller_if_unset(caller: Caller) -> CallerScope {
    CallerScope(CALLER.with(|c| {
        let prev = c.get();
        if prev == 0 {
            c.set(caller as u8);
        }
        prev
    }))
}

pub(crate) fn current_caller() -> usize {
    CALLER.with(Cell::get) as usize
}

/// Set this thread's admission purpose slot (`1..PURPOSE_SLOTS`, 0 =
/// untagged); returns the previous one. The server mirrors its S3 purpose
/// scope here, so bytes a thread reports to the cache count under it.
pub fn set_purpose(slot: u8) -> u8 {
    PURPOSE.with(|p| p.replace(slot.min(PURPOSE_SLOTS as u8 - 1)))
}

fn current_purpose() -> usize {
    PURPOSE.with(Cell::get) as usize
}

/// `(lock wait ns, eviction ns)` this thread has spent in the cache since
/// it started: read before and after a stage, the difference is the
/// stage's share.
pub fn thread_clock() -> (u64, u64) {
    (LOCK_WAIT_NS.with(Cell::get), EVICT_NS.with(Cell::get))
}

/// The kind of the file `key` names.
pub fn file_kind(key: &str) -> usize {
    let key = key.trim_end_matches('/');
    let (dir, name) = key.rsplit_once('/').unwrap_or(("", key));
    if dir.ends_with(".spans") || name.ends_with(".spans") {
        return 9;
    }
    match name {
        "footer.json" | "_COMMIT" => 0,
        "doc_store.bin" => 3,
        "doc_store.offsets" => 4,
        "doc_vectors.bin" => 7,
        "term_maxima.bin" => 10,
        _ if name.starts_with("inverted") => 1,
        _ if name.starts_with("postings-") => 2,
        _ if name.starts_with("filters") => 5,
        _ if name.starts_with("vector") => 6,
        _ if name.starts_with("deletes-") => 8,
        // A segment directory (its id has no extension).
        _ if !name.contains('.') => KIND_DIR,
        _ => KIND_OTHER,
    }
}

/// Lock `mutex` (one of the cache's), timing the wait only when it is
/// contended: `try_lock` first, so an uncontended lock costs one atomic
/// as before. Same result as `mutex.lock()`.
pub(crate) fn timed_lock<T>(mutex: &Mutex<T>) -> LockResult<MutexGuard<'_, T>> {
    match mutex.try_lock() {
        Ok(guard) => Ok(guard),
        Err(TryLockError::Poisoned(e)) => Err(e),
        Err(TryLockError::WouldBlock) => {
            let started = Instant::now();
            let guard = mutex.lock();
            let ns = started.elapsed().as_nanos() as u64;
            LOCK_WAIT_NS.with(|c| c.set(c.get().wrapping_add(ns)));
            let k = current_caller();
            LOCK_WAITS[k].fetch_add(1, Ordering::Relaxed);
            LOCK_WAIT_TOTAL_NS[k].fetch_add(ns, Ordering::Relaxed);
            guard
        }
    }
}

/// Process-wide (every cache): contended lock waits and their time, by
/// caller.
static LOCK_WAITS: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];
static LOCK_WAIT_TOTAL_NS: [AtomicU64; 5] = [const { AtomicU64::new(0) }; 5];

/// `[caller] -> (contended waits, wait ns)` over every cache.
pub fn lock_waits() -> [(u64, u64); 5] {
    std::array::from_fn(|k| {
        (
            LOCK_WAITS[k].load(Ordering::Relaxed),
            LOCK_WAIT_TOTAL_NS[k].load(Ordering::Relaxed),
        )
    })
}

/// One cache's counters.
#[derive(Default)]
pub(crate) struct CacheInstr {
    /// `[path][caller][kind]`.
    evictions: [[[AtomicU64; FILE_KINDS.len()]; CALLERS.len()]; EVICTION_PATHS.len()],
    /// Bytes counted in by [`Self::admitted`], by purpose slot.
    admitted: [AtomicU64; PURPOSE_SLOTS],
    /// Eviction passes that did work, and their time, by caller.
    passes: [AtomicU64; CALLERS.len()],
    pass_ns: [AtomicU64; CALLERS.len()],
}

impl CacheInstr {
    pub(crate) fn eviction(&self, explicit: bool, key: &str) {
        self.evictions[usize::from(explicit)][current_caller()][file_kind(key)]
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn admitted(&self, bytes: u64) {
        if bytes > 0 {
            self.admitted[current_purpose()].fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// An eviction pass that removed or forgot something ran `started`..now
    /// on this thread.
    pub(crate) fn pass(&self, started: Instant) {
        let ns = started.elapsed().as_nanos() as u64;
        EVICT_NS.with(|c| c.set(c.get().wrapping_add(ns)));
        let k = current_caller();
        self.passes[k].fetch_add(1, Ordering::Relaxed);
        self.pass_ns[k].fetch_add(ns, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self, resident: [u64; FILE_KINDS.len()]) -> CacheInstrSnapshot {
        let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
        CacheInstrSnapshot {
            evictions: std::array::from_fn(|p| {
                std::array::from_fn(|c| std::array::from_fn(|k| load(&self.evictions[p][c][k])))
            }),
            admitted: std::array::from_fn(|s| load(&self.admitted[s])),
            passes: std::array::from_fn(|c| load(&self.passes[c])),
            pass_ns: std::array::from_fn(|c| load(&self.pass_ns[c])),
            resident,
            lock_waits: lock_waits(),
        }
    }
}

/// What [`crate::Cache::instr_snapshot`] returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheInstrSnapshot {
    /// `[path][caller][kind]` (see [`EVICTION_PATHS`], [`CALLERS`],
    /// [`FILE_KINDS`]).
    pub evictions: [[[u64; FILE_KINDS.len()]; CALLERS.len()]; EVICTION_PATHS.len()],
    /// Bytes admitted (newly counted) by purpose slot.
    pub admitted: [u64; PURPOSE_SLOTS],
    /// Eviction passes that did work, by caller, and their total time.
    pub passes: [u64; CALLERS.len()],
    pub pass_ns: [u64; CALLERS.len()],
    /// Tracked bytes by file kind now.
    pub resident: [u64; FILE_KINDS.len()],
    /// Process-wide contended cache-lock waits by caller: `(count, ns)`.
    pub lock_waits: [(u64, u64); 5],
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_kinds_follow_segment_file_names() {
        let k = |key: &str| FILE_KINDS[file_kind(key)];
        assert_eq!(k("t/ns/seg-1/footer.json"), "footer");
        assert_eq!(k("t/ns/seg-1/_COMMIT"), "footer");
        assert_eq!(k("t/ns/seg-1/inverted.idx"), "inverted");
        assert_eq!(k("t/ns/seg-1/inverted.prefix"), "inverted");
        assert_eq!(k("t/ns/seg-1/postings-0a.bin"), "postings");
        assert_eq!(k("t/ns/seg-1/doc_store.bin"), "doc_store");
        assert_eq!(k("t/ns/seg-1/doc_store.offsets"), "doc_offsets");
        assert_eq!(k("t/ns/seg-1/filters.toc"), "filters");
        assert_eq!(k("t/ns/seg-1/vector.1.idx"), "vectors");
        assert_eq!(k("t/ns/seg-1/doc_vectors.bin"), "doc_vectors");
        assert_eq!(k("t/ns/seg-1/deletes-00000003.roaring"), "deletes");
        assert_eq!(k("t/ns/seg-1/doc_store.bin.spans/0001"), "spans");
        assert_eq!(k("t/ns/seg-1/term_maxima.bin"), "term_maxima");
        assert_eq!(k("t/ns/seg-1"), "dir");
        assert_eq!(k("t/ns/seg-1/"), "dir");
        assert_eq!(k("t/ns/seg-1/row_ids.bin"), "other");
    }

    #[test]
    fn caller_scopes_nest_and_restore() {
        assert_eq!(current_caller(), 0);
        {
            let _a = caller(Caller::Search);
            assert_eq!(current_caller(), Caller::Search as usize);
            {
                let _b = caller_if_unset(Caller::Writer);
                assert_eq!(current_caller(), Caller::Search as usize);
                let _c = caller(Caller::Warmer);
                assert_eq!(current_caller(), Caller::Warmer as usize);
            }
            assert_eq!(current_caller(), Caller::Search as usize);
        }
        assert_eq!(current_caller(), 0);
    }

    #[test]
    fn a_contended_lock_is_timed_on_the_waiting_thread() {
        let m = std::sync::Arc::new(Mutex::new(()));
        let held = m.lock().unwrap();
        let (before, _) = thread_clock();
        let m2 = std::sync::Arc::clone(&m);
        let waiter = std::thread::spawn(move || {
            let (b, _) = thread_clock();
            drop(timed_lock(&m2).unwrap());
            thread_clock().0 - b
        });
        std::thread::sleep(std::time::Duration::from_millis(30));
        drop(held);
        let waited = waiter.join().unwrap();
        assert!(waited >= 20_000_000, "waited {waited} ns");
        // The holder's own clock did not move.
        drop(timed_lock(&m).unwrap());
        assert_eq!(thread_clock().0, before);
    }

    #[test]
    fn cache_counts_evictions_by_caller_and_kind_and_bytes_by_kind_and_purpose() {
        let dir = tempfile::tempdir().unwrap();
        let cache = crate::Cache::with_max_bytes(dir.path().to_path_buf(), Some(250));
        let prev = set_purpose(3);
        {
            let _w = caller(Caller::Warmer);
            cache
                .put_bytes("t/ns/s1/doc_store.offsets", &[1; 100])
                .unwrap();
            cache
                .put_bytes("t/ns/s1/postings-01.bin", &[1; 100])
                .unwrap();
        }
        set_purpose(prev);
        let snap = cache.instr_snapshot();
        assert_eq!(snap.admitted[3], 200);
        assert_eq!(snap.resident[4], 100, "doc_offsets");
        assert_eq!(snap.resident[2], 100, "postings");
        {
            // Over the bound: the put's own inline pass evicts the oldest
            // (the offsets), on this thread, as the search tag says.
            let _s = caller(Caller::Search);
            cache.put_bytes("t/ns/s1/footer.json", &[1; 100]).unwrap();
        }
        let snap = cache.instr_snapshot();
        assert_eq!(snap.evictions[0][Caller::Search as usize][4], 1);
        assert_eq!(snap.passes[Caller::Search as usize], 1);
        assert!(snap.pass_ns[Caller::Search as usize] > 0);
        assert_eq!(snap.resident[4], 0);
        assert_eq!(snap.resident[0], 100);
        {
            let _w = caller(Caller::Writer);
            cache.evict("t/ns/s1").unwrap();
        }
        let snap = cache.instr_snapshot();
        assert_eq!(snap.evictions[1][Caller::Writer as usize][KIND_DIR], 1);
        assert_eq!(snap.resident.iter().sum::<u64>(), 0);
    }
}
