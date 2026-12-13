//! Background flush and publication (#785).
//!
//! A write whose namespace buffer crosses `KOSHA_FLUSH_THRESHOLD` or
//! `KOSHA_FLUSH_BYTES` used to build the segment and publish the manifest
//! on its own request thread, and every concurrent write to the namespace
//! then queued on the publication lock behind it. Under a bulk load that
//! queueing was most of a write's time. Now the write only queues the
//! namespace here and returns once its records are durable in the WAL (the
//! acknowledgement guarantee is unchanged; strong reads already see
//! buffered writes, #255). `KOSHA_FLUSH_WORKERS` threads drain the queue,
//! each running the same flush-and-publish as the idle-flush timer.
//!
//! A namespace is queued at most once at a time, and at most one worker
//! flushes it at a time: a namespace queued again while its flush runs
//! waits for that flush to finish, then gets one more. A flush takes
//! everything buffered when it runs, so writes that arrive meanwhile ride
//! it or queue the namespace again. Backpressure: a write that finds its namespace
//! already buffering [`BACKLOG_FACTOR`] times the flush trigger flushes
//! synchronously, as before, so a loader that outruns the workers slows
//! down instead of growing the buffer until `KOSHA_MAX_UNINDEXED_*` refuses
//! it.
//!
//! A worker never waits on a namespace another thread is publishing (a
//! write, `/flush`, a compaction): it puts the namespace back with
//! [`FlushQueue::defer`] and moves on, so one namespace's long publication
//! cannot take the workers every other namespace needs (publish wedge,
//! 12-03).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Instant;

use kosha_core::NamespaceId;

/// Default multiplier for [`backlog_factor_from_env`]: a namespace buffering
/// this many times its flush trigger is flushed synchronously by the writing
/// request as backpressure. Kept at 2 for [`over_backlog`] callers; runtime
/// default is tunable via `KOSHA_FLUSH_BACKLOG_FACTOR` (default 4 when
/// background flush workers pipeline segment builds with S3 publishes).
pub(crate) const BACKLOG_FACTOR: u64 = 2;

/// Runtime default for `KOSHA_FLUSH_BACKLOG_FACTOR`.
const DEFAULT_BACKLOG_FACTOR: u64 = 4;

/// `KOSHA_FLUSH_BACKLOG_FACTOR`: multiple of the flush trigger at which a
/// writing request flushes the memtable locally as backpressure (minimum 1).
pub(crate) fn backlog_factor_from_env() -> u64 {
    static FACTOR: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *FACTOR.get_or_init(|| {
        parse_backlog_factor(std::env::var("KOSHA_FLUSH_BACKLOG_FACTOR").ok().as_deref())
    })
}

fn parse_backlog_factor(raw: Option<&str>) -> u64 {
    raw.and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&n| n >= 1)
        .unwrap_or(DEFAULT_BACKLOG_FACTOR)
        .min(64)
}

/// Default `KOSHA_FLUSH_WORKERS`.
const DEFAULT_WORKERS: usize = 4;

/// `KOSHA_FLUSH_WORKERS`: background flush threads (`0` flushes on the
/// writing request, the pre-#785 behaviour).
pub(crate) fn workers_from_env() -> usize {
    parse_workers(std::env::var("KOSHA_FLUSH_WORKERS").ok().as_deref())
}

fn parse_workers(raw: Option<&str>) -> usize {
    raw.and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_WORKERS)
        .min(64)
}

/// Namespaces waiting for a background flush, in arrival order.
#[derive(Debug, Default)]
pub(crate) struct FlushQueue {
    queue: Mutex<Queued>,
    ready: Condvar,
    /// Worker threads started; `0` means nobody drains the queue.
    workers: AtomicUsize,
}

#[derive(Debug, Default)]
struct Queued {
    order: VecDeque<NamespaceId>,
    members: HashSet<NamespaceId>,
    /// Queued namespaces that need only their manifest published, not
    /// their buffer flushed (a subset of `members`).
    publish_only: HashSet<NamespaceId>,
    /// Namespaces currently building a local segment (`Pass::Flush`).
    flushing: HashSet<NamespaceId>,
    /// Namespaces currently uploading/publishing to S3 + control store (`Pass::Publish`).
    /// Tracked separately from `flushing` so segment N+1 can build on CPU while
    /// segment N uploads to S3 concurrently.
    publishing: HashSet<NamespaceId>,
    /// Passes put back because another thread was publishing the
    /// namespace, queued again at the instant given ([`FlushQueue::defer`]).
    deferred: HashMap<NamespaceId, (Pass, Instant)>,
}

impl Queued {
    /// Queue `pass` of `namespace` unless a pass of it is already waiting;
    /// a flush replaces a waiting publish-only pass, never the reverse.
    /// Whether it was newly queued.
    fn enqueue(&mut self, namespace: &NamespaceId, pass: Pass) -> bool {
        if pass == Pass::Flush {
            self.publish_only.remove(namespace);
        }
        if !self.members.insert(namespace.clone()) {
            return false;
        }
        if pass == Pass::Publish {
            self.publish_only.insert(namespace.clone());
        }
        self.order.push_back(namespace.clone());
        true
    }
}

/// What a worker does with a namespace it pops.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pass {
    /// Flush the write buffer into a segment, then publish.
    Flush,
    /// Publish the manifest only. For a manifest a write changed without
    /// flushing (a segment rewrite on an id collision): flushing would cut
    /// the namespace's buffer into a segment before its flush trigger, and
    /// make buffered writes visible to eventual reads early.
    Publish,
}

impl FlushQueue {
    /// Whether workers drain this queue. Without them, writes flush
    /// themselves.
    pub(crate) fn active(&self) -> bool {
        self.workers.load(Ordering::Relaxed) > 0
    }

    pub(crate) fn note_worker_started(&self) {
        self.workers.fetch_add(1, Ordering::Relaxed);
    }

    /// Queue a flush of `namespace` unless one is already waiting. A
    /// waiting publish-only pass becomes a flush.
    pub(crate) fn push(&self, namespace: &NamespaceId) {
        if self.queue.lock().unwrap().enqueue(namespace, Pass::Flush) {
            self.ready.notify_one();
        }
    }

    /// Queue a publish-only pass of `namespace` ([`Pass::Publish`]) unless
    /// a pass of it is already waiting: a waiting flush publishes too.
    pub(crate) fn push_publish(&self, namespace: &NamespaceId) {
        if self.queue.lock().unwrap().enqueue(namespace, Pass::Publish) {
            self.ready.notify_one();
        }
    }

    /// Queue `pass` of `namespace` again at `at`, for a worker that found
    /// another thread publishing it: the worker moves on to other
    /// namespaces instead of waiting out that publication, and nobody spins
    /// on it meanwhile. A deferral already waiting keeps the earlier time
    /// and the larger pass.
    pub(crate) fn defer(&self, namespace: &NamespaceId, pass: Pass, at: Instant) {
        let mut queued = self.queue.lock().unwrap();
        let entry = queued
            .deferred
            .entry(namespace.clone())
            .or_insert((pass, at));
        entry.1 = entry.1.min(at);
        if pass == Pass::Flush {
            entry.0 = Pass::Flush;
        }
        drop(queued);
        // A worker waiting on an empty queue recomputes its timeout.
        self.ready.notify_all();
    }

    /// Whether `namespace` has an unexpired deferred retry waiting, so periodic
    /// callers such as the idle-flush timer do not override its backoff.
    pub(crate) fn is_deferred(&self, namespace: &NamespaceId) -> bool {
        let now = Instant::now();
        self.queue
            .lock()
            .unwrap()
            .deferred
            .get(namespace)
            .is_some_and(|(_, at)| *at > now)
    }

    /// The oldest queued namespace no worker is flushing, claimed for the
    /// caller, and the pass it needs; blocks until there is one. Pair with
    /// [`FlushQueue::done`].
    pub(crate) fn pop(&self) -> (NamespaceId, Pass) {
        let mut queued = self.queue.lock().unwrap();
        loop {
            let now = Instant::now();
            let due: Vec<(NamespaceId, Pass)> = queued
                .deferred
                .iter()
                .filter(|(_, (_, at))| *at <= now)
                .map(|(ns, (pass, _))| (ns.clone(), *pass))
                .collect();
            for (namespace, pass) in due {
                queued.deferred.remove(&namespace);
                queued.enqueue(&namespace, pass);
            }
            let pos = queued.order.iter().position(|ns| {
                let is_publish_only = queued.publish_only.contains(ns);
                if is_publish_only {
                    !queued.publishing.contains(ns)
                } else {
                    !queued.flushing.contains(ns)
                }
            });
            if let Some(i) = pos {
                let namespace = queued.order.remove(i).expect("index in range");
                queued.members.remove(&namespace);
                let pass = if queued.publish_only.remove(&namespace) {
                    queued.publishing.insert(namespace.clone());
                    Pass::Publish
                } else {
                    queued.flushing.insert(namespace.clone());
                    Pass::Flush
                };
                return (namespace, pass);
            }
            queued = match queued.deferred.values().map(|(_, at)| *at).min() {
                Some(at) => {
                    self.ready
                        .wait_timeout(queued, at.saturating_duration_since(now))
                        .unwrap()
                        .0
                }
                None => self.ready.wait(queued).unwrap(),
            };
        }
    }

    /// The worker that popped `(namespace, pass)` finished that pass.
    pub(crate) fn done_pass(&self, namespace: &NamespaceId, pass: Pass) {
        let mut queued = self.queue.lock().unwrap();
        match pass {
            Pass::Flush => {
                queued.flushing.remove(namespace);
            }
            Pass::Publish => {
                queued.publishing.remove(namespace);
            }
        }
        drop(queued);
        self.ready.notify_all();
    }

    /// Atomically release a completed `Pass::Flush` and (when `queue_publish` is
    /// true) enqueue `Pass::Publish` so [`Self::idle`] never observes a gap
    /// between flush completion and publish enqueue.
    pub(crate) fn finish_flush(&self, namespace: &NamespaceId, queue_publish: bool) {
        let mut queued = self.queue.lock().unwrap();
        queued.flushing.remove(namespace);
        if queue_publish {
            queued.enqueue(namespace, Pass::Publish);
        }
        drop(queued);
        self.ready.notify_all();
    }

    /// Convenience used by tests: clear both flush and publish slots for `namespace`.
    #[cfg(test)]
    pub(crate) fn done(&self, namespace: &NamespaceId) {
        let mut queued = self.queue.lock().unwrap();
        queued.flushing.remove(namespace);
        queued.publishing.remove(namespace);
        drop(queued);
        self.ready.notify_all();
    }

    /// Namespaces waiting (`kosha_flush_queue_depth`), deferred ones
    /// included.
    pub(crate) fn len(&self) -> usize {
        let queued = self.queue.lock().unwrap();
        queued.order.len()
            + queued
                .deferred
                .keys()
                .filter(|ns| !queued.members.contains(*ns))
                .count()
    }

    /// Tests: nothing queued, deferred or running.
    #[cfg(test)]
    pub(crate) fn idle(&self) -> bool {
        let queued = self.queue.lock().unwrap();
        queued.order.is_empty()
            && queued.flushing.is_empty()
            && queued.publishing.is_empty()
            && queued.deferred.is_empty()
    }
}

/// Whether a namespace holding `docs` / `bytes` unindexed should flush on
/// the writing request rather than wait for a worker (default [`BACKLOG_FACTOR`]).
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn over_backlog(docs: usize, bytes: u64, triggers: (usize, u64)) -> bool {
    over_backlog_with_factor(docs, bytes, triggers, BACKLOG_FACTOR)
}

/// Like [`over_backlog`] with an explicit multiplier (`KOSHA_FLUSH_BACKLOG_FACTOR`).
pub(crate) fn over_backlog_with_factor(
    docs: usize,
    bytes: u64,
    triggers: (usize, u64),
    factor: u64,
) -> bool {
    let (threshold, flush_bytes) = triggers;
    (docs as u64) >= (threshold as u64).saturating_mul(factor)
        || (flush_bytes > 0 && bytes >= flush_bytes.saturating_mul(factor))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_namespace_is_queued_once_until_popped() {
        let queue = FlushQueue::default();
        assert!(!queue.active());
        let (a, b) = (NamespaceId("t/a".into()), NamespaceId("t/b".into()));
        queue.push(&a);
        queue.push(&b);
        queue.push(&a);
        assert_eq!(queue.len(), 2);
        assert_eq!(queue.pop().0, a);
        queue.done(&a);
        queue.push(&a);
        assert_eq!(queue.pop().0, b);
        assert_eq!(queue.pop().0, a);
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn a_namespace_queued_during_its_flush_waits_for_that_flush() {
        let queue = std::sync::Arc::new(FlushQueue::default());
        let (a, b) = (NamespaceId("t/a".into()), NamespaceId("t/b".into()));
        queue.push(&a);
        assert_eq!(queue.pop().0, a);
        // `a` is queued again while a worker still flushes it; another
        // worker takes `b` and must not take `a` until `done`.
        queue.push(&a);
        queue.push(&b);
        assert_eq!(queue.pop().0, b);
        let second = {
            let queue = queue.clone();
            std::thread::spawn(move || queue.pop().0)
        };
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!second.is_finished(), "took a namespace mid-flush");
        queue.done(&a);
        assert_eq!(second.join().unwrap(), a);
        queue.done(&a);
        queue.done(&b);
        assert!(queue.idle());
    }

    #[test]
    fn a_publish_only_pass_is_upgraded_by_a_flush_and_never_downgraded() {
        let queue = FlushQueue::default();
        let (a, b) = (NamespaceId("t/a".into()), NamespaceId("t/b".into()));
        queue.push_publish(&a);
        queue.push(&a);
        queue.push(&b);
        queue.push_publish(&b);
        assert_eq!(queue.len(), 2);
        assert_eq!(queue.pop(), (a.clone(), Pass::Flush));
        assert_eq!(queue.pop(), (b.clone(), Pass::Flush));
        queue.push_publish(&a);
        queue.push_publish(&a);
        assert_eq!(queue.len(), 1);
        queue.done(&a);
        assert_eq!(queue.pop(), (a.clone(), Pass::Publish));
    }

    /// Publish wedge (12-03): a worker that finds another thread publishing
    /// a namespace puts it back for later instead of waiting on it, and the
    /// queue hands out other namespaces meanwhile.
    #[test]
    fn a_deferred_namespace_waits_for_its_time_while_others_run() {
        use std::time::Duration;
        let queue = std::sync::Arc::new(FlushQueue::default());
        let (a, b) = (NamespaceId("t/a".into()), NamespaceId("t/b".into()));
        queue.push(&a);
        assert_eq!(queue.pop(), (a.clone(), Pass::Flush));
        let at = Instant::now() + Duration::from_millis(150);
        queue.defer(&a, Pass::Publish, at);
        queue.done(&a);
        assert_eq!(queue.len(), 1);
        queue.push(&b);
        assert_eq!(queue.pop().0, b, "the deferred namespace is not due yet");
        queue.done(&b);
        let started = Instant::now();
        assert_eq!(queue.pop(), (a.clone(), Pass::Publish));
        assert!(Instant::now() >= at, "popped before its time");
        assert!(started.elapsed() < Duration::from_secs(5));
        queue.done(&a);
        assert!(queue.idle());

        // A deferral merges with a waiting one: earlier time, larger pass.
        let later = Instant::now() + Duration::from_secs(3600);
        queue.defer(&a, Pass::Publish, later);
        assert!(queue.is_deferred(&a));
        assert!(!queue.is_deferred(&b));
        queue.defer(&a, Pass::Flush, Instant::now());
        assert!(!queue.is_deferred(&a));
        assert_eq!(queue.pop(), (a.clone(), Pass::Flush));
        queue.done(&a);
        assert!(queue.idle());
    }

    #[test]
    fn backlog_and_worker_settings() {
        assert!(!over_backlog(1_999, 0, (1_000, 0)));
        assert!(over_backlog(2_000, 0, (1_000, 0)));
        assert!(over_backlog(10, 128, (1_000, 64)));
        assert!(!over_backlog(10, 127, (1_000, 64)));
        assert!(!over_backlog(10, u64::MAX, (usize::MAX, 0)));
        assert_eq!(parse_workers(None), DEFAULT_WORKERS);
        assert_eq!(parse_workers(Some("0")), 0);
        assert_eq!(parse_workers(Some("8")), 8);
        assert_eq!(parse_workers(Some("x")), DEFAULT_WORKERS);
        assert_eq!(parse_backlog_factor(None), DEFAULT_BACKLOG_FACTOR);
        assert_eq!(parse_backlog_factor(Some("0")), DEFAULT_BACKLOG_FACTOR);
        assert_eq!(parse_backlog_factor(Some("1")), 1);
        assert_eq!(parse_backlog_factor(Some("8")), 8);
        assert_eq!(parse_backlog_factor(Some("999")), 64);
        assert_eq!(parse_backlog_factor(Some("bad")), DEFAULT_BACKLOG_FACTOR);
        assert!(!over_backlog_with_factor(3_999, 0, (1_000, 0), 4));
        assert!(over_backlog_with_factor(4_000, 0, (1_000, 0), 4));
    }

    #[test]
    fn flush_and_publish_pipeline_concurrently_per_namespace() {
        let queue = std::sync::Arc::new(FlushQueue::default());
        let a = NamespaceId("t/a".into());
        queue.push(&a);
        assert_eq!(queue.pop(), (a.clone(), Pass::Flush));

        // Atomic handoff: releasing Flush and queuing Publish never leaves idle() true.
        queue.finish_flush(&a, true);
        assert!(!queue.idle());
        assert_eq!(queue.pop(), (a.clone(), Pass::Publish));

        // While Publish is in flight for `a`, a new Flush for `a` can pop immediately
        // so segment N+1 builds on CPU while segment N uploads to S3.
        queue.push(&a);
        assert_eq!(queue.pop(), (a.clone(), Pass::Flush));

        // Finishing the second Flush queues another Publish, which must wait until
        // the first Publish finishes.
        queue.finish_flush(&a, true);
        let waiter = {
            let queue = queue.clone();
            std::thread::spawn(move || queue.pop())
        };
        std::thread::sleep(std::time::Duration::from_millis(40));
        assert!(
            !waiter.is_finished(),
            "second Publish started while first Publish was still running"
        );
        queue.done_pass(&a, Pass::Publish);
        assert_eq!(waiter.join().unwrap(), (a.clone(), Pass::Publish));
        queue.done_pass(&a, Pass::Publish);
        assert!(queue.idle());
    }
}
