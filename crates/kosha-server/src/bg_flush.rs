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

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};

use kosha_core::NamespaceId;

/// A namespace buffering this many times its flush trigger is flushed by
/// the writing request itself.
pub(crate) const BACKLOG_FACTOR: u64 = 2;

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
    /// Namespaces a worker is flushing now.
    running: HashSet<NamespaceId>,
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
        let mut queued = self.queue.lock().unwrap();
        queued.publish_only.remove(namespace);
        if queued.members.insert(namespace.clone()) {
            queued.order.push_back(namespace.clone());
            drop(queued);
            self.ready.notify_one();
        }
    }

    /// Queue a publish-only pass of `namespace` ([`Pass::Publish`]) unless
    /// a pass of it is already waiting: a waiting flush publishes too.
    pub(crate) fn push_publish(&self, namespace: &NamespaceId) {
        let mut queued = self.queue.lock().unwrap();
        if queued.members.insert(namespace.clone()) {
            queued.publish_only.insert(namespace.clone());
            queued.order.push_back(namespace.clone());
            drop(queued);
            self.ready.notify_one();
        }
    }

    /// The oldest queued namespace no worker is flushing, claimed for the
    /// caller, and the pass it needs; blocks until there is one. Pair with
    /// [`FlushQueue::done`].
    pub(crate) fn pop(&self) -> (NamespaceId, Pass) {
        let mut queued = self.queue.lock().unwrap();
        loop {
            let running = &queued.running;
            if let Some(i) = queued.order.iter().position(|ns| !running.contains(ns)) {
                let namespace = queued.order.remove(i).expect("index in range");
                queued.members.remove(&namespace);
                let pass = if queued.publish_only.remove(&namespace) {
                    Pass::Publish
                } else {
                    Pass::Flush
                };
                queued.running.insert(namespace.clone());
                return (namespace, pass);
            }
            queued = self.ready.wait(queued).unwrap();
        }
    }

    /// The worker that popped `namespace` finished flushing it.
    pub(crate) fn done(&self, namespace: &NamespaceId) {
        self.queue.lock().unwrap().running.remove(namespace);
        // A request for `namespace` made during the flush may be waiting.
        self.ready.notify_all();
    }

    /// Namespaces waiting (`kosha_flush_queue_depth`).
    pub(crate) fn len(&self) -> usize {
        self.queue.lock().unwrap().order.len()
    }

    /// Tests: nothing queued and no flush running.
    #[cfg(test)]
    pub(crate) fn idle(&self) -> bool {
        let queued = self.queue.lock().unwrap();
        queued.order.is_empty() && queued.running.is_empty()
    }
}

/// Whether a namespace holding `docs` / `bytes` unindexed should flush on
/// the writing request rather than wait for a worker.
pub(crate) fn over_backlog(docs: usize, bytes: u64, triggers: (usize, u64)) -> bool {
    let (threshold, flush_bytes) = triggers;
    (docs as u64) >= (threshold as u64).saturating_mul(BACKLOG_FACTOR)
        || (flush_bytes > 0 && bytes >= flush_bytes.saturating_mul(BACKLOG_FACTOR))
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
    }
}
