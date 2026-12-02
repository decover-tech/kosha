//! Background flush and publication of full write buffers (#785).
//!
//! Before this, a write that filled its namespace's buffer
//! (`KOSHA_FLUSH_THRESHOLD`) built the segment, uploaded it and published
//! the manifest before answering, and every later write to the namespace
//! published again, queueing on the namespace's publication lock behind
//! the others. Under a bulk load most of a write's time went there.
//!
//! Now the indexer hands a full namespace to [`FlushQueue::request`] and
//! the write answers once its WAL record is durable. `KOSHA_FLUSH_WORKERS`
//! threads flush and publish queued namespaces, one pass per namespace at a
//! time; a namespace asked for again while its pass runs gets one more
//! pass after it. The unindexed-backlog cap (`KOSHA_MAX_UNINDEXED_*`, 429
//! with `Retry-After`) bounds what piles up if they fall behind.
//!
//! A pass that fails marks its namespace: until a later pass succeeds,
//! writes to it publish on their own thread again (the pre-#785 path), so
//! the failure reaches clients as an error instead of only the log. The
//! idle-flush timer retries a failed namespace as before.
//!
//! `KOSHA_BACKGROUND_FLUSH=off` keeps the old behaviour. Started only where
//! the idle-flush timer runs: a pod that accepts writes and builds its own
//! segments.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Condvar, Mutex};

use kosha_core::NamespaceId;

/// `KOSHA_FLUSH_WORKERS` default.
pub(crate) const DEFAULT_FLUSH_WORKERS: usize = 4;

/// `KOSHA_BACKGROUND_FLUSH` (default on) and `KOSHA_FLUSH_WORKERS` (1..=64).
/// `None` when background flushing is off.
pub(crate) fn workers_from_env() -> Option<usize> {
    parse_workers(
        std::env::var("KOSHA_BACKGROUND_FLUSH").ok().as_deref(),
        std::env::var("KOSHA_FLUSH_WORKERS").ok().as_deref(),
    )
}

fn parse_workers(enabled: Option<&str>, workers: Option<&str>) -> Option<usize> {
    let off = enabled
        .map(|v| v.trim().to_ascii_lowercase())
        .is_some_and(|v| matches!(v.as_str(), "off" | "false" | "0"));
    if off {
        return None;
    }
    let n = match workers.map(str::trim) {
        None | Some("") => DEFAULT_FLUSH_WORKERS,
        Some(v) => v.parse::<usize>().unwrap_or_else(|_| {
            eprintln!(
                "WARN: KOSHA_FLUSH_WORKERS={v} is not a number; using {DEFAULT_FLUSH_WORKERS}"
            );
            DEFAULT_FLUSH_WORKERS
        }),
    };
    Some(n.clamp(1, 64))
}

#[derive(Debug, Default)]
struct Inner {
    /// Namespaces waiting for a pass, oldest first; each at most once.
    queue: VecDeque<NamespaceId>,
    queued: HashSet<NamespaceId>,
    /// Namespaces a worker is flushing now.
    running: HashSet<NamespaceId>,
    /// Namespaces whose last pass failed.
    failed: HashSet<NamespaceId>,
}

/// Namespaces waiting to be flushed and published, and the workers' state.
#[derive(Debug, Default)]
pub(crate) struct FlushQueue {
    inner: Mutex<Inner>,
    ready: Condvar,
    /// Whether workers were started (and the indexer hands flushes here).
    active: std::sync::atomic::AtomicBool,
}

impl FlushQueue {
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Queue `namespace` for a pass, unless it is already waiting.
    pub(crate) fn request(&self, namespace: &NamespaceId) {
        let mut inner = self.lock();
        if inner.queued.insert(namespace.clone()) {
            inner.queue.push_back(namespace.clone());
            self.ready.notify_one();
        }
    }

    /// Whether background flushing is on, so writes need not publish.
    pub(crate) fn active(&self) -> bool {
        self.active.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether `namespace`'s last background pass failed.
    pub(crate) fn failed(&self, namespace: &NamespaceId) -> bool {
        self.lock().failed.contains(namespace)
    }

    /// Tests: nothing queued and no pass running.
    #[cfg(test)]
    pub(crate) fn idle(&self) -> bool {
        let inner = self.lock();
        inner.queue.is_empty() && inner.running.is_empty()
    }

    /// Tests: record a failed pass of `namespace` without running one.
    #[cfg(test)]
    pub(crate) fn mark_failed(&self, namespace: &NamespaceId) {
        self.lock().failed.insert(namespace.clone());
    }

    /// Namespaces waiting, for metrics.
    pub(crate) fn depth(&self) -> usize {
        self.lock().queue.len()
    }

    /// Block until a queued namespace no worker is flushing is available,
    /// and claim it.
    fn take(&self) -> NamespaceId {
        let mut inner = self.lock();
        loop {
            let running = &inner.running;
            if let Some(i) = inner.queue.iter().position(|ns| !running.contains(ns)) {
                let ns = inner.queue.remove(i).expect("index in range");
                inner.queued.remove(&ns);
                inner.running.insert(ns.clone());
                return ns;
            }
            inner = self.ready.wait(inner).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// A worker finished its pass of `namespace`.
    fn done(&self, namespace: &NamespaceId, ok: bool) {
        let mut inner = self.lock();
        inner.running.remove(namespace);
        if ok {
            inner.failed.remove(namespace);
        } else {
            inner.failed.insert(namespace.clone());
        }
        // A request that arrived during the pass may be waiting on it.
        self.ready.notify_all();
    }

    /// Start `workers` threads running `pass` on queued namespaces, and mark
    /// the queue active.
    pub(crate) fn spawn<F>(self: &Arc<Self>, workers: usize, pass: F)
    where
        F: Fn(&NamespaceId) -> Result<(), String> + Send + Sync + 'static,
    {
        let pass = Arc::new(pass);
        for i in 0..workers {
            let queue = Arc::clone(self);
            let pass = Arc::clone(&pass);
            std::thread::Builder::new()
                .name(format!("kosha-flush-{i}"))
                .spawn(move || loop {
                    let ns = queue.take();
                    let ok = match pass(&ns) {
                        Ok(()) => true,
                        Err(error) => {
                            eprintln!("background flush of namespace {} failed: {error}", ns.0);
                            false
                        }
                    };
                    queue.done(&ns, ok);
                })
                .expect("failed to spawn flush worker");
        }
        self.active
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    fn ns(name: &str) -> NamespaceId {
        NamespaceId(name.into())
    }

    fn wait_until(what: &str, mut f: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !f() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn parses_switch_and_worker_count() {
        assert_eq!(parse_workers(None, None), Some(DEFAULT_FLUSH_WORKERS));
        assert_eq!(parse_workers(Some("on"), Some("8")), Some(8));
        assert_eq!(parse_workers(Some("off"), Some("8")), None);
        assert_eq!(parse_workers(Some("FALSE"), None), None);
        assert_eq!(parse_workers(None, Some("0")), Some(1));
        assert_eq!(parse_workers(None, Some("1000")), Some(64));
        assert_eq!(parse_workers(None, Some("x")), Some(DEFAULT_FLUSH_WORKERS));
    }

    #[test]
    fn a_namespace_is_queued_once_and_never_flushed_by_two_workers_at_once() {
        let queue = Arc::new(FlushQueue::default());
        let running = Arc::new(AtomicUsize::new(0));
        let overlap = Arc::new(AtomicUsize::new(0));
        let passes = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(Mutex::new(()));
        let hold = gate.lock().unwrap();
        {
            let (running, overlap, passes, gate) = (
                running.clone(),
                overlap.clone(),
                passes.clone(),
                gate.clone(),
            );
            queue.spawn(4, move |_| {
                if running.fetch_add(1, Ordering::SeqCst) > 0 {
                    overlap.fetch_add(1, Ordering::SeqCst);
                }
                drop(gate.lock().unwrap());
                running.fetch_sub(1, Ordering::SeqCst);
                passes.fetch_add(1, Ordering::SeqCst);
                Ok(())
            });
        }
        assert!(queue.active());
        queue.request(&ns("a"));
        wait_until("the first pass to start", || {
            running.load(Ordering::SeqCst) == 1
        });
        // Asked for three more times while its pass runs: one more pass.
        for _ in 0..3 {
            queue.request(&ns("a"));
        }
        assert_eq!(queue.depth(), 1);
        drop(hold);
        wait_until("two passes", || passes.load(Ordering::SeqCst) == 2);
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(passes.load(Ordering::SeqCst), 2);
        assert_eq!(overlap.load(Ordering::SeqCst), 0);
        assert_eq!(queue.depth(), 0);
    }

    #[test]
    fn a_failed_pass_marks_the_namespace_until_one_succeeds() {
        let queue = Arc::new(FlushQueue::default());
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let passes = Arc::new(AtomicUsize::new(0));
        {
            let (fail, passes) = (fail.clone(), passes.clone());
            queue.spawn(2, move |_| {
                passes.fetch_add(1, Ordering::SeqCst);
                if fail.load(Ordering::SeqCst) {
                    Err("s3 down".into())
                } else {
                    Ok(())
                }
            });
        }
        queue.request(&ns("a"));
        wait_until("the failure", || queue.failed(&ns("a")));
        assert!(!queue.failed(&ns("b")));
        fail.store(false, Ordering::SeqCst);
        queue.request(&ns("a"));
        wait_until("recovery", || !queue.failed(&ns("a")));
        assert_eq!(passes.load(Ordering::SeqCst), 2);
    }
}
