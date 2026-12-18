//! Single-flight reads of immutable vector ranges. Only physical bytes are
//! shared. Readers still resolve their own manifest, filters, live rows and
//! scores. Each registry belongs to one AppState (one storage root).
#![cfg_attr(not(feature = "s3"), allow(dead_code))]

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex};

use kosha_segment::span_cache::SpanHolds;

use crate::cold_read_plan::RangeReadPlan;

// Full namespace/segment/column path under the data root, offset, length.
type Key = (String, u64, u64);

#[derive(Default)]
pub struct SharedVectorReads {
    active: Mutex<HashMap<Key, Arc<Flight>>>,
}

#[derive(Default)]
struct Flight {
    result: Mutex<Option<Result<SpanHolds, ()>>>,
    ready: Condvar,
}

pub struct Owner<'a> {
    registry: &'a SharedVectorReads,
    key: Key,
    flight: Arc<Flight>,
    published: Option<SpanHolds>,
}

pub struct Waiter {
    pub range: Key,
    flight: Arc<Flight>,
}

impl SharedVectorReads {
    #[cfg(feature = "s3")]
    pub fn from_env() -> Option<Self> {
        matches!(
            std::env::var("KOSHA_KNN_SHARED_READS")
                .as_deref()
                .map(str::trim),
            Ok("1" | "true" | "on")
        )
        .then(Self::default)
    }

    /// Claim the entire batch atomically. Only owned reads remain in the
    /// plan. Execute and publish them all before waiting on any other batch.
    pub fn claim(&self, plan: &mut RangeReadPlan) -> (Vec<Owner<'_>>, Vec<Waiter>) {
        let mut owners = Vec::new();
        let mut waiters = Vec::new();
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        plan.retain_reads(|r| {
            let key = (r.path.clone(), r.start, r.len);
            if let Some(flight) = active.get(&key) {
                waiters.push(Waiter {
                    range: key,
                    flight: flight.clone(),
                });
                false
            } else {
                let flight = Arc::new(Flight::default());
                active.insert(key.clone(), flight.clone());
                owners.push(Owner {
                    registry: self,
                    key,
                    flight,
                    published: None,
                });
                true
            }
        });
        (owners, waiters)
    }
}

impl Owner<'_> {
    /// Called only after the complete span is visible. A queued span is
    /// owned by the writer. An unqueued span needs a hold for every reader.
    pub fn publish(mut self, held: SpanHolds) {
        self.published = Some(held);
    }
}

impl Drop for Owner<'_> {
    fn drop(&mut self) {
        // Also release waiters after a short read, overload or unwind. They
        // may retry under their own request budget, never the owner's.
        self.registry
            .active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key);
        *self.flight.result.lock().unwrap_or_else(|e| e.into_inner()) =
            Some(self.published.take().ok_or(()));
        self.flight.ready.notify_all();
    }
}

impl Waiter {
    pub fn wait(&self, deadline: Option<std::time::Instant>) -> Option<SpanHolds> {
        let state = self.flight.result.lock().unwrap_or_else(|e| e.into_inner());
        let done = if let Some(limit) = deadline {
            self.flight
                .ready
                .wait_timeout_while(
                    state,
                    limit.saturating_duration_since(std::time::Instant::now()),
                    |s| s.is_none(),
                )
                .unwrap_or_else(|e| e.into_inner())
                .0
        } else {
            self.flight
                .ready
                .wait_while(state, |s| s.is_none())
                .unwrap_or_else(|e| e.into_inner())
        };
        done.as_ref()?.as_ref().ok().cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cold_read_plan::RangeFetcher;
    use crate::posting_spans::{fetch_file_spans, FileSpans};
    use crate::span_writes::SpanWriteQueue;
    use kosha_core::KoshaError;
    use kosha_segment::{span_cache::SpanIndex, DOC_VECTORS_FILE};
    use std::sync::mpsc;

    struct Store<F>(F);
    impl<F: Fn(&[Key]) -> Vec<Result<Vec<u8>, KoshaError>>> RangeFetcher for Store<F> {
        fn fetch(&self, ranges: &[Key]) -> Vec<Result<Vec<u8>, KoshaError>> {
            (self.0)(ranges)
        }
    }

    #[test]
    fn overlapping_searches_share_only_complete_reads_and_retain_unqueued_bytes() {
        for fail in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path();
            let registry = SharedVectorReads::default();
            let writes = SpanWriteQueue::new(0, 1024);
            let fetch = |ranges: &[(u64, u64)], store: &dyn RangeFetcher| {
                fetch_file_spans(
                    &[FileSpans {
                        rel: "tenant/ns/seg".into(),
                        segment_dir: dir,
                        file: DOC_VECTORS_FILE,
                        ranges,
                    }],
                    0,
                    store,
                    &writes,
                    Some(&registry),
                    None,
                )
                .0
                .pop()
                .unwrap()
            };
            // Pause the first GET until the second query is fetching its
            // disjoint range. Both queries need [0,8), one via two runs.
            let (started, ready) = mpsc::channel();
            let (resume, paused) = mpsc::channel();
            let second = std::thread::scope(|scope| {
                let first = scope.spawn(move || {
                    fetch(
                        &[(0, 4), (4, 8)],
                        &Store(|r: &[Key]| {
                            assert_eq!(r.len(), 1);
                            started.send(()).unwrap();
                            paused
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .unwrap();
                            vec![Ok(vec![7; if fail { 3 } else { 8 }])]
                        }),
                    )
                });
                ready.recv().unwrap();
                let second = fetch(
                    &[(0, 8), (16, 24)],
                    &Store(|r: &[Key]| {
                        assert_eq!(r.len(), 1);
                        if r[0].1 == 16 {
                            resume.send(()).unwrap();
                        }
                        vec![Ok(vec![9; 8])]
                    }),
                );
                let first = first.join().unwrap();
                assert_eq!(first.gets, 1);
                assert_eq!(first.failed, fail);
                second
            });
            assert!(!second.failed && !second.shed);
            assert_eq!(second.gets, if fail { 2 } else { 1 });
            assert_eq!(second.shared_gets, u64::from(!fail));
            assert_eq!(second.shared_bytes, if fail { 0 } else { 8 });
            assert_eq!(second.held.bytes(), 16);
            let spans = SpanIndex::load(dir, DOC_VECTORS_FILE);
            assert_eq!(spans.read(0, 8), Some(vec![if fail { 9 } else { 7 }; 8]));
            assert_eq!(spans.read(16, 24), Some(vec![9; 8]));
            assert!(registry.active.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn different_paths_never_share_and_abandoned_reads_wake_waiters() {
        let registry = SharedVectorReads::default();
        let plan = |name: &str| RangeReadPlan::new(&[(name.to_owned(), 0, 8)], 0, 100);
        let (owners, _) = registry.claim(&mut plan("a/seg/vector.idx"));
        let (_, waiters) = registry.claim(&mut plan("a/seg/vector.idx"));
        assert_eq!(waiters.len(), 1);
        for other in [
            "b/seg/vector.idx",
            "a/seg2/vector.idx",
            "a/seg/doc_vectors.bin",
        ] {
            let (independent, peers) = registry.claim(&mut plan(other));
            assert_eq!(independent.len(), 1);
            assert!(peers.is_empty());
        }
        assert!(waiters[0].wait(Some(std::time::Instant::now())).is_none());
        drop(owners);
        assert!(waiters[0].wait(None).is_none());
        assert!(registry.active.lock().unwrap().is_empty());
    }
}
