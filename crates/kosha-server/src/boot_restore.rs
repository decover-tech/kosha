//! Boot-time manifest restore (#847).
//!
//! Before the listener starts, every namespace's manifest is restored from
//! the control store. Per segment this costs object-store round trips:
//!
//! * on a writing role with S3, the durability reconciliation: a LIST of
//!   the segment prefix and a GET of its `_COMMIT`, plus a re-upload of a
//!   segment that is not durable;
//! * on every role, a GET of each deletion vector.
//!
//! Run one at a time, ~22K segment refs took ~32 minutes on an ingest pod,
//! longer than its startup probe allowed. Both kinds of work now run on
//! `KOSHA_BOOT_RESTORE_CONCURRENCY` threads (default 16; `1` runs one
//! request at a time, as before). Every thread calls the same
//! [`S3Storage`](crate::s3_storage::S3Storage), so they share its one SDK
//! client, its connection pool and its runtime.
//!
//! Deletion vectors come from each namespace's deletion snapshot (#858)
//! where it holds them: one GET per namespace with at least
//! `KOSHA_DELETION_SNAPSHOT_MIN_VECTORS` vectors, then one per bitmap the
//! snapshot does not hold (written since it was, or every one when it is
//! missing or corrupt). See `deletion_snapshot`.
//!
//! The order is unchanged where it matters: every durability check (and
//! re-upload) finishes before any deletion vector is read, so a deletion
//! vector download into a segment's local directory never races that
//! segment's re-upload, and the manifests are hydrated and handed back in
//! control-store order. The restore still completes before the server
//! listens.

use kosha_core::deletes::DeletionVector;
use kosha_core::{KoshaError, Manifest, NamespaceId, SegmentId};
use std::collections::HashMap;
#[cfg(feature = "s3")]
use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Default number of restore requests in flight, matching hydration's
/// `KOSHA_HYDRATE_CONCURRENCY`.
pub(crate) const DEFAULT_CONCURRENCY: usize = 16;

/// How often a long restore logs its progress.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(10);

/// `KOSHA_BOOT_RESTORE_CONCURRENCY`: threads issuing restore requests at
/// once. Unset, unparseable or `0` is the default.
pub(crate) fn concurrency_from_env() -> usize {
    parse_concurrency(
        std::env::var("KOSHA_BOOT_RESTORE_CONCURRENCY")
            .ok()
            .as_deref(),
    )
}

fn parse_concurrency(value: Option<&str>) -> usize {
    value
        .and_then(|v| v.trim().parse().ok())
        .filter(|n: &usize| *n > 0)
        .unwrap_or(DEFAULT_CONCURRENCY)
}

/// What the durability reconciliation did with one segment.
#[cfg(feature = "s3")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reconciled {
    Durable,
    Reuploaded,
    Failed,
}

/// The restored manifests, in control-store order, with their deletion
/// bitmaps hydrated, and what reconciliation found.
pub(crate) struct Restored {
    pub(crate) manifests: Vec<(NamespaceId, Manifest)>,
    /// Segment refs over every manifest.
    pub(crate) segments: usize,
    /// Segments confirmed durable in S3 (or re-uploaded) by reconciliation,
    /// keyed like `AppState::synced_segments`.
    #[cfg(feature = "s3")]
    pub(crate) synced: HashSet<(NamespaceId, SegmentId)>,
    /// Segments that were not durable and were re-uploaded.
    #[cfg(feature = "s3")]
    pub(crate) reconciled_missing: usize,
    /// Namespaces large enough for a deletion snapshot whose snapshot was
    /// missing or did not hold every bitmap: a writer rewrites them.
    pub(crate) stale_snapshots: Vec<NamespaceId>,
}

/// One boot restore.
pub(crate) struct BootRestore<'a> {
    pub(crate) data_dir: &'a Path,
    #[cfg(feature = "s3")]
    pub(crate) s3: Option<&'a crate::s3_storage::S3Storage>,
    /// Run the durability reconciliation (a writing role with S3).
    #[cfg(feature = "s3")]
    pub(crate) reconcile: bool,
    pub(crate) concurrency: usize,
    /// Deletion snapshot settings (#858).
    pub(crate) snapshots: crate::deletion_snapshot::Settings,
}

impl BootRestore<'_> {
    /// Restore `namespaces`. Panics, like the sequential restore did, if a
    /// deletion vector cannot be read or decoded: serving a manifest with
    /// its deletions missing would resurrect deleted documents.
    pub(crate) fn run(&self, namespaces: Vec<(NamespaceId, Manifest)>) -> Restored {
        let start = Instant::now();
        let concurrency = self.concurrency.max(1);
        let segments: usize = namespaces.iter().map(|(_, m)| m.segments.len()).sum();
        println!(
            "boot restore: {} namespace(s), {segments} segment ref(s), concurrency {concurrency}",
            namespaces.len()
        );

        #[cfg(feature = "s3")]
        let (synced, reconciled_missing, reconcile_failed, checked) =
            self.reconcile_all(&namespaces, concurrency, start);

        // Deletion snapshots (#858): one read per namespace large enough
        // to have one. A bitmap a snapshot holds is not read on its own.
        let store = self.store();
        let snapshots = run_parallel(&namespaces, concurrency, |(ns, manifest)| {
            self.snapshots
                .applies(manifest)
                .then(|| store.read_snapshot(ns))
                .flatten()
        });
        // Deletion vectors no snapshot holds: read in parallel, then
        // decoded per manifest with `deletes::hydrate_with_snapshot`.
        let mut vectors: Vec<(usize, &SegmentId, &DeletionVector)> = Vec::new();
        for (i, (_, manifest)) in namespaces.iter().enumerate() {
            for (segment, vector) in &manifest.deletion_vectors {
                if !snapshots[i]
                    .as_ref()
                    .is_some_and(|s| s.covers(segment, vector))
                {
                    vectors.push((i, segment, vector));
                }
            }
        }
        let progress = Progress::new(
            "deletion vectors",
            namespaces.len(),
            vectors.iter().map(|(i, _, _)| *i),
            start,
        );
        let read = run_parallel(&vectors, concurrency, |&(i, segment, vector)| {
            let result = self.read_vector(&namespaces[i].0, segment, vector);
            progress.item_done(i, result.is_err(), false);
            result
        });
        progress.finish();
        let mut bitmaps: HashMap<(usize, SegmentId), Result<Vec<u8>, KoshaError>> = vectors
            .iter()
            .zip(read)
            .map(|(&(i, segment, _), bytes)| ((i, segment.clone()), bytes))
            .collect();
        let mut from_snapshot = 0;
        let mut vector_count = 0;
        let mut stale_snapshots = Vec::new();
        let mut manifests = Vec::with_capacity(namespaces.len());
        for (i, (ns, mut manifest)) in namespaces.into_iter().enumerate() {
            let stats = kosha_core::deletes::hydrate_with_snapshot(
                &mut manifest,
                snapshots[i].as_ref(),
                |segment, vector| {
                    // Not read above only when a snapshot entry failed to
                    // decode: read it now.
                    bitmaps
                        .remove(&(i, segment.clone()))
                        .unwrap_or_else(|| self.read_vector(&ns, segment, vector))
                },
            )
            .expect("cannot restore manifest deletion bitmaps");
            from_snapshot += stats.from_snapshot;
            vector_count += stats.from_snapshot + stats.read;
            if self.snapshots.applies(&manifest) && (snapshots[i].is_none() || stats.read > 0) {
                stale_snapshots.push(ns.clone());
            }
            manifests.push((ns, manifest));
        }
        let snapshots_found = snapshots.iter().filter(|s| s.is_some()).count();

        #[cfg(feature = "s3")]
        println!(
            "boot restore: done in {:.1}s: {} namespace(s), {segments} segment ref(s), \
             {checked} durability check(s), {reconciled_missing} re-upload(s), \
             {reconcile_failed} failed re-upload(s), {vector_count} deletion vector(s) \
             ({from_snapshot} from {snapshots_found} deletion snapshot(s))",
            start.elapsed().as_secs_f64(),
            manifests.len(),
        );
        #[cfg(not(feature = "s3"))]
        println!(
            "boot restore: done in {:.1}s: {} namespace(s), {segments} segment ref(s), \
             {vector_count} deletion vector(s) ({from_snapshot} from {snapshots_found} \
             deletion snapshot(s))",
            start.elapsed().as_secs_f64(),
            manifests.len(),
        );
        Restored {
            manifests,
            segments,
            #[cfg(feature = "s3")]
            synced,
            #[cfg(feature = "s3")]
            reconciled_missing,
            stale_snapshots,
        }
    }

    fn store(&self) -> crate::deletion_snapshot::Store<'_> {
        crate::deletion_snapshot::Store {
            data_dir: self.data_dir,
            #[cfg(feature = "s3")]
            s3: self.s3,
        }
    }

    fn read_vector(
        &self,
        ns: &NamespaceId,
        segment: &SegmentId,
        vector: &DeletionVector,
    ) -> Result<Vec<u8>, KoshaError> {
        self.store().read_vector(ns, segment, vector)
    }

    /// The boot-time S3 durability reconciliation. It closes the gap
    /// `sync_unsynced_segments_to_s3`'s doc comment describes: a segment
    /// this process never confirmed as uploaded (a fresh `synced_segments`
    /// is always empty at boot) gets a ground-truth S3 check here rather
    /// than waiting for its namespace's *next* flush to notice, which for
    /// an idle namespace might be never.
    ///
    /// Each segment prefix is checked once, even when several manifests
    /// list it (a branch and its parent, #208): the sequential sweep's
    /// second check found it durable after the first had re-uploaded it,
    /// and two concurrent re-uploads of one prefix must not race.
    ///
    /// Returns the synced keys, re-uploads, failed re-uploads and checks.
    #[cfg(feature = "s3")]
    fn reconcile_all(
        &self,
        namespaces: &[(NamespaceId, Manifest)],
        concurrency: usize,
        start: Instant,
    ) -> (HashSet<(NamespaceId, SegmentId)>, usize, usize, usize) {
        let mut synced = HashSet::new();
        let Some(s3) = self.s3.filter(|_| self.reconcile) else {
            return (synced, 0, 0, 0);
        };
        // A branch's inherited segment is checked (and keyed) where it
        // lives (#208).
        let mut seen = HashSet::new();
        let mut prefixes: Vec<(usize, String)> = Vec::new();
        for (i, (ns, manifest)) in namespaces.iter().enumerate() {
            for entry in &manifest.segments {
                let rel = manifest.segment_rel_dir(ns, &entry.segment_id);
                if seen.insert(rel.clone()) {
                    prefixes.push((i, rel));
                }
            }
        }
        let progress = Progress::new(
            "reconcile",
            namespaces.len(),
            prefixes.iter().map(|(i, _)| *i),
            start,
        );
        let outcomes = run_parallel(&prefixes, concurrency, |(i, rel)| {
            let outcome = self.reconcile_one(s3, rel);
            progress.item_done(
                *i,
                outcome == Reconciled::Failed,
                outcome == Reconciled::Reuploaded,
            );
            outcome
        });
        progress.finish();
        let outcomes: HashMap<&str, Reconciled> = prefixes
            .iter()
            .map(|(_, rel)| rel.as_str())
            .zip(outcomes)
            .collect();
        for (ns, manifest) in namespaces {
            for entry in &manifest.segments {
                let rel = manifest.segment_rel_dir(ns, &entry.segment_id);
                if outcomes.get(rel.as_str()) != Some(&Reconciled::Failed) {
                    synced.insert(crate::synced_key(manifest, ns, &entry.segment_id));
                }
            }
        }
        let count = |want| outcomes.values().filter(|o| **o == want).count();
        (
            synced,
            count(Reconciled::Reuploaded),
            count(Reconciled::Failed),
            prefixes.len(),
        )
    }

    #[cfg(feature = "s3")]
    fn reconcile_one(&self, s3: &crate::s3_storage::S3Storage, rel: &str) -> Reconciled {
        let durability = s3.segment_durability(rel);
        if durability.is_durable() {
            return Reconciled::Durable;
        }
        // `Manifest::segment_dir` is `data_dir` joined with this path.
        let seg_path = self.data_dir.join(rel);
        match crate::sync_segment_dir_to_s3(s3, self.data_dir, &seg_path) {
            Ok(()) => {
                println!(
                    "reconciliation: re-uploaded segment not durable in S3 ({durability:?}): {rel}"
                );
                Reconciled::Reuploaded
            }
            Err(e) => {
                eprintln!(
                    "WARN: reconciliation found segment {rel} not durable in S3 \
                     ({durability:?}) and could not re-upload it ({e}) — data loss unless \
                     another copy exists"
                );
                Reconciled::Failed
            }
        }
    }
}

/// `f` over `items` on up to `concurrency` scoped threads, results in
/// input order. One thread (or one item) runs inline on the caller's.
pub(crate) fn run_parallel<T: Sync, R: Send>(
    items: &[T],
    concurrency: usize,
    f: impl Fn(&T) -> R + Sync,
) -> Vec<R> {
    let workers = concurrency.min(items.len());
    if workers <= 1 {
        return items.iter().map(f).collect();
    }
    let next = AtomicUsize::new(0);
    let mut out: Vec<Option<R>> = std::iter::repeat_with(|| None).take(items.len()).collect();
    std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut done = Vec::new();
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        let Some(item) = items.get(i) else { break };
                        done.push((i, f(item)));
                    }
                    done
                })
            })
            .collect();
        for handle in handles {
            // A panicking item (none are expected) fails the boot as it
            // would have on the caller's thread.
            let done = handle
                .join()
                .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            for (i, result) in done {
                out[i] = Some(result);
            }
        }
    });
    out.into_iter()
        .map(|r| r.expect("every item ran"))
        .collect()
}

/// Progress of one restore phase, logged at most every
/// [`PROGRESS_INTERVAL`] so a slow boot is visible.
struct Progress {
    phase: &'static str,
    total: usize,
    namespaces: usize,
    /// Items still to run, per namespace.
    remaining: Vec<AtomicUsize>,
    namespaces_done: AtomicUsize,
    done: AtomicUsize,
    errors: AtomicUsize,
    reuploads: AtomicUsize,
    start: Instant,
    last_log: Mutex<Instant>,
}

impl Progress {
    fn new(
        phase: &'static str,
        namespaces: usize,
        owners: impl Iterator<Item = usize>,
        start: Instant,
    ) -> Self {
        let mut counts = vec![0usize; namespaces];
        let mut total = 0;
        for i in owners {
            counts[i] += 1;
            total += 1;
        }
        let idle = counts.iter().filter(|c| **c == 0).count();
        Self {
            phase,
            total,
            namespaces,
            remaining: counts.into_iter().map(AtomicUsize::new).collect(),
            namespaces_done: AtomicUsize::new(idle),
            done: AtomicUsize::new(0),
            errors: AtomicUsize::new(0),
            reuploads: AtomicUsize::new(0),
            start,
            last_log: Mutex::new(Instant::now()),
        }
    }

    fn item_done(&self, namespace: usize, error: bool, reuploaded: bool) {
        self.done.fetch_add(1, Ordering::Relaxed);
        if error {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
        if reuploaded {
            self.reuploads.fetch_add(1, Ordering::Relaxed);
        }
        if self.remaining[namespace].fetch_sub(1, Ordering::AcqRel) == 1 {
            self.namespaces_done.fetch_add(1, Ordering::Relaxed);
        }
        // `try_lock`: a thread that finds another one logging skips it.
        if let Ok(mut last) = self.last_log.try_lock() {
            if last.elapsed() >= PROGRESS_INTERVAL {
                *last = Instant::now();
                self.log();
            }
        }
    }

    fn log(&self) {
        println!(
            "boot restore: {} {}/{} done, {}/{} namespace(s) done, {} re-upload(s), \
             {} error(s), elapsed {:.1}s",
            self.phase,
            self.done.load(Ordering::Relaxed),
            self.total,
            self.namespaces_done.load(Ordering::Relaxed),
            self.namespaces,
            self.reuploads.load(Ordering::Relaxed),
            self.errors.load(Ordering::Relaxed),
            self.start.elapsed().as_secs_f64(),
        );
    }

    fn finish(&self) {
        if self.total > 0 {
            self.log();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrency_defaults_to_sixteen_and_one_is_sequential() {
        assert_eq!(parse_concurrency(None), 16);
        assert_eq!(parse_concurrency(Some("")), 16);
        assert_eq!(parse_concurrency(Some("0")), 16);
        assert_eq!(parse_concurrency(Some("nope")), 16);
        assert_eq!(parse_concurrency(Some("1")), 1);
        assert_eq!(parse_concurrency(Some(" 64 ")), 64);
    }

    #[test]
    fn run_parallel_keeps_input_order_and_bounds_threads() {
        let items: Vec<usize> = (0..500).collect();
        let in_flight = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let out = run_parallel(&items, 8, |&i| {
            let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            std::thread::sleep(Duration::from_micros(200));
            in_flight.fetch_sub(1, Ordering::SeqCst);
            i * 2
        });
        assert_eq!(out, items.iter().map(|i| i * 2).collect::<Vec<_>>());
        assert!(peak.load(Ordering::SeqCst) <= 8);
        assert_eq!(run_parallel(&items[..3], 1, |&i| i), vec![0, 1, 2]);
        assert!(run_parallel(&Vec::<usize>::new(), 8, |&i| i).is_empty());
    }

    #[test]
    fn progress_counts_namespaces_with_no_items_as_done() {
        let items = [(0usize, ()), (0, ()), (2, ())];
        let progress = Progress::new("t", 3, items.iter().map(|(i, _)| *i), Instant::now());
        assert_eq!(progress.namespaces_done.load(Ordering::Relaxed), 1);
        progress.item_done(0, false, false);
        progress.item_done(2, true, false);
        assert_eq!(progress.namespaces_done.load(Ordering::Relaxed), 2);
        progress.item_done(0, false, true);
        assert_eq!(progress.namespaces_done.load(Ordering::Relaxed), 3);
        assert_eq!(progress.errors.load(Ordering::Relaxed), 1);
        assert_eq!(progress.reuploads.load(Ordering::Relaxed), 1);
    }
}
