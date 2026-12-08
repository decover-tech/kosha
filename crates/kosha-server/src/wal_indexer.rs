//! Fenced WAL-to-segment consumer for `KOSHA_ROLE=indexer` (#254, Phase V.2).
//!
//! When `KOSHA_WAL_INDEXING=indexer` (with `KOSHA_WAL_MODE=s3`), ingest pods
//! append writes to the durable S3 WAL (single or striped via
//! `KOSHA_WAL_STRIPES`) without building segments locally, and
//! horizontally-scaled `indexer` pods run this loop:
//!
//! 1. Open a read-only [`StripedWalReader`](kosha_write::wal::StripedWalReader)
//!    across all configured WAL stripes.
//! 2. Follow committed manifests from the control store and discover
//!    namespaces whose WAL records extend past their committed `wal_checkpoint`
//!    (in parallel across stripes). Only objects not seen on an earlier pass
//!    are fetched, and only their frame headers and namespaces are read
//!    ([`DiscoveryCache`](kosha_write::wal::DiscoveryCache)).
//! 3. Process pending namespaces concurrently across a bounded worker pool
//!    (`KOSHA_WAL_INDEXER_CONCURRENCY`, default 4). For each pending namespace,
//!    acquire its per-namespace writer lease (`kosha.writer_leases`); another
//!    indexer holding the lease causes this pod to skip it and work on others.
//! 4. Re-read the latest committed manifest after taking the lease, replay the
//!    WAL tail `(wal_checkpoint, head]`, build segment(s) with
//!    [`Indexer::index_wal_records`](kosha_write::Indexer::index_wal_records),
//!    and publish via fenced manifest CAS (`compare_and_swap_manifest_fenced`).
//! 5. Release the lease once published. On SIGTERM a namespace in progress
//!    finishes and publishes within the shutdown grace (`shutdown`), and no
//!    other starts. If this pod is killed mid-build, the WAL records remain
//!    durable in object storage; once the lease lapses (or is released on
//!    SIGTERM), another indexer takes over with `token + 1` and publishes the
//!    range without losing any acknowledged writes. Taking a namespace over
//!    reads only its segments' id files, not the segments.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kosha_core::{KoshaError, NamespaceId};
use kosha_write::wal::StripedWalReader;

use crate::{role, AppState};

/// How often a skip of a deleted namespace's WAL records is logged.
const DELETED_SKIP_WARN_EVERY: Duration = Duration::from_secs(300);

/// Summary of one WAL-indexer poll tick (logged and asserted in tests).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct WalIndexTickReport {
    pub indexed_namespaces: usize,
    pub indexed_records: usize,
    pub skipped_leased: usize,
    pub fenced: usize,
    pub errors: usize,
}

/// Namespaces whose writer lease a WAL-indexer pass on this pod holds right
/// now, so [`ReleaseOnPanic`] can hand them back. At most
/// `KOSHA_WAL_INDEXER_CONCURRENCY` (≤ 32) entries: one per running pass.
#[derive(Default)]
pub(crate) struct IndexerLeases {
    held: Mutex<HashSet<NamespaceId>>,
}

impl IndexerLeases {
    fn taken(&self, ns: &NamespaceId) {
        self.held.lock().unwrap().insert(ns.clone());
    }

    fn released(&self, ns: &NamespaceId) {
        self.held.lock().unwrap().remove(ns);
    }

    /// How many passes hold a lease right now.
    #[cfg(test)]
    pub(crate) fn in_pass(&self) -> usize {
        self.held.lock().unwrap().len()
    }

    #[cfg(test)]
    pub(crate) fn hold_for_test(&self, ns: &NamespaceId) {
        self.held.lock().unwrap().insert(ns.clone());
    }
}

/// Releases the leases of the WAL-indexer passes running when its thread
/// unwinds: a panicking pass never reached its release, and the renewer
/// kept that lease alive for as long as the process lived, so no other
/// indexer could take the namespace and its WAL went unindexed.
pub(crate) struct ReleaseOnPanic<'a>(pub(crate) &'a AppState);

impl Drop for ReleaseOnPanic<'_> {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            return;
        }
        let held: Vec<NamespaceId> = self
            .0
            .wal_index_leases
            .held
            .lock()
            .map(|mut held| held.drain().collect())
            .unwrap_or_default();
        for ns in held {
            self.0.writer_leases.release(&ns, &self.0.controller);
        }
    }
}

fn wal_indexer_concurrency() -> usize {
    std::env::var("KOSHA_WAL_INDEXER_CONCURRENCY")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(4)
        .min(32)
}

/// Spawn the background WAL-to-segment indexer loop on `Role::Indexer` pods
/// when `KOSHA_WAL_INDEXING=indexer`.
pub(crate) fn spawn_wal_indexer(state: &Arc<AppState>) {
    if state.role != role::Role::Indexer || state.wal_indexing != role::WalIndexingMode::Indexer {
        return;
    }
    if state.wal_reader_stores.is_empty() {
        return;
    }
    let poll = state.indexer_wal_poll;
    let workers = wal_indexer_concurrency();
    println!(
        "WAL indexer: on (polling {} WAL stripe(s) every {} ms, concurrency={workers}, under per-namespace writer leases)",
        state.wal_reader_stores.len(),
        poll.as_millis()
    );
    let weak = Arc::downgrade(state);
    std::thread::Builder::new()
        .name("kosha-wal-indexer".into())
        .spawn(move || loop {
            let Some(state) = weak.upgrade() else {
                return;
            };
            let release_on_panic = ReleaseOnPanic(&state);
            let report = run_wal_indexer_tick(&state);
            drop(release_on_panic);
            if report.indexed_namespaces > 0 || report.fenced > 0 || report.errors > 0 {
                println!(
                    "WAL indexer tick: indexed_ns={} indexed_records={} skipped_leased={} fenced={} errors={}",
                    report.indexed_namespaces,
                    report.indexed_records,
                    report.skipped_leased,
                    report.fenced,
                    report.errors
                );
            }
            drop(state);
            std::thread::sleep(poll);
        })
        .expect("failed to spawn WAL indexer thread");
}

/// Execute one WAL-to-segment indexing pass across every namespace with
/// unindexed records in the durable WAL stream(s).
pub(crate) fn run_wal_indexer_tick(state: &AppState) -> WalIndexTickReport {
    let mut report = WalIndexTickReport::default();
    // Shutting down: no new pass (`shutdown`).
    if state.wal_reader_stores.is_empty() || state.shutdown.draining() {
        return report;
    }
    let reader = match StripedWalReader::open(&state.wal_reader_stores) {
        Ok(reader) if !reader.is_empty() => reader,
        // Stream has not been initialized by an ingest writer yet.
        Ok(_) => return report,
        Err(error) => {
            eprintln!("WARN: WAL indexer: cannot open WAL stream: {error}");
            report.errors += 1;
            return report;
        }
    };

    state.indexer_follow_all();

    let mut checkpoints: HashMap<(NamespaceId, String), u64> = HashMap::new();
    for ns in state.indexer.namespaces() {
        if let Some(manifest) = state.indexer.manifest_cloned(&ns) {
            if let Some(origin) = manifest.wal_origin {
                checkpoints.insert((ns, origin), manifest.wal_checkpoint);
            }
        }
    }

    let mut pending = match reader.discover_pending_cached(&checkpoints, &state.wal_discovery) {
        Ok(pending) => pending,
        Err(error) => {
            state
                .wal_index_failures
                .record(std::time::Instant::now(), || {
                    format!("failed to scan WAL stream: {error}")
                });
            report.errors += 1;
            return report;
        }
    };
    // A namespace whose last commit failed after its records were applied
    // locally: the local `wal_checkpoint` above already covers them, so
    // discovery reports nothing, yet they are not committed. Retry its
    // publish here; an indexer pod has no idle-flush timer and following
    // does not publish, so nothing else would until the next write.
    let running = state.compaction.running_namespaces();
    for ns in state.indexer.namespaces() {
        if !running.contains(&ns)
            && state.publication_behind(&ns)
            && !pending.iter().any(|(pending, _)| *pending == ns)
        {
            pending.push((ns, 0));
        }
    }
    if pending.is_empty() {
        return report;
    }

    let workers = wal_indexer_concurrency().min(pending.len()).max(1);
    if workers == 1 {
        for (ns, _head_lsn) in &pending {
            process_pending_namespace(state, &reader, ns, &mut report);
        }
        return report;
    }

    // Phase V.2: fan out namespace WAL indexing across a bounded worker pool
    // using a work-stealing cursor, so a large namespace never keeps a small
    // one from being picked up. Their segment builds still share the pod-wide
    // build bound (`with_max_concurrent_segment_builds`): a small namespace's
    // round can wait for a slot held by a large namespace's chunk.
    let next_idx = AtomicUsize::new(0);
    let partial_reports: Vec<WalIndexTickReport> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|_| {
                let pending = &pending;
                let reader = &reader;
                let next_idx = &next_idx;
                scope.spawn(move || {
                    let mut local = WalIndexTickReport::default();
                    loop {
                        let i = next_idx.fetch_add(1, Ordering::Relaxed);
                        let Some((ns, _)) = pending.get(i) else {
                            break;
                        };
                        process_pending_namespace(state, reader, ns, &mut local);
                    }
                    local
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("WAL indexer worker panicked"))
            .collect()
    });

    for local in partial_reports {
        report.indexed_namespaces += local.indexed_namespaces;
        report.indexed_records += local.indexed_records;
        report.skipped_leased += local.skipped_leased;
        report.fenced += local.fenced;
        report.errors += local.errors;
    }
    report
}

fn process_pending_namespace(
    state: &AppState,
    reader: &StripedWalReader,
    ns: &NamespaceId,
    report: &mut WalIndexTickReport,
) {
    let Some(origin) = reader.origin_for(ns) else {
        return;
    };
    // SIGTERM waits for this namespace's build and publication; once
    // shutdown has begun the rest of the tick starts none (their records
    // stay in the WAL for the next indexer).
    let Some(_build) = state.shutdown.start_build() else {
        return;
    };
    match state.writer_leases.token(ns, &state.controller) {
        Ok(_) => state.wal_index_leases.taken(ns),
        Err(KoshaError::Fenced { .. }) => {
            report.skipped_leased += 1;
            return;
        }
        Err(error) => {
            eprintln!(
                "WARN: WAL indexer: writer lease acquire for {} failed: {error}",
                ns.0
            );
            report.errors += 1;
            return;
        }
    }

    let outcome = index_one_namespace(state, reader, origin, ns);
    // Release the lease once this namespace's pass finishes so another
    // indexer replica can pick up future work cleanly. If publish was
    // fenced, `fence_namespace` already cleared the local lease entry so
    // `release` is a no-op.
    state.writer_leases.release(ns, &state.controller);
    state.wal_index_leases.released(ns);

    match outcome {
        Ok(0) => {}
        Ok(records) => {
            report.indexed_namespaces += 1;
            report.indexed_records += records;
        }
        Err(KoshaError::Fenced { .. }) => {
            report.fenced += 1;
        }
        Err(error) => {
            // Fails again every poll until fixed; its WAL stays unreclaimed.
            state
                .wal_index_failures
                .record(std::time::Instant::now(), || {
                    format!("ns={} failed: {error}", ns.0)
                });
            report.errors += 1;
        }
    }
}

/// Index all pending WAL records for `ns` (caller holds the writer lease).
fn index_one_namespace(
    state: &AppState,
    reader: &StripedWalReader,
    origin: &str,
    ns: &NamespaceId,
) -> Result<usize, KoshaError> {
    // Re-read the committed manifest after taking the lease in case another
    // indexer published right before we acquired it.
    state.indexer_follow_namespace(ns)?;

    let after = state
        .indexer
        .manifest_cloned(ns)
        .filter(|m| m.wal_origin.as_deref() == Some(origin))
        .map_or(0, |m| m.wal_checkpoint);

    let (_max_lsn, records) = reader.read_namespace_tail(ns, after)?;
    #[cfg(test)]
    let records = match *state.wal_tail_cap.lock().unwrap() {
        Some(cap) => records.into_iter().take(cap).collect(),
        None => records,
    };
    if records.is_empty() {
        // Records applied by a pass whose commit failed: the tail past the
        // local checkpoint is empty, but they still need publishing.
        if state.publication_behind(ns) {
            state.publish_namespace(ns)?;
        }
        return Ok(0);
    }
    // Only with records to apply: a namespace deleted since its state here
    // was dropped (`indexer_follow_namespace`) is no longer registered on
    // this pod, and registering it would bring it back, empty.
    // A namespace with WAL records but no rows is either brand new (its
    // ingest's registration failed; the ingest pod never publishes in this
    // mode) or deleted. A brand-new one is registered here so the first
    // manifest CAS succeeds. A deleted one is not re-created from records
    // written before the delete (or before their writer learned of it):
    // the delete wins, as on a writer (`discard_deleted_incarnation`), and
    // the stream's writer discards them when it learns of the delete. One
    // that exists is not registered again: a delete after this check
    // revokes the lease this pass publishes under, so its CAS is fenced
    // (`ControlStore::delete_namespace`) instead of re-creating the rows.
    let stored = state.controller.lock().unwrap().manifest_version(ns)?;
    if stored.is_none() {
        let retired = state.controller.lock().unwrap().retired_version(ns)?;
        if let Some(retired) = retired {
            // Every tick until the stream's writer discards them, so at most
            // one line per `DELETED_SKIP_WARN_EVERY` for all namespaces.
            static LAST_WARN: Mutex<Option<Instant>> = Mutex::new(None);
            let mut last = LAST_WARN.lock().unwrap();
            if last.is_none_or(|at| at.elapsed() >= DELETED_SKIP_WARN_EVERY) {
                *last = Some(Instant::now());
                eprintln!(
                    "WARN: WAL indexer: ns={} has WAL records but was deleted (retired at \
                     version {retired}); not re-creating it from them (such skips are logged \
                     at most every {}s)",
                    ns.0,
                    DELETED_SKIP_WARN_EVERY.as_secs()
                );
            }
            return Ok(0);
        }
        state.ensure_namespace_registered(ns);
    }

    // Applying the records needs the ids of the documents already in
    // segments, to delete the copies they replace or delete: the id index.
    // With a `DocIdFetcher` installed the flush catches the id index up
    // itself, fetching only each new segment's id files (#832; on a pod
    // that just took the namespace over, every segment's). Without one,
    // make the segments local first, as before.
    if !state.indexer.fetches_doc_ids() {
        state.hydrate_existing_segments_for_wal_index(ns);
    }

    let record_count = records.len();
    let flushed = state.indexer.index_wal_records(ns, origin, &records)?;
    if !flushed {
        return Ok(0);
    }

    // Publish under the writer lease's fencing token.
    state.publish_namespace(ns)?;
    Ok(record_count)
}

#[allow(dead_code)]
pub(crate) const DEFAULT_POLL: Duration = Duration::from_millis(role::DEFAULT_INDEXER_WAL_POLL_MS);
