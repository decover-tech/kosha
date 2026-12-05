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
//! 5. Keep the lease after a pass that indexed records, so the next pass for
//!    the namespace runs here, on the id index this pod already holds, instead
//!    of on another pod that has to fetch it ([`IndexerLeases`]). The writer
//!    lease renewer keeps a kept lease alive. It is released on the first
//!    tick that finds the namespace with nothing pending, after a pass that
//!    indexed nothing or failed, and on SIGTERM with every other lease. A pod
//!    keeps at most `KOSHA_WAL_INDEXER_CONCURRENCY` namespaces this way (as
//!    many as it indexes at once); a namespace past that is released after
//!    its pass, for any indexer to take. If this pod is killed mid-build, the
//!    WAL records remain durable in object storage; once the lease lapses (or
//!    is released on SIGTERM), another indexer takes over with `token + 1` and
//!    publishes the range without losing any acknowledged writes. Taking a
//!    namespace over reads only its segments' id files, not the segments.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kosha_core::{KoshaError, NamespaceId};
use kosha_write::wal::StripedWalReader;

use crate::{role, AppState};

/// Summary of one WAL-indexer poll tick (logged and asserted in tests).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct WalIndexTickReport {
    pub indexed_namespaces: usize,
    pub indexed_records: usize,
    pub skipped_leased: usize,
    pub fenced: usize,
    pub errors: usize,
}

/// Namespaces whose writer lease this pod's WAL indexer holds: the ones a
/// pass is working on, and the ones it kept after a pass (lease affinity).
///
/// Before, every pass released its lease, so with more than one indexer pod
/// a namespace under continuous ingest moved between pods pass after pass,
/// and each move rebuilt the namespace's id index on the new pod. Keeping
/// the lease while the namespace has pending work keeps it where its id
/// index is. Bounded: at most `KOSHA_WAL_INDEXER_CONCURRENCY` (≤ 32) kept,
/// plus the namespaces of the passes running (≤ the same number).
#[derive(Default)]
pub(crate) struct IndexerLeases {
    /// `true`: kept between passes; `false`: a pass holds it right now.
    held: Mutex<HashMap<NamespaceId, bool>>,
}

impl IndexerLeases {
    fn taken(&self, ns: &NamespaceId) {
        self.held.lock().unwrap().insert(ns.clone(), false);
    }

    /// After a pass that indexed records: keep the lease when fewer than
    /// `cap` namespaces are kept already. Returns whether it was kept.
    fn keep(&self, ns: &NamespaceId, cap: usize) -> bool {
        let mut held = self.held.lock().unwrap();
        let kept = held.iter().filter(|(n, kept)| **kept && *n != ns).count();
        if kept < cap {
            held.insert(ns.clone(), true);
            true
        } else {
            false
        }
    }

    fn forget(&self, ns: &NamespaceId) {
        self.held.lock().unwrap().remove(ns);
    }

    /// Kept namespaces that `keep_if` rejects, removed from the set.
    fn drain_kept(&self, mut keep_if: impl FnMut(&NamespaceId) -> bool) -> Vec<NamespaceId> {
        let mut held = self.held.lock().unwrap();
        let gone: Vec<NamespaceId> = held
            .iter()
            .filter(|(ns, kept)| **kept && !keep_if(ns))
            .map(|(ns, _)| ns.clone())
            .collect();
        for ns in &gone {
            held.remove(ns);
        }
        gone
    }

    #[cfg(test)]
    pub(crate) fn hold_for_test(&self, ns: &NamespaceId, kept: bool) {
        self.held.lock().unwrap().insert(ns.clone(), kept);
    }

    /// Namespaces kept between passes, sorted.
    #[cfg(test)]
    pub(crate) fn kept(&self) -> Vec<NamespaceId> {
        let mut kept: Vec<NamespaceId> = self
            .held
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, kept)| **kept)
            .map(|(ns, _)| ns.clone())
            .collect();
        kept.sort_by(|a, b| a.0.cmp(&b.0));
        kept
    }
}

/// Release the leases this pod's WAL indexer kept on namespaces `keep_if`
/// rejects. A failed release only means the lease lapses on its own.
fn release_kept(state: &AppState, keep_if: impl FnMut(&NamespaceId) -> bool) {
    for ns in state.wal_index_leases.drain_kept(keep_if) {
        state.writer_leases.release(&ns, &state.controller);
    }
}

/// Releases every lease the WAL indexer holds if its thread unwinds: a
/// panicking pass would otherwise leave them to the renewer, which keeps
/// them alive for as long as the process lives, with nothing indexing them.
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
            .map(|mut held| held.drain().map(|(ns, _)| ns).collect())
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
    if state.wal_reader_stores.is_empty() {
        return report;
    }
    let reader = match StripedWalReader::open(&state.wal_reader_stores) {
        Ok(reader) if !reader.is_empty() => reader,
        // Stream has not been initialized by an ingest writer yet.
        Ok(_) => return report,
        Err(error) => {
            eprintln!("WARN: WAL indexer: cannot open WAL stream: {error}");
            // A pod that cannot read the WAL indexes nothing: let others.
            release_kept(state, |_| false);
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

    let pending = match reader.discover_pending_cached(&checkpoints, &state.wal_discovery) {
        Ok(pending) => pending,
        Err(error) => {
            state
                .wal_index_failures
                .record(std::time::Instant::now(), || {
                    format!("failed to scan WAL stream: {error}")
                });
            release_kept(state, |_| false);
            report.errors += 1;
            return report;
        }
    };
    // A kept namespace with nothing pending is idle: release it, so the
    // next indexer to find work there can take it.
    release_kept(state, |ns| pending.iter().any(|(p, _)| p == ns));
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
    // using a work-stealing cursor so large namespaces never block small ones.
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
    // A kept lease is still live here (the renewer keeps it), so this asks
    // no store; one the renewer found taken over is gone from `held` and
    // is acquired again like any other.
    match state.writer_leases.token(ns, &state.controller) {
        Ok(_) => state.wal_index_leases.taken(ns),
        Err(KoshaError::Fenced { .. }) => {
            state.wal_index_leases.forget(ns);
            report.skipped_leased += 1;
            return;
        }
        Err(error) => {
            // A kept lease that lapsed locally (renewals failing) and could
            // not be re-taken: drop it, or the renewer would revive it once
            // the store answers again, held with nothing tracking it.
            state.wal_index_leases.forget(ns);
            state.writer_leases.release(ns, &state.controller);
            eprintln!(
                "WARN: WAL indexer: writer lease acquire for {} failed: {error}",
                ns.0
            );
            report.errors += 1;
            return;
        }
    }

    let outcome = index_one_namespace(state, reader, origin, ns);
    // Keep the lease after a pass that indexed records: more are likely
    // (ingest is still writing), and the next pass is cheapest here. The
    // next tick releases it if nothing is pending by then. Anything else
    // releases it now: nothing was pending, the pass failed (another pod
    // may succeed), or it was fenced (`fence_namespace` already dropped
    // the lease, so `release` is a no-op).
    let keep = matches!(outcome, Ok(records) if records > 0)
        && state.wal_index_leases.keep(ns, wal_indexer_concurrency());
    if !keep {
        state.wal_index_leases.forget(ns);
        state.writer_leases.release(ns, &state.controller);
    }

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
    // Ensure the namespace row exists in the control store so the first
    // manifest CAS succeeds for a brand-new namespace written to the WAL.
    state.ensure_namespace_registered(ns);

    let after = state
        .indexer
        .manifest_cloned(ns)
        .filter(|m| m.wal_origin.as_deref() == Some(origin))
        .map_or(0, |m| m.wal_checkpoint);

    let (_max_lsn, records) = reader.read_namespace_tail(ns, after)?;
    if records.is_empty() {
        return Ok(0);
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
