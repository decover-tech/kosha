//! Fenced WAL-to-segment consumer for `KOSHA_ROLE=indexer` (#254).
//!
//! When `KOSHA_WAL_INDEXING=indexer` (with `KOSHA_WAL_MODE=s3`), ingest pods
//! append writes to the durable S3 WAL without building segments locally, and
//! horizontally-scaled `indexer` pods run this loop:
//!
//! 1. Open a read-only [`WalReader`](kosha_write::wal::WalReader) on the
//!    durable WAL stream.
//! 2. Follow committed manifests from the control store and discover
//!    namespaces whose WAL records extend past their committed `wal_checkpoint`.
//! 3. For each pending namespace, acquire its per-namespace writer lease
//!    (`kosha.writer_leases`). Another indexer holding the lease causes this
//!    pod to skip the namespace and work on others.
//! 4. Re-read the latest committed manifest after taking the lease, replay the
//!    WAL tail `(wal_checkpoint, head]`, build segment(s) with
//!    [`Indexer::index_wal_records`](kosha_write::Indexer::index_wal_records),
//!    and publish via fenced manifest CAS (`compare_and_swap_manifest_fenced`).
//! 5. Release the lease once published. If this pod is killed mid-build, the
//!    WAL records remain durable in object storage; once the lease lapses (or
//!    is released on SIGTERM), another indexer takes over with `token + 1` and
//!    publishes the range without losing any acknowledged writes.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use kosha_core::{KoshaError, NamespaceId};
use kosha_write::wal::WalReader;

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

/// Spawn the background WAL-to-segment indexer loop on `Role::Indexer` pods
/// when `KOSHA_WAL_INDEXING=indexer`.
pub(crate) fn spawn_wal_indexer(state: &Arc<AppState>) {
    if state.role != role::Role::Indexer || state.wal_indexing != role::WalIndexingMode::Indexer {
        return;
    }
    if state.wal_reader_store.is_none() {
        return;
    }
    let poll = state.indexer_wal_poll;
    println!(
        "WAL indexer: on (polling durable WAL every {} ms under per-namespace writer leases)",
        poll.as_millis()
    );
    let weak = Arc::downgrade(state);
    std::thread::Builder::new()
        .name("kosha-wal-indexer".into())
        .spawn(move || loop {
            let Some(state) = weak.upgrade() else {
                return;
            };
            let report = run_wal_indexer_tick(&state);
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
/// unindexed records in the durable WAL stream.
pub(crate) fn run_wal_indexer_tick(state: &AppState) -> WalIndexTickReport {
    let mut report = WalIndexTickReport::default();
    let Some(store) = state.wal_reader_store.as_ref() else {
        return report;
    };
    let reader = match WalReader::open(Arc::clone(store)) {
        Ok(Some(reader)) => reader,
        // Stream has not been initialized by an ingest writer yet.
        Ok(None) => return report,
        Err(error) => {
            eprintln!("WARN: WAL indexer: cannot open WAL stream: {error}");
            report.errors += 1;
            return report;
        }
    };

    state.indexer_follow_all();

    let origin = reader.origin().to_owned();
    let mut checkpoints: HashMap<NamespaceId, u64> = HashMap::new();
    for ns in state.indexer.namespaces() {
        if let Some(manifest) = state.indexer.manifest_cloned(&ns) {
            if manifest.wal_origin.as_deref() == Some(origin.as_str()) {
                checkpoints.insert(ns, manifest.wal_checkpoint);
            }
        }
    }

    let pending = match reader.discover_pending(&checkpoints) {
        Ok(pending) => pending,
        Err(error) => {
            eprintln!("WARN: WAL indexer: failed to scan WAL stream: {error}");
            report.errors += 1;
            return report;
        }
    };

    for (ns, _head_lsn) in pending {
        match state.writer_leases.token(&ns, &state.controller) {
            Ok(_) => {}
            Err(KoshaError::Fenced { .. }) => {
                report.skipped_leased += 1;
                continue;
            }
            Err(error) => {
                eprintln!(
                    "WARN: WAL indexer: writer lease acquire for {} failed: {error}",
                    ns.0
                );
                report.errors += 1;
                continue;
            }
        }

        let outcome = index_one_namespace(state, &reader, &origin, &ns);
        // Release the lease once this namespace's pass finishes so another
        // indexer replica can pick up future work cleanly. If publish was
        // fenced, `fence_namespace` already cleared the local lease entry so
        // `release` is a no-op.
        state.writer_leases.release(&ns, &state.controller);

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
                eprintln!("WARN: WAL indexer: ns={} failed: {error}", ns.0);
                report.errors += 1;
            }
        }
    }

    report
}

/// Index all pending WAL records for `ns` (caller holds the writer lease).
fn index_one_namespace(
    state: &AppState,
    reader: &WalReader,
    origin: &str,
    ns: &NamespaceId,
) -> Result<usize, KoshaError> {
    // Re-read the committed manifest after taking the lease in case another
    // indexer published right before we acquired it.
    state.indexer_follow_namespace(ns)?;
    // Ensure the namespace row exists in the control store so the first
    // manifest CAS succeeds for a brand-new namespace written to the WAL.
    state
        .controller
        .lock()
        .unwrap()
        .ensure_namespace(ns.clone());

    let after = state
        .indexer
        .manifest_cloned(ns)
        .filter(|m| m.wal_origin.as_deref() == Some(origin))
        .map_or(0, |m| m.wal_checkpoint);

    let (_max_lsn, records) = reader.read_namespace_tail(ns, after)?;
    if records.is_empty() {
        return Ok(0);
    }

    // Hydrate existing segments locally before applying upserts/deletes so
    // `prepare_recovery` can inspect existing doc IDs and build tombstones.
    state.hydrate_existing_segments_for_wal_index(ns);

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
