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
//!    WAL tail `(wal_checkpoint, head]` in rounds of `KOSHA_WAL_ROUND_BYTES`
//!    ([`wal_round_bytes`]), build each round's segment(s) with
//!    [`Indexer::index_wal_round`](kosha_write::Indexer::index_wal_round),
//!    and publish via fenced manifest CAS (`compare_and_swap_manifest_fenced`),
//!    reading the next round and publishing the previous one while a round
//!    builds ([`index_rounds`]).
//! 5. Release the lease once published. On SIGTERM a namespace in progress
//!    finishes and publishes within the shutdown grace (`shutdown`), and no
//!    other starts. If this pod is killed mid-build, the WAL records remain
//!    durable in object storage; once the lease lapses (or is released on
//!    SIGTERM), another indexer takes over with `token + 1` and publishes the
//!    range without losing any acknowledged writes. Taking a namespace over
//!    reads only its segments' id files, not the segments.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use kosha_core::{KoshaError, NamespaceId};
use kosha_write::wal::{RecoveredRecords, StripedWalReader};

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

pub(crate) fn wal_indexer_concurrency() -> usize {
    std::env::var("KOSHA_WAL_INDEXER_CONCURRENCY")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(4)
        .min(32)
}

/// `KOSHA_WAL_ROUND_BYTES` when unset or unparsable: 256 MiB of WAL
/// records per round.
pub(crate) const DEFAULT_WAL_ROUND_BYTES: u64 = 256 << 20;

/// `KOSHA_WAL_ROUND_BYTES` from the variable's value, if set: the
/// configured round size, `0` for the whole tail in one round
/// ([`wal_round_bytes`]).
pub(crate) fn wal_round_bytes_from(value: Option<&str>) -> u64 {
    value
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_WAL_ROUND_BYTES)
}

/// Bytes of WAL records ([`kosha_write::wal::wal_record_bytes`]) one round
/// of a pass takes, or `None` for the whole tail in one round.
///
/// `configured` is `KOSHA_WAL_ROUND_BYTES` ([`DEFAULT_WAL_ROUND_BYTES`]);
/// `0` turns rounds off. With a container memory limit the size is
/// clamped to `limit / (6 x concurrency)`: up to `concurrency` passes
/// (`KOSHA_WAL_INDEXER_CONCURRENCY`) run at once, each holds up to two
/// rounds' records ([`index_rounds`]: one being read, one being built), and
/// building a round holds its documents again in the write buffer and the
/// segment builders, so the factor leaves room for those copies rather
/// than letting the rounds alone fill the limit. Without a limit the
/// configured size stands.
///
/// The bound is in record bytes, not resident memory: segment builders
/// also take `KOSHA_SEGMENT_BUILD_MEMORY_BYTES` each, so this caps what the
/// pipeline adds per round in flight rather than the pod's peak.
pub(crate) fn wal_round_bytes(
    configured: u64,
    memory_limit: Option<u64>,
    concurrency: usize,
) -> Option<u64> {
    if configured == 0 {
        return None;
    }
    let clamp = memory_limit.map_or(u64::MAX, |limit| {
        (limit / (concurrency.max(1) as u64 * 6)).max(1)
    });
    Some(configured.min(clamp))
}

/// The startup log for the round size [`wal_round_bytes`] picks from
/// `raw` (`KOSHA_WAL_ROUND_BYTES`, if set), `memory_limit` and
/// `concurrency`: one line with the setting, the clamp and the size in
/// effect, and WARNs for a value that does not parse (the default is used)
/// and for a clamp that cuts the setting down. Only describes; the size
/// itself comes from [`wal_round_bytes`].
pub(crate) fn wal_round_bytes_log(
    raw: Option<&str>,
    memory_limit: Option<u64>,
    concurrency: usize,
) -> (String, Vec<String>) {
    let configured = wal_round_bytes_from(raw);
    let effective = wal_round_bytes(configured, memory_limit, concurrency);
    let clamp = memory_limit.map(|limit| wal_round_bytes(u64::MAX, Some(limit), concurrency));
    let mut warnings = Vec::new();
    if let Some(value) = raw.filter(|v| v.trim().parse::<u64>().is_err()) {
        warnings.push(format!(
            "WARN: KOSHA_WAL_ROUND_BYTES={value:?} is not a byte count; using the default \
             {DEFAULT_WAL_ROUND_BYTES}"
        ));
    }
    if let (Some(Some(clamp)), Some(effective)) = (clamp, effective) {
        if effective < configured {
            warnings.push(format!(
                "WARN: KOSHA_WAL_ROUND_BYTES={configured} clamped to {clamp} bytes per round \
                 (memory limit {} / (6 x {} concurrent passes))",
                memory_limit.unwrap_or_default(),
                concurrency.max(1),
            ));
        }
    }
    let setting = match raw {
        Some(value) => format!("{configured} (KOSHA_WAL_ROUND_BYTES={value:?})"),
        None => format!("{configured} (default)"),
    };
    let clamp = match clamp.flatten() {
        Some(clamp) => format!("{clamp} (memory limit / (6 x {}))", concurrency.max(1)),
        None => "none (no memory limit)".to_owned(),
    };
    let effective = match effective {
        Some(bytes) => format!("{bytes} bytes"),
        None => "whole tail (no rounds)".to_owned(),
    };
    (
        format!("WAL indexer round size: setting {setting}, clamp {clamp}, in effect {effective}"),
        warnings,
    )
}

/// The container's memory limit from its cgroup (v2 `memory.max`, else v1
/// `memory.limit_in_bytes`), or `None` outside a cgroup or without a
/// limit (v2 `max`; v1 reports a page-rounded `i64::MAX`).
pub(crate) fn cgroup_memory_limit() -> Option<u64> {
    [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ]
    .iter()
    .find_map(|path| std::fs::read_to_string(path).ok())
    .and_then(|text| text.trim().parse::<u64>().ok())
    .filter(|limit| *limit < 1 << 60)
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
    // A namespace whose last commit failed after its rounds were applied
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

    // Records of the rounds committed before an error count too.
    let (records, outcome) = match outcome {
        Ok(records) => (records, Ok(())),
        Err(PassError { committed, error }) => (committed, Err(error)),
    };
    if records > 0 {
        report.indexed_namespaces += 1;
        report.indexed_records += records;
    }
    match outcome {
        Ok(()) => {}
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

/// Tests: [`AppState`]'s hook run right before a round is applied.
#[cfg(test)]
pub(crate) type RoundHook = Box<dyn FnMut(u64) + Send>;

/// A pass that failed after committing some of its rounds: their records,
/// and the error that ended it.
#[derive(Debug)]
pub(crate) struct PassError {
    pub(crate) committed: usize,
    pub(crate) error: KoshaError,
}

impl std::fmt::Display for PassError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({} records committed)", self.error, self.committed)
    }
}

impl From<KoshaError> for PassError {
    fn from(error: KoshaError) -> Self {
        Self {
            committed: 0,
            error,
        }
    }
}

/// Index all pending WAL records for `ns` (caller holds the writer lease).
fn index_one_namespace(
    state: &AppState,
    reader: &StripedWalReader,
    origin: &str,
    ns: &NamespaceId,
) -> Result<usize, PassError> {
    index_namespace(state, reader, origin, ns, Stages::Pipelined)
}

/// [`index_one_namespace`] with its rounds run as `stages`.
pub(crate) fn index_namespace(
    state: &AppState,
    reader: &StripedWalReader,
    origin: &str,
    ns: &NamespaceId,
    stages: Stages,
) -> Result<usize, PassError> {
    // Re-read the committed manifest after taking the lease in case another
    // indexer published right before we acquired it.
    state.indexer_follow_namespace(ns)?;

    // The checkpoint `Indexer::index_wal_round` checks the first round
    // against, so the same reading of the manifest.
    let after = state
        .indexer
        .manifest_shared(ns)
        .map_or(0, |m| m.wal_checkpoint_for(origin));
    let round_bytes = state.wal_round_bytes;
    #[cfg(test)]
    let mut left = state.wal_tail_cap.lock().unwrap().unwrap_or(usize::MAX);
    let applied = index_rounds(state, ns, origin, after, stages, |round| {
        reader.read_namespace_tail_rounds(ns, after, round_bytes, |records| {
            // Tests: a pass that reads only part of the tail.
            #[cfg(test)]
            let records = {
                let mut records = records;
                records.truncate(left);
                left -= records.len();
                if records.is_empty() {
                    return Ok(());
                }
                records
            };
            round(records)
        })
    })?;
    // Rounds applied by an earlier pass whose commit failed: nothing past
    // the local checkpoint to read, but still to publish.
    if applied == 0 && state.publication_behind(ns) {
        state.publish_namespace(ns)?;
    }
    Ok(applied)
}

/// How [`index_rounds`] runs its stages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stages {
    /// Read round k+1, build round k and publish round k-1 at once.
    Pipelined,
    /// Read, build and publish one round, then the next (tests: the
    /// reference the pipelined result must equal).
    #[cfg_attr(not(test), allow(dead_code))]
    Serial,
}

/// Index the WAL tail of `ns` past `after` in bounded rounds (see
/// [`StripedWalReader::read_namespace_tail_rounds`]): `read` hands each
/// round, in LSN order, to the closure it is given. Each round is applied
/// and built ([`kosha_write::Indexer::index_wal_round`]) on top of the one
/// before it and then published.
///
/// Pipelined, three threads overlap: the reader fills round k+1 while this
/// thread builds round k and a publisher uploads and commits round k-1.
/// Each hand-off is a rendezvous, so a stage waits for the next one to be
/// free: at most three rounds are in flight -- one being read, one being
/// built, one being published (that one only as segment files on disk).
/// Publication is the existing `publish_namespace`: it commits a snapshot
/// of the local manifest, whose segments and WAL checkpoint every round
/// changes together under the namespace state lock, so every commit is a
/// prefix of the rounds ending at a round's last LSN, and commits go out
/// one at a time (the publication lock) in manifest-version, hence LSN,
/// order. A publication that starts after round k is built commits it
/// along with k-1 (round k's own turn then finds nothing to publish);
/// nothing is ever published ahead of a round that is not built.
///
/// Stopping: a failed publication (a fenced lease drops this pod's state
/// of `ns` in `fence_namespace`) stops the publisher; the builder then
/// builds nothing more, and the reader's next hand-off fails, ending the
/// read. A round already being built when the namespace was dropped lands
/// in the dropped state, and one started after finds a checkpoint other
/// than the one its predecessor left and applies nothing
/// (`index_wal_round` returns `None`), so no round is applied out of
/// order. Records not committed stay in the durable WAL for the next
/// pass. A failed read ends the input: the rounds read before it are
/// still built and published, and its error returned.
/// Returns the records applied; on an error, the records of the rounds
/// this pass committed before it ([`PassError`]).
///
/// With `KOSHA_WAL_INDEXER_CONCURRENCY` passes at once, each runs these
/// three threads plus a round's segment writers, which the pod-wide build
/// bound (`with_max_concurrent_segment_builds`) keeps to one per CPU.
pub(crate) fn index_rounds(
    state: &AppState,
    ns: &NamespaceId,
    origin: &str,
    after: u64,
    stages: Stages,
    read: impl FnOnce(&mut dyn FnMut(RecoveredRecords) -> Result<(), KoshaError>) -> Result<(), KoshaError>
        + Send,
) -> Result<usize, PassError> {
    let mut builder = RoundBuilder {
        state,
        ns,
        origin,
        checkpoint: after,
        applied: 0,
        started: false,
        deleted: false,
        rounds: Vec::new(),
    };
    let committed_through = AtomicU64::new(after);
    let outcome = run_rounds(&mut builder, &committed_through, stages, read);
    outcome.map_err(|error| {
        // Only what this pass's own publications committed: after a fence
        // the committed checkpoint is another writer's.
        let through = committed_through.load(Ordering::Acquire);
        let committed = builder
            .rounds
            .iter()
            .filter(|(end, _)| *end <= through)
            .map(|(_, records)| records)
            .sum::<usize>();
        PassError { committed, error }
    })
}

/// Publish `ns` for a pass of [`index_rounds`], unless its local manifest
/// is committed already, and on success raise `committed_through` to the
/// local checkpoint read before it: that publication committed at least
/// that much of this pass. A round committed by a publication that started
/// after it was built (its own turn then finds nothing to publish) counts
/// once a later publication succeeds, and goes uncounted only when none
/// does; a state reloaded after a fence is committed already, so another
/// writer's rounds never count.
fn publish_round(
    state: &AppState,
    ns: &NamespaceId,
    origin: &str,
    committed_through: &AtomicU64,
) -> Result<(), KoshaError> {
    let local = state.indexer.manifest_shared(ns);
    let checkpoint = local.as_ref().map(|m| m.wal_checkpoint_for(origin));
    let version = local.map(|m| m.version);
    // A publication that started after this round was built committed it
    // already (each commits the latest local manifest); another would only
    // re-commit that version.
    if version.is_some() && state.indexer.published_version(ns) >= version {
        return Ok(());
    }
    state.publish_namespace(ns)?;
    if let Some(checkpoint) = checkpoint {
        committed_through.fetch_max(checkpoint, Ordering::AcqRel);
    }
    Ok(())
}

fn run_rounds(
    builder: &mut RoundBuilder<'_>,
    committed_through: &AtomicU64,
    stages: Stages,
    read: impl FnOnce(&mut dyn FnMut(RecoveredRecords) -> Result<(), KoshaError>) -> Result<(), KoshaError>
        + Send,
) -> Result<usize, KoshaError> {
    let (state, ns, origin) = (builder.state, builder.ns, builder.origin);
    if stages == Stages::Serial {
        read(&mut |records| {
            builder.build(records)?;
            if builder.deleted {
                return Ok(());
            }
            publish_round(state, ns, origin, committed_through)
        })?;
        return Ok(builder.applied);
    }

    let stopped = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let (round_tx, round_rx) = mpsc::sync_channel::<RecoveredRecords>(0);
        let (publish_tx, publish_rx) = mpsc::sync_channel::<()>(0);
        let reader = scope.spawn(move || {
            read(&mut |records| {
                round_tx.send(records).map_err(|_| {
                    KoshaError::Io(std::io::Error::other("WAL index pipeline stopped"))
                })
            })
        });
        let stopped = &stopped;
        let publisher = scope.spawn(move || {
            for () in publish_rx {
                if let Err(error) = publish_round(state, ns, origin, committed_through) {
                    stopped.store(true, Ordering::Release);
                    return Err(error);
                }
            }
            Ok(())
        });
        let built = (|| -> Result<(), KoshaError> {
            for records in round_rx {
                if stopped.load(Ordering::Acquire) {
                    break;
                }
                builder.build(records)?;
                if builder.deleted {
                    break;
                }
                if publish_tx.send(()).is_err() {
                    break;
                }
            }
            Ok(())
        })();
        // Both hand-offs closed (`round_rx` went with the loop): the
        // reader's next send fails, and the publisher ends after the
        // publication of the last round built.
        drop(publish_tx);
        let published = publisher.join().expect("WAL index publisher panicked");
        let read = reader.join().expect("WAL index reader panicked");
        published?;
        built?;
        // A deleted namespace ends the pass: the reader's failed hand-off
        // is that stop, not an error.
        if builder.deleted {
            return Ok(builder.applied);
        }
        // Stopped by the builder or the publisher: their error went first.
        read?;
        Ok(builder.applied)
    })
}

/// The build stage of [`index_rounds`]: each round applied on top of the
/// checkpoint the round before it left.
struct RoundBuilder<'a> {
    state: &'a AppState,
    ns: &'a NamespaceId,
    origin: &'a str,
    checkpoint: u64,
    applied: usize,
    /// Whether a round with records was built yet.
    started: bool,
    /// The namespace was deleted (no rows, a retired version): nothing is
    /// applied or published, and the pass ends.
    deleted: bool,
    /// Each applied round's last LSN and record count, to count the
    /// committed ones when the pass fails. One entry per round.
    rounds: Vec<(u64, usize)>,
}

impl RoundBuilder<'_> {
    fn build(&mut self, records: RecoveredRecords) -> Result<(), KoshaError> {
        if records.is_empty() {
            return Ok(());
        }
        // Applying the records needs the ids of the documents already in
        // segments, to delete the copies they replace or delete: the id
        // index. With a `DocIdFetcher` installed the flush catches the id
        // index up itself, fetching only each new segment's id files (#832;
        // on a pod that just took the namespace over, every segment's).
        // Without one, make the segments local first, as before, once per
        // pass: later rounds' segments are built here.
        if self.deleted {
            return Ok(());
        }
        if !self.started {
            // The namespace row must exist for the first commit of a
            // brand-new namespace. Only once there are records to apply:
            // a namespace deleted since its state here was dropped
            // (`indexer_follow_namespace`) is no longer registered on this
            // pod, and registering it would bring it back, empty.
            // A namespace with WAL records but no rows is either brand new
            // (its ingest's registration failed; the ingest pod never
            // publishes in this mode) or deleted. A brand-new one is
            // registered here so the first manifest CAS succeeds. A deleted
            // one is not re-created from records written before the delete
            // (or before their writer learned of it): the delete wins, as on
            // a writer (`discard_deleted_incarnation`), and the stream's
            // writer discards them when it learns of the delete. The pass
            // then applies and publishes nothing ([`run_rounds`]). One that
            // exists is not registered again: a delete after this check
            // revokes the lease this pass publishes under, so its CAS is
            // fenced (`ControlStore::delete_namespace`) instead of
            // re-creating the rows.
            let stored = self
                .state
                .controller
                .lock()
                .unwrap()
                .manifest_version(self.ns)?;
            if stored.is_none() {
                let retired = self
                    .state
                    .controller
                    .lock()
                    .unwrap()
                    .retired_version(self.ns)?;
                if let Some(retired) = retired {
                    // Every tick until the stream's writer discards them, so
                    // at most one line per `DELETED_SKIP_WARN_EVERY` for all
                    // namespaces.
                    static LAST_WARN: Mutex<Option<Instant>> = Mutex::new(None);
                    let mut last = LAST_WARN.lock().unwrap();
                    if last.is_none_or(|at| at.elapsed() >= DELETED_SKIP_WARN_EVERY) {
                        *last = Some(Instant::now());
                        eprintln!(
                            "WARN: WAL indexer: ns={} has WAL records but was deleted (retired \
                             at version {retired}); not re-creating it from them (such skips \
                             are logged at most every {}s)",
                            self.ns.0,
                            DELETED_SKIP_WARN_EVERY.as_secs()
                        );
                    }
                    self.deleted = true;
                    return Ok(());
                }
                self.state.ensure_namespace_registered(self.ns);
            }
            if !self.state.indexer.fetches_doc_ids() {
                self.state.hydrate_existing_segments_for_wal_index(self.ns);
            }
        }
        self.started = true;
        #[cfg(test)]
        if let Some(hook) = self.state.wal_round_hook.lock().unwrap().as_mut() {
            hook(self.checkpoint);
        }
        let Some((checkpoint, count)) =
            self.state
                .indexer
                .index_wal_round(self.ns, self.origin, self.checkpoint, records)?
        else {
            return Err(KoshaError::Io(std::io::Error::other(format!(
                "WAL checkpoint of {} moved from {} under an indexing pass; \
                 its records stay in the WAL for the next pass",
                self.ns.0, self.checkpoint
            ))));
        };
        self.checkpoint = checkpoint;
        self.applied += count;
        self.rounds.push((checkpoint, count));
        Ok(())
    }
}

#[allow(dead_code)]
pub(crate) const DEFAULT_POLL: Duration = Duration::from_millis(role::DEFAULT_INDEXER_WAL_POLL_MS);
