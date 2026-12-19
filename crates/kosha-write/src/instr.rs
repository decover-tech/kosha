//! Test-branch instrumentation (perf/latency-instrumentation only): process-wide
//! counters the server's `/metrics` collector reads at scrape time. Recording is
//! one relaxed atomic add; nothing here changes behaviour.

use std::sync::atomic::{AtomicU64, Ordering};

/// Why a manifest publish gave up rebasing onto a newer remote manifest
/// (`kosha_compaction_rebase_aborts_total{reason}`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RebaseAbortReason {
    /// The remote deleted documents in a segment this writer compacted away.
    RemoteDeleteInCompactedSegment,
    /// The same segment was compacted away both locally and remotely.
    CompactedBothSides,
    /// The remote removed a segment holding unpublished local deletes and
    /// they could not be re-applied.
    RetargetFailed,
    /// The remote manifest is older than this writer's published version.
    RemoteOlder,
    /// The publish loop used all `MANIFEST_REBASE_ATTEMPTS` (server).
    AttemptsExhausted,
    /// A conflict with no stored manifest left (namespace deleted) (server).
    RemoteManifestMissing,
}

impl RebaseAbortReason {
    pub const ALL: [RebaseAbortReason; 6] = [
        Self::RemoteDeleteInCompactedSegment,
        Self::CompactedBothSides,
        Self::RetargetFailed,
        Self::RemoteOlder,
        Self::AttemptsExhausted,
        Self::RemoteManifestMissing,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::RemoteDeleteInCompactedSegment => "remote_delete_in_compacted_segment",
            Self::CompactedBothSides => "compacted_both_sides",
            Self::RetargetFailed => "retarget_failed",
            Self::RemoteOlder => "remote_older",
            Self::AttemptsExhausted => "attempts_exhausted",
            Self::RemoteManifestMissing => "remote_manifest_missing",
        }
    }
}

static REBASE_ABORTS: [AtomicU64; RebaseAbortReason::ALL.len()] =
    [const { AtomicU64::new(0) }; RebaseAbortReason::ALL.len()];

/// Count one rebase abort.
pub fn record_rebase_abort(reason: RebaseAbortReason) {
    REBASE_ABORTS[reason as usize].fetch_add(1, Ordering::Relaxed);
}

static REBASE_CARRIES: AtomicU64 = AtomicU64::new(0);
static REBASE_CARRIED_DELETES: AtomicU64 = AtomicU64::new(0);

/// A rebase carried `deletes` remote deletes from locally compacted
/// segments onto their merge outputs (instead of aborting).
pub fn record_rebase_carry(deletes: u64) {
    REBASE_CARRIES.fetch_add(1, Ordering::Relaxed);
    REBASE_CARRIED_DELETES.fetch_add(deletes, Ordering::Relaxed);
}

/// `(rebases that carried, deletes carried)`.
pub fn rebase_carries() -> (u64, u64) {
    (
        REBASE_CARRIES.load(Ordering::Relaxed),
        REBASE_CARRIED_DELETES.load(Ordering::Relaxed),
    )
}

/// `(reason, count)` for every reason, in [`RebaseAbortReason::ALL`] order.
pub fn rebase_aborts() -> [(&'static str, u64); RebaseAbortReason::ALL.len()] {
    RebaseAbortReason::ALL.map(|r| {
        (
            r.as_str(),
            REBASE_ABORTS[r as usize].load(Ordering::Relaxed),
        )
    })
}

// ─── staging observability: flushes ─────────────────────────────────────────

static FLUSHES_IN_PROGRESS: AtomicU64 = AtomicU64::new(0);
static FLUSHED_SEGMENT_BYTES: AtomicU64 = AtomicU64::new(0);
static FLUSHED_SEGMENTS: AtomicU64 = AtomicU64::new(0);

/// Counts one flush pass in progress until dropped.
pub(crate) struct FlushInProgress(());

impl FlushInProgress {
    pub(crate) fn start() -> Self {
        FLUSHES_IN_PROGRESS.fetch_add(1, Ordering::Relaxed);
        Self(())
    }
}

impl Drop for FlushInProgress {
    fn drop(&mut self) {
        FLUSHES_IN_PROGRESS.fetch_sub(1, Ordering::Relaxed);
    }
}

/// A flush chunk finalized a segment of `bytes` on local disk.
pub(crate) fn record_flushed_segment(bytes: u64) {
    FLUSHED_SEGMENTS.fetch_add(1, Ordering::Relaxed);
    FLUSHED_SEGMENT_BYTES.fetch_add(bytes, Ordering::Relaxed);
}

/// `(flush passes running now, segments finalized by flushes, their bytes)`.
pub fn flush_figures() -> (u64, u64, u64) {
    (
        FLUSHES_IN_PROGRESS.load(Ordering::Relaxed),
        FLUSHED_SEGMENTS.load(Ordering::Relaxed),
        FLUSHED_SEGMENT_BYTES.load(Ordering::Relaxed),
    )
}

// ─── attribution: flushed segments by trigger ───────────────────────────────

/// Why a flush pass ran, as the thread that ran it (the flush leader) was
/// tagged. Flush requests that piggyback on a running pass count under the
/// leader's trigger.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FlushTrigger {
    /// Not tagged.
    Other = 0,
    /// A buffer at its document / byte trigger: the background worker, or
    /// the writing request itself (`flush_for_write`).
    Threshold = 1,
    /// The idle-flush timer (`KOSHA_FLUSH_MAX_AGE_MS`): the buffer was not
    /// at its trigger.
    Age = 2,
    /// An indexer applied one WAL round (`index_wal_records`): every round
    /// ends in a flush pass.
    WalRound = 3,
    /// A delete by filter flushed the buffer into its snapshot.
    DeleteByFilter = 4,
    /// A write that found WAL recovery pending resolved it with a flush.
    Recovery = 5,
    /// `flush_and_quiesce_many` (shard split, migration).
    Quiesce = 6,
    /// `/flush`, or the server shutting down.
    Explicit = 7,
    /// Not a flush pass: a `/replace` (patch) wrote its replacements as a
    /// segment of their own.
    Patch = 8,
    /// Not a flush pass: an upsert whose ids are already flushed, with
    /// buffered upserts off, wrote its documents as a segment of their own.
    UpsertRewrite = 9,
}

/// Label values of [`FlushTrigger`], in its order.
pub const FLUSH_TRIGGERS: [&str; 10] = [
    "other",
    "threshold",
    "age",
    "wal_round",
    "delete_by_filter",
    "recovery",
    "quiesce",
    "explicit",
    "patch",
    "upsert_rewrite",
];

thread_local! {
    static FLUSH_TRIGGER: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

/// Restores the thread's previous flush trigger when dropped.
#[must_use]
pub struct FlushTriggerScope(u8);

impl Drop for FlushTriggerScope {
    fn drop(&mut self) {
        FLUSH_TRIGGER.with(|t| t.set(self.0));
    }
}

/// Count flush passes this thread leads under `trigger` until dropped.
pub fn flush_trigger(trigger: FlushTrigger) -> FlushTriggerScope {
    FlushTriggerScope(FLUSH_TRIGGER.with(|t| t.replace(trigger as u8)))
}

/// [`flush_trigger`] unless an enclosing scope already set one.
pub fn flush_trigger_if_unset(trigger: FlushTrigger) -> FlushTriggerScope {
    FlushTriggerScope(FLUSH_TRIGGER.with(|t| {
        let prev = t.get();
        if prev == 0 {
            t.set(trigger as u8);
        }
        prev
    }))
}

/// `[trigger] -> [passes, segments, documents]`.
static FLUSHED_BY_TRIGGER: [[AtomicU64; 3]; FLUSH_TRIGGERS.len()] =
    [const { [const { AtomicU64::new(0) }; 3] }; FLUSH_TRIGGERS.len()];

/// A flush pass led by this thread wrote `segments` segments of
/// `documents` documents.
pub(crate) fn record_flush_by_trigger(segments: usize, documents: usize) {
    if segments == 0 {
        return;
    }
    let t = FLUSH_TRIGGER.with(|t| t.get()) as usize;
    record_flush_as(t, segments, documents);
}

/// [`record_flush_by_trigger`] under `trigger`, whatever this thread's tag.
pub(crate) fn record_flush_with(trigger: FlushTrigger, segments: usize, documents: usize) {
    record_flush_as(trigger as usize, segments, documents);
}

fn record_flush_as(t: usize, segments: usize, documents: usize) {
    if segments == 0 {
        return;
    }
    let f = &FLUSHED_BY_TRIGGER[t.min(FLUSH_TRIGGERS.len() - 1)];
    f[0].fetch_add(1, Ordering::Relaxed);
    f[1].fetch_add(segments as u64, Ordering::Relaxed);
    f[2].fetch_add(documents as u64, Ordering::Relaxed);
}

/// `(trigger, passes, segments, documents)` for every trigger.
pub fn flushes_by_trigger() -> Vec<(&'static str, u64, u64, u64)> {
    FLUSH_TRIGGERS
        .iter()
        .zip(&FLUSHED_BY_TRIGGER)
        .map(|(name, f)| {
            (
                *name,
                f[0].load(Ordering::Relaxed),
                f[1].load(Ordering::Relaxed),
                f[2].load(Ordering::Relaxed),
            )
        })
        .collect()
}

// ─── attribution: per-namespace write amplification ─────────────────────────

/// `KOSHA_INSTR_NAMESPACE_PREFIX` (read once; unset or empty = off):
/// namespaces it prefixes get per-namespace flush and compaction byte
/// counters, at most [`NAMESPACE_BYTES_MAX`] namespaces.
pub fn namespace_prefix() -> Option<&'static str> {
    static P: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();
    P.get_or_init(|| {
        std::env::var("KOSHA_INSTR_NAMESPACE_PREFIX")
            .ok()
            .filter(|p| !p.is_empty())
    })
    .as_deref()
}

pub const NAMESPACE_BYTES_MAX: usize = 64;

/// Per namespace: `[flushed bytes, compaction input bytes, compaction
/// output bytes]` (cumulative since start).
static NAMESPACE_BYTES: std::sync::Mutex<Option<std::collections::BTreeMap<String, [u64; 3]>>> =
    std::sync::Mutex::new(None);

fn namespace_add(ns: &str, slot: usize, bytes: u64) {
    let Some(prefix) = namespace_prefix() else {
        return;
    };
    if bytes == 0 || !ns.starts_with(prefix) {
        return;
    }
    let mut map = NAMESPACE_BYTES.lock().unwrap_or_else(|e| e.into_inner());
    let map = map.get_or_insert_with(Default::default);
    if !map.contains_key(ns) && map.len() >= NAMESPACE_BYTES_MAX {
        return;
    }
    map.entry(ns.to_string()).or_default()[slot] += bytes;
}

/// One flush pass of `ns` finalized `bytes` of segments.
pub(crate) fn record_namespace_flushed(ns: &str, bytes: u64) {
    namespace_add(ns, 0, bytes);
}

/// One compaction group of `ns` published (server side).
pub fn record_namespace_compaction(ns: &str, input_bytes: u64, output_bytes: u64) {
    namespace_add(ns, 1, input_bytes);
    namespace_add(ns, 2, output_bytes);
}

/// `(namespace, [flushed, compaction_in, compaction_out])`.
pub fn namespace_bytes() -> Vec<(String, [u64; 3])> {
    NAMESPACE_BYTES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .map(|m| m.iter().map(|(k, v)| (k.clone(), *v)).collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn by_trigger(name: &str) -> (u64, u64, u64) {
        flushes_by_trigger()
            .into_iter()
            .find(|r| r.0 == name)
            .map(|r| (r.1, r.2, r.3))
            .unwrap()
    }

    #[test]
    fn flushes_count_under_the_innermost_tag_and_restore_it() {
        let (p0, s0, d0) = by_trigger("wal_round");
        let (q0, ..) = by_trigger("age");
        {
            let _outer = flush_trigger(FlushTrigger::WalRound);
            {
                // An inner "if unset" keeps the outer tag.
                let _inner = flush_trigger_if_unset(FlushTrigger::Age);
                record_flush_by_trigger(2, 30);
            }
            record_flush_by_trigger(0, 0); // nothing written: not a pass
        }
        let (p1, s1, d1) = by_trigger("wal_round");
        assert!(p1 > p0 && s1 >= s0 + 2 && d1 >= d0 + 30);
        assert_eq!(FLUSH_TRIGGER.with(|t| t.get()), 0, "restored");
        record_flush_with(FlushTrigger::Patch, 1, 5);
        assert!(by_trigger("patch").1 >= 1);
        // Other tests may flush meanwhile, but not under `age` from here.
        let _ = q0;
    }

    #[test]
    fn flush_figures_count_segments_and_in_progress() {
        let (_, segs, bytes) = flush_figures();
        {
            let _g = FlushInProgress::start();
            assert!(flush_figures().0 >= 1);
            record_flushed_segment(42);
        }
        let after = flush_figures();
        assert!(after.1 > segs && after.2 >= bytes + 42);
    }

    #[test]
    fn rebase_abort_counters_are_indexed_by_reason() {
        let before = rebase_aborts();
        record_rebase_abort(RebaseAbortReason::AttemptsExhausted);
        let after = rebase_aborts();
        for (i, r) in RebaseAbortReason::ALL.iter().enumerate() {
            assert_eq!(after[i].0, r.as_str());
            let delta = after[i].1 - before[i].1;
            // Other tests may record concurrently; ours is at least one.
            if *r == RebaseAbortReason::AttemptsExhausted {
                assert!(delta >= 1);
            }
        }
    }
}
