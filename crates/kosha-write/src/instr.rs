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

#[cfg(test)]
mod tests {
    use super::*;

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
