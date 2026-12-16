//! G2/G3 phase G on an indexer: bulk-mode jobs stream their sorted inputs
//! from S3 by range and upload each output before the publish
//! ([`kosha_write::stream_merge`]).
//!
//! Installed only on an `indexer` pod with S3 storage (`install`): an
//! ingest pod's compaction keeps its outputs local (it serves writes from
//! them), and local-only storage has nothing to stream from. Off unless
//! `KOSHA_LAYOUT_COMPACTION=bulk`, since only bulk plans consult it.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use kosha_core::NamespaceId;
#[cfg(feature = "s3")]
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

#[cfg(feature = "s3")]
use kosha_core::{KoshaError, SegmentId};
#[cfg(feature = "s3")]
use kosha_segment::stream_input::{LocalRangeSource, RangeSource};
#[cfg(feature = "s3")]
use kosha_write::stream_merge::MergeStreams;

use crate::{role, AppState};

/// Set the indexer's merge streams when this pod is an S3-backed indexer.
pub(crate) fn install(
    indexer: &kosha_write::Indexer,
    role: role::Role,
    has_s3: bool,
    state: Weak<AppState>,
) {
    #[cfg(feature = "s3")]
    if role == role::Role::Indexer && has_s3 {
        indexer.set_merge_streams(Some(Arc::new(S3MergeStreams { state })));
    }
    #[cfg(not(feature = "s3"))]
    let _ = (indexer, role, has_s3, state);
}

/// [`install`] on any role (tests build the node by hand).
#[cfg(all(test, feature = "s3"))]
pub(crate) fn install_for_test(state: &Arc<AppState>) {
    state
        .indexer
        .set_merge_streams(Some(Arc::new(S3MergeStreams {
            state: Arc::downgrade(state),
        })));
}

/// The S3 streams of `state`, for a test to wrap.
#[cfg(all(test, feature = "s3"))]
pub(crate) fn s3_streams_for_test(state: &Arc<AppState>) -> Arc<dyn MergeStreams> {
    Arc::new(S3MergeStreams {
        state: Arc::downgrade(state),
    })
}

/// The orphan grace a streamed job's deadline and bound derive from: this
/// pod's `KOSHA_GC_ORPHAN_GRACE`, never above the default (24 h). Segment
/// GC runs on another pod (ingest) with its own setting and a per-request
/// override; with bulk mode on, GC never uses less than that default
/// (`gc_orphan_grace`), so an output uploaded within this grace is never
/// taken for an orphan whatever either pod is configured with (review S2).
pub(crate) fn stream_grace(state: &AppState) -> Duration {
    state
        .gc_settings
        .orphan_grace
        .min(crate::segment_gc::DEFAULT_ORPHAN_GRACE)
}

/// The orphan grace a GC run may use: at least the default
/// `KOSHA_GC_ORPHAN_GRACE` (24 h), whatever the setting or the request
/// asks. Always, not only on a pod in bulk mode: GC runs on the ingest pod,
/// whose settings need not match the indexer's that uploads outputs before
/// publishing them (review round 2).
pub(crate) fn gc_orphan_grace(asked: Duration) -> Duration {
    let floor = crate::segment_gc::DEFAULT_ORPHAN_GRACE;
    if asked < floor {
        eprintln!(
            "WARN: segment GC: orphan grace {} s raised to {} s: a streamed bulk compaction \
             uploads its outputs up to half that before publishing them",
            asked.as_secs(),
            floor.as_secs()
        );
        return floor;
    }
    asked
}

/// A pass's policy: the streamed job bound when this pod streams and `ns`
/// is not backing off after a failed streamed job.
pub(crate) fn bulk_policy(
    state: &AppState,
    ns: &NamespaceId,
    policy: &mut kosha_write::CompactionPolicy,
) {
    if policy.layout.bulk_mode()
        && state.indexer.merge_streams().is_some()
        && !backing_off(state, ns)
    {
        policy.layout.bulk.streamed_job_bytes = Some(
            kosha_write::stream_merge::streamed_job_bytes(stream_grace(state)),
        );
    }
}

/// Whether `plan` streams its inputs and uploads its outputs early.
pub(crate) fn plan_streams(plan: &kosha_write::MergePlan) -> bool {
    plan.layout
        .as_ref()
        .and_then(|l| l.bulk.as_ref())
        .is_some_and(|b| b.streamed)
}

/// Per namespace: consecutive failed streamed jobs and when the last one
/// failed. One entry per namespace whose last streamed job failed (removed
/// by a success; entries older than the grace are dropped on insert).
/// Keyed by the pod's data dir too (one process can host several states).
type FailureKey = (std::path::PathBuf, NamespaceId);

fn failures() -> &'static Mutex<HashMap<FailureKey, (u32, Instant)>> {
    static F: OnceLock<Mutex<HashMap<FailureKey, (u32, Instant)>>> = OnceLock::new();
    F.get_or_init(Default::default)
}

/// Back-off after `n` consecutive failed streamed jobs: grace / 8 (3 h at
/// 24 h), doubling, at most the grace. Every failed attempt leaves up to
/// one job (≤ θ) of orphans for the grace, so at most ~4 attempts' orphans
/// stand at once (3 + 6 + 12 h < 24 h), instead of one per scheduler
/// back-off (≤ 10 min: 144 a day). Meanwhile the namespace compacts with
/// hydrated jobs, which upload nothing before their publish.
fn backoff(grace: Duration, n: u32) -> Duration {
    (grace / 8)
        .saturating_mul(1u32 << n.saturating_sub(1).min(16))
        .min(grace)
}

fn backing_off(state: &AppState, ns: &NamespaceId) -> bool {
    failures()
        .lock()
        .unwrap()
        .get(&(state.data_dir.clone(), ns.clone()))
        .is_some_and(|(n, at)| at.elapsed() < backoff(stream_grace(state), *n))
}

/// A streamed job of `ns` failed (its uploads are orphans).
pub(crate) fn job_failed(state: &AppState, ns: &NamespaceId) {
    let grace = stream_grace(state);
    let mut f = failures().lock().unwrap();
    f.retain(|_, (_, at)| at.elapsed() < grace);
    let key = (state.data_dir.clone(), ns.clone());
    let n = f.get(&key).map_or(0, |(n, _)| *n) + 1;
    f.insert(key, (n, Instant::now()));
    eprintln!(
        "WARN: compaction {}: streamed bulk job failed ({n} in a row); hydrated jobs only for \
         the next {} s",
        ns.0,
        backoff(grace, n).as_secs()
    );
}

/// A streamed job of `ns` published.
pub(crate) fn job_succeeded(state: &AppState, ns: &NamespaceId) {
    failures()
        .lock()
        .unwrap()
        .remove(&(state.data_dir.clone(), ns.clone()));
}

/// Whether the pass must not hydrate `entry` for `plan`: the merge streams
/// it ([`kosha_write::stream_merge::streams_input`]).
pub(crate) fn streamed(
    state: &AppState,
    policy: &kosha_write::CompactionPolicy,
    manifest: &kosha_core::Manifest,
    plan: &kosha_write::MergePlan,
    entry: &kosha_core::ManifestEntry,
) -> bool {
    plan.layout
        .as_ref()
        .and_then(|l| l.bulk.as_ref())
        .is_some_and(|b| b.streamed)
        && state.indexer.merge_streams().is_some()
        && kosha_write::stream_merge::streams_input(policy, manifest, entry)
}

#[cfg(feature = "s3")]
struct S3MergeStreams {
    state: Weak<AppState>,
}

#[cfg(feature = "s3")]
fn gone() -> KoshaError {
    KoshaError::Io(std::io::Error::other("server shutting down"))
}

#[cfg(feature = "s3")]
impl MergeStreams for S3MergeStreams {
    fn source(
        &self,
        _namespace: &NamespaceId,
        _segment: &SegmentId,
        dir: &Path,
    ) -> Arc<dyn RangeSource> {
        Arc::new(S3RangeSource {
            state: self.state.clone(),
            dir: dir.to_path_buf(),
            local: LocalRangeSource::new(dir.to_path_buf()),
        })
    }

    fn hydrate(&self, _namespace: &NamespaceId, dir: &Path) -> Result<(), KoshaError> {
        let state = self.state.upgrade().ok_or_else(gone)?;
        state.ensure_segments_local(&[dir.to_path_buf()], true);
        if AppState::segment_is_complete(dir, true) {
            Ok(())
        } else {
            Err(KoshaError::storage_unavailable(
                format!("compaction input {} could not be hydrated", dir.display()),
                false,
            ))
        }
    }

    fn output_finished(
        &self,
        namespace: &NamespaceId,
        segment: &SegmentId,
        dir: &Path,
    ) -> Result<bool, KoshaError> {
        let state = self.state.upgrade().ok_or_else(gone)?;
        let Some(s3) = state.s3_storage.as_ref() else {
            return Ok(false);
        };
        let rel =
            crate::complete_segment_rel_dir(&state.data_dir, dir).map_err(KoshaError::NotFound)?;
        // As a publication's upload: not into a prefix erased meanwhile.
        let ticket = state.upload_gate.ticket();
        let Some(_upload) = state.upload_gate.begin(namespace, &ticket) else {
            return Err(KoshaError::storage_unavailable(
                format!(
                    "namespace {} was erased while compaction output {} was being written",
                    namespace.0, segment.0
                ),
                false,
            ));
        };
        let mut committed = false;
        s3.sync_segment_dirs(&[PathBuf::from(&rel)], |_| committed = true)?;
        if !committed {
            return Err(KoshaError::storage_unavailable(
                format!("compaction output {rel} did not commit"),
                false,
            ));
        }
        // Durable: the publication need not upload it, and the copy here
        // is only scratch.
        state.note_synced(vec![(namespace.clone(), segment.clone())]);
        std::fs::remove_dir_all(dir)?;
        Ok(true)
    }

    fn publish_deadline(&self) -> Option<Duration> {
        let state = self.state.upgrade()?;
        Some(kosha_write::stream_merge::publish_deadline(stream_grace(
            &state,
        )))
    }
}

/// A segment's files: local (whole file or cached span) first, else a
/// ranged GET.
#[cfg(feature = "s3")]
struct S3RangeSource {
    state: Weak<AppState>,
    dir: PathBuf,
    local: LocalRangeSource,
}

#[cfg(feature = "s3")]
impl S3RangeSource {
    fn logical(&self, state: &AppState, file: &str) -> String {
        let dir = self.dir.strip_prefix(&state.data_dir).unwrap_or(&self.dir);
        dir.join(file).to_string_lossy().into_owned()
    }
}

#[cfg(feature = "s3")]
impl RangeSource for S3RangeSource {
    fn read(
        &self,
        file: &str,
        start: u64,
        len: u64,
        complete_len: Option<u64>,
    ) -> Result<Vec<u8>, KoshaError> {
        if let Ok(bytes) = self.local.read(file, start, len, complete_len) {
            return Ok(bytes);
        }
        let state = self.state.upgrade().ok_or_else(gone)?;
        let Some(s3) = state.s3_storage.as_ref() else {
            return self.local.read(file, start, len, complete_len);
        };
        // Admin I/O, as full-segment hydration: never shed on a request
        // ceiling, but each window holds its bytes of the process-wide
        // in-flight budget while it is fetched.
        let request = crate::hydration_budget::RequestHydration::unlimited();
        s3.read_ranges(
            &[(self.logical(&state, file), start, len)],
            1,
            Some(&state.hydration_budget),
            &request,
        )
        .pop()
        .unwrap_or_else(|| {
            Err(KoshaError::NotFound(format!(
                "{file}: no ranged read result"
            )))
        })
    }

    fn read_all(&self, file: &str) -> Result<Vec<u8>, KoshaError> {
        if let Ok(bytes) = self.local.read_all(file) {
            return Ok(bytes);
        }
        let state = self.state.upgrade().ok_or_else(gone)?;
        match state.s3_storage.as_ref() {
            Some(s3) => s3.read_object(&self.logical(&state, file)),
            None => self.local.read_all(file),
        }
    }

    fn describe(&self) -> String {
        self.dir.display().to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gc_never_takes_a_streamed_upload_for_an_orphan_inside_the_default_grace() {
        let day = crate::segment_gc::DEFAULT_ORPHAN_GRACE;
        let hour = Duration::from_secs(3600);
        // Whatever the GC pod's own layout mode (it need not be the
        // indexer's), and for a request's orphan_grace_seconds too.
        assert_eq!(gc_orphan_grace(hour), day);
        assert_eq!(gc_orphan_grace(Duration::ZERO), day);
        assert_eq!(gc_orphan_grace(2 * day), 2 * day);
    }

    #[test]
    fn backoff_doubles_from_an_eighth_of_the_grace_up_to_the_grace() {
        let day = Duration::from_secs(24 * 3600);
        let h = |n: u64| Duration::from_secs(n * 3600);
        assert_eq!(backoff(day, 1), h(3));
        assert_eq!(backoff(day, 2), h(6));
        assert_eq!(backoff(day, 3), h(12));
        assert_eq!(backoff(day, 4), day);
        assert_eq!(backoff(day, 40), day);
    }
}
