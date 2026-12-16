//! G2/G3 phase G on an indexer: bulk-mode jobs stream their sorted inputs
//! from S3 by range and upload each output before the publish
//! ([`kosha_write::stream_merge`]).
//!
//! Installed only on an `indexer` pod with S3 storage (`install`): an
//! ingest pod's compaction keeps its outputs local (it serves writes from
//! them), and local-only storage has nothing to stream from. Off unless
//! `KOSHA_LAYOUT_COMPACTION=bulk`, since only bulk plans consult it.

use std::sync::Weak;
#[cfg(feature = "s3")]
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

#[cfg(feature = "s3")]
use kosha_core::{KoshaError, NamespaceId, SegmentId};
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

/// A pass's policy: the streamed job bound when this pod streams.
pub(crate) fn bulk_policy(state: &AppState, policy: &mut kosha_write::CompactionPolicy) {
    if policy.layout.bulk_mode() && state.indexer.merge_streams().is_some() {
        policy.layout.bulk.streamed_job_bytes = Some(
            kosha_write::stream_merge::streamed_job_bytes(state.gc_settings.orphan_grace),
        );
    }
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
    plan.layout.as_ref().is_some_and(|l| l.bulk.is_some())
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
        Some(kosha_write::stream_merge::publish_deadline(
            state.gc_settings.orphan_grace,
        ))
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
