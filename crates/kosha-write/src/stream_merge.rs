//! G2/G3 phase G: the streamed bulk job (design P2, §2.2 and break test 5).
//!
//! A bulk-mode clustered merge ([`crate::layout_bulk`]) with
//! [`crate::Indexer::set_merge_streams`] set:
//! - reads every input sorted under the current epoch through a
//!   [`kosha_segment::stream_input::StreamedSegment`] — `doc_store.offsets`
//!   whole, then `doc_store.bin` and `doc_vectors.bin` front to back in
//!   [`STREAM_WINDOW_BYTES`] double-buffered ranged reads — instead of
//!   hydrating it. An input that is not sorted under the epoch (the
//!   quantile-sampling first job of a Z-order key) is still read through
//!   its local copy; one that cannot stream (no usable `doc_store.offsets`)
//!   is hydrated by [`MergeStreams::hydrate`] when the job opens it.
//! - hands each finished output to [`MergeStreams::output_finished`],
//!   which (kosha-server) uploads it and removes the local copy, before the
//!   single CAS publish. A job that fails after that leaves its uploaded
//!   outputs unreferenced: segment GC deletes them after
//!   `KOSHA_GC_ORPHAN_GRACE`, like any upload whose commit failed.
//!
//! So a job's input bytes are no longer bounded by local scratch: it holds
//! one output (the segment cap) plus `fan x 2 files x 2 x W` of windows.
//! The selector bounds it by the fan-in cap ([`crate::layout_bulk::MAX_FAN_IN`])
//! and by time ([`streamed_job_bytes`]): an output uploaded at the start of
//! the job must be published before GC may take it for an orphan.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use kosha_core::{KoshaError, Manifest, ManifestEntry, NamespaceId, SegmentId};
use kosha_segment::stream_input::{LocalRangeSource, RangeSource};
pub use kosha_segment::stream_input::{StreamStats, STREAM_WINDOW_BYTES};

use crate::compaction::CompactionPolicy;

/// Input bytes per second of a clustered merge, MEASURED on the **laptop**
/// stack (diag-layout-convergence: clustered merges ran at 40-45 MB/s of
/// input; local NVMe, 11 cores). The prod rate (2-CPU indexer, ranged GETs
/// with one window of read-ahead: 1 MiB / 20-50 ms = 20-50 MB/s per input
/// stream, ARITH) is unmeasured; the INFO line of every streamed job logs
/// its rate. Converts the publish deadline into a job size, a backstop: θ
/// binds first (a 50 GB job meets a 12 h deadline down to ~1.2 MB/s).
pub const STREAM_MERGE_INPUT_BYTES_PER_SEC: u64 = 43_000_000;

/// The share of the orphan grace a streamed job may take from its first
/// upload to its publish. Half: the other half covers a merge rate below
/// the measured one (a pod with a slower disk or a contended S3 prefix
/// would need 2x the time before an uploaded output could be taken for an
/// orphan), and the publish's own CAS retries.
pub const STREAM_DEADLINE_SHARE_OF_GRACE: u32 = 2;

/// What a bulk job streams from and hands its outputs to.
pub trait MergeStreams: Send + Sync {
    /// A byte source over `segment`'s files (`dir`: where its local copy
    /// would be).
    fn source(
        &self,
        namespace: &NamespaceId,
        segment: &SegmentId,
        dir: &Path,
    ) -> Arc<dyn RangeSource>;

    /// Make `dir` whole on local disk: an input that cannot stream.
    fn hydrate(&self, namespace: &NamespaceId, dir: &Path) -> Result<(), KoshaError>;

    /// A finished, not yet published output at `dir`: make it durable and
    /// drop the local copy. `Ok(true)` when it was uploaded (and is no
    /// longer local); `Ok(false)` when it stays local until the publish.
    fn output_finished(
        &self,
        namespace: &NamespaceId,
        segment: &SegmentId,
        dir: &Path,
    ) -> Result<bool, KoshaError>;

    /// Longest time from a job's first upload to its publish; past it the
    /// job publishes nothing (its outputs may already be GC'd as orphans).
    /// `None`: no limit (nothing is uploaded early).
    fn publish_deadline(&self) -> Option<Duration>;

    /// Bytes per ranged read ([`STREAM_WINDOW_BYTES`]; tests use less).
    fn window_bytes(&self) -> u64 {
        STREAM_WINDOW_BYTES
    }
}

/// Streams from the local segment directories (whole files, else the
/// span cache) and keeps outputs local: the hydrated job's I/O through the
/// streamed code path. Tests, and a byte-identity reference.
#[derive(Debug, Clone)]
pub struct LocalStreams {
    pub window: u64,
    /// Inputs whose records were actually read by range (a
    /// `doc_store.bin` window): tests check each input streamed.
    pub streamed: Arc<std::sync::Mutex<std::collections::HashSet<SegmentId>>>,
}

impl Default for LocalStreams {
    fn default() -> Self {
        Self {
            window: STREAM_WINDOW_BYTES,
            streamed: Arc::default(),
        }
    }
}

impl MergeStreams for LocalStreams {
    fn source(
        &self,
        _namespace: &NamespaceId,
        segment: &SegmentId,
        dir: &Path,
    ) -> Arc<dyn RangeSource> {
        Arc::new(Recording {
            inner: LocalRangeSource::new(dir.to_path_buf()),
            segment: segment.clone(),
            streamed: Arc::clone(&self.streamed),
        })
    }

    fn hydrate(&self, _namespace: &NamespaceId, _dir: &Path) -> Result<(), KoshaError> {
        Ok(())
    }

    fn output_finished(
        &self,
        _namespace: &NamespaceId,
        _segment: &SegmentId,
        _dir: &Path,
    ) -> Result<bool, KoshaError> {
        Ok(false)
    }

    fn publish_deadline(&self) -> Option<Duration> {
        None
    }

    fn window_bytes(&self) -> u64 {
        self.window
    }
}

/// [`LocalStreams`]' source: notes the segment once a record window of
/// its `doc_store.bin` is read.
struct Recording {
    inner: LocalRangeSource,
    segment: SegmentId,
    streamed: Arc<std::sync::Mutex<std::collections::HashSet<SegmentId>>>,
}

impl RangeSource for Recording {
    fn read(
        &self,
        file: &str,
        start: u64,
        len: u64,
        complete_len: Option<u64>,
    ) -> Result<Vec<u8>, KoshaError> {
        if file == kosha_segment::DOC_STORE_FILE && complete_len.is_some() {
            self.streamed.lock().unwrap().insert(self.segment.clone());
        }
        self.inner.read(file, start, len, complete_len)
    }

    fn read_all(&self, file: &str) -> Result<Vec<u8>, KoshaError> {
        self.inner.read_all(file)
    }

    fn describe(&self) -> String {
        self.inner.describe()
    }
}

/// Whether a bulk-mode clustered merge streams `entry` (rather than
/// reading its local copy): it is sorted under the namespace's current
/// epoch and the job does not re-sort it for quantile sampling. The same
/// rule `compact_clustered` reads an input "sorted" by.
pub fn streams_input(
    policy: &CompactionPolicy,
    manifest: &Manifest,
    entry: &ManifestEntry,
) -> bool {
    let Some(spec) = manifest
        .schema
        .as_ref()
        .and_then(|s| s.layout.as_ref())
        .and_then(kosha_core::layout::SortKeySpec::from_layout)
    else {
        return false;
    };
    !(policy.layout.quantiles && spec.wants_quantiles())
        && entry.level.as_ref().is_some_and(|t| t.epoch == spec.epoch)
}

/// Input bytes one streamed job may take: the publish deadline
/// (`orphan_grace / STREAM_DEADLINE_SHARE_OF_GRACE`) at the measured merge
/// rate. 24 h grace: 12 h x 43 MB/s = 1.86 TB, above a whole Haven shard
/// (472 GB), so at prod the fan-in cap and θ bind first.
pub fn streamed_job_bytes(orphan_grace: Duration) -> u64 {
    (orphan_grace / STREAM_DEADLINE_SHARE_OF_GRACE)
        .as_secs()
        .saturating_mul(STREAM_MERGE_INPUT_BYTES_PER_SEC)
        .max(1)
}

/// The publish deadline for `orphan_grace` (see [`streamed_job_bytes`]).
pub fn publish_deadline(orphan_grace: Duration) -> Duration {
    orphan_grace / STREAM_DEADLINE_SHARE_OF_GRACE
}

/// Memory a streamed job holds for its inputs beyond the hydrated job's
/// terms (the 4 B/doc remap and the output writer are the same), for the
/// C3 admission ledger (**to wire before enabling streaming on a pod**):
/// per input three windows per data file — the current buffer grows to
/// about 2 W (the tail of the last record plus the next window appended)
/// and the prefetch holds one more W (review S1) — plus 4 B per
/// document of record lengths (contiguous spans, every segment this code
/// writes; 16 B otherwise) and 4 B per document of posting members for an
/// input that offers its centroids (centroids themselves are resident in
/// a hydrated reader too). A record over a window is held once more.
/// Prod fan-in 128: 128 x 6 MiB = 768 MiB + 8 B x docs.
pub fn stream_job_memory_bytes(inputs: usize, input_docs: u64, window: u64) -> u64 {
    (inputs as u64)
        .saturating_mul(2 * 3)
        .saturating_mul(window)
        .saturating_add(input_docs.saturating_mul(8))
}

#[cfg(test)]
mod tests;
