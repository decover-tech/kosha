//! Multi-cloud object-store abstraction (#816): one async trait behind
//! segments, the object-store WAL, namespace exports, deletion vectors,
//! namespace migration, and segment GC.
//!
//! Implementations:
//! - [`s3::S3ObjectStore`]: AWS S3 and S3-compatible stores (`aws-sdk-s3`).
//! - [`gcs::GcsObjectStore`]: Google Cloud Storage native JSON API v1
//!   (resumable uploads, ranged reads, generation preconditions, server-side
//!   rewrite copy, versioned erasure, GCP ADC / GKE Workload Identity).
//! - [`memory::InMemoryObjectStore`]: deterministic in-memory store for tests
//!   (full generation tracking, conditional puts, ranged reads, pagination).
//!
//! Future backends (e.g. Azure Blob Storage) implement the same [`ObjectStore`]
//! trait without changing callers.

#[cfg(test)]
use std::collections::VecDeque;
use std::fmt::{self, Debug, Display, Formatter};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use kosha_core::KoshaError;

use crate::s3_storage::ObjectSse;

pub(crate) mod gcs;
pub(crate) mod gcs_auth;
#[cfg(test)]
pub(crate) mod memory;
pub(crate) mod s3;

#[cfg(test)]
mod conformance_tests;

/// Boxed `Send` future returned by dyn-compatible [`ObjectStore`] methods.
pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Active cloud object-store backend (`KOSHA_OBJECT_STORE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StoreBackendKind {
    S3,
    Gcs,
}

impl StoreBackendKind {
    pub(crate) fn scheme(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Gcs => "gs",
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Gcs => "gcs",
        }
    }
}

/// Conditional write precondition on [`ObjectStore::put_bytes`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum PutCondition {
    /// Unconditional write (create or overwrite).
    #[default]
    None,
    /// Create only if the object does not exist (`If-None-Match: *` on S3,
    /// `ifGenerationMatch=0` on GCS).
    IfAbsent,
    /// Overwrite only if the current object generation matches (`ifGenerationMatch=<gen>`
    /// on GCS; exact generation check in memory).
    #[cfg_attr(not(test), allow(dead_code))]
    IfGenerationMatch(u64),
    /// Overwrite only if the current object ETag matches (`If-Match: <etag>`).
    #[allow(dead_code)]
    IfMatch(String),
}

/// Options for [`ObjectStore::put_bytes`].
#[derive(Debug, Clone, Default)]
pub(crate) struct PutOptions {
    pub condition: PutCondition,
    pub sse: Option<ObjectSse>,
}

/// Metadata returned by a successful [`ObjectStore::put_bytes`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PutResult {
    pub etag: Option<String>,
    pub generation: Option<u64>,
}

/// Half-open byte range `[start, end)` (`end` exclusive; HTTP `Range: bytes=start-(end-1)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ByteRange {
    pub start: u64,
    pub end: u64,
}

impl ByteRange {
    pub(crate) fn http_header_value(self) -> String {
        format!("bytes={}-{}", self.start, self.end.saturating_sub(1))
    }
}

/// Options for [`ObjectStore::get_bytes`] and [`ObjectStore::get_stream`].
#[derive(Debug, Clone, Default)]
pub(crate) struct GetOptions {
    pub range: Option<ByteRange>,
    /// Match ETag (S3 `If-Match`, GCS `If-Match`).
    pub if_match: Option<String>,
    /// Match exact GCS generation (`ifGenerationMatch=<gen>`).
    pub if_generation_match: Option<u64>,
}

/// Result of [`ObjectStore::get_bytes`].
#[derive(Debug, Clone)]
pub(crate) struct GetBytesOutput {
    pub bytes: Vec<u8>,
    #[cfg_attr(not(test), allow(dead_code))]
    pub total_size: u64,
    #[allow(dead_code)]
    pub etag: Option<String>,
    #[allow(dead_code)]
    pub generation: Option<u64>,
}

/// Chunked response body streamed by [`ObjectStore::get_stream`].
pub(crate) enum StreamBody {
    S3(aws_sdk_s3::primitives::ByteStream),
    Reqwest(reqwest::Response),
    #[cfg(test)]
    Memory(VecDeque<Vec<u8>>),
}

impl StreamBody {
    /// Yield the next chunk of bytes, `None` at clean EOF, or a transient
    /// read error if the stream dropped mid-transfer.
    pub(crate) async fn next_chunk(&mut self) -> Option<Result<Vec<u8>, ObjectStoreError>> {
        match self {
            Self::S3(body) => match body.next().await {
                Some(Ok(chunk)) => Some(Ok(chunk.to_vec())),
                Some(Err(e)) => Some(Err(ObjectStoreError::Transient {
                    message: format!("S3 read body: {e}"),
                    maybe_applied: false,
                })),
                None => None,
            },
            Self::Reqwest(resp) => match resp.chunk().await {
                Ok(Some(chunk)) => Some(Ok(chunk.to_vec())),
                Ok(None) => None,
                Err(e) => Some(Err(ObjectStoreError::Transient {
                    message: format!("GCS read body: {e}"),
                    maybe_applied: false,
                })),
            },
            #[cfg(test)]
            Self::Memory(chunks) => chunks.pop_front().map(Ok),
        }
    }

    #[cfg(test)]
    pub(crate) fn from_vec(bytes: Vec<u8>) -> Self {
        let mut q = VecDeque::new();
        if !bytes.is_empty() {
            q.push_back(bytes);
        }
        Self::Memory(q)
    }
}

/// Result of [`ObjectStore::get_stream`].
pub(crate) struct GetStreamOutput {
    pub body: StreamBody,
    /// Bytes carried by this response (`Content-Length`).
    pub len: u64,
    /// Full object size (from `Content-Range`, or `len` when whole object).
    pub total_size: u64,
    pub etag: Option<String>,
    pub generation: Option<u64>,
}

/// Result of [`ObjectStore::head`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct ObjectHead {
    pub size: u64,
    pub etag: Option<String>,
    pub generation: Option<u64>,
    pub last_modified_ms: Option<u64>,
}

/// One object returned in a [`ListPage`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListObjectEntry {
    pub key: String,
    pub size: u64,
    pub last_modified_ms: Option<u64>,
    #[allow(dead_code)]
    pub etag: Option<String>,
    #[allow(dead_code)]
    pub generation: Option<u64>,
}

/// One paginated response from [`ObjectStore::list_page`].
#[derive(Debug, Clone, Default)]
pub(crate) struct ListPage {
    pub objects: Vec<ListObjectEntry>,
    pub common_prefixes: Vec<String>,
    pub next_token: Option<String>,
}

/// One object version (or S3 delete marker) returned by [`ObjectStore::list_versions_page`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VersionEntry {
    pub key: String,
    /// S3 `versionId` (including `"null"` for unversioned objects) or GCS `generation`.
    pub version_id: String,
}

/// One paginated response from [`ObjectStore::list_versions_page`].
#[derive(Debug, Clone, Default)]
pub(crate) struct VersionListPage {
    pub entries: Vec<VersionEntry>,
    pub next_token: Option<String>,
}

/// An in-progress multipart upload returned by [`ObjectStore::list_incomplete_uploads`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IncompleteUpload {
    pub key: String,
    pub upload_id: String,
}

/// Backend-agnostic object-store error classification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ObjectStoreError {
    /// HTTP 404 / `NoSuchKey`.
    NotFound(String),
    /// HTTP 412 (or 409 on conditional write): `If-None-Match` / `If-Match` /
    /// `ifGenerationMatch` precondition did not match.
    PreconditionFailed(String),
    /// HTTP 416: requested byte range lies outside the object (e.g. range on a
    /// 0-byte object or start >= object length).
    RangeNotSatisfiable(String),
    /// Retryable / transient store failure: 429, 408, 500/502/503/504, timeout,
    /// connection reset, or mid-body truncation.
    ///
    /// `maybe_applied` is `false` when the store refused the call before acting
    /// (429 / throttling, reads) and `true` when a mutating request may have
    /// taken effect before the failure (5xx / timeout / dropped connection).
    Transient {
        message: String,
        maybe_applied: bool,
    },
    /// Non-retryable failure (400, 401, 403, invalid arguments, local I/O).
    Permanent(String),
}

impl Display for ObjectStoreError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(m)
            | Self::PreconditionFailed(m)
            | Self::RangeNotSatisfiable(m)
            | Self::Transient { message: m, .. }
            | Self::Permanent(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for ObjectStoreError {}

impl ObjectStoreError {
    pub(crate) fn is_transient(&self) -> bool {
        matches!(self, Self::Transient { .. })
    }

    pub(crate) fn into_kosha_error(self) -> KoshaError {
        match self {
            Self::Transient {
                message,
                maybe_applied,
            } => KoshaError::storage_unavailable(message, maybe_applied),
            Self::NotFound(m)
            | Self::PreconditionFailed(m)
            | Self::RangeNotSatisfiable(m)
            | Self::Permanent(m) => KoshaError::NotFound(m),
        }
    }

    /// Map into the error convention expected by [`kosha_write::object_wal::WalObjectBackend`]:
    /// transient errors -> `StorageUnavailable`, conditional precondition loss ->
    /// `Io(AlreadyExists)`, everything else -> `Io(Other)`.
    pub(crate) fn into_wal_error(self, conditional: bool) -> KoshaError {
        match self {
            Self::PreconditionFailed(m) if conditional => {
                std::io::Error::new(std::io::ErrorKind::AlreadyExists, m).into()
            }
            Self::Transient {
                message,
                maybe_applied,
            } => KoshaError::storage_unavailable(message, maybe_applied),
            other => std::io::Error::other(other.to_string()).into(),
        }
    }
}

/// Uniform async object-store contract implemented by S3, GCS, and in-memory
/// backends.
///
/// Every key parameter is the **full** bucket key (already joined with the
/// configured key prefix by [`crate::s3_storage::S3Storage`]).
pub(crate) trait ObjectStore: Send + Sync + Debug {
    fn kind(&self) -> StoreBackendKind;
    fn bucket(&self) -> &str;

    /// Deadline for streaming a GET body of `bytes` length; `None` means unbounded.
    fn body_deadline(&self, bytes: u64) -> Option<Duration>;

    /// Upload an in-memory buffer with optional precondition and SSE/CMEK.
    /// Automatically uses multipart (S3) or resumable (GCS) upload for large payloads.
    fn put_bytes<'a>(
        &'a self,
        key: &'a str,
        data: Vec<u8>,
        opts: PutOptions,
    ) -> BoxFuture<'a, Result<PutResult, ObjectStoreError>>;

    /// Stream a local file from disk (computing incremental CRC32 so multi-GB
    /// segment files never materialize in RAM) and return `(bytes_uploaded, crc32)`.
    fn put_file<'a>(
        &'a self,
        key: &'a str,
        path: PathBuf,
        sse: Option<ObjectSse>,
        part_slots: Arc<tokio::sync::Semaphore>,
    ) -> BoxFuture<'a, Result<(u64, u32), ObjectStoreError>>;

    /// Fetch an object (or byte range) into memory.
    fn get_bytes<'a>(
        &'a self,
        key: &'a str,
        opts: GetOptions,
    ) -> BoxFuture<'a, Result<GetBytesOutput, ObjectStoreError>>;

    /// Open a streaming GET (whole object or byte range).
    fn get_stream<'a>(
        &'a self,
        key: &'a str,
        opts: GetOptions,
    ) -> BoxFuture<'a, Result<GetStreamOutput, ObjectStoreError>>;

    /// Fetch object metadata without downloading body bytes.
    #[cfg_attr(not(test), allow(dead_code))]
    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectHead, ObjectStoreError>>;

    /// List one page of objects (and optional common prefixes when `delimiter` is `Some`).
    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        delimiter: Option<&'a str>,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ListPage, ObjectStoreError>>;

    /// Delete one object. Idempotent: a missing object (404) succeeds.
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), ObjectStoreError>>;

    /// Delete a batch of keys. Idempotent for missing keys.
    fn delete_batch<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>>;

    /// Server-side copy within the same bucket, applying destination SSE/CMEK.
    fn copy<'a>(
        &'a self,
        src_key: &'a str,
        dst_key: &'a str,
        size_hint: u64,
        sse: Option<ObjectSse>,
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>>;

    /// List one page of all object versions (and delete markers on S3) under `prefix`.
    fn list_versions_page<'a>(
        &'a self,
        prefix: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<VersionListPage, ObjectStoreError>>;

    /// Permanently delete specific object versions / generations.
    fn delete_versions<'a>(
        &'a self,
        entries: &'a [VersionEntry],
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>>;

    /// List incomplete multipart uploads under `prefix` (S3); empty on GCS.
    fn list_incomplete_uploads<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, Result<Vec<IncompleteUpload>, ObjectStoreError>>;

    /// Abort one incomplete multipart upload (no-op if already absent).
    fn abort_incomplete_upload<'a>(
        &'a self,
        key: &'a str,
        upload_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>>;

    /// Generate a time-limited presigned GET URL.
    fn presign_get<'a>(
        &'a self,
        key: &'a str,
        expires_in: Duration,
    ) -> BoxFuture<'a, Result<String, ObjectStoreError>>;
}

/// Extract total object size from `Content-Range: bytes <first>-<last>/<size>`.
pub(crate) fn content_range_total(header: &str) -> Option<u64> {
    header.rsplit_once('/')?.1.trim().parse().ok()
}

/// Parse an RFC 3339 UTC timestamp (e.g. GCS `updated`:
/// `"2026-04-01T12:34:56.789Z"` or `"2026-04-01T12:34:56Z"`) into Unix epoch
/// milliseconds without external date-parsing crates.
pub(crate) fn parse_rfc3339_millis(raw: &str) -> Option<u64> {
    let s = raw.trim();
    let (date, rest) = s.split_once('T').or_else(|| s.split_once('t'))?;
    let mut dparts = date.split('-');
    let year: i64 = dparts.next()?.parse().ok()?;
    let month: i64 = dparts.next()?.parse().ok()?;
    let day: i64 = dparts.next()?.parse().ok()?;
    if dparts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }

    // Split timezone suffix: 'Z'/'z' or '+HH:MM'/'-HH:MM'.
    let (time_part, tz_offset_secs): (&str, i64) =
        if let Some(t) = rest.strip_suffix('Z').or_else(|| rest.strip_suffix('z')) {
            (t, 0)
        } else {
            let idx = rest.rfind(['+', '-'])?;
            let (t, tz) = rest.split_at(idx);
            let sign: i64 = if tz.starts_with('-') { -1 } else { 1 };
            let (th, tm) = tz[1..].split_once(':')?;
            let h: i64 = th.parse().ok()?;
            let m: i64 = tm.parse().ok()?;
            (t, sign * (h * 3600 + m * 60))
        };

    let (hms, frac) = match time_part.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (time_part, None),
    };
    let mut tparts = hms.split(':');
    let hour: i64 = tparts.next()?.parse().ok()?;
    let minute: i64 = tparts.next()?.parse().ok()?;
    let second: i64 = tparts.next()?.parse().ok()?;
    if tparts.next().is_some()
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&minute)
        || !(0..=60).contains(&second)
    {
        return None;
    }

    let millis: i64 = match frac {
        None => 0,
        Some(f) if !f.is_empty() && f.bytes().all(|b| b.is_ascii_digit()) => {
            let mut m = 0i64;
            let mut scale = 100i64;
            for b in f.bytes().take(3) {
                m += i64::from(b - b'0') * scale;
                scale /= 10;
            }
            m
        }
        _ => return None,
    };

    // Howard Hinnant's civil-from-days inverse (exact proleptic Gregorian).
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs = days * 86_400 + hour * 3600 + minute * 60 + second - tz_offset_secs;
    let total_ms = secs.checked_mul(1000)?.checked_add(millis)?;
    u64::try_from(total_ms).ok()
}

/// Format Unix epoch seconds into `(YYYYMMDD, YYYYMMDDTHHMMSSZ)` UTC strings
/// (used by GCS V4 Signed URLs).
pub(crate) fn format_utc_yyyymmdd_iso(unix_secs: u64) -> (String, String) {
    let days = (unix_secs / 86_400) as i64;
    let sod = unix_secs % 86_400;
    let hour = sod / 3600;
    let minute = (sod % 3600) / 60;
    let second = sod % 60;

    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);

    let datestamp = format!("{year:04}{m:02}{d:02}");
    let iso = format!("{datestamp}T{hour:02}{minute:02}{second:02}Z");
    (datestamp, iso)
}

#[cfg(test)]
mod time_tests {
    use super::*;

    #[test]
    fn rfc3339_and_utc_formatting_round_trip() {
        assert_eq!(parse_rfc3339_millis("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(
            parse_rfc3339_millis("2026-04-10T15:30:45.123Z"),
            Some(1_775_835_045_123)
        );
        assert_eq!(
            parse_rfc3339_millis("2026-04-10T17:30:45+02:00"),
            Some(1_775_835_045_000)
        );
        let (date, iso) = format_utc_yyyymmdd_iso(1_775_835_045);
        assert_eq!(date, "20260410");
        assert_eq!(iso, "20260410T153045Z");
    }
}
