//! S3 request counters: `kosha_s3_requests_total`, `kosha_s3_operations_total`
//! and `kosha_s3_bytes_total` (documented in `docs/metrics.md`).
//!
//! One SDK interceptor, [`RequestCounter`], is installed on the S3 client
//! when [`S3Storage`](crate::s3_storage::S3Storage) builds it. Every S3 call
//! Kosha makes goes through that client (segment uploads and reads, the
//! object-store WAL, exports, GC, namespace migration), so this is the one
//! place that sees every request, including the SDK's own retries.
//!
//! What is counted:
//!
//! - **Requests** (`kosha_s3_requests_total`): one per attempt the SDK put
//!   on the wire. S3 bills each attempt, so a put retried after a `503
//!   SlowDown` is two requests. An attempt that never left the process (a
//!   credential or signing failure) is not counted; one that got no answer
//!   (connection reset, timeout) is, as `transient`: it may have reached
//!   S3. An attempt whose caller stopped waiting (a deadline dropped the
//!   future: the WAL's `KOSHA_WAL_S3_TIMEOUT_MS`, a search deadline) is
//!   counted as `cancelled` when it is dropped.
//! - **Operations** (`kosha_s3_operations_total`): one per SDK call, with
//!   the final outcome after retries. Requests minus operations is the
//!   retries.
//! - **Bytes** (`kosha_s3_bytes_total`): request payload bytes of every
//!   transmitted `PutObject` / `UploadPart` attempt (`op="put"`), and the
//!   `content-length` of every 2xx `GetObject` answer (`op="get"`): the
//!   bytes S3 sent, whether or not the caller read the whole body.
//!
//! Cost: per attempt, one typed lookup in the SDK's config bag, a scan of
//! the request path (no allocation), a few relaxed atomic adds and one
//! small boxed state entry in the config bag. Nothing per search that does
//! not already make an S3 request; nothing on a cache hit.

use std::sync::atomic::{AtomicU64, Ordering};

use aws_sdk_s3::config::interceptors::{
    BeforeDeserializationInterceptorContextRef, BeforeTransmitInterceptorContextRef,
    FinalizerInterceptorContextRef,
};
use aws_sdk_s3::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_s3::error::BoxError;
use aws_smithy_runtime_api::client::orchestrator::Metadata;
use aws_smithy_types::config_bag::{Storable, StoreReplace};
use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeMetric};
use prometheus_client::metrics::counter::ConstCounter;
use prometheus_client::metrics::MetricType;

/// The S3 API call, from the SDK's operation name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Put,
    Get,
    Head,
    /// `ListObjectsV2`, `ListObjects`, `ListObjectVersions`.
    List,
    Delete,
    /// `DeleteObjects` (up to 1,000 keys per request).
    DeleteBatch,
    Copy,
    MultipartCreate,
    MultipartUploadPart,
    MultipartUploadPartCopy,
    MultipartComplete,
    MultipartAbort,
    MultipartList,
    Other,
}

impl Op {
    const ALL: [Op; 14] = [
        Op::Put,
        Op::Get,
        Op::Head,
        Op::List,
        Op::Delete,
        Op::DeleteBatch,
        Op::Copy,
        Op::MultipartCreate,
        Op::MultipartUploadPart,
        Op::MultipartUploadPartCopy,
        Op::MultipartComplete,
        Op::MultipartAbort,
        Op::MultipartList,
        Op::Other,
    ];

    fn from_operation(name: &str) -> Self {
        match name {
            "PutObject" => Op::Put,
            "GetObject" => Op::Get,
            "HeadObject" => Op::Head,
            "ListObjectsV2" | "ListObjects" | "ListObjectVersions" => Op::List,
            "DeleteObject" => Op::Delete,
            "DeleteObjects" => Op::DeleteBatch,
            "CopyObject" => Op::Copy,
            "CreateMultipartUpload" => Op::MultipartCreate,
            "UploadPart" => Op::MultipartUploadPart,
            "UploadPartCopy" => Op::MultipartUploadPartCopy,
            "CompleteMultipartUpload" => Op::MultipartComplete,
            "AbortMultipartUpload" => Op::MultipartAbort,
            "ListMultipartUploads" => Op::MultipartList,
            _ => Op::Other,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Op::Put => "put",
            Op::Get => "get",
            Op::Head => "head",
            Op::List => "list",
            Op::Delete => "delete",
            Op::DeleteBatch => "delete_batch",
            Op::Copy => "copy",
            Op::MultipartCreate => "multipart_create",
            Op::MultipartUploadPart => "multipart_upload_part",
            Op::MultipartUploadPartCopy => "multipart_upload_part_copy",
            Op::MultipartComplete => "multipart_complete",
            Op::MultipartAbort => "multipart_abort",
            Op::MultipartList => "multipart_list",
            Op::Other => "other",
        }
    }

    /// The `op` of `kosha_s3_bytes_total` this call's payload counts under.
    fn bytes_slot(self) -> Option<usize> {
        match self {
            Op::Put | Op::MultipartUploadPart => Some(0),
            Op::Get => Some(1),
            _ => None,
        }
    }
}

const BYTES_OPS: [&str; 2] = ["put", "get"];

/// What the object is, from its key (see [`Component::of_key`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Component {
    /// Segment files under `{tenant}/{namespace}/{segment}/`, and listings
    /// of a namespace's prefix.
    Segment,
    /// The object-store WAL, `_wal/`.
    Wal,
    /// A segment's `_COMMIT` marker: the per-segment object manifest
    /// listing each file with its size and CRC (the namespace manifest
    /// itself lives in the control store, not S3).
    Manifest,
    /// Namespace exports, `_exports/`.
    Export,
    /// Deletion vectors, `{segment}/deletes-{generation}.roaring`.
    Deletion,
    /// Everything else: the warm set, startup probes, bucket-wide
    /// listings, and `DeleteObjects` (its keys are in the body).
    Other,
}

impl Component {
    const ALL: [Component; 6] = [
        Component::Segment,
        Component::Wal,
        Component::Manifest,
        Component::Export,
        Component::Deletion,
        Component::Other,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Component::Segment => "segment",
            Component::Wal => "wal",
            Component::Manifest => "manifest",
            Component::Export => "export",
            Component::Deletion => "deletion",
            Component::Other => "other",
        }
    }

    /// Classify a key relative to `KOSHA_S3_PREFIX` (or a listing prefix).
    pub(crate) fn of_key(key: &str) -> Self {
        let key = key.trim_start_matches('/');
        let mut parts = key.split('/');
        let first = parts.next().unwrap_or("");
        match first {
            "_wal" => return Component::Wal,
            "_exports" => return Component::Export,
            "_warmset" | "" => return Component::Other,
            _ => {}
        }
        let last = key.rsplit('/').next().unwrap_or("");
        if last == crate::segment_commit::COMMIT_FILE {
            return Component::Manifest;
        }
        if last.starts_with("deletes-") && last.ends_with(".roaring") {
            return Component::Deletion;
        }
        // Namespace data is `{tenant}/{namespace}/...`: at least two parts.
        if parts.next().is_some_and(|ns| !ns.is_empty()) {
            Component::Segment
        } else {
            Component::Other
        }
    }
}

/// How an attempt (or, for operations, the call) ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// A 2xx/3xx answer.
    Ok,
    /// Throttled (429, a throttling code), a 5xx, a request timeout, no
    /// answer at all, or an answer that could not be read: the classes the
    /// SDK retries ([`crate::s3_storage::s3_answer_transient`]).
    Transient,
    /// Any other 4xx, including the expected ones: a missing key (404) and
    /// a lost conditional put (412).
    Permanent,
    /// The caller dropped the call before it finished (a deadline): sent,
    /// answer unknown.
    Cancelled,
}

impl Outcome {
    const ALL: [Outcome; 4] = [
        Outcome::Ok,
        Outcome::Transient,
        Outcome::Permanent,
        Outcome::Cancelled,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Outcome::Ok => "ok",
            Outcome::Transient => "transient",
            Outcome::Permanent => "permanent",
            Outcome::Cancelled => "cancelled",
        }
    }
}

const OPS: usize = Op::ALL.len();
const COMPONENTS: usize = Component::ALL.len();
const OUTCOMES: usize = Outcome::ALL.len();

type ByOutcome = [[[AtomicU64; OUTCOMES]; COMPONENTS]; OPS];

/// The counters. One process-wide instance ([`GLOBAL`]) backs `/metrics`;
/// tests count into their own.
#[derive(Debug)]
pub(crate) struct S3RequestCounts {
    requests: ByOutcome,
    operations: ByOutcome,
    bytes: [[AtomicU64; COMPONENTS]; BYTES_OPS.len()],
}

impl S3RequestCounts {
    pub(crate) const fn new() -> Self {
        Self {
            requests: [const { [const { [const { AtomicU64::new(0) }; OUTCOMES] }; COMPONENTS] };
                OPS],
            operations: [const { [const { [const { AtomicU64::new(0) }; OUTCOMES] }; COMPONENTS] };
                OPS],
            bytes: [const { [const { AtomicU64::new(0) }; COMPONENTS] }; BYTES_OPS.len()],
        }
    }

    #[cfg(test)]
    pub(crate) fn requests(&self, op: Op, component: Component, outcome: Outcome) -> u64 {
        self.requests[op as usize][component as usize][outcome as usize].load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn operations(&self, op: Op, component: Component, outcome: Outcome) -> u64 {
        self.operations[op as usize][component as usize][outcome as usize].load(Ordering::Relaxed)
    }

    #[cfg(test)]
    /// `op` is `"put"` or `"get"`.
    pub(crate) fn bytes(&self, op: &str, component: Component) -> u64 {
        let slot = BYTES_OPS.iter().position(|o| *o == op).expect("put or get");
        self.bytes[slot][component as usize].load(Ordering::Relaxed)
    }

    #[cfg(test)]
    /// Requests of every op, component and outcome.
    pub(crate) fn total_requests(&self) -> u64 {
        self.requests
            .iter()
            .flatten()
            .flatten()
            .map(|n| n.load(Ordering::Relaxed))
            .sum()
    }

    fn add(table: &ByOutcome, labels: Labels, outcome: Outcome) {
        table[labels.op as usize][labels.component as usize][outcome as usize]
            .fetch_add(1, Ordering::Relaxed);
    }

    fn add_bytes(&self, labels: Labels, bytes: u64) {
        if let Some(slot) = labels.op.bytes_slot() {
            self.bytes[slot][labels.component as usize].fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// Record one wire attempt (e.g. from native GCS HTTP client).
    pub(crate) fn record_request(&self, op: Op, component: Component, outcome: Outcome) {
        Self::add(&self.requests, Labels { op, component }, outcome);
    }

    /// Record one logical operation outcome after retries.
    pub(crate) fn record_operation(&self, op: Op, component: Component, outcome: Outcome) {
        Self::add(&self.operations, Labels { op, component }, outcome);
    }

    /// Record transferred payload bytes for `Op::Put` / `Op::MultipartUploadPart` / `Op::Get`.
    pub(crate) fn record_bytes(&self, op: Op, component: Component, bytes: u64) {
        self.add_bytes(Labels { op, component }, bytes);
    }
}

impl Component {
    /// Classify a full object key (including the configured prefix) the same
    /// way [`RequestCounter`] does for S3 URIs.
    pub(crate) fn of_full_key(prefix: &str, key: &str) -> Self {
        let prefix = prefix.trim_matches('/');
        let key = key.trim_start_matches('/');
        let relative = if prefix.is_empty() {
            key
        } else {
            key.strip_prefix(prefix)
                .and_then(|rest| {
                    rest.strip_prefix('/')
                        .or_else(|| rest.is_empty().then_some(""))
                })
                .unwrap_or(key)
        };
        Self::of_key(relative)
    }
}

/// What `/metrics` reports.
pub(crate) static GLOBAL: S3RequestCounts = S3RequestCounts::new();

#[derive(Clone, Copy, Debug)]
struct Labels {
    op: Op,
    component: Component,
}

/// One sent attempt, or one call, not yet finished. Kept in the call's
/// config bag; dropped unfinished (the caller dropped the future) it
/// counts as [`Outcome::Cancelled`].
#[derive(Debug)]
struct Pending {
    counts: &'static S3RequestCounts,
    table: Table,
    labels: Labels,
    /// For a call: whether any attempt was sent (an unsent call is not
    /// counted).
    sent: bool,
    done: bool,
}

#[derive(Clone, Copy, Debug)]
enum Table {
    Requests,
    Operations,
}

impl Pending {
    fn finish(mut self, outcome: Option<Outcome>) {
        self.done = true;
        if let Some(outcome) = outcome {
            self.record(outcome);
        }
    }

    fn record(&self, outcome: Outcome) {
        let table = match self.table {
            Table::Requests => &self.counts.requests,
            Table::Operations => &self.counts.operations,
        };
        S3RequestCounts::add(table, self.labels, outcome);
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        if !self.done && self.sent {
            self.record(Outcome::Cancelled);
        }
    }
}

#[derive(Debug)]
struct PendingAttempt(Option<Pending>);

impl Storable for PendingAttempt {
    type Storer = StoreReplace<Self>;
}

#[derive(Debug)]
struct PendingCall(Option<Pending>);

impl Storable for PendingCall {
    type Storer = StoreReplace<Self>;
}

/// The SDK interceptor that counts. See the module docs.
#[derive(Debug)]
pub(crate) struct RequestCounter {
    counts: &'static S3RequestCounts,
    /// `"{bucket}/"`: stripped from a path-style request path.
    bucket: String,
    /// `"{KOSHA_S3_PREFIX}/"` (empty for no prefix): stripped from keys.
    prefix: String,
}

impl RequestCounter {
    pub(crate) fn new(counts: &'static S3RequestCounts, bucket: &str, prefix: &str) -> Self {
        let prefix = prefix.trim_matches('/');
        Self {
            counts,
            bucket: format!("{bucket}/"),
            prefix: if prefix.is_empty() {
                String::new()
            } else {
                format!("{prefix}/")
            },
        }
    }

    /// The key a request addresses, relative to the prefix: the path
    /// (minus the bucket, path-style), or a listing's `prefix=` parameter.
    /// Percent-escapes are left alone: every marker [`Component::of_key`]
    /// looks for is plain ASCII the SDK does not escape, and `/` stays
    /// unescaped in paths; a listing prefix's `%2F` is decoded.
    fn component(&self, uri: &str) -> Component {
        let after_scheme = uri.split_once("://").map_or(uri, |(_, rest)| rest);
        let path_and_query = after_scheme
            .find('/')
            .map_or("", |slash| &after_scheme[slash + 1..]);
        let (path, query) = path_and_query
            .split_once('?')
            .unwrap_or((path_and_query, ""));
        // Path-style puts the bucket first. A virtual-hosted key whose
        // first part happens to equal the bucket name would lose it here;
        // that changes only which component it counts under.
        let path = path
            .strip_prefix(self.bucket.as_str())
            .or_else(|| (path == self.bucket.trim_end_matches('/')).then_some(""))
            .unwrap_or(path);
        if path.is_empty() {
            let listed = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("prefix="))
                .unwrap_or("");
            let decoded = percent_decode(listed);
            return Component::of_key(self.strip_prefix(&decoded));
        }
        Component::of_key(self.strip_prefix(path))
    }

    fn strip_prefix<'a>(&self, key: &'a str) -> &'a str {
        if self.prefix.is_empty() {
            return key;
        }
        key.strip_prefix(self.prefix.as_str())
            .or_else(|| (key == self.prefix.trim_end_matches('/')).then_some(""))
            .unwrap_or(key)
    }
}

/// `%XX` escapes decoded (listing prefixes only; invalid escapes kept).
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                out.push(hi << 4 | lo);
                i += 3;
                continue;
            }
        }
        out.push(if bytes[i] == b'+' { b' ' } else { bytes[i] });
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The S3 error code of a failed call, for the operations Kosha makes
/// (error path only).
fn error_code(
    error: &aws_smithy_runtime_api::client::interceptors::context::Error,
) -> Option<&str> {
    use aws_sdk_s3::error::ProvideErrorMetadata;
    use aws_sdk_s3::operation::*;
    macro_rules! code_of {
        ($($t:ty),* $(,)?) => {
            $(if let Some(e) = error.downcast_ref::<$t>() {
                return e.code();
            })*
        };
    }
    code_of!(
        put_object::PutObjectError,
        get_object::GetObjectError,
        head_object::HeadObjectError,
        list_objects_v2::ListObjectsV2Error,
        list_object_versions::ListObjectVersionsError,
        delete_object::DeleteObjectError,
        delete_objects::DeleteObjectsError,
        copy_object::CopyObjectError,
        create_multipart_upload::CreateMultipartUploadError,
        upload_part::UploadPartError,
        upload_part_copy::UploadPartCopyError,
        complete_multipart_upload::CompleteMultipartUploadError,
        abort_multipart_upload::AbortMultipartUploadError,
        list_multipart_uploads::ListMultipartUploadsError,
    );
    None
}

/// How an attempt or a call ended; `None` if nothing was sent.
fn outcome(context: &FinalizerInterceptorContextRef<'_>) -> Option<Outcome> {
    let status = context.response().map(|r| r.status().as_u16());
    match context.output_or_error() {
        Some(Ok(_)) => Some(Outcome::Ok),
        Some(Err(error)) => match status {
            Some(status) => {
                let code = error.as_operation_error().and_then(error_code);
                Some(
                    match crate::s3_storage::s3_answer_transient(Some(status), code) {
                        Some(_) => Outcome::Transient,
                        // A 2xx/3xx whose body did not parse: the answer
                        // was lost, as with a dropped connection.
                        None if status < 400 => Outcome::Transient,
                        None => Outcome::Permanent,
                    },
                )
            }
            // No answer: sent and lost, or never sent.
            None => (error.is_connector_error() || error.is_timeout_error())
                .then_some(Outcome::Transient),
        },
        None => status.map(|s| {
            if s < 400 {
                Outcome::Ok
            } else {
                Outcome::Permanent
            }
        }),
    }
}

fn header_u64(headers: &aws_smithy_runtime_api::http::Headers, name: &str) -> Option<u64> {
    headers.get(name).and_then(|v| v.trim().parse().ok())
}

impl Intercept for RequestCounter {
    fn name(&self) -> &'static str {
        "KoshaS3RequestCounter"
    }

    fn read_after_serialization(
        &self,
        context: &BeforeTransmitInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let op = cfg
            .load::<Metadata>()
            .map_or(Op::Other, |m| Op::from_operation(m.name()));
        let labels = Labels {
            op,
            component: self.component(context.request().uri()),
        };
        cfg.interceptor_state().store_put(PendingCall(Some(Pending {
            counts: self.counts,
            table: Table::Operations,
            labels,
            sent: false,
            done: false,
        })));
        Ok(())
    }

    fn read_before_transmit(
        &self,
        context: &BeforeTransmitInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let Some(call) = cfg
            .get_mut_from_interceptor_state::<PendingCall>()
            .and_then(|p| p.0.as_mut())
        else {
            return Ok(());
        };
        call.sent = true;
        let labels = call.labels;
        if labels.op.bytes_slot() == Some(0) {
            let headers = context.request().headers();
            if let Some(bytes) = header_u64(headers, "x-amz-decoded-content-length")
                .or_else(|| header_u64(headers, "content-length"))
                .or_else(|| context.request().body().content_length())
            {
                self.counts.add_bytes(labels, bytes);
            }
        }
        cfg.interceptor_state()
            .store_put(PendingAttempt(Some(Pending {
                counts: self.counts,
                table: Table::Requests,
                labels,
                sent: true,
                done: false,
            })));
        Ok(())
    }

    fn read_after_attempt(
        &self,
        context: &FinalizerInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let Some(attempt) = cfg
            .get_mut_from_interceptor_state::<PendingAttempt>()
            .and_then(|p| p.0.take())
        else {
            return Ok(());
        };
        attempt.finish(outcome(context));
        Ok(())
    }

    /// GET bytes, here rather than after the attempt: a streaming
    /// answer's response moves into the output when it is deserialized.
    fn read_after_transmit(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let Some(attempt) = cfg.load::<PendingAttempt>().and_then(|p| p.0.as_ref()) else {
            return Ok(());
        };
        let response = context.response();
        if attempt.labels.op.bytes_slot() == Some(1) && response.status().is_success() {
            if let Some(bytes) = header_u64(response.headers(), "content-length") {
                self.counts.add_bytes(attempt.labels, bytes);
            }
        }
        Ok(())
    }

    fn read_after_execution(
        &self,
        context: &FinalizerInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        if let Some(call) = cfg
            .get_mut_from_interceptor_state::<PendingCall>()
            .and_then(|p| p.0.take())
        {
            let sent = call.sent;
            call.finish(outcome(context).filter(|_| sent));
        }
        Ok(())
    }
}

/// Encodes [`GLOBAL`] for `/metrics`, labelled with this process's role.
/// Only series that have counted something are emitted (they never return
/// to zero within a process), so an idle pod adds no series.
#[derive(Debug)]
pub(crate) struct S3Collector {
    pub role: &'static str,
}

impl Collector for S3Collector {
    fn encode(&self, encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
        encode(&GLOBAL, self.role, encoder)
    }
}

fn encode(
    counts: &S3RequestCounts,
    role: &str,
    mut encoder: DescriptorEncoder,
) -> Result<(), std::fmt::Error> {
    for (name, help, table) in [
        (
            "kosha_s3_requests",
            "S3 requests sent, one per SDK attempt (retries included; S3 bills each).",
            &counts.requests,
        ),
        (
            "kosha_s3_operations",
            "S3 calls, one per SDK operation, with the outcome after the SDK's retries.",
            &counts.operations,
        ),
    ] {
        let mut family = encoder.encode_descriptor(name, help, None, MetricType::Counter)?;
        for op in Op::ALL {
            for component in Component::ALL {
                for outcome in Outcome::ALL {
                    let value = table[op as usize][component as usize][outcome as usize]
                        .load(Ordering::Relaxed);
                    if value == 0 {
                        continue;
                    }
                    let labels = [
                        ("op", op.as_str()),
                        ("component", component.as_str()),
                        ("outcome", outcome.as_str()),
                        ("role", role),
                    ];
                    ConstCounter::new(value).encode(family.encode_family(&labels)?)?;
                }
            }
        }
    }
    let mut family = encoder.encode_descriptor(
        "kosha_s3_bytes",
        "S3 payload bytes: put = request bytes of every PutObject/UploadPart attempt, \
         get = content-length of every 2xx GetObject answer.",
        None,
        MetricType::Counter,
    )?;
    for (slot, op) in BYTES_OPS.iter().enumerate() {
        for component in Component::ALL {
            let value = counts.bytes[slot][component as usize].load(Ordering::Relaxed);
            if value == 0 {
                continue;
            }
            let labels = [
                ("op", *op),
                ("component", component.as_str()),
                ("role", role),
            ];
            ConstCounter::new(value).encode(family.encode_family(&labels)?)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_classify_by_component() {
        let ns = kosha_core::NamespaceId("acme/docs".into());
        let seg = kosha_core::SegmentId("seg_1".into());
        let dv = kosha_core::deletes::DeletionVector {
            generation: "a".repeat(64),
            count: 1,
            namespace: None,
        };
        for (key, want) in [
            ("acme/docs/seg_1/doc_store.bin", Component::Segment),
            ("acme/docs/", Component::Segment),
            ("_legacy/ns/seg/postings.bin", Component::Segment),
            ("acme/docs/seg_1/_COMMIT", Component::Manifest),
            (&dv.path(&ns, &seg).unwrap(), Component::Deletion),
            ("_wal/ingest-0/00000000000000000001.bin", Component::Wal),
            ("_wal/", Component::Wal),
            ("_exports/acme/e1/attempt-1/part-0.jsonl", Component::Export),
            (&crate::warm::warm_set_path("query"), Component::Other),
            ("", Component::Other),
            ("acme", Component::Other),
        ] {
            assert_eq!(Component::of_key(key), want, "{key}");
        }
    }

    #[test]
    fn request_uris_strip_bucket_and_prefix() {
        let c = RequestCounter::new(&GLOBAL, "bkt", "pre/fix");
        for (uri, want) in [
            // Path-style.
            ("http://h:9000/bkt/pre/fix/_wal/w/1.bin", Component::Wal),
            (
                "http://h:9000/bkt/pre/fix/a/b/s/_COMMIT",
                Component::Manifest,
            ),
            (
                "http://h:9000/bkt?list-type=2&prefix=pre%2Ffix%2F_exports%2Fa%2F",
                Component::Export,
            ),
            (
                "http://h:9000/bkt/?list-type=2&prefix=pre%2Ffix%2Fa%2Fb%2F",
                Component::Segment,
            ),
            ("http://h:9000/bkt?delete", Component::Other),
            // Virtual-hosted.
            (
                "https://bkt.s3.us-east-1.amazonaws.com/pre/fix/a/b/s/f.bin?x-id=GetObject",
                Component::Segment,
            ),
            (
                "https://bkt.s3.amazonaws.com/?list-type=2&prefix=pre/fix/_wal/",
                Component::Wal,
            ),
        ] {
            assert_eq!(c.component(uri), want, "{uri}");
        }
        let bare = RequestCounter::new(&GLOBAL, "bkt", "");
        assert_eq!(bare.component("http://h/bkt/_wal/x"), Component::Wal);
    }

    #[test]
    fn percent_decoding() {
        assert_eq!(percent_decode("a%2Fb%2f_c"), "a/b/_c");
        assert_eq!(percent_decode("bad%zz%2"), "bad%zz%2");
    }

    #[test]
    fn only_counted_series_are_emitted() {
        let counts: &'static S3RequestCounts = Box::leak(Box::new(S3RequestCounts::new()));
        let labels = Labels {
            op: Op::Put,
            component: Component::Segment,
        };
        S3RequestCounts::add(&counts.requests, labels, Outcome::Ok);
        S3RequestCounts::add(&counts.requests, labels, Outcome::Transient);
        counts.add_bytes(labels, 10);
        let mut registry = prometheus_client::registry::Registry::default();
        #[derive(Debug)]
        struct Local(&'static S3RequestCounts);
        impl Collector for Local {
            fn encode(&self, encoder: DescriptorEncoder) -> Result<(), std::fmt::Error> {
                encode(self.0, "ingest", encoder)
            }
        }
        registry.register_collector(Box::new(Local(counts)));
        let mut text = String::new();
        prometheus_client::encoding::text::encode(&mut text, &registry).unwrap();
        assert!(text.contains(
            "kosha_s3_requests_total{op=\"put\",component=\"segment\",outcome=\"ok\",role=\"ingest\"} 1"
        ), "{text}");
        assert!(text.contains(
            "kosha_s3_requests_total{op=\"put\",component=\"segment\",outcome=\"transient\",role=\"ingest\"} 1"
        ), "{text}");
        assert!(
            text.contains(
                "kosha_s3_bytes_total{op=\"put\",component=\"segment\",role=\"ingest\"} 10"
            ),
            "{text}"
        );
        assert_eq!(
            text.matches("kosha_s3_requests_total{").count(),
            2,
            "{text}"
        );
        assert!(!text.contains("kosha_s3_operations_total{"), "{text}");
    }
}
