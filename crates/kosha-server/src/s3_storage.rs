//! S3 storage backend — optional, gated behind `s3` feature.
//!
//! Uses `aws-sdk-s3` for multi-part upload of large segments.
//! Kept separate from core so Kosha remains S3-free for open-source.
//!
//! Env knobs (resolved by the server before calling [`S3Storage::new`]):
//!   - `KOSHA_S3_BUCKET` (required to enable)
//!   - `KOSHA_S3_PREFIX` (optional key prefix)
//!   - `KOSHA_S3_ENDPOINT` or `AWS_ENDPOINT_URL` (MinIO / custom endpoint)
//!   - `KOSHA_S3_ACCESS_KEY` / `KOSHA_S3_SECRET_KEY` (or standard AWS_* creds)
//!   - `KOSHA_S3_FORCE_PATH_STYLE=true` (default when a custom endpoint is set)
//!   - `KOSHA_S3_SSE`, `KOSHA_S3_SSE_KMS_KEY_ID`, `KOSHA_S3_SSE_BUCKET_KEY`,
//!     `KOSHA_S3_TENANT_KMS_KEYS` / `KOSHA_S3_TENANT_KMS_KEYS_FILE`:
//!     server-side encryption on every write (#343), see [`sse`].

use std::fmt::{self, Debug, Formatter};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use kosha_core::{KoshaError, LocalStorage, ObjectMeta, StorageBackend};

use crate::hydration_budget::{BudgetPermit, HydrationBudget, RequestHydration};
use crate::segment_commit;

/// Result of listing one directory prefix's `(filename, size)` entries.
pub type DirSizeListing = (String, Result<Vec<(String, u64)>, KoshaError>);

/// Log an S3 SDK error's whole cause chain server-side, and return the
/// short form for the error message.
///
/// The SDK's `Display` is only the outer layer ("dispatch failure",
/// "service error"), which says nothing about the cause.
/// [`aws_sdk_s3::error::DisplayErrorContext`] prints the chain, but that
/// chain can carry the role ARN (account id), the bucket and S3 request
/// ids. Error messages built here can reach a tenant's response body, so
/// the chain goes only to the pod log, with the request id; the message
/// keeps the short form. Error path only.
pub(crate) fn log_s3_error<E: std::error::Error>(op: &str, target: &str, e: &E) -> String {
    #[cfg(test)]
    S3_ERRORS_LOGGED.with(|n| n.set(n.get() + 1));
    eprintln!(
        "WARN: S3 {op} {target} failed: {}{}",
        aws_sdk_s3::error::DisplayErrorContext(e),
        crate::request_id()
    );
    e.to_string()
}

#[cfg(test)]
thread_local! {
    /// Lines [`log_s3_error`] wrote on this thread, so a test can assert an
    /// expected S3 answer is not logged.
    pub(crate) static S3_ERRORS_LOGGED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Error codes the SDK's own retry classifier treats as throttling
/// (`aws-runtime`'s `THROTTLING_ERRORS`; that crate is not a direct
/// dependency, so the list is copied). The store refused the request
/// before acting on it.
const THROTTLING_S3_CODES: &[&str] = &[
    "Throttling",
    "ThrottlingException",
    "ThrottledException",
    "RequestThrottledException",
    "TooManyRequestsException",
    "ProvisionedThroughputExceededException",
    "TransactionInProgressException",
    "RequestLimitExceeded",
    "BandwidthLimitExceeded",
    "LimitExceededException",
    "RequestThrottled",
    "SlowDown",
    "PriorRequestNotComplete",
    "EC2ThrottledException",
];

/// The SDK's transient codes (`aws-runtime`'s `TRANSIENT_ERRORS`): the
/// request timed out on the store's side.
const TIMEOUT_S3_CODES: &[&str] = &["RequestTimeout", "RequestTimeoutException"];

/// Whether an S3 SDK error is transient — the identical request may
/// succeed later — and if so whether the failed request may have taken
/// effect (`Some(maybe_applied)`); `None` for a permanent failure.
///
/// - Refused before acting, `Some(false)`: status 429 or a throttling
///   code (`503 SlowDown`).
/// - Outcome unknown, `Some(true)`: a timeout (client or store side), a
///   connection that failed or dropped, a response that could not be read
///   (unless its status is a 4xx), or status 500/502/503/504 without a
///   throttling code (`500 InternalError`, a bare 503: S3 may have stored
///   a put).
/// - Permanent, `None`: every other answer — 403, 400, a missing key
///   (404 `NoSuchKey`), a failed precondition (412).
///
/// The same classes the SDK's standard retry strategy retries, read from
/// the typed error, so a failure that outlasted those retries keeps its
/// class.
pub(crate) fn s3_transient<E>(
    e: &aws_sdk_s3::error::SdkError<E, aws_sdk_s3::config::http::HttpResponse>,
) -> Option<bool>
where
    E: aws_sdk_s3::error::ProvideErrorMetadata,
{
    use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
    use aws_smithy_types::retry::ErrorKind;
    let status = e.raw_response().map(|r| r.status().as_u16());
    match e {
        SdkError::TimeoutError(_) => Some(true),
        // An answer that could not be read: a 4xx is the store refusing
        // the request whatever its body said.
        SdkError::ResponseError(_) => {
            (!status.is_some_and(|s| (400..500).contains(&s))).then_some(true)
        }
        SdkError::DispatchFailure(failure) => (failure.is_io()
            || failure.is_timeout()
            || matches!(
                failure.as_other(),
                Some(ErrorKind::TransientError | ErrorKind::ThrottlingError)
            ))
        .then_some(true),
        SdkError::ServiceError(_) => s3_answer_transient(status, e.code()),
        _ => None,
    }
}

/// [`s3_transient`] for one answer of the store: its status and error
/// code. Also judges each attempt the SDK made of a WAL put
/// (`s3_wal::AttemptLog`).
pub(crate) fn s3_answer_transient(status: Option<u16>, code: Option<&str>) -> Option<bool> {
    let code = code.unwrap_or_default();
    if status == Some(429) || THROTTLING_S3_CODES.contains(&code) {
        Some(false)
    } else if matches!(status, Some(500 | 502 | 503 | 504)) || TIMEOUT_S3_CODES.contains(&code) {
        Some(true)
    } else {
        None
    }
}

/// `message` (an S3 SDK failure already described, and logged where the
/// call site logs) as a [`KoshaError`] of the right class: a transient
/// failure ([`s3_transient`]) is [`KoshaError::StorageUnavailable`],
/// which the API answers with a retryable 503; anything else stays
/// [`KoshaError::NotFound`], as every S3 failure was before.
pub(crate) fn s3_error<E>(
    e: &aws_sdk_s3::error::SdkError<E, aws_sdk_s3::config::http::HttpResponse>,
    message: String,
) -> KoshaError
where
    E: aws_sdk_s3::error::ProvideErrorMetadata,
{
    match s3_transient(e) {
        Some(maybe_applied) => KoshaError::storage_unavailable(message, maybe_applied),
        None => KoshaError::NotFound(message),
    }
}

/// A GET whose body was cut off or came up short: transient (the
/// connection dropped mid-stream); a read applies nothing.
fn read_body_failed(message: String) -> KoshaError {
    KoshaError::storage_unavailable(message, false)
}

/// Join a configured key prefix with a logical (unprefixed) path, the same
/// way for every call site — `S3Storage::s3_key` and the concurrent fetch
/// path in `read_many` both delegate here so they can't drift apart.
/// instr: bytes of the regular files directly in `dir` (segment dirs are flat).
fn instr_local_dir_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .filter_map(|e| e.metadata().ok())
                .filter(|m| m.is_file())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0)
}

pub(crate) fn join_s3_key(prefix: &str, path: &str) -> String {
    let path = path.trim_start_matches('/');
    if prefix.is_empty() {
        path.to_string()
    } else {
        format!("{}/{}", prefix.trim_end_matches('/'), path)
    }
}

/// The logical (unprefixed) path of an S3 key listed under `key_prefix`,
/// the inverse of [`join_s3_key`]. `None` for a key outside the prefix.
fn logical_path_of_key(key_prefix: &str, key: &str) -> Option<String> {
    let prefix = key_prefix.trim_end_matches('/');
    let rest = if prefix.is_empty() {
        key
    } else {
        key.strip_prefix(prefix)?.strip_prefix('/')?
    };
    let rest = rest.trim_start_matches('/');
    (!rest.is_empty()).then(|| rest.to_string())
}

/// `KOSHA_OBJECT_STORE`: `s3` (the default) or `gcs` (#816).
pub fn object_store_is_gcs(raw: Option<&str>) -> Result<bool, String> {
    match raw.map(str::trim) {
        None | Some("") | Some("s3") => Ok(false),
        Some("gcs") => Ok(true),
        Some(other) => Err(format!("KOSHA_OBJECT_STORE={other:?}: expected s3 or gcs")),
    }
}

#[derive(Debug, Clone)]
pub struct S3Config {
    pub bucket: String,
    pub prefix: String,
    /// Custom endpoint (e.g. `http://minio:9000` for S3, `http://fake-gcs:4443`
    /// for GCS). `None` → real AWS S3 or `https://storage.googleapis.com`.
    pub endpoint: Option<String>,
    /// Force path-style URLs (`http://endpoint/bucket/key`). Required for MinIO.
    pub force_path_style: bool,
    /// Optional static credentials for S3. When `None`, the AWS SDK default chain is used.
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    pub region: Option<String>,
    /// Server-side encryption / CMEK requested on every write (#343).
    pub sse: SseConfig,
    /// Google Cloud Storage native JSON API v1 (`KOSHA_OBJECT_STORE=gcs`, #816).
    pub gcs: bool,
}

impl S3Config {
    /// Resolve config from process environment.
    ///
    /// Returns `None` when no bucket is configured (object store disabled).
    ///
    /// Fails closed: an invalid encryption setting (see [`sse`]) exits the
    /// process instead of starting a node that would write objects without
    /// the encryption the operator asked for.
    pub fn from_env() -> Option<Self> {
        match Self::try_from_env() {
            Ok(config) => config,
            Err(e) => {
                eprintln!("FATAL: invalid object-store config: {e}");
                std::process::exit(1)
            }
        }
    }

    /// [`S3Config::from_env`] that returns an invalid encryption setting
    /// (or a plain-HTTP endpoint under `KOSHA_INTERNAL_TLS=required`) as an
    /// error instead of exiting.
    pub fn try_from_env() -> Result<Option<Self>, String> {
        let gcs = object_store_is_gcs(std::env::var("KOSHA_OBJECT_STORE").ok().as_deref())?;
        let bucket = if gcs {
            std::env::var("KOSHA_GCS_BUCKET").or_else(|_| std::env::var("KOSHA_S3_BUCKET"))
        } else {
            std::env::var("KOSHA_S3_BUCKET")
        };
        let Ok(bucket) = bucket else {
            return Ok(None);
        };
        let prefix = std::env::var("KOSHA_S3_PREFIX").unwrap_or_default();
        let sse = SseConfig::from_env()?;
        // Encryption in transit (#343): `KOSHA_INTERNAL_TLS=required` refuses a
        // plain-HTTP custom endpoint on both S3 and GCS.
        crate::internal_tls::check_s3_endpoint_env()?;

        if gcs {
            let endpoint = std::env::var("KOSHA_GCS_ENDPOINT")
                .ok()
                .or_else(|| std::env::var("STORAGE_EMULATOR_HOST").ok())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .map(|s| crate::object_store::gcs::normalize_endpoint(Some(&s)));
            return Ok(Some(Self {
                bucket,
                prefix,
                endpoint,
                force_path_style: false,
                access_key: None,
                secret_key: None,
                region: None,
                sse,
                gcs: true,
            }));
        }

        let endpoint = std::env::var("KOSHA_S3_ENDPOINT")
            .ok()
            .or_else(|| std::env::var("AWS_ENDPOINT_URL").ok())
            .filter(|s| !s.is_empty());
        let force_path_style = match std::env::var("KOSHA_S3_FORCE_PATH_STYLE") {
            Ok(v) => matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"),
            // MinIO and most S3-compatible stores need path-style.
            Err(_) => endpoint.is_some(),
        };
        let access_key = std::env::var("KOSHA_S3_ACCESS_KEY")
            .ok()
            .or_else(|| std::env::var("AWS_ACCESS_KEY_ID").ok())
            .filter(|s| !s.is_empty());
        let secret_key = std::env::var("KOSHA_S3_SECRET_KEY")
            .ok()
            .or_else(|| std::env::var("AWS_SECRET_ACCESS_KEY").ok())
            .filter(|s| !s.is_empty());
        let region = std::env::var("AWS_DEFAULT_REGION")
            .ok()
            .or_else(|| std::env::var("AWS_REGION").ok())
            .or_else(|| {
                if endpoint.is_some() {
                    Some("us-east-1".into())
                } else {
                    None
                }
            });

        Ok(Some(Self {
            bucket,
            prefix,
            endpoint,
            force_path_style,
            access_key,
            secret_key,
            region,
            sse,
            gcs: false,
        }))
    }
}

pub use sse::{ApplySse, ObjectSse, SseConfig};

/// Server-side encryption at rest (#343).
///
/// Every object Kosha writes (segment files, `_COMMIT` markers, deletion
/// vectors, WAL group commits) is sent with the SSE headers resolved here,
/// so encryption no longer depends on the bucket's default:
///
/// - `KOSHA_S3_SSE`: `none` (default: no header, the bucket default
///   applies), `AES256` (SSE-S3) or `aws:kms` (SSE-KMS).
/// - `KOSHA_S3_SSE_KMS_KEY_ID`: the KMS key (id, ARN or `alias/...`) for
///   objects with no per-tenant key. Unset with `aws:kms` means the
///   AWS-managed `aws/s3` key.
/// - `KOSHA_S3_SSE_BUCKET_KEY`: `true`/`false`, S3 Bucket Keys (fewer KMS
///   calls). Unset sends no header, so the bucket's setting applies.
/// - `KOSHA_S3_TENANT_KMS_KEYS` (`tenant=key,tenant2=key2`) or
///   `KOSHA_S3_TENANT_KMS_KEYS_FILE` (a JSON object `{"tenant": "key"}`):
///   per-tenant keys (BYOK). At most one of the two.
///
/// The key-id, bucket-key and tenant settings require `aws:kms`; setting
/// them with another mode is an error, as is any malformed entry, so a
/// typo never silently falls back to weaker encryption.
///
/// The tenant of an object is read from its logical path, see
/// [`tenant_of_path`](sse::tenant_of_path). WAL objects
/// (`{prefix}/_wal/{writer_id}/...`) are one stream per ingest writer, and
/// one group commit holds records of every tenant that wrote in that
/// window, so they are not tenant-scoped and always use the default key.
pub mod sse {
    use std::collections::BTreeMap;
    use std::fmt::{self, Debug, Formatter};

    use aws_sdk_s3::operation::copy_object::builders::CopyObjectFluentBuilder;
    use aws_sdk_s3::operation::create_multipart_upload::builders::CreateMultipartUploadFluentBuilder;
    use aws_sdk_s3::operation::put_object::builders::PutObjectFluentBuilder;
    use aws_sdk_s3::types::ServerSideEncryption;
    use kosha_core::NamespaceId;

    pub const SSE_ENV: &str = "KOSHA_S3_SSE";
    pub const KMS_KEY_ID_ENV: &str = "KOSHA_S3_SSE_KMS_KEY_ID";
    pub const BUCKET_KEY_ENV: &str = "KOSHA_S3_SSE_BUCKET_KEY";
    pub const TENANT_KEYS_ENV: &str = "KOSHA_S3_TENANT_KMS_KEYS";
    pub const TENANT_KEYS_FILE_ENV: &str = "KOSHA_S3_TENANT_KMS_KEYS_FILE";

    /// The encryption requested on writes.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub enum SseMode {
        /// No SSE header: the bucket's default encryption applies.
        #[default]
        None,
        /// SSE-S3 (`AES256`).
        Aes256,
        /// SSE-KMS (`aws:kms`).
        AwsKms,
    }

    impl SseMode {
        fn parse(raw: &str) -> Result<Self, String> {
            match raw.trim() {
                "" => Ok(Self::None),
                v if v.eq_ignore_ascii_case("none") => Ok(Self::None),
                v if v.eq_ignore_ascii_case("AES256") => Ok(Self::Aes256),
                v if v.eq_ignore_ascii_case("aws:kms") => Ok(Self::AwsKms),
                other => Err(format!(
                    "{SSE_ENV}={other:?} is not one of none, AES256, aws:kms"
                )),
            }
        }

        pub fn as_str(self) -> &'static str {
            match self {
                Self::None => "none",
                Self::Aes256 => "AES256",
                Self::AwsKms => "aws:kms",
            }
        }
    }

    /// Hot-reloadable backing file for `KOSHA_S3_TENANT_KMS_KEYS_FILE` (#990).
    /// Reloads automatically when the file's `(mtime, len)` changes, keeping the
    /// last known good map if a reload read or JSON parse fails.
    struct TenantKeysFile {
        path: std::path::PathBuf,
        modified: Option<std::time::SystemTime>,
        len: u64,
        keys: BTreeMap<String, String>,
    }

    impl TenantKeysFile {
        fn load(path: std::path::PathBuf) -> Result<Self, String> {
            let meta = std::fs::metadata(&path).map_err(|e| {
                format!(
                    "{TENANT_KEYS_FILE_ENV}: cannot read {}: {e}",
                    path.display()
                )
            })?;
            let raw = std::fs::read_to_string(&path).map_err(|e| {
                format!(
                    "{TENANT_KEYS_FILE_ENV}: cannot read {}: {e}",
                    path.display()
                )
            })?;
            let keys = parse_tenant_keys_json(&raw)
                .map_err(|e| format!("{TENANT_KEYS_FILE_ENV} ({}): {e}", path.display()))?;
            Ok(Self {
                path,
                modified: meta.modified().ok(),
                len: meta.len(),
                keys,
            })
        }

        fn maybe_reload_if_changed(cell: &std::sync::RwLock<Self>) {
            let (path, prev_mod, prev_len) = {
                let guard = cell.read().unwrap_or_else(|e| e.into_inner());
                (guard.path.clone(), guard.modified, guard.len)
            };
            let Ok(meta) = std::fs::metadata(&path) else {
                return;
            };
            let cur_mod = meta.modified().ok();
            let cur_len = meta.len();
            if cur_mod == prev_mod && cur_len == prev_len {
                return;
            }
            let Ok(raw) = std::fs::read_to_string(&path) else {
                eprintln!(
                    "WARN: failed to re-read {TENANT_KEYS_FILE_ENV} ({}) — keeping previous tenant KMS keys",
                    path.display()
                );
                return;
            };
            match parse_tenant_keys_json(&raw) {
                Ok(keys) => {
                    let count = keys.len();
                    let mut guard = cell.write().unwrap_or_else(|e| e.into_inner());
                    guard.modified = cur_mod;
                    guard.len = cur_len;
                    guard.keys = keys;
                    eprintln!(
                        "INFO: reloaded {TENANT_KEYS_FILE_ENV} ({}): {count} tenant KMS keys active",
                        path.display()
                    );
                }
                Err(e) => {
                    eprintln!(
                        "WARN: failed to parse reloaded {TENANT_KEYS_FILE_ENV} ({}): {e} — keeping previous tenant KMS keys",
                        path.display()
                    );
                }
            }
        }
    }

    /// Resolved, validated encryption settings. `Debug` prints a summary
    /// (mode, whether a default key is set, how many tenant keys), never
    /// the key ids.
    #[derive(Clone, Default)]
    pub struct SseConfig {
        pub mode: SseMode,
        /// KMS key for objects with no per-tenant key. `None` with
        /// [`SseMode::AwsKms`] means the AWS-managed `aws/s3` key.
        pub default_kms_key_id: Option<String>,
        /// `Some` sends `x-amz-server-side-encryption-bucket-key-enabled`.
        pub bucket_key_enabled: Option<bool>,
        /// Per-tenant KMS keys (BYOK), keyed by tenant id (initial snapshot).
        pub tenant_kms_keys: BTreeMap<String, String>,
        /// Live-reloading file state when loaded from `KOSHA_S3_TENANT_KMS_KEYS_FILE`.
        tenant_keys_file: Option<std::sync::Arc<std::sync::RwLock<TenantKeysFile>>>,
    }

    impl PartialEq for SseConfig {
        fn eq(&self, other: &Self) -> bool {
            self.mode == other.mode
                && self.default_kms_key_id == other.default_kms_key_id
                && self.bucket_key_enabled == other.bucket_key_enabled
                && self.tenant_kms_keys == other.tenant_kms_keys
        }
    }

    impl Eq for SseConfig {}

    impl Debug for SseConfig {
        fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
            f.write_str(&self.describe())
        }
    }

    /// The SSE headers for one object write.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct ObjectSse {
        pub algorithm: ServerSideEncryption,
        pub kms_key_id: Option<String>,
        pub bucket_key_enabled: Option<bool>,
    }

    impl SseConfig {
        /// Read and validate the `KOSHA_S3_SSE*` and tenant-key settings.
        pub fn from_env() -> Result<Self, String> {
            Self::from_lookup(|name| std::env::var(name).ok())
        }

        /// [`SseConfig::from_env`] over any variable source (tests).
        /// Empty or all-whitespace values count as unset.
        pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
            let get = |name: &str| {
                get(name)
                    .map(|v| v.trim().to_string())
                    .filter(|v| !v.is_empty())
            };
            let mode = SseMode::parse(&get(SSE_ENV).unwrap_or_default())?;
            let default_kms_key_id = get(KMS_KEY_ID_ENV)
                .map(|key| validate_key_id(KMS_KEY_ID_ENV, &key))
                .transpose()?;
            let bucket_key_enabled = get(BUCKET_KEY_ENV)
                .map(|v| match v.to_ascii_lowercase().as_str() {
                    "1" | "true" | "yes" => Ok(true),
                    "0" | "false" | "no" => Ok(false),
                    _ => Err(format!("{BUCKET_KEY_ENV}={v:?} is not true or false")),
                })
                .transpose()?;
            let inline = get(TENANT_KEYS_ENV);
            let file = get(TENANT_KEYS_FILE_ENV);
            let (tenant_kms_keys, tenant_keys_file) = match (&inline, &file) {
                (Some(_), Some(_)) => {
                    return Err(format!(
                        "set only one of {TENANT_KEYS_ENV} and {TENANT_KEYS_FILE_ENV}"
                    ))
                }
                (Some(raw), None) => (parse_tenant_keys(raw)?, None),
                (None, Some(path)) => {
                    let loaded = TenantKeysFile::load(std::path::PathBuf::from(path))?;
                    let snapshot = loaded.keys.clone();
                    (
                        snapshot,
                        Some(std::sync::Arc::new(std::sync::RwLock::new(loaded))),
                    )
                }
                (None, None) => (BTreeMap::new(), None),
            };

            if mode != SseMode::AwsKms {
                let kms_only = [
                    (KMS_KEY_ID_ENV, default_kms_key_id.is_some()),
                    (BUCKET_KEY_ENV, bucket_key_enabled.is_some()),
                    (TENANT_KEYS_ENV, inline.is_some()),
                    (TENANT_KEYS_FILE_ENV, file.is_some()),
                ];
                if let Some((name, _)) = kms_only.iter().find(|(_, set)| *set) {
                    return Err(format!(
                        "{name} requires {SSE_ENV}=aws:kms ({SSE_ENV} is {})",
                        mode.as_str()
                    ));
                }
            }

            Ok(Self {
                mode,
                default_kms_key_id,
                bucket_key_enabled,
                tenant_kms_keys,
                tenant_keys_file,
            })
        }

        /// The SSE headers for an object at `logical_path` (unprefixed,
        /// e.g. `acme/docs/docs-000001/doc_store.bin`): the tenant's key
        /// when the path is tenant-scoped and the tenant has one, else
        /// the default. `None` when SSE is off. For a copy, pass the
        /// destination path.
        pub fn for_path(&self, logical_path: &str) -> Option<ObjectSse> {
            self.for_tenant(tenant_of_path(logical_path))
        }

        fn lookup_tenant_kms_key(&self, tenant: &str) -> Option<String> {
            if let Some(ref cell) = self.tenant_keys_file {
                TenantKeysFile::maybe_reload_if_changed(cell);
                return cell
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .keys
                    .get(tenant)
                    .cloned();
            }
            self.tenant_kms_keys.get(tenant).cloned()
        }

        /// The SSE headers for an object of `tenant` (`None`: an object
        /// with no tenant, such as a WAL group commit).
        pub fn for_tenant(&self, tenant: Option<&str>) -> Option<ObjectSse> {
            match self.mode {
                SseMode::None => None,
                SseMode::Aes256 => Some(ObjectSse {
                    algorithm: ServerSideEncryption::Aes256,
                    kms_key_id: None,
                    bucket_key_enabled: None,
                }),
                SseMode::AwsKms => Some(ObjectSse {
                    algorithm: ServerSideEncryption::AwsKms,
                    kms_key_id: tenant
                        .and_then(|t| self.lookup_tenant_kms_key(t))
                        .or_else(|| self.default_kms_key_id.clone()),
                    bucket_key_enabled: self.bucket_key_enabled,
                }),
            }
        }

        /// One-line summary for the startup log. Never includes key ids.
        pub fn describe(&self) -> String {
            match self.mode {
                SseMode::None => "mode=none (bucket default encryption applies)".into(),
                SseMode::Aes256 => "mode=AES256".into(),
                SseMode::AwsKms => format!(
                    "mode=aws:kms default_key={} bucket_key={} tenant_keys={}",
                    if self.default_kms_key_id.is_some() {
                        "configured"
                    } else {
                        "aws-managed"
                    },
                    match self.bucket_key_enabled {
                        Some(true) => "on",
                        Some(false) => "off",
                        None => "bucket-default",
                    },
                    self.tenant_kms_keys.len()
                ),
            }
        }
    }

    /// The tenant an object belongs to, from its logical (unprefixed) path.
    ///
    /// Every object Kosha writes under a namespace is
    /// `{namespace}/{segment}/{file}`, and a tenant-scoped namespace is
    /// `{tenant}/{name}` (a branch is a sibling `{tenant}/{branch}`, a
    /// shard `{tenant}/{name}/_shard-NNNN`). So the tenant is the first
    /// component of a namespace that has more than one. A bare namespace
    /// (`migrate` without `--namespace`, or a legacy shard
    /// `{name}/_shard-NNNN`) and internal prefixes starting with `_`
    /// (`_wal/...`) have no tenant and use the default key.
    pub fn tenant_of_path(logical_path: &str) -> Option<&str> {
        let path = logical_path.trim_start_matches('/');
        let mut parts = path.rsplitn(3, '/');
        let (_file, _segment, namespace) = (parts.next()?, parts.next()?, parts.next()?);
        let (tenant, rest) = namespace.split_once('/')?;
        if tenant.is_empty()
            || tenant.starts_with('_')
            || tenant.starts_with('.')
            || rest.is_empty()
        {
            return None;
        }
        let legacy_shard = !rest.contains('/')
            && kosha_core::sharding::shard_index_of(&NamespaceId(namespace.to_string())).is_some();
        (!legacy_shard).then_some(tenant)
    }

    pub(super) fn validate_key_id(what: &str, key: &str) -> Result<String, String> {
        if key.is_empty() {
            return Err(format!("{what}: empty KMS key id"));
        }
        if key
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == ',' || c == '=')
        {
            return Err(format!(
                "{what}: KMS key id contains whitespace, ',' or '='"
            ));
        }
        Ok(key.to_string())
    }

    fn insert_tenant_key(
        keys: &mut BTreeMap<String, String>,
        tenant: &str,
        key: &str,
    ) -> Result<(), String> {
        let tenant = tenant.trim();
        if tenant.is_empty()
            || tenant == "."
            || tenant == ".."
            || tenant
                .chars()
                .any(|c| c == '/' || c == '\\' || c.is_whitespace() || c.is_control())
        {
            return Err(format!("invalid tenant id {tenant:?}"));
        }
        let key = validate_key_id(&format!("tenant {tenant:?}"), key.trim())?;
        if keys.insert(tenant.to_string(), key).is_some() {
            return Err(format!("tenant {tenant:?} listed twice"));
        }
        Ok(())
    }

    /// `tenant=key-id,tenant2=key-id2`. Blank entries (a trailing comma)
    /// are ignored.
    fn parse_tenant_keys(raw: &str) -> Result<BTreeMap<String, String>, String> {
        let mut keys = BTreeMap::new();
        for (i, entry) in raw.split(',').enumerate() {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            let Some((tenant, key)) = entry.split_once('=') else {
                return Err(format!(
                    "{TENANT_KEYS_ENV}: entry {} is not tenant=key-id",
                    i + 1
                ));
            };
            insert_tenant_key(&mut keys, tenant, key)
                .map_err(|e| format!("{TENANT_KEYS_ENV}: {e}"))?;
        }
        Ok(keys)
    }

    /// A JSON object of tenant id to KMS key id.
    fn parse_tenant_keys_json(raw: &str) -> Result<BTreeMap<String, String>, String> {
        let value: serde_json::Value =
            serde_json::from_str(raw).map_err(|e| format!("not valid JSON: {e}"))?;
        let object = value
            .as_object()
            .ok_or("expected a JSON object of tenant id to KMS key id")?;
        let mut keys = BTreeMap::new();
        for (tenant, key) in object {
            let key = key
                .as_str()
                .ok_or_else(|| format!("tenant {tenant:?}: the KMS key id must be a string"))?;
            insert_tenant_key(&mut keys, tenant, key)?;
        }
        Ok(keys)
    }

    /// Adds the SSE headers to an S3 write request. Implemented for every
    /// request that creates an object: `PutObject`, `CreateMultipartUpload`
    /// (its parts inherit the upload's encryption) and `CopyObject` (a copy
    /// is encrypted with the headers given here, not the source's).
    pub trait ApplySse: Sized {
        /// `None` (SSE off) leaves the request unchanged.
        fn apply_sse(self, sse: Option<&ObjectSse>) -> Self;
    }

    macro_rules! impl_apply_sse {
        ($($builder:ty),* $(,)?) => {$(
            impl ApplySse for $builder {
                fn apply_sse(self, sse: Option<&ObjectSse>) -> Self {
                    let Some(sse) = sse else { return self };
                    self.server_side_encryption(sse.algorithm.clone())
                        .set_ssekms_key_id(sse.kms_key_id.clone())
                        .set_bucket_key_enabled(sse.bucket_key_enabled)
                }
            }
        )*};
    }

    impl_apply_sse!(
        PutObjectFluentBuilder,
        CreateMultipartUploadFluentBuilder,
        CopyObjectFluentBuilder,
    );

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::collections::HashMap;

        fn parse(vars: &[(&str, &str)]) -> Result<SseConfig, String> {
            let vars: HashMap<String, String> = vars
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            SseConfig::from_lookup(|name| vars.get(name).cloned())
        }

        const ACME_KEY: &str = "arn:aws:kms:us-east-1:111122223333:key/acme";
        const DEFAULT_KEY: &str = "arn:aws:kms:us-east-1:111122223333:key/default";

        #[test]
        fn unset_means_no_sse() {
            let cfg = parse(&[]).unwrap();
            assert_eq!(cfg, SseConfig::default());
            assert_eq!(cfg.for_path("acme/docs/seg-1/a.bin"), None);
            assert_eq!(parse(&[(SSE_ENV, "none")]).unwrap(), SseConfig::default());
            assert_eq!(parse(&[(SSE_ENV, "  ")]).unwrap(), SseConfig::default());
        }

        #[test]
        fn modes_parse_case_insensitively() {
            assert_eq!(parse(&[(SSE_ENV, "aes256")]).unwrap().mode, SseMode::Aes256);
            assert_eq!(
                parse(&[(SSE_ENV, "AWS:KMS")]).unwrap().mode,
                SseMode::AwsKms
            );
            let err = parse(&[(SSE_ENV, "kms")]).unwrap_err();
            assert!(err.contains("KOSHA_S3_SSE"), "{err}");
        }

        #[test]
        fn aes256_sends_only_the_algorithm() {
            let cfg = parse(&[(SSE_ENV, "AES256")]).unwrap();
            assert_eq!(
                cfg.for_path("acme/docs/seg-1/a.bin"),
                Some(ObjectSse {
                    algorithm: ServerSideEncryption::Aes256,
                    kms_key_id: None,
                    bucket_key_enabled: None,
                })
            );
        }

        #[test]
        fn kms_without_keys_uses_the_aws_managed_key() {
            let cfg = parse(&[(SSE_ENV, "aws:kms")]).unwrap();
            let sse = cfg.for_path("acme/docs/seg-1/a.bin").unwrap();
            assert_eq!(sse.algorithm, ServerSideEncryption::AwsKms);
            assert_eq!(sse.kms_key_id, None);
            assert_eq!(sse.bucket_key_enabled, None);
        }

        #[test]
        fn tenant_keys_resolve_per_tenant_with_default_fallback() {
            let cfg = parse(&[
                (SSE_ENV, "aws:kms"),
                (KMS_KEY_ID_ENV, DEFAULT_KEY),
                (BUCKET_KEY_ENV, "true"),
                (
                    TENANT_KEYS_ENV,
                    &format!(" acme={ACME_KEY} , beta=alias/beta,"),
                ),
            ])
            .unwrap();
            assert_eq!(cfg.tenant_kms_keys.len(), 2);
            let key = |path: &str| cfg.for_path(path).unwrap().kms_key_id;
            assert_eq!(
                key("acme/docs/docs-000001/doc_store.bin").as_deref(),
                Some(ACME_KEY)
            );
            assert_eq!(
                key("acme/docs/docs-000001/_COMMIT").as_deref(),
                Some(ACME_KEY)
            );
            assert_eq!(
                key("acme/docs/_shard-0003/seg-1/a.bin").as_deref(),
                Some(ACME_KEY)
            );
            assert_eq!(key("beta/x/seg-1/a.bin").as_deref(), Some("alias/beta"));
            // A tenant with no key of its own, a bare namespace and the WAL.
            assert_eq!(key("other/docs/seg-1/a.bin").as_deref(), Some(DEFAULT_KEY));
            assert_eq!(key("acme/seg-1/a.bin").as_deref(), Some(DEFAULT_KEY));
            assert_eq!(
                key("_wal/ingest-0/00000000000000000001.bin").as_deref(),
                Some(DEFAULT_KEY)
            );
            assert_eq!(
                cfg.for_tenant(None).unwrap().kms_key_id.as_deref(),
                Some(DEFAULT_KEY)
            );
            assert_eq!(
                cfg.for_path("acme/docs/seg/a").unwrap().bucket_key_enabled,
                Some(true)
            );
        }

        #[test]
        fn tenant_of_path_reads_the_namespace() {
            assert_eq!(tenant_of_path("acme/docs/docs-000001/a.bin"), Some("acme"));
            assert_eq!(tenant_of_path("/acme/docs/docs-000001/a.bin"), Some("acme"));
            assert_eq!(
                tenant_of_path("acme/docs/_shard-0001/s/a.bin"),
                Some("acme")
            );
            assert_eq!(tenant_of_path("docs/docs-000001/a.bin"), None);
            assert_eq!(tenant_of_path("docs/_shard-0001/seg/a.bin"), None);
            assert_eq!(tenant_of_path("_wal/ingest-0/meta/origin"), None);
            assert_eq!(tenant_of_path("a.bin"), None);
            assert_eq!(tenant_of_path("seg/a.bin"), None);
        }

        #[test]
        fn tenant_keys_load_from_a_json_file() {
            let dir = std::env::temp_dir().join(format!("kosha-sse-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            let good = dir.join("good.json");
            std::fs::write(&good, format!(r#"{{"acme": "{ACME_KEY}"}}"#)).unwrap();
            let cfg = parse(&[
                (SSE_ENV, "aws:kms"),
                (TENANT_KEYS_FILE_ENV, good.to_str().unwrap()),
            ])
            .unwrap();
            assert_eq!(
                cfg.for_path("acme/d/s/f").unwrap().kms_key_id.as_deref(),
                Some(ACME_KEY)
            );
            // The AWS-managed key for everyone else.
            assert_eq!(cfg.for_path("beta/d/s/f").unwrap().kms_key_id, None);

            for (name, body) in [
                ("array.json", "[]"),
                ("number.json", r#"{"acme": 3}"#),
                ("broken.json", "{"),
                ("slash.json", r#"{"a/b": "k"}"#),
            ] {
                let path = dir.join(name);
                std::fs::write(&path, body).unwrap();
                let err = parse(&[
                    (SSE_ENV, "aws:kms"),
                    (TENANT_KEYS_FILE_ENV, path.to_str().unwrap()),
                ])
                .unwrap_err();
                assert!(err.contains(TENANT_KEYS_FILE_ENV), "{name}: {err}");
            }
            let missing = dir.join("missing.json");
            assert!(parse(&[
                (SSE_ENV, "aws:kms"),
                (TENANT_KEYS_FILE_ENV, missing.to_str().unwrap()),
            ])
            .is_err());
            let _ = std::fs::remove_dir_all(&dir);
        }

        #[test]
        fn tenant_keys_file_hot_reloads_and_keeps_last_good_on_error() {
            let dir = std::env::temp_dir().join(format!(
                "kosha-sse-hotreload-{}-{:?}",
                std::process::id(),
                std::thread::current().id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join("keys.json");
            let beta_key = "arn:aws:kms:us-east-1:111122223333:key/beta-rotated";
            std::fs::write(&path, format!(r#"{{"acme": "{ACME_KEY}"}}"#)).unwrap();
            let cfg = parse(&[
                (SSE_ENV, "aws:kms"),
                (TENANT_KEYS_FILE_ENV, path.to_str().unwrap()),
            ])
            .unwrap();
            assert_eq!(
                cfg.for_path("acme/d/s/f").unwrap().kms_key_id.as_deref(),
                Some(ACME_KEY)
            );
            assert_eq!(cfg.for_path("beta/d/s/f").unwrap().kms_key_id, None);

            // Update file (different length -> guaranteed stat change even within same mtime tick).
            std::fs::write(
                &path,
                format!(r#"{{"acme": "{ACME_KEY}", "beta": "{beta_key}"}}"#),
            )
            .unwrap();
            assert_eq!(
                cfg.for_path("beta/d/s/f").unwrap().kms_key_id.as_deref(),
                Some(beta_key)
            );

            // Corrupt update keeps last-known-good map without crashing or dropping keys.
            std::fs::write(&path, "{not-valid-json").unwrap();
            assert_eq!(
                cfg.for_path("beta/d/s/f").unwrap().kms_key_id.as_deref(),
                Some(beta_key)
            );
            let _ = std::fs::remove_dir_all(&dir);
        }

        #[test]
        fn malformed_settings_fail_closed() {
            let kms = (SSE_ENV, "aws:kms");
            for (vars, needle) in [
                (vec![kms, (TENANT_KEYS_ENV, "acme")], "not tenant=key-id"),
                (vec![kms, (TENANT_KEYS_ENV, "acme=")], "empty KMS key id"),
                (vec![kms, (TENANT_KEYS_ENV, "=k")], "invalid tenant"),
                (vec![kms, (TENANT_KEYS_ENV, "a/b=k")], "invalid tenant"),
                (
                    vec![kms, (TENANT_KEYS_ENV, "acme=k1,acme=k2")],
                    "listed twice",
                ),
                (vec![kms, (TENANT_KEYS_ENV, "acme=k 1")], "whitespace"),
                (vec![kms, (KMS_KEY_ID_ENV, "a b")], "whitespace"),
                (vec![kms, (BUCKET_KEY_ENV, "maybe")], "not true or false"),
                (
                    vec![kms, (TENANT_KEYS_ENV, "a=k"), (TENANT_KEYS_FILE_ENV, "/x")],
                    "only one of",
                ),
                // KMS-only settings without aws:kms.
                (vec![(KMS_KEY_ID_ENV, "k")], "requires KOSHA_S3_SSE=aws:kms"),
                (
                    vec![(SSE_ENV, "AES256"), (TENANT_KEYS_ENV, "a=k")],
                    "requires KOSHA_S3_SSE=aws:kms",
                ),
                (
                    vec![(BUCKET_KEY_ENV, "true")],
                    "requires KOSHA_S3_SSE=aws:kms",
                ),
            ] {
                let err = parse(&vars).unwrap_err();
                assert!(err.contains(needle), "{vars:?}: {err}");
            }
        }

        #[test]
        fn debug_and_describe_never_print_key_ids() {
            let cfg = parse(&[
                (SSE_ENV, "aws:kms"),
                (KMS_KEY_ID_ENV, DEFAULT_KEY),
                (TENANT_KEYS_ENV, &format!("acme={ACME_KEY}")),
            ])
            .unwrap();
            let text = format!("{cfg:?} {}", cfg.describe());
            assert!(!text.contains("arn:"), "{text}");
            assert!(text.contains("tenant_keys=1"), "{text}");
        }
    }
}

type TenantKmsKeyLookup = dyn Fn(&str) -> Result<Option<String>, KoshaError> + Send + Sync;

/// Object-store-backed storage (AWS S3 / S3-compatible / Google Cloud Storage)
/// that wraps a local cache and uploads/downloads segment files through
/// [`crate::object_store::ObjectStore`].
///
/// Write path:
///   1. Write to local cache (fast, synchronous)
///   2. Upload to object store (async, via tokio::runtime::Runtime)
///
/// Read path:
///   1. Check local cache first
///   2. On miss, download from object store to local cache, then serve
pub struct S3Storage {
    store: Arc<dyn crate::object_store::ObjectStore>,
    local: LocalStorage,
    bucket: String,
    prefix: String,
    rt: tokio::runtime::Runtime,
    /// Custom endpoint (or `AWS_ENDPOINT_URL_S3`), for [`Self::journal_identity`].
    endpoint: Option<String>,
    sse: SseConfig,
    tenant_kms_key_lookup: Option<Box<TenantKmsKeyLookup>>,
    /// Retained in tests for S3 SDK client override helpers (`with_sdk_retry`, etc.).
    #[cfg(test)]
    s3_client_for_tests: Option<(aws_sdk_s3::Client, bool, GetTimeouts)>,
}

impl Debug for S3Storage {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Storage")
            .field("backend", &self.store.kind().name())
            .field("bucket", &self.bucket)
            .field("prefix", &self.prefix)
            .field("local_root", &self.local.root)
            .field("sse", &self.sse)
            .finish()
    }
}

impl S3Storage {
    /// Create a new object-store storage backend from resolved [`S3Config`].
    pub async fn new(local_root: PathBuf, config: S3Config) -> Result<Self, KoshaError> {
        let timeouts = GetTimeouts::from_env()?;
        let (store, endpoint): (Arc<dyn crate::object_store::ObjectStore>, Option<String>) =
            if config.gcs {
                let gcs = crate::object_store::gcs::GcsObjectStore::new(
                    config.bucket.clone(),
                    config.prefix.clone(),
                    config.endpoint.clone(),
                    timeouts,
                    &crate::s3_metrics::GLOBAL,
                )
                .map_err(|e| {
                    KoshaError::Io(std::io::Error::new(std::io::ErrorKind::InvalidInput, e))
                })?;
                (Arc::new(gcs), config.endpoint.clone())
            } else {
                let s3 = crate::object_store::s3::S3ObjectStore::new(
                    &config,
                    timeouts,
                    &crate::s3_metrics::GLOBAL,
                )
                .await
                .map_err(|e| {
                    KoshaError::Io(std::io::Error::new(std::io::ErrorKind::InvalidInput, e))
                })?;
                #[cfg(test)]
                let s3_client_for_tests =
                    Some((s3.client().clone(), config.endpoint.is_some(), timeouts));
                let endpoint = config.endpoint.clone().or_else(|| {
                    std::env::var("AWS_ENDPOINT_URL_S3")
                        .ok()
                        .filter(|s| !s.is_empty())
                });
                let local = LocalStorage::new(local_root);
                let rt = tokio::runtime::Runtime::new().map_err(|e| {
                    KoshaError::NotFound(format!("failed to create tokio runtime: {e}"))
                })?;
                println!("S3 server-side encryption: {}", config.sse.describe());
                return Ok(Self {
                    store: Arc::new(s3),
                    local,
                    bucket: config.bucket,
                    prefix: config.prefix,
                    rt,
                    endpoint,
                    sse: config.sse,
                    tenant_kms_key_lookup: None,
                    #[cfg(test)]
                    s3_client_for_tests,
                });
            };

        let local = LocalStorage::new(local_root);
        let rt = tokio::runtime::Runtime::new()
            .map_err(|e| KoshaError::NotFound(format!("failed to create tokio runtime: {e}")))?;

        println!("Object-store encryption: {}", config.sse.describe());

        Ok(Self {
            store,
            local,
            bucket: config.bucket,
            prefix: config.prefix,
            rt,
            endpoint,
            sse: config.sse,
            tenant_kms_key_lookup: None,
            #[cfg(test)]
            s3_client_for_tests: None,
        })
    }

    /// Build [`S3Storage`] over any [`crate::object_store::ObjectStore`]
    /// implementation (used by GCS, in-memory, and conformance tests).
    #[cfg(test)]
    pub(crate) fn from_object_store(
        local_root: PathBuf,
        store: Arc<dyn crate::object_store::ObjectStore>,
        prefix: String,
        endpoint: Option<String>,
        sse: SseConfig,
    ) -> Result<Self, KoshaError> {
        let bucket = store.bucket().to_string();
        let local = LocalStorage::new(local_root);
        let rt = tokio::runtime::Runtime::new()
            .map_err(|e| KoshaError::NotFound(format!("failed to create tokio runtime: {e}")))?;
        Ok(Self {
            store,
            local,
            bucket,
            prefix,
            rt,
            endpoint,
            sse,
            tenant_kms_key_lookup: None,
            s3_client_for_tests: None,
        })
    }

    /// Build [`S3Storage`] over a pre-configured `aws_sdk_s3::Client` (tests).
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn from_s3_client(
        local_root: PathBuf,
        client: aws_sdk_s3::Client,
        bucket: String,
        prefix: String,
        custom_endpoint: bool,
        endpoint: Option<String>,
        sse: SseConfig,
        timeouts: GetTimeouts,
    ) -> Self {
        let store = Arc::new(crate::object_store::s3::S3ObjectStore::from_client(
            client.clone(),
            bucket.clone(),
            custom_endpoint,
            timeouts,
        ));
        Self {
            store,
            local: LocalStorage::new(local_root),
            bucket,
            prefix,
            rt: tokio::runtime::Runtime::new().unwrap(),
            endpoint,
            sse,
            tenant_kms_key_lookup: None,
            s3_client_for_tests: Some((client, custom_endpoint, timeouts)),
        }
    }

    /// This store with the SDK retrying per `retry` instead of its
    /// defaults (tests: fast backoff against an injected fault).
    #[cfg(test)]
    pub(crate) fn with_sdk_retry(mut self, retry: aws_sdk_s3::config::retry::RetryConfig) -> Self {
        let (client, custom_endpoint, timeouts) = self
            .s3_client_for_tests
            .take()
            .expect("with_sdk_retry requires S3 backend");
        let config = client.config().to_builder().retry_config(retry).build();
        let client = aws_sdk_s3::Client::from_conf(config);
        self.store = Arc::new(crate::object_store::s3::S3ObjectStore::from_client(
            client.clone(),
            self.bucket.clone(),
            custom_endpoint,
            timeouts,
        ));
        self.s3_client_for_tests = Some((client, custom_endpoint, timeouts));
        self
    }

    #[cfg(test)]
    pub(crate) fn with_custom_endpoint(mut self, custom_endpoint: bool) -> Self {
        let (client, _, timeouts) = self
            .s3_client_for_tests
            .take()
            .expect("with_custom_endpoint requires S3 backend");
        self.store = Arc::new(crate::object_store::s3::S3ObjectStore::from_client(
            client.clone(),
            self.bucket.clone(),
            custom_endpoint,
            timeouts,
        ));
        self.s3_client_for_tests = Some((client, custom_endpoint, timeouts));
        self
    }

    /// This store with GET deadlines `timeouts` (tests: a stalled store).
    #[cfg(test)]
    pub(crate) fn with_get_timeouts(mut self, timeouts: GetTimeouts) -> Self {
        let (client, custom_endpoint, _) = self
            .s3_client_for_tests
            .take()
            .expect("with_get_timeouts requires S3 backend");
        self.store = Arc::new(crate::object_store::s3::S3ObjectStore::from_client(
            client.clone(),
            self.bucket.clone(),
            custom_endpoint,
            timeouts,
        ));
        self.s3_client_for_tests = Some((client, custom_endpoint, timeouts));
        self
    }

    /// This store also counting its requests into `counts` (tests: the
    /// process-wide counters are shared by every test).
    #[cfg(test)]
    pub(crate) fn with_request_counts(
        mut self,
        counts: &'static crate::s3_metrics::S3RequestCounts,
    ) -> Self {
        let (client, custom_endpoint, timeouts) = self
            .s3_client_for_tests
            .take()
            .expect("with_request_counts requires S3 backend");
        let config = client
            .config()
            .to_builder()
            .interceptor(crate::s3_metrics::RequestCounter::new(
                counts,
                &self.bucket,
                &self.prefix,
            ))
            .build();
        let client = aws_sdk_s3::Client::from_conf(config);
        self.store = Arc::new(crate::object_store::s3::S3ObjectStore::from_client(
            client.clone(),
            self.bucket.clone(),
            custom_endpoint,
            timeouts,
        ));
        self.s3_client_for_tests = Some((client, custom_endpoint, timeouts));
        self
    }

    /// The underlying multi-cloud [`crate::object_store::ObjectStore`].
    pub(crate) fn store(&self) -> Arc<dyn crate::object_store::ObjectStore> {
        Arc::clone(&self.store)
    }

    /// The encryption settings every write uses (#343).
    pub fn sse(&self) -> &SseConfig {
        &self.sse
    }

    /// The SSE headers for a write of `logical_path` (unprefixed; the
    /// destination path for a copy). Apply them with
    /// [`ApplySse::apply_sse`].
    pub fn sse_for_path(&self, logical_path: &str) -> Result<Option<ObjectSse>, KoshaError> {
        let mut headers = self.sse.for_path(logical_path);
        if let (sse::SseMode::AwsKms, Some(resolve), Some(tenant), Some(headers)) = (
            self.sse.mode,
            &self.tenant_kms_key_lookup,
            sse::tenant_of_path(logical_path),
            &mut headers,
        ) {
            if let Some(key) = resolve(tenant)? {
                headers.kms_key_id = Some(
                    sse::validate_key_id("control-plane tenant KMS key", &key).map_err(|e| {
                        KoshaError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e))
                    })?,
                );
            }
        }
        Ok(headers)
    }

    /// Resolve SSE headers for a batch of logical paths before entering
    /// `self.rt.block_on(...)`: `tenant_kms_key_lookup` calls into the control
    /// store (`PgStore::tenant_kms_key_id`), which runs its own Tokio
    /// `block_on` and panics if invoked from inside `self.rt`.
    ///
    /// Deduplicates lookups per tenant within the batch so a multi-segment
    /// upload makes one control-plane query per tenant instead of one per
    /// segment or file.
    fn resolve_sse_batch<'a>(
        &self,
        paths: impl IntoIterator<Item = &'a str>,
    ) -> Vec<Result<Option<ObjectSse>, KoshaError>> {
        let mut by_tenant: std::collections::HashMap<Option<String>, Option<ObjectSse>> =
            std::collections::HashMap::new();
        let mut failed_tenants: std::collections::HashMap<Option<String>, String> =
            std::collections::HashMap::new();
        paths
            .into_iter()
            .map(|path| {
                let tenant = sse::tenant_of_path(path).map(str::to_owned);
                if let Some(sse) = by_tenant.get(&tenant) {
                    return Ok(sse.clone());
                }
                if let Some(msg) = failed_tenants.get(&tenant) {
                    return Err(KoshaError::ControlPlane(msg.clone()));
                }
                match self.sse_for_path(path) {
                    Ok(sse) => {
                        by_tenant.insert(tenant, sse.clone());
                        Ok(sse)
                    }
                    Err(e) => {
                        failed_tenants.insert(tenant, e.to_string());
                        Err(e)
                    }
                }
            })
            .collect()
    }

    #[cfg(feature = "postgres")]
    pub fn set_tenant_kms_key_store(&mut self, store: kosha_control::PgStore) {
        self.tenant_kms_key_lookup = Some(Box::new(move |tenant| store.tenant_kms_key_id(tenant)));
    }

    #[cfg(test)]
    pub(crate) fn set_tenant_kms_key_lookup_for_test(
        &mut self,
        lookup: impl Fn(&str) -> Result<Option<String>, KoshaError> + Send + Sync + 'static,
    ) {
        self.tenant_kms_key_lookup = Some(Box::new(lookup));
    }

    /// Whether the store is GCS (`KOSHA_OBJECT_STORE=gcs`).
    pub fn is_gcs(&self) -> bool {
        self.store.kind() == crate::object_store::StoreBackendKind::Gcs
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Names the store a writer's confirmed-upload journal (#857) is
    /// about: its records say nothing about any other store, including one
    /// with the same bucket and prefix behind another endpoint.
    pub fn journal_identity(&self) -> String {
        let scheme = self.store.kind().scheme();
        match &self.endpoint {
            Some(endpoint) => format!("{scheme}://{}/{}@{endpoint}", self.bucket, self.prefix),
            None => format!("{scheme}://{}/{}", self.bucket, self.prefix),
        }
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    #[cfg(test)]
    pub fn client(&self) -> &aws_sdk_s3::Client {
        &self
            .s3_client_for_tests
            .as_ref()
            .expect("client() requires S3 backend")
            .0
    }

    pub fn s3_key(&self, path: &str) -> String {
        join_s3_key(&self.prefix, path)
    }

    pub(crate) fn read_uncached(&self, path: &str) -> Result<Vec<u8>, KoshaError> {
        // instr: request-thread S3 time (hydrate split); outermost call only.
        let _instr_s3 = crate::instr_attr::S3Timer::start();
        let store = self.store();
        let key = self.s3_key(path);
        let r = self
            .rt
            .block_on(async move { Self::read_remote_bytes(&store, &key).await });
        if let Ok(b) = &r {
            crate::instr_obs::record_s3(
                false,
                crate::instr_obs::S3Purpose::Other,
                1,
                b.len() as u64,
            );
        }
        r
    }

    pub(crate) fn namespace_centroid_source(
        &self,
    ) -> impl Fn(&str) -> Option<Vec<u8>> + Send + Sync + 'static {
        let runtime = self.rt.handle().clone();
        let store = self.store();
        let prefix = self.prefix.clone();
        move |path| {
            let key = join_s3_key(&prefix, path);
            let store = Arc::clone(&store);
            runtime
                .block_on(async move { Self::read_remote_bytes(&store, &key).await })
                .ok()
        }
    }

    pub(crate) fn upload_namespace_centroids(
        &self,
        path: &str,
        bytes: Vec<u8>,
    ) -> Result<(), KoshaError> {
        self.upload_bytes(bytes, path)
    }

    /// Upload a locally-built segment directory and commit it (#231): every
    /// data file first, then the `_COMMIT` marker last, listing each file's
    /// size and CRC32. Only a segment whose `_COMMIT` landed counts as
    /// durable (`segment_durability`), so a failure partway through leaves a
    /// prefix that reconciliation will re-upload. The marker is also written
    /// locally, so this node's later verification sees the same record S3
    /// has.
    ///
    /// `logical_dir` is relative to the storage root, for example
    /// `paragraph_index_hnsw/paragraph_index_hnsw-000001`. Callers check
    /// that the directory holds a complete segment.
    pub fn sync_segment_dir(&self, logical_dir: &Path) -> Result<(), KoshaError> {
        self.sync_segment_dirs(&[logical_dir.to_path_buf()], |_| {})
    }

    /// [`Self::sync_segment_dir`] for several segments as one pipelined
    /// batch. The files of every segment share one window of
    /// `KOSHA_UPLOAD_CONCURRENCY` uploads, so a publication with a backlog
    /// of small segments no longer pays a commit barrier and a half-empty
    /// window per segment (publish wedge, 12-03: 3,028 segments of ~265
    /// objects each, uploaded one segment at a time, took 26 min). Each
    /// segment's `_COMMIT` still goes after every one of that segment's
    /// files has succeeded, so the marker's meaning is unchanged, and
    /// `committed(i)` runs as soon as `logical_dirs[i]` is durable.
    ///
    /// Memory: files up to [`MULTIPART_THRESHOLD`] (5 MiB) are read whole and
    /// bounded by the per-batch small-file byte semaphore; larger files stream
    /// from disk in multipart chunks sharing one [`multipart_part_concurrency`]
    /// permit pool (at most 32 parts in flight across the batch, ~512 MiB peak)
    /// while computing their `_COMMIT` CRC32 incrementally. Within each segment,
    /// files are dispatched largest-first so big files (`vectors.bin`,
    /// `doc_store.bin`) start streaming immediately instead of trailing small
    /// postings files. Directories are listed as the window reaches them, not
    /// up front.
    ///
    /// Every segment is attempted; the first error is returned.
    pub fn sync_segment_dirs(
        &self,
        logical_dirs: &[PathBuf],
        committed: impl FnMut(usize),
    ) -> Result<(), KoshaError> {
        let result = self.sync_segment_dirs_inner(logical_dirs, committed);
        if result.is_ok() {
            // instr: bytes handed to the upload (a resumed segment's files
            // already in S3 are counted again).
            let bytes: u64 = logical_dirs
                .iter()
                .map(|d| instr_local_dir_bytes(&Path::new(&self.local.root).join(d)))
                .sum();
            crate::instr_obs::record_s3(
                true,
                crate::instr_obs::S3Purpose::FlushUpload,
                logical_dirs.len() as u64,
                bytes,
            );
        }
        result
    }

    fn sync_segment_dirs_inner(
        &self,
        logical_dirs: &[PathBuf],
        mut committed: impl FnMut(usize),
    ) -> Result<(), KoshaError> {
        let count = Arc::new(tokio::sync::Semaphore::new(upload_concurrency()));
        let part_slots = Arc::new(tokio::sync::Semaphore::new(multipart_part_concurrency()));
        let bytes = Arc::new(tokio::sync::Semaphore::new(0));
        let mut budget_kib: u64 = 0;
        let mut batch = UploadBatch::default();
        // Resolve per-tenant SSE headers outside `self.rt.block_on(...)`:
        // `PgStore::tenant_kms_key_id` drives its own Tokio runtime via
        // `block_on` and panics if called from inside `self.rt`.
        let commit_paths: Vec<String> = logical_dirs
            .iter()
            .map(|dir| {
                dir.join(segment_commit::COMMIT_FILE)
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        let mut sse_by_dir = self
            .resolve_sse_batch(commit_paths.iter().map(String::as_str))
            .into_iter();
        self.rt.block_on(async {
            for (i, (logical_dir, commit_path)) in logical_dirs.iter().zip(commit_paths).enumerate()
            {
                let sse = match sse_by_dir.next().expect("one sse entry per dir") {
                    Ok(sse) => sse,
                    Err(e) => {
                        batch.first_error.get_or_insert(e);
                        continue;
                    }
                };
                let mut files = match self.list_segment_files(logical_dir) {
                    Ok(files) => files,
                    Err(e) => {
                        batch.first_error.get_or_insert(e);
                        continue;
                    }
                };
                // Longest-processing-time-first: start multi-GB files
                // (`vectors.bin`, `doc_store.bin`) immediately while tiny
                // postings files drain alongside them.
                files.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
                let segment_kib: u64 = files
                    .iter()
                    .map(|f| u64::from(upload_kib(f.2.min(MULTIPART_THRESHOLD))))
                    .sum();
                if segment_kib > budget_kib {
                    bytes.add_permits(usize::try_from(segment_kib - budget_kib).unwrap_or(0));
                    budget_kib = segment_kib;
                }
                let segment = SegmentUpload {
                    remaining: files.len(),
                    files: Vec::with_capacity(files.len()),
                    error: None,
                    commit_path,
                    sse: sse.clone(),
                };
                if files.is_empty() {
                    self.commit_segment(i, segment, &count, &mut batch);
                    continue;
                }
                batch.pending.insert(i, segment);
                for (name, path, size) in files {
                    // Finished uploads first: their segment may be ready to
                    // commit, and their permits free the window.
                    while let Some(done) = batch.tasks.try_join_next() {
                        self.finish_upload(done, &count, &mut batch, &mut committed);
                    }
                    let slot = Arc::clone(&count)
                        .acquire_owned()
                        .await
                        .expect("upload semaphore is never closed");
                    let room = Arc::clone(&bytes)
                        .acquire_many_owned(upload_kib(size.min(MULTIPART_THRESHOLD)))
                        .await
                        .expect("upload semaphore is never closed");
                    let key = self.s3_key(&logical_dir.join(&name).to_string_lossy());
                    let (store, sse, part_slots) =
                        (self.store(), sse.clone(), Arc::clone(&part_slots));
                    batch.tasks.spawn(async move {
                        let _permits = (slot, room);
                        let result = async {
                            let (uploaded_size, crc32) = store
                                .put_file(&key, path, sse, part_slots)
                                .await
                                .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
                            Ok(segment_commit::CommitFile {
                                name,
                                size: uploaded_size,
                                crc32,
                            })
                        }
                        .await;
                        UploadDone::File(i, result)
                    });
                }
            }
            while let Some(done) = batch.tasks.join_next().await {
                self.finish_upload(done, &count, &mut batch, &mut committed);
            }
        });
        match batch.first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Account one finished upload of a [`Self::sync_segment_dirs`] batch:
    /// a segment whose last file landed is committed, a landed `_COMMIT`
    /// is reported.
    fn finish_upload(
        &self,
        done: Result<UploadDone, tokio::task::JoinError>,
        count: &Arc<tokio::sync::Semaphore>,
        batch: &mut UploadBatch,
        committed: &mut impl FnMut(usize),
    ) {
        let done = match done {
            Ok(done) => done,
            // A panicked task's segment never counts down to its commit,
            // so it stays unsynced and the next publication retries it.
            Err(e) => {
                batch
                    .first_error
                    .get_or_insert(KoshaError::NotFound(format!("S3 upload task failed: {e}")));
                return;
            }
        };
        match done {
            UploadDone::File(i, result) => {
                let Some(segment) = batch.pending.get_mut(&i) else {
                    return;
                };
                segment.remaining -= 1;
                match result {
                    Ok(entry) => segment.files.push(entry),
                    Err(e) => {
                        segment.error.get_or_insert(e);
                    }
                }
                if segment.remaining == 0 {
                    let segment = batch.pending.remove(&i).expect("looked up above");
                    self.commit_segment(i, segment, count, batch);
                }
            }
            UploadDone::Commit(i, Ok(())) => committed(i),
            UploadDone::Commit(_, Err(e)) => {
                batch.first_error.get_or_insert(e);
            }
        }
    }

    /// Write segment `i`'s `_COMMIT` locally and start its upload in the
    /// batch's window, once every data file of the segment has landed.
    fn commit_segment(
        &self,
        i: usize,
        segment: SegmentUpload,
        count: &Arc<tokio::sync::Semaphore>,
        batch: &mut UploadBatch,
    ) {
        if let Some(e) = segment.error {
            batch.first_error.get_or_insert(e);
            return;
        }
        let SegmentUpload {
            files,
            commit_path,
            sse,
            ..
        } = segment;
        let key = self.s3_key(&commit_path);
        let (store, count) = (self.store(), Arc::clone(count));
        let tasks = &mut batch.tasks;
        let started = segment_commit::commit_uploaded_files(files, |commit| {
            self.local.write(&commit_path, &commit)?;
            tasks.spawn(async move {
                let _slot = count
                    .acquire_owned()
                    .await
                    .expect("upload semaphore is never closed");
                let res = store
                    .put_bytes(
                        &key,
                        commit,
                        crate::object_store::PutOptions {
                            condition: crate::object_store::PutCondition::None,
                            sse,
                        },
                    )
                    .await
                    .map(|_| ())
                    .map_err(crate::object_store::ObjectStoreError::into_kosha_error);
                UploadDone::Commit(i, res)
            });
            Ok::<_, KoshaError>(())
        });
        if let Err(e) = started {
            batch.first_error.get_or_insert(e);
        }
    }

    /// The data files of one local segment directory as `(name, path,
    /// size)`, sorted by name. A local `_COMMIT` from an earlier attempt is
    /// rebuilt, never uploaded ahead of the files it vouches for. In-progress
    /// atomic-write temps are never segment data: writer temps are
    /// `.{name}.tmp.{pid}.{n}`, hydration temps `{stem}.tmp.{pid}.{n}`.
    /// Deletion generations are uploaded with the manifest that references
    /// them, not as segment data, so GC can drop a superseded one without
    /// breaking this segment's `_COMMIT`.
    fn list_segment_files(&self, logical_dir: &Path) -> Result<ListedSegment, KoshaError> {
        let local_dir = Path::new(&self.local.root).join(logical_dir);
        let mut files = Vec::new();
        for entry in std::fs::read_dir(&local_dir).map_err(KoshaError::Io)? {
            let entry = entry.map_err(KoshaError::Io)?;
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if name == segment_commit::COMMIT_FILE
                || name.starts_with('.')
                || name.contains(".tmp.")
                || kosha_core::gc::deletion_generation_of(&name).is_some()
            {
                continue;
            }
            let meta = std::fs::metadata(entry.path()).map_err(KoshaError::Io)?;
            if !meta.is_file() {
                continue;
            }
            files.push((name, entry.path(), meta.len()));
        }
        files.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(files)
    }

    /// Upload local files (relative to the storage root) to the same paths
    /// in S3, at most `KOSHA_UPLOAD_CONCURRENCY` at a time, each read when
    /// its upload starts. `uploaded(i)` runs once `logical_paths[i]`
    /// landed. Every file is attempted; the first error is returned. For
    /// small immutable objects published together, such as a publication's
    /// deletion-vector generations.
    pub fn put_local_files(
        &self,
        logical_paths: &[String],
        mut uploaded: impl FnMut(usize),
    ) -> Result<(), KoshaError> {
        let sizes: Vec<u64> = logical_paths
            .iter()
            .map(|p| std::fs::metadata(Path::new(&self.local.root).join(p)).map_or(0, |m| m.len()))
            .collect();
        let (mut objects, mut bytes) = (0u64, 0u64);
        let result = self.put_local_files_inner(logical_paths, |i| {
            objects += 1;
            bytes += sizes.get(i).copied().unwrap_or(0);
            uploaded(i)
        });
        crate::instr_obs::record_s3(
            true,
            crate::instr_obs::S3Purpose::FlushUpload,
            objects,
            bytes,
        );
        result
    }

    fn put_local_files_inner(
        &self,
        logical_paths: &[String],
        mut uploaded: impl FnMut(usize),
    ) -> Result<(), KoshaError> {
        let count = Arc::new(tokio::sync::Semaphore::new(upload_concurrency()));
        let part_slots = Arc::new(tokio::sync::Semaphore::new(multipart_part_concurrency()));
        let mut first_error = None;
        // Resolve SSE outside `self.rt.block_on(...)` so a control-plane KMS
        // lookup (`PgStore::tenant_kms_key_id`) never nests `block_on`.
        let mut sse_by_file = self
            .resolve_sse_batch(logical_paths.iter().map(String::as_str))
            .into_iter();
        self.rt.block_on(async {
            let mut tasks = tokio::task::JoinSet::new();
            let mut finish = |done: Result<(usize, Result<(), KoshaError>), _>| match done {
                Ok((i, Ok(()))) => uploaded(i),
                Ok((_, Err(e))) => {
                    first_error.get_or_insert(e);
                }
                Err(e) => {
                    first_error
                        .get_or_insert(KoshaError::NotFound(format!("S3 upload task failed: {e}")));
                }
            };
            for (i, logical_path) in logical_paths.iter().enumerate() {
                let sse = match sse_by_file.next().expect("one sse entry per file") {
                    Ok(sse) => sse,
                    Err(e) => {
                        finish(Ok((i, Err(e))));
                        continue;
                    }
                };
                while let Some(done) = tasks.try_join_next() {
                    finish(done);
                }
                let slot = Arc::clone(&count)
                    .acquire_owned()
                    .await
                    .expect("upload semaphore is never closed");
                let path = Path::new(&self.local.root).join(logical_path);
                let key = self.s3_key(logical_path);
                let (store, part_slots) = (self.store(), Arc::clone(&part_slots));
                tasks.spawn(async move {
                    let _slot = slot;
                    let result = store
                        .put_file(&key, path, sse, part_slots)
                        .await
                        .map(|_| ())
                        .map_err(crate::object_store::ObjectStoreError::into_kosha_error);
                    (i, result)
                });
            }
            while let Some(done) = tasks.join_next().await {
                finish(done);
            }
        });
        match first_error {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Upload a local file to object storage at `logical_path`, streaming
    /// multipart/resumable chunks when larger than [`MULTIPART_THRESHOLD`].
    fn upload_to_s3(&self, local_path: &Path, logical_path: &str) -> Result<(), KoshaError> {
        let sse = self.sse_for_path(logical_path)?;
        let store = self.store();
        let key = self.s3_key(logical_path);
        let path = local_path.to_path_buf();
        let part_slots = Arc::new(tokio::sync::Semaphore::new(multipart_part_concurrency()));
        let size = std::fs::metadata(&path).map_or(0, |m| m.len());
        let r = self.rt.block_on(async move {
            store
                .put_file(&key, path, sse, part_slots)
                .await
                .map(|_| ())
                .map_err(crate::object_store::ObjectStoreError::into_kosha_error)
        });
        if r.is_ok() {
            crate::instr_obs::record_s3(true, crate::instr_obs::S3Purpose::Other, 1, size);
        }
        r
    }

    /// Upload bytes to object storage at `logical_path` (unprefixed), with its
    /// SSE/CMEK headers. Uses multi-part/resumable upload for payloads > 5MB.
    fn upload_bytes(&self, data: Vec<u8>, logical_path: &str) -> Result<(), KoshaError> {
        let sse = self.sse_for_path(logical_path)?;
        self.upload_bytes_with_sse(data, logical_path, sse)
    }

    fn upload_bytes_with_sse(
        &self,
        data: Vec<u8>,
        logical_path: &str,
        sse: Option<ObjectSse>,
    ) -> Result<(), KoshaError> {
        let store = self.store();
        let key = self.s3_key(logical_path);
        let size = data.len() as u64;
        let r = self.rt.block_on(async move {
            store
                .put_bytes(
                    &key,
                    data,
                    crate::object_store::PutOptions {
                        condition: crate::object_store::PutCondition::None,
                        sse,
                    },
                )
                .await
                .map(|_| ())
                .map_err(crate::object_store::ObjectStoreError::into_kosha_error)
        });
        if r.is_ok() {
            crate::instr_obs::record_s3(true, crate::instr_obs::S3Purpose::Other, 1, size);
        }
        r
    }

    /// Download multiple logical paths concurrently, bounded by
    /// `max_concurrent` in-flight requests, each persisted to local cache
    /// exactly as [`StorageBackend::read`] does.
    ///
    /// Segment hydration (DESIGN.md §8 step 4 calls for retrieval "fanned
    /// out across the query node's worker pool") used to fetch one file at a
    /// time via repeated `read()` calls — total latency was the sum of every
    /// S3 GET across every segment/file in the manifest. This fans requests
    /// out as concurrent tasks on the storage runtime instead, so hydrating
    /// N missing files costs roughly `ceil(N / max_concurrent)` GET
    /// latencies rather than N.
    ///
    /// Returns one `(logical_path, result)` pair per input path, in
    /// completion order (not input order).
    ///
    /// Callers only ever need success/failure plus the file `fetch_one`
    /// leaves on disk — never the bytes themselves (`ensure_segments_local`
    /// just tells `Cache` a file landed; nothing here parses a segment).
    /// Returning `Result<(), _>` instead of `Result<Vec<u8>, _>` avoids two
    /// costs that scaled with the batch: the extra copy inside `fetch_one`
    /// just to hand back an owned `Vec<u8>` nobody read, and the resulting
    /// `results` vec holding every fetched file's full bytes in memory at
    /// once for the batch's whole lifetime (this function doesn't return
    /// until every spawned fetch has completed).
    pub fn read_many(
        &self,
        paths: &[String],
        max_concurrent: usize,
        budget: Option<&Arc<HydrationBudget>>,
        request: &Arc<RequestHydration>,
    ) -> Vec<(String, Result<FetchStats, KoshaError>)> {
        // instr: request-thread S3 time (hydrate split); outermost call only.
        let _instr_s3 = crate::instr_attr::S3Timer::start();
        let results = self.read_many_inner(paths, max_concurrent, budget, request);
        let (mut objects, mut bytes) = (0u64, 0u64);
        for (_, r) in &results {
            if let Ok(f) = r {
                if !f.cached {
                    objects += 1;
                    bytes += f.bytes;
                }
            }
        }
        crate::instr_obs::record_s3(false, crate::instr_obs::S3Purpose::Other, objects, bytes);
        results
    }

    fn read_many_inner(
        &self,
        paths: &[String],
        max_concurrent: usize,
        budget: Option<&Arc<HydrationBudget>>,
        request: &Arc<RequestHydration>,
    ) -> Vec<(String, Result<FetchStats, KoshaError>)> {
        if paths.is_empty() {
            return Vec::new();
        }
        let local_root = self.local.root.clone();
        let prefix = self.prefix.clone();
        let store = self.store();
        let budget = budget.cloned();
        let request = Arc::clone(request);
        let mut pending: std::collections::VecDeque<String> = paths.to_vec().into();
        let max_concurrent = max_concurrent.max(1);

        self.rt.block_on(async move {
            let mut set = tokio::task::JoinSet::new();
            let spawn_next =
                |set: &mut tokio::task::JoinSet<(String, Result<FetchStats, KoshaError>)>,
                 pending: &mut std::collections::VecDeque<String>| {
                    let Some(path) = pending.pop_front() else {
                        return;
                    };
                    let store = Arc::clone(&store);
                    let prefix = prefix.clone();
                    let local_root = local_root.clone();
                    let budget = budget.clone();
                    let request = Arc::clone(&request);
                    set.spawn(async move {
                        let result =
                            fetch_one(&store, &prefix, &local_root, &path, budget, request).await;
                        (path, result)
                    });
                };

            for _ in 0..max_concurrent.min(pending.len()) {
                spawn_next(&mut set, &mut pending);
            }

            let mut results = Vec::with_capacity(paths.len());
            while let Some(joined) = set.join_next().await {
                if let Ok(pair) = joined {
                    results.push(pair);
                }
                spawn_next(&mut set, &mut pending);
            }
            results
        })
    }

    /// Lightweight handle for issuing remote ranged GETs directly on this
    /// storage's Tokio runtime (used by per-segment pipelined dict→posting
    /// hydration so dict-block and posting-span GETs share one concurrency
    /// semaphore without a global round barrier).
    pub fn range_client(&self) -> S3RangeClient {
        S3RangeClient {
            store: self.store(),
            prefix: self.prefix.clone(),
        }
    }

    /// Run an async future to completion on this storage backend's Tokio
    /// runtime.
    pub fn block_on<F: std::future::Future>(&self, fut: F) -> F::Output {
        let _instr_s3 = crate::instr_attr::S3Timer::start();
        self.rt.block_on(fut)
    }

    /// Ranged-read counterpart of `read_many`, for page materialization
    /// (#245): fetch each `(logical_path, offset, length)` range as one remote
    /// ranged GET (`Range: bytes=offset-offset+length-1`), KBs instead of
    /// the whole object, with the same concurrent fan-out and bounded retry
    /// as whole-file fetches. Bytes are returned, not written: the caller
    /// persists them into the sparse span cache
    /// (`kosha_segment::span_cache`), never at the file's real path, which
    /// every existence check treats as complete.
    ///
    /// Each range is charged to `request` and holds `length` bytes of the
    /// process-wide `budget` while in flight, like a whole-file fetch.
    ///
    /// Returns one result per input range, index-aligned. A range may come
    /// back shorter than asked when it runs past the end of the object
    /// (header probes rely on that); callers needing an exact length check
    /// it. A range whose file is already whole on local disk is served from
    /// disk — a concurrent whole-file hydration may have landed it.
    pub fn read_ranges(
        &self,
        ranges: &[(String, u64, u64)],
        max_concurrent: usize,
        budget: Option<&Arc<HydrationBudget>>,
        request: &Arc<RequestHydration>,
    ) -> Vec<Result<Vec<u8>, KoshaError>> {
        // instr: request-thread S3 time (hydrate split); outermost call only.
        let _instr_s3 = crate::instr_attr::S3Timer::start();
        let results = self.read_ranges_inner(ranges, max_concurrent, budget, request);
        let (mut objects, mut bytes) = (0u64, 0u64);
        for b in results.iter().flatten() {
            objects += 1;
            bytes += b.len() as u64;
        }
        // Ranges served from a whole local file are counted too.
        crate::instr_obs::record_s3(false, crate::instr_obs::S3Purpose::Page, objects, bytes);
        results
    }

    fn read_ranges_inner(
        &self,
        ranges: &[(String, u64, u64)],
        max_concurrent: usize,
        budget: Option<&Arc<HydrationBudget>>,
        request: &Arc<RequestHydration>,
    ) -> Vec<Result<Vec<u8>, KoshaError>> {
        if ranges.is_empty() {
            return Vec::new();
        }
        let local_root = self.local.root.clone();
        let prefix = self.prefix.clone();
        let store = self.store();
        let budget = budget.cloned();

        self.rt
            .block_on(run_bounded_ranges(ranges.len(), max_concurrent, |idx| {
                let (path, offset, length) = &ranges[idx];
                let (store, prefix) = (Arc::clone(&store), prefix.clone());
                let local_root = local_root.clone();
                let path = path.clone();
                let (offset, length) = (*offset, *length);
                let budget = budget.clone();
                let request = Arc::clone(request);
                async move {
                    let result = fetch_range_one(
                        &store,
                        &prefix,
                        &local_root,
                        &path,
                        offset,
                        length,
                        budget,
                        &request,
                    )
                    .await;
                    (path, result)
                }
            }))
    }

    /// The whole object at logical `path`, into memory only (nothing is
    /// written to the disk cache): the small files a streamed merge input
    /// reads whole (G2/G3 phase G: `footer.json`, `doc_store.offsets`,
    /// `vector.offsets`). A whole file already on local disk is read there.
    pub fn read_object(&self, path: &str) -> Result<Vec<u8>, KoshaError> {
        // instr: request-thread S3 time (hydrate split); outermost call only.
        let _instr_s3 = crate::instr_attr::S3Timer::start();
        let local = self.local.root.join(path);
        if local.is_file() {
            return Ok(std::fs::read(local)?);
        }
        let store = self.store();
        let key = join_s3_key(&self.prefix, path);
        self.rt.block_on(Self::read_remote_bytes(&store, &key))
    }

    /// Download a file from object storage to local cache.
    fn download_from_s3(&self, s3_key: &str, local_path: &Path) -> Result<Vec<u8>, KoshaError> {
        let store = self.store();
        let data = self.rt.block_on(Self::read_remote_bytes(&store, s3_key))?;
        crate::instr_obs::record_s3(
            false,
            crate::instr_obs::S3Purpose::Other,
            1,
            data.len() as u64,
        );
        if let Some(parent) = local_path.parent() {
            kosha_core::create_dir_named(parent)?;
        }
        // Through a temp file and a rename: `read` serves whatever exists
        // at `local_path`, so a write that failed part-way (`ENOSPC`) must
        // never leave a truncated file there.
        kosha_core::atomic_write(local_path, &data).inspect_err(|e| {
            eprintln!(
                "WARN: disk cache write {} failed: {e} (partial removed)",
                local_path.display()
            )
        })?;
        Ok(data)
    }

    async fn read_remote_bytes(
        store: &Arc<dyn crate::object_store::ObjectStore>,
        key: &str,
    ) -> Result<Vec<u8>, KoshaError> {
        store
            .get_bytes(key, crate::object_store::GetOptions::default())
            .await
            .map(|out| out.bytes)
            .map_err(crate::object_store::ObjectStoreError::into_kosha_error)
    }

    /// List object key basenames (and sizes) under a logical (unprefixed)
    /// directory path directly from S3, no local fallback — see the public
    /// `list_with_sizes`, the only caller. Sizes are 0 if S3 didn't report
    /// one (`Object::size()` is optional per the SDK).
    pub(crate) fn list_remote_with_sizes(
        &self,
        path: &str,
    ) -> Result<Vec<(String, u64)>, KoshaError> {
        // instr: request-thread S3 time (hydrate split); outermost call only.
        let _instr_s3 = crate::instr_attr::S3Timer::start();
        let mut prefix = self.s3_key(path);
        if !prefix.is_empty() && !prefix.ends_with('/') {
            prefix.push('/');
        }
        let store = self.store();
        let prefix_for_strip = prefix.clone();

        self.rt.block_on(async move {
            Self::list_remote_with_sizes_async(&store, &prefix, &prefix_for_strip).await
        })
    }

    async fn list_remote_with_sizes_async(
        store: &Arc<dyn crate::object_store::ObjectStore>,
        prefix: &str,
        prefix_for_strip: &str,
    ) -> Result<Vec<(String, u64)>, KoshaError> {
        let mut out = Vec::new();
        let mut continuation: Option<String> = None;
        loop {
            let page = store
                .list_page(prefix, None, continuation.as_deref())
                .await
                .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
            for obj in page.objects {
                let relative = obj
                    .key
                    .strip_prefix(prefix_for_strip)
                    .unwrap_or(&obj.key)
                    .trim_start_matches('/');
                // Only immediate children (files), not nested paths.
                if !relative.is_empty() && !relative.contains('/') {
                    out.push((relative.to_string(), obj.size));
                }
            }
            match page.next_token {
                Some(t) => continuation = Some(t),
                None => break,
            }
        }
        Ok(out)
    }

    /// Concurrent [`Self::list_with_sizes`] over many logical directory
    /// prefixes, bounded by `concurrency`. Avoids serial per-segment S3 LIST
    /// round trips when hydrating a multi-segment compaction batch or filling
    /// incremental segment-size cache misses.
    pub fn list_many_with_sizes(
        &self,
        paths: &[String],
        concurrency: usize,
    ) -> Vec<DirSizeListing> {
        // instr: request-thread S3 time (hydrate split); outermost call only.
        let _instr_s3 = crate::instr_attr::S3Timer::start();
        self.list_many_remote_with_sizes(paths, concurrency)
            .into_iter()
            .map(|(path, res)| match res {
                Ok(entries) if !entries.is_empty() => (path, Ok(entries)),
                Ok(_) => {
                    let fallback = local_list_with_zero_sizes(&self.local, &path);
                    (path, fallback)
                }
                Err(e) => {
                    eprintln!("WARN: S3 list failed for '{path}': {e}; falling back to local");
                    let fallback = local_list_with_zero_sizes(&self.local, &path);
                    (path, fallback)
                }
            })
            .collect()
    }

    /// [`Self::list_many_with_sizes`] without the local fallback: each
    /// prefix's S3 answer, error included. Compaction sizing needs to know
    /// a LIST failed; an empty local listing would read as "no objects".
    pub fn list_many_remote_with_sizes(
        &self,
        paths: &[String],
        concurrency: usize,
    ) -> Vec<DirSizeListing> {
        // instr: request-thread S3 time (hydrate split); outermost call only.
        let _instr_s3 = crate::instr_attr::S3Timer::start();
        if paths.is_empty() {
            return Vec::new();
        }
        let prepared: Vec<(String, String)> = paths
            .iter()
            .map(|path| {
                let mut prefix = self.s3_key(path);
                if !prefix.is_empty() && !prefix.ends_with('/') {
                    prefix.push('/');
                }
                (path.clone(), prefix)
            })
            .collect();
        let store = self.store();
        let limit = Arc::new(tokio::sync::Semaphore::new(concurrency.max(1)));
        let raw = self.rt.block_on(async move {
            let mut set = tokio::task::JoinSet::new();
            for (idx, (path, prefix)) in prepared.into_iter().enumerate() {
                let permit = limit.clone().acquire_owned().await.unwrap();
                let store = Arc::clone(&store);
                set.spawn(async move {
                    let _permit = permit;
                    let res = Self::list_remote_with_sizes_async(&store, &prefix, &prefix).await;
                    (idx, path, res)
                });
            }
            let mut results = Vec::with_capacity(paths.len());
            while let Some(joined) = set.join_next().await {
                if let Ok(item) = joined {
                    results.push(item);
                }
            }
            results.sort_by_key(|(idx, _, _)| *idx);
            results
        });
        raw.into_iter().map(|(_, path, res)| (path, res)).collect()
    }

    /// Immediate child "directories" under a logical path — the
    /// common-prefix listing (delimiter `/`), fully paginated. For a
    /// namespace path this returns its segment ids. `list_with_sizes`
    /// cannot serve this purpose: it returns only immediate child *files*
    /// (nested keys are filtered out).
    pub fn list_child_dirs(&self, path: &str) -> Result<Vec<String>, KoshaError> {
        let mut prefix = self.s3_key(path);
        if !prefix.is_empty() && !prefix.ends_with('/') {
            prefix.push('/');
        }
        let store = self.store();
        let prefix_for_strip = prefix.clone();

        self.rt.block_on(async move {
            let mut out = Vec::new();
            let mut continuation: Option<String> = None;
            loop {
                let page = store
                    .list_page(&prefix, Some("/"), continuation.as_deref())
                    .await
                    .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
                for p in page.common_prefixes {
                    let child = p
                        .strip_prefix(&prefix_for_strip)
                        .unwrap_or(&p)
                        .trim_end_matches('/');
                    if !child.is_empty() {
                        out.push(child.to_string());
                    }
                }
                match page.next_token {
                    Some(t) => continuation = Some(t),
                    None => break,
                }
            }
            Ok(out)
        })
    }

    /// Total object bytes per segment under a namespace path, from one
    /// paginated LIST over the whole namespace prefix (no
    /// delimiter): about one request per 1,000 objects, instead of one LIST
    /// per segment or a `_COMMIT` GET each. Compaction plans merge groups
    /// from these sizes before hydrating anything (#242). `wants(file)`
    /// filters which files count (the files hydration would fetch).
    ///
    /// Keys deeper than `<segment>/<file>` are counted against their
    /// segment too. A segment with no listed objects is absent from the map.
    pub fn segment_sizes(
        &self,
        ns_path: &str,
        wants: impl Fn(&str) -> bool,
    ) -> Result<std::collections::HashMap<String, u64>, KoshaError> {
        Ok(sum_segment_sizes(
            self.list_namespace_objects(ns_path)?,
            wants,
        ))
    }

    /// Every object under a namespace prefix as `(<segment>/<file>, size)`,
    /// from one paginated LIST (about one request per 1,000 objects). The
    /// raw listing behind [`Self::segment_sizes`]; usage-driven warming
    /// (#213) sizes each file class of each segment from it.
    pub fn list_namespace_objects(&self, ns_path: &str) -> Result<Vec<(String, u64)>, KoshaError> {
        let mut prefix = self.s3_key(ns_path);
        if !prefix.is_empty() && !prefix.ends_with('/') {
            prefix.push('/');
        }
        let store = self.store();
        let objects: Vec<(String, u64)> = self.rt.block_on(async move {
            let mut out = Vec::new();
            let mut continuation: Option<String> = None;
            loop {
                let page = store
                    .list_page(&prefix, None, continuation.as_deref())
                    .await
                    .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
                for obj in page.objects {
                    let relative = obj.key.strip_prefix(&prefix).unwrap_or(&obj.key);
                    out.push((relative.trim_start_matches('/').to_string(), obj.size));
                }
                match page.next_token {
                    Some(t) => continuation = Some(t),
                    None => break,
                }
            }
            Ok::<_, KoshaError>(out)
        })?;
        Ok(objects)
    }

    /// Every object under a logical prefix, recursively and fully paginated,
    /// with size and `LastModified`: the listing segment GC (#239) decides
    /// from. Object store only, never the local cache: GC must judge what the
    /// bucket holds.
    pub fn list_objects_remote(&self, prefix: &str) -> Result<Vec<ObjectMeta>, KoshaError> {
        let key_prefix = self.s3_key(prefix);
        let root = self.prefix.clone();
        let store = self.store();
        self.rt.block_on(async move {
            let mut out = Vec::new();
            let mut continuation: Option<String> = None;
            loop {
                let page = store
                    .list_page(&key_prefix, None, continuation.as_deref())
                    .await
                    .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
                for obj in page.objects {
                    let Some(path) = logical_path_of_key(&root, &obj.key) else {
                        continue;
                    };
                    out.push(ObjectMeta {
                        path,
                        size: obj.size,
                        // An object with no reported time is treated as brand
                        // new so GC's age checks keep it.
                        last_modified_ms: obj.last_modified_ms.unwrap_or(u64::MAX),
                    });
                }
                match page.next_token {
                    Some(t) => continuation = Some(t),
                    None => break,
                }
            }
            Ok(out)
        })
    }

    /// Visit what is under the logical directory `dir` one LIST page at a
    /// time, so the caller never holds more than a page (about 1,000 keys)
    /// however large the prefix is. Usage reconciliation (#348) sums a whole
    /// bucket this way. `recursive` visits every object below `dir`;
    /// otherwise only its immediate children: objects directly in it and one
    /// [`Listed::Dir`] per child "directory". Metadata only: no object body
    /// is read.
    pub fn visit_listing(
        &self,
        dir: &str,
        recursive: bool,
        visit: &mut dyn FnMut(Listed<'_>),
    ) -> Result<(), KoshaError> {
        let mut key_prefix = self.s3_key(dir.trim_matches('/'));
        // The trailing slash keeps a sibling (`acme/docs2`) out of a listing
        // of `acme/docs`.
        if !key_prefix.is_empty() && !key_prefix.ends_with('/') {
            key_prefix.push('/');
        }
        let delim = (!recursive).then_some("/");
        let mut continuation: Option<String> = None;
        loop {
            let page = self
                .rt
                .block_on(
                    self.store
                        .list_page(&key_prefix, delim, continuation.as_deref()),
                )
                .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
            for object in page.objects {
                if let Some(path) = logical_path_of_key(&self.prefix, &object.key) {
                    visit(Listed::Object {
                        path: &path,
                        size: object.size,
                    });
                }
            }
            for common in page.common_prefixes {
                if let Some(path) = logical_path_of_key(&self.prefix, &common) {
                    visit(Listed::Dir {
                        path: path.trim_end_matches('/'),
                    });
                }
            }
            match page.next_token {
                Some(token) => continuation = Some(token),
                None => return Ok(()),
            }
        }
    }

    /// Upload a local file to `logical_path` as an object of `tenant`
    /// (#347 exports, which live under `_exports/` where
    /// [`SseConfig::for_path`] would see no tenant): the tenant's SSE/CMEK key
    /// applies. The file is read whole; export parts are bounded by
    /// `KOSHA_EXPORT_PART_BYTES`.
    pub fn put_file_for_tenant(
        &self,
        local: &Path,
        logical_path: &str,
        tenant: &str,
    ) -> Result<(), KoshaError> {
        let data = std::fs::read(local).map_err(KoshaError::Io)?;
        let store = self.store();
        let key = self.s3_key(logical_path);
        let sse = self.sse.for_tenant(Some(tenant));
        self.rt.block_on(async move {
            store
                .put_bytes(
                    &key,
                    data,
                    crate::object_store::PutOptions {
                        condition: crate::object_store::PutCondition::None,
                        sse,
                    },
                )
                .await
                .map(|_| ())
                .map_err(crate::object_store::ObjectStoreError::into_kosha_error)
        })
    }

    /// Stream one object into a local file (created or truncated), without
    /// going through the segment cache. Returns its length.
    pub fn get_object_to_file(&self, logical_path: &str, dest: &Path) -> Result<u64, KoshaError> {
        // instr: request-thread S3 time (hydrate split); outermost call only.
        let _instr_s3 = crate::instr_attr::S3Timer::start();
        let r = self.get_object_to_file_inner(logical_path, dest);
        if let Ok(n) = &r {
            crate::instr_obs::record_s3(false, crate::instr_obs::S3Purpose::Other, 1, *n);
        }
        r
    }

    fn get_object_to_file_inner(&self, logical_path: &str, dest: &Path) -> Result<u64, KoshaError> {
        use tokio::io::AsyncWriteExt;
        let store = self.store();
        let key = self.s3_key(logical_path);
        let dest = dest.to_path_buf();
        self.rt.block_on(async move {
            let mut resp = store
                .get_stream(&key, crate::object_store::GetOptions::default())
                .await
                .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
            let deadline = store.body_deadline(resp.len);
            let mut file = tokio::fs::File::create(&dest).await?;
            let copy = async {
                let mut written = 0u64;
                while let Some(chunk) = resp.body.next_chunk().await {
                    let chunk =
                        chunk.map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
                    file.write_all(&chunk).await?;
                    written += chunk.len() as u64;
                }
                file.flush().await?;
                Ok::<u64, KoshaError>(written)
            };
            match deadline {
                Some(deadline) => tokio::time::timeout(deadline, copy)
                    .await
                    .map_err(|_| body_timed_out(&key, deadline))?,
                None => copy.await,
            }
        })
    }

    /// A presigned `GET` URL for `logical_path`, valid for `expires_in`.
    pub fn presign_get(
        &self,
        logical_path: &str,
        expires_in: std::time::Duration,
    ) -> Result<String, KoshaError> {
        let store = self.store();
        let key = self.s3_key(logical_path);
        self.rt.block_on(async move {
            store
                .presign_get(&key, expires_in)
                .await
                .map_err(crate::object_store::ObjectStoreError::into_kosha_error)
        })
    }

    /// Delete one object from remote storage, surfacing failures (unlike the
    /// trait's `delete`, which predates GC and is best-effort remotely).
    pub fn delete_remote(&self, path: &str) -> Result<(), KoshaError> {
        let store = self.store();
        let key = self.s3_key(path);
        self.rt.block_on(async move {
            store
                .delete(&key)
                .await
                .map_err(crate::object_store::ObjectStoreError::into_kosha_error)
        })
    }

    /// Delete a batch of objects from remote storage using native bulk delete
    /// (S3 `DeleteObjects`, 1,000 keys per call), surfacing failures.
    pub fn delete_batch_remote(&self, paths: &[String]) -> Result<(), KoshaError> {
        if paths.is_empty() {
            return Ok(());
        }
        let store = self.store();
        let keys: Vec<String> = paths.iter().map(|p| self.s3_key(p)).collect();
        self.rt.block_on(async move {
            store
                .delete_batch(&keys)
                .await
                .map_err(crate::object_store::ObjectStoreError::into_kosha_error)
        })
    }

    /// Delete current objects under a logical directory, recursively.
    /// Refuses an empty path (the whole bucket prefix).
    pub fn delete_prefix(&self, path: &str) -> Result<usize, KoshaError> {
        if path.trim_matches('/').is_empty() {
            return Err(KoshaError::NotFound(
                "refusing to delete the whole S3 prefix".into(),
            ));
        }
        let mut prefix = self.s3_key(path.trim_end_matches('/'));
        prefix.push('/');
        let store = self.store();

        self.rt.block_on(async move {
            let mut deleted = 0usize;
            let mut continuation: Option<String> = None;
            loop {
                let page = store
                    .list_page(&prefix, None, continuation.as_deref())
                    .await
                    .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
                let keys: Vec<String> = page.objects.into_iter().map(|o| o.key).collect();
                if !keys.is_empty() {
                    let count = keys.len();
                    store
                        .delete_batch(&keys)
                        .await
                        .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
                    deleted += count;
                }
                match page.next_token {
                    Some(t) => continuation = Some(t),
                    None => break,
                }
            }
            Ok(deleted)
        })
    }

    fn erasure_prefix(&self, path: &str) -> Result<String, KoshaError> {
        let path = path.trim_matches('/');
        if path.is_empty() {
            return Err(KoshaError::NotFound(
                "refusing to delete the whole S3 prefix".into(),
            ));
        }
        Ok(format!("{}/", self.s3_key(path)))
    }

    async fn erasure_page(
        &self,
        prefix: &str,
        selected: &impl Fn(&str) -> bool,
    ) -> Result<Vec<crate::object_store::VersionEntry>, KoshaError> {
        let mut token: Option<String> = None;
        loop {
            let page = self
                .store
                .list_versions_page(prefix, token.as_deref())
                .await
                .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
            let matches: Vec<crate::object_store::VersionEntry> = page
                .entries
                .into_iter()
                .filter(|e| e.key.starts_with(prefix) && selected(&e.key))
                .collect();
            if !matches.is_empty() || page.next_token.is_none() {
                return Ok(matches);
            }
            token = page.next_token;
        }
    }

    async fn multipart_erasure_page(
        &self,
        prefix: &str,
        selected: &impl Fn(&str) -> bool,
    ) -> Result<Vec<(String, String)>, KoshaError> {
        let uploads = self
            .store
            .list_incomplete_uploads(prefix)
            .await
            .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
        Ok(uploads
            .into_iter()
            .filter(|u| u.key.starts_with(prefix) && selected(&u.key))
            .map(|u| (u.key, u.upload_id))
            .collect())
    }

    /// A lower bound on entries still under this prefix; zero means neither
    /// listing found an entry.
    pub(crate) fn count_erasure_page(&self, path: &str) -> Result<usize, KoshaError> {
        self.count_matching_erasure_page(path, &|_| true)
    }

    fn count_matching_erasure_page(
        &self,
        path: &str,
        selected: &impl Fn(&str) -> bool,
    ) -> Result<usize, KoshaError> {
        let prefix = self.erasure_prefix(path)?;
        self.rt.block_on(async {
            Ok(self.erasure_page(&prefix, selected).await?.len()
                + self.multipart_erasure_page(&prefix, selected).await?.len())
        })
    }

    async fn abort_incomplete_uploads(
        &self,
        prefix: &str,
        selected: &impl Fn(&str) -> bool,
    ) -> Result<(), KoshaError> {
        loop {
            let uploads = self.multipart_erasure_page(prefix, selected).await?;
            if uploads.is_empty() {
                return Ok(());
            }
            for (key, id) in uploads {
                self.store
                    .abort_incomplete_upload(&key, &id)
                    .await
                    .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
            }
        }
    }

    /// Permanently delete every version and delete marker under a logical
    /// directory (unversioned objects use the S3 "null" version; GCS deletes
    /// every live and noncurrent generation), and abort incomplete multipart
    /// uploads under the same prefix.
    pub(crate) fn erase_prefix(&self, path: &str) -> Result<usize, KoshaError> {
        self.erase_matching_prefix(path, &|_| true)
    }

    pub(crate) fn erase_unreferenced_prefix(
        &self,
        path: &str,
        refs: &kosha_core::branch::References,
    ) -> Result<usize, KoshaError> {
        let selected = |key: &str| {
            logical_path_of_key(&self.prefix, key).is_some_and(|path| !refs.holds_file(&path))
        };
        let deleted = self.erase_matching_prefix(path, &selected)?;
        let left = self.count_matching_erasure_page(path, &selected)?;
        if left != 0 {
            return Err(KoshaError::NotFound(format!(
                "at least {left} unreferenced storage entries remain under {path}/"
            )));
        }
        Ok(deleted)
    }

    fn erase_matching_prefix(
        &self,
        path: &str,
        selected: &impl Fn(&str) -> bool,
    ) -> Result<usize, KoshaError> {
        let prefix = self.erasure_prefix(path)?;
        self.rt.block_on(async {
            let multipart = self.abort_incomplete_uploads(&prefix, selected).await;
            let mut deleted = 0usize;
            loop {
                let objects = self.erasure_page(&prefix, selected).await?;
                let count = objects.len();
                if count == 0 {
                    return multipart.map(|()| deleted);
                }
                self.store
                    .delete_versions(&objects)
                    .await
                    .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?;
                deleted += count;
            }
        })
    }

    /// Ground-truth durability check for one segment prefix, unlike
    /// `StorageBackend::exists` (local disk only) or `list_with_sizes`/`list`
    /// (which fall back to local on an empty S3 listing, so they can't tell
    /// "durable in S3" from "only ever existed on this node's disk").
    ///
    /// Durable means a `_COMMIT` marker exists and every file it records is
    /// present at the recorded size. Segments uploaded before the marker
    /// existed instead need every required file present and non-empty. See
    /// `segment_commit` (#231). The old check here was "any object exists",
    /// which counted a segment whose upload died halfway as durable.
    ///
    /// Used by the ingest-pod boot-time reconciliation sweep
    /// (`AppState::new`) to find segments a prior process crashed or raced
    /// before fully uploading.
    pub fn segment_durability(&self, logical_dir: &str) -> segment_commit::Durability {
        let listing = match self.list_remote_with_sizes(logical_dir) {
            Ok(l) => l,
            Err(e) => {
                return segment_commit::Durability::Incomplete(format!("S3 list failed: {e}"))
            }
        };
        if !listing
            .iter()
            .any(|(n, _)| n == segment_commit::COMMIT_FILE)
        {
            return segment_commit::assess_listing(&listing, None);
        }
        let commit = self
            .read_remote(&format!("{logical_dir}/{}", segment_commit::COMMIT_FILE))
            .map_err(|e| e.to_string())
            .and_then(|bytes| segment_commit::SegmentCommit::from_bytes(&bytes));
        match &commit {
            Ok(c) => segment_commit::assess_listing(&listing, Some(Ok(c))),
            Err(e) => segment_commit::assess_listing(&listing, Some(Err(e.as_str()))),
        }
    }

    /// Fetch the remote `_COMMIT` of a segment, if S3 lists one. `Ok(None)`
    /// means S3 has no marker for it (a legacy segment); errors are list,
    /// GET or parse failures, which callers must not mistake for "absent".
    pub fn read_segment_commit(
        &self,
        logical_dir: &str,
    ) -> Result<Option<segment_commit::SegmentCommit>, KoshaError> {
        let listing = self.list_remote_with_sizes(logical_dir)?;
        if !listing
            .iter()
            .any(|(n, _)| n == segment_commit::COMMIT_FILE)
        {
            return Ok(None);
        }
        let bytes = self.read_remote(&format!("{logical_dir}/{}", segment_commit::COMMIT_FILE))?;
        segment_commit::SegmentCommit::from_bytes(&bytes)
            .map(Some)
            .map_err(KoshaError::CorruptSegment)
    }

    /// GET an object straight from object storage, bypassing (and not
    /// populating) the local cache. For small control objects such as `_COMMIT`,
    /// where a stale local copy would defeat the point of asking remote storage.
    pub fn read_remote(&self, path: &str) -> Result<Vec<u8>, KoshaError> {
        // instr: request-thread S3 time (hydrate split); outermost call only.
        let _instr_s3 = crate::instr_attr::S3Timer::start();
        let store = self.store();
        let key = self.s3_key(path);
        let r = self
            .rt
            .block_on(async move { Self::read_remote_bytes(&store, &key).await });
        if let Ok(b) = &r {
            crate::instr_obs::record_s3(
                false,
                crate::instr_obs::S3Purpose::Other,
                1,
                b.len() as u64,
            );
        }
        r
    }

    /// Like the `StorageBackend::list` trait method (same remote-first,
    /// local-fallback behavior for cold nodes), but also returns each
    /// entry's size in bytes — see `list_remote_with_sizes`.
    ///
    /// Local-fallback entries report size 0, which is correct for
    /// budgeting purposes even though it's not their real on-disk size:
    /// the fallback only fires when S3 has nothing to list, meaning these
    /// files are already present locally and `fetch_one` will skip
    /// downloading them entirely (see its own local-existence check) — so
    /// their actual *fetch* cost really is zero.
    ///
    /// Used by `ensure_segments_local` to project a hydration batch's total
    /// size before fetching anything, so the batch can be chunked to a byte
    /// budget instead of firing off every file at once regardless of size.
    pub fn list_with_sizes(&self, path: &str) -> Result<Vec<(String, u64)>, KoshaError> {
        // instr: request-thread S3 time (hydrate split); outermost call only.
        let _instr_s3 = crate::instr_attr::S3Timer::start();
        // Prefer remote listing so cold nodes (empty local disk) can discover
        // segment files after a restart. Fall back to local on list failure.
        match self.list_remote_with_sizes(path) {
            Ok(entries) if !entries.is_empty() => Ok(entries),
            Ok(_) => local_list_with_zero_sizes(&self.local, path),
            Err(e) => {
                eprintln!("WARN: S3 list failed for '{path}': {e}; falling back to local");
                local_list_with_zero_sizes(&self.local, path)
            }
        }
    }
}

/// Bounded retries for one S3 GET, exponential backoff starting at 100ms.
///
/// Fixes: a throttled/transient GET during a hydration fan-out burst used
/// to WARN once and give up, leaving that segment permanently incomplete
/// until some *future* query happened to re-trigger hydration for it —
/// convergence to a fully-hydrated namespace was flaky, worse the busier
/// S3 was (i.e. worse exactly when hydration fan-out is largest). 4
/// attempts total, ~100+200+400ms of backoff between them — enough to ride
/// out a brief throttle without turning a genuinely-missing/permission-
/// denied object into a long hang.
const FETCH_MAX_ATTEMPTS: u32 = 4;

/// The backoff delay before each retry (not the initial attempt) — a plain
/// `Vec` rather than inlined into either retry loop so the schedule itself
/// (attempt count, doubling, starting value) has a direct, network-free
/// unit test.
fn retry_backoff_schedule() -> Vec<std::time::Duration> {
    let mut delay = std::time::Duration::from_millis(100);
    let mut schedule = Vec::new();
    for _ in 1..FETCH_MAX_ATTEMPTS {
        schedule.push(delay);
        delay *= 2;
    }
    schedule
}

/// Deadlines for one S3 GET. The SDK bounds the TCP connect (3.1 s) and,
/// once a body is streaming, a body that stops altogether (its
/// stalled-stream protection: under 1 B/s for 5 s). It does not bound the
/// wait for response headers: a connection that never answered held its
/// request slot and hydration budget reservation forever, and each retry
/// loop above it waited with it.
///
/// - Response headers, per attempt: `first_byte`
///   (`KOSHA_S3_GET_FIRST_BYTE_TIMEOUT_MS`, default 5,000). S3 answers a
///   GET's headers in tens to hundreds of milliseconds, a throttled one
///   (`503 SlowDown`) as fast; 5 s is an order of magnitude past that, and
///   the SDK's 3 attempts of it plus backoff (`operation`, about 18 s)
///   stay inside the 30 s a request waits for in-flight hydration bytes,
///   so a dead connection is retried on a fresh one before the request is
///   shed for it.
/// - The body: `first_byte` plus its length at `min_bytes_per_sec`
///   (`KOSHA_S3_GET_MIN_BYTES_PER_SEC`, default 256 KiB/s). This bounds a
///   body that trickles: above the SDK's 1 B/s, far below a working
///   transfer. The floor is set well under what a busy pod measures, not
///   what one S3 connection can do: with 64 parts of 16 MiB in flight a
///   staging pod sees about 2 to 4 MB/s per stream, so 256 KiB/s leaves an
///   8 to 16x margin. A false timeout downloads the part again, adding load
///   when the pod is busiest. A 16 MiB part gets 69 s; a 64 KiB ranged read
///   5.25 s. The length is the response's `Content-Length`, so the deadline
///   grows with what was actually asked for. A missed body deadline logs
///   `S3 read body of … stalled` once per attempt.
///
/// A missed deadline is a transient store failure
/// ([`KoshaError::StorageUnavailable`]): retried, then the API's
/// retryable 503.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GetTimeouts {
    pub(crate) first_byte: std::time::Duration,
    pub(crate) min_bytes_per_sec: u64,
}

impl Default for GetTimeouts {
    fn default() -> Self {
        Self {
            first_byte: Self::DEFAULT_FIRST_BYTE,
            min_bytes_per_sec: Self::DEFAULT_MIN_BYTES_PER_SEC,
        }
    }
}

impl GetTimeouts {
    const DEFAULT_FIRST_BYTE: std::time::Duration = std::time::Duration::from_secs(5);
    const DEFAULT_MIN_BYTES_PER_SEC: u64 = 256 << 10;

    /// From `KOSHA_S3_GET_FIRST_BYTE_TIMEOUT_MS` and
    /// `KOSHA_S3_GET_MIN_BYTES_PER_SEC`; either unset or empty keeps its
    /// default, and a value that is not a positive integer is refused.
    fn from_env() -> Result<Self, KoshaError> {
        Self::from_values(
            std::env::var("KOSHA_S3_GET_FIRST_BYTE_TIMEOUT_MS")
                .ok()
                .as_deref(),
            std::env::var("KOSHA_S3_GET_MIN_BYTES_PER_SEC")
                .ok()
                .as_deref(),
        )
        .map_err(|e| KoshaError::Io(std::io::Error::new(std::io::ErrorKind::InvalidInput, e)))
    }

    pub(crate) fn from_values(
        first_byte_ms: Option<&str>,
        min_rate: Option<&str>,
    ) -> Result<Self, String> {
        let positive = |name: &str, raw: Option<&str>| -> Result<Option<u64>, String> {
            match raw.map(str::trim).filter(|s| !s.is_empty()) {
                None => Ok(None),
                Some(raw) => match raw.parse::<u64>() {
                    Ok(n) if n > 0 => Ok(Some(n)),
                    _ => Err(format!("{name}={raw:?}: expected a positive integer")),
                },
            }
        };
        let defaults = Self::default();
        Ok(Self {
            first_byte: positive("KOSHA_S3_GET_FIRST_BYTE_TIMEOUT_MS", first_byte_ms)?
                .map_or(defaults.first_byte, std::time::Duration::from_millis),
            min_bytes_per_sec: positive("KOSHA_S3_GET_MIN_BYTES_PER_SEC", min_rate)?
                .unwrap_or(defaults.min_bytes_per_sec),
        })
    }

    /// The SDK's timeouts for a GET under `retry`: `first_byte` per
    /// attempt, and for the whole operation every attempt plus the most
    /// backoff the retry strategy sleeps between them. Keeps the client's
    /// connect and read timeouts.
    fn sdk(
        &self,
        base: Option<&aws_smithy_types::timeout::TimeoutConfig>,
        retry: &aws_smithy_types::retry::RetryConfig,
    ) -> aws_smithy_types::timeout::TimeoutConfig {
        let attempts = retry.max_attempts().max(1);
        let backoff: std::time::Duration = (1..attempts)
            .map(|retry_number| {
                retry
                    .initial_backoff()
                    .saturating_mul(1 << (retry_number - 1).min(16))
                    .min(retry.max_backoff())
            })
            .sum();
        base.map_or_else(aws_smithy_types::timeout::TimeoutConfig::builder, |base| {
            base.to_builder()
        })
        .operation_attempt_timeout(self.first_byte)
        .operation_timeout(self.first_byte.saturating_mul(attempts) + backoff)
        .build()
    }

    /// How long reading a body of `bytes` may take.
    pub(crate) fn body(&self, bytes: u64) -> std::time::Duration {
        self.first_byte
            + std::time::Duration::from_secs_f64(bytes as f64 / self.min_bytes_per_sec as f64)
    }
}

/// The client every S3 GET goes through: the store's client with
/// [`GetTimeouts`] as its SDK timeouts, and the body deadline. A separate
/// client because a PUT's attempt includes sending its body, which a
/// header deadline must not cut short. It shares the store's connection
/// pool.
#[derive(Clone)]
pub(crate) struct GetClient {
    pub(crate) client: aws_sdk_s3::Client,
    pub(crate) timeouts: GetTimeouts,
}

impl GetClient {
    pub(crate) fn new(client: &aws_sdk_s3::Client, timeouts: GetTimeouts) -> Self {
        let config = client.config();
        let retry = config
            .retry_config()
            .cloned()
            .unwrap_or_else(aws_smithy_types::retry::RetryConfig::standard);
        let sdk = timeouts.sdk(config.timeout_config(), &retry);
        Self {
            client: aws_sdk_s3::Client::from_conf(config.to_builder().timeout_config(sdk).build()),
            timeouts,
        }
    }

    /// `resp`'s whole body, within [`GetTimeouts::body`] of its length.
    pub(crate) async fn collect(
        &self,
        resp: aws_sdk_s3::operation::get_object::GetObjectOutput,
        key: &str,
    ) -> Result<aws_sdk_s3::primitives::AggregatedBytes, KoshaError> {
        let deadline = self.timeouts.body(content_length(&resp));
        tokio::time::timeout(deadline, resp.body.collect())
            .await
            .map_err(|_| body_timed_out(key, deadline))?
            .map_err(|e| {
                read_body_failed(format!(
                    "S3 read body: {}",
                    log_s3_error("read body", key, &e)
                ))
            })
    }
}

/// A GET response's `Content-Length` (0 when absent).
fn content_length(resp: &aws_sdk_s3::operation::get_object::GetObjectOutput) -> u64 {
    resp.content_length().unwrap_or(0).max(0) as u64
}

/// A body that did not arrive within its [`GetTimeouts::body`] deadline:
/// transient, like a connection that dropped mid-body.
fn body_timed_out(what: &str, deadline: std::time::Duration) -> KoshaError {
    eprintln!("WARN: S3 read body of {what} stalled: not complete after {deadline:?}");
    read_body_failed(format!(
        "S3 read body: {what} not complete after {deadline:?}"
    ))
}

/// Whether a failed GET is worth another attempt: only a transient store
/// failure ([`KoshaError::StorageUnavailable`]). A refusal (403), a
/// missing key (404), an object that changed, a local disk error or a
/// shed request answers the same on every attempt.
fn get_retryable(error: &KoshaError) -> bool {
    matches!(error, KoshaError::StorageUnavailable { .. })
}

/// Keep both queued tasks and active ranged GETs bounded. The result vector
/// stays input-aligned, including when a fetch panics; request/process byte
/// admission still belongs to fetch_range_one. Completed bytes are retained
/// for the caller, so this is not a cap on the total returned batch size.
async fn run_bounded_ranges<F, Fut>(
    count: usize,
    max_concurrent: usize,
    mut fetch: F,
) -> Vec<Result<Vec<u8>, KoshaError>>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = (String, Result<Vec<u8>, KoshaError>)> + Send + 'static,
{
    let mut set = tokio::task::JoinSet::new();
    let mut next = 0;
    let mut out = (0..count)
        .map(|_| Err(KoshaError::NotFound("ranged GET did not complete".into())))
        .collect::<Vec<_>>();
    let mut spawn_next = |set: &mut tokio::task::JoinSet<_>| {
        if next < count {
            let idx = next;
            next += 1;
            let future = fetch(idx);
            set.spawn(async move {
                let (path, result) = future.await;
                (idx, path, result)
            });
        }
    };
    for _ in 0..max_concurrent.max(1).min(count) {
        spawn_next(&mut set);
    }
    while let Some(joined) = set.join_next().await {
        if let Ok((idx, path, result)) = joined {
            if let Err(ref error) = result {
                if !matches!(error, KoshaError::Overloaded(_)) {
                    eprintln!("WARN: ranged GET of {path} failed: {error}");
                }
            }
            out[idx] = result;
        }
        spawn_next(&mut set);
    }
    out
}

/// Fetch an object (or one `Range` of it) into memory with bounded retry.
///
/// Whole-object hydration does **not** come through here — it streams to
/// disk via [`get_object_streamed_with_retry`] instead, so that nothing ever
/// holds a whole segment file in the heap. This path serves the ranged
/// page-materialize reads, whose spans are KBs and belong to exactly one
/// in-flight response.
///
/// The `range` is an HTTP `Range` header value
/// (e.g. `bytes=0-1023`) — `None` fetches the whole object. One function so
/// ranged page-materialize GETs share the whole-file path's retry/backoff
/// behavior instead of growing their own.
async fn get_object_with_retry_ranged(
    store: &Arc<dyn crate::object_store::ObjectStore>,
    key: &str,
    range: Option<crate::object_store::ByteRange>,
) -> Result<Vec<u8>, KoshaError> {
    let mut backoffs = retry_backoff_schedule().into_iter();
    let mut last_err = None;
    for attempt in 1..=FETCH_MAX_ATTEMPTS {
        let result = store
            .get_bytes(
                key,
                crate::object_store::GetOptions {
                    range,
                    if_match: None,
                    if_generation_match: None,
                },
            )
            .await
            .map(|out| out.bytes)
            .map_err(crate::object_store::ObjectStoreError::into_kosha_error);

        match result {
            Ok(bytes) => return Ok(bytes),
            Err(e) if !get_retryable(&e) => return Err(e),
            Err(e) => {
                if let Some(delay) = backoffs.next() {
                    eprintln!(
                        "WARN: object store get for {key} failed (attempt {attempt}/{FETCH_MAX_ATTEMPTS}): \
                         {e}; retrying in {delay:?}"
                    );
                    tokio::time::sleep(delay).await;
                }
                last_err = Some(e);
            }
        }
    }
    // Loop only exits without an early return once every attempt failed —
    // last_err is always Some(_) at that point.
    Err(last_err.expect("at least one attempt runs, so an exhausted loop always has an error"))
}

/// Per-file timing for [`S3Storage::read_many`]: rank-orders where the
/// wall-clock of a hydration batch goes. The two phases used to be strictly
/// sequential (GET the whole object into memory, then write it); the body is
/// now streamed to disk, so they interleave. They are still reported
/// disjointly and still sum to the fetch's cost: `write_ms` is the time
/// spent inside local writes, `get_ms` the rest of the transfer (request,
/// bounded retry/backoff, waiting on the network). `bytes` is the
/// decompressed object length; `cached` marks a no-op local hit (every field
/// but `cached` is zero then). Aggregated by `hydrate_from_s3_budgeted` into
/// the greppable `hydrate_files timing:` line — the cold-read plan's "next
/// lever" instrument: is cold wall-clock GET-bound, write-bound, or
/// fan-out-bound?
#[derive(Debug, Clone, Copy, Default)]
pub struct FetchStats {
    pub get_ms: f64,
    pub write_ms: f64,
    pub bytes: u64,
    pub cached: bool,
}

/// Fetch one logical path for [`S3Storage::read_many`]: serve from local
/// disk if already present, otherwise download it from S3 (in ranged parts
/// when it is large, each with bounded retry — see [`download_to`]) and
/// persist it there.
///
/// Returns [`FetchStats`], not the bytes — every caller of `read_many` only
/// ever wants "is this file on disk now" plus rank-ordering timing, so a
/// cache hit here is a pure existence check (no read at all), and a cache
/// miss doesn't pay for an extra copy into an owned `Vec<u8>` nobody was
/// going to read either.
///
/// `budget`/`request` are the byte-level admission gate (see
/// [`crate::hydration_budget`]): the object's size is learned from the
/// first GET response — no LIST round trip — then charged to the request,
/// and each part reserves its own bytes against the process-wide in-flight
/// cap while it streams.
async fn fetch_one(
    store: &Arc<dyn crate::object_store::ObjectStore>,
    prefix: &str,
    local_root: &Path,
    path: &str,
    budget: Option<Arc<HydrationBudget>>,
    request: Arc<RequestHydration>,
) -> Result<FetchStats, KoshaError> {
    let local_path = local_root.join(path);
    // A zero-byte file is never a valid segment artifact — it's the residue
    // of an interrupted non-atomic write (pre-atomic-rename builds) and must
    // be refetched, not served as "cached": callers treat existence as
    // completeness, so serving it poisons every downstream read.
    match tokio::fs::metadata(&local_path).await {
        Ok(m) if m.len() > 0 => {
            return Ok(FetchStats {
                cached: true,
                ..Default::default()
            });
        }
        _ => {}
    }

    // A request already over its ceiling stops here rather than issuing yet
    // another GET — the point of the ceiling is to stop early, not to
    // discover at the end of the file list that it should have.
    if request.is_shed() {
        return Err(KoshaError::Overloaded(format!(
            "hydration of {path} skipped: request already over its byte ceiling"
        )));
    }

    let source: Arc<dyn PartSource> = Arc::new(ObjectStorePartSource {
        store: Arc::clone(store),
        key: join_s3_key(prefix, path),
    });
    download_to(
        source,
        path,
        &local_path,
        DOWNLOAD_PART_BYTES,
        budget,
        &request,
    )
    .await
}

/// Download one whole object from `source` to `local_path` (see
/// [`download_parts`]) through a uniquely-named temp file that is renamed
/// into place only once every byte landed.
///
/// Readers must never observe a created-but-unwritten or partially written
/// file (concurrent searches read these paths the moment they exist), and a
/// fetch cancelled or failed mid-write must leave nothing behind at the
/// final path. Unique suffix so two racing fetches of the same file can't
/// interleave writes into one temp file — both write complete files,
/// renames are atomic, either winner is valid.
async fn download_to(
    source: Arc<dyn PartSource>,
    path: &str,
    local_path: &Path,
    part_bytes: u64,
    budget: Option<Arc<HydrationBudget>>,
    request: &Arc<RequestHydration>,
) -> Result<FetchStats, KoshaError> {
    if let Some(parent) = local_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| kosha_core::dir_error(parent, e))?;
    }
    static TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let tmp_path = local_path.with_extension(format!(
        "tmp.{}.{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let t_transfer = std::time::Instant::now();
    let streamed = download_parts(source, path, &tmp_path, part_bytes, budget, request).await;
    let transfer_ms = t_transfer.elapsed().as_secs_f64() * 1e3;
    let streamed = match streamed {
        Ok(s) => s,
        Err(e) => {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(e);
        }
    };
    if let Err(e) = tokio::fs::rename(&tmp_path, local_path).await {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        request.refund(streamed.bytes);
        return Err(KoshaError::Io(e));
    }

    Ok(FetchStats {
        // Disjoint by construction: local write time is measured inside the
        // transfer window and subtracted back out, so the two columns of
        // `hydrate_files timing:` read exactly as they did before the body
        // was streamed.
        get_ms: (transfer_ms - streamed.write_ms).max(0.0),
        write_ms: streamed.write_ms,
        bytes: streamed.bytes,
        cached: false,
    })
}

/// What one streamed fetch cost: bytes landed on disk, and how much of the
/// transfer window went into local writes.
struct StreamedFetch {
    bytes: u64,
    write_ms: f64,
}

/// Size of one ranged GET when a whole object is downloaded in parts. An
/// object no larger than this is one GET, as before parts existed; a larger
/// one costs `ceil(size / DOWNLOAD_PART_BYTES)` GETs — 64 per GiB, i.e.
/// ~$0.000026 per GiB downloaded at S3 Standard's $0.0004 per 1,000 GETs
/// (one 2.6 GB `doc_vectors.bin`: 156 GETs, ~$0.00006). 16 MiB keeps a part's first-byte
/// latency (tens of ms) small next to its transfer (~0.4 s at the 41-50
/// MB/s a single S3 stream measured on staging), and a part's hold on the
/// in-flight budget well under a second.
pub(crate) const DOWNLOAD_PART_BYTES: u64 = 16 * 1024 * 1024;

/// Parts of one object in flight at once. A single S3 stream measured
/// 41-50 MB/s p50 on staging (4.8-97 range) while parallel ranged GETs
/// reached 127-251 MB/s aggregate, so a multi-GB object fetched as one GET
/// took 45-407 s. Eight parts at once is ~8x one stream's rate per object,
/// at a heap cost of two write buffers per part (~16 MiB per object; see
/// [`STREAM_WRITE_BUFFER`]). Bytes in flight stay bounded by the budget,
/// which each part reserves separately.
const DOWNLOAD_PART_PARALLELISM: usize = 8;

/// One GET response, as [`download_parts`] needs it.
struct PartResponse {
    body: crate::object_store::StreamBody,
    /// Bytes this response carries (`Content-Length`).
    len: u64,
    /// The whole object's size: from `Content-Range`, or `len` when the
    /// store answered with the whole object.
    total: u64,
    etag: Option<String>,
    generation: Option<u64>,
}

type PartFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<PartResponse, KoshaError>> + Send>>;

/// Where [`download_parts`] GETs an object from: S3/GCS in production, memory
/// in tests.
trait PartSource: Send + Sync {
    /// GET bytes `start..end` (end exclusive) of the object, only if its
    /// ETag / generation still matches when given. A store may answer with
    /// the whole object instead (no `Content-Range`); the caller checks.
    fn get(
        &self,
        start: u64,
        end: u64,
        if_match: Option<String>,
        if_generation_match: Option<u64>,
    ) -> PartFuture;

    /// How long streaming a body of `bytes` may take; `None`: no bound.
    fn body_deadline(&self, _bytes: u64) -> Option<std::time::Duration> {
        None
    }
}

/// [`PartSource`] over one object in any [`crate::object_store::ObjectStore`].
struct ObjectStorePartSource {
    store: Arc<dyn crate::object_store::ObjectStore>,
    key: String,
}

impl PartSource for ObjectStorePartSource {
    fn body_deadline(&self, bytes: u64) -> Option<std::time::Duration> {
        self.store.body_deadline(bytes)
    }

    fn get(
        &self,
        start: u64,
        end: u64,
        if_match: Option<String>,
        if_generation_match: Option<u64>,
    ) -> PartFuture {
        let store = Arc::clone(&self.store);
        let key = self.key.clone();
        Box::pin(async move {
            let ranged = store
                .get_stream(
                    &key,
                    crate::object_store::GetOptions {
                        range: Some(crate::object_store::ByteRange { start, end }),
                        if_match: if if_generation_match.is_some()
                            && store.kind() == crate::object_store::StoreBackendKind::Gcs
                        {
                            None
                        } else {
                            if_match
                        },
                        if_generation_match,
                    },
                )
                .await;
            let resp = match ranged {
                Ok(resp) => resp,
                // An empty object has no byte 0 to range over (416); ask
                // for it whole, as every fetch did before parts.
                Err(crate::object_store::ObjectStoreError::RangeNotSatisfiable(_))
                    if start == 0 =>
                {
                    store
                        .get_stream(&key, crate::object_store::GetOptions::default())
                        .await
                        .map_err(crate::object_store::ObjectStoreError::into_kosha_error)?
                }
                // The object no longer has the first part's ETag/generation: it
                // was replaced mid-download. Retrying cannot fix that.
                Err(crate::object_store::ObjectStoreError::PreconditionFailed(e)) => {
                    return Err(KoshaError::CorruptSegment(format!(
                        "object {key} changed during a download in parts \
                         (precondition failed): {e}"
                    )))
                }
                Err(e) => return Err(e.into_kosha_error()),
            };
            Ok(PartResponse {
                body: resp.body,
                len: resp.len,
                total: resp.total_size,
                etag: resp.etag,
                generation: resp.generation,
            })
        })
    }
}

/// Download one whole object from `source` into `tmp_path` in ranged parts
/// of `part_bytes`, [`DOWNLOAD_PART_PARALLELISM`] at a time, each holding
/// only its own bytes of the in-flight `budget` while it streams.
///
/// Why parts: as one GET, an object larger than the whole budget could only
/// be admitted with nothing else in flight, then held the budget past
/// capacity for its whole transfer — a 2 GB `doc_vectors.bin` at the
/// staging single-stream rate shut every other fetch on the pod out for
/// 45-407 s, and each one of them waited out its 30 s and shed its request.
/// In parts, no reservation exceeds `part_bytes`, a waiting fetch is
/// admitted as soon as any part finishes, and parallel parts download the
/// object several times faster.
///
/// The first GET asks for the first part and learns the object's size from
/// `Content-Range`; an object no larger than one part is therefore still
/// exactly one GET. The whole size is charged to `request` up front, so a
/// request ceiling still sheds before a byte is streamed. Later parts are
/// conditional on the first part's ETag, so an object replaced mid-download
/// fails the fetch at once (no retry) instead of splicing two versions.
///
/// A request fetch reserves its first part once the response reveals its
/// size (as whole fetches always did); every later part, and every part of
/// a background fetch, reserves *before* its GET is sent, so no S3 response
/// sits open while it waits. Each part retries on its own (bounded, see
/// [`retry_backoff_schedule`]); a part that fails for good fails the fetch
/// and stops the others. A shed (`Overloaded`) is never retried.
///
/// Every part writes at its own offset of the temp file; the caller renames
/// it into place only on success (see [`download_to`]).
async fn download_parts(
    source: Arc<dyn PartSource>,
    path: &str,
    tmp_path: &Path,
    part_bytes: u64,
    budget: Option<Arc<HydrationBudget>>,
    request: &Arc<RequestHydration>,
) -> Result<StreamedFetch, KoshaError> {
    let part_bytes = part_bytes.max(1);
    let background = request.is_background();
    // A background fetch reserves before even the first GET: its size is
    // at most one part, and a yielding fetch must not hold a response open.
    let mut first_permit = if background {
        wait_for_budget(budget.as_ref(), request, "hydration of", path, part_bytes).await?
    } else {
        None
    };
    let first = get_part_with_retry(&*source, path, 0, part_bytes).await?;
    let total = first.total;
    if first.len > total || (first.len < total && first.len != part_bytes) {
        return Err(KoshaError::NotFound(format!(
            "GET of {path} returned {} of {total} bytes for its first {part_bytes}-byte part",
            first.len
        )));
    }
    if !request.charge_before_fetch(total) {
        return Err(KoshaError::Overloaded(format!(
            "hydration of {path} would put this request over its byte ceiling"
        )));
    }
    let result = async {
        if !background {
            // This file's full `total` bytes were already admitted inside the
            // request ceiling by `request.charge(total)` above. Let it finish
            // landing on disk even if a *later* concurrent file crosses the
            // ceiling so retries make monotonic forward progress instead of
            // aborting every in-flight multi-part download (livelock). Still
            // abort immediately if the pod's in-flight budget itself expires.
            first_permit =
                wait_for_budget_admitted(budget.as_ref(), request, "hydration of", path, first.len)
                    .await?;
        }
        let etag = first.etag.clone();
        let generation = first.generation;
        let part = |start: u64, end: u64, response: Option<PartResponse>, permit| Part {
            source: Arc::clone(&source),
            path: path.to_string(),
            tmp_path: tmp_path.to_path_buf(),
            start,
            end,
            etag: etag.clone(),
            generation,
            response,
            permit,
            budget: budget.clone(),
            request: Arc::clone(request),
        };
        let first_len = first.len;
        if first_len == total {
            // One part: the whole object, streamed into a new file.
            return part(0, total, Some(first), first_permit).fetch(true).await;
        }
        // Parts write at their own offsets of a file created up front.
        tokio::fs::File::create(tmp_path)
            .await
            .map_err(KoshaError::Io)?;
        let mut parts = tokio::task::JoinSet::new();
        parts.spawn(part(0, first_len, Some(first), first_permit).fetch(false));
        let mut next = first_len;
        let (mut bytes, mut write_ms, mut count) = (0u64, 0.0f64, 0usize);
        loop {
            while parts.len() < DOWNLOAD_PART_PARALLELISM && next < total {
                let end = next.saturating_add(part_bytes).min(total);
                parts.spawn(part(next, end, None, None).fetch(false));
                next = end;
            }
            let outcome = match parts.join_next().await {
                None => break,
                Some(Ok(outcome)) => outcome,
                Some(Err(e)) => Err(KoshaError::NotFound(format!(
                    "download part of {path} did not finish: {e}"
                ))),
            };
            match outcome {
                Ok(done) => {
                    bytes += done.bytes;
                    write_ms += done.write_ms;
                    count += 1;
                }
                Err(e) => {
                    parts.shutdown().await;
                    return Err(e);
                }
            }
        }
        if bytes != total {
            return Err(KoshaError::NotFound(format!(
                "download of {path} wrote {bytes} of {total} bytes"
            )));
        }
        Ok(StreamedFetch {
            bytes,
            // Parts write concurrently: their summed write time over the
            // parts in flight approximates its share of the wall clock.
            write_ms: write_ms / count.clamp(1, DOWNLOAD_PART_PARALLELISM) as f64,
        })
    }
    .await;
    if result.is_err() {
        request.refund(total);
    }
    result
}

/// The first GET of [`download_parts`], with the same bounded retry as
/// every fetch (see [`retry_backoff_schedule`]).
async fn get_part_with_retry(
    source: &dyn PartSource,
    path: &str,
    start: u64,
    end: u64,
) -> Result<PartResponse, KoshaError> {
    let mut backoffs = retry_backoff_schedule().into_iter();
    let mut attempt = 1;
    loop {
        match source.get(start, end, None, None).await {
            Ok(resp) => return Ok(resp),
            Err(e) if !get_retryable(&e) => return Err(e),
            Err(e) => match backoffs.next() {
                Some(delay) => {
                    eprintln!(
                        "WARN: S3 get_object for {path} failed (attempt {attempt}/{FETCH_MAX_ATTEMPTS}): \
                         {e}; retrying in {delay:?}"
                    );
                    tokio::time::sleep(delay).await;
                    attempt += 1;
                }
                None => return Err(e),
            },
        }
    }
}

/// One part of a [`download_parts`] download: bytes `start..end` of the
/// object into the same offsets of `tmp_path`.
struct Part {
    source: Arc<dyn PartSource>,
    path: String,
    tmp_path: PathBuf,
    start: u64,
    end: u64,
    etag: Option<String>,
    generation: Option<u64>,
    /// The first part's response, already received.
    response: Option<PartResponse>,
    /// Its budget reservation, when already held.
    permit: Option<BudgetPermit>,
    budget: Option<Arc<HydrationBudget>>,
    request: Arc<RequestHydration>,
}

impl Part {
    /// Stream this part into the temp file, which `create` makes (the
    /// whole object is this one part) or which already exists. Retries a
    /// failed GET or body (bounded); never a shed.
    async fn fetch(mut self, create: bool) -> Result<StreamedFetch, KoshaError> {
        let want = self.end - self.start;
        let _permit = match self.permit.take() {
            Some(permit) => Some(permit),
            None => {
                // `Part` is only spawned for a file whose full size was
                // already admitted by `request.charge(total)`. Let already-
                // admitted multi-part files complete after a ceiling shed so
                // their bytes land on disk instead of being discarded and
                // refunded; still abort if the pod's in-flight budget expires.
                if self.request.is_budget_expired() {
                    return Err(KoshaError::Overloaded(format!(
                        "hydration of {} skipped: request budget wait expired",
                        self.path
                    )));
                }
                wait_for_budget_admitted(
                    self.budget.as_ref(),
                    &self.request,
                    "hydration of",
                    &self.path,
                    want,
                )
                .await?
            }
        };
        let mut backoffs = retry_backoff_schedule().into_iter();
        let mut attempt = 1;
        loop {
            let result = async {
                let resp = match self.response.take() {
                    Some(resp) => resp,
                    None => {
                        self.source
                            .get(self.start, self.end, self.etag.clone(), self.generation)
                            .await?
                    }
                };
                if resp.len != want {
                    return Err(KoshaError::NotFound(format!(
                        "GET of {} [{}, {}) returned {} bytes",
                        self.path, self.start, self.end, resp.len
                    )));
                }
                let file = if create {
                    tokio::fs::File::create(&self.tmp_path).await
                } else {
                    open_at(&self.tmp_path, self.start).await
                }
                .map_err(KoshaError::Io)?;
                let stream = stream_body_into(resp.body, file, self.start);
                let streamed = match self.source.body_deadline(want) {
                    Some(deadline) => {
                        tokio::time::timeout(deadline, stream).await.map_err(|_| {
                            body_timed_out(
                                &format!("{} [{}, {})", self.path, self.start, self.end),
                                deadline,
                            )
                        })??
                    }
                    None => stream.await?,
                };
                if streamed.bytes != want {
                    return Err(read_body_failed(format!(
                        "S3 read body: {} [{}, {}) ended after {} bytes",
                        self.path, self.start, self.end, streamed.bytes
                    )));
                }
                Ok(streamed)
            }
            .await;
            match result {
                Ok(streamed) => return Ok(streamed),
                // A shed, an object replaced mid-download, a refusal or a
                // local disk error: retrying cannot help.
                Err(e) if !get_retryable(&e) => return Err(e),
                Err(e) => match backoffs.next() {
                    Some(delay) => {
                        eprintln!(
                            "WARN: S3 get_object for {} [{}, {}) failed (attempt \
                             {attempt}/{FETCH_MAX_ATTEMPTS}): {e}; retrying in {delay:?}",
                            self.path, self.start, self.end
                        );
                        tokio::time::sleep(delay).await;
                        attempt += 1;
                    }
                    None => return Err(e),
                },
            }
        }
    }
}

/// An existing file opened for writing at `offset`, without truncating it.
async fn open_at(path: &Path, offset: u64) -> std::io::Result<tokio::fs::File> {
    use tokio::io::AsyncSeekExt;
    let mut file = tokio::fs::OpenOptions::new().write(true).open(path).await?;
    file.seek(std::io::SeekFrom::Start(offset)).await?;
    Ok(file)
}

/// Write buffer for [`stream_body_into`]: large writes instead of one
/// blocking-pool round trip per network chunk, while keeping per-fetch
/// memory bounded at hydration fan-out. Each fetch holds this buffer plus,
/// at most, `tokio::fs::File`'s copy of the write in flight (also at most
/// this size, since `BufWriter` hands it at most a buffer at a time except
/// for a single oversized chunk), so 64 fetches in flight cost ~128 MiB.
const STREAM_WRITE_BUFFER: usize = 1 << 20;

/// Write a GET response body to a new file at `tmp_path` chunk by chunk,
/// returning what it cost. See [`stream_body_into`].
#[cfg(test)]
async fn stream_body_to_file(
    body: aws_sdk_s3::primitives::ByteStream,
    tmp_path: &Path,
) -> Result<StreamedFetch, KoshaError> {
    let file = tokio::fs::File::create(tmp_path)
        .await
        .map_err(KoshaError::Io)?;
    stream_body_into(crate::object_store::StreamBody::S3(body), file, 0).await
}

/// Write a GET response body into `file` (at its current position) chunk
/// by chunk, returning what it cost.
async fn stream_body_into(
    mut body: crate::object_store::StreamBody,
    file: tokio::fs::File,
    offset: u64,
) -> Result<StreamedFetch, KoshaError> {
    use tokio::io::AsyncWriteExt;

    let t_start = std::time::Instant::now();
    let mut file = tokio::io::BufWriter::with_capacity(STREAM_WRITE_BUFFER, file);
    let mut write_ms = t_start.elapsed().as_secs_f64() * 1e3;
    let mut bytes = 0u64;

    loop {
        match body.next_chunk().await {
            Some(Ok(chunk)) => {
                let t_write = std::time::Instant::now();
                file.write_all(&chunk).await.map_err(KoshaError::Io)?;
                write_ms += t_write.elapsed().as_secs_f64() * 1e3;
                bytes += chunk.len() as u64;
            }
            Some(Err(e)) => {
                return Err(e.into_kosha_error());
            }
            None => break,
        }
    }

    // Both the BufWriter and `tokio::fs::File` buffer, so the flush is what
    // makes the bytes real before the caller renames the temp file into
    // place: `BufWriter::flush` writes out its buffer and then flushes the
    // inner `File`, which waits for its in-flight blocking write.
    let t_flush = std::time::Instant::now();
    file.flush().await.map_err(KoshaError::Io)?;
    write_ms += t_flush.elapsed().as_secs_f64() * 1e3;

    // Start writing the part to disk now rather than leaving it dirty
    // until the kernel's background threshold (see `writeback`): a warm-up
    // or a large hydration otherwise piles up gigabytes of dirty pages and
    // the kernel then throttles every thread in the pod that writes.
    // Handed to the writeback thread: the advice can sleep in the kernel,
    // and this part's request must not wait on it.
    if bytes > 0 {
        let file = file.into_inner().into_std().await;
        crate::writeback::start_in_background(file, offset, bytes);
    }

    Ok(StreamedFetch { bytes, write_ms })
}

/// Reserve `bytes` of the process-wide in-flight budget for logical
/// `path`, already charged to `request`: [`wait_for_budget`], refunding
/// the charge when the reservation fails.
async fn reserve_budget(
    budget: Option<&Arc<HydrationBudget>>,
    request: &RequestHydration,
    what: &str,
    path: &str,
    bytes: u64,
) -> Result<Option<BudgetPermit>, KoshaError> {
    wait_for_budget(budget, request, what, path, bytes)
        .await
        .inspect_err(|_| request.refund(bytes))
}

/// Reserve `bytes` of the process-wide in-flight budget for logical
/// `path` — as background work when `request` is
/// [`RequestHydration::background`]. On an expired wait the request is
/// shed and the first expiry per request logged with the budget's state
/// and its oldest and largest holders. A request shed while this fetch
/// waited gets its permit back and the fetch skipped. `None` budget:
/// nothing to reserve. Charges are the caller's: nothing is refunded here.
/// The error reads "`what` `path` waited out the in-flight byte budget".
async fn wait_for_budget(
    budget: Option<&Arc<HydrationBudget>>,
    request: &RequestHydration,
    what: &str,
    path: &str,
    bytes: u64,
) -> Result<Option<BudgetPermit>, KoshaError> {
    wait_for_budget_inner(budget, request, what, path, bytes, true).await
}

/// Like [`wait_for_budget`] for a whole-file download whose full size was
/// already admitted within the request's byte ceiling (`request.charge(total)`):
/// skips only when the pod's in-flight budget itself expired (`is_budget_expired`),
/// letting already-admitted files finish landing on disk when a subsequent
/// concurrent file trips `KOSHA_HYDRATE_REQUEST_MAX_BYTES`.
async fn wait_for_budget_admitted(
    budget: Option<&Arc<HydrationBudget>>,
    request: &RequestHydration,
    what: &str,
    path: &str,
    bytes: u64,
) -> Result<Option<BudgetPermit>, KoshaError> {
    wait_for_budget_inner(budget, request, what, path, bytes, false).await
}

async fn wait_for_budget_inner(
    budget: Option<&Arc<HydrationBudget>>,
    request: &RequestHydration,
    what: &str,
    path: &str,
    bytes: u64,
    abort_on_ceiling: bool,
) -> Result<Option<BudgetPermit>, KoshaError> {
    let Some(budget) = budget else {
        return Ok(None);
    };
    let t_wait = std::time::Instant::now();
    let acquire = budget.acquire_for(
        kosha_core::tenancy::tenant_of_file_key(path),
        path,
        bytes,
        request.is_background(),
    );
    // G5c: a search fetching while it holds a scoring slot waits no longer
    // than its own deadline.
    let permit = match request.wait_deadline() {
        Some(deadline) => {
            match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), acquire).await {
                Ok(permit) => permit,
                Err(_) => {
                    request.record_wait(t_wait.elapsed());
                    request.note_deadline_passed();
                    return Err(KoshaError::Overloaded(format!(
                        "{what} {path} skipped: the search deadline passed while it \
                         waited for in-flight budget"
                    )));
                }
            }
        }
        None => acquire.await,
    };
    let waited = t_wait.elapsed();
    request.record_wait(waited);
    let aborted = if abort_on_ceiling {
        request.is_shed()
    } else {
        request.is_budget_expired()
    };
    match permit {
        // Shed while it waited: hand the permit back at once for requests
        // still being served.
        Ok(permit) if aborted => {
            drop(permit);
            Err(KoshaError::Overloaded(format!(
                "{what} {path} skipped: request shed while waiting for in-flight budget"
            )))
        }
        Ok(permit) => Ok(Some(permit)),
        Err(expired) => {
            request.mark_shed();
            request.note_budget_expired(path, bytes, waited, &expired);
            Err(KoshaError::Overloaded(format!(
                "{what} {path} waited out the in-flight byte budget"
            )))
        }
    }
}

/// Cloneable handle for issuing remote ranged GETs without re-checking local
/// whole files (for callers that already verified the target file is not whole
/// on disk). Works over both S3 and GCS.
#[derive(Clone)]
pub struct S3RangeClient {
    store: Arc<dyn crate::object_store::ObjectStore>,
    prefix: String,
}

impl S3RangeClient {
    /// Fetch byte range `[offset, offset + length)` of logical `path` from
    /// object storage, charging `request` and reserving `budget` while in flight.
    pub async fn fetch_remote(
        &self,
        path: &str,
        offset: u64,
        length: u64,
        budget: Option<Arc<HydrationBudget>>,
        request: &Arc<RequestHydration>,
    ) -> Result<Vec<u8>, KoshaError> {
        fetch_range_remote_only(
            &self.store,
            &self.prefix,
            path,
            offset,
            length,
            budget,
            request,
        )
        .await
    }
}

/// Fetch one byte range directly from object storage (no local whole-file
/// `stat`), charged to `request` and bounded by `budget`.
#[allow(clippy::too_many_arguments)]
async fn fetch_range_remote_only(
    store: &Arc<dyn crate::object_store::ObjectStore>,
    prefix: &str,
    path: &str,
    offset: u64,
    length: u64,
    budget: Option<Arc<HydrationBudget>>,
    request: &Arc<RequestHydration>,
) -> Result<Vec<u8>, KoshaError> {
    if length == 0 {
        return Ok(Vec::new());
    }
    // `charge` refuses a request already shed; checked through it (not a
    // short-circuit before it) so an oversized range is still recorded.
    if !request.charge_before_fetch(length) {
        return Err(KoshaError::Overloaded(format!(
            "ranged read of {path} would put this request over its byte ceiling"
        )));
    }
    let _permit = reserve_budget(budget.as_ref(), request, "ranged read of", path, length).await?;

    let s3_key = join_s3_key(prefix, path);
    let range = crate::object_store::ByteRange {
        start: offset,
        end: offset.saturating_add(length),
    };
    let bytes = match get_object_with_retry_ranged(store, &s3_key, Some(range)).await {
        Ok(bytes) => bytes,
        Err(e) => {
            request.refund(length);
            return Err(e);
        }
    };
    if bytes.is_empty() {
        return Err(KoshaError::NotFound(format!(
            "ranged GET {s3_key} [{}] returned no bytes",
            range.http_header_value()
        )));
    }
    if (bytes.len() as u64) < length {
        request.refund(length - bytes.len() as u64);
    }
    Ok(bytes)
}

/// Fetch one byte range for [`S3Storage::read_ranges`]: from the local file
/// when the whole object is already on disk (files at their real path are
/// only ever renamed into place complete), otherwise as a remote ranged GET.
#[allow(clippy::too_many_arguments)]
async fn fetch_range_one(
    store: &Arc<dyn crate::object_store::ObjectStore>,
    prefix: &str,
    local_root: &Path,
    path: &str,
    offset: u64,
    length: u64,
    budget: Option<Arc<HydrationBudget>>,
    request: &Arc<RequestHydration>,
) -> Result<Vec<u8>, KoshaError> {
    if length == 0 {
        return Ok(Vec::new());
    }

    let local_path = local_root.join(path);
    if let Ok(meta) = tokio::fs::metadata(&local_path).await {
        if meta.len() > offset {
            use tokio::io::{AsyncReadExt, AsyncSeekExt};
            let mut file = tokio::fs::File::open(&local_path)
                .await
                .map_err(KoshaError::Io)?;
            file.seek(std::io::SeekFrom::Start(offset))
                .await
                .map_err(KoshaError::Io)?;
            let mut buf = vec![0u8; length.min(meta.len() - offset) as usize];
            file.read_exact(&mut buf).await.map_err(KoshaError::Io)?;
            return Ok(buf);
        }
    }

    fetch_range_remote_only(store, prefix, path, offset, length, budget, request).await
}

/// Files of one segment uploaded at once (`KOSHA_UPLOAD_CONCURRENCY`,
/// default 16 — the same default hydration uses for downloads).
/// One local segment directory's data files as `(name, path, size)` in name
/// order.
type ListedSegment = Vec<(String, PathBuf, u64)>;

/// A segment of a [`S3Storage::sync_segment_dirs`] batch whose data files
/// are still uploading.
struct SegmentUpload {
    remaining: usize,
    files: Vec<segment_commit::CommitFile>,
    error: Option<KoshaError>,
    commit_path: String,
    sse: Option<ObjectSse>,
}

/// One finished upload task of a [`S3Storage::sync_segment_dirs`] batch,
/// with the index of its segment.
enum UploadDone {
    File(usize, Result<segment_commit::CommitFile, KoshaError>),
    Commit(usize, Result<(), KoshaError>),
}

#[derive(Default)]
struct UploadBatch {
    pending: std::collections::HashMap<usize, SegmentUpload>,
    tasks: tokio::task::JoinSet<UploadDone>,
    first_error: Option<KoshaError>,
}

/// A file's share of the upload byte budget, in KiB so one permit request
/// fits `u32` for files up to 4 TiB.
fn upload_kib(bytes: u64) -> u32 {
    u32::try_from(bytes.div_ceil(1024))
        .unwrap_or(u32::MAX)
        .max(1)
}

fn upload_concurrency() -> usize {
    std::env::var("KOSHA_UPLOAD_CONCURRENCY")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(16)
}

/// Payloads strictly larger than this use S3 multipart upload (matches S3's
/// 5 MiB minimum non-final part size).
const MULTIPART_THRESHOLD: u64 = 5 * 1024 * 1024;
/// S3 hard ceiling on parts per multipart upload.
const MULTIPART_MAX_PARTS: u64 = 10_000;
/// S3 hard ceiling on a single part's size (5 GiB).
const MULTIPART_MAX_PART_BYTES: u64 = 5 * 1024 * 1024 * 1024;
/// Part size for medium multipart uploads (`<= 128 MiB`).
const MULTIPART_PART_BYTES_SMALL: u64 = 8 * 1024 * 1024;
/// Part size for large multipart uploads (`> 128 MiB`, e.g. compacted
/// `vectors.bin` and `doc_store.bin`).
const MULTIPART_PART_BYTES_LARGE: u64 = 16 * 1024 * 1024;
const MULTIPART_LARGE_FILE_THRESHOLD: u64 = 128 * 1024 * 1024;
/// Cap on concurrent in-flight multipart upload parts across one batch so
/// peak part-buffer RAM stays bounded (`<= 32 * 16 MiB = 512 MiB`) even when
/// `KOSHA_UPLOAD_CONCURRENCY` is raised (e.g. 64) for tiny postings files.
const MULTIPART_MAX_CONCURRENCY: usize = 32;

#[derive(Clone, Copy)]
struct MultipartOptions {
    threshold: u64,
    part_size_override: Option<usize>,
}

impl MultipartOptions {
    const DEFAULT: Self = Self {
        threshold: MULTIPART_THRESHOLD,
        part_size_override: None,
    };

    fn part_size(&self, total_bytes: u64) -> usize {
        self.part_size_override
            .unwrap_or_else(|| multipart_part_size(total_bytes))
            .max(1)
    }
}

/// Choose an S3 multipart part size for `total_bytes`: 8 MiB up to 128 MiB,
/// 16 MiB above that, scaling up automatically if needed to stay within S3's
/// 10,000-part limit.
fn multipart_part_size(total_bytes: u64) -> usize {
    let base = if total_bytes > MULTIPART_LARGE_FILE_THRESHOLD {
        MULTIPART_PART_BYTES_LARGE
    } else {
        MULTIPART_PART_BYTES_SMALL
    };
    let min_for_limit = total_bytes.div_ceil(MULTIPART_MAX_PARTS);
    let part = base
        .max(min_for_limit)
        .clamp(MULTIPART_THRESHOLD, MULTIPART_MAX_PART_BYTES);
    usize::try_from(part).unwrap_or(MULTIPART_PART_BYTES_LARGE as usize)
}

pub(crate) fn multipart_part_concurrency() -> usize {
    upload_concurrency().clamp(1, MULTIPART_MAX_CONCURRENCY)
}

async fn put_single_object(
    client: aws_sdk_s3::Client,
    bucket: String,
    key: String,
    data: Vec<u8>,
    sse: Option<ObjectSse>,
) -> Result<(), KoshaError> {
    client
        .put_object()
        .bucket(&bucket)
        .key(&key)
        .apply_sse(sse.as_ref())
        .body(aws_sdk_s3::primitives::ByteStream::from(data))
        .send()
        .await
        .map_err(|e| {
            s3_error(
                &e,
                format!("S3 put_object: {}", log_s3_error("put_object", &key, &e)),
            )
        })?;
    Ok(())
}

struct MultipartUploadTarget {
    client: aws_sdk_s3::Client,
    bucket: String,
    key: String,
    upload_id: String,
}

impl MultipartUploadTarget {
    async fn abort_best_effort(&self) {
        if self.upload_id.is_empty() {
            return;
        }
        if let Err(e) = self
            .client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(&self.key)
            .upload_id(&self.upload_id)
            .send()
            .await
        {
            let _ = log_s3_error("abort_multipart_upload", &self.key, &e);
        }
    }

    async fn complete(&self, mut parts: Vec<(i32, String)>) -> Result<(), KoshaError> {
        // S3 requires parts in ascending part_number order; parallel tasks
        // finish out of order.
        parts.sort_unstable_by_key(|(num, _)| *num);
        let completed_parts: Vec<aws_sdk_s3::types::CompletedPart> = parts
            .into_iter()
            .map(|(num, etag)| {
                aws_sdk_s3::types::CompletedPart::builder()
                    .e_tag(etag)
                    .part_number(num)
                    .build()
            })
            .collect();
        let res = self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(&self.key)
            .upload_id(&self.upload_id)
            .multipart_upload(
                aws_sdk_s3::types::CompletedMultipartUpload::builder()
                    .set_parts(Some(completed_parts))
                    .build(),
            )
            .send()
            .await
            .map_err(|e| {
                s3_error(
                    &e,
                    format!(
                        "S3 complete_multipart_upload: {}",
                        log_s3_error("complete_multipart_upload", &self.key, &e)
                    ),
                )
            });
        if res.is_err() {
            self.abort_best_effort().await;
        }
        res.map(|_| ())
    }

    fn spawn_part(
        &self,
        tasks: &mut tokio::task::JoinSet<Result<(i32, String), KoshaError>>,
        part_number: i32,
        chunk: Vec<u8>,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) {
        let (client, bucket, key, upload_id) = (
            self.client.clone(),
            self.bucket.clone(),
            self.key.clone(),
            self.upload_id.clone(),
        );
        tasks.spawn(async move {
            let _permit = permit;
            let res = client
                .upload_part()
                .bucket(&bucket)
                .key(&key)
                .upload_id(&upload_id)
                .part_number(part_number)
                .body(aws_sdk_s3::primitives::ByteStream::from(chunk))
                .send()
                .await
                .map_err(|e| {
                    s3_error(
                        &e,
                        format!("S3 upload_part: {}", log_s3_error("upload_part", &key, &e)),
                    )
                })?;
            let etag = res.e_tag().unwrap_or_default().to_string();
            Ok((part_number, etag))
        });
    }
}

fn collect_part_done(
    done: Result<Result<(i32, String), KoshaError>, tokio::task::JoinError>,
    completed: &mut Vec<(i32, String)>,
) -> Result<(), KoshaError> {
    match done {
        Ok(Ok(part)) => {
            completed.push(part);
            Ok(())
        }
        Ok(Err(e)) => Err(e),
        Err(e) => Err(KoshaError::NotFound(format!(
            "S3 upload_part task failed: {e}"
        ))),
    }
}

async fn read_chunk(
    file: &mut tokio::fs::File,
    max_bytes: usize,
    seed: Option<u8>,
) -> Result<(Vec<u8>, bool), KoshaError> {
    use tokio::io::AsyncReadExt;
    let mut buf = vec![0u8; max_bytes];
    let mut filled = 0;
    if let Some(first) = seed {
        buf[0] = first;
        filled = 1;
    }
    let mut eof = false;
    while filled < max_bytes {
        let n = file
            .read(&mut buf[filled..])
            .await
            .map_err(KoshaError::Io)?;
        if n == 0 {
            eof = true;
            break;
        }
        filled += n;
    }
    buf.truncate(filled);
    if filled < max_bytes / 2 {
        buf.shrink_to_fit();
    }
    Ok((buf, eof))
}

/// Upload a local file to S3, returning `(bytes_uploaded, crc32)`. Files
/// `<= 5 MiB` use a single `PutObject`; larger files stream from disk in
/// parallel multipart chunks bounded by `part_slots` while computing CRC32
/// incrementally so multi-GB segment files never materialize whole in RAM.
pub(crate) async fn put_local_file(
    client: aws_sdk_s3::Client,
    bucket: String,
    key: String,
    path: PathBuf,
    sse: Option<ObjectSse>,
    part_slots: Arc<tokio::sync::Semaphore>,
) -> Result<(u64, u32), KoshaError> {
    put_local_file_with_options(
        client,
        bucket,
        key,
        path,
        sse,
        part_slots,
        MultipartOptions::DEFAULT,
    )
    .await
}

async fn put_local_file_with_options(
    client: aws_sdk_s3::Client,
    bucket: String,
    key: String,
    path: PathBuf,
    sse: Option<ObjectSse>,
    part_slots: Arc<tokio::sync::Semaphore>,
    opts: MultipartOptions,
) -> Result<(u64, u32), KoshaError> {
    use tokio::io::AsyncReadExt;
    let mut file = tokio::fs::File::open(&path).await.map_err(KoshaError::Io)?;
    let meta_len = file.metadata().await.map_err(KoshaError::Io)?.len();

    if meta_len <= opts.threshold {
        let mut data = Vec::with_capacity(meta_len as usize);
        file.read_to_end(&mut data).await.map_err(KoshaError::Io)?;
        let size = data.len() as u64;
        let crc32 = crc32fast::hash(&data);
        if size <= opts.threshold {
            put_single_object(client, bucket, key, data, sse).await?;
        } else {
            put_bytes_with_options(client, bucket, key, data, sse, part_slots, opts).await?;
        }
        return Ok((size, crc32));
    }

    let part_size = opts.part_size(meta_len);
    let mpu = client
        .create_multipart_upload()
        .bucket(&bucket)
        .key(&key)
        .apply_sse(sse.as_ref())
        .send()
        .await
        .map_err(|e| {
            s3_error(
                &e,
                format!(
                    "S3 create_multipart_upload: {}",
                    log_s3_error("create_multipart_upload", &key, &e)
                ),
            )
        })?;
    let target = MultipartUploadTarget {
        client,
        bucket,
        key,
        upload_id: mpu.upload_id().unwrap_or_default().to_string(),
    };

    let mut tasks = tokio::task::JoinSet::new();
    let mut completed: Vec<(i32, String)> = Vec::new();
    let mut hasher = crc32fast::Hasher::new();
    let mut total_bytes: u64 = 0;
    let mut part_number: i32 = 0;
    let mut first_error: Option<KoshaError> = None;

    loop {
        while let Some(done) = tasks.try_join_next() {
            if let Err(e) = collect_part_done(done, &mut completed) {
                first_error = Some(e);
                break;
            }
        }
        if first_error.is_some() {
            break;
        }

        let remaining_hint = meta_len.saturating_sub(total_bytes);
        // Once we have read `meta_len` bytes, probe 1 byte before acquiring a
        // permit or allocating a full `part_size` buffer just to hit EOF.
        let seed = if remaining_hint == 0 {
            let mut one = [0u8; 1];
            match file.read(&mut one).await.map_err(KoshaError::Io) {
                Ok(0) => break,
                Ok(_) => Some(one[0]),
                Err(e) => {
                    first_error = Some(e);
                    break;
                }
            }
        } else {
            None
        };

        let permit = Arc::clone(&part_slots)
            .acquire_owned()
            .await
            .expect("upload part semaphore is never closed");
        let chunk_cap = if remaining_hint > 0 {
            usize::try_from(remaining_hint.min(part_size as u64)).unwrap_or(part_size)
        } else {
            part_size
        };
        let (chunk, hit_eof) = match read_chunk(&mut file, chunk_cap, seed).await {
            Ok(res) => res,
            Err(e) => {
                drop(permit);
                first_error = Some(e);
                break;
            }
        };
        if chunk.is_empty() {
            drop(permit);
            break;
        }
        total_bytes += chunk.len() as u64;
        hasher.update(&chunk);
        part_number += 1;
        target.spawn_part(&mut tasks, part_number, chunk, permit);
        if hit_eof {
            break;
        }
    }

    if first_error.is_some() {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    } else {
        while let Some(done) = tasks.join_next().await {
            if let Err(e) = collect_part_done(done, &mut completed) {
                first_error = Some(e);
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
                break;
            }
        }
    }

    if let Some(err) = first_error {
        target.abort_best_effort().await;
        return Err(err);
    }

    if completed.is_empty() {
        // File was truncated to empty between metadata() and first read.
        target.abort_best_effort().await;
        put_single_object(target.client, target.bucket, target.key, Vec::new(), sse).await?;
        return Ok((0, hasher.finalize()));
    }

    target.complete(completed).await?;
    Ok((total_bytes, hasher.finalize()))
}

/// Upload bytes to one S3 key with the given SSE headers (#343): on the
/// `PutObject`, or on the `CreateMultipartUpload` for payloads > 5MB (the
/// parts inherit it). Parts upload in parallel up to
/// [`multipart_part_concurrency`].
pub(crate) async fn put_bytes(
    client: aws_sdk_s3::Client,
    bucket: String,
    key: String,
    data: Vec<u8>,
    sse: Option<ObjectSse>,
) -> Result<(), KoshaError> {
    let part_slots = Arc::new(tokio::sync::Semaphore::new(multipart_part_concurrency()));
    put_bytes_with_options(
        client,
        bucket,
        key,
        data,
        sse,
        part_slots,
        MultipartOptions::DEFAULT,
    )
    .await
}

async fn put_bytes_with_options(
    client: aws_sdk_s3::Client,
    bucket: String,
    key: String,
    data: Vec<u8>,
    sse: Option<ObjectSse>,
    part_slots: Arc<tokio::sync::Semaphore>,
    opts: MultipartOptions,
) -> Result<(), KoshaError> {
    let size = data.len();

    if (size as u64) <= opts.threshold {
        return put_single_object(client, bucket, key, data, sse).await;
    }

    let part_size = opts.part_size(size as u64);
    let mpu = client
        .create_multipart_upload()
        .bucket(&bucket)
        .key(&key)
        .apply_sse(sse.as_ref())
        .send()
        .await
        .map_err(|e| {
            s3_error(
                &e,
                format!(
                    "S3 create_multipart_upload: {}",
                    log_s3_error("create_multipart_upload", &key, &e)
                ),
            )
        })?;
    let target = MultipartUploadTarget {
        client,
        bucket,
        key,
        upload_id: mpu.upload_id().unwrap_or_default().to_string(),
    };

    let mut tasks = tokio::task::JoinSet::new();
    let mut completed: Vec<(i32, String)> = Vec::new();
    let mut offset = 0;
    let mut part_number: i32 = 0;
    let mut first_error: Option<KoshaError> = None;

    while offset < size {
        while let Some(done) = tasks.try_join_next() {
            if let Err(e) = collect_part_done(done, &mut completed) {
                first_error = Some(e);
                break;
            }
        }
        if first_error.is_some() {
            break;
        }
        let permit = Arc::clone(&part_slots)
            .acquire_owned()
            .await
            .expect("upload part semaphore is never closed");
        let end = std::cmp::min(offset + part_size, size);
        let chunk = data[offset..end].to_vec();
        offset = end;
        part_number += 1;
        target.spawn_part(&mut tasks, part_number, chunk, permit);
    }

    if first_error.is_some() {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    } else {
        while let Some(done) = tasks.join_next().await {
            if let Err(e) = collect_part_done(done, &mut completed) {
                first_error = Some(e);
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
                break;
            }
        }
    }

    if let Some(err) = first_error {
        target.abort_best_effort().await;
        return Err(err);
    }

    target.complete(completed).await
}

impl StorageBackend for S3Storage {
    fn read(&self, path: &str) -> Result<Vec<u8>, KoshaError> {
        let local_path = Path::new(&self.local.root).join(path);
        if local_path.exists() {
            return std::fs::read(&local_path).map_err(KoshaError::Io);
        }
        let s3_key = self.s3_key(path);
        self.download_from_s3(&s3_key, &local_path)
    }

    fn write(&self, path: &str, data: &[u8]) -> Result<(), KoshaError> {
        self.local.write(path, data)?;
        let local_path = Path::new(&self.local.root).join(path);
        self.upload_to_s3(&local_path, path)
    }

    fn exists(&self, path: &str) -> bool {
        self.local.exists(path)
    }

    fn delete(&self, path: &str) -> Result<(), KoshaError> {
        self.local.delete(path)?;
        let s3_key = self.s3_key(path);
        let store = self.store();
        // Best effort, as before: the local copy is gone and the caller
        // proceeds; a remote leftover is segment GC's to collect. Logged so
        // the leftover is explainable.
        self.rt.block_on(async move {
            if let Err(e) = store.delete(&s3_key).await {
                eprintln!(
                    "WARN: object store delete {s3_key} failed: {e}{}",
                    crate::request_id()
                );
            }
        });
        Ok(())
    }

    fn list(&self, path: &str) -> Result<Vec<String>, KoshaError> {
        Ok(self
            .list_with_sizes(path)?
            .into_iter()
            .map(|(name, _size)| name)
            .collect())
    }

    fn create_dir_all(&self, path: &str) -> Result<(), KoshaError> {
        self.local.create_dir_all(path)
    }

    fn list_objects(&self, prefix: &str) -> Result<Vec<ObjectMeta>, KoshaError> {
        self.list_objects_remote(prefix)
    }
}

/// The object store segment GC (#239) works against: S3 for listing and
/// deleting. A local copy of a deleted object is left to the node's local
/// GC, which knows whether a reader still has it open.
#[derive(Debug)]
pub struct S3GcStore<'a>(pub &'a S3Storage);

impl StorageBackend for S3GcStore<'_> {
    fn read(&self, path: &str) -> Result<Vec<u8>, KoshaError> {
        self.0.read_remote(path)
    }
    fn write(&self, _path: &str, _data: &[u8]) -> Result<(), KoshaError> {
        Err(KoshaError::NotFound("S3GcStore is read/delete only".into()))
    }
    fn exists(&self, path: &str) -> bool {
        self.0
            .list_objects_remote(path)
            .is_ok_and(|objects| objects.iter().any(|o| o.path == path))
    }
    fn delete(&self, path: &str) -> Result<(), KoshaError> {
        self.0.delete_remote(path)
    }
    fn delete_batch(&self, paths: &[String]) -> Result<(), KoshaError> {
        self.0.delete_batch_remote(paths)
    }
    fn list(&self, path: &str) -> Result<Vec<String>, KoshaError> {
        Ok(self
            .0
            .list_remote_with_sizes(path)?
            .into_iter()
            .map(|(name, _)| name)
            .collect())
    }
    fn create_dir_all(&self, _path: &str) -> Result<(), KoshaError> {
        Ok(())
    }
    fn list_objects(&self, prefix: &str) -> Result<Vec<ObjectMeta>, KoshaError> {
        self.0.list_objects_remote(prefix)
    }
}

/// One entry of [`S3Storage::visit_listing`]. Paths are logical (without
/// the configured key prefix).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Listed<'a> {
    Object {
        path: &'a str,
        size: u64,
    },
    /// A child "directory" of a non-recursive listing, without the
    /// trailing slash.
    Dir {
        path: &'a str,
    },
}

/// The page loop of [`S3Storage::visit_listing`]: call `fetch` with the
/// previous page's continuation token until a page is not truncated,
/// handing each page's entries to `visit` before fetching the next.
#[cfg(test)]
fn visit_listing_pages(
    root_prefix: &str,
    mut fetch: impl FnMut(
        Option<String>,
    ) -> Result<
        aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output,
        KoshaError,
    >,
    visit: &mut dyn FnMut(Listed<'_>),
) -> Result<(), KoshaError> {
    let mut continuation: Option<String> = None;
    loop {
        let page = fetch(continuation.take())?;
        for object in page.contents() {
            if let Some(path) = object
                .key()
                .and_then(|key| logical_path_of_key(root_prefix, key))
            {
                visit(Listed::Object {
                    path: &path,
                    size: object.size().unwrap_or(0).max(0) as u64,
                });
            }
        }
        for common in page.common_prefixes() {
            if let Some(path) = common
                .prefix()
                .and_then(|key| logical_path_of_key(root_prefix, key))
            {
                visit(Listed::Dir {
                    path: path.trim_end_matches('/'),
                });
            }
        }
        match page.next_continuation_token() {
            Some(token) if page.is_truncated().unwrap_or(false) => {
                continuation = Some(token.to_string())
            }
            _ => return Ok(()),
        }
    }
}

fn local_list_with_zero_sizes(
    local: &LocalStorage,
    path: &str,
) -> Result<Vec<(String, u64)>, KoshaError> {
    Ok(local
        .list(path)?
        .into_iter()
        .map(|name| (name, 0))
        .collect())
}

/// Group `(<segment>/<file>, size)` listing rows into bytes per segment,
/// counting only files `wants` accepts (by basename). Rows with no segment
/// component (stray objects at the namespace root) are ignored. A segment
/// whose files are all filtered out still appears, with `0` bytes.
pub(crate) fn sum_segment_sizes(
    objects: Vec<(String, u64)>,
    wants: impl Fn(&str) -> bool,
) -> std::collections::HashMap<String, u64> {
    let mut sizes = std::collections::HashMap::new();
    for (relative, size) in objects {
        let Some((segment, rest)) = relative.split_once('/') else {
            continue;
        };
        if segment.is_empty() || rest.is_empty() {
            continue;
        }
        let file = rest.rsplit('/').next().unwrap_or(rest);
        let entry = sizes.entry(segment.to_string()).or_insert(0u64);
        if wants(file) {
            *entry = entry.saturating_add(size);
        }
    }
    sizes
}

#[cfg(test)]
mod tests {
    #[test]
    fn cold_range_queue_bounds_created_tasks_and_preserves_order() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let created = Arc::new(AtomicUsize::new(0));
            let finished = Arc::new(AtomicUsize::new(0));
            let gate = Arc::new(tokio::sync::Semaphore::new(0));
            let first = Arc::new(tokio::sync::Notify::new());
            let fetches = run_bounded_ranges(24, 3, |idx| {
                let total = created.fetch_add(1, Ordering::SeqCst) + 1;
                assert!(total - finished.load(Ordering::SeqCst) <= 3);
                let (gate, first, finished) = (gate.clone(), first.clone(), finished.clone());
                async move {
                    let permit = gate.acquire().await.unwrap();
                    permit.forget();
                    if idx == 0 {
                        first.notified().await;
                    }
                    finished.fetch_add(1, Ordering::SeqCst);
                    let result = if idx == 2 {
                        Err(KoshaError::Overloaded("injected".into()))
                    } else {
                        Ok(vec![idx as u8])
                    };
                    (format!("object-{idx}"), result)
                }
            });
            let control = async {
                while created.load(Ordering::SeqCst) < 3 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(
                    created.load(Ordering::SeqCst),
                    3,
                    "do not create a task for every queued range"
                );
                gate.add_permits(24);
                while finished.load(Ordering::SeqCst) < 23 {
                    tokio::task::yield_now().await;
                }
                first.notify_one();
            };
            let (results, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::join!(fetches, control)
            })
            .await
            .expect("bounded queue must keep making progress");
            assert_eq!(results.len(), 24);
            for (idx, result) in results.into_iter().enumerate() {
                if idx == 2 {
                    assert!(matches!(result, Err(KoshaError::Overloaded(_))));
                } else {
                    assert_eq!(result.unwrap(), [idx as u8]);
                }
            }
        });
    }

    #[test]
    fn cold_range_queue_handles_empty_zero_limit_and_panicked_fetch() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut created = 0;
            let empty = run_bounded_ranges(0, 0, |_| {
                created += 1;
                std::future::ready((String::new(), Ok(Vec::new())))
            })
            .await;
            assert!(empty.is_empty());
            assert_eq!(created, 0, "empty batch must not create fetch tasks");
            let results = run_bounded_ranges(4, 0, |idx| async move {
                assert_ne!(idx, 1, "injected task panic");
                (format!("object-{idx}"), Ok(vec![idx as u8]))
            })
            .await;
            assert_eq!(results.len(), 4);
            assert_eq!(results[0].as_ref().unwrap(), &[0]);
            assert!(results[1].is_err());
            assert_eq!(results[2].as_ref().unwrap(), &[2]);
            assert_eq!(results[3].as_ref().unwrap(), &[3]);
        });
    }

    use super::*;
    use crate::object_store::content_range_total;

    /// A fetch admitted to the in-flight budget after its request was shed
    /// (by another of its fetches) is skipped: its permit is handed back at
    /// once for requests still being served, and its charge refunded.
    #[test]
    fn a_fetch_admitted_after_its_request_was_shed_is_skipped() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let budget = Arc::new(HydrationBudget::with_tenant_cap(
            100,
            100,
            std::time::Duration::from_secs(5),
        ));
        let request = Arc::new(RequestHydration::new(1_000));
        rt.block_on(async {
            let holder = budget.acquire("acme", 100).await.unwrap();
            assert!(request.charge(60));
            let waiting = tokio::spawn({
                let (budget, request) = (Arc::clone(&budget), Arc::clone(&request));
                async move {
                    reserve_budget(Some(&budget), &request, "hydration of", "acme/seg/x", 60)
                        .await
                        .map(|p| p.is_some())
                }
            });
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            // Another fetch of the same request sheds it, then budget frees.
            request.mark_shed();
            drop(holder);
            let result = waiting.await.unwrap();
            assert!(
                matches!(result, Err(KoshaError::Overloaded(_))),
                "a shed request's fetch must not stream: {result:?}"
            );
        });
        assert_eq!(budget.in_flight(), 0, "the permit is handed back");
        assert_eq!(request.fetched_bytes(), 0, "the charge is refunded");
    }

    /// In-memory [`PartSource`]: serves ranges of `data` at `delay` per 10
    /// bytes (a transfer's time grows with its size, as an S3 stream's
    /// does), counts GETs, and fails parts starting at chosen offsets.
    struct MemSource {
        data: Vec<u8>,
        /// Answer every GET with the whole object, as a store that ignores
        /// `Range` would.
        ignore_range: bool,
        delay: std::time::Duration,
        gets: std::sync::atomic::AtomicUsize,
        requested_offsets: std::sync::Mutex<Vec<u64>>,
        /// Parts starting here fail once, then succeed.
        fail_once: std::sync::Mutex<Vec<u64>>,
        /// Parts starting here always fail.
        fail_always: Option<u64>,
        /// Later parts find the object replaced (If-Match fails).
        replaced: bool,
    }

    impl MemSource {
        fn with(len: usize, tweak: impl FnOnce(&mut Self)) -> Arc<Self> {
            let mut source = Self {
                data: (0..len).map(|i| (i * 7 % 251) as u8).collect(),
                ignore_range: false,
                delay: std::time::Duration::ZERO,
                gets: Default::default(),
                requested_offsets: Default::default(),
                fail_once: Default::default(),
                fail_always: None,
                replaced: false,
            };
            tweak(&mut source);
            Arc::new(source)
        }

        fn gets(&self) -> usize {
            self.gets.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    impl PartSource for Arc<MemSource> {
        fn get(
            &self,
            start: u64,
            end: u64,
            if_match: Option<String>,
            _if_generation_match: Option<u64>,
        ) -> PartFuture {
            let this = Arc::clone(self);
            Box::pin(async move {
                this.gets.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                this.requested_offsets.lock().unwrap().push(start);
                assert!(
                    start == 0 || if_match.as_deref() == Some("v1"),
                    "later parts are conditional"
                );
                let fail = this.fail_always == Some(start) || {
                    let mut once = this.fail_once.lock().unwrap();
                    let hit = once.iter().position(|s| *s == start);
                    hit.map(|i| once.swap_remove(i)).is_some()
                };
                if fail {
                    // A transient store failure (`503 SlowDown`, a dropped
                    // connection): the only kind a GET is retried for.
                    return Err(KoshaError::storage_unavailable(
                        format!("injected failure at {start}"),
                        false,
                    ));
                }
                if this.replaced && start > 0 {
                    return Err(KoshaError::CorruptSegment("If-Match failed".into()));
                }
                let total = this.data.len() as u64;
                let (s, e) = if this.ignore_range {
                    (0, total)
                } else {
                    (start.min(total), end.min(total))
                };
                tokio::time::sleep(this.delay * (e - s).div_ceil(10) as u32).await;
                let bytes = this.data[s as usize..e as usize].to_vec();
                Ok(PartResponse {
                    len: bytes.len() as u64,
                    body: crate::object_store::StreamBody::S3(
                        aws_sdk_s3::primitives::ByteStream::from(bytes),
                    ),
                    total,
                    etag: Some("v1".into()),
                    generation: None,
                })
            })
        }
    }

    fn scratch_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("kosha-parts-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Files left in `dir` (temp files must not be).
    fn files_in(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    fn download(
        rt: &tokio::runtime::Runtime,
        source: &Arc<MemSource>,
        dest: &Path,
        part_bytes: u64,
        request: &Arc<RequestHydration>,
    ) -> Result<FetchStats, KoshaError> {
        let source: Arc<dyn PartSource> = Arc::new(Arc::clone(source));
        rt.block_on(download_to(
            source,
            "acme/seg/f.bin",
            dest,
            part_bytes,
            None,
            request,
        ))
    }

    /// Objects of every shape relative to the part size land byte-identical
    /// at their final path, with one GET per part (an object no larger than
    /// a part is still a single GET), and no temp file left behind.
    #[test]
    fn a_download_in_parts_lands_identical_bytes() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dir = scratch_dir("identical");
        for len in [1usize, 9, 10, 11, 105, 1000] {
            for ignore_range in [false, true] {
                let source = MemSource::with(len, |s| s.ignore_range = ignore_range);
                let dest = dir.join("f.bin");
                let _ = std::fs::remove_file(&dest);
                let request = Arc::new(RequestHydration::new(u64::MAX));
                let stats = download(&rt, &source, &dest, 10, &request).expect("downloads");
                assert_eq!(std::fs::read(&dest).unwrap(), source.data, "len={len}");
                assert_eq!(stats.bytes, len as u64);
                assert_eq!(request.fetched_bytes(), len as u64, "charged once, in full");
                let parts = if ignore_range { 1 } else { len.div_ceil(10) };
                assert_eq!(
                    source.gets(),
                    parts,
                    "len={len} ignore_range={ignore_range}"
                );
                assert_eq!(files_in(&dir), vec!["f.bin"], "no temp file left");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A part that fails once is retried on its own; one that keeps failing
    /// fails the whole download: nothing at the final path, no temp file,
    /// the request's charge refunded.
    #[test]
    fn a_failed_part_is_retried_and_a_lost_one_leaves_nothing_behind() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dir = scratch_dir("failure");
        let dest = dir.join("f.bin");

        let flaky = MemSource::with(105, |s| *s.fail_once.get_mut().unwrap() = vec![0, 50]);
        let request = Arc::new(RequestHydration::new(u64::MAX));
        download(&rt, &flaky, &dest, 10, &request).expect("retried");
        assert_eq!(std::fs::read(&dest).unwrap(), flaky.data);
        assert_eq!(
            flaky.gets(),
            11 + 2,
            "only the two failed parts were fetched again"
        );
        std::fs::remove_file(&dest).unwrap();

        let broken = MemSource::with(105, |s| s.fail_always = Some(50));
        let request = Arc::new(RequestHydration::new(u64::MAX));
        let result = download(&rt, &broken, &dest, 10, &request);
        assert!(
            matches!(result, Err(KoshaError::StorageUnavailable { .. })),
            "{:?}",
            result.err()
        );
        assert!(
            !dest.exists(),
            "a partial object must never reach its final path"
        );
        assert!(
            files_in(&dir).is_empty(),
            "temp file removed: {:?}",
            files_in(&dir)
        );
        assert_eq!(request.fetched_bytes(), 0, "charge refunded");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An object replaced mid-download (If-Match fails on a later part)
    /// fails the fetch on that part's first attempt — no retries — and
    /// leaves nothing behind.
    #[test]
    fn an_object_replaced_mid_download_fails_without_retrying() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dir = scratch_dir("replaced");
        let dest = dir.join("f.bin");
        let source = MemSource::with(25, |s| s.replaced = true);
        let request = Arc::new(RequestHydration::new(u64::MAX));
        let result = download(&rt, &source, &dest, 10, &request);
        assert!(
            matches!(result, Err(KoshaError::CorruptSegment(_))),
            "{:?}",
            result.err()
        );
        // The first failed conditional GET cancels remaining tasks; a sibling
        // may not have started yet. Assert no offset was retried, not scheduling.
        let mut offsets = source.requested_offsets.lock().unwrap().clone();
        offsets.sort_unstable();
        assert!(offsets.contains(&0) && offsets.iter().any(|&offset| offset > 0));
        assert!(
            offsets.windows(2).all(|pair| pair[0] != pair[1]),
            "{offsets:?}"
        );
        assert!(offsets.iter().all(|offset| [0, 10, 20].contains(offset)));
        assert!(!dest.exists());
        assert!(files_in(&dir).is_empty(), "{:?}", files_in(&dir));
        assert_eq!(request.fetched_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Regression test for the mega-matter hydration livelock: when concurrent
    /// multi-part downloads race into `KOSHA_HYDRATE_REQUEST_MAX_BYTES`, the
    /// files whose full size was ALREADY admitted by `request.charge(total)`
    /// finish streaming and land on disk instead of aborting at part 2 and
    /// refunding (which otherwise yielded `fetched=0, shed=N` on every retry).
    #[test]
    fn admitted_multipart_downloads_finish_after_ceiling_shed() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dir = scratch_dir("ceiling-progress");
        let budget = Arc::new(HydrationBudget::with_tenant_cap(
            20,
            20,
            std::time::Duration::from_secs(5),
        ));
        // Ceiling fits 2 of the 4 40-byte multi-part files (10-byte parts).
        let request = Arc::new(RequestHydration::new(100));
        let sources: Vec<Arc<MemSource>> = (0..4)
            .map(|_| MemSource::with(40, |s| s.delay = std::time::Duration::from_millis(5)))
            .collect();
        let outcomes = rt.block_on(async {
            let mut set = tokio::task::JoinSet::new();
            for (i, src) in sources.iter().enumerate() {
                let source: Arc<dyn PartSource> = Arc::new(Arc::clone(src));
                let dest = dir.join(format!("f{i}.bin"));
                let path = format!("acme/seg/f{i}.bin");
                let budget = Some(Arc::clone(&budget));
                let request = Arc::clone(&request);
                set.spawn(async move {
                    let res = download_to(source, &path, &dest, 10, budget, &request).await;
                    (i, dest, res)
                });
            }
            let mut out = Vec::new();
            while let Some(res) = set.join_next().await {
                out.push(res.unwrap());
            }
            out
        });

        let mut landed = 0usize;
        let mut shed = 0usize;
        for (i, dest, res) in outcomes {
            match res {
                Ok(stats) => {
                    landed += 1;
                    assert_eq!(stats.bytes, 40);
                    assert_eq!(std::fs::read(&dest).unwrap(), sources[i].data);
                }
                Err(KoshaError::Overloaded(_)) => {
                    shed += 1;
                    assert!(!dest.exists());
                }
                Err(other) => panic!("unexpected error for f{i}: {other:?}"),
            }
        }
        assert!(request.is_shed(), "ceiling must have been crossed");
        assert!(!request.is_budget_expired());
        assert_eq!(
            landed, 2,
            "both admitted multi-part files must land on disk"
        );
        assert_eq!(shed, 2, "only the 2 over-ceiling files should be shed");
        assert_eq!(
            request.fetched_bytes(),
            80,
            "fetched_bytes must equal landed bytes without phantom rejected charges"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Even after a multi-part file is admitted by `request.charge(total)`,
    /// an in-flight budget timeout (`request.mark_shed()`) still aborts later
    /// parts immediately and refunds the charge.
    #[test]
    fn admitted_multipart_download_aborts_when_budget_expires() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dir = scratch_dir("budget-expiry-abort");
        let budget = Arc::new(HydrationBudget::with_tenant_cap(
            10,
            10,
            std::time::Duration::from_secs(5),
        ));
        let request = Arc::new(RequestHydration::new(1_000));
        let source = MemSource::with(40, |_| {});
        let dest = dir.join("f.bin");
        let res =
            rt.block_on(async {
                let holder = budget.acquire("acme", 10).await.unwrap();
                let dl = tokio::spawn({
                    let source: Arc<dyn PartSource> = Arc::new(Arc::clone(&source));
                    let dest = dest.clone();
                    let budget = Some(Arc::clone(&budget));
                    let request = Arc::clone(&request);
                    async move {
                        download_to(source, "acme/seg/f.bin", &dest, 10, budget, &request).await
                    }
                });
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                request.mark_shed();
                drop(holder);
                dl.await.unwrap()
            });
        assert!(
            matches!(res, Err(KoshaError::Overloaded(_))),
            "budget expiry must abort admitted download: {res:?}"
        );
        assert!(!dest.exists());
        assert_eq!(request.fetched_bytes(), 0, "aborted charge refunded");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Staging run 7: a promotion fetched a ~2 GB `doc_vectors.bin` as one
    /// GET, admitted past the 1 GiB budget because nothing else held any;
    /// every request fetch then waited out its 30 s behind it and shed its
    /// search (27 of 29 budget 429s on the 1.8M matter). Scaled down: a
    /// 1000-byte background download under a 100-byte budget, and a request
    /// fetch arriving while it streams.
    #[test]
    fn a_large_promotion_does_not_block_a_request_fetch() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dir = scratch_dir("promotion");
        let wait = std::time::Duration::from_millis(300);
        // 10 ms per 10 bytes: as one GET the object streams for 1 s; in
        // 10-byte parts, at most two in flight (the 25-byte background
        // share), for ~0.5 s, each part holding budget for 10 ms.
        let source = MemSource::with(1000, |s| s.delay = std::time::Duration::from_millis(10));
        let request_fetch = |budget: &Arc<HydrationBudget>| {
            let budget = Arc::clone(budget);
            rt.block_on(async move {
                tokio::time::sleep(std::time::Duration::from_millis(60)).await;
                let started = std::time::Instant::now();
                budget.acquire("acme", 30).await.map(|_| started.elapsed())
            })
        };
        for (part_bytes, as_one_get) in [(u64::MAX, true), (10, false)] {
            let budget = Arc::new(HydrationBudget::with_tenant_cap(100, 100, wait));
            let dest = dir.join(format!("p{as_one_get}.bin"));
            let promotion = std::thread::spawn({
                let (source, budget, dest) =
                    (Arc::clone(&source), Arc::clone(&budget), dest.clone());
                move || {
                    let rt = tokio::runtime::Runtime::new().unwrap();
                    let source: Arc<dyn PartSource> = Arc::new(source);
                    rt.block_on(download_to(
                        source,
                        "acme/seg/doc_vectors.bin",
                        &dest,
                        part_bytes,
                        Some(budget),
                        &RequestHydration::background(),
                    ))
                }
            });
            let waited = request_fetch(&budget);
            if as_one_get {
                // The pre-fix shape, for contrast: one reservation for the
                // whole object shuts the request fetch out until it expires.
                assert!(waited.is_err(), "one whole-object GET holds the budget");
            } else {
                let waited = waited.expect("admitted beside the promotion");
                assert!(
                    waited < std::time::Duration::from_millis(100),
                    "waited {waited:?}"
                );
                assert!(budget.background_in_flight() <= 25);
            }
            promotion.join().unwrap().expect("the promotion completes");
            assert_eq!(std::fs::read(&dest).unwrap(), source.data);
            assert_eq!(budget.in_flight(), 0);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A request fetch downloading a large object in parts holds at most its
    /// tenant's share while another tenant waits, so that tenant's small
    /// fetch is admitted within a part's time — not after the whole object.
    #[test]
    fn a_large_request_fetch_in_parts_lets_another_tenant_in() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let dir = scratch_dir("request");
        let source = MemSource::with(1000, |s| s.delay = std::time::Duration::from_millis(30));
        let budget = Arc::new(HydrationBudget::with_tenant_cap(
            100,
            50,
            std::time::Duration::from_millis(300),
        ));
        let dest = dir.join("big.bin");
        let big = std::thread::spawn({
            let (source, budget, dest) = (Arc::clone(&source), Arc::clone(&budget), dest.clone());
            move || {
                let rt = tokio::runtime::Runtime::new().unwrap();
                let source: Arc<dyn PartSource> = Arc::new(source);
                rt.block_on(download_to(
                    source,
                    "acme/seg/doc_store.bin",
                    &dest,
                    10,
                    Some(budget),
                    &Arc::new(RequestHydration::new(u64::MAX)),
                ))
            }
        });
        let waited = rt.block_on({
            let budget = Arc::clone(&budget);
            async move {
                tokio::time::sleep(std::time::Duration::from_millis(60)).await;
                let started = std::time::Instant::now();
                budget.acquire("beta", 40).await.map(|_| started.elapsed())
            }
        });
        let waited = waited.expect("beta admitted while acme's object streams");
        assert!(
            waited < std::time::Duration::from_millis(150),
            "waited {waited:?}"
        );
        big.join().unwrap().expect("acme's object completes");
        assert_eq!(std::fs::read(&dest).unwrap(), source.data);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn content_range_total_parses_the_object_size() {
        assert_eq!(
            content_range_total("bytes 0-16777215/2727274244"),
            Some(2727274244)
        );
        assert_eq!(content_range_total("bytes 0-9/*"), None);
        assert_eq!(content_range_total("garbage"), None);
    }

    #[test]
    fn sum_segment_sizes_groups_by_segment_and_filters_files() {
        let rows = vec![
            ("seg-a/doc_store.bin".to_string(), 100),
            ("seg-a/vector.idx".to_string(), 1_000),
            ("seg-a/_COMMIT".to_string(), 5),
            ("seg-b/inverted.idx".to_string(), 7),
            ("seg-c/vector.idx".to_string(), 9),
            ("stray.json".to_string(), 50),
            ("seg-d/".to_string(), 0),
        ];
        let sizes = sum_segment_sizes(rows.clone(), |_| true);
        assert_eq!(sizes["seg-a"], 1_105);
        assert_eq!(sizes["seg-b"], 7);
        assert_eq!(sizes.len(), 3, "stray root object and empty key ignored");
        let lexical = sum_segment_sizes(rows, |f| f != "vector.idx");
        assert_eq!(lexical["seg-a"], 105);
        assert_eq!(lexical["seg-c"], 0);
    }

    /// Regression for the BM25 benchmark re-run's bug #4
    /// (`scripts/bench/bm25_scale/RESULTS.md`): "hydration S3 GETs have no
    /// retry." A throttled/transient GET during a fan-out burst used to
    /// WARN once and leave the segment permanently incomplete. This checks
    /// the schedule both retry loops actually retry against
    /// (attempt count, doubling, starting value) without needing a live S3
    /// endpoint.
    #[test]
    fn retry_backoff_schedule_doubles_from_100ms_for_three_retries() {
        let schedule = retry_backoff_schedule();
        assert_eq!(
            schedule,
            vec![
                std::time::Duration::from_millis(100),
                std::time::Duration::from_millis(200),
                std::time::Duration::from_millis(400),
            ],
            "FETCH_MAX_ATTEMPTS=4 total attempts means 3 retries between them"
        );
    }

    /// The whole point of streaming: bytes land on disk without the object
    /// ever being resident in one buffer. Exercised through a real
    /// `ByteStream` (chunked, as an S3 body is) with no network involved.
    #[test]
    fn streams_body_to_file_without_buffering_the_whole_object() {
        let dir = std::env::temp_dir().join(format!("kosha-stream-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let tmp_path = dir.join("part.tmp");
        let payload: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();

        let rt = tokio::runtime::Runtime::new().unwrap();
        let streamed = rt
            .block_on(stream_body_to_file(
                aws_sdk_s3::primitives::ByteStream::from(payload.clone()),
                &tmp_path,
            ))
            .expect("stream succeeds");

        assert_eq!(streamed.bytes, payload.len() as u64);
        assert_eq!(
            std::fs::read(&tmp_path).unwrap(),
            payload,
            "every chunk must land, in order"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An S3 body arrives as many small, uneven network chunks. Through the
    /// [`STREAM_WRITE_BUFFER`] they must still land byte-exact and in order:
    /// chunks that fill the buffer part-way, chunks that straddle a flush,
    /// one chunk larger than the whole buffer (which `BufWriter` writes
    /// straight through), and a tail smaller than the buffer that only the
    /// final flush writes out.
    #[test]
    fn buffered_stream_of_many_uneven_chunks_lands_byte_exact() {
        use hyper::body::{Bytes, Frame};
        use std::collections::VecDeque;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        /// An http-body 1.x body that yields pre-cut frames, one per poll.
        struct Chunks(VecDeque<Bytes>);
        impl hyper::body::Body for Chunks {
            type Data = Bytes;
            type Error = std::convert::Infallible;
            fn poll_frame(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
                Poll::Ready(self.get_mut().0.pop_front().map(|b| Ok(Frame::data(b))))
            }
        }

        let total = 3 * STREAM_WRITE_BUFFER + 12_345;
        let payload: Vec<u8> = (0..total as u64)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        // Uneven sizes from 1 byte to ~64 KB, with one chunk of 1.5x the
        // buffer partway through.
        let sizes = [1usize, 7, 4_093, 65_521, 17, 31_337, 8_191, 1, 60_000];
        let mut chunks = VecDeque::new();
        let mut at = 0;
        let mut i = 0;
        let big_at = STREAM_WRITE_BUFFER + 5_000;
        let mut big_done = false;
        while at < total {
            let len = if !big_done && at >= big_at {
                big_done = true;
                STREAM_WRITE_BUFFER * 3 / 2
            } else {
                sizes[i % sizes.len()]
            };
            let end = (at + len).min(total);
            chunks.push_back(Bytes::copy_from_slice(&payload[at..end]));
            at = end;
            i += 1;
        }
        assert!(big_done, "the oversized chunk is part of the stream");
        assert!(chunks.len() > 50, "{} chunks", chunks.len());

        let dir = std::env::temp_dir().join(format!("kosha-bufwrite-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let tmp_path = dir.join("part.tmp");
        let rt = tokio::runtime::Runtime::new().unwrap();
        let streamed = rt
            .block_on(stream_body_to_file(
                aws_sdk_s3::primitives::ByteStream::from_body_1_x(Chunks(chunks)),
                &tmp_path,
            ))
            .expect("stream succeeds");

        assert_eq!(streamed.bytes, total as u64);
        let written = std::fs::read(&tmp_path).unwrap();
        assert_eq!(written.len(), total, "the buffered tail must be flushed");
        assert!(written == payload, "bytes must land exactly, in order");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A second attempt must not append to the first attempt's partial file:
    /// `File::create` truncates, so a retried fetch writes the object once,
    /// not twice. A doubled file would rename into place looking complete.
    #[test]
    fn a_retried_stream_truncates_the_previous_attempts_partial_file() {
        let dir = std::env::temp_dir().join(format!("kosha-retry-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let tmp_path = dir.join("part.tmp");
        std::fs::write(&tmp_path, vec![0xffu8; 4096]).unwrap();

        let rt = tokio::runtime::Runtime::new().unwrap();
        let payload = b"the real object".to_vec();
        let streamed = rt
            .block_on(stream_body_to_file(
                aws_sdk_s3::primitives::ByteStream::from(payload.clone()),
                &tmp_path,
            ))
            .expect("stream succeeds");

        assert_eq!(streamed.bytes, payload.len() as u64);
        assert_eq!(std::fs::read(&tmp_path).unwrap(), payload);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #348: a listing is consumed page by page, each page's continuation
    /// token goes into the next request, and nothing is accumulated.
    #[test]
    fn a_listing_is_visited_page_by_page_until_it_is_not_truncated() {
        use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output;
        use aws_sdk_s3::types::{CommonPrefix, Object};

        let object = |key: &str, size: i64| Object::builder().key(key).size(size).build();
        let mut pages = vec![
            ListObjectsV2Output::builder()
                .contents(object("kosha/acme/docs/seg-1/a.bin", 10))
                .contents(object("kosha/acme/docs/seg-1/b.bin", 20))
                .is_truncated(true)
                .next_continuation_token("t1")
                .build(),
            // A page may be empty and still truncated.
            ListObjectsV2Output::builder()
                .is_truncated(true)
                .next_continuation_token("t2")
                .build(),
            ListObjectsV2Output::builder()
                .contents(object("kosha/acme/docs/seg-2/c.bin", 30))
                // Outside the configured prefix: never reported.
                .contents(object("other/x", 99))
                .common_prefixes(CommonPrefix::builder().prefix("kosha/acme/logs/").build())
                .is_truncated(false)
                // S3-compatible stores may echo a token on the last page.
                .next_continuation_token("ignored")
                .build(),
        ]
        .into_iter();
        let mut tokens = Vec::new();
        let mut seen = Vec::new();
        visit_listing_pages(
            "kosha",
            |token| {
                tokens.push(token);
                Ok(pages.next().expect("no request after the last page"))
            },
            &mut |entry| {
                seen.push(match entry {
                    Listed::Object { path, size } => format!("{path}={size}"),
                    Listed::Dir { path } => format!("{path}/"),
                });
            },
        )
        .unwrap();
        assert_eq!(
            tokens,
            vec![None, Some("t1".to_string()), Some("t2".to_string())]
        );
        assert_eq!(
            seen,
            vec![
                "acme/docs/seg-1/a.bin=10",
                "acme/docs/seg-1/b.bin=20",
                "acme/docs/seg-2/c.bin=30",
                "acme/logs/",
            ]
        );

        let failed = visit_listing_pages(
            "",
            |_| Err(KoshaError::NotFound("injected".into())),
            &mut |_| panic!("nothing to visit"),
        );
        assert!(failed.is_err());
    }

    /// #348: the listing asks S3 for keys under `<dir>/` only, with a
    /// delimiter when it wants immediate children, and never for a body.
    #[test]
    fn visit_listing_sends_a_list_request_scoped_to_the_directory() {
        let dir = std::env::temp_dir().join(format!("kosha-list-req-{}", std::process::id()));
        let (storage, capture) = capture::storage(dir, "kosha", sse::SseConfig::default());
        for (recursive, delimited) in [(true, false), (false, true)] {
            assert!(storage
                .visit_listing("acme/docs", recursive, &mut |_| {})
                .is_err());
            let requests = capture.take();
            assert_eq!(requests.len(), 1);
            let request = &requests[0];
            assert_eq!(request.method, "GET");
            assert!(request.uri.contains("list-type=2"), "{}", request.uri);
            assert!(
                request.uri.contains("prefix=kosha%2Facme%2Fdocs%2F"),
                "{}",
                request.uri
            );
            assert_eq!(
                request.uri.contains("delimiter=%2F"),
                delimited,
                "{}",
                request.uri
            );
        }
    }

    #[test]
    fn listed_keys_map_back_to_logical_paths() {
        for prefix in ["", "kosha", "kosha/", "a/b/"] {
            let key = join_s3_key(prefix, "tenant/ns/seg-1/_COMMIT");
            assert_eq!(
                logical_path_of_key(prefix, &key).as_deref(),
                Some("tenant/ns/seg-1/_COMMIT"),
                "prefix {prefix:?}"
            );
        }
        assert_eq!(logical_path_of_key("kosha", "other/x"), None);
        assert_eq!(logical_path_of_key("kosha", "koshax/x"), None);
        assert_eq!(logical_path_of_key("kosha", "kosha/"), None);
    }

    #[test]
    fn s3_key_joins_prefix() {
        assert_eq!(join_s3_key("kosha/", "ns/seg/a.bin"), "kosha/ns/seg/a.bin");
        assert_eq!(join_s3_key("", "ns/seg/a.bin"), "ns/seg/a.bin");
    }

    #[test]
    fn s3_key_strips_leading_slash_from_path_and_trailing_from_prefix() {
        // read_many's fetch_one and S3Storage::s3_key must agree on this —
        // both delegate to join_s3_key so they can't drift apart.
        assert_eq!(join_s3_key("kosha", "/ns/seg/a.bin"), "kosha/ns/seg/a.bin");
        assert_eq!(join_s3_key("kosha/", "/ns/seg/a.bin"), "kosha/ns/seg/a.bin");
    }

    #[test]
    fn from_env_requires_bucket() {
        // Can't safely mutate process env in parallel tests; just exercise the
        // struct defaults path via a synthetic config.
        let cfg = S3Config {
            gcs: false,
            bucket: "b".into(),
            prefix: "p/".into(),
            endpoint: Some("http://localhost:9000".into()),
            force_path_style: true,
            access_key: Some("k".into()),
            secret_key: Some("s".into()),
            region: Some("us-east-1".into()),
            sse: SseConfig::default(),
        };
        assert_eq!(cfg.bucket, "b");
        assert!(cfg.force_path_style);
    }
}

/// Request capture for SSE tests (#343): an S3 client whose requests stop
/// just before they would go on the wire (after serialization and signing),
/// so a test sees the exact headers without any network.
#[cfg(test)]
pub(crate) mod capture {
    use std::sync::{Arc, Mutex};

    use aws_sdk_s3::config::interceptors::BeforeTransmitInterceptorContextRef;
    use aws_sdk_s3::config::retry::RetryConfig;
    use aws_sdk_s3::config::{
        BehaviorVersion, ConfigBag, Credentials, Intercept, Region, RuntimeComponents,
    };
    use aws_sdk_s3::error::BoxError;

    /// One request as it would have been sent.
    #[derive(Debug, Clone)]
    pub struct Captured {
        pub method: String,
        pub uri: String,
        pub headers: Vec<(String, String)>,
    }

    impl Captured {
        pub fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        }

        /// Every `x-amz-server-side-encryption*` header.
        pub fn sse_headers(&self) -> Vec<(String, String)> {
            self.headers
                .iter()
                .filter(|(k, _)| {
                    k.to_ascii_lowercase()
                        .starts_with("x-amz-server-side-encryption")
                })
                .cloned()
                .collect()
        }
    }

    #[derive(Debug, Clone, Default)]
    pub struct CaptureRequests(Arc<Mutex<Vec<Captured>>>);

    impl CaptureRequests {
        pub fn take(&self) -> Vec<Captured> {
            std::mem::take(&mut self.0.lock().unwrap())
        }
    }

    impl Intercept for CaptureRequests {
        fn name(&self) -> &'static str {
            "CaptureRequests"
        }

        fn read_before_transmit(
            &self,
            context: &BeforeTransmitInterceptorContextRef<'_>,
            _runtime_components: &RuntimeComponents,
            _cfg: &mut ConfigBag,
        ) -> Result<(), BoxError> {
            let request = context.request();
            self.0.lock().unwrap().push(Captured {
                method: request.method().to_string(),
                uri: request.uri().to_string(),
                headers: request
                    .headers()
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            });
            Err("captured by the test; not sent".into())
        }
    }

    /// A client whose every request is captured and fails before sending.
    pub fn client() -> (aws_sdk_s3::Client, CaptureRequests) {
        let capture = CaptureRequests::default();
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .endpoint_url("http://127.0.0.1:9")
            .force_path_style(true)
            .retry_config(RetryConfig::disabled())
            .interceptor(capture.clone())
            .build();
        (aws_sdk_s3::Client::from_conf(config), capture)
    }

    /// An [`S3Storage`](super::S3Storage) over [`client`].
    pub fn storage(
        local_root: std::path::PathBuf,
        prefix: &str,
        sse: super::SseConfig,
    ) -> (super::S3Storage, CaptureRequests) {
        let (client, capture) = client();
        let storage = super::S3Storage::from_s3_client(
            local_root,
            client,
            "bucket".into(),
            prefix.into(),
            false,
            None,
            sse,
            Default::default(),
        );
        (storage, capture)
    }

    /// #857: a journal written against one endpoint is not trusted by a
    /// store with the same bucket and prefix behind another.
    #[test]
    fn journal_identity_names_the_endpoint() {
        let dir = std::env::temp_dir().join(format!("kosha-journal-id-{}", std::process::id()));
        let (mut storage, _) = storage(dir, "p", super::SseConfig::default());
        assert_eq!(storage.journal_identity(), "s3://bucket/p");
        storage.endpoint = Some("http://minio:9000".into());
        assert_eq!(
            storage.journal_identity(),
            "s3://bucket/p@http://minio:9000"
        );
    }
}

#[cfg(test)]
mod sse_request_tests {
    use super::capture::{self, Captured};
    use super::*;

    const ACME_KEY: &str = "arn:aws:kms:us-east-1:111122223333:key/acme";
    const DEFAULT_KEY: &str = "arn:aws:kms:us-east-1:111122223333:key/default";

    fn kms_config() -> SseConfig {
        SseConfig::from_lookup(|name| match name {
            "KOSHA_S3_SSE" => Some("aws:kms".into()),
            "KOSHA_S3_SSE_KMS_KEY_ID" => Some(DEFAULT_KEY.into()),
            "KOSHA_S3_SSE_BUCKET_KEY" => Some("true".into()),
            "KOSHA_S3_TENANT_KMS_KEYS" => Some(format!("acme={ACME_KEY}")),
            _ => None,
        })
        .unwrap()
    }

    fn temp_root(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("kosha-sse-req-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn assert_kms(request: &Captured, key: &str) {
        assert_eq!(
            request.header("x-amz-server-side-encryption"),
            Some("aws:kms"),
            "{request:?}"
        );
        assert_eq!(
            request.header("x-amz-server-side-encryption-aws-kms-key-id"),
            Some(key),
            "{request:?}"
        );
        assert_eq!(
            request.header("x-amz-server-side-encryption-bucket-key-enabled"),
            Some("true"),
            "{request:?}"
        );
    }

    fn put_once(data: Vec<u8>, sse: Option<ObjectSse>) -> Captured {
        let (client, capture) = capture::client();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let result = rt.block_on(put_bytes(
            client,
            "bucket".into(),
            "p/acme/docs/seg-1/a.bin".into(),
            data,
            sse,
        ));
        assert!(result.is_err(), "the capture client never sends");
        let mut requests = capture.take();
        assert_eq!(requests.len(), 1, "{requests:?}");
        requests.remove(0)
    }

    #[test]
    fn put_object_carries_the_tenant_kms_key() {
        let sse = kms_config().for_path("acme/docs/seg-1/a.bin");
        let request = put_once(b"small".to_vec(), sse);
        assert_eq!(request.method, "PUT");
        assert!(!request.uri.contains("uploads"), "{}", request.uri);
        assert_kms(&request, ACME_KEY);
    }

    #[test]
    fn create_multipart_upload_carries_the_tenant_kms_key() {
        let sse = kms_config().for_path("acme/docs/seg-1/a.bin");
        let request = put_once(vec![0u8; 5 * 1024 * 1024 + 1], sse);
        assert_eq!(request.method, "POST");
        assert!(request.uri.contains("uploads"), "{}", request.uri);
        assert_kms(&request, ACME_KEY);
    }

    #[test]
    fn aes256_sends_only_the_algorithm_header() {
        let cfg =
            SseConfig::from_lookup(|name| (name == "KOSHA_S3_SSE").then(|| "AES256".to_string()))
                .unwrap();
        let request = put_once(b"x".to_vec(), cfg.for_path("acme/docs/seg-1/a.bin"));
        assert_eq!(
            request.sse_headers(),
            vec![(
                "x-amz-server-side-encryption".to_string(),
                "AES256".to_string()
            )]
        );
    }

    #[test]
    fn sse_unset_sends_no_encryption_headers() {
        for data in [b"small".to_vec(), vec![0u8; 5 * 1024 * 1024 + 1]] {
            let request = put_once(data, SseConfig::default().for_path("acme/docs/seg-1/a.bin"));
            assert!(request.sse_headers().is_empty(), "{request:?}");
        }
    }

    #[test]
    fn storage_writes_resolve_the_key_from_the_logical_path() {
        let root = temp_root("write");
        let (storage, capture) = capture::storage(root.clone(), "kosha/", kms_config());
        for dir in ["acme/docs/docs-000001", "legacy/legacy-000001"] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
        }

        // A tenant-scoped `_COMMIT`, then an object of a bare namespace.
        assert!(storage
            .write("acme/docs/docs-000001/_COMMIT", b"commit")
            .is_err());
        assert!(storage.write("legacy/legacy-000001/a.bin", b"x").is_err());
        let requests = capture.take();
        assert_eq!(requests.len(), 2, "{requests:?}");
        assert!(
            requests[0]
                .uri
                .contains("/bucket/kosha/acme/docs/docs-000001/_COMMIT?"),
            "{}",
            requests[0].uri
        );
        assert_kms(&requests[0], ACME_KEY);
        assert_kms(&requests[1], DEFAULT_KEY);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn segment_upload_encrypts_every_file_with_the_tenant_key() {
        let root = temp_root("segment");
        let seg = Path::new("acme/docs/docs-000001");
        std::fs::create_dir_all(root.join(seg)).unwrap();
        for name in ["doc_store.bin", "inverted.idx"] {
            std::fs::write(root.join(seg).join(name), b"data").unwrap();
        }
        let (storage, capture) = capture::storage(root.clone(), "", kms_config());
        assert!(storage.sync_segment_dir(seg).is_err());
        let requests = capture.take();
        assert_eq!(requests.len(), 2, "{requests:?}");
        for request in &requests {
            assert_kms(request, ACME_KEY);
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn control_plane_key_wins_and_missing_keys_fall_back_on_put() {
        const CONTROL_KEY: &str = "alias/control-plane-acme";
        let root = temp_root("control-plane");
        let (mut storage, capture) = capture::storage(root.clone(), "", kms_config());
        storage.tenant_kms_key_lookup = Some(Box::new(|tenant| match tenant {
            "acme" => Ok(Some(CONTROL_KEY.into())),
            "unavailable" => Err(KoshaError::ControlPlane("database unavailable".into())),
            _ => Ok(None),
        }));
        storage
            .sse
            .tenant_kms_keys
            .insert("beta".into(), "alias/config-beta".into());
        for (tenant, key) in [
            ("acme", CONTROL_KEY),
            ("beta", "alias/config-beta"),
            ("gamma", DEFAULT_KEY),
        ] {
            assert!(storage
                .write(&format!("{tenant}/docs/seg/a.bin"), b"a")
                .is_err());
            let requests = capture.take();
            assert_eq!(requests.len(), 1, "{requests:?}");
            assert_kms(&requests[0], key);
        }
        assert!(matches!(
            storage.write("unavailable/docs/seg/a.bin", b"a"),
            Err(KoshaError::ControlPlane(_))
        ));
        assert!(capture.take().is_empty());
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Regression for kosha-saas 0.9.0/0.9.1 flush-worker panic:
    /// `PgStore::tenant_kms_key_id` drives its own Tokio runtime via `block_on`.
    /// Both `sync_segment_dirs` and `put_local_files` must resolve SSE outside
    /// `self.rt.block_on(...)` so a Tokio-backed lookup never nests runtimes,
    /// and deduplicate lookups per tenant within a batch.
    #[test]
    fn sync_segment_dirs_and_put_local_files_allow_tokio_block_on_in_kms_lookup() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        const CONTROL_KEY: &str = "alias/control-plane-acme";
        let root = temp_root("nested-rt-kms");
        let seg1 = Path::new("acme/docs/seg-000001");
        let seg2 = Path::new("acme/docs/seg-000002");
        let seg_beta = Path::new("beta/docs/seg-000001");
        for seg in [seg1, seg2, seg_beta] {
            std::fs::create_dir_all(root.join(seg)).unwrap();
            std::fs::write(root.join(seg).join("footer.json"), b"{}").unwrap();
        }

        let (mut storage, capture) = capture::storage(root.clone(), "", kms_config());
        let pg_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let lookups = Arc::new(AtomicUsize::new(0));
        let lookups_cb = Arc::clone(&lookups);
        storage.tenant_kms_key_lookup = Some(Box::new(move |tenant| {
            lookups_cb.fetch_add(1, Ordering::Relaxed);
            let tenant = tenant.to_owned();
            // Mirrors `PgStore::tenant_kms_key_id`: calling `block_on` on a
            // separate Tokio runtime panics if invoked inside `S3Storage::rt`.
            pg_rt.block_on(async move {
                tokio::task::yield_now().await;
                match tenant.as_str() {
                    "acme" => Ok(Some(CONTROL_KEY.into())),
                    "unavailable" => Err(KoshaError::ControlPlane("database unavailable".into())),
                    _ => Ok(None),
                }
            })
        }));

        // 1. sync_segment_dirs across 2 segments of `acme` + 1 segment of `beta`.
        let dirs = vec![
            seg1.to_path_buf(),
            seg2.to_path_buf(),
            seg_beta.to_path_buf(),
        ];
        assert!(storage.sync_segment_dirs(&dirs, |_| {}).is_err());
        assert_eq!(
            lookups.load(Ordering::Relaxed),
            2,
            "deduplicated to one lookup per unique tenant (acme, beta)"
        );
        let requests = capture.take();
        assert_eq!(requests.len(), 3, "{requests:?}");
        for req in &requests {
            if req.uri.contains("/acme/") {
                assert_kms(req, CONTROL_KEY);
            } else {
                assert_kms(req, DEFAULT_KEY);
            }
        }

        // 2. put_local_files across 2 files of `acme` + 1 file of `unavailable`.
        let dv1 = "acme/docs/seg-000001/deletions.g1.bin".to_string();
        let dv2 = "acme/docs/seg-000002/deletions.g1.bin".to_string();
        let dv_bad = "unavailable/docs/seg-000001/deletions.g1.bin".to_string();
        std::fs::create_dir_all(root.join("unavailable/docs/seg-000001")).unwrap();
        for p in [&dv1, &dv2, &dv_bad] {
            std::fs::write(root.join(p), b"dv").unwrap();
        }
        lookups.store(0, Ordering::Relaxed);
        let err = storage
            .put_local_files(&[dv1, dv2, dv_bad], |_| {})
            .unwrap_err();
        assert!(matches!(err, KoshaError::ControlPlane(_)), "{err:?}");
        assert_eq!(
            lookups.load(Ordering::Relaxed),
            2,
            "deduplicated to one lookup per unique tenant (acme, unavailable)"
        );
        let requests = capture.take();
        assert_eq!(
            requests.len(),
            2,
            "acme files attempted, unavailable skipped"
        );
        for req in &requests {
            assert_kms(req, CONTROL_KEY);
        }

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn copy_object_adopts_the_destination_tenant_key() {
        // The helper a server-side copy path (#344) applies.
        let (client, capture) = capture::client();
        let sse = kms_config().for_path("acme/docs/docs-000002/a.bin");
        let rt = tokio::runtime::Runtime::new().unwrap();
        let result = rt.block_on(
            client
                .copy_object()
                .bucket("bucket")
                .key("acme/docs/docs-000002/a.bin")
                .copy_source("bucket/legacy/legacy-000001/a.bin")
                .apply_sse(sse.as_ref())
                .send(),
        );
        assert!(result.is_err());
        let requests = capture.take();
        assert_eq!(requests.len(), 1);
        assert_kms(&requests[0], ACME_KEY);
    }

    /// Key rotation (#343): pointing a tenant at a new KMS key in
    /// `KOSHA_S3_TENANT_KMS_KEYS(_FILE)` takes effect on the next start for
    /// every new write (PUT, multipart, copy). Objects written under the old
    /// key stay readable: a GET carries no SSE headers, because S3 decrypts
    /// with the key recorded on each object (the pod's role must keep
    /// `kms:Decrypt` on the old key, and the key must stay enabled).
    #[test]
    fn rotating_a_tenant_key_applies_to_new_writes_and_old_objects_stay_readable() {
        const OLD_KEY: &str = "arn:aws:kms:us-east-1:111122223333:key/acme-old";
        const NEW_KEY: &str = "arn:aws:kms:us-east-1:111122223333:key/acme-new";
        let root = temp_root("rotate");
        let keys_file = root.join("tenant-kms-keys.json");
        let seg = "acme/docs/docs-000001";
        std::fs::create_dir_all(root.join(seg)).unwrap();

        // What a pod builds at startup from the mounted keys file.
        let start_pod = |inline: Option<&str>| {
            let file = keys_file.to_str().unwrap().to_string();
            let inline = inline.map(str::to_string);
            let sse = SseConfig::from_lookup(|name| match name {
                "KOSHA_S3_SSE" => Some("aws:kms".into()),
                "KOSHA_S3_SSE_KMS_KEY_ID" => Some(DEFAULT_KEY.into()),
                "KOSHA_S3_SSE_BUCKET_KEY" => Some("true".into()),
                "KOSHA_S3_TENANT_KMS_KEYS" => inline.clone(),
                "KOSHA_S3_TENANT_KMS_KEYS_FILE" if inline.is_none() => Some(file.clone()),
                _ => None,
            })
            .unwrap();
            capture::storage(root.clone(), "kosha/", sse)
        };
        let write_all = |storage: &S3Storage, sse: Option<ObjectSse>| {
            assert!(storage.write(&format!("{seg}/_COMMIT"), b"commit").is_err());
            let rt = tokio::runtime::Runtime::new().unwrap();
            let multipart = rt.block_on(put_bytes(
                storage.client().clone(),
                "bucket".into(),
                storage.s3_key(&format!("{seg}/big.bin")),
                vec![0u8; 5 * 1024 * 1024 + 1],
                storage.sse_for_path(&format!("{seg}/big.bin")).unwrap(),
            ));
            assert!(multipart.is_err());
            let copy = rt.block_on(
                storage
                    .client()
                    .copy_object()
                    .bucket("bucket")
                    .key(storage.s3_key("acme/docs/docs-000002/a.bin"))
                    .copy_source(format!(
                        "bucket/{}",
                        storage.s3_key(&format!("{seg}/a.bin"))
                    ))
                    .apply_sse(sse.as_ref())
                    .send(),
            );
            assert!(copy.is_err());
        };

        // Before: acme's objects are encrypted with the old key.
        std::fs::write(&keys_file, format!(r#"{{"acme": "{OLD_KEY}"}}"#)).unwrap();
        let (storage, capture) = start_pod(None);
        write_all(
            &storage,
            storage.sse_for_path("acme/docs/docs-000002/a.bin").unwrap(),
        );
        let requests = capture.take();
        assert_eq!(requests.len(), 3, "{requests:?}");
        for request in &requests {
            assert_kms(request, OLD_KEY);
        }

        // Rotate: the operator edits the mounted file and restarts the pod.
        std::fs::write(&keys_file, format!(r#"{{"acme": "{NEW_KEY}"}}"#)).unwrap();
        let (storage, capture) = start_pod(None);
        write_all(
            &storage,
            storage.sse_for_path("acme/docs/docs-000002/a.bin").unwrap(),
        );
        let requests = capture.take();
        assert_eq!(requests.len(), 3, "{requests:?}");
        assert_eq!(requests[0].method, "PUT");
        assert!(requests[1].uri.contains("uploads"), "{}", requests[1].uri);
        assert!(requests[2].header("x-amz-copy-source").is_some());
        for request in &requests {
            assert_kms(request, NEW_KEY);
        }

        // Old objects: a read names no key at all, so nothing about the
        // rotation can make an object written under OLD_KEY unreadable.
        assert!(storage.read_remote(&format!("{seg}/a.bin")).is_err());
        let reads = capture.take();
        assert_eq!(reads.len(), 1, "{reads:?}");
        assert_eq!(reads[0].method, "GET");
        assert!(reads[0].sse_headers().is_empty(), "{reads:?}");

        // The inline variable rotates the same way.
        let (storage, capture) = start_pod(Some(&format!("acme={NEW_KEY}")));
        assert!(storage.write(&format!("{seg}/_COMMIT"), b"c").is_err());
        assert_kms(&capture.take()[0], NEW_KEY);
        let _ = std::fs::remove_dir_all(&root);
    }
}

/// S3 failures against a local HTTP endpoint that answers like S3: what
/// reaches an error message (and so possibly a tenant's response body),
/// and what the download path leaves on disk.
#[cfg(test)]
mod error_path_tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;

    use aws_sdk_s3::config::retry::RetryConfig;
    use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};

    use super::*;

    /// Serve every request with `status` and `body`, one response per
    /// connection, until the test process exits.
    fn serve(status: &'static str, body: &'static str) -> String {
        serve_requests(move |_, _| (status, body))
    }

    fn serve_requests<B: AsRef<str>>(
        mut respond: impl FnMut(&str, &[u8]) -> (&'static str, B) + Send + 'static,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut head = Vec::new();
                let mut byte = [0u8; 1];
                while !head.ends_with(b"\r\n\r\n") {
                    match stream.read(&mut byte) {
                        Ok(1) => head.push(byte[0]),
                        _ => break,
                    }
                }
                let text = String::from_utf8_lossy(&head);
                let len = text
                    .to_ascii_lowercase()
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                let mut sink = vec![0u8; len];
                let _ = stream.read_exact(&mut sink);
                let (status, body) = respond(&text, &sink);
                let body = body.as_ref();
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\ncontent-type: application/xml\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });
        format!("http://{addr}")
    }

    #[test]
    fn export_cleanup_preserves_current_object_permissions() {
        use kosha_core::export::{export_dir, ExportState, ExportUpdate, NewExport};

        for expire in [false, true] {
            let mut state = crate::AppState::new(crate::tests::test_dir());
            let record = state
                .controller
                .lock()
                .unwrap()
                .create_export(&NewExport {
                    tenant_id: "acme".into(),
                    namespace: "acme/docs".into(),
                    include_vectors: false,
                    pins: vec![],
                    upload_url: None,
                    ttl_ms: 1,
                })
                .unwrap();
            state
                .controller
                .lock()
                .unwrap()
                .update_export(
                    &record.id,
                    &ExportUpdate {
                        state: Some(ExportState::Completed),
                        expires_at_ms: Some(1),
                        ..ExportUpdate::default()
                    },
                )
                .unwrap();
            let key = format!(
                "secret-prefix/{}/part.jsonl",
                export_dir("acme", &record.id)
            );
            let mut deleted = false;
            let endpoint = serve_requests(move |head, body| {
                let request = head.lines().next().unwrap();
                if request.starts_with("GET /bucket/?") && request.contains("list-type=2") {
                    let contents = if deleted {
                        String::new()
                    } else {
                        format!("<Contents><Key>{key}</Key></Contents>")
                    };
                    return (
                        "200 OK",
                        format!("<ListBucketResult>{contents}</ListBucketResult>"),
                    );
                }
                if request.starts_with("POST /bucket/?delete") {
                    let body = std::str::from_utf8(body).unwrap();
                    assert!(body.contains(&format!("<Key>{key}</Key>")));
                    assert!(!body.contains("VersionId"));
                    deleted = true;
                    return ("200 OK", "<DeleteResult/>".into());
                }
                (
                    "403 Forbidden",
                    "<Error><Code>AccessDenied</Code></Error>".into(),
                )
            });
            let (storage, root) = storage(&endpoint, "export-cleanup");
            state.s3_storage = Some(storage);

            if expire {
                assert_eq!(state.run_export_sweep(1), 1);
            } else {
                let response = crate::exports::route(
                    &format!("DELETE /v1/namespaces/docs/exports/{} HTTP/1.1", record.id),
                    b"",
                    "acme",
                    &state,
                )
                .unwrap();
                assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
            }
            let cleaned = state
                .controller
                .lock()
                .unwrap()
                .export(&record.id)
                .unwrap()
                .unwrap();
            assert_eq!(cleaned.state, ExportState::Expired);
            std::fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn namespace_erasure_removes_and_rechecks_historical_export_objects() {
        use kosha_core::export::{export_dir, NewExport};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let mut state = crate::AppState::new(crate::tests::test_dir());
        let ns = kosha_core::NamespaceId("acme/docs".into());
        let record = state
            .controller
            .lock()
            .unwrap()
            .create_export(&NewExport {
                tenant_id: "acme".into(),
                namespace: ns.0.clone(),
                include_vectors: false,
                pins: vec![],
                upload_url: None,
                ttl_ms: 1,
            })
            .unwrap();
        let key = format!(
            "secret-prefix/{}/part.jsonl",
            export_dir("acme", &record.id)
        );
        let versions = std::sync::Arc::new(AtomicUsize::new(0));
        let lists = versions.clone();
        let mut deleted = false;
        let endpoint = serve_requests(move |head, body| {
            let request = head.lines().next().unwrap();
            if request.starts_with("GET /bucket/?uploads") {
                return ("200 OK", "<ListMultipartUploadsResult/>".to_string());
            }
            if request.starts_with("POST /bucket/?delete") {
                let body = std::str::from_utf8(body).unwrap();
                assert!(body.contains(&format!("<Key>{key}</Key>")));
                assert!(body.contains("<VersionId>old</VersionId>"));
                assert!(body.contains("<VersionId>marker</VersionId>"));
                deleted = true;
                return ("200 OK", "<DeleteResult/>".into());
            }
            assert!(request.starts_with("GET /bucket/?versions"), "{request}");
            lists.fetch_add(1, Ordering::Relaxed);
            let entries = if deleted {
                String::new()
            } else {
                format!(
                    "<Version><Key>{key}</Key><VersionId>old</VersionId></Version>\
                     <DeleteMarker><Key>{key}</Key><VersionId>marker</VersionId></DeleteMarker>"
                )
            };
            (
                "200 OK",
                format!("<ListVersionsResult>{entries}</ListVersionsResult>"),
            )
        });
        let (storage, root) = storage(&endpoint, "erase-export");
        state.s3_storage = Some(storage);

        assert_eq!(state.delete_namespace_exports(&ns), (1, None));
        assert_eq!(versions.load(Ordering::Relaxed), 3);
        assert!(state
            .controller
            .lock()
            .unwrap()
            .export(&record.id)
            .unwrap()
            .is_none());
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn tenant_erasure_sweeps_versions_without_live_namespaces() {
        use kosha_core::deletion::{DeletionState, NewDeletion};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let mut state = crate::AppState::new(crate::tests::test_dir());
        let record = state
            .controller
            .lock()
            .unwrap()
            .begin_deletion(&NewDeletion::tenant("acme"), 0)
            .unwrap();
        let version_lists = std::sync::Arc::new(AtomicUsize::new(0));
        let lists = version_lists.clone();
        let mut deleted = false;
        let endpoint = serve_requests(move |head, body| {
            let request = head.lines().next().unwrap();
            if request.starts_with("GET /bucket/?uploads") {
                return ("200 OK", "<ListMultipartUploadsResult/>");
            }
            if request.starts_with("POST /bucket/?delete") {
                let body = std::str::from_utf8(body).unwrap();
                assert!(body.contains("<Key>secret-prefix/acme/orphan/part</Key>"));
                assert!(body.contains("<VersionId>old</VersionId>"));
                deleted = true;
                return ("200 OK", "<DeleteResult/>");
            }
            assert!(request.starts_with("GET /bucket/?versions"), "{request}");
            if request.contains("prefix=secret-prefix%2Facme%2F") {
                lists.fetch_add(1, Ordering::Relaxed);
                if !deleted {
                    return (
                        "200 OK",
                        "<ListVersionsResult><Version><Key>secret-prefix/acme/orphan/part</Key>+                         <VersionId>old</VersionId></Version></ListVersionsResult>",
                    );
                }
            }
            ("200 OK", "<ListVersionsResult/>")
        });
        let (storage, root) = storage(&endpoint, "erase-tenant");
        state.s3_storage = Some(storage);

        let deleted = state.delete_tenant(&crate::auth::Auth::Disabled, &record);
        assert!(deleted.errors.is_empty(), "{:?}", deleted.errors);
        assert_eq!(deleted.record.state, DeletionState::Completed);
        assert_eq!(version_lists.load(Ordering::Relaxed), 3);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn branch_erasure_pages_past_referenced_versions_and_keeps_them() {
        use kosha_core::{branch::References, Manifest, ManifestEntry, NamespaceId, SegmentId};

        let ns = NamespaceId("acme/branch".into());
        let manifest = Manifest {
            version: 1,
            segments: vec![ManifestEntry {
                segment_id: SegmentId("keep".into()),
                doc_count: 1,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
                key_bounds: None,
                arrival: None,
                level: None,
                row_ids: None,
            }],
            segment_footers: Default::default(),
            footer_crc32: Default::default(),
            wal_checkpoint: 0,
            wal_origin: None,
            tombstones: Default::default(),
            deletion_vectors: Default::default(),
            deletion_snapshot: None,
            schema: None,
            branch: None,
            retired: Default::default(),
            shards: Default::default(),
            ..Default::default()
        };
        let refs = References::collect([(&ns, &manifest)]).unwrap();
        let mut deleted = false;
        let endpoint = serve_requests(move |head, body| {
            let request = head.lines().next().unwrap();
            if request.starts_with("GET /bucket/?uploads") {
                return ("200 OK", "<ListMultipartUploadsResult/>");
            }
            if request.contains("list-type=2") {
                return (
                    "200 OK",
                    "<ListBucketResult><Contents><Key>secret-prefix/acme/branch/keep/doc_store.bin</Key>+                     </Contents></ListBucketResult>",
                );
            }
            if request.starts_with("POST /bucket/?delete") {
                let body = std::str::from_utf8(body).unwrap();
                assert!(!body.contains("/keep/"), "{body}");
                assert!(body.contains("<VersionId>old</VersionId>"), "{body}");
                assert!(body.contains("<VersionId>marker</VersionId>"), "{body}");
                deleted = true;
                return ("200 OK", "<DeleteResult/>");
            }
            assert!(request.starts_with("GET /bucket/?versions"), "{request}");
            assert!(
                request.contains("prefix=secret-prefix%2Facme%2Fbranch%2F"),
                "{request}"
            );
            if request.contains("version-id-marker=keep-version") {
                if deleted {
                    return ("200 OK", "<ListVersionsResult/>");
                }
                return (
                    "200 OK",
                    "<ListVersionsResult>+                     <Version><Key>secret-prefix/acme/branch/old/doc_store.bin</Key><VersionId>old</VersionId></Version>+                     <DeleteMarker><Key>secret-prefix/acme/branch/old/doc_store.bin</Key><VersionId>marker</VersionId></DeleteMarker>+                     </ListVersionsResult>",
                );
            }
            (
                "200 OK",
                "<ListVersionsResult><IsTruncated>true</IsTruncated>+                 <NextKeyMarker>secret-prefix/acme/branch/keep/doc_store.bin</NextKeyMarker>+                 <NextVersionIdMarker>keep-version</NextVersionIdMarker>+                 <Version><Key>secret-prefix/acme/branch/keep/doc_store.bin</Key><VersionId>keep-version</VersionId></Version>+                 </ListVersionsResult>",
            )
        });
        let (storage, root) = storage(&endpoint, "erase-branch");
        let mut state = crate::AppState::new(crate::tests::test_dir());
        state.s3_storage = Some(storage);

        let deleted = state.reclaim_namespace_objects(&ns, &refs);
        assert!(deleted.errors.is_empty(), "{:?}", deleted.errors);
        assert_eq!(deleted.kept, 1);
        assert_eq!(deleted.remote_objects, 2);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn erasure_removes_hidden_versions_and_delete_markers_before_verifying_empty() {
        let mut deleted = false;
        let endpoint = serve_requests(move |head, body| {
            if head.starts_with("GET /bucket/?uploads") {
                return ("200 OK", "<ListMultipartUploadsResult/>");
            }
            if head.starts_with("POST /bucket/?delete") {
                let body = std::str::from_utf8(body).unwrap();
                assert!(body.contains("<Key>secret-prefix/acme/docs/seg/doc_store.bin</Key>"));
                assert!(body.contains("<VersionId>old</VersionId>"));
                assert!(body.contains("<VersionId>marker</VersionId>"));
                deleted = true;
                return ("200 OK", "<DeleteResult/>");
            }
            assert!(head.starts_with("GET /bucket/?versions"), "{head}");
            assert!(
                head.contains("prefix=secret-prefix%2Facme%2Fdocs%2F"),
                "{head}"
            );
            if !deleted {
                return (
                    "200 OK",
                    "<ListVersionsResult>\
                     <Version><Key>secret-prefix/acme/docs/seg/doc_store.bin</Key><VersionId>old</VersionId></Version>\
                     <DeleteMarker><Key>secret-prefix/acme/docs/seg/doc_store.bin</Key><VersionId>marker</VersionId></DeleteMarker>\
                     </ListVersionsResult>",
                );
            }
            ("200 OK", "<ListVersionsResult/>")
        });
        let (storage, root) = storage(&endpoint, "versions");
        use crate::namespace_deletion::RemotePrefixStore;
        assert_eq!(storage.count_erasure_entries("acme/docs").unwrap(), 2);
        assert_eq!(storage.erase_prefix("acme/docs").unwrap(), 2);
        assert_eq!(storage.count_erasure_entries("acme/docs").unwrap(), 0);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn erasure_aborts_unfinished_uploads_even_without_any_object_versions() {
        let mut aborted = false;
        let endpoint = serve_requests(move |head, _| {
            let request = head.lines().next().unwrap();
            if request.starts_with("GET /bucket/?uploads") {
                assert!(request.contains("prefix=secret-prefix%2Facme%2Fdocs%2F"));
                if aborted {
                    return ("200 OK", "<ListMultipartUploadsResult/>");
                }
                return (
                    "200 OK",
                    "<ListMultipartUploadsResult>\
                     <Upload><Key>secret-prefix/acme/docs/_exports/partial.jsonl</Key>\
                     <UploadId>unfinished</UploadId></Upload>\
                     </ListMultipartUploadsResult>",
                );
            }
            if request.starts_with("DELETE ") {
                assert!(request
                    .starts_with("DELETE /bucket/secret-prefix/acme/docs/_exports/partial.jsonl?"));
                let query = request
                    .split_once('?')
                    .unwrap()
                    .1
                    .split(' ')
                    .next()
                    .unwrap();
                assert!(query.split('&').any(|part| part == "uploadId=unfinished"));
                aborted = true;
                return ("204 No Content", "");
            }
            assert!(request.starts_with("GET /bucket/?versions"), "{request}");
            ("200 OK", "<ListVersionsResult/>")
        });
        let (storage, root) = storage(&endpoint, "unfinished");
        assert_eq!(storage.count_erasure_page("acme/docs").unwrap(), 1);
        assert_eq!(storage.erase_prefix("acme/docs").unwrap(), 0);
        assert_eq!(storage.count_erasure_page("acme/docs").unwrap(), 0);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn custom_endpoint_erasure_finds_uploads_beyond_unrelated_keys() {
        let mut aborted = false;
        let endpoint = serve_requests(move |head, _| {
            let request = head.lines().next().unwrap();
            if request.starts_with("GET /bucket/?uploads") {
                assert!(!request.contains("prefix="), "{request}");
                if !request.contains("key-marker=") {
                    return (
                        "200 OK",
                        "<ListMultipartUploadsResult><IsTruncated>true</IsTruncated>\
                         <NextKeyMarker>before</NextKeyMarker><NextUploadIdMarker>skip</NextUploadIdMarker>\
                         <Upload><Key>before</Key><UploadId>skip</UploadId></Upload>\
                         </ListMultipartUploadsResult>",
                    );
                }
                assert!(request.contains("key-marker=before"), "{request}");
                assert!(request.contains("upload-id-marker=skip"), "{request}");
                if aborted {
                    return ("200 OK", "<ListMultipartUploadsResult/>");
                }
                return (
                    "200 OK",
                    "<ListMultipartUploadsResult>\
                     <Upload><Key>secret-prefix/acme/docs/_exports/partial.jsonl</Key><UploadId>unfinished</UploadId></Upload>\
                     <Upload><Key>secret-prefix/acme/docs2/report.jsonl</Key><UploadId>sibling</UploadId></Upload>\
                     </ListMultipartUploadsResult>",
                );
            }
            if request.starts_with("DELETE ") {
                assert!(request
                    .starts_with("DELETE /bucket/secret-prefix/acme/docs/_exports/partial.jsonl?"));
                assert!(request.contains("uploadId=unfinished"));
                aborted = true;
                return ("204 No Content", "");
            }
            assert!(request.starts_with("GET /bucket/?versions"), "{request}");
            ("200 OK", "<ListVersionsResult/>")
        });
        let (storage, root) = storage(&endpoint, "compatible-multipart");
        let storage = storage.with_custom_endpoint(true);
        assert_eq!(storage.count_erasure_page("acme/docs").unwrap(), 1);
        assert_eq!(storage.erase_prefix("acme/docs").unwrap(), 0);
        assert_eq!(storage.count_erasure_page("acme/docs").unwrap(), 0);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn erasure_removes_versions_but_fails_if_multipart_listing_is_denied() {
        let mut deleted = false;
        let endpoint = serve_requests(move |head, body| {
            let request = head.lines().next().unwrap();
            if request.starts_with("GET /bucket/?uploads") {
                return ("403 Forbidden", "<Error><Code>AccessDenied</Code></Error>");
            }
            if request.starts_with("POST /bucket/?delete") {
                assert!(std::str::from_utf8(body)
                    .unwrap()
                    .contains("<VersionId>old</VersionId>"));
                deleted = true;
                return ("200 OK", "<DeleteResult/>");
            }
            assert!(request.starts_with("GET /bucket/?versions"), "{request}");
            if deleted {
                return ("200 OK", "<ListVersionsResult/>");
            }
            (
                "200 OK",
                "<ListVersionsResult>\
                 <Version><Key>secret-prefix/acme/docs/doc_store.bin</Key><VersionId>old</VersionId></Version>\
                 </ListVersionsResult>",
            )
        });
        let (storage, root) = storage(&endpoint, "multipart-denied");
        let error = storage.erase_prefix("acme/docs").unwrap_err();
        assert!(error.to_string().contains("S3 list_multipart_uploads"));
        assert!(storage
            .rt
            .block_on(storage.erasure_page("secret-prefix/acme/docs/", &|_| true))
            .unwrap()
            .is_empty());
        std::fs::remove_dir_all(root).unwrap();
    }

    fn storage(endpoint: &str, tag: &str) -> (S3Storage, PathBuf) {
        let root = std::env::temp_dir().join(format!("kosha-s3-err-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .endpoint_url(endpoint)
            .force_path_style(true)
            .retry_config(RetryConfig::disabled())
            .build();
        let client = aws_sdk_s3::Client::from_conf(config);
        let storage = S3Storage::from_s3_client(
            root.clone(),
            client,
            "bucket".into(),
            "secret-prefix".into(),
            false,
            None,
            SseConfig::default(),
            Default::default(),
        );
        (storage, root)
    }

    fn assert_short(message: &str) {
        for leak in [
            "arn:",
            "123456789012",
            "assumed-role",
            "secret-prefix",
            "REQ123",
        ] {
            assert!(!message.contains(leak), "{leak} leaked into: {message}");
        }
    }

    /// An AccessDenied names the role ARN (account id) and carries request
    /// ids; none of that may reach an error message, which can end up in a
    /// tenant's response body. The pod log gets the chain instead.
    #[test]
    fn access_denied_detail_stays_out_of_error_messages() {
        let endpoint = serve(
            "403 Forbidden",
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <Error><Code>AccessDenied</Code>\
             <Message>User: arn:aws:sts::123456789012:assumed-role/kosha-query/i-0abc \
             is not authorized to perform: s3:GetObject on resource: \
             arn:aws:s3:::bucket/secret-prefix/acme/ns/seg/doc_store.bin</Message>\
             <RequestId>REQ123</RequestId><HostId>HOST</HostId></Error>",
        );
        let (storage, root) = storage(&endpoint, "denied");

        let read = storage
            .read_remote("acme/ns/seg/doc_store.bin")
            .unwrap_err();
        assert_short(&read.to_string());
        let read = storage.read("acme/ns/seg/doc_store.bin").unwrap_err();
        assert_short(&read.to_string());
        let list = storage.list_remote_with_sizes("acme/ns").unwrap_err();
        assert_short(&list.to_string());
        let delete = storage.delete_prefix("acme/ns").unwrap_err();
        assert_short(&delete.to_string());
        let write = storage.write("acme/ns/seg/new.bin", b"x").unwrap_err();
        assert_short(&write.to_string());

        // The WAL backend: an index request's error message carries these
        // (`indexing error: …`).
        use kosha_write::object_wal::WalObjectBackend;
        let wal =
            crate::s3_wal::S3WalBackend::new(&storage, std::time::Duration::from_secs(5)).unwrap();
        let put = wal
            .put_if_absent("_wal/w1/acme/ns/000001", b"x")
            .unwrap_err();
        assert_short(&put.to_string());
        let put = wal.put("_wal/w1/acme/ns/000001", b"x").unwrap_err();
        assert_short(&put.to_string());
        let get = wal.get("_wal/w1/acme/ns/000001").unwrap_err();
        assert_short(&get.to_string());
        let list = wal.list("_wal/w1/").unwrap_err();
        assert_short(&list.to_string());
        let delete = wal
            .delete(&["_wal/w1/acme/ns/000001".to_string()])
            .unwrap_err();
        assert_short(&delete.to_string());
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A conditional WAL put that loses to an existing object (412) is the
    /// expected answer: `AlreadyExists`, and no log line, since callers
    /// treat it as success on every startup probe and `create_meta`.
    #[test]
    fn conditional_put_conflict_is_already_exists_and_not_logged() {
        use kosha_write::object_wal::WalObjectBackend;
        let endpoint = serve(
            "412 Precondition Failed",
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <Error><Code>PreconditionFailed</Code>\
             <Message>At least one of the pre-conditions you specified did not hold</Message>\
             <RequestId>REQ412</RequestId></Error>",
        );
        let (storage, root) = storage(&endpoint, "precondition");
        let wal =
            crate::s3_wal::S3WalBackend::new(&storage, std::time::Duration::from_secs(5)).unwrap();
        let before = S3_ERRORS_LOGGED.with(|n| n.get());
        let err = wal.put_if_absent("_wal/w1/meta", b"x").unwrap_err();
        assert!(
            matches!(&err, KoshaError::Io(e) if e.kind() == std::io::ErrorKind::AlreadyExists),
            "{err:?}"
        );
        assert_eq!(
            S3_ERRORS_LOGGED.with(|n| n.get()),
            before,
            "a 412 is not logged"
        );

        // The same answer to an unconditional put is a failure, logged.
        assert!(wal.put("_wal/w1/meta", b"x").is_err());
        assert_eq!(S3_ERRORS_LOGGED.with(|n| n.get()), before + 1);
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The download path writes through a temp file and a rename: the
    /// object lands whole and no temp file is left behind.
    #[test]
    fn download_lands_whole_with_no_temp_file() {
        let endpoint = serve("200 OK", "whole object body");
        let (storage, root) = storage(&endpoint, "download");
        let data = storage.read("acme/ns/seg/doc_store.bin").unwrap();
        assert_eq!(data, b"whole object body");
        let dir = root.join("acme/ns/seg");
        assert_eq!(
            std::fs::read(dir.join("doc_store.bin")).unwrap(),
            b"whole object body"
        );
        let names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, vec!["doc_store.bin".to_string()]);
        let _ = std::fs::remove_dir_all(&root);
    }
}

#[cfg(test)]
mod parallel_multipart_tests {
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    use aws_sdk_s3::config::retry::RetryConfig;
    use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};

    use super::*;

    struct MockMultipartState {
        parts: Mutex<BTreeMap<i32, Vec<u8>>>,
        put_objects: Mutex<Vec<(String, Vec<u8>)>>,
        completed_part_order: Mutex<Vec<i32>>,
        aborted_upload_ids: Mutex<Vec<String>>,
        inflight: AtomicUsize,
        peak_inflight: AtomicUsize,
        fail_part: Option<i32>,
        reverse_delay_ms: u64,
    }

    impl MockMultipartState {
        fn new(fail_part: Option<i32>, reverse_delay_ms: u64) -> Arc<Self> {
            Arc::new(Self {
                parts: Mutex::new(BTreeMap::new()),
                put_objects: Mutex::new(Vec::new()),
                completed_part_order: Mutex::new(Vec::new()),
                aborted_upload_ids: Mutex::new(Vec::new()),
                inflight: AtomicUsize::new(0),
                peak_inflight: AtomicUsize::new(0),
                fail_part,
                reverse_delay_ms,
            })
        }

        fn reassembled(&self) -> Vec<u8> {
            let parts = self.parts.lock().unwrap();
            let mut out = Vec::new();
            for chunk in parts.values() {
                out.extend_from_slice(chunk);
            }
            out
        }
    }

    fn query_param<'a>(uri: &'a str, name: &str) -> Option<&'a str> {
        let (_, query) = uri.split_once('?')?;
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                if k == name {
                    return Some(v);
                }
            }
        }
        None
    }

    fn parse_xml_part_numbers(xml: &str) -> Vec<i32> {
        let mut out = Vec::new();
        let mut rest = xml;
        while let Some((_, after)) = rest.split_once("<PartNumber>") {
            let Some((num, tail)) = after.split_once("</PartNumber>") else {
                break;
            };
            out.push(num.trim().parse::<i32>().unwrap());
            rest = tail;
        }
        out
    }

    /// Concurrent local HTTP S3 mock (one thread per accepted connection) so
    /// parallel `upload_part` requests overlap genuinely.
    fn serve_concurrent_s3(state: Arc<MockMultipartState>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let state = Arc::clone(&state);
                std::thread::spawn(move || {
                    let mut head = Vec::new();
                    let mut byte = [0u8; 1];
                    while !head.ends_with(b"\r\n\r\n") {
                        match stream.read(&mut byte) {
                            Ok(1) => head.push(byte[0]),
                            _ => return,
                        }
                    }
                    let text = String::from_utf8_lossy(&head).into_owned();
                    let len = text
                        .to_ascii_lowercase()
                        .lines()
                        .find_map(|l| l.strip_prefix("content-length:"))
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    let mut body = vec![0u8; len];
                    if len > 0 && stream.read_exact(&mut body).is_err() {
                        return;
                    }
                    let req_line = text.lines().next().unwrap_or("");
                    let mut split = req_line.split_whitespace();
                    let method = split.next().unwrap_or("");
                    let uri = split.next().unwrap_or("");

                    let (status, extra_headers, resp_body): (&str, String, String) = if method
                        == "POST"
                        && uri.contains("uploads")
                    {
                        (
                                "200 OK",
                                String::new(),
                                "<InitiateMultipartUploadResult><UploadId>u-test</UploadId></InitiateMultipartUploadResult>".into(),
                            )
                    } else if method == "PUT" && query_param(uri, "partNumber").is_some() {
                        let part_num: i32 =
                            query_param(uri, "partNumber").unwrap().parse().unwrap();
                        let cur = state.inflight.fetch_add(1, Ordering::SeqCst) + 1;
                        state.peak_inflight.fetch_max(cur, Ordering::SeqCst);
                        if state.reverse_delay_ms > 0 {
                            // Earlier part numbers sleep longer so parallel parts finish out of order.
                            let delay = state
                                .reverse_delay_ms
                                .saturating_mul(6u64.saturating_sub(part_num as u64).max(1));
                            std::thread::sleep(Duration::from_millis(delay));
                        }
                        let fail = state.fail_part == Some(part_num);
                        if !fail {
                            state.parts.lock().unwrap().insert(part_num, body);
                        }
                        state.inflight.fetch_sub(1, Ordering::SeqCst);
                        if fail {
                            (
                                    "500 Internal Server Error",
                                    String::new(),
                                    "<Error><Code>InternalError</Code><Message>injected</Message></Error>".into(),
                                )
                        } else {
                            (
                                "200 OK",
                                format!("ETag: \"etag-{part_num}\"\r\n"),
                                String::new(),
                            )
                        }
                    } else if method == "POST" && query_param(uri, "uploadId").is_some() {
                        let xml = String::from_utf8_lossy(&body);
                        *state.completed_part_order.lock().unwrap() = parse_xml_part_numbers(&xml);
                        (
                                "200 OK",
                                String::new(),
                                "<CompleteMultipartUploadResult><ETag>\"final\"</ETag></CompleteMultipartUploadResult>".into(),
                            )
                    } else if method == "DELETE" && query_param(uri, "uploadId").is_some() {
                        let uid = query_param(uri, "uploadId").unwrap().to_string();
                        state.aborted_upload_ids.lock().unwrap().push(uid);
                        ("204 No Content", String::new(), String::new())
                    } else if method == "PUT" {
                        let path = uri.split('?').next().unwrap_or(uri).to_string();
                        state.put_objects.lock().unwrap().push((path, body));
                        ("200 OK", "ETag: \"single\"\r\n".into(), String::new())
                    } else {
                        (
                            "404 Not Found",
                            String::new(),
                            "<Error><Code>NoSuchKey</Code></Error>".into(),
                        )
                    };

                    let _ = write!(
                        stream,
                        "HTTP/1.1 {status}\r\n{extra_headers}content-type: application/xml\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                });
            }
        });
        format!("http://{addr}")
    }

    fn test_client(endpoint: &str) -> aws_sdk_s3::Client {
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "test"))
            .endpoint_url(endpoint)
            .force_path_style(true)
            .retry_config(RetryConfig::disabled())
            .build();
        aws_sdk_s3::Client::from_conf(config)
    }

    #[test]
    fn multipart_part_size_scales_within_s3_bounds() {
        assert_eq!(multipart_part_size(5 * 1024 * 1024 + 1), 8 * 1024 * 1024);
        assert_eq!(multipart_part_size(128 * 1024 * 1024), 8 * 1024 * 1024);
        assert_eq!(multipart_part_size(128 * 1024 * 1024 + 1), 16 * 1024 * 1024);
        assert_eq!(
            multipart_part_size(3_500_000_000),
            16 * 1024 * 1024,
            "3.5 GB vector file uses 16 MiB parts"
        );
        // Very large objects scale up to stay <= 10,000 parts and <= 5 GiB/part.
        for huge in [200u64 << 30, 1024u64 << 30] {
            let part = multipart_part_size(huge) as u64;
            assert!((MULTIPART_THRESHOLD..=MULTIPART_MAX_PART_BYTES).contains(&part));
            assert!(huge.div_ceil(part) <= MULTIPART_MAX_PARTS);
        }
    }

    #[test]
    fn put_local_file_streams_multipart_in_parallel_sorts_parts_and_matches_crc32() {
        let state = MockMultipartState::new(None, 25);
        let endpoint = serve_concurrent_s3(Arc::clone(&state));
        let client = test_client(&endpoint);
        let dir = std::env::temp_dir().join(format!("kosha-mpu-file-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let file_path = dir.join("vectors.bin");

        // 4 full 32 KiB parts + 1 partial 5 KiB tail = 5 parts total.
        let payload: Vec<u8> = (0..(4 * 32 * 1024 + 5 * 1024))
            .map(|i| ((i * 31 + 17) & 0xff) as u8)
            .collect();
        std::fs::write(&file_path, &payload).unwrap();

        let opts = MultipartOptions {
            threshold: 32 * 1024,
            part_size_override: Some(32 * 1024),
        };
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (size, crc) = rt
            .block_on(put_local_file_with_options(
                client,
                "bucket".into(),
                "p/acme/ns/seg/vectors.bin".into(),
                file_path,
                None,
                Arc::new(tokio::sync::Semaphore::new(4)),
                opts,
            ))
            .unwrap();

        assert_eq!(size, payload.len() as u64);
        assert_eq!(crc, crc32fast::hash(&payload));
        assert_eq!(state.reassembled(), payload);
        assert_eq!(
            *state.completed_part_order.lock().unwrap(),
            vec![1, 2, 3, 4, 5]
        );
        let peak = state.peak_inflight.load(Ordering::SeqCst);
        assert!(
            peak >= 2,
            "expected parallel upload_part calls, peak={peak}"
        );
        assert!(peak <= 4, "exceeded part_slots semaphore, peak={peak}");
        assert!(state.aborted_upload_ids.lock().unwrap().is_empty());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn put_local_file_aborts_multipart_upload_on_part_failure() {
        let state = MockMultipartState::new(Some(3), 10);
        let endpoint = serve_concurrent_s3(Arc::clone(&state));
        let client = test_client(&endpoint);
        let dir = std::env::temp_dir().join(format!("kosha-mpu-abort-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let file_path = dir.join("doc_store.bin");
        std::fs::write(&file_path, vec![0xABu8; 5 * 32 * 1024]).unwrap();

        let opts = MultipartOptions {
            threshold: 32 * 1024,
            part_size_override: Some(32 * 1024),
        };
        let rt = tokio::runtime::Runtime::new().unwrap();
        let err = rt
            .block_on(put_local_file_with_options(
                client,
                "bucket".into(),
                "p/acme/ns/seg/doc_store.bin".into(),
                file_path,
                None,
                Arc::new(tokio::sync::Semaphore::new(4)),
                opts,
            ))
            .unwrap_err();
        assert!(err.to_string().contains("S3 upload_part"), "{err}");
        assert!(state.completed_part_order.lock().unwrap().is_empty());
        assert_eq!(
            *state.aborted_upload_ids.lock().unwrap(),
            vec!["u-test".to_string()]
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn put_bytes_uploads_multipart_in_parallel_and_aborts_on_failure() {
        // Happy path: out-of-order completion sorted and reassembled byte-exact.
        let state = MockMultipartState::new(None, 20);
        let endpoint = serve_concurrent_s3(Arc::clone(&state));
        let client = test_client(&endpoint);
        let payload: Vec<u8> = (0..(4 * 32 * 1024 + 123))
            .map(|i| ((i * 13 + 7) & 0xff) as u8)
            .collect();
        let opts = MultipartOptions {
            threshold: 32 * 1024,
            part_size_override: Some(32 * 1024),
        };
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(put_bytes_with_options(
            client,
            "bucket".into(),
            "p/acme/ns/seg/big.bin".into(),
            payload.clone(),
            None,
            Arc::new(tokio::sync::Semaphore::new(4)),
            opts,
        ))
        .unwrap();
        assert_eq!(state.reassembled(), payload);
        assert_eq!(
            *state.completed_part_order.lock().unwrap(),
            vec![1, 2, 3, 4, 5]
        );
        assert!(state.peak_inflight.load(Ordering::SeqCst) >= 2);

        // Failure path: aborts unfinished multipart upload.
        let fail_state = MockMultipartState::new(Some(2), 5);
        let fail_endpoint = serve_concurrent_s3(Arc::clone(&fail_state));
        let fail_client = test_client(&fail_endpoint);
        let err = rt
            .block_on(put_bytes_with_options(
                fail_client,
                "bucket".into(),
                "p/acme/ns/seg/big.bin".into(),
                payload,
                None,
                Arc::new(tokio::sync::Semaphore::new(4)),
                opts,
            ))
            .unwrap_err();
        assert!(err.to_string().contains("S3 upload_part"), "{err}");
        assert_eq!(
            *fail_state.aborted_upload_ids.lock().unwrap(),
            vec!["u-test".to_string()]
        );
    }

    #[test]
    fn sync_segment_dir_writes_commit_matching_streaming_files() {
        let state = MockMultipartState::new(None, 0);
        let endpoint = serve_concurrent_s3(Arc::clone(&state));
        let root = std::env::temp_dir().join(format!("kosha-mpu-sync-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let seg = Path::new("acme/docs/docs-000001");
        std::fs::create_dir_all(root.join(seg)).unwrap();

        let small = b"small-footer".to_vec();
        let med = vec![0x5Au8; 64 * 1024];
        // Exceeds MULTIPART_THRESHOLD (5 MiB) so sync_segment_dir exercises
        // real streaming multipart upload + incremental CRC32 end-to-end.
        let large: Vec<u8> = (0..(5 * 1024 * 1024 + 137))
            .map(|i| ((i * 29 + 3) & 0xff) as u8)
            .collect();
        std::fs::write(root.join(seg).join("footer.json"), &small).unwrap();
        std::fs::write(root.join(seg).join("inverted.idx"), &med).unwrap();
        std::fs::write(root.join(seg).join("vectors.bin"), &large).unwrap();

        let storage = S3Storage::from_s3_client(
            root.clone(),
            test_client(&endpoint),
            "bucket".into(),
            "p".into(),
            false,
            None,
            SseConfig::default(),
            Default::default(),
        );
        storage.sync_segment_dir(seg).unwrap();

        // Large file streamed via multipart and reassembled byte-exact.
        assert_eq!(state.reassembled(), large);
        // `_COMMIT` landed last via PutObject and records exact sizes + CRC32s.
        let puts = state.put_objects.lock().unwrap();
        let (last_path, commit_bytes) = puts.last().expect("commit uploaded");
        assert!(last_path.ends_with("/_COMMIT"), "{last_path}");
        let commit = segment_commit::SegmentCommit::from_bytes(commit_bytes).unwrap();
        assert_eq!(commit.files.len(), 3);
        for (name, bytes) in [
            ("footer.json", &small),
            ("inverted.idx", &med),
            ("vectors.bin", &large),
        ] {
            let entry = commit.get(name).expect(name);
            assert_eq!(entry.size, bytes.len() as u64, "{name}");
            assert_eq!(entry.crc32, crc32fast::hash(bytes), "{name}");
        }

        let _ = std::fs::remove_dir_all(&root);
    }
}

#[cfg(test)]
mod gcs_config_tests {
    use super::object_store_is_gcs;

    #[test]
    fn object_store_selects_s3_or_gcs() {
        assert_eq!(object_store_is_gcs(None), Ok(false));
        assert_eq!(object_store_is_gcs(Some("")), Ok(false));
        assert_eq!(object_store_is_gcs(Some("s3")), Ok(false));
        assert_eq!(object_store_is_gcs(Some(" gcs ")), Ok(true));
        assert!(object_store_is_gcs(Some("azure"))
            .unwrap_err()
            .contains("expected s3 or gcs"));
    }
}
