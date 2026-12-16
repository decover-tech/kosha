//! Object-store backend for the durable WAL (`KOSHA_WAL_MODE=s3`, #236, #816).
//!
//! Implements [`WalObjectBackend`] over [`crate::object_store::ObjectStore`]
//! (supporting AWS S3, S3-compatible stores, and Google Cloud Storage native
//! JSON API): group commits are created with conditional create-if-absent
//! (`If-None-Match: *` on S3, `ifGenerationMatch=0` on GCS; HTTP 412 / 409
//! means another writer owns the key). Every call has a deadline
//! (`KOSHA_WAL_S3_TIMEOUT_MS`, default 10000): a WAL put sits on the
//! acknowledgement path, and a call without a timeout would hold every queued
//! write. A timed-out put has an unknown outcome (`maybe_applied = true`); the
//! WAL writer resolves it on its next put of the same key.
//!
//! Keys are `{KOSHA_S3_PREFIX}/{key}`, the same prefix as segments, e.g.
//! `{prefix}/_wal/{writer_id}/{lsn:020}.bin`.
//!
//! Every put carries the segment store's default encryption settings (#343). A
//! WAL stream belongs to one ingest writer, not one tenant (a group commit
//! holds records of every tenant that wrote in that window), so WAL objects
//! use the default key, never a per-tenant one.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use kosha_core::KoshaError;
use kosha_write::object_wal::WalObjectBackend;

use crate::object_store::{GetOptions, ObjectStore, ObjectStoreError, PutCondition, PutOptions};
use crate::s3_storage::{join_s3_key, ObjectSse, S3Storage};

pub struct S3WalBackend {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    timeout: Duration,
    rt: tokio::runtime::Runtime,
    /// Default encryption headers for every put (never per-tenant).
    sse: Option<ObjectSse>,
}

impl fmt::Debug for S3WalBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3WalBackend")
            .field("backend", &self.store.kind().name())
            .field("bucket", &self.store.bucket())
            .field("prefix", &self.prefix)
            .field("timeout", &self.timeout)
            .field("sse", &self.sse.as_ref().map(|s| s.algorithm.as_str()))
            .finish()
    }
}

/// `KOSHA_WAL_S3_TIMEOUT_MS`, default 10 s.
pub fn timeout_from_env() -> Duration {
    std::env::var("KOSHA_WAL_S3_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .map(Duration::from_millis)
        .unwrap_or(Duration::from_secs(10))
}

impl S3WalBackend {
    /// Shares the segment store's [`ObjectStore`], bucket, prefix, and default SSE.
    pub fn new(s3: &S3Storage, timeout: Duration) -> Result<Self, KoshaError> {
        Self::from_store(
            s3.store(),
            s3.prefix().to_owned(),
            s3.sse().for_tenant(None),
            timeout,
        )
    }

    pub(crate) fn from_store(
        store: Arc<dyn ObjectStore>,
        prefix: String,
        sse: Option<ObjectSse>,
        timeout: Duration,
    ) -> Result<Self, KoshaError> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("kosha-wal-obj")
            .enable_all()
            .build()?;
        Ok(Self {
            store,
            prefix,
            timeout,
            rt,
            sse,
        })
    }

    fn key(&self, key: &str) -> String {
        join_s3_key(&self.prefix, key)
    }

    /// Run one object-store call with the WAL deadline.
    fn call<T>(
        &self,
        what: &str,
        future: impl Future<Output = Result<T, KoshaError>>,
    ) -> Result<T, KoshaError> {
        let timeout = self.timeout;
        self.rt
            .block_on(async move { tokio::time::timeout(timeout, future).await })
            // Transient: the store did not answer in time (a put's outcome
            // is unknown; the WAL resolves that on its next put).
            .map_err(|_| {
                KoshaError::storage_unavailable(
                    format!("S3 WAL {what} timed out after {timeout:?}"),
                    true,
                )
            })
            .and_then(|result| result)
    }

    fn put_object(&self, key: &str, bytes: &[u8], conditional: bool) -> Result<(), KoshaError> {
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let data = bytes.to_vec();
        let opts = PutOptions {
            condition: if conditional {
                PutCondition::IfAbsent
            } else {
                PutCondition::None
            },
            sse: self.sse.clone(),
        };
        let size = data.len() as u64;
        let r = self.call("put", async move {
            store
                .put_bytes(&full, data, opts)
                .await
                .map(|_| ())
                .map_err(|e| e.into_wal_error(conditional))
        });
        if r.is_ok() {
            let _p = crate::instr_obs::s3_purpose(crate::instr_obs::S3Purpose::Wal);
            crate::instr_obs::record_s3(true, crate::instr_obs::S3Purpose::Wal, 1, size);
        }
        r
    }
}

impl WalObjectBackend for S3WalBackend {
    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        self.put_object(key, bytes, true)
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        self.put_object(key, bytes, false)
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, KoshaError> {
        let full = self.key(key);
        let store = Arc::clone(&self.store);
        let r = self.call("get", async move {
            match store.get_bytes(&full, GetOptions::default()).await {
                Ok(out) => Ok(Some(out.bytes)),
                Err(ObjectStoreError::NotFound(_)) => Ok(None),
                Err(e) => Err(e.into_wal_error(false)),
            }
        });
        if let Ok(Some(b)) = &r {
            let _p = crate::instr_obs::s3_purpose(crate::instr_obs::S3Purpose::Wal);
            crate::instr_obs::record_s3(false, crate::instr_obs::S3Purpose::Wal, 1, b.len() as u64);
        }
        r
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, KoshaError> {
        let full = self.key(prefix);
        let strip = join_s3_key(&self.prefix, "");
        let strip = if strip.is_empty() {
            String::new()
        } else {
            format!("{}/", strip.trim_end_matches('/'))
        };
        let store = Arc::clone(&self.store);
        self.call("list", async move {
            let mut keys = Vec::new();
            let mut token: Option<String> = None;
            loop {
                let page = store
                    .list_page(&full, None, token.as_deref())
                    .await
                    .map_err(|e| e.into_wal_error(false))?;
                for obj in page.objects {
                    keys.push(obj.key.strip_prefix(&strip).unwrap_or(&obj.key).to_owned());
                }
                match page.next_token {
                    Some(next) => token = Some(next),
                    None => break,
                }
            }
            Ok(keys)
        })
    }

    fn delete(&self, keys: &[String]) -> Result<(), KoshaError> {
        let keys: Vec<String> = keys.iter().map(|k| self.key(k)).collect();
        let store = Arc::clone(&self.store);
        self.call("delete", async move {
            store
                .delete_batch(&keys)
                .await
                .map_err(|e| e.into_wal_error(false))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::s3_storage::{capture, SseConfig};

    const DEFAULT_KEY: &str = "arn:aws:kms:us-east-1:111122223333:key/default";

    fn backend(sse: SseConfig, tag: &str) -> (S3WalBackend, capture::CaptureRequests) {
        let root = std::env::temp_dir().join(format!("kosha-wal-sse-{tag}-{}", std::process::id()));
        let (storage, capture) = capture::storage(root, "kosha", sse);
        let backend = S3WalBackend::new(&storage, Duration::from_secs(10)).unwrap();
        (backend, capture)
    }

    #[test]
    fn wal_puts_use_the_default_key_never_a_tenant_key() {
        let sse = SseConfig::from_lookup(|name| match name {
            "KOSHA_S3_SSE" => Some("aws:kms".into()),
            "KOSHA_S3_SSE_KMS_KEY_ID" => Some(DEFAULT_KEY.into()),
            "KOSHA_S3_TENANT_KMS_KEYS" => Some("_wal=alias/wal,acme=alias/acme".into()),
            _ => None,
        })
        .unwrap();
        let (wal, capture) = backend(sse, "kms");
        assert!(wal
            .put_if_absent("_wal/ingest-0/00000000000000000001.bin", b"group")
            .is_err());
        assert!(wal.put("_wal/ingest-0/meta/sequence", b"1").is_err());
        let requests = capture.take();
        assert_eq!(requests.len(), 2, "{requests:?}");
        // The conditional put keeps its precondition alongside SSE.
        assert_eq!(requests[0].header("if-none-match"), Some("*"));
        assert_eq!(requests[1].header("if-none-match"), None);
        for request in &requests {
            assert!(
                request.uri.contains("/bucket/kosha/_wal/ingest-0/"),
                "{}",
                request.uri
            );
            assert_eq!(
                request.header("x-amz-server-side-encryption"),
                Some("aws:kms")
            );
            assert_eq!(
                request.header("x-amz-server-side-encryption-aws-kms-key-id"),
                Some(DEFAULT_KEY)
            );
        }
    }

    #[test]
    fn wal_puts_without_sse_send_no_encryption_headers() {
        let (wal, capture) = backend(SseConfig::default(), "none");
        assert!(wal.put_if_absent("_wal/ingest-0/a.bin", b"group").is_err());
        let requests = capture.take();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].sse_headers().is_empty(), "{:?}", requests[0]);
    }
}
