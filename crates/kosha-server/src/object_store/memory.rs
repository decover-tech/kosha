//! Deterministic in-memory [`ObjectStore`] implementation for conformance,
//! fencing, and cold-read unit tests (#816).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::{
    BoxFuture, GetBytesOutput, GetOptions, GetStreamOutput, IncompleteUpload, ListObjectEntry,
    ListPage, ObjectHead, ObjectStore, ObjectStoreError, PutCondition, PutOptions, PutResult,
    StoreBackendKind, StreamBody, VersionEntry, VersionListPage,
};
use crate::s3_storage::ObjectSse;

#[derive(Debug, Clone)]
struct StoredObject {
    data: Vec<u8>,
    generation: u64,
    etag: String,
    last_modified_ms: u64,
    live: bool,
}

#[derive(Debug, Default)]
struct Inner {
    /// Key -> all generations ever written (sorted ascending by generation).
    /// The last entry with `live == true` is the current version.
    history: BTreeMap<String, Vec<StoredObject>>,
}

impl Inner {
    fn current(&self, key: &str) -> Option<&StoredObject> {
        self.history
            .get(key)
            .and_then(|v| v.last())
            .filter(|obj| obj.live)
    }
}

/// Thread-safe in-memory [`ObjectStore`] with full generation versioning,
/// atomic conditional writes (`IfAbsent`, `IfGenerationMatch`, `IfMatch`),
/// ranged GETs, and configurable page sizes.
#[derive(Debug)]
pub(crate) struct InMemoryObjectStore {
    bucket: String,
    inner: Mutex<Inner>,
    next_generation: AtomicU64,
    max_page_size: usize,
}

impl InMemoryObjectStore {
    pub(crate) fn new(bucket: impl Into<String>) -> Self {
        Self::with_page_size(bucket, 1000)
    }

    pub(crate) fn with_page_size(bucket: impl Into<String>, max_page_size: usize) -> Self {
        Self {
            bucket: bucket.into(),
            inner: Mutex::new(Inner::default()),
            next_generation: AtomicU64::new(1),
            max_page_size: max_page_size.max(1),
        }
    }

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }

    fn write_locked(
        &self,
        inner: &mut Inner,
        key: &str,
        data: Vec<u8>,
        condition: &PutCondition,
    ) -> Result<PutResult, ObjectStoreError> {
        let current = inner.current(key);
        match condition {
            PutCondition::None => {}
            PutCondition::IfAbsent => {
                if current.is_some() {
                    return Err(ObjectStoreError::PreconditionFailed(format!(
                        "object {key} already exists (IfAbsent)"
                    )));
                }
            }
            PutCondition::IfGenerationMatch(expected) => match current {
                Some(obj) if obj.generation == *expected => {}
                None if *expected == 0 => {}
                other => {
                    return Err(ObjectStoreError::PreconditionFailed(format!(
                        "generation mismatch on {key}: expected {expected}, actual {:?}",
                        other.map(|o| o.generation)
                    )));
                }
            },
            PutCondition::IfMatch(expected) => match current {
                Some(obj) if obj.etag == *expected => {}
                _ => {
                    return Err(ObjectStoreError::PreconditionFailed(format!(
                        "etag mismatch on {key}: expected {expected}"
                    )));
                }
            },
        }

        let generation = self.next_generation.fetch_add(1, Ordering::SeqCst);
        let crc = crc32fast::hash(&data);
        let etag = format!("\"{crc:08x}-{generation}\"");
        let entry = StoredObject {
            data,
            generation,
            etag: etag.clone(),
            last_modified_ms: Self::now_ms(),
            live: true,
        };
        let versions = inner.history.entry(key.to_string()).or_default();
        if let Some(prev) = versions.last_mut() {
            prev.live = false;
        }
        versions.push(entry);
        Ok(PutResult {
            etag: Some(etag),
            generation: Some(generation),
        })
    }

    fn read_checked(
        &self,
        key: &str,
        opts: &GetOptions,
    ) -> Result<GetBytesOutput, ObjectStoreError> {
        let inner = self.inner.lock().unwrap();
        let Some(obj) = inner.current(key) else {
            return Err(ObjectStoreError::NotFound(format!(
                "object not found: {key}"
            )));
        };
        if let Some(ref want) = opts.if_match {
            if obj.etag != *want {
                return Err(ObjectStoreError::PreconditionFailed(format!(
                    "etag mismatch on GET {key}"
                )));
            }
        }
        if let Some(want_gen) = opts.if_generation_match {
            if obj.generation != want_gen {
                return Err(ObjectStoreError::PreconditionFailed(format!(
                    "generation mismatch on GET {key}"
                )));
            }
        }
        let total_size = obj.data.len() as u64;
        let bytes = match opts.range {
            None => obj.data.clone(),
            Some(range) => {
                if range.start >= total_size {
                    return Err(ObjectStoreError::RangeNotSatisfiable(format!(
                        "range start {} >= len {total_size} for {key}",
                        range.start
                    )));
                }
                let end = range.end.min(total_size);
                obj.data[range.start as usize..end as usize].to_vec()
            }
        };
        Ok(GetBytesOutput {
            bytes,
            total_size,
            etag: Some(obj.etag.clone()),
            generation: Some(obj.generation),
        })
    }
}

impl ObjectStore for InMemoryObjectStore {
    fn kind(&self) -> StoreBackendKind {
        StoreBackendKind::Gcs
    }

    fn bucket(&self) -> &str {
        &self.bucket
    }

    fn body_deadline(&self, _bytes: u64) -> Option<Duration> {
        None
    }

    fn put_bytes<'a>(
        &'a self,
        key: &'a str,
        data: Vec<u8>,
        opts: PutOptions,
    ) -> BoxFuture<'a, Result<PutResult, ObjectStoreError>> {
        Box::pin(async move {
            let mut inner = self.inner.lock().unwrap();
            self.write_locked(&mut inner, key, data, &opts.condition)
        })
    }

    fn put_file<'a>(
        &'a self,
        key: &'a str,
        path: PathBuf,
        _sse: Option<ObjectSse>,
        _part_slots: Arc<tokio::sync::Semaphore>,
    ) -> BoxFuture<'a, Result<(u64, u32), ObjectStoreError>> {
        Box::pin(async move {
            let data = tokio::fs::read(&path).await.map_err(|e| {
                ObjectStoreError::Permanent(format!("read {}: {e}", path.display()))
            })?;
            let size = data.len() as u64;
            let crc = crc32fast::hash(&data);
            let mut inner = self.inner.lock().unwrap();
            self.write_locked(&mut inner, key, data, &PutCondition::None)?;
            Ok((size, crc))
        })
    }

    fn get_bytes<'a>(
        &'a self,
        key: &'a str,
        opts: GetOptions,
    ) -> BoxFuture<'a, Result<GetBytesOutput, ObjectStoreError>> {
        Box::pin(async move { self.read_checked(key, &opts) })
    }

    fn get_stream<'a>(
        &'a self,
        key: &'a str,
        opts: GetOptions,
    ) -> BoxFuture<'a, Result<GetStreamOutput, ObjectStoreError>> {
        Box::pin(async move {
            let out = self.read_checked(key, &opts)?;
            let len = out.bytes.len() as u64;
            Ok(GetStreamOutput {
                body: StreamBody::from_vec(out.bytes),
                len,
                total_size: out.total_size,
                etag: out.etag,
                generation: out.generation,
            })
        })
    }

    fn head<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<ObjectHead, ObjectStoreError>> {
        Box::pin(async move {
            let inner = self.inner.lock().unwrap();
            let Some(obj) = inner.current(key) else {
                return Err(ObjectStoreError::NotFound(format!(
                    "object not found: {key}"
                )));
            };
            Ok(ObjectHead {
                size: obj.data.len() as u64,
                etag: Some(obj.etag.clone()),
                generation: Some(obj.generation),
                last_modified_ms: Some(obj.last_modified_ms),
            })
        })
    }

    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        delimiter: Option<&'a str>,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ListPage, ObjectStoreError>> {
        Box::pin(async move {
            let inner = self.inner.lock().unwrap();
            let start_idx: usize = token.and_then(|t| t.parse().ok()).unwrap_or(0);

            enum Item {
                Obj(ListObjectEntry),
                Prefix(String),
            }

            let mut seen_prefixes: BTreeSet<String> = BTreeSet::new();
            let mut all_items: Vec<Item> = Vec::new();

            for (key, versions) in &inner.history {
                if !key.starts_with(prefix) {
                    continue;
                }
                let Some(obj) = versions.last().filter(|o| o.live) else {
                    continue;
                };
                if let Some(delim) = delimiter {
                    let rest = &key[prefix.len()..];
                    if let Some(pos) = rest.find(delim) {
                        let cp = format!("{}{}", prefix, &rest[..pos + delim.len()]);
                        if seen_prefixes.insert(cp.clone()) {
                            all_items.push(Item::Prefix(cp));
                        }
                        continue;
                    }
                }
                all_items.push(Item::Obj(ListObjectEntry {
                    key: key.clone(),
                    size: obj.data.len() as u64,
                    last_modified_ms: Some(obj.last_modified_ms),
                    etag: Some(obj.etag.clone()),
                    generation: Some(obj.generation),
                }));
            }

            let total = all_items.len();
            let end_idx = (start_idx + self.max_page_size).min(total);
            let mut page = ListPage::default();
            if start_idx < total {
                for item in all_items.drain(start_idx..end_idx) {
                    match item {
                        Item::Obj(o) => page.objects.push(o),
                        Item::Prefix(p) => page.common_prefixes.push(p),
                    }
                }
            }
            if end_idx < total {
                page.next_token = Some(end_idx.to_string());
            }
            Ok(page)
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            let mut inner = self.inner.lock().unwrap();
            if let Some(versions) = inner.history.get_mut(key) {
                if let Some(last) = versions.last_mut() {
                    last.live = false;
                }
            }
            Ok(())
        })
    }

    fn delete_batch<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            let mut inner = self.inner.lock().unwrap();
            for key in keys {
                if let Some(versions) = inner.history.get_mut(key) {
                    if let Some(last) = versions.last_mut() {
                        last.live = false;
                    }
                }
            }
            Ok(())
        })
    }

    fn copy<'a>(
        &'a self,
        src_key: &'a str,
        dst_key: &'a str,
        _size_hint: u64,
        _sse: Option<ObjectSse>,
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            let mut inner = self.inner.lock().unwrap();
            let Some(data) = inner.current(src_key).map(|o| o.data.clone()) else {
                return Err(ObjectStoreError::NotFound(format!(
                    "copy source not found: {src_key}"
                )));
            };
            self.write_locked(&mut inner, dst_key, data, &PutCondition::None)?;
            Ok(())
        })
    }

    fn list_versions_page<'a>(
        &'a self,
        prefix: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<VersionListPage, ObjectStoreError>> {
        Box::pin(async move {
            let inner = self.inner.lock().unwrap();
            let start_idx: usize = token.and_then(|t| t.parse().ok()).unwrap_or(0);
            let mut all = Vec::new();
            for (key, versions) in &inner.history {
                if !key.starts_with(prefix) {
                    continue;
                }
                for v in versions {
                    all.push(VersionEntry {
                        key: key.clone(),
                        version_id: v.generation.to_string(),
                    });
                }
            }
            let total = all.len();
            let end_idx = (start_idx + self.max_page_size).min(total);
            let entries = if start_idx < total {
                all[start_idx..end_idx].to_vec()
            } else {
                Vec::new()
            };
            let next_token = (end_idx < total).then(|| end_idx.to_string());
            Ok(VersionListPage {
                entries,
                next_token,
            })
        })
    }

    fn delete_versions<'a>(
        &'a self,
        entries: &'a [VersionEntry],
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move {
            let mut inner = self.inner.lock().unwrap();
            for entry in entries {
                if let Ok(gen) = entry.version_id.parse::<u64>() {
                    if let Some(versions) = inner.history.get_mut(&entry.key) {
                        versions.retain(|v| v.generation != gen);
                        if versions.is_empty() {
                            inner.history.remove(&entry.key);
                        }
                    }
                }
            }
            Ok(())
        })
    }

    fn list_incomplete_uploads<'a>(
        &'a self,
        _prefix: &'a str,
    ) -> BoxFuture<'a, Result<Vec<IncompleteUpload>, ObjectStoreError>> {
        Box::pin(async move { Ok(Vec::new()) })
    }

    fn abort_incomplete_upload<'a>(
        &'a self,
        _key: &'a str,
        _upload_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ObjectStoreError>> {
        Box::pin(async move { Ok(()) })
    }

    fn presign_get<'a>(
        &'a self,
        key: &'a str,
        expires_in: Duration,
    ) -> BoxFuture<'a, Result<String, ObjectStoreError>> {
        Box::pin(async move {
            Ok(format!(
                "memory://{}/{}?expires={}",
                self.bucket,
                key,
                expires_in.as_secs()
            ))
        })
    }
}
