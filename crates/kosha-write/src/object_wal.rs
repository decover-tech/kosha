//! WAL on an object store (#236): acknowledged writes survive the loss of
//! the ingest node's disk.
//!
//! One writer stream lives under `_wal/{writer_id}/`:
//! - `{key:020}.bin`: one group commit, the same v3 frames the local WAL
//!   writes. `key` is the LSN after the previous group's last record (or,
//!   after a writer restart, `2^32` past it), and
//!   the object is created with a conditional put (`If-None-Match: *`), so
//!   two processes that append to one stream race for the same key and
//!   exactly one wins (see [`WalWriter`](crate::wal::WalWriter)).
//! - `meta/origin`: the stream's origin, created once. Manifests name it in
//!   `wal_origin`, so a replacement node with an empty disk recognizes the
//!   checkpoints its predecessor published.
//! - `meta/sequence`: the LSN high-water mark, written before reclaimed
//!   objects are deleted so their LSNs are never reused.
//! - `meta/frontier-{epoch:020}`: a key below which every group is
//!   resolved, one per writer epoch. Several groups are put at once, so a
//!   later one can land first; readers take nothing at or past the newest
//!   epoch's frontier, and trust it only while the gate (below) is listed.
//! - `meta/epoch-{n:020}` (and the hint `meta/epoch`): claimed by each
//!   writer process when it opens the stream, so an older one stops before
//!   acknowledging a group the newer one did not list.
//! - an empty object (a v1 file with no records) at the key right after
//!   the newest object an opener listed, which fences the previous writer's
//!   next lone group, and a 4-byte object at key `2^62` that makes readers
//!   from before the frontier fail instead of reading past a group in
//!   flight. See [`WalWriter`](crate::wal::WalWriter).
//!
//! [`ObjectWalStore`] is storage-agnostic: it talks to a
//! [`WalObjectBackend`]. The server's S3 backend lives in `kosha-server`
//! (behind its `s3` feature); [`MemoryObjectBackend`] is an in-memory
//! backend with fault injection for tests and benchmarks.
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kosha_core::KoshaError;

use crate::wal::{LocalWalStore, WalStore};

/// The object operations a WAL stream needs. Keys are relative to the
/// backend's own root (an S3 backend prepends its bucket prefix).
pub trait WalObjectBackend: Send + Sync + std::fmt::Debug {
    /// Create `key` unless it exists. An existing key fails with
    /// [`std::io::ErrorKind::AlreadyExists`] and is left unchanged.
    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError>;
    /// Create or replace `key`.
    fn put(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError>;
    /// `None` when the key does not exist.
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, KoshaError>;
    /// Every key starting with `prefix`, in any order.
    fn list(&self, prefix: &str) -> Result<Vec<String>, KoshaError>;
    /// Delete keys; missing keys are not an error.
    fn delete(&self, keys: &[String]) -> Result<(), KoshaError>;
}

/// A WAL stream on an object store. See the module docs for the layout.
#[derive(Debug, Clone)]
pub struct ObjectWalStore {
    backend: Arc<dyn WalObjectBackend>,
    root: String,
}

impl ObjectWalStore {
    /// The stream of `writer_id` (`[A-Za-z0-9._-]`, at most 128 bytes).
    /// Each ingest process that runs at the same time needs its own id;
    /// a replacement for a lost node reuses the lost node's id.
    pub fn new(backend: Arc<dyn WalObjectBackend>, writer_id: &str) -> Result<Self, KoshaError> {
        let valid = !writer_id.is_empty()
            && writer_id.len() <= 128
            && writer_id != "."
            && writer_id != ".."
            && writer_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if !valid {
            return Err(wal_error(format!(
                "invalid WAL writer id {writer_id:?}: use 1-128 of [A-Za-z0-9._-]"
            )));
        }
        Ok(Self {
            backend,
            root: format!("_wal/{writer_id}"),
        })
    }

    /// Key prefix of this stream, relative to the backend root.
    pub fn root(&self) -> &str {
        &self.root
    }

    fn object_key(&self, key: u64) -> String {
        format!("{}/{key:020}.bin", self.root)
    }

    fn meta_key(&self, name: &str) -> String {
        format!("{}/meta/{name}", self.root)
    }

    /// Fail unless the backend rejects a second create of one key. A store
    /// that ignores `If-None-Match` would let two writers overwrite each
    /// other's groups, so the server refuses to start on one.
    pub fn verify_conditional_put(&self) -> Result<(), KoshaError> {
        let probe = self.meta_key(&format!("probe-{}", uuid::Uuid::new_v4()));
        self.backend.put_if_absent(&probe, b"1")?;
        let second = self.backend.put_if_absent(&probe, b"2");
        let stored = self.backend.get(&probe);
        self.backend.delete(std::slice::from_ref(&probe)).ok();
        match second {
            Err(KoshaError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
            Ok(()) => {
                return Err(wal_error(
                    "object store accepted a second If-None-Match: * put of one key; \
                     the S3 WAL needs conditional writes"
                        .into(),
                ))
            }
        }
        match stored? {
            Some(bytes) if bytes == b"1" => Ok(()),
            _ => Err(wal_error(
                "object store replaced an object on a rejected conditional put".into(),
            )),
        }
    }
}

impl WalStore for ObjectWalStore {
    fn append_batch(&self, first_lsn: u64, bytes: &[u8]) -> Result<(), KoshaError> {
        self.backend
            .put_if_absent(&self.object_key(first_lsn), bytes)
    }

    fn conditional(&self) -> bool {
        true
    }

    fn list(&self) -> Result<Vec<u64>, KoshaError> {
        let prefix = format!("{}/", self.root);
        let mut keys: Vec<u64> = self
            .backend
            .list(&prefix)?
            .iter()
            .filter_map(|key| {
                let name = key.strip_prefix(&prefix)?.strip_suffix(".bin")?;
                (name.len() == 20 && name.bytes().all(|b| b.is_ascii_digit()))
                    .then(|| name.parse().ok())
                    .flatten()
            })
            .collect();
        keys.sort_unstable();
        Ok(keys)
    }

    fn read(&self, first_lsn: u64) -> Result<Vec<u8>, KoshaError> {
        let key = self.object_key(first_lsn);
        self.backend
            .get(&key)?
            .ok_or_else(|| KoshaError::NotFound(format!("WAL object {key}")))
    }

    fn delete(&self, first_lsns: &[u64]) -> Result<(), KoshaError> {
        if first_lsns.is_empty() {
            return Ok(());
        }
        let keys: Vec<String> = first_lsns.iter().map(|k| self.object_key(*k)).collect();
        self.backend.delete(&keys)
    }

    fn truncate_torn_tail(&self, first_lsn: u64, complete_len: usize) -> Result<(), KoshaError> {
        // Objects land whole, so this only repairs an object that was
        // copied torn from a local WAL. Keep the original aside first.
        let bytes = self.read(first_lsn)?;
        self.backend
            .put(&format!("{}/torn/{first_lsn:020}.bin", self.root), &bytes)?;
        if complete_len == 0 {
            self.delete(&[first_lsn])
        } else {
            self.backend
                .put(&self.object_key(first_lsn), &bytes[..complete_len])
        }
    }

    fn read_meta(&self, name: &str) -> Result<Option<Vec<u8>>, KoshaError> {
        self.backend.get(&self.meta_key(name))
    }

    fn write_meta(&self, name: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        self.backend.put(&self.meta_key(name), bytes)
    }

    fn delete_meta(&self, names: &[String]) -> Result<(), KoshaError> {
        if names.is_empty() {
            return Ok(());
        }
        let keys: Vec<String> = names.iter().map(|name| self.meta_key(name)).collect();
        self.backend.delete(&keys)
    }

    fn create_meta(&self, name: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        self.try_create_meta(name, bytes).map(|_| ())
    }

    fn try_create_meta(&self, name: &str, bytes: &[u8]) -> Result<bool, KoshaError> {
        match self.backend.put_if_absent(&self.meta_key(name), bytes) {
            Ok(()) => Ok(true),
            Err(KoshaError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(false),
            Err(other) => Err(other),
        }
    }
}

/// Whether `key` (as a backend lists it) is a WAL group object, not the
/// stream gate (see [`WalWriter`](crate::wal::WalWriter)). For tests and
/// tools that count a stream's objects.
pub fn is_group_object(key: &str) -> bool {
    key.ends_with(".bin") && !key.ends_with(&format!("/{:020}.bin", crate::wal::GATE_KEY))
}

/// Copy a local WAL directory into `remote` before a writer opens it, for
/// switching `KOSHA_WAL_MODE` from `local` to `s3`. Files keep their keys
/// and bytes and the stream takes the local origin and sequence, so the
/// published `wal_checkpoint`/`wal_origin` of every manifest keeps its
/// meaning. The directory is then renamed to `_wal.migrated-{unix secs}`
/// (kept, not deleted). Returns the number of files copied.
///
/// Fails, changing nothing locally, when the remote stream already belongs
/// to a different origin: drain one side first (flush every namespace).
/// Safe to rerun after a crash part-way through.
pub fn migrate_local_wal(local_dir: &Path, remote: &dyn WalStore) -> Result<usize, KoshaError> {
    let local = LocalWalStore::new(local_dir.to_path_buf());
    let files = local.list()?;
    if files.is_empty() {
        return Ok(0);
    }
    let local_origin = local.read_meta("origin")?;
    if let Some(origin) = &local_origin {
        remote.create_meta("origin", origin)?;
        let remote_origin = remote.read_meta("origin")?;
        if remote_origin.as_ref() != Some(origin) {
            return Err(wal_error(format!(
                "local WAL {} (origin {}) still holds {} file(s) and the remote WAL stream \
                 belongs to origin {}: flush every namespace in one mode before switching",
                local_dir.display(),
                String::from_utf8_lossy(origin),
                files.len(),
                String::from_utf8_lossy(&remote_origin.unwrap_or_default()),
            )));
        }
    }
    let sequence = |store: &dyn WalStore| -> Result<u64, KoshaError> {
        Ok(store
            .read_meta("sequence")?
            .and_then(|b| String::from_utf8(b).ok())
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0))
    };
    let local_sequence = sequence(&local)?;
    if local_sequence > sequence(remote)? {
        remote.write_meta("sequence", local_sequence.to_string().as_bytes())?;
    }
    // Deleted namespaces whose records the copied files still hold.
    let local_discarded = crate::wal::read_discarded(&local)?;
    if !local_discarded.is_empty() {
        let mut discarded = crate::wal::read_discarded(remote)?;
        for (namespace, through) in local_discarded {
            let entry = discarded.entry(namespace).or_insert(0);
            *entry = (*entry).max(through);
        }
        crate::wal::write_discarded(remote, &discarded)?;
    }
    for file in &files {
        let bytes = local.read(*file)?;
        match remote.append_batch(*file, &bytes) {
            Ok(()) => {}
            Err(KoshaError::Io(e)) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                if remote.read(*file)? != bytes {
                    return Err(wal_error(format!(
                        "remote WAL object {file} differs from local WAL file {}",
                        local_dir.display()
                    )));
                }
            }
            Err(e) => return Err(e),
        }
    }
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let parent = local_dir.parent().unwrap_or(Path::new("."));
    let name = local_dir
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "_wal".into());
    std::fs::rename(local_dir, parent.join(format!("{name}.migrated-{stamp}")))?;
    std::fs::File::open(parent)?.sync_all()?;
    Ok(files.len())
}

/// In-memory [`WalObjectBackend`] with S3's conditional-put semantics and
/// fault injection, for tests and benchmarks. Clones share the same
/// objects, like two processes pointed at one bucket.
#[derive(Debug, Clone, Default)]
pub struct MemoryObjectBackend {
    inner: Arc<MemoryInner>,
}

#[derive(Debug, Default)]
struct MemoryInner {
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    /// The next N puts fail without storing anything.
    fail_puts: AtomicUsize,
    /// The next N puts store the object and then report a failure, like a
    /// timeout whose request still landed.
    lose_put_replies: AtomicUsize,
    /// The next N conditional puts store the object and then report a
    /// conflict, like an SDK retry of a landed put that gets HTTP 412.
    conflict_put_replies: AtomicUsize,
    /// The next N conditional puts store nothing and report a conflict,
    /// like S3's 409 while an earlier put of the key is still in flight.
    phantom_conflicts: AtomicUsize,
    /// The next N gets fail, like an unreachable store.
    fail_gets: AtomicUsize,
    /// Runs once before the next get of a group object.
    before_group_get: GroupGetHook,
    /// Injected put and get failures are transient
    /// ([`KoshaError::StorageUnavailable`], a throttled or 5xx store)
    /// rather than plain I/O errors.
    transient_failures: std::sync::atomic::AtomicBool,
    /// Simulated put latency: fixed part, and nanoseconds per byte.
    latency: Mutex<(Duration, u64)>,
    puts: AtomicU64,
    put_attempts: AtomicU64,
    gets: AtomicU64,
}

/// A one-shot callback; `Debug` so [`MemoryInner`] can derive it.
#[derive(Default)]
struct GroupGetHook(Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl std::fmt::Debug for GroupGetHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GroupGetHook")
    }
}

impl MemoryObjectBackend {
    pub fn new() -> Self {
        Self::default()
    }

    /// Make injected put and get failures transient
    /// ([`KoshaError::StorageUnavailable`]).
    pub fn fail_transiently(&self, transient: bool) {
        self.inner
            .transient_failures
            .store(transient, Ordering::SeqCst);
    }

    /// An injected failure of `what`; `maybe_applied` when the request
    /// took effect although it reports a failure.
    fn injected(&self, what: &str, maybe_applied: bool) -> KoshaError {
        let message = format!("injected object store {what} failure");
        if self.inner.transient_failures.load(Ordering::SeqCst) {
            KoshaError::storage_unavailable(message, maybe_applied)
        } else if maybe_applied {
            std::io::Error::new(std::io::ErrorKind::TimedOut, message).into()
        } else {
            std::io::Error::other(message).into()
        }
    }

    /// Fail the next `n` puts (nothing is stored).
    pub fn fail_next_puts(&self, n: usize) {
        self.inner.fail_puts.store(n, Ordering::SeqCst);
    }

    /// Store the next `n` puts but report them as failed.
    pub fn lose_next_put_replies(&self, n: usize) {
        self.inner.lose_put_replies.store(n, Ordering::SeqCst);
    }

    /// Store the next `n` conditional puts but report a conflict.
    pub fn conflict_next_put_replies(&self, n: usize) {
        self.inner.conflict_put_replies.store(n, Ordering::SeqCst);
    }

    /// Report a conflict for the next `n` conditional puts without storing.
    pub fn phantom_conflict_next_puts(&self, n: usize) {
        self.inner.phantom_conflicts.store(n, Ordering::SeqCst);
    }

    /// Fail the next `n` gets.
    pub fn fail_next_gets(&self, n: usize) {
        self.inner.fail_gets.store(n, Ordering::SeqCst);
    }

    /// Run `hook` once, right before the next get of a group object
    /// (`{key:020}.bin`): a reader that has listed the stream and not yet
    /// read what it listed, e.g. to reclaim objects in that window.
    pub fn before_next_group_get(&self, hook: impl FnOnce() + Send + 'static) {
        *self.inner.before_group_get.0.lock().unwrap() = Some(Box::new(hook));
    }

    /// Every put sleeps `fixed + bytes * nanos_per_byte`.
    pub fn set_put_latency(&self, fixed: Duration, nanos_per_byte: u64) {
        *self.inner.latency.lock().unwrap() = (fixed, nanos_per_byte);
    }

    /// Puts sent so far, whatever their outcome.
    pub fn put_attempts(&self) -> u64 {
        self.inner.put_attempts.load(Ordering::SeqCst)
    }

    /// Successful puts so far (conditional and plain).
    pub fn puts(&self) -> u64 {
        self.inner.puts.load(Ordering::SeqCst)
    }

    /// Gets sent so far, whatever their outcome.
    pub fn gets(&self) -> u64 {
        self.inner.gets.load(Ordering::SeqCst)
    }

    /// Every stored key, sorted.
    pub fn keys(&self) -> Vec<String> {
        self.inner.objects.lock().unwrap().keys().cloned().collect()
    }

    fn take(counter: &AtomicUsize) -> bool {
        let mut current = counter.load(Ordering::SeqCst);
        while current > 0 {
            match counter.compare_exchange(current, current - 1, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
        false
    }

    fn store(&self, key: &str, bytes: &[u8], conditional: bool) -> Result<(), KoshaError> {
        self.inner.put_attempts.fetch_add(1, Ordering::SeqCst);
        let (fixed, per_byte) = *self.inner.latency.lock().unwrap();
        let delay = fixed + Duration::from_nanos(per_byte.saturating_mul(bytes.len() as u64));
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        // The writer puts `meta/frontier` from a background thread at times
        // a test does not control; injected faults are for the calls a test
        // makes happen, so the frontier never consumes one.
        let take = |counter: &AtomicUsize| !key.contains("/meta/frontier-") && Self::take(counter);
        if take(&self.inner.fail_puts) {
            return Err(self.injected("put", false));
        }
        if conditional && take(&self.inner.phantom_conflicts) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("conditional request conflict: {key}"),
            )
            .into());
        }
        {
            let mut objects = self.inner.objects.lock().unwrap();
            if conditional && objects.contains_key(key) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AlreadyExists,
                    format!("precondition failed: {key} exists"),
                )
                .into());
            }
            objects.insert(key.to_owned(), bytes.to_vec());
        }
        self.inner.puts.fetch_add(1, Ordering::SeqCst);
        if conditional && take(&self.inner.conflict_put_replies) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("precondition failed: {key} exists"),
            )
            .into());
        }
        if take(&self.inner.lose_put_replies) {
            return Err(self.injected("lost put reply", true));
        }
        Ok(())
    }
}

impl WalObjectBackend for MemoryObjectBackend {
    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        self.store(key, bytes, true)
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        self.store(key, bytes, false)
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, KoshaError> {
        self.inner.gets.fetch_add(1, Ordering::SeqCst);
        if Self::take(&self.inner.fail_gets) {
            return Err(self.injected("get", false));
        }
        if key.ends_with(".bin") && !key.contains("/torn/") {
            let hook = self.inner.before_group_get.0.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        Ok(self.inner.objects.lock().unwrap().get(key).cloned())
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, KoshaError> {
        Ok(self
            .inner
            .objects
            .lock()
            .unwrap()
            .range(prefix.to_owned()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(key, _)| key.clone())
            .collect())
    }

    fn delete(&self, keys: &[String]) -> Result<(), KoshaError> {
        let mut objects = self.inner.objects.lock().unwrap();
        for key in keys {
            objects.remove(key);
        }
        Ok(())
    }
}

fn wal_error(message: String) -> KoshaError {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message).into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::{encode_wal_file, GroupCommitConfig, WalReader, WalWriter};
    use kosha_core::{Document, DocumentId, Field, NamespaceId, WalRecord};
    use std::sync::Barrier;

    fn doc(id: &str) -> Document {
        Document {
            id: DocumentId(id.into()),
            fields: vec![Field::text("body", id)],
        }
    }

    fn store(backend: &MemoryObjectBackend, writer: &str) -> Arc<dyn WalStore> {
        Arc::new(ObjectWalStore::new(Arc::new(backend.clone()), writer).unwrap())
    }

    fn open(backend: &MemoryObjectBackend) -> (WalWriter, Vec<String>) {
        let (writer, records) =
            WalWriter::open(store(backend, "ingest-0"), GroupCommitConfig::default()).unwrap();
        let ids = records
            .iter()
            .flat_map(|(_, r)| r.documents.iter().map(|d| d.id.0.clone()))
            .collect();
        (writer, ids)
    }

    fn ns() -> NamespaceId {
        NamespaceId("t/ns".into())
    }

    #[test]
    fn read_only_replay_resumes_inside_a_group_after_indexer_loss() {
        let backend = MemoryObjectBackend::new();
        let stream = store(&backend, "ingest-0");
        assert!(WalReader::open(stream.clone()).unwrap().is_none());
        assert!(backend.keys().is_empty());
        let (writer, _) = open(&backend);
        let other = NamespaceId("t/other".into());
        let lsns = writer
            .append_records(&[
                WalRecord::new(ns(), vec![doc("published")]),
                WalRecord::new(other.clone(), vec![doc("other")]),
                WalRecord::new(ns(), vec![doc("pending")]),
            ])
            .unwrap();
        writer.sync_frontier().unwrap();
        let reader = WalReader::open(stream.clone()).unwrap().unwrap();
        assert_eq!(reader.origin(), writer.origin());
        let pending = reader.read_namespace(&ns(), lsns[0], lsns[2]).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].0, lsns[2]);
        assert_eq!(pending[0].1.documents[0].id.0, "pending");
        drop(reader);

        let tail = writer
            .append_delete(&ns(), vec![DocumentId("pending".into())])
            .unwrap();
        writer.sync_frontier().unwrap();
        let keys = backend.keys();
        let replacement = WalReader::open(stream).unwrap().unwrap();
        assert!(replacement
            .read_namespace(&ns(), lsns[0], lsns[1])
            .unwrap()
            .is_empty());
        let replay = replacement.read_namespace(&ns(), lsns[0], tail).unwrap();
        assert_eq!(
            replay.iter().map(|(lsn, _)| *lsn).collect::<Vec<_>>(),
            [lsns[2], tail]
        );
        assert_eq!(replay[1].1.deleted_ids, [DocumentId("pending".into())]);
        assert_eq!(backend.keys(), keys);

        writer.discard_namespace(&ns()).unwrap();
        assert!(replacement
            .read_namespace(&ns(), 0, tail)
            .unwrap()
            .is_empty());
        assert_eq!(
            replacement.read_namespace(&other, 0, tail).unwrap().len(),
            1
        );
    }

    #[test]
    fn read_only_replay_fails_on_a_torn_group_without_repairing_it() {
        let backend = MemoryObjectBackend::new();
        let stream = store(&backend, "ingest-0");
        let (writer, _) = open(&backend);
        let lsn = writer.append(&ns(), &[doc("complete")]).unwrap() + 1;
        let mut torn = encode_wal_file(&[(lsn, WalRecord::new(ns(), vec![doc("torn")]))]);
        torn.pop();
        stream.append_batch(lsn, &torn).unwrap();
        // As if the writer had resolved the torn group: readers take
        // nothing at or past the frontier. (Its own frontier write for the
        // group above goes first, so it cannot land after this one.)
        writer.sync_frontier().unwrap();
        stream
            .write_meta(
                &format!("frontier-{:020}", 1),
                (lsn + 1).to_string().as_bytes(),
            )
            .unwrap();
        let reader = WalReader::open(stream.clone()).unwrap().unwrap();
        assert!(matches!(
            reader.read_namespace(&ns(), 0, lsn),
            Err(KoshaError::Io(error)) if error.kind() == std::io::ErrorKind::UnexpectedEof
        ));
        assert_eq!(stream.read(lsn).unwrap(), torn);
    }

    #[test]
    fn wal_reader_discovers_pending_namespaces_and_tails_for_indexer() {
        let backend = MemoryObjectBackend::new();
        let stream = store(&backend, "ingest-0");
        let (writer, _) = open(&backend);
        let ns_a = NamespaceId("t/a".into());
        let ns_b = NamespaceId("t/b".into());
        let lsn_a1 = writer.append(&ns_a, &[doc("a1")]).unwrap();
        let lsn_b1 = writer.append(&ns_b, &[doc("b1")]).unwrap();
        let lsn_a2 = writer
            .append_delete(&ns_a, vec![DocumentId("a1".into())])
            .unwrap();
        writer.sync_frontier().unwrap();

        let reader = WalReader::open(stream).unwrap().unwrap();
        let mut checkpoints = std::collections::HashMap::new();
        let pending = reader.discover_pending(&checkpoints).unwrap();
        assert_eq!(
            pending,
            vec![(ns_a.clone(), lsn_a2), (ns_b.clone(), lsn_b1)]
        );

        // Once ns_a is checkpointed through lsn_a2, only ns_b remains pending.
        checkpoints.insert(ns_a.clone(), lsn_a2);
        let pending = reader.discover_pending(&checkpoints).unwrap();
        assert_eq!(pending, vec![(ns_b.clone(), lsn_b1)]);

        // Tail replay after lsn_a1 returns only the delete at lsn_a2.
        let (max_lsn, tail) = reader.read_namespace_tail(&ns_a, lsn_a1).unwrap();
        assert_eq!(max_lsn, lsn_a2);
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].0, lsn_a2);
        assert_eq!(tail[0].1.deleted_ids, vec![DocumentId("a1".into())]);
    }

    /// A stream holding one object of `t/a` (lsn_a) and then one of `t/b`
    /// (lsn_b); the next group-object get first reclaims `t/a`'s object
    /// through the writer, as an ingest pod does once an indexer's manifest
    /// covers it, while the reader is between its list and its reads.
    fn reclaimed_between_list_and_read() -> (MemoryObjectBackend, u64, u64) {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        let ns_a = NamespaceId("t/a".into());
        let ns_b = NamespaceId("t/b".into());
        let lsn_a = writer.append(&ns_a, &[doc("a")]).unwrap();
        let lsn_b = writer.append(&ns_b, &[doc("b")]).unwrap();
        writer.sync_frontier().unwrap();
        let writer = Arc::new(writer);
        backend.before_next_group_get(move || writer.clear_through(&ns_a, lsn_a).unwrap());
        (backend, lsn_a, lsn_b)
    }

    #[test]
    fn every_reader_skips_an_object_reclaimed_between_list_and_read() {
        let ns_a = NamespaceId("t/a".into());
        let ns_b = NamespaceId("t/b".into());

        // Indexer discovery: `t/a` is checkpointed through its record, `t/b`
        // is still pending and must be found in the same scan.
        let (backend, lsn_a, lsn_b) = reclaimed_between_list_and_read();
        let reclaimed = format!("_wal/ingest-0/{lsn_a:020}.bin");
        let reader = WalReader::open(store(&backend, "ingest-0"))
            .unwrap()
            .unwrap();
        let checkpoints = std::collections::HashMap::from([(ns_a.clone(), lsn_a)]);
        assert_eq!(
            reader.discover_pending(&checkpoints).unwrap(),
            vec![(ns_b.clone(), lsn_b)]
        );
        assert!(!backend.keys().contains(&reclaimed), "the race happened");

        // Indexer tail read: the reclaimed object starts the scan.
        let (backend, _, lsn_b) = reclaimed_between_list_and_read();
        let reader = WalReader::open(store(&backend, "ingest-0"))
            .unwrap()
            .unwrap();
        let (max_lsn, tail) = reader.read_namespace_tail(&ns_b, 0).unwrap();
        assert_eq!((max_lsn, tail.len()), (lsn_b, 1));
        assert_eq!(tail[0].1.documents[0].id.0, "b");

        let (backend, _, lsn_b) = reclaimed_between_list_and_read();
        let reader = WalReader::open(store(&backend, "ingest-0"))
            .unwrap()
            .unwrap();
        assert_eq!(reader.read_namespace(&ns_b, 0, lsn_b).unwrap().len(), 1);

        // A writer opening the stream while its predecessor still reclaims.
        let (backend, _, lsn_b) = reclaimed_between_list_and_read();
        let (reopened, recovered) = open(&backend);
        assert_eq!(recovered, vec!["b"]);
        assert!(reopened.append(&ns_b, &[doc("c")]).unwrap() > lsn_b);

        // The newest object reclaimed: its key is the high-water mark itself.
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        let lsn_a = writer.append(&ns_a, &[doc("a")]).unwrap();
        writer.sync_frontier().unwrap();
        let writer = Arc::new(writer);
        backend.before_next_group_get(move || writer.clear_through(&ns_a, lsn_a).unwrap());
        let reader = WalReader::open(store(&backend, "ingest-0"))
            .unwrap()
            .unwrap();
        assert!(reader
            .discover_pending(&Default::default())
            .unwrap()
            .is_empty());
    }

    #[test]
    fn an_object_missing_above_the_reclamation_mark_is_still_an_error() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        let ns_a = NamespaceId("t/a".into());
        let lsn_a = writer.append(&ns_a, &[doc("a")]).unwrap();
        writer.clear_through(&ns_a, lsn_a).unwrap();
        // Written after the last reclamation, so above `sequence`: it can
        // only vanish by loss, never by reclamation.
        let lsn = writer.append(&ns(), &[doc("unindexed")]).unwrap();
        writer.sync_frontier().unwrap();
        let key = format!("_wal/ingest-0/{lsn:020}.bin");
        let lose = || {
            let (backend, key) = (backend.clone(), key.clone());
            backend
                .clone()
                .before_next_group_get(move || backend.delete(&[key]).unwrap());
        };
        let lost = |result: Result<(), KoshaError>| {
            let error = result.unwrap_err();
            assert!(
                matches!(&error, KoshaError::NotFound(m) if m.contains("may be lost")),
                "{error}"
            );
        };
        let reader = WalReader::open(store(&backend, "ingest-0"))
            .unwrap()
            .unwrap();
        lose();
        lost(reader.discover_pending(&Default::default()).map(drop));
        // Restore it for the next reader.
        store(&backend, "ingest-0")
            .append_batch(
                lsn,
                &encode_wal_file(&[(lsn, WalRecord::new(ns(), vec![doc("unindexed")]))]),
            )
            .unwrap();
        lose();
        lost(reader.read_namespace_tail(&ns(), 0).map(drop));
        store(&backend, "ingest-0")
            .append_batch(
                lsn,
                &encode_wal_file(&[(lsn, WalRecord::new(ns(), vec![doc("unindexed")]))]),
            )
            .unwrap();
        lose();
        lost(WalWriter::open(store(&backend, "ingest-0"), GroupCommitConfig::default()).map(drop));
    }

    #[test]
    fn acked_records_survive_losing_the_writer() {
        let backend = MemoryObjectBackend::new();
        let (writer, recovered) = open(&backend);
        assert!(recovered.is_empty());
        let first = writer.append(&ns(), &[doc("a")]).unwrap();
        let second = writer.append(&ns(), &[doc("b")]).unwrap();
        assert!(second > first);
        let origin = writer.origin().to_owned();
        drop(writer);
        // A new process with nothing but the bucket.
        let (restarted, recovered) = open(&backend);
        assert_eq!(recovered, vec!["a", "b"]);
        assert_eq!(restarted.origin(), origin, "origin lives in the stream");
        let third = restarted.append(&ns(), &[doc("c")]).unwrap();
        assert!(third > second, "LSNs never restart");
        assert!(backend
            .keys()
            .iter()
            .all(|k| k.starts_with("_wal/ingest-0/")));
    }

    /// Two processes on one stream: the one that opened last owns it. Its
    /// open took the key the first one puts its next group at, so the first
    /// one's put conflicts and it is fenced, before it acknowledges anything
    /// the second one did not list.
    #[test]
    fn two_writers_racing_for_one_key_exactly_one_wins() {
        let backend = MemoryObjectBackend::new();
        let (a, _) = open(&backend);
        let (b, _) = open(&backend);
        assert_eq!(a.origin(), b.origin(), "one origin per stream");
        let lost = a.append(&ns(), &[doc("from-a")]).unwrap_err();
        assert!(lost.to_string().contains("fenced"), "{lost}");
        let won = b.append(&ns(), &[doc("from-b")]).unwrap();
        // b starts 2^32 above what it listed: groups a cut before it was
        // fenced may still land, and must sit below b's.
        assert!(won > 1 << 32, "{won}");
        // The loser stays fenced: it can no longer see the whole stream.
        assert!(a.append(&ns(), &[doc("from-a-2")]).is_err());
        assert!(b.append(&ns(), &[doc("from-b-2")]).unwrap() > won);
        drop((a, b));
        // The loser's retry after a restart lands behind the winner's.
        let (retry, recovered) = open(&backend);
        assert_eq!(recovered, vec!["from-b", "from-b-2"]);
        retry.append(&ns(), &[doc("from-a")]).unwrap();
        drop(retry);
        assert_eq!(open(&backend).1, vec!["from-b", "from-b-2", "from-a"]);
    }

    #[test]
    fn concurrent_racing_writers_never_lose_an_acked_record() {
        let backend = MemoryObjectBackend::new();
        backend.set_put_latency(Duration::from_micros(200), 0);
        let writers = [open(&backend).0, open(&backend).0];
        let barrier = Barrier::new(writers.len() * 4);
        let acked: Vec<String> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..writers.len() * 4)
                .map(|t| {
                    let writer = &writers[t % writers.len()];
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        (0..25)
                            .filter_map(|n| {
                                let id = format!("w{}-t{t}-{n}", t % 2);
                                let ns = NamespaceId(format!("ns-{t}"));
                                writer.append(&ns, &[doc(&id)]).ok().map(|_| id)
                            })
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|h| h.join().unwrap())
                .collect()
        });
        assert!(!acked.is_empty());
        let winners: std::collections::HashSet<_> =
            acked.iter().map(|id| id[..2].to_owned()).collect();
        assert_eq!(
            winners.len(),
            1,
            "only one writer keeps acking: {winners:?}"
        );
        drop(writers);
        let (_, recovered) = open(&backend);
        let recovered: std::collections::HashSet<_> = recovered.into_iter().collect();
        for id in &acked {
            assert!(recovered.contains(id), "acked {id} was lost");
        }
    }

    #[test]
    fn failed_put_acks_nothing_and_the_next_group_reuses_the_key() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        writer.append(&ns(), &[doc("a")]).unwrap();
        backend.fail_next_puts(1);
        assert!(writer.append(&ns(), &[doc("lost")]).is_err());
        writer.append(&ns(), &[doc("b")]).unwrap();
        drop(writer);
        assert_eq!(open(&backend).1, vec!["a", "b"]);
    }

    /// A transient store failure reaches every waiter of the failed group
    /// as [`KoshaError::StorageUnavailable`] (the API's retryable 503) with
    /// its outcome: a refused put (nothing stored) and a put the writer
    /// held back during an outage are `maybe_applied: false`; a put that
    /// landed but lost its reply is `maybe_applied: true`. Before, the
    /// group flattened every one to an I/O error (a 500).
    #[test]
    fn a_transient_store_failure_reaches_the_writer_as_storage_unavailable() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        writer.append(&ns(), &[doc("a")]).unwrap();
        backend.fail_transiently(true);
        backend.lose_next_put_replies(1);
        let err = writer.append(&ns(), &[doc("landed")]).unwrap_err();
        assert!(
            matches!(
                err,
                KoshaError::StorageUnavailable {
                    maybe_applied: true,
                    ..
                }
            ),
            "{err:?}"
        );
        backend.fail_next_puts(usize::MAX);
        backend.fail_next_gets(usize::MAX);
        for i in 0..20 {
            let err = writer
                .append(&ns(), &[doc(&format!("down-{i}"))])
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    KoshaError::StorageUnavailable {
                        maybe_applied: false,
                        ..
                    }
                ),
                "append {i}: {err:?}"
            );
        }
        backend.fail_next_puts(0);
        backend.fail_next_gets(0);
        writer.append(&ns(), &[doc("b")]).unwrap();
        drop(writer);
        // The put whose reply was lost had landed: it replays.
        assert_eq!(open(&backend).1, vec!["a", "landed", "b"]);
    }

    #[test]
    fn a_put_whose_reply_was_lost_is_adopted_not_fenced() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        backend.lose_next_put_replies(1);
        assert!(writer.append(&ns(), &[doc("landed")]).is_err());
        // The next group conflicts with the landed one, recognizes its own
        // bytes and moves past it.
        writer.append(&ns(), &[doc("next")]).unwrap();
        writer.append(&ns(), &[doc("after")]).unwrap();
        drop(writer);
        // Unacknowledged but durable records replay (at-least-once).
        assert_eq!(open(&backend).1, vec!["landed", "next", "after"]);
    }

    /// #368: a put lands although its reply is lost, and the store stays
    /// unreachable for far more groups than the writer remembers attempts.
    /// The landed attempt must still be recognized once the store answers.
    #[test]
    fn a_landed_put_is_still_adopted_after_a_long_outage() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        writer.append(&ns(), &[doc("a")]).unwrap();
        backend.lose_next_put_replies(1);
        assert!(writer.append(&ns(), &[doc("landed")]).is_err());
        // The outage: puts and gets fail.
        backend.fail_next_puts(usize::MAX);
        backend.fail_next_gets(usize::MAX);
        let sent_before = backend.put_attempts();
        for i in 0..40 {
            let err = writer.append(&ns(), &[doc(&format!("down-{i}"))]);
            let err = err.unwrap_err().to_string();
            assert!(!err.contains("fenced"), "{err}");
        }
        // Once as many attempts are remembered as the writer keeps, it
        // sends no put it could not account for later.
        let sent = backend.put_attempts() - sent_before;
        assert!(sent < 10, "{sent} puts sent during the outage");
        backend.fail_next_puts(0);
        backend.fail_next_gets(0);
        writer.append(&ns(), &[doc("b")]).unwrap();
        writer.append(&ns(), &[doc("c")]).unwrap();
        drop(writer);
        // Unacknowledged but durable records replay (at-least-once).
        assert_eq!(open(&backend).1, vec!["a", "landed", "b", "c"]);
    }

    /// The counterpart of the test above: with as many failed attempts
    /// remembered as the writer keeps, an object another writer put at the
    /// key still fences this one, and nothing of the other's is replaced.
    #[test]
    fn a_foreign_object_still_fences_after_many_failed_puts() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        writer.append(&ns(), &[doc("a")]).unwrap();
        // Puts that never landed: the key stays free.
        backend.fail_next_puts(20);
        for i in 0..20 {
            assert!(writer.append(&ns(), &[doc(&format!("down-{i}"))]).is_err());
        }
        // A second process on the same stream takes the key.
        let (other, recovered) = open(&backend);
        assert_eq!(recovered, vec!["a"]);
        other.append(&ns(), &[doc("foreign")]).unwrap();
        // The fenced writer's own frontier entry may still be written in
        // the background (readers take the newest epoch's): not compared.
        let keys = || -> Vec<String> {
            backend
                .keys()
                .into_iter()
                .filter(|k| !k.contains("/meta/frontier-"))
                .collect()
        };
        let before = keys();
        let err = writer.append(&ns(), &[doc("late")]).unwrap_err();
        assert!(err.to_string().contains("fenced"), "{err}");
        let err = writer.append(&ns(), &[doc("later")]).unwrap_err();
        assert!(err.to_string().contains("fenced"), "{err}");
        assert_eq!(keys(), before);
        other.append(&ns(), &[doc("foreign-2")]).unwrap();
        drop((writer, other));
        assert_eq!(open(&backend).1, vec!["a", "foreign", "foreign-2"]);
    }

    /// A foreign object fences even when this writer has an attempt of its
    /// own with an unknown outcome for the same key.
    #[test]
    fn a_foreign_object_fences_a_writer_with_an_ambiguous_put() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        writer.append(&ns(), &[doc("a")]).unwrap();
        backend.fail_next_puts(1);
        assert!(writer.append(&ns(), &[doc("unknown")]).is_err());
        let (other, _) = open(&backend);
        other.append(&ns(), &[doc("foreign")]).unwrap();
        let err = writer.append(&ns(), &[doc("late")]).unwrap_err();
        assert!(err.to_string().contains("fenced"), "{err}");
        drop((writer, other));
        assert_eq!(open(&backend).1, vec!["a", "foreign"]);
    }

    /// Failed puts that never landed do not wedge the key: the store says
    /// it is still absent, so the writer keeps trying it.
    #[test]
    fn many_failed_puts_that_never_landed_do_not_block_the_key() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        backend.fail_next_puts(20);
        for i in 0..20 {
            assert!(writer.append(&ns(), &[doc(&format!("down-{i}"))]).is_err());
        }
        writer.append(&ns(), &[doc("a")]).unwrap();
        writer.append(&ns(), &[doc("b")]).unwrap();
        drop(writer);
        assert_eq!(open(&backend).1, vec!["a", "b"]);
    }

    #[test]
    fn a_retried_put_that_conflicts_with_its_own_landed_bytes_succeeds() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        writer.append(&ns(), &[doc("a")]).unwrap();
        // The first attempt landed, its reply was lost and the SDK retry
        // got 412: the stored object is exactly what this put wrote.
        backend.conflict_next_put_replies(1);
        writer.append(&ns(), &[doc("b")]).unwrap();
        writer.append(&ns(), &[doc("c")]).unwrap();
        drop(writer);
        assert_eq!(open(&backend).1, vec!["a", "b", "c"]);
    }

    #[test]
    fn a_conflict_with_no_stored_object_is_retried_not_fenced() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        writer.append(&ns(), &[doc("a")]).unwrap();
        // S3 409: an earlier put of the key is still in flight; nothing is
        // readable yet. The outcome is unknown, so the group fails but the
        // writer is not fenced.
        backend.phantom_conflict_next_puts(1);
        let err = writer.append(&ns(), &[doc("unknown")]).unwrap_err();
        assert!(!err.to_string().contains("fenced"), "{err}");
        writer.append(&ns(), &[doc("b")]).unwrap();
        drop(writer);
        assert_eq!(open(&backend).1, vec!["a", "b"]);
    }

    #[test]
    fn a_discarded_namespace_in_a_shared_object_does_not_come_back() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        let other = NamespaceId("t/other".into());
        writer
            .append_records(&[
                kosha_core::WalRecord::new(ns(), vec![doc("deleted")]),
                kosha_core::WalRecord::new(other.clone(), vec![doc("kept")]),
            ])
            .unwrap();
        assert_eq!(writer.discard_namespace(&ns()).unwrap(), 1);
        drop(writer);
        // Node lost before `other` flushed: a new process replays only it.
        let (restarted, recovered) = open(&backend);
        assert_eq!(recovered, vec!["kept"]);
        // Once `other` is checkpointed the object and the discard go, and
        // the restart's seal once it has been held (`SEAL_HOLD`).
        let last = restarted.last_sequence();
        restarted.rewind_clocks(Duration::from_secs(121));
        restarted.clear_through(&other, last).unwrap();
        assert!(restarted.discarded_namespaces().is_empty());
        assert!(!backend.keys().iter().any(|k| is_group_object(k)));
        assert!(open(&backend).0.discarded_namespaces().is_empty());
    }

    #[test]
    fn reclamation_deletes_checkpointed_objects_only() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        let other = NamespaceId("t/other".into());
        let a = writer.append(&ns(), &[doc("a")]).unwrap();
        writer.append(&other, &[doc("o")]).unwrap();
        writer.clear_through(&ns(), a).unwrap();
        let (_, recovered) = open(&backend);
        assert_eq!(recovered, vec!["o"]);
        assert!(backend
            .keys()
            .contains(&"_wal/ingest-0/meta/sequence".to_owned()));
    }

    #[test]
    fn probe_rejects_stores_without_conditional_put() {
        #[derive(Debug)]
        struct Unconditional(MemoryObjectBackend);
        impl WalObjectBackend for Unconditional {
            fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
                self.0.put(key, bytes)
            }
            fn put(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
                self.0.put(key, bytes)
            }
            fn get(&self, key: &str) -> Result<Option<Vec<u8>>, KoshaError> {
                self.0.get(key)
            }
            fn list(&self, prefix: &str) -> Result<Vec<String>, KoshaError> {
                self.0.list(prefix)
            }
            fn delete(&self, keys: &[String]) -> Result<(), KoshaError> {
                self.0.delete(keys)
            }
        }
        let good = ObjectWalStore::new(Arc::new(MemoryObjectBackend::new()), "w").unwrap();
        good.verify_conditional_put().unwrap();
        let backend = MemoryObjectBackend::new();
        let bad = ObjectWalStore::new(Arc::new(Unconditional(backend.clone())), "w").unwrap();
        assert!(bad.verify_conditional_put().is_err());
        assert!(backend.keys().is_empty(), "probe cleans up");
    }

    #[test]
    fn writer_ids_are_validated() {
        let backend: Arc<dyn WalObjectBackend> = Arc::new(MemoryObjectBackend::new());
        for bad in ["", "..", "a/b", "a b", &"x".repeat(129)] {
            assert!(
                ObjectWalStore::new(backend.clone(), bad).is_err(),
                "{bad:?}"
            );
        }
        assert!(ObjectWalStore::new(backend, "kosha-ingest_0.a").is_ok());
    }

    #[test]
    fn local_wal_migrates_with_its_origin_and_lsns() {
        let dir = std::env::temp_dir().join(format!("kosha-wal-migrate-{}", uuid::Uuid::new_v4()));
        let wal_dir = dir.join("_wal");
        let local = WalWriter::new(wal_dir.clone());
        let a = local.append(&ns(), &[doc("a")]).unwrap();
        let b = local.append(&ns(), &[doc("b")]).unwrap();
        let origin = local.origin().to_owned();
        drop(local);
        let expected = WalWriter::recover_sequenced(&wal_dir).unwrap();

        let backend = MemoryObjectBackend::new();
        let remote = store(&backend, "ingest-0");
        assert_eq!(migrate_local_wal(&wal_dir, remote.as_ref()).unwrap(), 2);
        assert!(!wal_dir.exists(), "local WAL moved aside");
        assert!(std::fs::read_dir(&dir).unwrap().any(|e| e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("_wal.migrated-")));
        let (writer, records) = WalWriter::open(remote, GroupCommitConfig::default()).unwrap();
        assert_eq!(writer.origin(), origin, "checkpoints keep their meaning");
        let lsns: Vec<u64> = records.iter().map(|(lsn, _)| *lsn).collect();
        assert_eq!(lsns, vec![a, b]);
        assert_eq!(records.len(), expected.len());
        assert!(writer.append(&ns(), &[doc("c")]).unwrap() > b);
        // Nothing left to migrate.
        assert_eq!(
            migrate_local_wal(&wal_dir, &*store(&backend, "ingest-0")).unwrap(),
            0
        );
        std::fs::remove_dir_all(dir).ok();
    }

    #[test]
    fn migration_refuses_a_stream_of_another_origin() {
        let dir = std::env::temp_dir().join(format!("kosha-wal-migrate-{}", uuid::Uuid::new_v4()));
        let local = WalWriter::new(dir.clone());
        local.append(&ns(), &[doc("a")]).unwrap();
        drop(local);
        let backend = MemoryObjectBackend::new();
        let (remote, _) = open(&backend);
        remote.append(&ns(), &[doc("remote")]).unwrap();
        drop(remote);
        let error = migrate_local_wal(&dir, &*store(&backend, "ingest-0")).unwrap_err();
        assert!(
            error.to_string().contains("flush every namespace"),
            "{error}"
        );
        assert_eq!(
            WalWriter::recover(&dir).unwrap().len(),
            1,
            "local WAL untouched"
        );
        std::fs::remove_dir_all(dir).ok();
    }

    /// Holds the next WAL group put until the test lands or fails it, so a
    /// later group's put can finish first.
    #[derive(Debug, Default)]
    struct Gate {
        /// `Some(None)`: armed or holding; `Some(Some(land))`: released.
        state: Mutex<Option<Option<bool>>>,
        holding: std::sync::atomic::AtomicBool,
        /// A failed release fails like a throttled store
        /// ([`KoshaError::StorageUnavailable`]) rather than a 403.
        transient: std::sync::atomic::AtomicBool,
        wake: std::sync::Condvar,
    }

    #[derive(Debug, Clone)]
    struct GatedBackend {
        inner: MemoryObjectBackend,
        gate: Arc<Gate>,
    }

    impl GatedBackend {
        fn new(inner: &MemoryObjectBackend) -> Self {
            Self {
                inner: inner.clone(),
                gate: Arc::new(Gate::default()),
            }
        }

        fn hold_next_group(&self) {
            *self.gate.state.lock().unwrap() = Some(None);
        }

        fn wait_until_holding(&self) {
            while !self.gate.holding.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }

        fn release(&self, land: bool) {
            *self.gate.state.lock().unwrap() = Some(Some(land));
            self.gate.wake.notify_all();
        }
    }

    impl WalObjectBackend for GatedBackend {
        fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
            let mut state = self.gate.state.lock().unwrap();
            if is_group_object(key)
                && *state == Some(None)
                && !self.gate.holding.load(Ordering::SeqCst)
            {
                self.gate.holding.store(true, Ordering::SeqCst);
                while *state == Some(None) {
                    state = self.gate.wake.wait(state).unwrap();
                }
                let land = state.take() == Some(Some(true));
                self.gate.holding.store(false, Ordering::SeqCst);
                drop(state);
                if !land {
                    return Err(if self.gate.transient.load(Ordering::SeqCst) {
                        KoshaError::storage_unavailable("injected put failure", false)
                    } else {
                        std::io::Error::other("injected put failure").into()
                    });
                }
                return self.inner.put_if_absent(key, bytes);
            }
            drop(state);
            self.inner.put_if_absent(key, bytes)
        }
        fn put(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
            self.inner.put(key, bytes)
        }
        fn get(&self, key: &str) -> Result<Option<Vec<u8>>, KoshaError> {
            self.inner.get(key)
        }
        fn list(&self, prefix: &str) -> Result<Vec<String>, KoshaError> {
            self.inner.list(prefix)
        }
        fn delete(&self, keys: &[String]) -> Result<(), KoshaError> {
            self.inner.delete(keys)
        }
    }

    fn gated_store(gated: &GatedBackend) -> Arc<dyn WalStore> {
        Arc::new(ObjectWalStore::new(Arc::new(gated.clone()), "ingest-0").unwrap())
    }

    fn bin_objects(backend: &MemoryObjectBackend) -> usize {
        backend.keys().iter().filter(|k| is_group_object(k)).count()
    }

    fn wait_for_objects(backend: &MemoryObjectBackend, n: usize) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while bin_objects(backend) < n {
            assert!(std::time::Instant::now() < deadline, "{:?}", backend.keys());
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    type Acks = std::sync::mpsc::Receiver<(&'static str, Result<u64, KoshaError>)>;

    /// Append `id` on its own thread; its result arrives on the channel.
    fn append_async(
        writer: &Arc<WalWriter>,
        id: &'static str,
        sender: &std::sync::mpsc::Sender<(&'static str, Result<u64, KoshaError>)>,
    ) {
        let (writer, sender) = (Arc::clone(writer), sender.clone());
        std::thread::spawn(move || {
            let result = writer.append(&ns(), &[doc(id)]);
            sender.send((id, result)).unwrap();
        });
    }

    fn tail_ids(stream: &Arc<dyn WalStore>) -> Vec<String> {
        let reader = WalReader::open(Arc::clone(stream)).unwrap().unwrap();
        let (_, records) = reader.read_namespace_tail(&ns(), 0).unwrap();
        records
            .iter()
            .flat_map(|(_, r)| r.documents.iter().map(|d| d.id.0.clone()))
            .collect()
    }

    /// The first group is held; the second is put meanwhile and lands.
    /// Returns once the second group's object is in the store.
    fn second_lands_while_first_is_held(gated: &GatedBackend, writer: &Arc<WalWriter>) -> Acks {
        let (sender, acks) = std::sync::mpsc::channel();
        let before = bin_objects(&gated.inner);
        gated.hold_next_group();
        append_async(writer, "first", &sender);
        gated.wait_until_holding();
        append_async(writer, "second", &sender);
        wait_for_objects(&gated.inner, before + 1);
        acks
    }

    #[test]
    fn a_later_group_is_acknowledged_only_after_an_earlier_one_lands() {
        let backend = MemoryObjectBackend::new();
        let gated = GatedBackend::new(&backend);
        let stream = gated_store(&gated);
        let (writer, _) =
            WalWriter::open(Arc::clone(&stream), GroupCommitConfig::default()).unwrap();
        let writer = Arc::new(writer);
        let acks = second_lands_while_first_is_held(&gated, &writer);
        // Landed, yet not acknowledged while the group before it is out.
        assert!(acks.recv_timeout(Duration::from_millis(200)).is_err());
        // A reader does not take it either: an indexer that did would
        // checkpoint past the first group, which may still land.
        writer.sync_frontier().unwrap();
        assert!(tail_ids(&stream).is_empty());

        gated.release(true);
        let mut acked: Vec<_> = (0..2).map(|_| acks.recv().unwrap()).collect();
        acked.sort_by_key(|(_, result)| *result.as_ref().unwrap());
        assert_eq!(
            acked.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            ["first", "second"],
            "LSNs follow the order the records were queued"
        );
        writer.sync_frontier().unwrap();
        assert_eq!(tail_ids(&stream), ["first", "second"]);
        drop(writer);
        assert_eq!(open(&backend).1, vec!["first", "second"]);
    }

    #[test]
    fn a_failed_group_fails_every_group_put_after_it_and_loses_nothing_acknowledged() {
        for transient in [false, true] {
            failed_group_fails_every_group_put_after_it(transient);
        }
    }

    fn failed_group_fails_every_group_put_after_it(transient: bool) {
        let backend = MemoryObjectBackend::new();
        let gated = GatedBackend::new(&backend);
        let stream = gated_store(&gated);
        let (writer, _) =
            WalWriter::open(Arc::clone(&stream), GroupCommitConfig::default()).unwrap();
        let writer = Arc::new(writer);
        let acks = second_lands_while_first_is_held(&gated, &writer);
        gated.gate.transient.store(transient, Ordering::SeqCst);
        gated.release(false);
        for _ in 0..2 {
            let (id, result) = acks.recv().unwrap();
            // The later group, which landed, fails the way the first one
            // did: retryable only if the first failure was transient.
            match result {
                // Its own outcome: the held first group was refused before
                // it acted; the second landed, so it may well have applied.
                Err(KoshaError::StorageUnavailable { maybe_applied, .. }) => {
                    assert!(transient, "{id}");
                    assert_eq!(maybe_applied, id == "second", "{id}");
                }
                Err(_) => assert!(!transient, "{id}"),
                Ok(_) => panic!("{id} must not be acknowledged"),
            }
        }
        // The next group goes past the landed, unacknowledged one.
        writer.append(&ns(), &[doc("third")]).unwrap();
        writer.sync_frontier().unwrap();
        // Readers and recovery see no hole and no overlap. The landed
        // second group replays (at-least-once, as a put whose reply was
        // lost); the failed first one never does.
        assert_eq!(tail_ids(&stream), ["second", "third"]);
        drop(writer);
        assert_eq!(open(&backend).1, vec!["second", "third"]);
    }

    #[test]
    fn a_new_writer_fences_an_old_writers_groups_in_flight() {
        let backend = MemoryObjectBackend::new();
        let gated = GatedBackend::new(&backend);
        let (old, _) = WalWriter::open(gated_store(&gated), GroupCommitConfig::default()).unwrap();
        let old = Arc::new(old);
        old.append(&ns(), &[doc("acked")]).unwrap();
        let acks = second_lands_while_first_is_held(&gated, &old);
        // A replacement opens while the old writer's first group is out.
        let (new, recovered) = open(&backend);
        // The first group lands only now, below what the new writer listed.
        gated.release(true);
        let mut old_acked = vec!["acked".to_owned()];
        for _ in 0..2 {
            let (id, result) = acks.recv().unwrap();
            if result.is_ok() {
                old_acked.push(id.to_owned());
            }
        }
        for id in &old_acked {
            assert!(
                recovered.contains(id),
                "the old writer acknowledged {id}, which its replacement did not recover: {recovered:?}"
            );
        }
        assert!(
            old.append(&ns(), &[doc("later")]).is_err(),
            "the old writer is fenced"
        );
        new.append(&ns(), &[doc("new")]).unwrap();
        new.sync_frontier().unwrap();
        // The old writer's late group sits below the new writer's: the
        // stream still reads without an overlap.
        let stream = store(&backend, "ingest-0");
        assert!(tail_ids(&stream).contains(&"new".to_owned()));
        drop((old, new));
        assert!(open(&backend).1.contains(&"new".to_owned()));
    }

    #[test]
    fn the_window_bounds_groups_and_bytes_in_flight() {
        for config in [
            GroupCommitConfig {
                max_inflight_groups: 1,
                ..GroupCommitConfig::default()
            },
            GroupCommitConfig {
                max_inflight_bytes: 1,
                ..GroupCommitConfig::default()
            },
        ] {
            let backend = MemoryObjectBackend::new();
            let gated = GatedBackend::new(&backend);
            let (writer, _) = WalWriter::open(gated_store(&gated), config).unwrap();
            let writer = Arc::new(writer);
            let (sender, acks) = std::sync::mpsc::channel();
            gated.hold_next_group();
            append_async(&writer, "first", &sender);
            gated.wait_until_holding();
            append_async(&writer, "second", &sender);
            std::thread::sleep(Duration::from_millis(100));
            assert_eq!(
                bin_objects(&backend),
                0,
                "no second put while the first is out"
            );
            gated.release(true);
            for _ in 0..2 {
                acks.recv().unwrap().1.unwrap();
            }
            assert_eq!(bin_objects(&backend), 2);
        }
    }

    /// What a reader from before the frontier sees: the gate as a torn
    /// group (it fails the scan), an opener's seal as a group with no
    /// records (harmless to every reader).
    #[test]
    fn older_readers_fail_on_the_gate_and_skip_seals() {
        let backend = MemoryObjectBackend::new();
        let (first, _) = open(&backend);
        first.append(&ns(), &[doc("a")]).unwrap();
        drop(first);
        let (_second, recovered) = open(&backend);
        assert_eq!(recovered, vec!["a"], "the gate and seal are not records");
        let objects: Vec<(u64, Vec<u8>)> = backend
            .keys()
            .into_iter()
            .filter_map(|key| {
                let name = key.strip_prefix("_wal/ingest-0/")?.strip_suffix(".bin")?;
                Some((name.parse().ok()?, backend.get(&key).unwrap().unwrap()))
            })
            .collect();
        let gate = objects
            .iter()
            .find(|(key, _)| *key == 1 << 62)
            .expect("gate");
        let (records, torn) = decoded(&gate.1, gate.0);
        assert!(
            records.is_empty() && torn,
            "an older reader stops at the gate"
        );
        let seals: Vec<_> = objects
            .iter()
            .filter(|(key, bytes)| *key != 1 << 62 && decoded(bytes, *key).0.is_empty())
            .collect();
        assert_eq!(seals.len(), 1, "one seal, above the first writer's group");
        assert!(!decoded(&seals[0].1, seals[0].0).1, "a seal is not torn");
    }

    fn decoded(bytes: &[u8], key: u64) -> (Vec<(u64, WalRecord)>, bool) {
        crate::wal::decode_wal_file(bytes, key).unwrap()
    }

    /// Counts `meta/frontier-*` puts and can slow them down.
    #[derive(Debug, Clone)]
    struct SlowFrontier {
        inner: MemoryObjectBackend,
        frontier_puts: Arc<AtomicUsize>,
        delay_ms: u64,
    }

    impl WalObjectBackend for SlowFrontier {
        fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
            self.inner.put_if_absent(key, bytes)
        }
        fn put(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
            if key.contains("/meta/frontier-") {
                self.frontier_puts.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(self.delay_ms));
            }
            self.inner.put(key, bytes)
        }
        fn get(&self, key: &str) -> Result<Option<Vec<u8>>, KoshaError> {
            self.inner.get(key)
        }
        fn list(&self, prefix: &str) -> Result<Vec<String>, KoshaError> {
            self.inner.list(prefix)
        }
        fn delete(&self, keys: &[String]) -> Result<(), KoshaError> {
            self.inner.delete(keys)
        }
    }

    fn slow_frontier(
        backend: &MemoryObjectBackend,
        delay_ms: u64,
    ) -> (SlowFrontier, Arc<dyn WalStore>) {
        let slow = SlowFrontier {
            inner: backend.clone(),
            frontier_puts: Arc::default(),
            delay_ms,
        };
        let store = Arc::new(ObjectWalStore::new(Arc::new(slow.clone()), "ingest-0").unwrap());
        (slow, store)
    }

    /// Review repro: a write every ~2 ms must not put the frontier more
    /// than once per `FRONTIER_MIN_INTERVAL` (100 ms).
    #[test]
    fn frontier_puts_stay_within_their_rate_bound() {
        let backend = MemoryObjectBackend::new();
        let (slow, stream) = slow_frontier(&backend, 5);
        let (writer, _) = WalWriter::open(stream, GroupCommitConfig::default()).unwrap();
        let before = slow.frontier_puts.load(Ordering::SeqCst);
        let start = std::time::Instant::now();
        for i in 0..200 {
            writer.append(&ns(), &[doc(&format!("d{i}"))]).unwrap();
            std::thread::sleep(Duration::from_millis(2));
        }
        let secs = start.elapsed().as_secs_f64();
        let puts = slow.frontier_puts.load(Ordering::SeqCst) - before;
        assert!(
            puts as f64 <= secs / 0.1 + 2.0,
            "{puts} frontier puts in {secs:.2} s"
        );
    }

    /// Review repro: a replaced writer's frontier put that lands late (here
    /// 300 ms) must not hide what its replacement acknowledged, even with
    /// no further write to correct it.
    #[test]
    fn an_old_writers_late_frontier_never_hides_a_new_writers_ack() {
        let backend = MemoryObjectBackend::new();
        let (_, old_store) = slow_frontier(&backend, 300);
        let (old, _) = WalWriter::open(old_store, GroupCommitConfig::default()).unwrap();
        old.append(&ns(), &[doc("a")]).unwrap();
        // The old writer's frontier put for `a` is in flight.
        std::thread::sleep(Duration::from_millis(20));
        let (new, recovered) = open(&backend);
        assert_eq!(recovered, vec!["a"]);
        new.append(&ns(), &[doc("c")]).unwrap();
        new.sync_frontier().unwrap();
        let stream = store(&backend, "ingest-0");
        assert_eq!(tail_ids(&stream), ["a", "c"]);
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(
            tail_ids(&stream),
            ["a", "c"],
            "acked `c` hidden after the old writer's late frontier put"
        );
        drop((old, new));
    }

    /// Review repro: the same, when the old writer's publisher has a newer
    /// value waiting out its pause as its replacement opens.
    #[test]
    fn an_old_writers_pending_frontier_never_hides_a_new_writers_ack() {
        let backend = MemoryObjectBackend::new();
        let (old, _) = open(&backend);
        old.append(&ns(), &[doc("a")]).unwrap();
        old.append(&ns(), &[doc("b")]).unwrap();
        let (new, recovered) = open(&backend);
        assert_eq!(recovered, vec!["a", "b"]);
        new.append(&ns(), &[doc("c")]).unwrap();
        new.sync_frontier().unwrap();
        let stream = store(&backend, "ingest-0");
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(tail_ids(&stream), ["a", "b", "c"]);
        drop((old, new));
    }

    /// A rollback to a writer from before the frontier removes the gate and
    /// writes one group at a time past any frontier left behind: readers
    /// then read the stream whole instead of stopping at the stale frontier.
    #[test]
    fn without_the_gate_readers_ignore_a_stale_frontier() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        writer.append(&ns(), &[doc("a")]).unwrap();
        writer.sync_frontier().unwrap();
        drop(writer);
        let stream = store(&backend, "ingest-0");
        // What the older writer does on open, then a group of its own far
        // above the frontier (its LSNs continue past the gate's key).
        stream.delete(&[crate::wal::GATE_KEY]).unwrap();
        let lsn = (1u64 << 62) + 1;
        stream
            .append_batch(
                lsn,
                &encode_wal_file(&[(lsn, WalRecord::new(ns(), vec![doc("old")]))]),
            )
            .unwrap();
        assert_eq!(tail_ids(&stream), ["a", "old"]);
    }

    /// While another group is in flight, the next leader gathers for the
    /// group-commit window instead of putting each record alone.
    #[test]
    fn records_queued_behind_a_group_in_flight_share_one_put() {
        let backend = MemoryObjectBackend::new();
        let gated = GatedBackend::new(&backend);
        let config = GroupCommitConfig {
            max_delay: Duration::from_millis(200),
            ..GroupCommitConfig::default()
        };
        let (writer, _) = WalWriter::open(gated_store(&gated), config).unwrap();
        let writer = Arc::new(writer);
        let (sender, acks) = std::sync::mpsc::channel();
        gated.hold_next_group();
        append_async(&writer, "first", &sender);
        gated.wait_until_holding();
        for id in ["b", "c", "d"] {
            append_async(&writer, id, &sender);
        }
        wait_for_objects(&backend, 1);
        gated.release(true);
        for _ in 0..4 {
            acks.recv().unwrap().1.unwrap();
        }
        assert_eq!(bin_objects(&backend), 2, "b, c and d went in one group");
    }

    /// Readers take the newest epoch's frontier, so an opener removes the
    /// earlier epochs' entries; the epoch entries themselves stay (they
    /// fence older writers).
    #[test]
    fn an_opener_removes_earlier_epochs_frontiers_and_keeps_their_epochs() {
        let backend = MemoryObjectBackend::new();
        for _ in 0..3 {
            let (writer, _) = open(&backend);
            writer.append(&ns(), &[doc("x")]).unwrap();
        }
        let metas: Vec<String> = backend
            .keys()
            .into_iter()
            .filter_map(|k| k.strip_prefix("_wal/ingest-0/meta/").map(str::to_owned))
            .collect();
        assert_eq!(
            metas.iter().filter(|m| m.starts_with("frontier-")).count(),
            1,
            "{metas:?}"
        );
        assert!(metas.contains(&format!("frontier-{:020}", 3)), "{metas:?}");
        assert_eq!(
            metas.iter().filter(|m| m.starts_with("epoch-")).count(),
            3,
            "{metas:?}"
        );
        let stream = store(&backend, "ingest-0");
        assert_eq!(tail_ids(&stream), ["x", "x", "x"]);
    }

    /// Runs a hook (once) when a get of a key ending in a given suffix
    /// arrives, before answering it.
    type GetHook = Box<dyn FnOnce(&MemoryObjectBackend) + Send>;

    #[derive(Clone)]
    struct HookedGets {
        inner: MemoryObjectBackend,
        hooks: Arc<Mutex<Vec<(String, GetHook)>>>,
    }

    impl std::fmt::Debug for HookedGets {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("HookedGets")
        }
    }

    impl WalObjectBackend for HookedGets {
        fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
            self.inner.put_if_absent(key, bytes)
        }
        fn put(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
            self.inner.put(key, bytes)
        }
        fn get(&self, key: &str) -> Result<Option<Vec<u8>>, KoshaError> {
            let hook = {
                let mut hooks = self.hooks.lock().unwrap();
                hooks
                    .iter()
                    .position(|(suffix, _)| key.ends_with(suffix.as_str()))
                    .map(|i| hooks.remove(i).1)
            };
            if let Some(hook) = hook {
                hook(&self.inner);
            }
            self.inner.get(key)
        }
        fn list(&self, prefix: &str) -> Result<Vec<String>, KoshaError> {
            self.inner.list(prefix)
        }
        fn delete(&self, keys: &[String]) -> Result<(), KoshaError> {
            self.inner.delete(keys)
        }
    }

    /// Review repro: two openers in quick succession each write their
    /// frontier and delete the earlier ones, just as a reader walks to
    /// them, so the reader finds no frontier at all. It must then read
    /// nothing of the gated stream, not all of it: a group past the
    /// frontier may still be in flight with an earlier one.
    #[test]
    fn a_reader_that_finds_no_frontier_on_a_gated_stream_reads_nothing() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        writer.append(&ns(), &[doc("a")]).unwrap();
        writer.sync_frontier().unwrap();
        // A group past the frontier, still unresolved.
        let raw = store(&backend, "ingest-0");
        raw.append_batch(
            1000,
            &encode_wal_file(&[(1000, WalRecord::new(ns(), vec![doc("in-flight")]))]),
        )
        .unwrap();
        let root = "_wal/ingest-0/meta/";
        let opener = |n: u64| -> GetHook {
            let root = root.to_owned();
            Box::new(move |b: &MemoryObjectBackend| {
                b.put(&format!("{root}epoch-{n:020}"), b"").unwrap();
                b.put(&format!("{root}frontier-{n:020}"), b"5").unwrap();
                let stale: Vec<String> =
                    (1..n).map(|k| format!("{root}frontier-{k:020}")).collect();
                b.delete(&stale).unwrap();
            })
        };
        let hooked = HookedGets {
            inner: backend.clone(),
            hooks: Arc::new(Mutex::new(vec![
                (format!("frontier-{:020}", 1), opener(2)),
                (format!("frontier-{:020}", 2), opener(3)),
            ])),
        };
        let stream: Arc<dyn WalStore> =
            Arc::new(ObjectWalStore::new(Arc::new(hooked), "ingest-0").unwrap());
        let ids = tail_ids(&stream);
        assert!(
            !ids.contains(&"in-flight".to_owned()),
            "read past the frontier: {ids:?}"
        );
        drop(writer);
    }

    /// A replacement writer reclaims the seal it placed at the key the old
    /// writer would put its next lone group at. An old writer that was idle
    /// meanwhile must not have that group acknowledged: readers already
    /// checkpointed past its LSN would never index it.
    #[test]
    fn reclaimed_seal_still_fences_an_idle_old_writer() {
        let backend = MemoryObjectBackend::new();
        let (old, _) = open(&backend);
        old.append(&ns(), &[doc("a")]).unwrap();
        let (new, _) = open(&backend);
        let b = new.append(&ns(), &[doc("b")]).unwrap();
        new.clear_through(&ns(), b).unwrap();
        let z = old.append(&ns(), &[doc("z")]);
        assert!(
            z.is_err(),
            "stale writer acknowledged z at {z:?}, below the checkpoint {b}"
        );
    }

    /// The seal goes once the replacement has held it for `SEAL_HOLD`. By
    /// then an old writer idle that long no longer trusts its key alone: it
    /// checks the epoch, finds the replacement and is not acknowledged.
    #[test]
    fn an_old_writer_idle_past_the_seal_hold_checks_the_epoch() {
        let backend = MemoryObjectBackend::new();
        let (old, _) = open(&backend);
        old.append(&ns(), &[doc("a")]).unwrap();
        let (new, _) = open(&backend);
        let b = new.append(&ns(), &[doc("b")]).unwrap();
        let groups = || {
            backend
                .keys()
                .into_iter()
                .filter(|k| is_group_object(k))
                .count()
        };
        new.clear_through(&ns(), b).unwrap();
        assert_eq!(groups(), 1, "every group is reclaimed but the held seal");
        let hold = Duration::from_secs(121);
        new.rewind_clocks(hold);
        new.clear_through(&ns(), b).unwrap();
        assert_eq!(groups(), 0, "the seal is reclaimed after the hold");
        old.rewind_clocks(hold);
        let z = old.append(&ns(), &[doc("z")]);
        assert!(
            z.is_err(),
            "stale writer acknowledged z at {z:?} past the seal hold"
        );
    }

    /// The old writer's host was suspended past the seal hold: its
    /// monotonic clock stopped, its wall clock did not. Trusting the key
    /// needs both clocks inside the window, so it checks the epoch.
    #[test]
    fn a_suspended_old_writer_checks_the_epoch_on_its_wall_clock() {
        let backend = MemoryObjectBackend::new();
        let (old, _) = open(&backend);
        old.append(&ns(), &[doc("a")]).unwrap();
        let (new, _) = open(&backend);
        let b = new.append(&ns(), &[doc("b")]).unwrap();
        new.rewind_clocks(Duration::from_secs(121));
        new.clear_through(&ns(), b).unwrap();
        assert!(
            !backend.keys().into_iter().any(|k| is_group_object(&k)),
            "the seal is reclaimed"
        );
        old.rewind_wall_clock(Duration::from_secs(121));
        let z = old.append(&ns(), &[doc("z")]);
        assert!(z.is_err(), "suspended stale writer acknowledged z at {z:?}");
    }

    /// A writer that keeps writing alone checks the epoch about once per
    /// trust window, not per group, and is never fenced by its own groups.
    #[test]
    fn a_lone_writer_checks_the_epoch_only_past_the_trust_window() {
        let backend = MemoryObjectBackend::new();
        let (writer, _) = open(&backend);
        // A lone group inside the window reads nothing; a check is one get.
        let epoch_reads = || backend.gets();
        writer.append(&ns(), &[doc("a")]).unwrap();
        writer.append(&ns(), &[doc("b")]).unwrap();
        let before = epoch_reads();
        writer.append(&ns(), &[doc("c")]).unwrap();
        assert_eq!(
            epoch_reads(),
            before,
            "a lone group inside the window reads no epoch"
        );
        writer.rewind_clocks(Duration::from_secs(31));
        writer.append(&ns(), &[doc("d")]).unwrap();
        assert_eq!(epoch_reads(), before + 1, "past the window it checks once");
        writer.append(&ns(), &[doc("e")]).unwrap();
        assert_eq!(epoch_reads(), before + 1, "the check renewed the window");
    }
}
