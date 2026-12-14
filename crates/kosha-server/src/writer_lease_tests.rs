//! #254 acceptance tests: writer leases and fencing between two writers in
//! one process, and an `indexer` compacting next to an `ingest` writer, all
//! over one shared in-memory control store.

use super::*;

/// The in-memory controller shared by several `AppState`s, forwarding the
/// writer-lease methods too. `takeover_before_next_cas` hands the lease to
/// another holder right before the next fenced CAS: a writer that paused
/// between taking its token and committing.
#[derive(Clone)]
struct LeasedStore {
    inner: Arc<Mutex<kosha_control::Controller>>,
    takeover_before_next_cas: Arc<Mutex<Option<(String, String)>>>,
    /// Runs once, inside the next `ensure_namespace`: something happening
    /// while a write is in flight.
    on_ensure: Arc<Mutex<Option<Hook>>>,
    /// Fails the next fenced CAS with a transient (non-fence) error.
    fail_next_cas: Arc<std::sync::atomic::AtomicBool>,
    /// Runs before every fenced CAS with its call number (from 0), the
    /// controller and the manifest; an error fails that CAS.
    on_cas: Arc<Mutex<Option<CasHook>>>,
    /// Every manifest a fenced CAS committed, in order.
    committed_log: Arc<Mutex<Vec<kosha_core::Manifest>>>,
    cas_calls: Arc<std::sync::atomic::AtomicUsize>,
    /// Runs once, at the start of the next `manifest_versions`: something
    /// another process does while a delete lists the store.
    on_versions: Arc<Mutex<Option<Hook>>>,
    /// Runs once, inside the next `writer_lease_info` of that namespace
    /// (a shard routed by a pod with write forwarding on).
    on_lease_info: Arc<Mutex<Option<(NamespaceId, Hook)>>>,
}

type Hook = Box<dyn FnOnce() + Send>;
type CasHook = Box<
    dyn FnMut(
            usize,
            &mut kosha_control::Controller,
            &kosha_core::Manifest,
        ) -> Result<(), KoshaError>
        + Send,
>;

impl LeasedStore {
    fn new(inner: Arc<Mutex<kosha_control::Controller>>) -> Self {
        Self {
            inner,
            takeover_before_next_cas: Default::default(),
            on_ensure: Default::default(),
            fail_next_cas: Default::default(),
            on_cas: Default::default(),
            committed_log: Default::default(),
            cas_calls: Default::default(),
            on_versions: Default::default(),
            on_lease_info: Default::default(),
        }
    }
}

impl ControlStore for LeasedStore {
    fn create_namespace(&mut self, id: NamespaceId) -> Result<(), KoshaError> {
        self.inner.lock().unwrap().create_namespace(id)
    }
    fn ensure_namespace(&mut self, id: NamespaceId) {
        if let Some(hook) = self.on_ensure.lock().unwrap().take() {
            hook();
        }
        self.inner.lock().unwrap().ensure_namespace(id);
    }
    fn has_namespace(&self, id: &NamespaceId) -> bool {
        self.inner.lock().unwrap().has_namespace(id)
    }
    fn manifest(&self, _: &NamespaceId) -> Option<&kosha_core::Manifest> {
        None
    }
    fn manifest_mut(&mut self, _: &NamespaceId) -> Option<&mut kosha_core::Manifest> {
        None
    }
    fn manifest_cloned(&self, id: &NamespaceId) -> Option<kosha_core::Manifest> {
        self.inner.lock().unwrap().manifest(id).cloned()
    }
    fn manifest_version(&self, id: &NamespaceId) -> Result<Option<u64>, KoshaError> {
        Ok(self.inner.lock().unwrap().manifest(id).map(|m| m.version))
    }
    fn save_manifest(
        &mut self,
        id: &NamespaceId,
        manifest: &kosha_core::Manifest,
    ) -> Result<(), KoshaError> {
        self.inner.lock().unwrap().save_manifest(id, manifest)
    }
    fn compare_and_swap_manifest(
        &mut self,
        id: &NamespaceId,
        expected: u64,
        manifest: kosha_core::Manifest,
    ) -> Result<(), KoshaError> {
        self.inner
            .lock()
            .unwrap()
            .compare_and_swap_manifest(id, expected, manifest)
    }
    fn list_namespaces(&self) -> Vec<NamespaceId> {
        self.inner.lock().unwrap().list_namespaces().to_vec()
    }
    fn manifest_versions(&self) -> Result<Vec<(NamespaceId, u64)>, KoshaError> {
        if let Some(hook) = self.on_versions.lock().unwrap().take() {
            hook();
        }
        self.inner.lock().unwrap().manifest_versions()
    }
    fn namespace_count(&self) -> usize {
        self.inner.lock().unwrap().namespace_count()
    }
    fn writer_lease_info(
        &self,
        id: &NamespaceId,
    ) -> Result<Option<kosha_core::WriterLeaseInfo>, KoshaError> {
        let hook = {
            let mut slot = self.on_lease_info.lock().unwrap();
            match slot.as_ref() {
                Some((ns, _)) if ns == id => slot.take().map(|(_, hook)| hook),
                _ => None,
            }
        };
        if let Some(hook) = hook {
            hook();
        }
        // As the trait's default: no lease row is reported.
        Ok(None)
    }
    fn delete_namespace(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
    ) -> Result<(kosha_core::Manifest, u64), KoshaError> {
        self.inner
            .lock()
            .unwrap()
            .delete_namespace(id, retire_at_least)
    }
    fn remove_namespace(
        &mut self,
        id: &NamespaceId,
    ) -> Result<Option<kosha_core::Manifest>, KoshaError> {
        Ok(self.inner.lock().unwrap().remove_namespace(id))
    }
    fn retired_version(&self, id: &NamespaceId) -> Result<Option<u64>, KoshaError> {
        ControlStore::retired_version(&*self.inner.lock().unwrap(), id)
    }
    fn delete_namespace_recorded(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
        deletion: &kosha_core::deletion::NewDeletion,
    ) -> Result<
        (
            kosha_core::Manifest,
            u64,
            kosha_core::deletion::DeletionRecord,
        ),
        KoshaError,
    > {
        self.inner
            .lock()
            .unwrap()
            .delete_namespace_recorded(id, retire_at_least, deletion)
    }
    fn begin_deletion(
        &mut self,
        deletion: &kosha_core::deletion::NewDeletion,
        last_version: u64,
    ) -> Result<kosha_core::deletion::DeletionRecord, KoshaError> {
        Ok(self
            .inner
            .lock()
            .unwrap()
            .begin_deletion(deletion, last_version))
    }
    fn record_deletion_attempt(
        &mut self,
        deletion_id: &str,
        objects_deleted: u64,
        error: Option<&str>,
    ) -> Result<kosha_core::deletion::DeletionRecord, KoshaError> {
        self.inner
            .lock()
            .unwrap()
            .record_deletion_attempt(deletion_id, objects_deleted, error)
    }
    fn deletion(
        &self,
        deletion_id: &str,
    ) -> Result<Option<kosha_core::deletion::DeletionRecord>, KoshaError> {
        Ok(self.inner.lock().unwrap().deletion(deletion_id))
    }
    fn deletions(
        &self,
        filter: &kosha_core::deletion::DeletionFilter,
    ) -> Result<Vec<kosha_core::deletion::DeletionRecord>, KoshaError> {
        Ok(self.inner.lock().unwrap().deletions(filter))
    }
    fn acquire_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        ttl: Duration,
    ) -> Result<Option<u64>, KoshaError> {
        Ok(self
            .inner
            .lock()
            .unwrap()
            .acquire_writer_lease(id, holder, ttl))
    }
    fn renew_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
        ttl: Duration,
    ) -> Result<bool, KoshaError> {
        Ok(self
            .inner
            .lock()
            .unwrap()
            .renew_writer_lease(id, holder, token, ttl))
    }
    fn release_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
    ) -> Result<(), KoshaError> {
        self.inner
            .lock()
            .unwrap()
            .release_writer_lease(id, holder, token);
        Ok(())
    }
    fn compare_and_swap_manifest_fenced(
        &mut self,
        id: &NamespaceId,
        expected: u64,
        manifest: kosha_core::Manifest,
        token: Option<u64>,
    ) -> Result<(), KoshaError> {
        let call = self
            .cas_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self
            .fail_next_cas
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(KoshaError::ControlPlane("transient CAS failure".into()));
        }
        let mut inner = self.inner.lock().unwrap();
        if let Some((old, new)) = self.takeover_before_next_cas.lock().unwrap().take() {
            let current = inner.writer_lease_token(id).unwrap();
            inner.release_writer_lease(id, &old, current);
            inner
                .acquire_writer_lease(id, &new, Duration::from_secs(60))
                .unwrap();
        }
        if let Some(hook) = self.on_cas.lock().unwrap().as_mut() {
            hook(call, &mut inner, &manifest)?;
        }
        inner.compare_and_swap_manifest_fenced(id, expected, manifest.clone(), token)?;
        self.committed_log.lock().unwrap().push(manifest);
        Ok(())
    }
}

fn state(
    shared: &Arc<Mutex<kosha_control::Controller>>,
    role: role::Role,
    lease: bool,
) -> (AppState, LeasedStore) {
    state_with_ttl(shared, role, lease, Duration::from_secs(60))
}

fn state_with_ttl(
    shared: &Arc<Mutex<kosha_control::Controller>>,
    role: role::Role,
    lease: bool,
    ttl: Duration,
) -> (AppState, LeasedStore) {
    // The clock alone collides between tests running in parallel (macOS
    // reports microseconds), and a test deleting its dir would take another
    // test's WAL with it.
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let store = LeasedStore::new(shared.clone());
    let dir = std::env::temp_dir().join(format!(
        "kosha-lease-test-{}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let state = AppState::with_options(
        dir,
        StateOptions {
            control_store: Some(Box::new(store.clone())),
            role: Some(role),
            writer_lease_ttl: Some(ttl),
            writer_lease: Some(lease),
            ..Default::default()
        },
    );
    (state, store)
}

fn call(state: &AppState, line: &str, body: serde_json::Value) -> String {
    let bytes = if body.is_null() {
        Vec::new()
    } else {
        serde_json::to_vec(&body).unwrap()
    };
    route(
        &format!("{line} HTTP/1.1\r\n"),
        &HashMap::new(),
        &bytes,
        "acme",
        state,
    )
}

fn status(response: &str) -> u16 {
    response
        .get(9..12)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0)
}

fn write(state: &AppState, ids: &[&str]) -> String {
    let documents: Vec<serde_json::Value> = ids
        .iter()
        .map(|id| {
            serde_json::json!({"id": id, "fields": [
                {"name": "title", "field_type": "Text", "value": format!("doc {id}")}
            ]})
        })
        .collect();
    call(
        state,
        "POST /v1/namespaces/docs/documents",
        serde_json::json!({ "documents": documents }),
    )
}

fn flush(state: &AppState) -> String {
    call(
        state,
        "POST /v1/namespaces/docs/flush",
        serde_json::Value::Null,
    )
}

fn ns() -> NamespaceId {
    NamespaceId("acme/docs".into())
}

fn committed(shared: &Arc<Mutex<kosha_control::Controller>>) -> kosha_core::Manifest {
    shared.lock().unwrap().manifest(&ns()).cloned().unwrap()
}

fn committed_docs(shared: &Arc<Mutex<kosha_control::Controller>>) -> u32 {
    committed(shared).segments.iter().map(|e| e.doc_count).sum()
}

/// Acceptance: two writers on one namespace. The first write takes the
/// lease; the second writer is refused (503 + Retry-After) and keeps being
/// refused, while the first commits.
#[test]
fn second_writer_is_refused_while_the_first_holds_the_lease() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Standalone, true);
    let (b, _) = state(&shared, role::Role::Ingest, true);

    assert_eq!(status(&write(&a, &["a1"])), 200);
    let refused = write(&b, &["b1"]);
    assert_eq!(status(&refused), 503, "{refused}");
    assert!(refused.contains("retry-after: 60"), "{refused}");
    // The fencing detail (tokens, tenant-qualified id) stays in the log.
    assert!(
        refused.contains("another writer owns this namespace"),
        "{refused}"
    );
    assert!(!refused.contains("fencing token"), "{refused}");
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(status(&write(&b, &["b2"])), 503);
    // Nothing of B's reached the namespace, and B buffered nothing.
    assert_eq!(b.indexer.pending_doc_count(&ns()), 0);
    assert_eq!(committed_docs(&shared), 1);
    assert_eq!(status(&write(&a, &["a2"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(committed_docs(&shared), 2);
}

/// Acceptance: both writers get as far as a commit. A takes its token,
/// pauses, and B takes the lease over before A's CAS. Exactly one commits:
/// A's CAS is fenced (not rebased), A drops its unpublished state and
/// accepts no further writes for the namespace, and B's writes commit.
#[test]
fn a_writer_fenced_at_commit_stops_writing_and_drops_unpublished_state() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, a_store) = state(&shared, role::Role::Ingest, true);
    let (b, _) = state(&shared, role::Role::Standalone, true);

    assert_eq!(status(&write(&a, &["a1"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    let before = committed(&shared);
    assert_eq!(status(&write(&a, &["a2"])), 200);
    *a_store.takeover_before_next_cas.lock().unwrap() = Some((
        a.writer_leases.holder().to_owned(),
        b.writer_leases.holder().to_owned(),
    ));
    let fenced = flush(&a);
    assert_eq!(status(&fenced), 503, "{fenced}");
    assert!(fenced.contains("retry-after:"), "{fenced}");
    assert!(a.writer_leases.is_fenced(&ns()));
    assert_eq!(a.metrics.writer_fenced_count(), 1);
    assert_eq!(b.metrics.writer_fenced_count(), 0);
    // Nothing changed in the control store; A rolled back to it.
    assert!(committed(&shared).same_contents(&before));
    assert_eq!(a.indexer.pending_doc_count(&ns()), 0);
    assert_eq!(
        a.indexer.manifest_version(&ns()),
        Some(before.version),
        "unpublished local state dropped"
    );
    // A accepts no further writes for the namespace...
    assert_eq!(status(&write(&a, &["a3"])), 503);
    assert_eq!(a.indexer.pending_doc_count(&ns()), 0);
    // ...and B, the new owner, commits.
    assert_eq!(status(&write(&b, &["b1"])), 200);
    assert_eq!(status(&flush(&b)), 200);
    assert_eq!(committed_docs(&shared), 2);
    assert_eq!(status(&write(&a, &["a4"])), 503);
    assert_eq!(status(&flush(&a)), 503);
    assert_eq!(shared.lock().unwrap().writer_lease_token(&ns()), Some(2));
    // One takeover is one fence, however many writes it refuses.
    assert_eq!(a.metrics.writer_fenced_count(), 1);
    assert_eq!(b.metrics.writer_fenced_count(), 0);
}

/// A renewal that finds the lease taken over fences the namespace too.
#[test]
fn a_lost_renewal_fences_the_namespace() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, true);
    assert_eq!(status(&write(&a, &["a1"])), 200);
    {
        let mut inner = shared.lock().unwrap();
        inner.release_writer_lease(&ns(), a.writer_leases.holder(), 1);
        assert_eq!(
            inner.acquire_writer_lease(&ns(), "someone-else", Duration::from_secs(60)),
            Some(2)
        );
    }
    assert_eq!(a.metrics.writer_fenced_count(), 0);
    a.renew_writer_leases();
    assert!(a.writer_leases.is_fenced(&ns()));
    assert_eq!(a.metrics.writer_fenced_count(), 1);
    assert_eq!(a.indexer.pending_doc_count(&ns()), 0);
    assert_eq!(status(&write(&a, &["a2"])), 503);
    a.renew_writer_leases();
    assert_eq!(a.metrics.writer_fenced_count(), 1);
}

/// `KOSHA_WRITER_LEASE=off`: two writers behave exactly as before #254,
/// rebasing onto each other's commits.
#[test]
fn leases_off_keeps_the_rebasing_multi_writer_behaviour() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Standalone, false);
    let (b, _) = state(&shared, role::Role::Standalone, false);
    assert_eq!(status(&write(&a, &["a1"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(status(&write(&b, &["b1"])), 200);
    assert_eq!(status(&flush(&b)), 200);
    assert_eq!(committed_docs(&shared), 2);
    assert_eq!(shared.lock().unwrap().writer_lease_token(&ns()), None);
}

/// Object storage stand-in for the indexer: its segments come from the
/// ingest writer's data dir. `on_hydrate` runs once, between the indexer's
/// plan and its merge (an ingest flush racing the compaction).
struct IngestDirStorage<'a> {
    remote: PathBuf,
    local: PathBuf,
    on_hydrate: Mutex<Option<Box<dyn FnOnce() + 'a>>>,
    /// Every segment directory a pass asked to hydrate.
    requested: Mutex<Vec<PathBuf>>,
}

impl CompactionStorage for IngestDirStorage<'_> {
    fn segment_sizes(&self, ns: &NamespaceId, manifest: &kosha_core::Manifest) -> SegmentSizes {
        let sizes = manifest
            .segments
            .iter()
            .filter_map(|e| {
                let rel = std::path::Path::new(&ns.0).join(&e.segment_id.0);
                Some((
                    e.segment_id.clone(),
                    local_dir_bytes(&self.remote.join(rel))?,
                ))
            })
            .collect();
        (sizes, None)
    }
    fn hydrate(&self, seg_paths: &[PathBuf]) {
        self.requested.lock().unwrap().extend_from_slice(seg_paths);
        fn copy(from: &std::path::Path, to: &std::path::Path) {
            std::fs::create_dir_all(to).unwrap();
            for entry in std::fs::read_dir(from).unwrap().flatten() {
                if entry.path().is_dir() {
                    copy(&entry.path(), &to.join(entry.file_name()));
                } else {
                    std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
                }
            }
        }
        for path in seg_paths {
            let rel = path.strip_prefix(&self.local).unwrap();
            if !path.exists() {
                copy(&self.remote.join(rel), path);
            }
        }
        if let Some(hook) = self.on_hydrate.lock().unwrap().take() {
            hook();
        }
    }
    fn evicts_superseded(&self) -> bool {
        false
    }
}

/// Acceptance: an indexer compaction concurrent with ingest flushes loses
/// no acknowledged document and keeps the ingest writer's WAL checkpoint
/// and origin. The indexer publishes with plain CAS + rebase (no lease,
/// no WAL); the ingest writer rebases onto the compaction.
#[test]
fn indexer_compaction_racing_ingest_flushes_loses_nothing_and_keeps_the_wal_checkpoint() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    for batch in [["a", "b"], ["c", "d"], ["e", "f"], ["g", "h"]] {
        assert_eq!(status(&write(&ingest, &batch)), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    let origin = committed(&shared).wal_origin.clone();
    assert!(origin.is_some());

    let (indexer, _) = state(&shared, role::Role::Indexer, true);
    assert!(
        indexer.writer_leases.held_token(&ns()).is_none(),
        "an indexer takes no writer lease on the namespace for compaction"
    );
    // The indexer serves only the compaction admin API.
    assert!(!role::Role::indexer_serves(
        "POST /v1/namespaces/docs/documents"
    ));

    let storage = IngestDirStorage {
        remote: ingest.data_dir.clone(),
        local: indexer.data_dir.clone(),
        requested: Mutex::default(),
        on_hydrate: Mutex::new(Some(Box::new(|| {
            assert_eq!(status(&write(&ingest, &["i", "j"])), 200);
            assert_eq!(status(&flush(&ingest)), 200);
        }))),
    };
    let opts = compact_options(&indexer, kosha_write::CompactMode::Full, None, None);
    let outcome = compaction_pass_with(&indexer, &storage, &ns(), opts, |_| {}).unwrap();
    assert!(outcome.merged, "{outcome:?}");

    // The compaction committed over the racing flush: its inputs are gone,
    // the flushed segment is kept, and the WAL fields are the ingest's.
    let after_compaction = committed(&shared);
    assert_eq!(
        after_compaction.segments.len(),
        2,
        "{:?}",
        after_compaction.segments
    );
    assert_eq!(after_compaction.wal_origin, origin);
    assert_eq!(
        after_compaction.wal_checkpoint,
        ingest.indexer.manifest(&ns()).unwrap().wal_checkpoint
    );
    assert_eq!(committed_docs(&shared), 10);

    // The ingest writer's next flush rebases onto the compaction.
    assert_eq!(status(&write(&ingest, &["k"])), 200);
    assert_eq!(status(&flush(&ingest)), 200);
    let last = committed(&shared);
    assert_eq!(committed_docs(&shared), 11);
    assert_eq!(last.wal_origin, origin);
    assert_eq!(
        last.wal_checkpoint,
        ingest.indexer.manifest(&ns()).unwrap().wal_checkpoint
    );
    assert!(last
        .segments
        .iter()
        .any(|e| e.segment_id.0.contains("-compact-")));
}

/// Acceptance: an indexer killed mid-compaction (merged locally, dropped
/// before publishing) leaves the published manifest intact and loses no
/// write.
#[test]
fn indexer_dropped_before_publishing_leaves_the_manifest_intact() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    for batch in [["a", "b"], ["c", "d"], ["e", "f"]] {
        assert_eq!(status(&write(&ingest, &batch)), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    let before = committed(&shared);
    {
        let (indexer, _) = state(&shared, role::Role::Indexer, true);
        let storage = IngestDirStorage {
            remote: ingest.data_dir.clone(),
            local: indexer.data_dir.clone(),
            requested: Mutex::default(),
            on_hydrate: Mutex::new(None),
        };
        let paths: Vec<PathBuf> = before
            .segments
            .iter()
            .map(|e| before.segment_dir(&indexer.data_dir, &ns(), &e.segment_id))
            .collect();
        storage.hydrate(&paths);
        let result = indexer
            .indexer
            .compact_namespace_with_options(&ns(), kosha_write::CompactOptions::full())
            .unwrap();
        assert!(result.merged);
        // Killed here: dropped without publishing.
    }
    assert!(committed(&shared).same_contents(&before));
    assert_eq!(status(&write(&ingest, &["g"])), 200);
    assert_eq!(status(&flush(&ingest)), 200);
    assert_eq!(committed_docs(&shared), 7);
    assert_eq!(committed(&shared).wal_origin, before.wal_origin);
}

/// Stand-in for shared object storage: copy the deletion bitmaps
/// (`{ns}/{segment}/deletes-*.roaring`) the ingest wrote under `from` to
/// `to`, where the indexer reads committed deletes.
fn share_deletion_bitmaps(from: &std::path::Path, to: &std::path::Path) {
    let Ok(segments) = std::fs::read_dir(from.join(&ns().0)) else {
        return;
    };
    for segment in segments.flatten().filter(|e| e.path().is_dir()) {
        for file in std::fs::read_dir(segment.path()).unwrap().flatten() {
            if file.file_name().to_string_lossy().starts_with("deletes-") {
                let dir = to.join(&ns().0).join(segment.file_name());
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::copy(file.path(), dir.join(file.file_name())).unwrap();
            }
        }
    }
}

/// RC3: the ingest rewrites a document in one of an indexer compaction's
/// inputs while it merges, and publishes first. The indexer's rebase
/// carries the ingest's upsert tombstone onto its merge output and
/// publishes; before, it aborted (`remote deleted documents in segment …,
/// which this writer compacted away`) and continuously rewritten
/// namespaces never compacted.
#[test]
fn indexer_compaction_carries_an_ingest_rewrite_of_one_of_its_inputs() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    for batch in [["a", "b"], ["c", "d"]] {
        assert_eq!(status(&write(&ingest, &batch)), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    let (indexer, _) = state(&shared, role::Role::Indexer, true);
    let storage = IngestDirStorage {
        remote: ingest.data_dir.clone(),
        local: indexer.data_dir.clone(),
        requested: Mutex::default(),
        // Mid-merge, the ingest rewrites `a`: a new delete in an input.
        on_hydrate: Mutex::new(Some(Box::new(|| {
            assert_eq!(status(&write(&ingest, &["a"])), 200);
            assert_eq!(status(&flush(&ingest)), 200);
            share_deletion_bitmaps(&ingest.data_dir, &indexer.data_dir);
        }))),
    };
    let opts = compact_options(&indexer, kosha_write::CompactMode::Full, None, None);
    let first = compaction_pass_with(&indexer, &storage, &ns(), opts, |_| {}).unwrap();
    assert!(first.merged, "{first:?}");
    // The merge output (a, b, c, d with the old `a` masked) and the
    // ingest's segment holding the new `a`.
    let mut after = committed(&shared);
    assert_eq!(after.segments.len(), 2, "{:?}", after.segments);
    let rewrite = after
        .segments
        .iter()
        .find(|e| e.doc_count == 1)
        .expect("the ingest's rewrite segment")
        .segment_id
        .clone();
    kosha_core::deletes::hydrate(&mut after, |segment, vector| {
        let path = vector.path(&ns(), segment)?;
        Ok(std::fs::read(indexer.data_dir.join(&path))
            .or_else(|_| std::fs::read(ingest.data_dir.join(&path)))?)
    })
    .unwrap();
    // Every live (id, segment) of the committed manifest.
    let mut live: Vec<(String, kosha_core::SegmentId)> = Vec::new();
    for entry in &after.segments {
        let dead = after.tombstones.get(&entry.segment_id);
        let dir = [&indexer.data_dir, &ingest.data_dir]
            .into_iter()
            .map(|root| after.segment_dir(root, &ns(), &entry.segment_id))
            .find(|dir| dir.exists())
            .expect("segment on disk");
        for record in kosha_segment::SegmentReader::open(dir)
            .unwrap()
            .iter_doc_records()
        {
            let record = record.unwrap();
            if !dead.is_some_and(|d| d.contains(&record.doc_seq)) {
                live.push((record.doc_id.0, entry.segment_id.clone()));
            }
        }
    }
    live.sort_by(|x, y| x.0.cmp(&y.0));
    let ids: Vec<&str> = live.iter().map(|(id, _)| id.as_str()).collect();
    assert_eq!(ids, ["a", "b", "c", "d"], "each id live exactly once");
    assert_eq!(live[0].1, rewrite, "`a` is live at its new copy only");
    assert!(live[1..].iter().all(|(_, segment)| *segment != rewrite));
}

/// Publish-wedge §9 (12-03 staging): an indexer compaction whose publish
/// cannot be rebased (here another writer compacted the same inputs while
/// it merged) was kept as unpublished local state, so every later pass
/// planned from the same stale base and never published again (`rebase
/// aborted`, repeating with the same expected version). The next pass
/// must drop it, follow the committed manifest and compact that.
#[test]
fn indexer_drops_a_compaction_it_cannot_rebase_and_compacts_the_committed_manifest() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    for batch in [["a", "b"], ["c", "d"]] {
        assert_eq!(status(&write(&ingest, &batch)), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    let (indexer, _) = state(&shared, role::Role::Indexer, true);
    let storage = IngestDirStorage {
        remote: ingest.data_dir.clone(),
        local: indexer.data_dir.clone(),
        requested: Mutex::default(),
        // Mid-merge, the ingest compacts the same inputs and publishes,
        // then writes more: the indexer's merge can no longer be rebased.
        on_hydrate: Mutex::new(Some(Box::new(|| {
            assert!(
                ingest
                    .indexer
                    .compact_namespace_with_options(&ns(), kosha_write::CompactOptions::full())
                    .unwrap()
                    .merged
            );
            ingest.publish_namespace(&ns()).unwrap();
            assert_eq!(status(&write(&ingest, &["e", "f"])), 200);
            assert_eq!(status(&flush(&ingest)), 200);
            share_deletion_bitmaps(&ingest.data_dir, &indexer.data_dir);
        }))),
    };
    let opts = compact_options(&indexer, kosha_write::CompactMode::Full, None, None);
    let first = compaction_pass_with(&indexer, &storage, &ns(), opts.clone(), |_| {});
    assert!(
        first
            .as_ref()
            .is_err_and(|e| e.message.contains("publication failed")),
        "{first:?}"
    );
    assert_eq!(committed(&shared).segments.len(), 2);

    let second = compaction_pass_with(&indexer, &storage, &ns(), opts, |_| {}).unwrap();
    assert!(second.merged, "{second:?}");
    let after = committed(&shared);
    assert_eq!(after.segments.len(), 1, "{:?}", after.segments);
    assert_eq!(committed_docs(&shared), 6);
}

/// Publish-wedge 4b, indexer path: a segment whose every document was
/// superseded leaves the committed manifest without being hydrated or
/// read.
#[test]
fn indexer_drops_a_fully_superseded_segment_without_hydrating_it() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    let (indexer, _) = state(&shared, role::Role::Indexer, true);
    for batch in [["a", "b"], ["a", "b"]] {
        assert_eq!(status(&write(&ingest, &batch)), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    share_deletion_bitmaps(&ingest.data_dir, &indexer.data_dir);
    let before = committed(&shared);
    assert_eq!(before.segments.len(), 2);
    let dead = before.segments[0].segment_id.clone();

    let storage = IngestDirStorage {
        remote: ingest.data_dir.clone(),
        local: indexer.data_dir.clone(),
        on_hydrate: Mutex::new(None),
        requested: Mutex::default(),
    };
    let opts = compact_options(&indexer, kosha_write::CompactMode::Tiered, None, None);
    let outcome = compaction_pass_with(&indexer, &storage, &ns(), opts, |_| {}).unwrap();
    assert!(outcome.merged, "{outcome:?}");
    let requested = storage.requested.lock().unwrap().clone();
    assert!(requested.is_empty(), "hydrated: {requested:?}");

    let after = committed(&shared);
    assert!(
        after.segments.iter().all(|e| e.segment_id != dead),
        "{:?}",
        after.segments
    );
    assert!(!after
        .segments
        .iter()
        .any(|e| e.segment_id.0.contains("-compact-")));
    assert_eq!(after.segments.len(), 1, "{:?}", after.segments);
    assert_eq!(committed_docs(&shared), 2);
}

/// 4b under live writes (review of #829): the drop of a fully superseded
/// segment must not share a publish with the live group. Another writer
/// compacts the live inputs while the live group merges, so that group's
/// rebase aborts; the dead segment must already be gone by then.
#[test]
fn indexer_dead_segment_drop_survives_an_aborted_live_merge() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    let (indexer, _) = state(&shared, role::Role::Indexer, true);
    for batch in [["a", "b"], ["a", "b"], ["c", "d"]] {
        assert_eq!(status(&write(&ingest, &batch)), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    share_deletion_bitmaps(&ingest.data_dir, &indexer.data_dir);
    let before = committed(&shared);
    assert_eq!(before.segments.len(), 3);
    let dead = before.segments[0].segment_id.clone();
    let live_inputs: Vec<kosha_core::ManifestEntry> = before.segments[1..].to_vec();

    let storage = IngestDirStorage {
        remote: ingest.data_dir.clone(),
        local: indexer.data_dir.clone(),
        requested: Mutex::default(),
        // While the live inputs are hydrated, the ingest compacts exactly
        // those inputs and publishes (the dead segment is not among them).
        on_hydrate: Mutex::new(Some(Box::new(|| {
            let plan = kosha_write::compaction::MergePlan {
                inputs: live_inputs,
            };
            assert!(ingest.indexer.compact_planned(&ns(), &plan).unwrap().merged);
            ingest.publish_namespace(&ns()).unwrap();
            share_deletion_bitmaps(&ingest.data_dir, &indexer.data_dir);
        }))),
    };
    let opts = compact_options(&indexer, kosha_write::CompactMode::Tiered, None, None);
    let outcome = compaction_pass_with(&indexer, &storage, &ns(), opts, |_| {});
    assert!(
        outcome
            .as_ref()
            .is_err_and(|e| e.message.contains("publication failed")),
        "the live group's rebase aborts: {outcome:?}"
    );
    let after = committed(&shared);
    assert!(
        after.segments.iter().all(|e| e.segment_id != dead),
        "the dead segment is still committed: {:?}",
        after.segments
    );
    assert_eq!(after.segments.len(), 1, "{:?}", after.segments);
    assert_eq!(committed_docs(&shared), 4);
}

/// Acceptance: with `KOSHA_COMPACTION_ON_INGEST=false` the ingest pod runs
/// no compaction scheduler; standalone and indexer do.
#[test]
fn compaction_scheduler_placement_follows_the_role() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (mut ingest, _) = state(&shared, role::Role::Ingest, true);
    assert!(
        ingest.runs_compaction_scheduler(),
        "default: today's behaviour"
    );
    ingest.compaction_on_ingest = false;
    assert!(!ingest.runs_compaction_scheduler());
    let status_body = handle_compaction_status(&ingest);
    assert!(status_body.contains("\"enabled\":false"), "{status_body}");
    let (indexer, _) = state(&shared, role::Role::Indexer, true);
    assert!(indexer.runs_compaction_scheduler());
}

/// The indexer answers 404 to everything but probes and the compaction
/// admin API, over a real socket.
#[test]
fn indexer_serves_only_probes_and_compaction_admin() {
    use std::io::Write;
    use std::net::TcpStream;
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (indexer, _) = state(&shared, role::Role::Indexer, true);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || serve(listener, Arc::new(indexer), Duration::from_secs(30)));
    let get = |method: &str, path: &str| -> u16 {
        let mut s = TcpStream::connect(addr).unwrap();
        s.write_all(
            format!("{method} {path} HTTP/1.1\r\nhost: i\r\ncontent-length: 2\r\n\r\n{{}}")
                .as_bytes(),
        )
        .unwrap();
        let resp = crate::http::read_response_string(&mut s).unwrap();
        status(&resp)
    };
    assert_eq!(get("GET", "/healthz"), 200);
    assert_eq!(get("GET", "/readyz"), 200);
    // Routed to the admin handler, which wants the admin key (403), not
    // refused by role (404).
    assert_eq!(get("GET", "/v1/admin/compaction-status"), 403);
    assert_eq!(get("POST", "/v1/admin/compact-namespace"), 403);
    assert_eq!(get("POST", "/v1/namespaces/docs/documents"), 404);
    assert_eq!(get("POST", "/v1/namespaces/docs/search"), 404);
    assert_eq!(get("POST", "/index"), 404);
    assert_eq!(get("GET", "/stats"), 404);
}

fn wal_state(
    shared: &Arc<Mutex<kosha_control::Controller>>,
    role: role::Role,
    wal_store: Option<Arc<dyn kosha_write::wal::WalStore>>,
    wal_reader_store: Option<Arc<dyn kosha_write::wal::WalStore>>,
    ttl: Duration,
) -> (AppState, LeasedStore) {
    wal_state_with(
        shared,
        role,
        wal_store,
        wal_reader_store,
        ttl,
        StateOptions::default(),
    )
}

/// [`wal_state`] with `options` for everything it does not set itself.
fn wal_state_with(
    shared: &Arc<Mutex<kosha_control::Controller>>,
    role: role::Role,
    wal_store: Option<Arc<dyn kosha_write::wal::WalStore>>,
    wal_reader_store: Option<Arc<dyn kosha_write::wal::WalStore>>,
    ttl: Duration,
    options: StateOptions,
) -> (AppState, LeasedStore) {
    static NEXT_DIR: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = NEXT_DIR.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("kosha-wal-idx-{}-{seq}", std::process::id()));
    let store = LeasedStore::new(Arc::clone(shared));
    let app = AppState::with_options(
        dir,
        StateOptions {
            wal_store,
            wal_reader_store,
            control_store: Some(Box::new(store.clone())),
            role: Some(role),
            writer_lease_ttl: Some(ttl),
            writer_lease: Some(true),
            wal_indexing: Some(role::WalIndexingMode::Indexer),
            ..options
        },
    );
    (app, store)
}

/// Acceptance (#254): ingest in `KOSHA_WAL_INDEXING=indexer` appends only to
/// the durable WAL; an indexer pod turns the WAL tail into segments under a
/// writer lease, publishes the manifest, and ingest reclaims the covered WAL
/// files once it observes the committed manifest.
#[test]
fn wal_indexer_turns_durable_wal_into_segments_and_ingest_reclaims_wal() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend.clone()), "ingest-0")
            .unwrap(),
    );

    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        Duration::from_secs(30),
    );
    let (indexer, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        Duration::from_secs(30),
    );

    // Ingest appends to the durable WAL without flushing segments locally.
    assert_eq!(status(&write(&ingest, &["a", "b"])), 200);
    assert_eq!(
        committed_docs(&shared),
        0,
        "WAL-only ingest does not flush segments locally"
    );
    assert!(
        backend
            .keys()
            .iter()
            .any(|k| kosha_write::object_wal::is_group_object(k)),
        "write is durable in the object WAL"
    );
    ingest.indexer.sync_wal_frontier().unwrap();

    // Indexer consumes the WAL tail under a writer lease and commits.
    let report = wal_indexer::run_wal_indexer_tick(&indexer);
    assert_eq!(report.indexed_namespaces, 1);
    assert_eq!(report.indexed_records, 1);
    assert_eq!(report.errors, 0);
    assert_eq!(committed_docs(&shared), 2);
    let manifest = committed(&shared);
    assert_eq!(
        manifest.wal_origin.as_deref(),
        Some(ingest.indexer.wal_origin())
    );
    assert!(manifest.wal_checkpoint > 0);

    // Discovery remembered what it read, so later ticks fetch only new
    // objects.
    assert!(indexer.wal_discovery.object_count() > 0);

    // A second tick sees nothing new to index.
    let second = wal_indexer::run_wal_indexer_tick(&indexer);
    assert_eq!(second.indexed_namespaces, 0);

    // Once ingest refreshes manifests from the control store, it reclaims
    // the WAL object covered by the indexer's published checkpoint.
    ingest.run_manifest_refresh_tick();
    // The next discovery forgets the reclaimed objects with the LIST.
    let groups_left = backend
        .keys()
        .iter()
        .filter(|k| kosha_write::object_wal::is_group_object(k))
        .count();
    wal_indexer::run_wal_indexer_tick(&indexer);
    assert!(indexer.wal_discovery.object_count() <= groups_left);
    assert!(
        !backend
            .keys()
            .iter()
            .any(|k| kosha_write::object_wal::is_group_object(k)),
        "covered WAL objects reclaimed after indexer commit: {:?}",
        backend.keys()
    );
}

/// An indexer pod defaults to one segment writer per CPU it may use, and
/// bounds builds across all its namespaces by the same count; other roles
/// keep 4 writers and no process-wide bound.
#[test]
fn an_indexer_pod_builds_segments_on_every_cpu_it_may_use() {
    if std::env::var_os("KOSHA_MAX_CONCURRENT_FLUSH_WRITERS").is_some() {
        return;
    }
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let ttl = Duration::from_secs(30);
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend), "ingest-0").unwrap(),
    );
    let (indexer, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        ttl,
    );
    assert_eq!(indexer.indexer.max_concurrent_flush_writers(), cores);
    assert_eq!(indexer.indexer.max_concurrent_segment_builds(), Some(cores));
    let (ingest, _) = wal_state(&shared, role::Role::Ingest, Some(wal), None, ttl);
    assert_eq!(ingest.indexer.max_concurrent_flush_writers(), 4);
    assert_eq!(ingest.indexer.max_concurrent_segment_builds(), None);
}

/// A transient (non-fence) failure on an indexer's commit leaves its local
/// manifest, and with it the local `wal_checkpoint`, ahead of the committed
/// one. Discovery and the tail read go by the local checkpoint, so the next
/// pass finds nothing to read; indexer pods have no idle-flush timer and
/// following does not publish. Without a write to the namespace, those
/// records stayed invisible until a restart. A later pass publishes them.
#[test]
fn a_transient_failure_on_the_last_commit_is_published_by_the_next_pass() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend), "ingest-0").unwrap(),
    );
    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        Duration::from_secs(30),
    );
    let (indexer, store) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        Duration::from_secs(30),
    );
    assert_eq!(status(&write(&ingest, &["a", "b"])), 200);
    ingest.indexer.sync_wal_frontier().unwrap();

    store
        .fail_next_cas
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let failed = wal_indexer::run_wal_indexer_tick(&indexer);
    assert_eq!(failed.errors, 1, "{failed:?}");
    assert_eq!(committed_docs(&shared), 0);

    let retry = wal_indexer::run_wal_indexer_tick(&indexer);
    assert_eq!(retry.errors, 0, "{retry:?}");
    assert_eq!(committed_docs(&shared), 2, "{retry:?}");
    let manifest = committed(&shared);
    assert_eq!(
        Some(manifest.wal_checkpoint),
        indexer
            .indexer
            .manifest_cloned(&ns())
            .map(|m| m.wal_checkpoint)
    );
    assert_eq!(
        indexer.indexer.published_version(&ns()),
        indexer.indexer.manifest_version(&ns())
    );
}

/// Two indexers on one stream: ingest reclaims the object indexer A's
/// publish covers while indexer B has listed the stream and not yet read
/// it. B's tick must still index the namespace that is pending, not lose
/// the whole scan to the reclaimed object (staging 12-04: "failed to scan
/// WAL stream: WAL object ... errors=1", more often with more indexers).
#[test]
fn an_object_reclaimed_mid_scan_does_not_cost_another_indexer_its_tick() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend.clone()), "ingest-0")
            .unwrap(),
    );
    let ttl = Duration::from_secs(30);
    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        ttl,
    );
    let ingest = Arc::new(ingest);
    let (indexer_a, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        ttl,
    );
    let (indexer_b, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        ttl,
    );

    assert_eq!(status(&write(&ingest, &["a"])), 200);
    ingest.indexer.sync_wal_frontier().unwrap();
    let first = wal_indexer::run_wal_indexer_tick(&indexer_a);
    assert_eq!((first.indexed_namespaces, first.errors), (1, 0));
    let covered = backend
        .keys()
        .into_iter()
        .find(|k| k.ends_with(".bin"))
        .unwrap();

    let other = serde_json::json!({"documents": [{"id": "o", "fields": [
        {"name": "title", "field_type": "Text", "value": "doc o"}
    ]}]});
    assert_eq!(
        status(&call(&ingest, "POST /v1/namespaces/other/documents", other)),
        200
    );
    ingest.indexer.sync_wal_frontier().unwrap();

    let reclaimer = Arc::clone(&ingest);
    backend.before_next_group_get(move || reclaimer.run_manifest_refresh_tick());
    let report = wal_indexer::run_wal_indexer_tick(&indexer_b);
    assert!(!backend.keys().contains(&covered), "the race happened");
    assert_eq!(
        report,
        wal_indexer::WalIndexTickReport {
            indexed_namespaces: 1,
            indexed_records: 1,
            ..Default::default()
        }
    );
    let other_ns = NamespaceId("acme/other".into());
    let manifest = shared.lock().unwrap().manifest(&other_ns).cloned().unwrap();
    assert_eq!(
        manifest.segments.iter().map(|e| e.doc_count).sum::<u32>(),
        1
    );
}

/// Acceptance (#254): two indexer pods on one namespace; killing the first
/// mid-build (after taking the lease and writing local segments, before CAS)
/// loses zero acknowledged writes. Once its lease lapses, the second indexer
/// takes over with a higher fencing token, replays the durable WAL, and
/// commits; the stalled first indexer is fenced if it later tries to CAS.
#[test]
fn wal_indexer_killed_mid_build_loses_no_acknowledged_writes_and_replacement_fences_it() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend.clone()), "ingest-0")
            .unwrap(),
    );
    let ttl = Duration::from_millis(300);

    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        ttl,
    );
    let (indexer_a, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        ttl,
    );
    let (indexer_b, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        ttl,
    );

    assert_eq!(status(&write(&ingest, &["a", "b", "c"])), 200);
    ingest.indexer.sync_wal_frontier().unwrap();

    // Indexer A acquires the writer lease, reads the WAL, and builds the
    // segment locally — then stalls/dies before publishing the manifest.
    let token_a = indexer_a
        .writer_leases
        .token(&ns(), &indexer_a.controller)
        .unwrap();
    assert_eq!(token_a, Some(1));
    let reader = kosha_write::wal::WalReader::open(Arc::clone(&wal))
        .unwrap()
        .unwrap();
    let (_max_lsn, records) = reader.read_namespace_tail(&ns(), 0).unwrap();
    assert!(indexer_a
        .indexer
        .index_wal_records(&ns(), reader.origin(), records)
        .unwrap());

    // While A's lease is live, B skips the namespace instead of racing.
    let blocked = wal_indexer::run_wal_indexer_tick(&indexer_b);
    assert_eq!(blocked.skipped_leased, 1);
    assert_eq!(blocked.indexed_namespaces, 0);

    // A's lease lapses (simulating pod kill without graceful release).
    std::thread::sleep(ttl + Duration::from_millis(60));

    // B takes over with token 2, replays the durable WAL, and commits all 3 docs.
    let recovered = wal_indexer::run_wal_indexer_tick(&indexer_b);
    assert_eq!(recovered.indexed_namespaces, 1);
    assert_eq!(recovered.errors, 0);
    assert_eq!(committed_docs(&shared), 3);
    assert_eq!(shared.lock().unwrap().writer_lease_token(&ns()), Some(2));

    // If A was merely paused and wakes up to publish with stale token 1,
    // Postgres/ControlStore fences it and A drops its unpublished state.
    let err = indexer_a.publish_namespace(&ns()).unwrap_err();
    assert!(
        matches!(err, KoshaError::Fenced { .. }),
        "expected Fenced, got {err:?}"
    );
    assert_eq!(committed_docs(&shared), 3);
}

/// Acceptance (#254): multiple indexer pods coordinate compaction via
/// per-namespace compaction leases (`__compact__/{ns}`), sharding namespaces
/// across replicas without colliding with the ingest pod's writer lease.
#[test]
fn two_indexers_coordinate_compaction_with_per_namespace_compaction_leases() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    let (indexer_a, _) = state(&shared, role::Role::Indexer, true);
    let (indexer_b, _) = state(&shared, role::Role::Indexer, true);

    // Ingest holds the real writer lease on `ns()`.
    assert_eq!(
        ingest
            .writer_leases
            .token(&ns(), &ingest.controller)
            .unwrap(),
        Some(1)
    );

    // Indexer A can still acquire the compaction lease for `ns()` without
    // colliding with ingest's writer lease.
    assert!(indexer_a
        .writer_leases
        .try_acquire_compaction_lease(&ns(), &indexer_a.controller));
    // Indexer B sees A's compaction lease and skips `ns()`, but can compact
    // another namespace concurrently.
    assert!(!indexer_b
        .writer_leases
        .try_acquire_compaction_lease(&ns(), &indexer_b.controller));
    let other = NamespaceId("other".into());
    assert!(indexer_b
        .writer_leases
        .try_acquire_compaction_lease(&other, &indexer_b.controller));

    // Once A releases its compaction lease, B can take it.
    indexer_a
        .writer_leases
        .release_compaction_lease(&ns(), &indexer_a.controller);
    assert!(indexer_b
        .writer_leases
        .try_acquire_compaction_lease(&ns(), &indexer_b.controller));
}

/// Regression: with `KOSHA_COMPACTION_MAX_CONCURRENT=1` (the default), a peer
/// indexer holding the compaction lease on the #1 due namespace used to starve
/// every other indexer replica because `select_due` truncated to `budget = 1`
/// before attempting the lease. A peer-held lease must skip to the next due
/// namespace on the same tick.
#[test]
fn indexer_scheduler_skips_peer_leased_namespace_and_compacts_next_due() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    let (indexer_a, _) = state(&shared, role::Role::Indexer, true);
    let (indexer_b, _) = state(&shared, role::Role::Indexer, true);
    let indexer_b = Arc::new(indexer_b);

    let trigger = ingest
        .indexer
        .compaction_policy()
        .trigger_mergeable_segments;
    for name in ["alpha", "beta"] {
        for i in 0..trigger {
            let body = serde_json::json!({
                "documents": [{
                    "id": format!("{name}-{i}"),
                    "fields": [{"name": "title", "field_type": "Text", "value": format!("doc {i}")}]
                }]
            });
            assert_eq!(
                status(&call(
                    &ingest,
                    &format!("POST /v1/namespaces/{name}/documents"),
                    body,
                )),
                200
            );
            assert_eq!(
                status(&call(
                    &ingest,
                    &format!("POST /v1/namespaces/{name}/flush"),
                    serde_json::Value::Null,
                )),
                200
            );
        }
    }

    let alpha = NamespaceId("acme/alpha".into());
    let beta = NamespaceId("acme/beta".into());

    // Indexer A holds the compaction lease on `alpha` (which sorts first).
    assert!(indexer_a
        .writer_leases
        .try_acquire_compaction_lease(&alpha, &indexer_a.controller));

    // Indexer B (budget = 1) must skip `alpha` and start `beta` on the same tick.
    assert_eq!(indexer_b.compaction.remaining_budget(), 1);
    let started = run_compaction_scheduler_tick(&indexer_b, Instant::now());
    assert_eq!(
        started,
        vec![beta.clone()],
        "indexer_b must not starve behind indexer_a's lease on alpha"
    );

    // Wait for indexer_b's background compaction thread to finish cleanly.
    let deadline = Instant::now() + Duration::from_secs(10);
    while !indexer_b.compaction.running_namespaces().is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        indexer_b.compaction.running_namespaces().is_empty(),
        "compaction job on beta did not finish"
    );
    // Indexer A still owns alpha's lease; beta's lease was released when done.
    assert!(!indexer_b
        .writer_leases
        .try_acquire_compaction_lease(&alpha, &indexer_b.controller));
    assert!(indexer_a
        .writer_leases
        .try_acquire_compaction_lease(&beta, &indexer_a.controller));
}

/// A control-store error during compaction lease acquisition must stop the
/// tick instead of probing every remaining due namespace against a failing DB.
#[test]
fn indexer_scheduler_stops_tick_on_compaction_lease_store_error() {
    struct FailingLeaseStore {
        inner: LeasedStore,
        lease_attempts: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl ControlStore for FailingLeaseStore {
        fn create_namespace(&mut self, id: NamespaceId) -> Result<(), KoshaError> {
            self.inner.create_namespace(id)
        }
        fn ensure_namespace(&mut self, id: NamespaceId) {
            self.inner.ensure_namespace(id);
        }
        fn has_namespace(&self, id: &NamespaceId) -> bool {
            self.inner.has_namespace(id)
        }
        fn manifest(&self, id: &NamespaceId) -> Option<&kosha_core::Manifest> {
            self.inner.manifest(id)
        }
        fn manifest_mut(&mut self, id: &NamespaceId) -> Option<&mut kosha_core::Manifest> {
            self.inner.manifest_mut(id)
        }
        fn manifest_cloned(&self, id: &NamespaceId) -> Option<kosha_core::Manifest> {
            self.inner.manifest_cloned(id)
        }
        fn manifest_version(&self, id: &NamespaceId) -> Result<Option<u64>, KoshaError> {
            self.inner.manifest_version(id)
        }
        fn save_manifest(
            &mut self,
            id: &NamespaceId,
            manifest: &kosha_core::Manifest,
        ) -> Result<(), KoshaError> {
            self.inner.save_manifest(id, manifest)
        }
        fn compare_and_swap_manifest(
            &mut self,
            id: &NamespaceId,
            expected: u64,
            manifest: kosha_core::Manifest,
        ) -> Result<(), KoshaError> {
            self.inner.compare_and_swap_manifest(id, expected, manifest)
        }
        fn list_namespaces(&self) -> Vec<NamespaceId> {
            self.inner.list_namespaces()
        }
        fn namespace_count(&self) -> usize {
            self.inner.namespace_count()
        }
        fn delete_namespace(
            &mut self,
            id: &NamespaceId,
            retire_at_least: u64,
        ) -> Result<(kosha_core::Manifest, u64), KoshaError> {
            self.inner.delete_namespace(id, retire_at_least)
        }
        fn remove_namespace(
            &mut self,
            id: &NamespaceId,
        ) -> Result<Option<kosha_core::Manifest>, KoshaError> {
            self.inner.remove_namespace(id)
        }
        fn acquire_writer_lease(
            &mut self,
            _: &NamespaceId,
            _: &str,
            _: Duration,
        ) -> Result<Option<u64>, KoshaError> {
            self.lease_attempts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(KoshaError::ControlPlane("db unavailable".into()))
        }
    }

    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    let (indexer, leased) = state(&shared, role::Role::Indexer, true);
    let indexer = Arc::new(indexer);
    let trigger = ingest
        .indexer
        .compaction_policy()
        .trigger_mergeable_segments;
    for name in ["a", "b", "c"] {
        for i in 0..trigger {
            let body = serde_json::json!({
                "documents": [{
                    "id": format!("{name}-{i}"),
                    "fields": [{"name": "title", "field_type": "Text", "value": format!("doc {i}")}]
                }]
            });
            assert_eq!(
                status(&call(
                    &ingest,
                    &format!("POST /v1/namespaces/{name}/documents"),
                    body,
                )),
                200
            );
            assert_eq!(
                status(&call(
                    &ingest,
                    &format!("POST /v1/namespaces/{name}/flush"),
                    serde_json::Value::Null,
                )),
                200
            );
        }
    }

    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    *indexer.controller.lock().unwrap() = Box::new(FailingLeaseStore {
        inner: leased,
        lease_attempts: Arc::clone(&attempts),
    });

    let started = run_compaction_scheduler_tick(&indexer, Instant::now());
    assert!(started.is_empty());
    assert_eq!(
        attempts.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "store error should end the tick after the first failed lease acquire"
    );
    assert!(indexer.compaction.running_namespaces().is_empty());
}

/// Acceptance: `POST /v1/admin/compact-namespace` acquires the per-namespace
/// compaction lease (`__compact__/{ns}`), returning 409 when another pod
/// already holds it and releasing it when the pass finishes.
#[test]
fn api_compaction_acquires_and_releases_compaction_lease() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    let (indexer, _) = state(&shared, role::Role::Indexer, true);

    // Seed two segments on ingest so `ns()` exists in the control store.
    for id in ["d0", "d1"] {
        assert_eq!(status(&write(&ingest, &[id])), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    indexer.indexer_follow_all();

    // While the indexer holds the compaction lease on `ns()`, an API compact
    // call on ingest is refused with 409 instead of racing and failing rebase.
    assert!(indexer
        .writer_leases
        .try_acquire_compaction_lease(&ns(), &indexer.controller));
    let body = serde_json::json!({"namespace": ns().0, "mode": "full"}).to_string();
    let refused = handle_compact_namespace(body.as_bytes(), "acme", &ingest);
    assert!(
        refused.starts_with("HTTP/1.1 409 "),
        "expected 409 while peer holds compaction lease, got: {refused}"
    );
    // Refusal must not leak a running job slot on ingest.
    assert!(ingest.compaction.running_namespaces().is_empty());

    // Once the indexer releases the lease, the API call succeeds and releases
    // its own lease afterwards so the indexer can re-acquire it.
    indexer
        .writer_leases
        .release_compaction_lease(&ns(), &indexer.controller);
    let ok = handle_compact_namespace(body.as_bytes(), "acme", &ingest);
    assert!(
        ok.starts_with("HTTP/1.1 200 "),
        "expected 200 after peer released lease, got: {ok}"
    );
    assert!(indexer
        .writer_leases
        .try_acquire_compaction_lease(&ns(), &indexer.controller));
}

/// Regression: an indexer pod never serves reads; when object storage is
/// authoritative (`evicts_superseded() == true`), it must evict the freshly
/// published merged output segment from local scratch disk as well as the
/// superseded inputs so long multi-group runs cannot fill the volume (ENOSPC).
#[test]
fn indexer_compaction_evicts_published_output_from_local_disk() {
    struct EvictingStorage {
        remote: PathBuf,
        local: PathBuf,
    }
    impl CompactionStorage for EvictingStorage {
        fn segment_sizes(&self, ns: &NamespaceId, manifest: &kosha_core::Manifest) -> SegmentSizes {
            let sizes = manifest
                .segments
                .iter()
                .filter_map(|e| {
                    let rel = std::path::Path::new(&ns.0).join(&e.segment_id.0);
                    Some((
                        e.segment_id.clone(),
                        local_dir_bytes(&self.remote.join(rel))?,
                    ))
                })
                .collect();
            (sizes, None)
        }
        fn hydrate(&self, seg_paths: &[PathBuf]) {
            fn copy(from: &std::path::Path, to: &std::path::Path) {
                std::fs::create_dir_all(to).unwrap();
                for entry in std::fs::read_dir(from).unwrap().flatten() {
                    if entry.path().is_dir() {
                        copy(&entry.path(), &to.join(entry.file_name()));
                    } else {
                        std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
                    }
                }
            }
            for path in seg_paths {
                let rel = path.strip_prefix(&self.local).unwrap();
                if !path.exists() {
                    copy(&self.remote.join(rel), path);
                }
            }
        }
        fn evicts_superseded(&self) -> bool {
            true
        }
    }

    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    let (indexer, _) = state(&shared, role::Role::Indexer, true);

    for id in ["d0", "d1"] {
        assert_eq!(status(&write(&ingest, &[id])), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    indexer.indexer_follow_all();

    let storage = EvictingStorage {
        remote: ingest.data_dir.clone(),
        local: indexer.data_dir.clone(),
    };
    let opts = compact_options(&indexer, kosha_write::CompactMode::Full, None, None);
    let outcome = compaction_pass_with(&indexer, &storage, &ns(), opts, |_| {}).unwrap();
    assert!(outcome.merged);
    assert_eq!(outcome.segments_after, 1);
    assert!(outcome.bytes_evicted > 0);

    let ns_dir = indexer.data_dir.join(&ns().0);
    let remaining: Vec<String> = std::fs::read_dir(&ns_dir)
        .map(|rd| {
            rd.flatten()
                .filter(|e| e.path().is_dir())
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    assert!(
        remaining.is_empty(),
        "indexer left local segments on scratch disk after publish: {remaining:?}"
    );
}

/// A WAL object backend whose object PUTs can be slowed down, to hold a
/// split-mode write between its WAL enqueue and its apply.
#[cfg(feature = "s3")]
#[derive(Debug, Clone)]
struct SlowPutBackend {
    inner: kosha_write::object_wal::MemoryObjectBackend,
    delay_ms: Arc<std::sync::atomic::AtomicU64>,
    /// PUTs that have started their delay.
    held: Arc<std::sync::atomic::AtomicUsize>,
}

#[cfg(feature = "s3")]
impl kosha_write::object_wal::WalObjectBackend for SlowPutBackend {
    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        let delay = self.delay_ms.load(std::sync::atomic::Ordering::SeqCst);
        if delay > 0 {
            self.held.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(delay));
        }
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

/// Split-mode fixture: ingest + indexer + a query reader, sharing one
/// controller, one in-memory object WAL and one FakeS3 bucket.
#[cfg(feature = "s3")]
struct SplitFixture {
    shared: Arc<Mutex<kosha_control::Controller>>,
    backend: kosha_write::object_wal::MemoryObjectBackend,
    delay_ms: Arc<std::sync::atomic::AtomicU64>,
    held: Arc<std::sync::atomic::AtomicUsize>,
    _s3: crate::doc_store_fallback_tests::FakeS3,
    ingest: Arc<AppState>,
    indexer: AppState,
    reader: AppState,
}

#[cfg(feature = "s3")]
impl SplitFixture {
    fn new(name: &str) -> Self {
        use crate::doc_store_fallback_tests::{temp_dir, FakeS3};
        let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
        let backend = kosha_write::object_wal::MemoryObjectBackend::new();
        let delay_ms = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let held = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let slow = SlowPutBackend {
            inner: backend.clone(),
            delay_ms: Arc::clone(&delay_ms),
            held: Arc::clone(&held),
        };
        let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
            kosha_write::object_wal::ObjectWalStore::new(Arc::new(slow), "ingest-0").unwrap(),
        );
        let s3 = FakeS3::start(temp_dir(name));
        let (ingest, _) = wal_state(
            &shared,
            role::Role::Ingest,
            Some(Arc::clone(&wal)),
            None,
            Duration::from_secs(30),
        );
        let ingest = Arc::new(s3.attach(ingest));
        let (indexer, _) = wal_state(
            &shared,
            role::Role::Indexer,
            None,
            Some(Arc::clone(&wal)),
            Duration::from_secs(30),
        );
        let indexer = s3.attach(indexer);
        // Built before anything is committed: a query pod that follows the
        // control store.
        let (reader, _) = wal_state(
            &shared,
            role::Role::Query,
            None,
            None,
            Duration::from_secs(30),
        );
        let reader = s3.attach(reader);
        Self {
            shared,
            backend,
            delay_ms,
            held,
            _s3: s3,
            ingest,
            indexer,
            reader,
        }
    }

    fn tick(&self) -> wal_indexer::WalIndexTickReport {
        split_tick(&self.ingest, &self.indexer)
    }

    /// Live ids of the committed manifest, read the way a fresh query pod
    /// would: a new reader that follows the control store and searches.
    fn committed_ids(&self) -> Vec<String> {
        let reader = &self.reader;
        reader.run_manifest_refresh_tick();
        let response = call(
            reader,
            "POST /v1/namespaces/docs/search",
            serde_json::json!({"query_text": "doc", "top_k": 100}),
        );
        assert_eq!(status(&response), 200, "{response}");
        let body: serde_json::Value =
            serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        let mut ids: Vec<String> = body["results"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .map(|hit| hit["doc_id"].as_str().unwrap_or_default().to_string())
            .collect();
        ids.sort();
        ids
    }

    fn describe(&self) -> String {
        let m = committed(&self.shared);
        format!(
            "committed v{} checkpoint={} origin={:?} segments={:?} wal_keys={:?}",
            m.version,
            m.wal_checkpoint,
            m.wal_origin,
            m.segments
                .iter()
                .map(|s| (s.segment_id.0.clone(), s.doc_count))
                .collect::<Vec<_>>(),
            self.backend.keys()
        )
    }
}

#[cfg(feature = "s3")]
fn delete_id(state: &AppState, id: &str) -> String {
    call(
        state,
        "POST /v1/namespaces/docs/delete",
        serde_json::json!({"filter": {"ids": {"values": [id]}}}),
    )
}

/// Split mode, a delete on a pod other than the stream's ingest: an
/// indexer must not re-create the namespace from WAL records written before
/// the delete. Once the ingest learns of the delete (its manifest refresh)
/// it discards those records, and a new incarnation holds only what was
/// written after.
#[cfg(feature = "s3")]
#[test]
fn wal_indexer_does_not_resurrect_a_namespace_deleted_elsewhere() {
    let f = SplitFixture::new("split-delete-elsewhere");
    assert_eq!(status(&write(&f.ingest, &["a"])), 200);
    assert_eq!(f.tick().indexed_records, 1);
    f.ingest.run_manifest_refresh_tick();
    // Acknowledged, not indexed yet; then deleted on another pod.
    assert_eq!(status(&write(&f.ingest, &["b"])), 200);
    f.shared.lock().unwrap().delete_namespace(&ns(), 0).unwrap();

    f.tick();
    assert!(
        !f.shared.lock().unwrap().has_namespace(&ns()),
        "the indexer re-created the deleted namespace from its WAL records: {}",
        f.describe()
    );

    // The ingest learns of the delete; a later write starts a new
    // incarnation that holds only itself.
    f.ingest.run_manifest_refresh_tick();
    assert_eq!(status(&write(&f.ingest, &["c"])), 200);
    f.tick();
    assert_eq!(f.committed_ids(), vec!["c".to_string()], "{}", f.describe());
}

/// Split mode: an acknowledged write the indexer has not read yet, then a
/// delete of another (committed) document on the ingest, published before
/// the next indexer tick. The acknowledged write must end up committed
/// exactly once.
#[cfg(feature = "s3")]
#[test]
fn split_mode_delete_on_ingest_keeps_an_unindexed_acked_write() {
    let f = SplitFixture::new("split-delete-seq");
    assert_eq!(status(&write(&f.ingest, &["x"])), 200);
    assert_eq!(f.tick().indexed_records, 1);
    f.ingest.run_manifest_refresh_tick();
    eprintln!(
        "after x: {} ingest_pending={}",
        f.describe(),
        f.ingest.indexer.pending_doc_count(&ns())
    );

    // Acked, durable in the WAL, not read by the indexer yet.
    assert_eq!(status(&write(&f.ingest, &["a"])), 200);
    eprintln!(
        "after a: {} ingest_pending={}",
        f.describe(),
        f.ingest.indexer.pending_doc_count(&ns())
    );

    let response = delete_id(&f.ingest, "x");
    eprintln!("delete x: {response}");
    assert_eq!(status(&response), 200, "{response}");
    eprintln!("after delete: {}", f.describe());

    let report = f.tick();
    eprintln!("tick: {report:?}; {}", f.describe());
    assert_eq!(f.committed_ids(), vec!["a".to_string()], "{}", f.describe());
}

/// The same with the acknowledged write still between its WAL enqueue and
/// its apply when the delete starts (its S3 WAL PUT held for 1 s). The
/// delete's checkpoint is its own LSN, above the write's, so the write must
/// be in what the delete publishes. `lock_writes` (kosha-write lib.rs:831)
/// waits for in-flight appends to land in the buffer, and the delete's
/// `flush_namespace_in` then writes it into a segment.
#[cfg(feature = "s3")]
#[test]
fn split_mode_delete_racing_an_inflight_write_keeps_the_write() {
    let f = SplitFixture::new("split-delete-race");
    assert_eq!(status(&write(&f.ingest, &["x"])), 200);
    assert_eq!(f.tick().indexed_records, 1);
    f.ingest.run_manifest_refresh_tick();

    f.delay_ms.store(1000, std::sync::atomic::Ordering::SeqCst);
    let ingest = Arc::clone(&f.ingest);
    let writer = std::thread::spawn(move || {
        let response = write(&ingest, &["a"]);
        (response, Instant::now())
    });
    wait_for("the write's WAL PUT", || {
        f.held.load(std::sync::atomic::Ordering::SeqCst) > 0
    });
    f.delay_ms.store(0, std::sync::atomic::Ordering::SeqCst);
    let delete_started = Instant::now();
    let response = delete_id(&f.ingest, "x");
    let (written, write_done) = writer.join().unwrap();
    assert_eq!(status(&written), 200, "{written}");
    assert_eq!(status(&response), 200, "{response}");
    assert!(
        delete_started < write_done,
        "the delete ran while the write was in flight"
    );
    f.tick();
    assert_eq!(f.committed_ids(), vec!["a".to_string()], "{}", f.describe());
}

/// Split mode: once an indexer has committed a document the ingest
/// buffered, the ingest must stop holding it as unindexed. Untrimmed by
/// the committed checkpoint, the ingest's buffer grew with every write
/// until a flush path on the ingest drained it, and `unindexed_usage`
/// (the #255 backpressure input) counted all of it.
#[cfg(feature = "s3")]
#[test]
fn split_mode_ingest_forgets_documents_the_indexer_committed() {
    let f = SplitFixture::new("split-buffer-trim");
    assert_eq!(status(&write(&f.ingest, &["a", "b"])), 200);
    assert_eq!(status(&write(&f.ingest, &["c"])), 200);
    let report = f.tick();
    assert_eq!((report.indexed_records, report.errors), (2, 0));
    f.ingest.run_manifest_refresh_tick();
    assert_eq!(
        f.ingest.indexer.manifest_version(&ns()),
        Some(committed(&f.shared).version)
    );
    assert_eq!(
        f.ingest.indexer.unindexed_usage(&ns()).0,
        0,
        "ingest still buffers {} document(s) the indexer committed through checkpoint {}",
        f.ingest.indexer.pending_doc_count(&ns()),
        committed(&f.shared).wal_checkpoint
    );
}

/// Split mode: a flush on the ingest (`POST .../flush`, and the flush every
/// delete-by-query, replace, export and branch does first) must not write
/// documents the indexer already committed into a second segment. Before
/// the buffer was trimmed by the committed checkpoint it flushed the whole
/// buffer, so every such document had two live copies and was returned
/// twice. Here through a delete-by-query that matches nothing.
#[cfg(feature = "s3")]
#[test]
fn split_mode_flush_on_ingest_does_not_duplicate_indexed_documents() {
    // A delete of an id that matches nothing: it still flushes first.
    let f = SplitFixture::new("split-delete-dup");
    assert_eq!(status(&write(&f.ingest, &["a", "b"])), 200);
    assert_eq!(f.tick().indexed_records, 1);
    f.ingest.run_manifest_refresh_tick();
    let response = delete_id(&f.ingest, "zzz");
    assert_eq!(status(&response), 200, "{response}");
    assert_eq!(
        f.committed_ids(),
        vec!["a".to_string(), "b".to_string()],
        "{}",
        f.describe()
    );
}

/// The same through an explicit `POST .../flush`.
#[cfg(feature = "s3")]
#[test]
fn split_mode_explicit_flush_on_ingest_does_not_duplicate_indexed_documents() {
    let f = SplitFixture::new("split-flush-dup");
    assert_eq!(status(&write(&f.ingest, &["a", "b"])), 200);
    assert_eq!(f.tick().indexed_records, 1);
    f.ingest.run_manifest_refresh_tick();
    assert_eq!(f.committed_ids(), vec!["a".to_string(), "b".to_string()]);

    let response = call(
        &f.ingest,
        "POST /v1/namespaces/docs/flush",
        serde_json::Value::Null,
    );
    assert_eq!(status(&response), 200, "{response}");
    assert_eq!(
        f.committed_ids(),
        vec!["a".to_string(), "b".to_string()],
        "{}",
        f.describe()
    );
}

/// Split mode: the ingest's unindexed backlog (the #255 backpressure input)
/// tracks what the indexer has not committed yet, not every write the
/// ingest ever accepted. With a cap of 3 documents, writes of 2 documents
/// a round, each committed by the indexer before the next, never reach it;
/// every document ends up committed exactly once.
#[cfg(feature = "s3")]
#[test]
fn split_mode_unindexed_backlog_stays_bounded_while_the_indexer_keeps_up() {
    let mut f = SplitFixture::new("split-backlog");
    Arc::get_mut(&mut f.ingest).unwrap().unindexed_cap = unindexed::UnindexedCap {
        max_bytes: 0,
        max_docs: Some(3),
    };
    let mut expected = Vec::new();
    for round in 0..5 {
        let ids = [format!("r{round}a"), format!("r{round}b")];
        let response = write(&f.ingest, &[ids[0].as_str(), ids[1].as_str()]);
        assert_eq!(status(&response), 200, "round {round}: {response}");
        expected.extend(ids);
        let report = f.tick();
        assert_eq!((report.indexed_records, report.errors), (1, 0));
        f.ingest.run_manifest_refresh_tick();
        assert_eq!(
            f.ingest.indexer.unindexed_usage(&ns()),
            (0, 0),
            "round {round}: {}",
            f.describe()
        );
    }
    expected.sort();
    assert_eq!(f.committed_ids(), expected, "{}", f.describe());
}

/// One indexer tick over what the ingest has written: the ingest's WAL
/// frontier is published first, so the indexer sees every acknowledged
/// write.
#[cfg(feature = "s3")]
fn split_tick(ingest: &AppState, indexer: &AppState) -> wal_indexer::WalIndexTickReport {
    ingest.indexer.sync_wal_frontier().unwrap();
    wal_indexer::run_wal_indexer_tick(indexer)
}

/// Split mode (`KOSHA_WAL_MODE=s3` + `KOSHA_WAL_INDEXING=indexer`) with S3
/// storage: the ingest pod never builds a segment, so every segment its
/// manifest names was committed (and uploaded) by an indexer pod. When the
/// ingest's manifest refresher installs the indexer's manifest
/// (`follow_stored_version`), the next write's publication must not treat
/// those segments as this pod's unsynced local output and try to upload
/// them from a local directory that never held them (local stack 12-04:
/// `500 publication failed: segment … is missing required file
/// doc_store.bin locally` on 15 of 769 writes).
#[cfg(feature = "s3")]
#[test]
fn split_mode_ingest_write_after_refreshing_an_indexer_manifest_publishes() {
    use crate::doc_store_fallback_tests::{temp_dir, FakeS3};

    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend.clone()), "ingest-0")
            .unwrap(),
    );
    let s3 = FakeS3::start(temp_dir("split-bucket"));
    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        Duration::from_secs(30),
    );
    let ingest = s3.attach(ingest);
    let (indexer, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        Duration::from_secs(30),
    );
    let indexer = s3.attach(indexer);

    // Ingest appends to the S3 WAL; the indexer builds, uploads and commits
    // the segment.
    assert_eq!(status(&write(&ingest, &["a", "b"])), 200);
    let report = split_tick(&ingest, &indexer);
    assert_eq!((report.indexed_records, report.errors), (1, 0));
    let manifest = committed(&shared);
    assert_eq!(manifest.segments.len(), 1);
    let segment = &manifest.segments[0].segment_id;
    assert!(
        s3.puts
            .lock()
            .unwrap()
            .iter()
            .any(|k| k.contains(&segment.0) && k.ends_with("_COMMIT")),
        "the indexer made its segment durable"
    );

    // The ingest's refresher installs the indexer's manifest (the path the
    // local stack took at 07:49:46.576, "manifest refreshed: … version=3").
    ingest.run_manifest_refresh_tick();
    assert_eq!(
        ingest.indexer.manifest_version(&ns()),
        Some(manifest.version)
    );

    // The next write is acknowledged: its records are in the WAL, and the
    // indexer's segment is already durable, so the ingest has nothing of
    // it to upload (today it downloads the whole segment and PUTs every
    // object of it again, which is what turns this into a 200).
    let puts_before = s3.puts.lock().unwrap().len();
    let response = write(&ingest, &["c"]);
    assert_eq!(status(&response), 200, "{response}");
    let reput: Vec<String> = s3.puts.lock().unwrap()[puts_before..]
        .iter()
        .filter(|k| k.contains(&segment.0))
        .cloned()
        .collect();
    assert!(
        reput.is_empty(),
        "ingest re-uploaded the indexer's committed segment: {reput:?}"
    );
}

/// The exact interleaving of the 12-04 local-stack failure, without timing:
/// a split-mode ingest write has appended its records to the S3 WAL (the
/// part of `index_into_with` before publication), the manifest refresher
/// then installs the indexer's newer manifest, and only then does the write
/// publish. The publication must succeed without trying to upload the
/// indexer's segment from this pod's disk, and must not PUT any of that
/// segment's objects again.
#[cfg(feature = "s3")]
#[test]
fn split_mode_publication_racing_the_refresher_does_not_upload_indexer_segments() {
    use crate::doc_store_fallback_tests::{temp_dir, FakeS3};

    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend.clone()), "ingest-0")
            .unwrap(),
    );
    let s3 = FakeS3::start(temp_dir("split-race-bucket"));
    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        Duration::from_secs(30),
    );
    let ingest = s3.attach(ingest);
    let (indexer, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        Duration::from_secs(30),
    );
    let indexer = s3.attach(indexer);

    assert_eq!(status(&write(&ingest, &["a", "b"])), 200);
    let report = split_tick(&ingest, &indexer);
    assert_eq!((report.indexed_records, report.errors), (1, 0));
    let segment = committed(&shared).segments[0].segment_id.clone();
    let puts_before = s3.puts.lock().unwrap().len();

    // A write in flight: its WAL append is done, its publication not yet.
    let doc = kosha_core::Document {
        id: kosha_core::DocumentId("c".into()),
        fields: vec![kosha_core::Field::text("title", "doc c")],
    };
    ingest
        .indexer
        .index_documents_deferred(ns(), vec![doc])
        .unwrap();
    // The refresher lands first.
    ingest.run_manifest_refresh_tick();
    // Then the write's publication (`publish_namespace_if_idle`, as
    // `index_into_with` calls it for a write that flushed nothing).
    let published = ingest.publish_namespace_if_idle(&ns());
    assert!(published.is_ok(), "publication failed: {published:?}");
    let reput: Vec<String> = s3.puts.lock().unwrap()[puts_before..]
        .iter()
        .filter(|k| k.contains(&segment.0))
        .cloned()
        .collect();
    assert!(
        reput.is_empty(),
        "ingest re-uploaded the indexer's committed segment: {reput:?}"
    );
}

/// [`write`] with the id also in a keyword field `id`, so a filter can
/// delete by it.
#[cfg(feature = "s3")]
fn write_keyed(state: &AppState, ids: &[&str]) -> String {
    let documents: Vec<serde_json::Value> = ids
        .iter()
        .map(|id| {
            serde_json::json!({"id": id, "fields": [
                {"name": "id", "field_type": "Keyword", "value": id},
                {"name": "title", "field_type": "Text", "value": format!("doc {id}")}
            ]})
        })
        .collect();
    call(
        state,
        "POST /v1/namespaces/docs/documents",
        serde_json::json!({ "documents": documents }),
    )
}

/// The split-mode pair (ingest + indexer) over one `FakeS3`, both with the
/// in-memory object WAL.
#[cfg(feature = "s3")]
fn split_pair(
    tag: &str,
) -> (
    Arc<Mutex<kosha_control::Controller>>,
    crate::doc_store_fallback_tests::FakeS3,
    AppState,
    AppState,
) {
    use crate::doc_store_fallback_tests::{temp_dir, FakeS3};

    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend), "ingest-0").unwrap(),
    );
    let s3 = FakeS3::start(temp_dir(tag));
    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        Duration::from_secs(30),
    );
    let ingest = s3.attach(ingest);
    let (indexer, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(wal),
        Duration::from_secs(30),
    );
    let indexer = s3.attach(indexer);
    (shared, s3, ingest, indexer)
}

/// Live documents of a committed manifest (deletion vectors resolved).
#[cfg(feature = "s3")]
fn live_docs(manifest: &kosha_core::Manifest) -> u32 {
    manifest
        .segments
        .iter()
        .map(|entry| {
            entry.doc_count
                - manifest
                    .tombstones
                    .get(&entry.segment_id)
                    .map_or(0, |ids| ids.len() as u32)
        })
        .sum()
}

/// Live document ids of a committed manifest (deletion vectors resolved),
/// sorted; its segments are made local on `state` first.
#[cfg(feature = "s3")]
fn live_ids(state: &AppState, manifest: &kosha_core::Manifest) -> Vec<String> {
    let dirs: Vec<PathBuf> = manifest
        .segments
        .iter()
        .map(|e| manifest.segment_dir(&state.data_dir, &ns(), &e.segment_id))
        .collect();
    assert!(state.ensure_segments_local(&dirs, false).missing.is_empty());
    let mut ids: Vec<String> = manifest
        .segments
        .iter()
        .zip(&dirs)
        .flat_map(|(entry, dir)| {
            let dead = manifest.tombstones.get(&entry.segment_id);
            kosha_segment::SegmentReader::open(dir.clone())
                .unwrap()
                .iter_doc_records()
                .map(|r| r.unwrap())
                .filter(|r| !dead.is_some_and(|d| d.contains(&r.doc_seq)))
                .map(|r| r.doc_id.0)
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort();
    ids
}

/// A split-mode ingest's delete is applied locally and then published
/// (`delete_in`). When the manifest refresher installs a newer indexer
/// version in between, the ingest must keep its unpublished delete, and
/// the publication that follows must commit it: the ingest answered the
/// delete with its count. Installing the committed manifest the way a
/// query pod does replaced the ingest's tombstones with the indexer's and
/// moved its published version past the delete, so the publication
/// committed nothing and the ingest served the deleted document again.
#[cfg(feature = "s3")]
#[test]
fn split_mode_refresher_install_keeps_the_ingests_unpublished_delete() {
    let (shared, _s3, ingest, indexer) = split_pair("split-delete-bucket");

    assert_eq!(status(&write_keyed(&ingest, &["a", "b"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    ingest.run_manifest_refresh_tick();
    // The indexer commits another version the ingest has not seen yet.
    assert_eq!(status(&write_keyed(&ingest, &["c"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    let newer = committed(&shared).version;

    // `delete_in` up to its publication.
    let manifest = ingest.indexer.manifest_cloned(&ns()).unwrap();
    let paths: Vec<PathBuf> = manifest
        .segments
        .iter()
        .map(|e| manifest.segment_dir(&ingest.data_dir, &ns(), &e.segment_id))
        .collect();
    assert!(ingest
        .ensure_segments_local(&paths, false)
        .missing
        .is_empty());
    let a: kosha_core::FilterClause =
        serde_json::from_value(serde_json::json!({"term": {"id": "a"}})).unwrap();
    let deleted = ingest
        .indexer
        .delete_by_query(&ns(), &manifest, &a)
        .unwrap();
    assert!(deleted >= 1);
    let tombstoned = |state: &AppState| -> usize {
        state
            .indexer
            .get_tombstones(&ns())
            .map_or(0, |t| t.values().map(|ids| ids.len()).sum())
    };
    let before = tombstoned(&ingest);
    assert!(before >= deleted);

    // The refresher lands before the publication.
    ingest.run_manifest_refresh_tick();
    assert_eq!(ingest.indexer.published_version(&ns()), Some(newer));
    assert!(
        tombstoned(&ingest) >= before,
        "the refresher dropped the ingest's unpublished delete"
    );

    ingest.publish_namespace(&ns()).unwrap();
    let published = ingest.hydrated_remote_manifest(&ns()).unwrap().unwrap();
    assert!(published.version > newer, "the delete was never published");
    let total: u32 = published.segments.iter().map(|e| e.doc_count).sum();
    assert!(
        total - live_docs(&published) >= before as u32,
        "the committed manifest lost the ingest's delete"
    );
    // `b` and `c`, once each. The delete's flush wrote the ingest's
    // buffered `c` into a segment of its own; the indexer had committed
    // `c` too, so the rebase onto its version tombstones that copy.
    assert_eq!(
        live_ids(&ingest, &published),
        ["b", "c"],
        "the delete was lost or `c` is live twice"
    );
}

/// The indexer's upserts tombstone older copies, so its commits carry
/// deletion-vector generations. A split-mode ingest that adopts such a
/// version (refresher) must record them as already in S3, as it does the
/// segments: its next publication must not PUT them again. It also keeps
/// only the generations the adopted version lists, so the set does not
/// grow with every delete for the life of the process.
#[cfg(feature = "s3")]
#[test]
fn split_mode_ingest_does_not_reupload_adopted_deletion_vectors() {
    let (shared, s3, ingest, indexer) = split_pair("split-dv-bucket");

    assert_eq!(status(&write_keyed(&ingest, &["a", "b"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    assert_eq!(status(&write_keyed(&ingest, &["a"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    let first = committed(&shared);
    assert!(
        !first.deletion_vectors.is_empty(),
        "the indexer's upsert tombstoned the older copy"
    );
    ingest.run_manifest_refresh_tick();
    // A second upsert of the same id: a new generation for that segment.
    assert_eq!(status(&write_keyed(&ingest, &["b"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    let second = committed(&shared);
    ingest.run_manifest_refresh_tick();
    assert_eq!(
        ingest.indexer.published_version(&ns()),
        Some(second.version)
    );

    let paths = |m: &kosha_core::Manifest| -> std::collections::HashSet<String> {
        m.deletion_vectors
            .iter()
            .map(|(segment, vector)| vector.path(&ns(), segment).unwrap())
            .chain(m.deletion_snapshot.iter().map(|s| s.path(&ns()).unwrap()))
            .collect()
    };
    let synced = ingest.synced_deletion_vectors.lock().unwrap().clone();
    assert_eq!(
        synced,
        paths(&second),
        "the ingest records exactly the adopted version's generations and snapshot"
    );

    let puts_before = s3.puts.lock().unwrap().len();
    assert_eq!(status(&write_keyed(&ingest, &["c"])), 200);
    let reput: Vec<String> = s3.puts.lock().unwrap()[puts_before..]
        .iter()
        .filter(|k| {
            k.contains("deletes-") || second.segments.iter().any(|e| k.contains(&e.segment_id.0))
        })
        .cloned()
        .collect();
    assert!(
        reput.is_empty(),
        "ingest re-uploaded the indexer's committed objects: {reput:?}"
    );
}

/// `POST /v1/namespaces/{ns}/shards` on a writer that has not loaded a
/// shard another writer already wrote: it loads the shard's committed
/// manifest as a writer. Before, it installed the stored manifest raw: its
/// deletes unresolved (a committed manifest carries them as deletion
/// vectors, which only hydration reads), so this writer served the other
/// writer's deleted documents, and its segments not recorded as in S3, so
/// this writer's next publication of the shard uploaded them again.
#[cfg(feature = "s3")]
#[test]
fn putting_shards_on_a_second_writer_keeps_the_shards_deletes_and_uploads() {
    use crate::doc_store_fallback_tests::{temp_dir, FakeS3};

    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let s3 = FakeS3::start(temp_dir("put-shards-bucket"));
    let (a, _) = state(&shared, role::Role::Standalone, false);
    let a = s3.attach(a);
    // Created before the shards exist, so its boot restores none of them.
    let (b, _) = state(&shared, role::Role::Standalone, false);
    let b = s3.attach(b);
    let shards = serde_json::json!({"shards": 2});

    assert_eq!(
        status(&call(&a, "POST /v1/namespaces/docs/shards", shards.clone())),
        200
    );
    let ids: Vec<String> = (0..16).map(|i| format!("d{i}")).collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    assert_eq!(status(&write_keyed(&a, &ids)), 200);
    assert_eq!(status(&flush(&a)), 200);
    for id in ["d0", "d1", "d2", "d3"] {
        let deleted = call(
            &a,
            "POST /v1/namespaces/docs/delete",
            serde_json::json!({"filter": {"term": {"id": id}}}),
        );
        assert_eq!(status(&deleted), 200, "{deleted}");
    }
    let shard_ids = kosha_core::sharding::shard_namespaces(&ns(), 2);
    let live = |state: &AppState| -> u32 {
        shard_ids
            .iter()
            .map(|shard| {
                state
                    .hydrated_remote_manifest(shard)
                    .unwrap()
                    .map_or(0, |m| live_docs(&m))
            })
            .sum()
    };
    assert_eq!(live(&a), 12);
    let a_segments: Vec<String> = shard_ids
        .iter()
        .filter_map(|shard| shared.lock().unwrap().manifest(shard).cloned())
        .flat_map(|m| m.segments.into_iter().map(|e| e.segment_id.0))
        .collect();
    assert!(!a_segments.is_empty());

    let put = call(&b, "POST /v1/namespaces/docs/shards", shards);
    assert_eq!(status(&put), 200, "{put}");
    // The second writer sees the first one's deletes (it serves searches
    // from this manifest).
    let tombstoned: usize = shard_ids
        .iter()
        .filter_map(|shard| b.indexer.get_tombstones(shard))
        .map(|t| t.values().map(|ids| ids.len()).sum::<usize>())
        .sum();
    assert_eq!(tombstoned, 4, "the shards' deletes were not loaded");
    let puts_before = s3.puts.lock().unwrap().len();
    let more: Vec<String> = (16..32).map(|i| format!("d{i}")).collect();
    let more: Vec<&str> = more.iter().map(String::as_str).collect();
    let written = write_keyed(&b, &more);
    assert_eq!(status(&written), 200, "{written}");
    let flushed = flush(&b);
    assert_eq!(status(&flushed), 200, "{flushed}");
    assert_eq!(
        live(&b),
        28,
        "the second writer's publication dropped deletes"
    );
    let reput: Vec<String> = s3.puts.lock().unwrap()[puts_before..]
        .iter()
        .filter(|k| a_segments.iter().any(|s| k.contains(s.as_str())))
        .cloned()
        .collect();
    assert!(
        reput.is_empty(),
        "the second writer re-uploaded the first writer's segments: {reput:?}"
    );
}

// ── Review of #845: what the per-write same-version CAS used to do ────────

fn committed_docs_or_none(shared: &Arc<Mutex<kosha_control::Controller>>) -> Option<u32> {
    shared
        .lock()
        .unwrap()
        .manifest(&ns())
        .map(|m| m.segments.iter().map(|e| e.doc_count).sum())
}

/// The lease lapses while a write is in flight and another writer takes it
/// over. Main refused that write at its same-version CAS (fenced, 503);
/// acknowledging it instead would let the next renewal fence the namespace
/// and drop the write. The end-of-write ownership check refuses it.
#[test]
fn a_lease_lost_during_a_write_refuses_the_write() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let ttl = Duration::from_millis(300);
    let (a, store) = state_with_ttl(&shared, role::Role::Ingest, true, ttl);
    assert_eq!(status(&write(&a, &["a1"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    // A registration miss, so the write reaches the store mid-flight.
    a.registered.forget(|_| true);
    let other = shared.clone();
    *store.on_ensure.lock().unwrap() = Some(Box::new(move || {
        std::thread::sleep(ttl + Duration::from_millis(200));
        let taken = other.lock().unwrap().acquire_writer_lease(
            &ns(),
            "someone-else",
            Duration::from_secs(60),
        );
        assert!(taken.is_some());
    }));
    let refused = write(&a, &["a2"]);
    assert_eq!(status(&refused), 503, "{refused}");
    assert!(a.writer_leases.is_fenced(&ns()));
    assert_eq!(committed_docs(&shared), 1);
}

/// "Delete wins" (review of #845): another process deletes the namespace
/// while this writer still holds acknowledged writes it has not published
/// (here a2, acknowledged before the delete; one acknowledged after it,
/// before this writer learns of the delete, is the same case). Its next
/// publication finds the namespace gone: the writes are discarded with the
/// deleted incarnation, and the namespace stays deleted.
#[test]
fn writes_acknowledged_before_this_writer_learns_of_a_delete_are_discarded() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, true);
    let (b, _) = state(&shared, role::Role::Ingest, true);
    assert_eq!(status(&write(&a, &["a1"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(status(&write(&a, &["a2"])), 200);
    assert!(b.delete_namespace_recorded(&ns(), None).is_ok());
    assert_eq!(status(&write(&a, &["a3"])), 200);
    let flushed = flush(&a);
    assert_eq!(status(&flushed), 409, "{flushed}");
    assert_eq!(committed_docs_or_none(&shared), None);
    assert_eq!(a.indexer.pending_doc_count(&ns()), 0);
    // The next write starts a new incarnation holding only itself.
    assert_eq!(status(&write(&a, &["a4"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(committed_docs_or_none(&shared), Some(1));
}

/// A delete on another pod revokes the namespace's writer lease, so the
/// writer learns of it at its next renewal (every TTL/3) instead of at its
/// next publication. What it acknowledged before then raced the delete and
/// goes with it; a write it accepts after that renewal starts a new
/// incarnation and is kept.
#[test]
fn a_delete_on_another_pod_reaches_the_writer_at_its_next_renewal() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, true);
    let (b, _) = state(&shared, role::Role::Ingest, true);
    assert_eq!(status(&write(&a, &["a1"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(status(&write(&a, &["a2"])), 200);
    assert!(b.delete_namespace_recorded(&ns(), None).is_ok());
    a.renew_writer_leases();
    assert_eq!(
        a.indexer.pending_doc_count(&ns()),
        0,
        "the renewal did not tell the writer of the delete"
    );
    // Its WAL records went with it: a restart does not replay a2.
    let dir = a.data_dir.clone();
    drop(a);
    let a = AppState::with_options(
        dir,
        StateOptions {
            control_store: Some(Box::new(LeasedStore::new(shared.clone()))),
            role: Some(role::Role::Ingest),
            writer_lease_ttl: Some(Duration::from_secs(60)),
            writer_lease: Some(true),
            ..Default::default()
        },
    );
    assert_eq!(
        a.indexer.pending_doc_count(&ns()),
        0,
        "a restart replayed a write of the deleted incarnation"
    );
    assert_eq!(status(&write(&a, &["a3"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(committed_docs_or_none(&shared), Some(1), "only a3");
}

/// The deleting pod itself keeps writing to the name: its own lease was
/// revoked with the rest, so it takes a new one instead of presenting the
/// revoked token and fencing its new incarnation.
#[test]
fn the_deleting_writer_starts_a_new_incarnation_under_a_new_lease() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, true);
    assert_eq!(status(&write(&a, &["a1"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    let before = shared.lock().unwrap().writer_lease_token(&ns()).unwrap();
    assert!(a.delete_namespace_recorded(&ns(), None).is_ok());
    assert_eq!(status(&write(&a, &["a2"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(committed_docs_or_none(&shared), Some(1), "only a2");
    assert!(shared.lock().unwrap().writer_lease_token(&ns()).unwrap() > before);
    assert!(!a.writer_leases.is_fenced(&ns()));
}

/// The reviewer's round-2 probe: a write acknowledged before a delete on
/// another pod (here part of a tenant deletion) must not come back through
/// a background publication (flush worker, idle timer) with no write
/// after it.
#[test]
fn r2_write_acked_before_delete_is_not_resurrected() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, true);
    let (b, _) = state(&shared, role::Role::Ingest, true);
    assert_eq!(status(&write(&a, &["a1"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(status(&write(&a, &["a2"])), 200);
    assert!(b
        .delete_namespace_recorded(&ns(), Some("tenant-del-1"))
        .is_ok());
    a.indexer.flush_namespace(&ns()).unwrap();
    assert!(a.try_publish_namespace(&ns()).is_err());
    assert_eq!(
        committed_docs_or_none(&shared),
        None,
        "a write acknowledged before the delete was published after it"
    );
    assert!(!a.publication_behind(&ns()), "nothing left to retry");
}

/// Once this writer learns of the delete (the deletion record's purge),
/// a new write starts a new incarnation: the deleted one's published
/// documents and its unpublished writes stay gone.
#[test]
fn a_write_after_the_purge_starts_a_new_incarnation() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, true);
    let (b, _) = state(&shared, role::Role::Ingest, true);
    assert_eq!(status(&write(&a, &["a1"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(status(&write(&a, &["a2"])), 200);
    assert!(b.delete_namespace_recorded(&ns(), None).is_ok());
    a.purge_deleted_from_memory("acme");
    assert_eq!(status(&write(&a, &["a3"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(committed_docs_or_none(&shared), Some(1), "only a3");
}

/// Copy the segment directories of `ns()` under `from` that `to` lacks.
fn copy_missing_segments(from: &std::path::Path, to: &std::path::Path) {
    fn copy(from: &std::path::Path, to: &std::path::Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap().flatten() {
            if entry.path().is_dir() {
                copy(&entry.path(), &to.join(entry.file_name()));
            } else {
                std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
            }
        }
    }
    for segment in std::fs::read_dir(from.join(&ns().0)).unwrap().flatten() {
        let target = to.join(&ns().0).join(segment.file_name());
        if segment.path().is_dir() && !target.exists() {
            copy(&segment.path(), &target);
        }
    }
}

/// A compaction the ingest writer no longer adopts on its next write (no
/// same-version CAS) is adopted by its next real publication, however many
/// writes come first: overwrites of documents the compaction merged, made
/// against the pre-compaction manifest, still supersede them (the rebase
/// re-applies those deletes by id to the compaction output).
#[test]
fn a_compaction_is_adopted_at_the_next_publication_after_many_writes() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    for batch in [["a", "b"], ["c", "d"], ["e", "f"], ["g", "h"]] {
        assert_eq!(status(&write(&ingest, &batch)), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    let (indexer, _) = state(&shared, role::Role::Indexer, true);
    let storage = IngestDirStorage {
        remote: ingest.data_dir.clone(),
        local: indexer.data_dir.clone(),
        requested: Mutex::default(),
        on_hydrate: Mutex::new(None),
    };
    let opts = compact_options(&indexer, kosha_write::CompactMode::Full, None, None);
    assert!(
        compaction_pass_with(&indexer, &storage, &ns(), opts, |_| {})
            .unwrap()
            .merged
    );
    // Stand-in for S3: the compaction output the ingest writer hydrates.
    copy_missing_segments(&indexer.data_dir, &ingest.data_dir);
    let compacted = committed(&shared).version;
    let before = ingest.indexer.published_version(&ns()).unwrap();
    assert!(compacted > before);

    // New documents, buffered: no publication, so no adoption yet.
    for id in ["i", "j", "k", "l", "m"] {
        assert_eq!(status(&write(&ingest, &[id])), 200);
    }
    assert_eq!(ingest.indexer.published_version(&ns()), Some(before));
    // Overwrites of merged documents: the writer still sees the
    // pre-compaction segments, publishes, and rebases onto the compaction.
    assert_eq!(status(&write(&ingest, &["a", "c"])), 200);
    assert_eq!(status(&flush(&ingest)), 200);
    assert!(ingest.indexer.published_version(&ns()).unwrap() > compacted);

    let search = |text: &str| -> serde_json::Value {
        let result = call(
            &ingest,
            "POST /v1/namespaces/docs/search",
            serde_json::json!({"query_text": text}),
        );
        assert_eq!(status(&result), 200, "{result}");
        serde_json::from_str(&result[result.find("\r\n\r\n").unwrap() + 4..]).unwrap()
    };
    // Every document once: the merged originals of a and c are superseded.
    assert_eq!(search("doc")["total_hits"], 13);
    for id in ["a", "c"] {
        let hits = search(id);
        assert_eq!(hits["total_hits"], 1, "{id}: {hits}");
        assert_eq!(hits["results"][0]["doc_id"], id);
    }
}

/// A flush with nothing unpublished does not re-create a namespace another
/// process deleted (main refused this flush the same way).
#[test]
fn a_flush_with_nothing_to_publish_leaves_a_deleted_namespace_deleted() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, true);
    let (b, _) = state(&shared, role::Role::Ingest, true);
    assert_eq!(status(&write(&a, &["a1"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert!(b.delete_namespace_recorded(&ns(), None).is_ok());
    assert_eq!(status(&flush(&a)), 409);
    assert_eq!(committed_docs_or_none(&shared), None);
}

/// The reviewer's round-2 probe: the lease lapses mid-write; another
/// writer takes it, overwrites a1, commits and releases it. Re-taking it at
/// the end of the write would come back under a new token, and the write
/// (applied without seeing the other writer's commit) would be published
/// over it. Main refused it at its same-version CAS; so does this.
#[test]
fn r2_retake_under_new_token_after_takeover_and_release() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let ttl = Duration::from_millis(300);
    let (a, store) = state_with_ttl(&shared, role::Role::Ingest, true, ttl);
    let (b, _) = state(&shared, role::Role::Ingest, true);
    let b = Arc::new(b);
    assert_eq!(status(&write(&a, &["a1"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    // A registration miss, so the write reaches the store mid-flight.
    a.registered.forget(|_| true);
    let b2 = b.clone();
    *store.on_ensure.lock().unwrap() = Some(Box::new(move || {
        std::thread::sleep(ttl + Duration::from_millis(200));
        assert_eq!(status(&write(&b2, &["a1"])), 200);
        assert_eq!(status(&flush(&b2)), 200);
        b2.writer_leases.release(&ns(), &b2.controller);
    }));
    let acked = write(&a, &["a1"]);
    assert_eq!(
        status(&acked),
        503,
        "write acked under a re-taken token: {acked}"
    );
    assert!(a.writer_leases.is_fenced(&ns()));
    // A takes the lease again afterwards (B released it), with nothing of
    // the refused write left to publish.
    let committed_before = committed(&shared).version;
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(
        committed(&shared).version,
        committed_before,
        "A published nothing"
    );
}

/// A brand-new namespace's first indexer commit fails, then the namespace
/// is deleted. The indexer's next pass must not publish its unpublished
/// state: the CAS on expected version 0 would bootstrap the missing row and
/// bring the deleted documents back.
#[test]
fn a_namespace_deleted_after_a_failed_first_commit_stays_deleted() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend), "ingest-0").unwrap(),
    );
    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        Duration::from_secs(30),
    );
    let (indexer, store) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        Duration::from_secs(30),
    );
    assert_eq!(status(&write(&ingest, &["a", "b"])), 200);
    ingest.indexer.sync_wal_frontier().unwrap();
    store
        .fail_next_cas
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let failed = wal_indexer::run_wal_indexer_tick(&indexer);
    assert_eq!(failed.errors, 1, "{failed:?}");

    let deleted = call(
        &ingest,
        "DELETE /v1/namespaces/docs",
        serde_json::Value::Null,
    );
    assert_eq!(status(&deleted), 200, "{deleted}");
    assert_eq!(committed_docs_or_none(&shared), None);

    for _ in 0..2 {
        let report = wal_indexer::run_wal_indexer_tick(&indexer);
        assert_eq!(report.errors, 0, "{report:?}");
    }
    assert_eq!(
        committed_docs_or_none(&shared),
        None,
        "the deleted namespace came back"
    );
    assert_eq!(indexer.indexer.manifest_version(&ns()), None);
}

/// Indexer A's commit fails transiently; B takes the namespace over and
/// indexes the same records from the committed checkpoint; then, if
/// `new_write`, another write lands; then A ticks. A's unpublished copy of
/// the records B indexed must be dropped, not rebased onto B's commit (each
/// document would be committed twice). Without a new write that rebase ran
/// only with the publish-on-retry branch; with one it ran on main too.
/// One FakeS3 is shared by every pod, so a fresh query pod reads what was
/// committed.
#[cfg(feature = "s3")]
fn takeover_after_a_failed_commit(tag: &str, new_write: bool) {
    use crate::doc_store_fallback_tests::{temp_dir, FakeS3};
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend), "ingest-0").unwrap(),
    );
    let s3 = FakeS3::start(temp_dir(tag));
    let pod = |role, writer: bool, reader: bool| {
        let (state, store) = wal_state(
            &shared,
            role,
            writer.then(|| Arc::clone(&wal)),
            reader.then(|| Arc::clone(&wal)),
            Duration::from_secs(30),
        );
        (s3.attach(state), store)
    };
    let (ingest, _) = pod(role::Role::Ingest, true, false);
    let (a, store_a) = pod(role::Role::Indexer, false, true);
    let (b, _) = pod(role::Role::Indexer, false, true);
    assert_eq!(status(&write(&ingest, &["a", "b"])), 200);
    ingest.indexer.sync_wal_frontier().unwrap();
    store_a
        .fail_next_cas
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let report = wal_indexer::run_wal_indexer_tick(&a);
    assert_eq!(report.errors, 1, "{report:?}");
    let report = wal_indexer::run_wal_indexer_tick(&b);
    assert_eq!(report.errors, 0, "{report:?}");
    assert_eq!(committed_docs(&shared), 2);
    drop(b);

    // Documents written, and the live ones (`a` written twice).
    let (written, live) = if new_write {
        assert_eq!(status(&write(&ingest, &["a", "c"])), 200);
        ingest.indexer.sync_wal_frontier().unwrap();
        (4, 3)
    } else {
        (2, 2)
    };
    for _ in 0..2 {
        let report = wal_indexer::run_wal_indexer_tick(&a);
        assert_eq!(report.errors, 0, "{report:?}");
    }
    let manifest = committed(&shared);
    assert_eq!(committed_docs(&shared), written, "every write indexed once");
    // The re-written `a` is deleted through a deletion vector.
    let deleted: u64 = manifest.deletion_vectors.values().map(|v| v.count).sum();
    assert_eq!(
        u64::from(live_docs(&manifest)) - deleted,
        live,
        "live documents"
    );
    assert_eq!(
        manifest.wal_checkpoint,
        a.indexer
            .manifest_cloned(&ns())
            .map_or(0, |m| m.wal_checkpoint),
        "A follows the committed checkpoint"
    );
    assert_eq!(
        a.indexer.published_version(&ns()),
        a.indexer.manifest_version(&ns())
    );

    if new_write {
        // A fresh query pod's search answers 500 (`No such file or
        // directory`) here with or without the failed commit and takeover,
        // on main too: a FakeS3 harness gap. The manifest counts above
        // cover this case.
        return;
    }
    let (reader, _) = pod(role::Role::Query, false, false);
    reader.run_manifest_refresh_tick();
    let response = call(
        &reader,
        "POST /v1/namespaces/docs/search",
        serde_json::json!({"query_text": "doc", "top_k": 100}),
    );
    assert_eq!(status(&response), 200, "{response}");
    let body: serde_json::Value =
        serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap()).unwrap();
    let mut ids: Vec<&str> = body["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["doc_id"].as_str().unwrap_or_default())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, ["a", "b"], "search hits");
}

#[cfg(feature = "s3")]
#[test]
fn a_takeover_after_a_failed_commit_does_not_double_index_on_the_retry() {
    takeover_after_a_failed_commit("takeover-retry", false)
}

#[cfg(feature = "s3")]
#[test]
fn a_takeover_after_a_failed_commit_does_not_double_index_on_the_next_write() {
    takeover_after_a_failed_commit("takeover-write", true)
}

/// An `AppState` in its `Arc`, wired the way `main` wires it (the writer's
/// `DocIdFetcher` installed).
#[cfg(feature = "s3")]
fn wired(state: AppState) -> Arc<AppState> {
    let mut state = Some(state);
    Arc::new_cyclic(|weak| {
        let mut state = state.take().unwrap();
        state.wire_self_ref(weak);
        state
    })
}

/// What a WAL-indexer takeover committed, for comparing two ways of
/// taking a namespace over.
#[cfg(feature = "s3")]
#[derive(Debug, PartialEq)]
struct Takeover {
    /// Live ids (searched for "doc"), and those holding the second version.
    ids: Vec<String>,
    updated: Vec<String>,
    /// Committed segments' doc counts and deleted positions, in order.
    segments: Vec<(u32, usize)>,
}

/// Indexer A indexes six documents; then ingest replaces two of them and
/// adds one, and indexer B, which never saw the namespace,
/// indexes that. `fetch_id_files`: B has the `DocIdFetcher` main installs
/// (the change); otherwise none, so B makes A's segments local first (the
/// path before it). Returns what B committed and the files of A's segment
/// that B fetched.
#[cfg(feature = "s3")]
fn take_over_after_another_indexer(name: &str, fetch_id_files: bool) -> (Takeover, Vec<String>) {
    use crate::doc_store_fallback_tests::{temp_dir, FakeS3};
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(
            Arc::new(kosha_write::object_wal::MemoryObjectBackend::new()),
            "ingest-0",
        )
        .unwrap(),
    );
    let ttl = Duration::from_secs(30);
    let s3 = FakeS3::start(temp_dir(name));
    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        ttl,
    );
    let ingest = wired(s3.attach(ingest));
    let (a, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        ttl,
    );
    let a = wired(s3.attach(a));
    let (b, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        ttl,
    );
    let b = s3.attach(b);
    let b = if fetch_id_files {
        wired(b)
    } else {
        Arc::new(b)
    };
    assert_eq!(b.indexer.fetches_doc_ids(), fetch_id_files);
    let (reader, _) = wal_state(&shared, role::Role::Query, None, None, ttl);
    let reader = s3.attach(reader);

    let docs = |ids: &[&str], version: &str| -> serde_json::Value {
        let documents: Vec<serde_json::Value> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| {
                serde_json::json!({"id": id, "fields": [
                    {"name": "title", "field_type": "Text", "value": format!("doc {id} {version}")},
                    {"name": "emb", "field_type": "Vector",
                     "value": serde_json::to_string(
                         &[i as f32, 1.0, version.len() as f32, 0.5]).unwrap()}
                ]})
            })
            .collect();
        serde_json::json!({ "documents": documents })
    };
    let post = |body: serde_json::Value| {
        let response = call(&ingest, "POST /v1/namespaces/docs/documents", body);
        assert_eq!(status(&response), 200, "{response}");
    };
    post(docs(&["a", "b", "c", "d", "e", "f"], "first"));
    assert_eq!(split_tick(&ingest, &a).indexed_records, 1);
    assert_eq!(
        a.wal_index_leases.in_pass(),
        0,
        "a finished pass is forgotten"
    );
    let a_segment = committed(&shared).segments[0].segment_id.0.clone();
    ingest.run_manifest_refresh_tick();

    post(docs(&["a", "b", "g"], "second"));
    s3.gets.lock().unwrap().clear();
    let report = split_tick(&ingest, &b);
    assert_eq!(
        (
            report.indexed_namespaces,
            report.errors,
            report.skipped_leased
        ),
        (1, 0, 0)
    );
    let mut fetched: Vec<String> = s3
        .gets
        .lock()
        .unwrap()
        .iter()
        .filter(|key| key.contains(&a_segment))
        .filter_map(|key| key.rsplit('/').next().map(str::to_owned))
        .collect();
    fetched.sort();
    fetched.dedup();

    reader.run_manifest_refresh_tick();
    let search = |text: &str| -> Vec<String> {
        let response = call(
            &reader,
            "POST /v1/namespaces/docs/search",
            serde_json::json!({"query_text": text, "top_k": 100}),
        );
        assert_eq!(status(&response), 200, "{response}");
        let body: serde_json::Value =
            serde_json::from_str(response.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        let mut ids: Vec<String> = body["results"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["doc_id"].as_str().unwrap().to_string())
            .collect();
        ids.sort();
        ids
    };
    let manifest = committed(&shared);
    let segments = manifest
        .segments
        .iter()
        .map(|entry| {
            let dead = manifest
                .deletion_vectors
                .get(&entry.segment_id)
                .map_or(0, |dv| dv.count as usize)
                .max(
                    manifest
                        .tombstones
                        .get(&entry.segment_id)
                        .map_or(0, |set| set.len()),
                );
            (entry.doc_count, dead)
        })
        .collect();
    (
        Takeover {
            ids: search("doc"),
            updated: search("second"),
            segments,
        },
        fetched,
    )
}

/// P5 fix F: an indexer that takes a namespace over after another indexer
/// published it reads only the id files of the segments it did not build
/// (`footer.json`, `doc_store.offsets`, `_COMMIT`: the `DocIdFetcher`,
/// #832), not the segments (doc store, postings, vectors), and commits
/// exactly what the full download committed: the replaced documents'
/// first copies are deleted (no duplicate ids).
#[cfg(feature = "s3")]
#[test]
fn wal_indexer_takeover_reads_id_files_only_and_commits_the_same_as_hydrating() {
    let (hydrated, hydrated_fetched) = take_over_after_another_indexer("takeover-hydrate", false);
    let (by_ids, ids_fetched) = take_over_after_another_indexer("takeover-ids", true);
    let expected = Takeover {
        ids: ["a", "b", "c", "d", "e", "f", "g"]
            .map(String::from)
            .to_vec(),
        updated: ["a", "b", "g"].map(String::from).to_vec(),
        segments: vec![(6, 2), (3, 0)],
    };
    assert_eq!(hydrated, expected);
    assert_eq!(by_ids, expected);
    assert!(
        hydrated_fetched.iter().any(|f| f == "doc_store.bin")
            && hydrated_fetched
                .iter()
                .any(|f| kosha_core::is_vector_index_file(f)),
        "the path before downloaded the segment: {hydrated_fetched:?}"
    );
    let id_files: Vec<&str> = kosha_segment::DOC_ID_FILES
        .iter()
        .copied()
        .chain([segment_commit::COMMIT_FILE])
        .collect();
    assert!(
        !ids_fetched.is_empty() && ids_fetched.iter().all(|f| id_files.contains(&f.as_str())),
        "takeover fetched more than id files: {ids_fetched:?}"
    );
}

/// A WAL-indexer thread that unwinds (a pass panicked) releases the leases
/// its running passes held: before, the renewer kept such a lease alive for
/// the life of the process, so no other indexer could take the namespace.
#[test]
fn an_unwinding_wal_indexer_releases_its_leases() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Indexer, true);
    let (b, _) = state(&shared, role::Role::Indexer, true);
    let first = NamespaceId("acme/first".into());
    let second = NamespaceId("acme/second".into());
    for namespace in [&first, &second] {
        a.writer_leases.token(namespace, &a.controller).unwrap();
        a.wal_index_leases.hold_for_test(namespace);
    }
    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _guard = wal_indexer::ReleaseOnPanic(&a);
        panic!("a pass panicked");
    }));
    assert!(unwound.is_err());
    for namespace in [&first, &second] {
        assert!(
            b.writer_leases.token(namespace, &b.controller).is_ok(),
            "{} still held",
            namespace.0
        );
    }
    // Without a panic the guard releases nothing.
    let other = NamespaceId("acme/other".into());
    a.writer_leases.token(&other, &a.controller).unwrap();
    a.wal_index_leases.hold_for_test(&other);
    drop(wal_indexer::ReleaseOnPanic(&a));
    assert!(b.writer_leases.token(&other, &b.controller).is_err());
}

// ─── Graceful shutdown of background builds ──────────────────────────────────

/// Hold the next group-object GET made inside a WAL-indexer build (a
/// [`shutdown::Build`] held) for `hold`, after telling `started`: a build
/// reading its WAL tail when SIGTERM arrives. GETs outside a build (the
/// tick's discovery scan) pass and re-arm the hook.
fn hold_next_build_read(
    backend: kosha_write::object_wal::MemoryObjectBackend,
    indexer: Arc<AppState>,
    started: std::sync::mpsc::Sender<()>,
    hold: Duration,
) {
    let rearm = backend.clone();
    backend.before_next_group_get(move || {
        if indexer.shutdown.builds() == 0 {
            hold_next_build_read(rearm, indexer, started, hold);
            return;
        }
        started.send(()).unwrap();
        std::thread::sleep(hold);
    });
}

/// An ingest with three acknowledged writes in the object WAL, and an
/// indexer whose WAL-index tick runs on its own thread with its build held
/// for `hold` once it started (`started` fires).
#[allow(clippy::type_complexity)]
fn wal_build_in_progress(
    hold: Duration,
) -> (
    Arc<Mutex<kosha_control::Controller>>,
    Arc<dyn kosha_write::wal::WalStore>,
    Arc<AppState>,
    std::thread::JoinHandle<wal_indexer::WalIndexTickReport>,
) {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend.clone()), "ingest-0")
            .unwrap(),
    );
    let ttl = Duration::from_secs(30);
    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        ttl,
    );
    let (indexer, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        ttl,
    );
    let indexer = Arc::new(indexer);
    assert_eq!(status(&write(&ingest, &["a", "b", "c"])), 200);
    ingest.indexer.sync_wal_frontier().unwrap();

    let (started, building) = std::sync::mpsc::channel();
    hold_next_build_read(backend, Arc::clone(&indexer), started, hold);
    let tick = {
        let indexer = Arc::clone(&indexer);
        std::thread::spawn(move || wal_indexer::run_wal_indexer_tick(&indexer))
    };
    building
        .recv_timeout(Duration::from_secs(20))
        .expect("the WAL-index build never started");
    (shared, wal, indexer, tick)
}

/// SIGTERM on an indexer pod while a WAL-index build runs (deploy, HPA
/// scale-down, spot reclaim): shutdown waits for the build, which
/// publishes, then hands the writer lease back. Before, the process exited
/// right after the HTTP drain and the build was thrown away, for the next
/// indexer to redo once it took the lease.
#[test]
fn sigterm_lets_a_wal_index_build_in_progress_publish() {
    let (shared, _wal, indexer, tick) = wal_build_in_progress(Duration::from_millis(400));
    // SIGTERM: `main` begins shutdown when the signal arrives and runs the
    // rest once HTTP has drained.
    assert!(indexer.shutdown.begin());
    let report = finish_shutdown(&indexer, indexer.shutdown.deadline(Duration::from_secs(30)));

    assert_eq!(report.abandoned_builds, 0, "{report:?}");
    assert_eq!(
        committed_docs_or_none(&shared),
        Some(3),
        "the build running at SIGTERM was not published before exit"
    );
    assert!(indexer.writer_leases.held_namespaces().is_empty());
    let tick = tick.join().unwrap();
    assert_eq!((tick.indexed_records, tick.errors), (1, 0));
    // Nothing new starts once shutdown has begun.
    assert_eq!(
        wal_indexer::run_wal_indexer_tick(&indexer),
        wal_indexer::WalIndexTickReport::default()
    );
}

/// A build that cannot finish within the shutdown grace is abandoned at the
/// deadline, as before: shutdown does not overrun the pod's
/// `terminationGracePeriodSeconds`, the lease is released, and the
/// acknowledged writes are still in the WAL for the next indexer.
#[test]
fn sigterm_abandons_a_build_still_running_at_the_deadline_and_loses_nothing() {
    let (shared, wal, indexer, tick) = wal_build_in_progress(Duration::from_secs(3));
    indexer.shutdown.begin();
    let started = Instant::now();
    let report = finish_shutdown(&indexer, started + Duration::from_millis(300));
    let took = started.elapsed();

    assert_eq!(report.abandoned_builds, 1, "{report:?}");
    assert!(
        took < Duration::from_secs(2),
        "shutdown overran its grace: {took:?}"
    );
    assert!(indexer.writer_leases.held_namespaces().is_empty());
    assert_eq!(
        committed_docs_or_none(&shared).unwrap_or(0),
        0,
        "nothing published yet"
    );

    // The process exits here; its build dies with it. Another indexer
    // takes the released lease and publishes every acknowledged write.
    let (replacement, _) = wal_state(
        &shared,
        role::Role::Indexer,
        None,
        Some(wal),
        Duration::from_secs(30),
    );
    let report = wal_indexer::run_wal_indexer_tick(&replacement);
    assert_eq!(report.errors, 0, "{report:?}");
    assert_eq!(committed_docs_or_none(&shared), Some(3));
    drop(tick);
}

/// SIGTERM on a writer holding acknowledged, unflushed writes: shutdown
/// flushes and publishes them, so the next owner has nothing to replay.
/// Before, they were left to the WAL even with time to spare.
#[test]
fn sigterm_flushes_and_publishes_buffered_writes() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    assert_eq!(status(&write(&ingest, &["a", "b"])), 200);
    assert_eq!(committed_docs_or_none(&shared).unwrap_or(0), 0, "buffered");

    ingest.shutdown.begin();
    let report = finish_shutdown(&ingest, ingest.shutdown.deadline(Duration::from_secs(30)));
    assert_eq!(
        (report.flushed, report.unflushed, report.released),
        (1, 0, 1),
        "{report:?}"
    );
    assert_eq!(committed_docs_or_none(&shared), Some(2));
}

/// Local WAL: writes still buffered at the shutdown deadline are not
/// flushed, and a restart on the same disk replays every one of them.
#[test]
fn writes_left_buffered_at_the_deadline_replay_after_a_same_node_restart() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, store) = state(&shared, role::Role::Ingest, true);
    let dir = ingest.data_dir.clone();
    assert_eq!(status(&write(&ingest, &["a", "b"])), 200);

    ingest.shutdown.begin();
    let report = finish_shutdown(&ingest, Instant::now());
    assert_eq!((report.flushed, report.unflushed), (0, 1), "{report:?}");
    assert_eq!(committed_docs_or_none(&shared).unwrap_or(0), 0);
    drop(ingest);

    let restarted = AppState::with_options(
        dir,
        StateOptions {
            control_store: Some(Box::new(store)),
            role: Some(role::Role::Ingest),
            writer_lease_ttl: Some(Duration::from_secs(60)),
            writer_lease: Some(true),
            ..Default::default()
        },
    );
    assert_eq!(status(&flush(&restarted)), 200);
    assert_eq!(committed_docs_or_none(&shared), Some(2));
}

/// A namespace a WAL replay left needing recovery hydration is not flushed
/// at shutdown: that flush would first read every segment's id file (or
/// download every segment, on S3) inside the grace. Its writes stay in the
/// WAL, and the next restart replays and publishes all of them.
#[test]
fn a_namespace_recovering_a_wal_replay_is_left_to_the_wal_at_shutdown() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, store) = state(&shared, role::Role::Ingest, true);
    let dir = ingest.data_dir.clone();
    let restart = || {
        AppState::with_options(
            dir.clone(),
            StateOptions {
                control_store: Some(Box::new(store.clone())),
                role: Some(role::Role::Ingest),
                writer_lease_ttl: Some(Duration::from_secs(60)),
                writer_lease: Some(true),
                ..Default::default()
            },
        )
    };
    assert_eq!(status(&write(&ingest, &["a"])), 200);
    assert_eq!(status(&flush(&ingest)), 200);
    assert_eq!(status(&write(&ingest, &["b", "c"])), 200);
    ingest.shutdown.begin();
    let report = finish_shutdown(&ingest, Instant::now());
    assert_eq!((report.flushed, report.unflushed), (0, 1), "{report:?}");
    drop(ingest);

    let restarted = restart();
    assert!(restarted.indexer.needs_recovery_hydration(&ns()));
    restarted.shutdown.begin();
    let report = finish_shutdown(
        &restarted,
        restarted.shutdown.deadline(Duration::from_secs(30)),
    );
    assert_eq!(
        (report.flushed, report.unflushed, report.recovering),
        (0, 1, 1),
        "{report:?}"
    );
    assert_eq!(committed_docs(&shared), 1);
    drop(restarted);

    let again = restart();
    assert_eq!(status(&flush(&again)), 200);
    assert_eq!(committed_docs(&shared), 3, "a replayed write was lost");
}

/// The shutdown flush starts no namespace whose flush and publication, as
/// measured on this pod, would end past the deadline: it used to start
/// any flush before the deadline and run past it into the pod's SIGKILL
/// slack. With room for it, the same flush runs.
#[test]
fn shutdown_starts_no_flush_its_measured_time_would_carry_past_the_deadline() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    assert_eq!(status(&write(&ingest, &["a"])), 200);
    assert_eq!(status(&flush(&ingest)), 200);
    // This pod measured a 10 s publication of the namespace.
    ingest.ingest_stats.published(
        &ns(),
        Duration::ZERO,
        Duration::ZERO,
        Duration::from_secs(10),
        1,
    );
    assert_eq!(status(&write(&ingest, &["b"])), 200);
    ingest.shutdown.begin();

    let started = Instant::now();
    let left = flush_buffered_until(&ingest, started + Duration::from_secs(5));
    assert_eq!(left, (0, 1, 0));
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(committed_docs(&shared), 1);

    let roomy = flush_buffered_until(&ingest, Instant::now() + Duration::from_secs(30));
    assert_eq!(roomy, (1, 0, 0));
    assert_eq!(committed_docs(&shared), 2);
}

/// No compaction pass starts once shutdown has begun: the scheduler skips
/// its tick and the API answers 503 so the caller retries on another pod.
#[test]
fn no_compaction_starts_after_sigterm() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    for i in 0..10 {
        assert_eq!(status(&write(&ingest, &[format!("d{i}").as_str()])), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    let ingest = Arc::new(ingest);
    ingest.shutdown.begin();
    assert!(run_compaction_scheduler_tick(&ingest, Instant::now()).is_empty());
    let mode = kosha_write::CompactMode::Tiered;
    let opts = compact_options(&ingest, mode, None, None);
    let refused = compact_one(&ingest, &ns(), mode, opts, false);
    assert_eq!(
        refused.as_ref().map_err(|response| status(response)),
        Err(503),
        "{refused:?}"
    );
    assert_eq!(committed(&shared).segments.len(), 10);
}

/// A compaction pass running at SIGTERM publishes the merge group in
/// progress and stops there instead of hydrating and merging the next.
#[test]
fn a_compaction_pass_stops_after_the_group_in_progress_on_sigterm() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (ingest, _) = state(&shared, role::Role::Ingest, true);
    for i in 0..6 {
        assert_eq!(status(&write(&ingest, &[format!("d{i}").as_str()])), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    let (indexer, _) = state(&shared, role::Role::Indexer, true);
    let one = local_dir_bytes(&committed(&shared).segment_dir(
        &ingest.data_dir,
        &ns(),
        &committed(&shared).segments[0].segment_id,
    ))
    .unwrap();
    // Groups of two segments: three groups without a shutdown.
    let opts = compact_options(
        &indexer,
        kosha_write::CompactMode::Full,
        Some(one * 2 + one / 2),
        None,
    );
    let storage = IngestDirStorage {
        remote: ingest.data_dir.clone(),
        local: indexer.data_dir.clone(),
        requested: Mutex::default(),
        on_hydrate: Mutex::new(Some(Box::new(|| {
            indexer.shutdown.begin();
        }))),
    };
    let outcome = compaction_pass_with(&indexer, &storage, &ns(), opts, |_| {}).unwrap();
    assert_eq!(outcome.groups, 1, "{outcome:?}");
    assert_eq!(committed(&shared).segments.len(), 5);
    assert_eq!(committed_docs(&shared), 6);
}

/// SIGTERM on an indexer while a scheduled compaction pass hydrates its
/// inputs from S3: shutdown waits for the pass, which publishes.
#[cfg(feature = "s3")]
#[test]
fn sigterm_lets_a_scheduled_compaction_in_progress_publish() {
    use crate::doc_store_fallback_tests::{temp_dir, FakeS3};

    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let s3 = FakeS3::start(temp_dir("shutdown-compaction"));
    let ingest = s3.attach(state(&shared, role::Role::Ingest, true).0);
    for i in 0..10 {
        assert_eq!(status(&write(&ingest, &[format!("d{i}").as_str()])), 200);
        assert_eq!(status(&flush(&ingest)), 200);
    }
    assert_eq!(committed(&shared).segments.len(), 10);
    let indexer = Arc::new(s3.attach(state(&shared, role::Role::Indexer, true).0));
    s3.slow
        .lock()
        .unwrap()
        .push(("doc_store.bin".into(), Duration::from_millis(300)));
    s3.gets.lock().unwrap().clear();

    let started = run_compaction_scheduler_tick(&indexer, Instant::now());
    assert_eq!(started, vec![ns()]);
    // The pass is hydrating its first group when SIGTERM arrives.
    let waited = Instant::now();
    while !s3
        .gets
        .lock()
        .unwrap()
        .iter()
        .any(|k| k.ends_with("doc_store.bin"))
    {
        assert!(
            waited.elapsed() < Duration::from_secs(20),
            "pass never hydrated"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    indexer.shutdown.begin();
    let report = finish_shutdown(&indexer, indexer.shutdown.deadline(Duration::from_secs(30)));

    assert_eq!(report.abandoned_builds, 0, "{report:?}");
    let after = committed(&shared);
    assert!(
        after.segments.len() < 10,
        "the pass running at SIGTERM was not published before exit: {:?}",
        after.segments
    );
    assert_eq!(committed_docs(&shared), 10);
    assert!(indexer.compaction.running_namespaces().is_empty());
}

/// Split mode: the ingest's refresher cannot install the indexer's newer
/// version (a deletion vector it names cannot be read). It must not retry
/// every tick (500 ms), re-reading every deletion vector and logging a
/// warning each time: it backs off, and serves the version it has.
#[cfg(feature = "s3")]
#[test]
fn split_mode_refresher_backs_off_an_install_it_cannot_complete() {
    let (shared, s3, ingest, indexer) = split_pair("split-backoff-bucket");
    assert_eq!(status(&write_keyed(&ingest, &["a", "b"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    ingest.run_manifest_refresh_tick();
    let adopted = ingest.indexer.published_version(&ns());
    // An upsert: the indexer's next version carries a new deletion vector.
    assert_eq!(status(&write_keyed(&ingest, &["a"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    assert!(!committed(&shared).deletion_vectors.is_empty());
    fn remove_deletes(dir: &std::path::Path) {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if path.is_dir() {
                remove_deletes(&path);
            } else if name.starts_with("deletes-") || name.ends_with(".snapshot") {
                std::fs::remove_file(path).unwrap();
            }
        }
    }
    remove_deletes(&s3.root);
    let deletion_reads = || {
        s3.gets
            .lock()
            .unwrap()
            .iter()
            .filter(|k| k.contains("deletes-") || k.ends_with(".snapshot"))
            .count()
    };

    ingest.run_manifest_refresh_tick();
    let first = deletion_reads();
    assert!(first > 0, "the install read the deletion vectors");
    for _ in 0..5 {
        ingest.run_manifest_refresh_tick();
    }
    assert_eq!(
        deletion_reads(),
        first,
        "every tick re-read the deletion vectors of an install that cannot complete"
    );
    assert_eq!(ingest.indexer.published_version(&ns()), adopted);
}

/// Split mode: the refresher backs off a version it cannot install (a
/// deletion vector it names cannot be read), but the backoff holds that
/// version, not the namespace: a newer version that can install is
/// installed at the next tick instead of after the wait (up to 30 s).
#[cfg(feature = "s3")]
#[test]
fn split_mode_refresher_installs_a_newer_version_without_waiting_out_a_backoff() {
    let (shared, s3, ingest, indexer) = split_pair("split-backoff-newer-bucket");
    assert_eq!(status(&write_keyed(&ingest, &["a", "b"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    ingest.run_manifest_refresh_tick();
    let adopted = ingest.indexer.published_version(&ns());
    assert_eq!(status(&write_keyed(&ingest, &["a"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    assert!(!committed(&shared).deletion_vectors.is_empty());
    let failed = committed(&shared).version;
    fn deletes(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if path.is_dir() {
                deletes(&path, out);
            } else if name.starts_with("deletes-") || name.ends_with(".snapshot") {
                out.push(path);
            }
        }
    }
    let mut hidden = Vec::new();
    deletes(&s3.root, &mut hidden);
    assert!(!hidden.is_empty());
    let aside = |path: &std::path::Path| path.with_extension("hidden");
    for path in &hidden {
        std::fs::rename(path, aside(path)).unwrap();
    }
    ingest.run_manifest_refresh_tick();
    assert_eq!(ingest.indexer.published_version(&ns()), adopted);
    // Its regular retry, an hour from now, failed too: the backoff on that
    // version outlasts this test by far, and the window's early attempt
    // is not spent.
    ingest.manifest_follow.record_install_failure(
        &ns(),
        failed,
        Instant::now() + Duration::from_secs(3600),
    );
    ingest.run_manifest_refresh_tick();
    assert_eq!(
        ingest.indexer.published_version(&ns()),
        adopted,
        "backing off"
    );

    for path in &hidden {
        std::fs::rename(aside(path), path).unwrap();
    }
    assert_eq!(status(&write_keyed(&ingest, &["c"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    let newer = committed(&shared).version;
    assert!(newer > failed);
    ingest.run_manifest_refresh_tick();
    assert_eq!(
        ingest.indexer.published_version(&ns()),
        Some(newer),
        "the newer version waited out the backoff of the one that failed"
    );
}

/// Deleting a namespace drops its uploaded deletion-vector generations
/// from `synced_deletion_vectors` along with its other per-namespace
/// state; before, they stayed for the life of the process.
#[cfg(feature = "s3")]
#[test]
fn deleting_a_namespace_forgets_its_uploaded_deletion_vectors() {
    let (shared, _s3, ingest, indexer) = split_pair("split-forget-dv-bucket");
    assert_eq!(status(&write_keyed(&ingest, &["a", "b"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    assert_eq!(status(&write_keyed(&ingest, &["a"])), 200);
    assert_eq!(split_tick(&ingest, &indexer).errors, 0);
    assert!(!committed(&shared).deletion_vectors.is_empty());
    ingest.run_manifest_refresh_tick();
    let home = |path: &String| deletion_vector_home(path) == Some(ns().0.as_str());
    assert!(
        ingest
            .synced_deletion_vectors
            .lock()
            .unwrap()
            .iter()
            .any(home),
        "the ingest recorded the adopted generations"
    );

    let deleted = call(
        &ingest,
        "DELETE /v1/namespaces/docs",
        serde_json::Value::Null,
    );
    assert_eq!(status(&deleted), 200, "{deleted}");
    let left: Vec<String> = ingest
        .synced_deletion_vectors
        .lock()
        .unwrap()
        .iter()
        .filter(|p| home(p))
        .cloned()
        .collect();
    assert!(left.is_empty(), "left after delete: {left:?}");
}

// --- WAL indexing in bounded, pipelined rounds -----------------------------

/// Round bound for these tests: about three of [`round_wal`]'s records.
const ROUND_BYTES: u64 = 60;

/// A WAL stream of single-document records `r00`..`r15`, then an update
/// of `r03`, a delete of `r05` and `r16`, so rounds cross updates and
/// deletes of documents earlier rounds committed. Returns the store and
/// each record's (LSN, ids written, ids deleted).
type RoundLog = Vec<(u64, Vec<String>, Vec<String>)>;
fn round_wal() -> (Arc<dyn kosha_write::wal::WalStore>, RoundLog) {
    use kosha_core::{Document, DocumentId, Field};
    let store: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(
            Arc::new(kosha_write::object_wal::MemoryObjectBackend::new()),
            "ingest-0",
        )
        .unwrap(),
    );
    let (writer, _) = kosha_write::wal::WalWriter::open(
        Arc::clone(&store),
        kosha_write::wal::GroupCommitConfig::default(),
    )
    .unwrap();
    let doc = |id: &str, version: &str| Document {
        id: DocumentId(id.into()),
        fields: vec![Field::text("title", format!("doc {id} {version}"))],
    };
    let mut log = Vec::new();
    for i in 0..16 {
        let id = format!("r{i:02}");
        let lsn = writer.append(&ns(), &[doc(&id, "v1")]).unwrap();
        log.push((lsn, vec![id], vec![]));
    }
    let lsn = writer.append(&ns(), &[doc("r03", "v2")]).unwrap();
    log.push((lsn, vec!["r03".into()], vec![]));
    let lsn = writer
        .append_delete(&ns(), vec![DocumentId("r05".into())])
        .unwrap();
    log.push((lsn, vec![], vec!["r05".into()]));
    let lsn = writer.append(&ns(), &[doc("r16", "v1")]).unwrap();
    log.push((lsn, vec!["r16".into()], vec![]));
    writer.sync_frontier().unwrap();
    (store, log)
}

/// An indexer on `wal` whose rounds are [`ROUND_BYTES`], with one segment
/// writer.
fn round_indexer(
    shared: &Arc<Mutex<kosha_control::Controller>>,
    wal: &Arc<dyn kosha_write::wal::WalStore>,
) -> (AppState, LeasedStore) {
    let (state, store) = wal_state_with(
        shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(wal)),
        Duration::from_secs(30),
        StateOptions {
            wal_round_bytes: Some(ROUND_BYTES),
            max_concurrent_flush_writers: Some(1),
            ..Default::default()
        },
    );
    assert_eq!(state.wal_round_bytes, Some(ROUND_BYTES));
    (state, store)
}

/// The last LSN of each round a tail read from `after` cuts.
fn round_ends(wal: &Arc<dyn kosha_write::wal::WalStore>, after: u64) -> Vec<u64> {
    let reader = kosha_write::wal::WalReader::open(Arc::clone(wal))
        .unwrap()
        .unwrap();
    let mut ends = Vec::new();
    reader
        .read_namespace_tail_rounds(&ns(), after, Some(ROUND_BYTES), |round| {
            ends.push(round.last().unwrap().0);
            Ok(())
        })
        .unwrap();
    ends
}

/// Live document ids after the records of `log` through `lsn`.
fn live_through(log: &RoundLog, lsn: u64) -> std::collections::BTreeSet<String> {
    let mut live = std::collections::BTreeSet::new();
    for (_, written, deleted) in log.iter().filter(|(l, _, _)| *l <= lsn) {
        for id in deleted {
            live.remove(id);
        }
        live.extend(written.iter().cloned());
    }
    live
}

/// What a committed manifest holds, comparable across indexers: per
/// segment (in order) its doc count, deleted positions and file bytes,
/// with the per-build values (random segment id, build time) removed from
/// the footer; and the WAL checkpoint.
#[derive(Debug, PartialEq)]
struct Committed {
    checkpoint: u64,
    segments: Vec<(u32, Deleted, SegmentFiles)>,
}

/// A segment's files: (path under the segment, bytes), sorted.
type SegmentFiles = Vec<(String, Vec<u8>)>;

/// A committed segment's deletes: inline positions, and its deletion
/// vector's count and generation (a hash of the bitmap).
type Deleted = (Vec<u32>, Option<(u64, String)>);

/// Live documents of a committed manifest: every segment's documents less
/// its deletes, inline or in its deletion vector.
fn committed_live(manifest: &kosha_core::Manifest) -> u64 {
    manifest
        .segments
        .iter()
        .map(|entry| {
            let inline = manifest
                .tombstones
                .get(&entry.segment_id)
                .map_or(0, |ids| ids.len() as u64);
            let vector = manifest
                .deletion_vectors
                .get(&entry.segment_id)
                .map_or(0, |v| v.count);
            u64::from(entry.doc_count) - inline - vector
        })
        .sum()
}

fn committed_content(state: &AppState, manifest: &kosha_core::Manifest) -> Committed {
    let segments = manifest
        .segments
        .iter()
        .map(|entry| {
            let id = &entry.segment_id.0;
            let dir = manifest.segment_dir(&state.data_dir, &ns(), &entry.segment_id);
            let mut files = Vec::new();
            let mut stack = vec![dir.clone()];
            while let Some(path) = stack.pop() {
                for item in std::fs::read_dir(&path).unwrap() {
                    let path = item.unwrap().path();
                    if path.is_dir() {
                        stack.push(path);
                        continue;
                    }
                    let name = path
                        .strip_prefix(&dir)
                        .unwrap()
                        .to_string_lossy()
                        .to_string();
                    let mut bytes = std::fs::read(&path).unwrap();
                    if name.ends_with("footer.json") {
                        let mut footer: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                        let footer = footer.as_object_mut().unwrap();
                        assert_eq!(footer.remove("segment_id").unwrap(), id.as_str());
                        footer.remove("created_at").unwrap();
                        bytes = serde_json::to_vec(footer).unwrap();
                    }
                    files.push((name, bytes));
                }
            }
            files.sort();
            let mut inline: Vec<u32> = manifest
                .tombstones
                .get(&entry.segment_id)
                .map(|ids| ids.iter().copied().collect())
                .unwrap_or_default();
            inline.sort_unstable();
            let vector = manifest
                .deletion_vectors
                .get(&entry.segment_id)
                .map(|v| (v.count, v.generation.clone()));
            (entry.doc_count, (inline, vector), files)
        })
        .collect();
    Committed {
        checkpoint: manifest.wal_checkpoint,
        segments,
    }
}

/// The reference: the same WAL indexed by one indexer running each round's
/// read, build and publish one after the other.
fn serial_reference(wal: &Arc<dyn kosha_write::wal::WalStore>) -> (Committed, usize) {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (state, store) = round_indexer(&shared, wal);
    let reader = kosha_write::wal::StripedWalReader::open(std::slice::from_ref(wal)).unwrap();
    let origin = reader.origin_for(&ns()).unwrap().to_owned();
    state.writer_leases.token(&ns(), &state.controller).unwrap();
    let applied =
        wal_indexer::index_namespace(&state, &reader, &origin, &ns(), wal_indexer::Stages::Serial)
            .unwrap();
    let commits = store.committed_log.lock().unwrap().len();
    (
        committed_content(&state, &committed(&shared)),
        applied.max(commits),
    )
}

/// Pipelined rounds (D): commits go out one at a time in LSN order, each
/// one ending exactly at a round's last LSN and holding exactly the
/// documents of the records through it; round k+1 is built while round k
/// is being committed; and the committed segments are byte for byte the
/// serial path's.
#[test]
fn pipelined_wal_rounds_commit_in_lsn_order_and_build_what_the_serial_path_builds() {
    let (wal, log) = round_wal();
    let ends = round_ends(&wal, 0);
    assert!(ends.len() >= 5, "the tail takes several rounds: {ends:?}");

    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (state, store) = round_indexer(&shared, &wal);
    let state = Arc::new(state);
    // Each commit waits (up to 2 s) for the indexer to have built a later
    // round than the one it commits: only a pipeline gets past it at once.
    let overlapped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (weak, seen) = (Arc::downgrade(&state), Arc::clone(&overlapped));
    let origin = kosha_write::wal::WalReader::open(Arc::clone(&wal))
        .unwrap()
        .unwrap()
        .origin()
        .to_owned();
    // Round k+1 is built only once round k's commit has taken its snapshot.
    // Otherwise a slow publisher snapshots round k+1 too, and its wait below
    // can never pass: the builder is blocked handing round k+1 over.
    let snapshotted = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (taken, waiting) = (Arc::clone(&snapshotted), Arc::clone(&snapshotted));
    *state.wal_round_hook.lock().unwrap() = Some(Box::new(move |after| {
        if after > 0 {
            wait_for("the previous round's commit", || {
                waiting.load(std::sync::atomic::Ordering::SeqCst) >= after
            });
        }
    }));
    *store.on_cas.lock().unwrap() = Some(Box::new(move |_, _, manifest| {
        taken.fetch_max(manifest.wal_checkpoint, std::sync::atomic::Ordering::SeqCst);
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while std::time::Instant::now() < deadline {
            let local = weak
                .upgrade()
                .and_then(|state| state.indexer.manifest_shared(&ns()))
                .map_or(0, |m| m.wal_checkpoint_for(&origin));
            if local > manifest.wal_checkpoint {
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(())
    }));

    let report = wal_indexer::run_wal_indexer_tick(&state);
    assert_eq!(
        (
            report.indexed_namespaces,
            report.indexed_records,
            report.errors
        ),
        (1, log.len(), 0)
    );

    let commits = store.committed_log.lock().unwrap().clone();
    // Several commits (a commit can carry more than one round, if the
    // next round was built before its snapshot was taken).
    assert!(commits.len() >= ends.len() / 2, "{} commits", commits.len());
    for pair in commits.windows(2) {
        assert!(pair[0].version < pair[1].version);
        assert!(pair[0].wal_checkpoint < pair[1].wal_checkpoint);
    }
    for manifest in &commits {
        let end = manifest.wal_checkpoint;
        assert!(
            ends.contains(&end),
            "commit at {end} ends at a round: {ends:?}"
        );
        assert_eq!(
            committed_live(manifest) as usize,
            live_through(&log, end).len(),
            "commit at {end} holds exactly the records through it"
        );
    }
    assert_eq!(
        commits.last().unwrap().wal_checkpoint,
        log.last().unwrap().0
    );
    // Every commit but the last overlapped the next round's build.
    assert_eq!(
        overlapped.load(std::sync::atomic::Ordering::SeqCst),
        commits.len() - 1,
        "round k+1 builds while round k commits"
    );

    let (reference, _) = serial_reference(&wal);
    assert_eq!(committed_content(&state, &committed(&shared)), reference);
}

/// A `FakeS3` for the round tests over a fresh bucket directory, removed
/// when the returned guard drops (also when the test fails).
#[cfg(feature = "s3")]
fn rounds_s3(tag: &str) -> (crate::doc_store_fallback_tests::FakeS3, RemoveDirOnDrop) {
    let dir = crate::doc_store_fallback_tests::temp_dir(tag);
    (
        crate::doc_store_fallback_tests::FakeS3::start(dir.clone()),
        RemoveDirOnDrop(dir),
    )
}

#[cfg(feature = "s3")]
struct RemoveDirOnDrop(std::path::PathBuf);

#[cfg(feature = "s3")]
impl Drop for RemoveDirOnDrop {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The round tests' indexers over one `FakeS3`, so a second indexer reads
/// the segments the first committed.
#[cfg(feature = "s3")]
fn round_indexer_on(
    s3: &crate::doc_store_fallback_tests::FakeS3,
    shared: &Arc<Mutex<kosha_control::Controller>>,
    wal: &Arc<dyn kosha_write::wal::WalStore>,
) -> (AppState, LeasedStore) {
    let (state, store) = round_indexer(shared, wal);
    (s3.attach(state), store)
}

/// An indexer that dies after committing two rounds (its next commit
/// fails, its local state is lost) leaves the committed checkpoint at the
/// second round's last LSN; the next indexer resumes exactly there and
/// commits what one uninterrupted indexer commits: no record skipped,
/// none applied twice.
#[cfg(feature = "s3")]
#[test]
fn an_indexer_dying_between_rounds_is_resumed_exactly_at_the_last_committed_round() {
    let (wal, log) = round_wal();
    let ends = round_ends(&wal, 0);
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (s3, _bucket) = rounds_s3("rounds-crash-bucket");

    let (a, a_store) = round_indexer_on(&s3, &shared, &wal);
    *a_store.on_cas.lock().unwrap() = Some(Box::new(|call, _, _| {
        if call >= 2 {
            return Err(KoshaError::ControlPlane("indexer killed".into()));
        }
        Ok(())
    }));
    let report = wal_indexer::run_wal_indexer_tick(&a);
    assert_eq!(report.errors, 1);
    let a_commits = a_store.committed_log.lock().unwrap().clone();
    assert_eq!(a_commits.len(), 2);
    let died_at = committed(&shared).wal_checkpoint;
    assert_eq!(died_at, a_commits[1].wal_checkpoint);
    let resume = ends.iter().position(|end| *end == died_at).unwrap() + 1;
    assert!(resume < ends.len(), "A died with rounds left: {ends:?}");
    drop(a);

    let (b, b_store) = round_indexer_on(&s3, &shared, &wal);
    let report = wal_indexer::run_wal_indexer_tick(&b);
    assert_eq!((report.indexed_namespaces, report.errors), (1, 0));
    let resumed: usize = log.iter().filter(|(lsn, _, _)| *lsn > died_at).count();
    assert_eq!(
        report.indexed_records, resumed,
        "B read from A's checkpoint"
    );
    // B commits at round ends of the uninterrupted read, in order (one
    // commit may carry more than one round).
    let b_ends: Vec<u64> = b_store
        .committed_log
        .lock()
        .unwrap()
        .iter()
        .map(|m| m.wal_checkpoint)
        .collect();
    assert!(b_ends.windows(2).all(|w| w[0] < w[1]), "{b_ends:?}");
    assert!(
        b_ends.iter().all(|end| ends[resume..].contains(end)),
        "{b_ends:?} {ends:?}"
    );
    let manifest = committed(&shared);
    assert_eq!(manifest.wal_checkpoint, log.last().unwrap().0);
    let written: usize = log.iter().map(|(_, w, _)| w.len()).sum();
    assert_eq!(
        manifest
            .segments
            .iter()
            .map(|e| e.doc_count as usize)
            .sum::<usize>(),
        written,
        "every written document indexed exactly once"
    );
    let (reference, _) = serial_reference(&wal);
    let got = committed_content(&b, &manifest);
    assert_eq!(got.checkpoint, reference.checkpoint);
    assert_eq!(
        got.segments
            .iter()
            .map(|s| (s.0, s.1.clone()))
            .collect::<Vec<_>>(),
        reference
            .segments
            .iter()
            .map(|s| (s.0, s.1.clone()))
            .collect::<Vec<_>>()
    );
}

/// The lease is taken over while the first round's successor commits:
/// that commit is fenced, the rounds being built or read are dropped
/// without being published or applied to the reloaded state, and the next
/// holder commits everything exactly once.
#[cfg(feature = "s3")]
#[test]
fn a_lease_fenced_mid_pipeline_drops_the_rounds_in_flight_without_publishing() {
    let (wal, log) = round_wal();
    let ends = round_ends(&wal, 0);
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (s3, _bucket) = rounds_s3("rounds-fence-bucket");
    let origin = kosha_write::wal::WalReader::open(Arc::clone(&wal))
        .unwrap()
        .unwrap()
        .origin()
        .to_owned();

    let (a, a_store) = round_indexer_on(&s3, &shared, &wal);
    let holder = a.writer_leases.holder().to_owned();
    *a_store.on_cas.lock().unwrap() = Some(Box::new(move |call, controller, _| {
        if call == 1 {
            let token = controller.writer_lease_token(&ns()).unwrap();
            controller.release_writer_lease(&ns(), &holder, token);
            controller
                .acquire_writer_lease(&ns(), "other-indexer", Duration::from_secs(60))
                .unwrap();
        }
        Ok(())
    }));
    let report = wal_indexer::run_wal_indexer_tick(&a);
    assert_eq!((report.fenced, report.errors), (1, 0), "{report:?}");
    assert_eq!(
        a_store.cas_calls.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "nothing published after the fence"
    );
    assert_eq!(a_store.committed_log.lock().unwrap().len(), 1);
    let first = committed(&shared).wal_checkpoint;
    assert!(
        ends.contains(&first) && first < *ends.last().unwrap(),
        "{first} {ends:?}"
    );
    // A's state of the namespace is the committed one: no round after the
    // fence was applied to it.
    let local = a.indexer.manifest_shared(&ns()).unwrap();
    assert_eq!(local.wal_checkpoint_for(&origin), first);

    {
        let mut controller = shared.lock().unwrap();
        let token = controller.writer_lease_token(&ns()).unwrap();
        controller.release_writer_lease(&ns(), "other-indexer", token);
    }
    let (b, _) = round_indexer_on(&s3, &shared, &wal);
    let report = wal_indexer::run_wal_indexer_tick(&b);
    assert_eq!((report.indexed_namespaces, report.errors), (1, 0));
    let manifest = committed(&shared);
    assert_eq!(manifest.wal_checkpoint, log.last().unwrap().0);
    let written: usize = log.iter().map(|(_, w, _)| w.len()).sum();
    assert_eq!(
        manifest
            .segments
            .iter()
            .map(|e| e.doc_count as usize)
            .sum::<usize>(),
        written
    );
    assert_eq!(
        committed_live(&manifest) as usize,
        live_through(&log, u64::MAX).len()
    );
}

/// Every round [`round_wal`]'s tail cuts at [`ROUND_BYTES`], in order.
fn tail_rounds(
    wal: &Arc<dyn kosha_write::wal::WalStore>,
) -> Vec<kosha_write::wal::RecoveredRecords> {
    let reader = kosha_write::wal::WalReader::open(Arc::clone(wal))
        .unwrap()
        .unwrap();
    let mut rounds = Vec::new();
    reader
        .read_namespace_tail_rounds(&ns(), 0, Some(ROUND_BYTES), |round| {
            rounds.push(round);
            Ok(())
        })
        .unwrap();
    rounds
}

/// Wait (up to 10 s) for `done`.
fn wait_for(what: &str, done: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Wait for the commit of round 1 before round 2 is built. Otherwise a
/// slow publisher reads the local manifest only after round 2 is applied,
/// commits both rounds at once, and the CAS call a test hooks for round 2's
/// commit never comes.
fn wait_for_commit(shared: &Arc<Mutex<kosha_control::Controller>>, through: u64) {
    wait_for("round 1's commit", || {
        shared
            .lock()
            .unwrap()
            .manifest(&ns())
            .is_some_and(|m| m.wal_checkpoint >= through)
    });
}

fn local_checkpoint(state: &AppState, origin: &str) -> u64 {
    state
        .indexer
        .manifest_shared(&ns())
        .map_or(0, |m| m.wal_checkpoint_for(origin))
}

/// Round sizing (D), default: `KOSHA_WAL_ROUND_BYTES` unset (or not a
/// number) is 256 MiB, and with no container memory limit it stands as
/// configured, whatever the concurrency.
#[test]
fn wal_rounds_default_to_256_mib_of_records() {
    let mib = 1u64 << 20;
    assert_eq!(wal_indexer::wal_round_bytes_from(None), 256 * mib);
    assert_eq!(wal_indexer::wal_round_bytes_from(Some("lots")), 256 * mib);
    assert_eq!(wal_indexer::wal_round_bytes_from(Some(" 1048576 ")), mib);
    assert_eq!(
        wal_indexer::wal_round_bytes(wal_indexer::wal_round_bytes_from(None), None, 32),
        Some(256 * mib)
    );
    assert_eq!(
        wal_indexer::wal_round_bytes(64 * mib, None, 4),
        Some(64 * mib)
    );
}

/// Round sizing (D), clamp: with a container memory limit a round is at
/// most `limit / (6 x concurrency)`; a configured size under that stands.
#[test]
fn wal_rounds_are_clamped_to_a_sixth_of_the_memory_limit_per_pass() {
    let mib = 1u64 << 20;
    let gib = 1u64 << 30;
    // 6 GiB / (6 x 4) = 256 MiB: the default exactly fits.
    assert_eq!(
        wal_indexer::wal_round_bytes(256 * mib, Some(6 * gib), 4),
        Some(256 * mib)
    );
    // 3 GiB / (6 x 4) = 128 MiB: clamped.
    assert_eq!(
        wal_indexer::wal_round_bytes(256 * mib, Some(3 * gib), 4),
        Some(128 * mib)
    );
    // 3 GiB / (6 x 2) = 256 MiB: fewer passes, a larger clamp.
    assert_eq!(
        wal_indexer::wal_round_bytes(gib, Some(3 * gib), 2),
        Some(256 * mib)
    );
    // Under the clamp: as configured.
    assert_eq!(
        wal_indexer::wal_round_bytes(64 * mib, Some(16 * gib), 4),
        Some(64 * mib)
    );
    // A limit too small to divide still leaves a one-byte round, not none.
    assert_eq!(wal_indexer::wal_round_bytes(256 * mib, Some(5), 4), Some(1));
}

/// Round sizing (D), `0`: no rounds -- the whole tail in one -- with or
/// without a memory limit.
#[test]
fn a_wal_round_size_of_zero_indexes_the_whole_tail_in_one_round() {
    assert_eq!(wal_indexer::wal_round_bytes_from(Some("0")), 0);
    assert_eq!(wal_indexer::wal_round_bytes(0, None, 4), None);
    assert_eq!(wal_indexer::wal_round_bytes(0, Some(1 << 30), 4), None);
}

/// The startup log for the round size: the setting, the clamp and the size
/// in effect on one line, and a WARN only for an unparsable value or a
/// clamp that cuts the setting down.
#[test]
fn the_round_size_in_effect_is_logged_with_warnings_for_a_bad_value_or_a_clamp() {
    let mib = 1u64 << 20;
    let gib = 1u64 << 30;
    // Default, no limit: no warnings.
    let (line, warnings) = wal_indexer::wal_round_bytes_log(None, None, 4);
    assert_eq!(
        line,
        format!(
            "WAL indexer round size: setting {} (default), clamp none (no memory limit), \
             in effect {} bytes",
            256 * mib,
            256 * mib
        )
    );
    assert!(warnings.is_empty(), "{warnings:?}");
    // Default under a clamp that does not bite: no warnings.
    let (line, warnings) = wal_indexer::wal_round_bytes_log(None, Some(16 * gib), 4);
    assert!(
        line.contains(&format!("clamp {} (memory limit / (6 x 4))", 16 * gib / 24)),
        "{line}"
    );
    assert!(
        line.ends_with(&format!("in effect {} bytes", 256 * mib)),
        "{line}"
    );
    assert!(warnings.is_empty(), "{warnings:?}");
    // A clamp that cuts the setting down: one WARN.
    let (line, warnings) = wal_indexer::wal_round_bytes_log(None, Some(3 * gib), 4);
    assert!(
        line.ends_with(&format!("in effect {} bytes", 128 * mib)),
        "{line}"
    );
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].starts_with("WARN: KOSHA_WAL_ROUND_BYTES="),
        "{warnings:?}"
    );
    assert!(
        warnings[0].contains(&format!("clamped to {}", 128 * mib)),
        "{warnings:?}"
    );
    // Unparsable: one WARN, the default used.
    let (line, warnings) = wal_indexer::wal_round_bytes_log(Some("lots"), None, 4);
    assert!(line.contains("(KOSHA_WAL_ROUND_BYTES=\"lots\")"), "{line}");
    assert!(
        line.ends_with(&format!("in effect {} bytes", 256 * mib)),
        "{line}"
    );
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(warnings[0].contains("not a byte count"), "{warnings:?}");
    // 0 under a limit: the whole tail, and not a clamp.
    let (line, warnings) = wal_indexer::wal_round_bytes_log(Some("0"), Some(gib), 4);
    assert!(line.ends_with("in effect whole tail (no rounds)"), "{line}");
    assert!(warnings.is_empty(), "{warnings:?}");
}

/// A real fence -- the publisher's commit of round 2 finds the lease taken
/// over, and `fence_namespace` drops this pod's state of the namespace and
/// installs the committed one -- landing after round 3 was handed to the
/// builder and passed its stopped check, before it is applied. The
/// reloaded state ends at round 1, so round 3 does not follow it: it must
/// not be applied (that would skip round 2's records), and the pass fails
/// as fenced.
#[test]
fn a_round_handed_over_before_a_fence_is_not_applied_to_the_reloaded_state() {
    let (wal, _) = round_wal();
    let rounds = tail_rounds(&wal);
    let ends: Vec<u64> = rounds.iter().map(|r| r.last().unwrap().0).collect();
    assert!(ends.len() >= 4, "{ends:?}");
    let origin = kosha_write::wal::WalReader::open(Arc::clone(&wal))
        .unwrap()
        .unwrap()
        .origin()
        .to_owned();
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (state, store) = round_indexer(&shared, &wal);
    state.writer_leases.token(&ns(), &state.controller).unwrap();
    let holder = state.writer_leases.holder().to_owned();

    // Round 2's commit waits for the builder to hold round 3, then finds
    // the lease taken over.
    let at_round_3 = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let waiting = Arc::clone(&at_round_3);
    *store.on_cas.lock().unwrap() = Some(Box::new(move |call, controller, _| {
        if call == 1 {
            wait_for("the builder at round 3", || {
                waiting.load(std::sync::atomic::Ordering::SeqCst)
            });
            let token = controller.writer_lease_token(&ns()).unwrap();
            controller.release_writer_lease(&ns(), &holder, token);
            controller
                .acquire_writer_lease(&ns(), "other-indexer", Duration::from_secs(60))
                .unwrap();
        }
        Ok(())
    }));
    // The builder, about to apply round 3, waits for the fence's reload.
    let (round_2_end, round_1_end) = (ends[1], ends[0]);
    let reloaded = {
        let state_origin = origin.clone();
        let shared = Arc::clone(&shared);
        move |state: &AppState| {
            committed(&shared).wal_checkpoint == round_1_end
                && local_checkpoint(state, &state_origin) == round_1_end
        }
    };
    let state = Arc::new(state);
    let weak = Arc::downgrade(&state);
    let round_1_commit = Arc::clone(&shared);
    *state.wal_round_hook.lock().unwrap() = Some(Box::new(move |after| {
        if after == round_1_end {
            wait_for_commit(&round_1_commit, round_1_end);
        }
        if after == round_2_end {
            at_round_3.store(true, std::sync::atomic::Ordering::SeqCst);
            let state = weak.upgrade().unwrap();
            wait_for("the fence", || reloaded(&state));
        }
    }));

    let error = wal_indexer::index_rounds(
        &state,
        &ns(),
        &origin,
        0,
        wal_indexer::Stages::Pipelined,
        |round| {
            for next in rounds {
                round(next)?;
            }
            Ok(())
        },
    )
    .unwrap_err();
    // The publisher's error goes first; the builder's refusal of round 3
    // shows in the state it left.
    assert!(matches!(error.error, KoshaError::Fenced { .. }), "{error}");
    assert_eq!(
        local_checkpoint(&state, &origin),
        round_1_end,
        "nothing applied on top of the reloaded state"
    );
    assert_eq!(committed(&shared).wal_checkpoint, round_1_end);
    assert_eq!(error.committed, rounds_records(&ends, round_1_end, &wal));
}

/// The records of the rounds through `end`.
fn rounds_records(ends: &[u64], end: u64, wal: &Arc<dyn kosha_write::wal::WalStore>) -> usize {
    let rounds = tail_rounds(wal);
    ends.iter()
        .zip(&rounds)
        .filter(|(e, _)| **e <= end)
        .map(|(_, round)| round.len())
        .sum()
}

/// A commit that fails without a fence (a transient control-plane error)
/// leaves this pod's state as it was, so nothing but the stopped flag keeps
/// the builder from building the rounds handed to it after: none is built.
#[test]
fn no_round_is_built_after_a_failed_commit() {
    let (wal, _) = round_wal();
    let rounds = tail_rounds(&wal);
    let ends: Vec<u64> = rounds.iter().map(|r| r.last().unwrap().0).collect();
    let first_round = rounds[0].len();
    let origin = kosha_write::wal::WalReader::open(Arc::clone(&wal))
        .unwrap()
        .unwrap()
        .origin()
        .to_owned();
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (state, store) = round_indexer(&shared, &wal);
    state.writer_leases.token(&ns(), &state.controller).unwrap();
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let failing = Arc::clone(&failed);
    *store.on_cas.lock().unwrap() = Some(Box::new(move |call, _, _| {
        if call == 1 {
            failing.store(true, std::sync::atomic::Ordering::SeqCst);
            return Err(KoshaError::ControlPlane("transient".into()));
        }
        Ok(())
    }));
    let built = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&built);
    let round_1_commit = Arc::clone(&shared);
    let round_1_end = ends[0];
    *state.wal_round_hook.lock().unwrap() = Some(Box::new(move |after| {
        log.lock().unwrap().push(after);
        if after == round_1_end {
            wait_for_commit(&round_1_commit, round_1_end);
        }
    }));
    let error = wal_indexer::index_rounds(
        &state,
        &ns(),
        &origin,
        0,
        wal_indexer::Stages::Pipelined,
        |round| {
            let mut rounds = rounds.into_iter();
            round(rounds.next().unwrap())?;
            round(rounds.next().unwrap())?;
            // Hand round 3 over only once round 2's commit has failed and
            // the publisher has had time to raise the stopped flag (its
            // next statement after the failed publish).
            wait_for("the failed commit", || {
                failed.load(std::sync::atomic::Ordering::SeqCst)
            });
            std::thread::sleep(Duration::from_millis(50));
            for next in rounds {
                round(next)?;
            }
            Ok(())
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("transient"), "{error}");
    assert_eq!(
        *built.lock().unwrap(),
        vec![0, ends[0]],
        "only rounds 1 and 2 built"
    );
    assert_eq!(local_checkpoint(&state, &origin), ends[1]);
    assert_eq!(committed(&shared).wal_checkpoint, ends[0]);
    assert_eq!(error.committed, first_round);
}

/// REVIEW PROBE (#896): the last commit of a pass fails transiently, so the
/// local checkpoint is ahead of the committed one and the WAL holds nothing
/// past it. The next tick publishes it; the failed tick counts the records
/// of the rounds it did commit.
#[test]
fn a_transient_failure_on_the_last_commit_is_published_by_the_next_tick() {
    let (wal, log) = round_wal();
    let last = log.last().unwrap().0;
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (state, store) = round_indexer(&shared, &wal);
    let mut failed = false;
    *store.on_cas.lock().unwrap() = Some(Box::new(move |_, _, m| {
        if m.wal_checkpoint == last && !failed {
            failed = true;
            return Err(KoshaError::ControlPlane("transient".into()));
        }
        Ok(())
    }));
    let report = wal_indexer::run_wal_indexer_tick(&state);
    assert_eq!(report.errors, 1, "{report:?}");
    let committed_through = committed(&shared).wal_checkpoint;
    assert!(committed_through < last);
    let committed_records = log
        .iter()
        .filter(|(l, _, _)| *l <= committed_through)
        .count();
    assert!(committed_records > 0);
    assert_eq!(
        (report.indexed_namespaces, report.indexed_records),
        (1, committed_records),
        "{report:?}"
    );

    let report = wal_indexer::run_wal_indexer_tick(&state);
    assert_eq!(report.errors, 0, "{report:?}");
    assert_eq!(committed(&shared).wal_checkpoint, last);
    assert_eq!(
        state.indexer.published_version(&ns()),
        state.indexer.manifest_version(&ns())
    );
    let manifest = committed(&shared);
    assert_eq!(
        committed_live(&manifest) as usize,
        live_through(&log, u64::MAX).len()
    );
}

/// The namespace's state is dropped between two rounds (what a fence does
/// before the committed manifest is reloaded): the round handed over next
/// no longer follows the checkpoint and is not applied, and the pass fails
/// instead of leaving a gap.
#[test]
fn a_round_whose_predecessor_was_dropped_is_not_applied() {
    let (wal, _) = round_wal();
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (state, _) = round_indexer(&shared, &wal);
    state.writer_leases.token(&ns(), &state.controller).unwrap();
    let reader = kosha_write::wal::WalReader::open(Arc::clone(&wal))
        .unwrap()
        .unwrap();
    let origin = reader.origin().to_owned();
    let mut rounds = Vec::new();
    reader
        .read_namespace_tail_rounds(&ns(), 0, Some(ROUND_BYTES), |round| {
            rounds.push(round);
            Ok(())
        })
        .unwrap();
    let first_end = rounds[0].last().unwrap().0;
    let checkpoint = |state: &AppState| {
        state
            .indexer
            .manifest_shared(&ns())
            .map_or(0, |m| m.wal_checkpoint_for(&origin))
    };
    for stages in [wal_indexer::Stages::Serial, wal_indexer::Stages::Pipelined] {
        state.indexer.forget_namespace(&ns());
        let mut handed = rounds.clone().into_iter();
        let state_ref = &state;
        let error = wal_indexer::index_rounds(&state, &ns(), &origin, 0, stages, |round| {
            round(handed.next().unwrap())?;
            // The first round is built and published before the drop.
            while state_ref.indexer.published_version(&ns()).is_none()
                || checkpoint(state_ref) != first_end
                || state_ref.indexer.published_version(&ns())
                    != state_ref.indexer.manifest_version(&ns())
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            state_ref.indexer.forget_namespace(&ns());
            for next in handed {
                round(next)?;
            }
            Ok(())
        })
        .unwrap_err();
        assert!(error.to_string().contains("moved"), "{stages:?}: {error}");
        assert_eq!(
            checkpoint(&state),
            0,
            "{stages:?}: nothing applied after the drop"
        );
        assert!(state
            .indexer
            .manifest_shared(&ns())
            .is_none_or(|m| m.segments.is_empty()));
    }
}

/// A read that fails after handing over a round: that round is still built
/// and committed, and the pass returns the read's error.
#[test]
fn a_failed_read_commits_the_rounds_before_it_and_fails_the_pass() {
    let (wal, _) = round_wal();
    let reader = kosha_write::wal::WalReader::open(Arc::clone(&wal))
        .unwrap()
        .unwrap();
    let origin = reader.origin().to_owned();
    let mut rounds = Vec::new();
    reader
        .read_namespace_tail_rounds(&ns(), 0, Some(ROUND_BYTES), |round| {
            rounds.push(round);
            Ok(())
        })
        .unwrap();
    let first_end = rounds[0].last().unwrap().0;
    for stages in [wal_indexer::Stages::Serial, wal_indexer::Stages::Pipelined] {
        let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
        let (state, _) = round_indexer(&shared, &wal);
        state.writer_leases.token(&ns(), &state.controller).unwrap();
        let first = rounds[0].clone();
        let error = wal_indexer::index_rounds(&state, &ns(), &origin, 0, stages, |round| {
            round(first)?;
            Err(KoshaError::Io(std::io::Error::other(
                "WAL object read failed",
            )))
        })
        .unwrap_err();
        assert!(
            error.to_string().contains("read failed"),
            "{stages:?}: {error}"
        );
        assert_eq!(committed(&shared).wal_checkpoint, first_end, "{stages:?}");
    }
}

/// The #896 review's case in rounds: A's commit of round 2 fails
/// transiently, so rounds 2.. stay applied on A, unpublished; B takes the
/// namespace over and indexes the whole tail from the committed
/// checkpoint; A's next tick must drop its stale rounds, not rebase them
/// onto B's commit and publish them a second time.
#[cfg(feature = "s3")]
#[test]
fn a_takeover_after_a_failed_round_commit_does_not_double_index_its_rounds() {
    let (wal, log) = round_wal();
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (s3, _bucket) = rounds_s3("rounds-takeover-rounds-bucket");
    let (a, a_store) = round_indexer_on(&s3, &shared, &wal);
    let mut failed = false;
    *a_store.on_cas.lock().unwrap() = Some(Box::new(move |call, _, _| {
        if call == 1 && !failed {
            failed = true;
            return Err(KoshaError::ControlPlane("transient".into()));
        }
        Ok(())
    }));
    let report = wal_indexer::run_wal_indexer_tick(&a);
    assert_eq!(report.errors, 1, "{report:?}");
    assert!(
        a.publication_behind(&ns()),
        "A keeps its rounds unpublished"
    );

    let (b, _) = round_indexer_on(&s3, &shared, &wal);
    let report = wal_indexer::run_wal_indexer_tick(&b);
    assert_eq!(report.errors, 0, "{report:?}");
    drop(b);
    let written: usize = log.iter().map(|(_, w, _)| w.len()).sum();
    let live = live_through(&log, u64::MAX).len() as u64;

    let report = wal_indexer::run_wal_indexer_tick(&a);
    assert_eq!(report.errors, 0, "{report:?}");
    let manifest = committed(&shared);
    let docs: usize = manifest.segments.iter().map(|e| e.doc_count as usize).sum();
    assert_eq!(committed_live(&manifest), live, "live documents");
    assert_eq!(docs, written, "every written document indexed exactly once");
    assert_eq!(manifest.wal_checkpoint, log.last().unwrap().0);
    assert!(!a.publication_behind(&ns()));
}

/// After a fence, a failed pass counts only the rounds its own
/// publications committed, not the ones the committed checkpoint (another
/// writer's) covers.
#[test]
fn a_fenced_pass_counts_only_the_rounds_it_committed() {
    let (wal, _) = round_wal();
    let rounds = tail_rounds(&wal);
    let ends: Vec<u64> = rounds.iter().map(|r| r.last().unwrap().0).collect();
    assert!(ends.len() >= 3, "{ends:?}");
    let origin = kosha_write::wal::WalReader::open(Arc::clone(&wal))
        .unwrap()
        .unwrap()
        .origin()
        .to_owned();
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (state, store) = round_indexer(&shared, &wal);
    state.writer_leases.token(&ns(), &state.controller).unwrap();
    let holder = state.writer_leases.holder().to_owned();
    // Round 2's commit finds the lease taken over by a writer that has
    // committed the whole tail.
    let last = *ends.last().unwrap();
    *store.on_cas.lock().unwrap() = Some(Box::new(move |call, controller, _| {
        if call == 1 {
            let token = controller.writer_lease_token(&ns()).unwrap();
            controller.release_writer_lease(&ns(), &holder, token);
            controller
                .acquire_writer_lease(&ns(), "other-indexer", Duration::from_secs(60))
                .unwrap();
            let manifest = controller.manifest_mut(&ns()).unwrap();
            manifest.version += 1;
            manifest.wal_checkpoint = last;
        }
        Ok(())
    }));
    let error = wal_indexer::index_rounds(
        &state,
        &ns(),
        &origin,
        0,
        wal_indexer::Stages::Serial,
        |round| {
            for next in rounds {
                round(next)?;
            }
            Ok(())
        },
    )
    .unwrap_err();
    assert!(matches!(error.error, KoshaError::Fenced { .. }), "{error}");
    assert_eq!(committed(&shared).wal_checkpoint, last);
    assert_eq!(error.committed, rounds_records(&ends, ends[0], &wal));
}

/// Records a round holds at or below the checkpoint are skipped, and not
/// counted as applied.
#[test]
fn records_a_round_skips_are_not_counted_as_applied() {
    let (wal, _) = round_wal();
    let rounds = tail_rounds(&wal);
    assert!(rounds.len() >= 2);
    let origin = kosha_write::wal::WalReader::open(Arc::clone(&wal))
        .unwrap()
        .unwrap()
        .origin()
        .to_owned();
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (state, _) = round_indexer(&shared, &wal);
    state.writer_leases.token(&ns(), &state.controller).unwrap();
    let pass = |after: u64, round: kosha_write::wal::RecoveredRecords| {
        wal_indexer::index_rounds(
            &state,
            &ns(),
            &origin,
            after,
            wal_indexer::Stages::Serial,
            |f| f(round),
        )
        .unwrap()
    };
    let first = rounds[0].clone();
    let end = first.last().unwrap().0;
    assert_eq!(pass(0, first.clone()), first.len());
    // The first round again, with the second: only the second's records.
    let mut both = first;
    both.extend(rounds[1].iter().cloned());
    assert_eq!(pass(end, both), rounds[1].len());
}

/// A pass after a drop and reload re-indexes from the committed
/// checkpoint in rounds; its first round must not checkpoint past what it
/// applied (the namespace's WAL sequence still stood at the rounds applied
/// before the drop), or the records between are skipped for good. Here A
/// is fenced mid-pipeline with rounds applied past its last commit, the
/// other holder releases without committing, and A indexes again.
#[cfg(feature = "s3")]
#[test]
fn a_pass_after_a_fence_indexes_every_record_past_the_committed_checkpoint() {
    let (wal, log) = round_wal();
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (s3, _bucket) = rounds_s3("rounds-refence-bucket");
    let (a, a_store) = round_indexer_on(&s3, &shared, &wal);
    let holder = a.writer_leases.holder().to_owned();
    *a_store.on_cas.lock().unwrap() = Some(Box::new(move |call, controller, _| {
        if call == 1 {
            let token = controller.writer_lease_token(&ns()).unwrap();
            controller.release_writer_lease(&ns(), &holder, token);
            controller
                .acquire_writer_lease(&ns(), "other-indexer", Duration::from_secs(60))
                .unwrap();
        }
        Ok(())
    }));
    let report = wal_indexer::run_wal_indexer_tick(&a);
    assert_eq!(report.fenced, 1, "{report:?}");
    {
        let mut controller = shared.lock().unwrap();
        let token = controller.writer_lease_token(&ns()).unwrap();
        controller.release_writer_lease(&ns(), "other-indexer", token);
    }
    for _ in 0..3 {
        let report = wal_indexer::run_wal_indexer_tick(&a);
        assert_eq!(report.errors, 0, "{report:?}");
    }
    assert_every_record_committed_once(&shared, &log);
}

/// The overlap drop with a partial overlap and a different round size: A
/// fails its round-2 commit (rounds 2.. applied locally); B, with
/// one-record rounds, commits its first round and then fails; A's next
/// tick drops its state, reloads at B's checkpoint and re-indexes. Round
/// boundaries that differ between the pods (a rolling change of any input
/// of the round size) are what put A's stale WAL sequence past its first
/// new round.
#[cfg(feature = "s3")]
#[test]
fn a_pass_after_an_overlap_drop_indexes_every_record_with_another_round_size() {
    let (wal, log) = round_wal();
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (s3, _bucket) = rounds_s3("rounds-overlap-size-bucket");
    let (a, a_store) = round_indexer_on(&s3, &shared, &wal);
    let mut failed = false;
    *a_store.on_cas.lock().unwrap() = Some(Box::new(move |call, _, _| {
        if call == 1 && !failed {
            failed = true;
            return Err(KoshaError::ControlPlane("transient".into()));
        }
        Ok(())
    }));
    let report = wal_indexer::run_wal_indexer_tick(&a);
    assert_eq!(report.errors, 1, "{report:?}");

    let (b, b_store) = wal_state_with(
        &shared,
        role::Role::Indexer,
        None,
        Some(Arc::clone(&wal)),
        Duration::from_secs(30),
        StateOptions {
            wal_round_bytes: Some(1),
            max_concurrent_flush_writers: Some(1),
            ..Default::default()
        },
    );
    let b = s3.attach(b);
    *b_store.on_cas.lock().unwrap() = Some(Box::new(move |call, _, _| {
        if call >= 1 {
            return Err(KoshaError::ControlPlane("B dies".into()));
        }
        Ok(())
    }));
    let report = wal_indexer::run_wal_indexer_tick(&b);
    assert_eq!(report.errors, 1, "{report:?}");
    drop(b);

    for _ in 0..3 {
        let report = wal_indexer::run_wal_indexer_tick(&a);
        assert_eq!(report.errors, 0, "{report:?}");
    }
    assert_every_record_committed_once(&shared, &log);
}

/// The committed manifest holds every record of `log` exactly once: its
/// checkpoint is the last LSN, every written document is in a segment
/// once, and the live ones are what the log leaves live.
#[cfg(feature = "s3")]
fn assert_every_record_committed_once(
    shared: &Arc<Mutex<kosha_control::Controller>>,
    log: &RoundLog,
) {
    let manifest = committed(shared);
    let docs: usize = manifest.segments.iter().map(|e| e.doc_count as usize).sum();
    let written: usize = log.iter().map(|(_, w, _)| w.len()).sum();
    assert_eq!(manifest.wal_checkpoint, log.last().unwrap().0);
    assert_eq!(docs, written, "every written document indexed exactly once");
    assert_eq!(
        committed_live(&manifest) as usize,
        live_through(log, u64::MAX).len(),
        "live documents"
    );
}

/// Live documents of a committed manifest: segment documents less inline
/// tombstones and deletion vectors.
#[cfg(feature = "s3")]
fn live_after_deletes(manifest: &kosha_core::Manifest) -> u64 {
    u64::from(live_docs(manifest))
        - manifest
            .deletion_vectors
            .values()
            .map(|v| v.count)
            .sum::<u64>()
}

/// One WAL record per id.
#[cfg(feature = "s3")]
fn write_each(ingest: &AppState, ids: &[&str]) {
    for id in ids {
        assert_eq!(status(&write(ingest, &[id])), 200);
    }
    ingest.indexer.sync_wal_frontier().unwrap();
}

/// A pass after a drop and reload that reads only part of the tail must
/// checkpoint only what it applied. The namespace's WAL sequence still
/// stood at the records applied before the drop; recorded as the
/// checkpoint, it skipped the rest for good. Here A commits `a`, its pass
/// over the next four records is fenced at the commit (state dropped,
/// committed manifest reloaded), the other holder releases without
/// committing, and A indexes again two records per pass.
#[cfg(feature = "s3")]
#[test]
fn a_partial_pass_after_a_fence_skips_no_records() {
    use crate::doc_store_fallback_tests::{temp_dir, FakeS3};
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend), "ingest-0").unwrap(),
    );
    let s3 = FakeS3::start(temp_dir("takeover-capped-fence"));
    let ttl = Duration::from_secs(30);
    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        ttl,
    );
    let ingest = s3.attach(ingest);
    let (a, store_a) = wal_state(&shared, role::Role::Indexer, None, Some(wal), ttl);
    let a = s3.attach(a);
    write_each(&ingest, &["a"]);
    let report = wal_indexer::run_wal_indexer_tick(&a);
    assert_eq!(report.errors, 0, "{report:?}");
    write_each(&ingest, &["b", "c", "a", "d"]);
    *store_a.takeover_before_next_cas.lock().unwrap() =
        Some((a.writer_leases.holder().to_owned(), "other".to_owned()));
    let report = wal_indexer::run_wal_indexer_tick(&a);
    assert_eq!(report.fenced, 1, "{report:?}");
    {
        let mut controller = shared.lock().unwrap();
        let token = controller.writer_lease_token(&ns()).unwrap();
        controller.release_writer_lease(&ns(), "other", token);
    }
    *a.wal_tail_cap.lock().unwrap() = Some(2);
    for _ in 0..3 {
        let report = wal_indexer::run_wal_indexer_tick(&a);
        assert_eq!(report.errors, 0, "{report:?}");
    }
    let manifest = committed(&shared);
    assert_eq!(
        committed_docs(&shared),
        5,
        "every written document indexed once"
    );
    assert_eq!(live_after_deletes(&manifest), 4, "live documents");
}

/// The overlap drop, then a pass that reads only part of the tail: A
/// applies six records and its commit fails; B, reading an older copy of
/// the stream (the first three), commits through the third; A drops its
/// state on the overlap, reloads at the third and indexes the rest two
/// records per pass. None may be skipped.
#[cfg(feature = "s3")]
#[test]
fn a_partial_pass_after_an_overlap_drop_skips_no_records() {
    use crate::doc_store_fallback_tests::{temp_dir, FakeS3};
    use kosha_write::object_wal::WalObjectBackend;
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend.clone()), "ingest-0")
            .unwrap(),
    );
    let s3 = FakeS3::start(temp_dir("takeover-capped-overlap"));
    let ttl = Duration::from_secs(30);
    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        ttl,
    );
    let ingest = s3.attach(ingest);
    write_each(&ingest, &["a", "b", "c"]);
    let old = kosha_write::object_wal::MemoryObjectBackend::new();
    for key in backend.list("").unwrap() {
        old.put(&key, &backend.get(&key).unwrap().unwrap()).unwrap();
    }
    write_each(&ingest, &["a", "d", "e"]);
    let (a, store_a) = wal_state(&shared, role::Role::Indexer, None, Some(wal), ttl);
    let a = s3.attach(a);
    store_a
        .fail_next_cas
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let report = wal_indexer::run_wal_indexer_tick(&a);
    assert_eq!(report.errors, 1, "{report:?}");
    let old_wal: Arc<dyn kosha_write::wal::WalStore> =
        Arc::new(kosha_write::object_wal::ObjectWalStore::new(Arc::new(old), "ingest-0").unwrap());
    let (b, _) = wal_state(&shared, role::Role::Indexer, None, Some(old_wal), ttl);
    let b = s3.attach(b);
    let report = wal_indexer::run_wal_indexer_tick(&b);
    assert_eq!(report.errors, 0, "{report:?}");
    assert_eq!(committed_docs(&shared), 3);
    drop(b);
    *a.wal_tail_cap.lock().unwrap() = Some(2);
    for _ in 0..3 {
        let report = wal_indexer::run_wal_indexer_tick(&a);
        assert_eq!(report.errors, 0, "{report:?}");
    }
    let manifest = committed(&shared);
    assert_eq!(
        committed_docs(&shared),
        6,
        "every written document indexed once"
    );
    assert_eq!(live_after_deletes(&manifest), 5, "live documents");
}

/// The ingest pod as the other writer: A's commit fails, then the ingest
/// takes the namespace to delete `a` and commits. A's unpublished copy of
/// `a` must not be published over that delete.
#[cfg(feature = "s3")]
#[test]
fn a_delete_by_the_ingest_after_a_failed_indexer_commit_stays_deleted() {
    use crate::doc_store_fallback_tests::{temp_dir, FakeS3};
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let backend = kosha_write::object_wal::MemoryObjectBackend::new();
    let wal: Arc<dyn kosha_write::wal::WalStore> = Arc::new(
        kosha_write::object_wal::ObjectWalStore::new(Arc::new(backend), "ingest-0").unwrap(),
    );
    let s3 = FakeS3::start(temp_dir("takeover-ingest-delete"));
    let ttl = Duration::from_secs(30);
    let (ingest, _) = wal_state(
        &shared,
        role::Role::Ingest,
        Some(Arc::clone(&wal)),
        None,
        ttl,
    );
    let ingest = s3.attach(ingest);
    let (a, store_a) = wal_state(&shared, role::Role::Indexer, None, Some(wal), ttl);
    let a = s3.attach(a);
    assert_eq!(status(&write(&ingest, &["a", "b"])), 200);
    ingest.indexer.sync_wal_frontier().unwrap();
    store_a
        .fail_next_cas
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let report = wal_indexer::run_wal_indexer_tick(&a);
    assert_eq!(report.errors, 1, "{report:?}");
    let deleted = delete_id(&ingest, "a");
    assert_eq!(status(&deleted), 200, "{deleted}");
    ingest.indexer.sync_wal_frontier().unwrap();
    for _ in 0..3 {
        let report = wal_indexer::run_wal_indexer_tick(&a);
        assert_eq!(report.errors, 0, "{report:?}");
    }
    let manifest = committed(&shared);
    assert_eq!(live_after_deletes(&manifest), 1, "only `b` is live");
    assert_eq!(
        a.indexer.published_version(&ns()),
        a.indexer.manifest_version(&ns())
    );
}

#[path = "delete_gate_tests.rs"]
mod delete_gate_tests;
