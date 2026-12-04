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
}

impl LeasedStore {
    fn new(inner: Arc<Mutex<kosha_control::Controller>>) -> Self {
        Self {
            inner,
            takeover_before_next_cas: Default::default(),
        }
    }
}

impl ControlStore for LeasedStore {
    fn create_namespace(&mut self, id: NamespaceId) -> Result<(), KoshaError> {
        self.inner.lock().unwrap().create_namespace(id)
    }
    fn ensure_namespace(&mut self, id: NamespaceId) {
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
    fn namespace_count(&self) -> usize {
        self.inner.lock().unwrap().namespace_count()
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
        let mut inner = self.inner.lock().unwrap();
        if let Some((old, new)) = self.takeover_before_next_cas.lock().unwrap().take() {
            let current = inner.writer_lease_token(id).unwrap();
            inner.release_writer_lease(id, &old, current);
            inner
                .acquire_writer_lease(id, &new, Duration::from_secs(60))
                .unwrap();
        }
        inner.compare_and_swap_manifest_fenced(id, expected, manifest, token)
    }
}

fn state(
    shared: &Arc<Mutex<kosha_control::Controller>>,
    role: role::Role,
    lease: bool,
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
            writer_lease_ttl: Some(Duration::from_secs(60)),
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
    fn segment_sizes(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
    ) -> HashMap<kosha_core::SegmentId, u64> {
        manifest
            .segments
            .iter()
            .filter_map(|e| {
                let rel = std::path::Path::new(&ns.0).join(&e.segment_id.0);
                Some((
                    e.segment_id.clone(),
                    local_dir_bytes(&self.remote.join(rel))?,
                ))
            })
            .collect()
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
    let opts = compact_options(&indexer, kosha_write::CompactMode::Full, None);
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

/// Publish-wedge §9 (12-03 staging): an indexer compaction whose publish
/// cannot be rebased (the ingest wrote over a document in one of its
/// inputs while it merged) was kept as unpublished local state, so every
/// later pass planned from the same stale base and never published again
/// (`rebase aborted: remote deleted documents in segment …, which this
/// writer compacted away`, repeating with the same expected version). The
/// next pass must drop it, follow the committed manifest and compact that.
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
        // Mid-merge, the ingest rewrites `a`: a new delete in an input.
        on_hydrate: Mutex::new(Some(Box::new(|| {
            assert_eq!(status(&write(&ingest, &["a"])), 200);
            assert_eq!(status(&flush(&ingest)), 200);
            share_deletion_bitmaps(&ingest.data_dir, &indexer.data_dir);
        }))),
    };
    let opts = compact_options(&indexer, kosha_write::CompactMode::Full, None);
    let first = compaction_pass_with(&indexer, &storage, &ns(), opts.clone(), |_| {});
    assert!(
        first
            .as_ref()
            .is_err_and(|e| e.contains("publication failed")),
        "{first:?}"
    );
    assert_eq!(committed(&shared).segments.len(), 3);

    let second = compaction_pass_with(&indexer, &storage, &ns(), opts, |_| {}).unwrap();
    assert!(second.merged, "{second:?}");
    let after = committed(&shared);
    assert_eq!(after.segments.len(), 1, "{:?}", after.segments);
    assert_eq!(committed_docs(&shared), 4);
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
    let opts = compact_options(&indexer, kosha_write::CompactMode::Tiered, None);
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
/// segment must not share a publish with the live group. The ingest
/// overwrites a live input while the live group merges, so that group's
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

    let storage = IngestDirStorage {
        remote: ingest.data_dir.clone(),
        local: indexer.data_dir.clone(),
        requested: Mutex::default(),
        // While the live inputs are hydrated, the ingest overwrites `c`.
        on_hydrate: Mutex::new(Some(Box::new(|| {
            assert_eq!(status(&write(&ingest, &["c"])), 200);
            assert_eq!(status(&flush(&ingest)), 200);
            share_deletion_bitmaps(&ingest.data_dir, &indexer.data_dir);
        }))),
    };
    let opts = compact_options(&indexer, kosha_write::CompactMode::Tiered, None);
    let outcome = compaction_pass_with(&indexer, &storage, &ns(), opts, |_| {});
    assert!(
        outcome
            .as_ref()
            .is_err_and(|e| e.contains("publication failed")),
        "the live group's rebase aborts: {outcome:?}"
    );
    let after = committed(&shared);
    assert!(
        after.segments.iter().all(|e| e.segment_id != dead),
        "the dead segment is still committed: {:?}",
        after.segments
    );
    assert_eq!(after.segments.len(), 3, "{:?}", after.segments);
    assert_eq!(committed_docs(&shared), 5);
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
            ..Default::default()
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
        backend.keys().iter().any(|k| k.ends_with(".bin")),
        "write is durable in the object WAL"
    );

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

    // A second tick sees nothing new to index.
    let second = wal_indexer::run_wal_indexer_tick(&indexer);
    assert_eq!(second.indexed_namespaces, 0);

    // Once ingest refreshes manifests from the control store, it reclaims
    // the WAL object covered by the indexer's published checkpoint.
    ingest.run_manifest_refresh_tick();
    assert!(
        !backend.keys().iter().any(|k| k.ends_with(".bin")),
        "covered WAL objects reclaimed after indexer commit: {:?}",
        backend.keys()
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
        .index_wal_records(&ns(), reader.origin(), &records)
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

/// A WAL object backend whose object PUTs can be slowed down, to hold a
/// split-mode write between its WAL enqueue and its apply.
#[cfg(feature = "s3")]
#[derive(Debug, Clone)]
struct SlowPutBackend {
    inner: kosha_write::object_wal::MemoryObjectBackend,
    delay_ms: Arc<std::sync::atomic::AtomicU64>,
}

#[cfg(feature = "s3")]
impl kosha_write::object_wal::WalObjectBackend for SlowPutBackend {
    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<(), KoshaError> {
        let delay = self.delay_ms.load(std::sync::atomic::Ordering::SeqCst);
        if delay > 0 {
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
        let slow = SlowPutBackend {
            inner: backend.clone(),
            delay_ms: Arc::clone(&delay_ms),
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
            _s3: s3,
            ingest,
            indexer,
            reader,
        }
    }

    fn tick(&self) -> wal_indexer::WalIndexTickReport {
        wal_indexer::run_wal_indexer_tick(&self.indexer)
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
/// its apply when the delete starts (its S3 WAL PUT held for 400 ms). The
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

    f.delay_ms.store(400, std::sync::atomic::Ordering::SeqCst);
    let ingest = Arc::clone(&f.ingest);
    let writer = std::thread::spawn(move || {
        let started = Instant::now();
        (write(&ingest, &["a"]), started.elapsed())
    });
    std::thread::sleep(Duration::from_millis(150));
    f.delay_ms.store(0, std::sync::atomic::Ordering::SeqCst);
    let started = Instant::now();
    let response = delete_id(&f.ingest, "x");
    let delete_took = started.elapsed();
    let (written, write_took) = writer.join().unwrap();
    eprintln!("write took {write_took:?}; delete took {delete_took:?}");
    assert_eq!(status(&written), 200, "{written}");
    assert_eq!(status(&response), 200, "{response}");
    assert!(
        write_took >= Duration::from_millis(400) && delete_took >= Duration::from_millis(150),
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

/// The same through an explicit `POST .../flush`. On main the flush's
/// publication fails first ("segment ... not on local disk": the ingest
/// does not hydrate the indexer's segments it adopted), which
/// fix/split-refresher-adoption (#852) fixes; ignored until that is in.
#[cfg(feature = "s3")]
#[test]
#[ignore = "needs #852 (fix/split-refresher-adoption): the flush's publication fails first"]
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
