//! File-backed persistent [`ControlStore`] for standalone deployments (#984).
//!
//! Wraps [`Controller`] and atomically persists durable control-plane state
//! (namespaces, manifests, retired version floors, aliases, synonym sets,
//! deletion records, and export records) to `{data_dir}/_control/state.json`
//! using temp-file + `fsync` + `rename` on every durable mutation. Ephemeral
//! runtime state (writer leases, pod heartbeats, member registries) is kept
//! strictly in memory so restarts do not fence the standalone node against
//! itself and heartbeats never trigger disk I/O.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use kosha_core::deletion::{
    AckStatus, DeletionFilter, DeletionPosition, DeletionRecord, NewDeletion, PodHeartbeat,
};
use kosha_core::export::{ExportFilter, ExportRecord, ExportUpdate, NewExport};
use kosha_core::{ControlStore, KoshaError, Manifest, NamespaceId, SynonymSet};
use serde::{Deserialize, Serialize};

use crate::deletion::{DeletionLog, DeletionLogSnapshot};
use crate::export::{ExportLog, ExportLogSnapshot};
use crate::Controller;

const STATE_FORMAT_VERSION: u32 = 1;

#[derive(Debug, Serialize, Deserialize)]
struct PersistedState {
    version: u32,
    namespaces: Vec<NamespaceId>,
    manifests: HashMap<NamespaceId, Manifest>,
    #[serde(default)]
    retired: HashMap<NamespaceId, u64>,
    #[serde(default)]
    aliases: BTreeMap<String, BTreeMap<String, BTreeSet<String>>>,
    #[serde(default)]
    synonym_sets: BTreeMap<String, BTreeMap<String, SynonymSet>>,
    #[serde(default)]
    deletions: Option<DeletionLogSnapshot>,
    #[serde(default)]
    exports: Option<ExportLogSnapshot>,
}

/// Local file-backed control store for standalone deployments without
/// `DATABASE_URL` (#984).
pub struct FileControlStore {
    inner: Controller,
    path: PathBuf,
}

impl FileControlStore {
    /// Open or initialize a local control store at `path`.
    ///
    /// If `path` does not exist yet, starts empty and creates parent
    /// directories lazily on the first durable mutation. If `path` exists but
    /// cannot be read or parsed, returns `Err` (fail-closed) rather than
    /// silently wiping persisted namespaces.
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, KoshaError> {
        let path = path.into();
        let inner = match fs::read(&path) {
            Ok(bytes) => {
                let snap: PersistedState = serde_json::from_slice(&bytes).map_err(|e| {
                    KoshaError::Io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("corrupt local control store at {}: {e}", path.display()),
                    ))
                })?;
                if snap.version != STATE_FORMAT_VERSION {
                    return Err(KoshaError::Io(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "unsupported local control store version {} at {} (expected {STATE_FORMAT_VERSION})",
                            snap.version,
                            path.display()
                        ),
                    )));
                }
                restore_controller(snap)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Controller::new(),
            Err(e) => return Err(KoshaError::Io(e)),
        };
        Ok(Self { inner, path })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn persist(&self) -> Result<(), KoshaError> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        let snap = snapshot_controller(&self.inner);
        let bytes = serde_json::to_vec(&snap)?;
        let tmp_name = format!(
            ".{}.tmp.{}",
            self.path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("state.json"),
            std::process::id()
        );
        let tmp_path = self.path.with_file_name(tmp_name);
        {
            let mut f = File::create(&tmp_path)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        fs::rename(&tmp_path, &self.path)?;
        Ok(())
    }
}

fn snapshot_controller(c: &Controller) -> PersistedState {
    let mut aliases: BTreeMap<String, BTreeMap<String, BTreeSet<String>>> = BTreeMap::new();
    for ((tenant, alias), targets) in &c.aliases {
        aliases
            .entry(tenant.clone())
            .or_default()
            .insert(alias.clone(), targets.clone());
    }
    let mut synonym_sets: BTreeMap<String, BTreeMap<String, SynonymSet>> = BTreeMap::new();
    for ((tenant, name), set) in &c.synonym_sets {
        synonym_sets
            .entry(tenant.clone())
            .or_default()
            .insert(name.clone(), set.clone());
    }
    PersistedState {
        version: STATE_FORMAT_VERSION,
        namespaces: c.namespaces.clone(),
        manifests: c.manifests.clone(),
        retired: c.retired.clone(),
        aliases,
        synonym_sets,
        deletions: Some(c.deletions.snapshot()),
        exports: Some(c.exports.snapshot()),
    }
}

fn restore_controller(snap: PersistedState) -> Controller {
    let mut c = Controller::new();
    c.namespaces = snap.namespaces;
    c.manifests = snap.manifests;
    c.retired = snap.retired;
    for (tenant, by_alias) in snap.aliases {
        for (alias, targets) in by_alias {
            c.aliases.insert((tenant.clone(), alias), targets);
        }
    }
    for (tenant, by_name) in snap.synonym_sets {
        for (name, set) in by_name {
            c.synonym_sets.insert((tenant.clone(), name), set);
        }
    }
    if let Some(d) = snap.deletions {
        c.deletions = DeletionLog::from_snapshot(d);
    }
    if let Some(e) = snap.exports {
        c.exports = ExportLog::from_snapshot(e);
    }
    c
}

impl ControlStore for FileControlStore {
    fn create_namespace(&mut self, id: NamespaceId) -> Result<(), KoshaError> {
        self.inner.create_namespace(id)?;
        self.persist()
    }

    fn ensure_namespace(&mut self, id: NamespaceId) {
        let had = self.inner.has_namespace(&id);
        self.inner.ensure_namespace(id);
        if !had {
            if let Err(e) = self.persist() {
                eprintln!(
                    "WARN: local control store persist failed at {}: {e}",
                    self.path.display()
                );
            }
        }
    }

    fn try_ensure_namespace(&mut self, id: NamespaceId) -> Result<bool, KoshaError> {
        let had = self.inner.has_namespace(&id);
        self.inner.ensure_namespace(id);
        if !had {
            self.persist()?;
        }
        Ok(!had)
    }

    fn has_namespace(&self, id: &NamespaceId) -> bool {
        self.inner.has_namespace(id)
    }

    fn manifest(&self, id: &NamespaceId) -> Option<&Manifest> {
        self.inner.manifest(id)
    }

    fn manifest_mut(&mut self, _id: &NamespaceId) -> Option<&mut Manifest> {
        // Same contract as PgStore: direct mutable borrows would bypass persist().
        None
    }

    fn manifest_version(&self, id: &NamespaceId) -> Result<Option<u64>, KoshaError> {
        Ok(self.inner.manifest(id).map(|m| m.version))
    }

    fn manifest_versions(&self) -> Result<Vec<(NamespaceId, u64)>, KoshaError> {
        ControlStore::manifest_versions(&self.inner)
    }

    fn save_manifest(&mut self, id: &NamespaceId, manifest: &Manifest) -> Result<(), KoshaError> {
        self.inner.save_manifest(id, manifest)?;
        self.persist()
    }

    fn compare_and_swap_manifest(
        &mut self,
        id: &NamespaceId,
        expected_version: u64,
        new_manifest: Manifest,
    ) -> Result<(), KoshaError> {
        self.inner
            .compare_and_swap_manifest(id, expected_version, new_manifest)?;
        self.persist()
    }

    fn list_namespaces(&self) -> Vec<NamespaceId> {
        self.inner.list_namespaces().to_vec()
    }

    fn namespace_count(&self) -> usize {
        self.inner.namespace_count()
    }

    fn delete_namespace(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
    ) -> Result<(Manifest, u64), KoshaError> {
        let res = self.inner.delete_namespace(id, retire_at_least)?;
        self.persist()?;
        Ok(res)
    }

    fn remove_namespace(&mut self, id: &NamespaceId) -> Result<Option<Manifest>, KoshaError> {
        let res = self.inner.remove_namespace(id);
        if res.is_some() {
            self.persist()?;
        }
        Ok(res)
    }

    fn retired_version(&self, id: &NamespaceId) -> Result<Option<u64>, KoshaError> {
        ControlStore::retired_version(&self.inner, id)
    }

    fn delete_namespace_recorded(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
        deletion: &NewDeletion,
    ) -> Result<(Manifest, u64, DeletionRecord), KoshaError> {
        let res = self
            .inner
            .delete_namespace_recorded(id, retire_at_least, deletion)?;
        self.persist()?;
        Ok(res)
    }

    fn begin_deletion(
        &mut self,
        deletion: &NewDeletion,
        last_version: u64,
    ) -> Result<DeletionRecord, KoshaError> {
        let rec = self.inner.begin_deletion(deletion, last_version);
        self.persist()?;
        Ok(rec)
    }

    fn record_deletion_attempt(
        &mut self,
        deletion_id: &str,
        objects_deleted: u64,
        error: Option<&str>,
    ) -> Result<DeletionRecord, KoshaError> {
        let rec = self
            .inner
            .record_deletion_attempt(deletion_id, objects_deleted, error)?;
        self.persist()?;
        Ok(rec)
    }

    fn deletion(&self, deletion_id: &str) -> Result<Option<DeletionRecord>, KoshaError> {
        Ok(self.inner.deletion(deletion_id))
    }

    fn deletions(&self, filter: &DeletionFilter) -> Result<Vec<DeletionRecord>, KoshaError> {
        Ok(self.inner.deletions(filter))
    }

    fn deletions_after(
        &self,
        after: Option<&DeletionPosition>,
        limit: u32,
    ) -> Result<Vec<DeletionRecord>, KoshaError> {
        Ok(self.inner.deletions_after(after, limit))
    }

    fn note_deletion_exports(&mut self, deletion_id: &str, count: u64) -> Result<(), KoshaError> {
        ControlStore::note_deletion_exports(&mut self.inner, deletion_id, count)?;
        self.persist()
    }

    fn heartbeat_pod(&mut self, pod: &PodHeartbeat) -> Result<(), KoshaError> {
        ControlStore::heartbeat_pod(&mut self.inner, pod)
    }

    fn acknowledge_deletion(&mut self, deletion_id: &str, pod_id: &str) -> Result<(), KoshaError> {
        ControlStore::acknowledge_deletion(&mut self.inner, deletion_id, pod_id)?;
        self.persist()
    }

    fn deletion_ack_status(
        &self,
        deletion_id: &str,
        live_within_ms: u64,
    ) -> Result<AckStatus, KoshaError> {
        ControlStore::deletion_ack_status(&self.inner, deletion_id, live_within_ms)
    }

    fn finalize_deletion(
        &mut self,
        deletion_id: &str,
        live_within_ms: u64,
    ) -> Result<DeletionRecord, KoshaError> {
        let rec = ControlStore::finalize_deletion(&mut self.inner, deletion_id, live_within_ms)?;
        self.persist()?;
        Ok(rec)
    }

    fn create_export(&mut self, export: &NewExport) -> Result<ExportRecord, KoshaError> {
        let rec = ControlStore::create_export(&mut self.inner, export)?;
        self.persist()?;
        Ok(rec)
    }

    fn export(&self, export_id: &str) -> Result<Option<ExportRecord>, KoshaError> {
        ControlStore::export(&self.inner, export_id)
    }

    fn exports(&self, filter: &ExportFilter) -> Result<Vec<ExportRecord>, KoshaError> {
        ControlStore::exports(&self.inner, filter)
    }

    fn update_export(
        &mut self,
        export_id: &str,
        update: &ExportUpdate,
    ) -> Result<Option<ExportRecord>, KoshaError> {
        let rec = ControlStore::update_export(&mut self.inner, export_id, update)?;
        if rec.is_some() {
            self.persist()?;
        }
        Ok(rec)
    }

    fn claim_export(
        &mut self,
        export_id: &str,
        holder: &str,
        stale_after_ms: u64,
    ) -> Result<Option<ExportRecord>, KoshaError> {
        let rec = ControlStore::claim_export(&mut self.inner, export_id, holder, stale_after_ms)?;
        if rec.is_some() {
            self.persist()?;
        }
        Ok(rec)
    }

    fn delete_exports(&mut self, export_ids: &[String]) -> Result<u64, KoshaError> {
        let n = ControlStore::delete_exports(&mut self.inner, export_ids)?;
        if n > 0 {
            self.persist()?;
        }
        Ok(n)
    }

    fn list_aliases(&self, tenant: &str) -> Result<BTreeMap<String, Vec<String>>, KoshaError> {
        Ok(self.inner.list_aliases(tenant))
    }

    fn add_alias(&mut self, tenant: &str, alias: &str, namespace: &str) -> Result<(), KoshaError> {
        self.inner.add_alias(tenant, alias, namespace);
        self.persist()
    }

    fn remove_alias(
        &mut self,
        tenant: &str,
        alias: &str,
        namespace: &str,
    ) -> Result<bool, KoshaError> {
        let removed = self.inner.remove_alias(tenant, alias, namespace);
        if removed {
            self.persist()?;
        }
        Ok(removed)
    }

    fn remove_aliases_for_namespace(
        &mut self,
        tenant: &str,
        namespace: &str,
    ) -> Result<(), KoshaError> {
        self.inner.remove_aliases_for_namespace(tenant, namespace);
        self.persist()
    }

    fn put_synonym_set(
        &mut self,
        tenant: &str,
        name: &str,
        rules: Vec<String>,
    ) -> Result<SynonymSet, KoshaError> {
        let set = self.inner.put_synonym_set(tenant, name, rules)?;
        self.persist()?;
        Ok(set)
    }

    fn get_synonym_set(&self, tenant: &str, name: &str) -> Result<Option<SynonymSet>, KoshaError> {
        Ok(self.inner.get_synonym_set(tenant, name))
    }

    fn list_synonym_sets(
        &self,
        tenant: &str,
        prefix: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<kosha_core::SynonymSetSummary>, bool), KoshaError> {
        Ok(self.inner.list_synonym_sets(tenant, prefix, after, limit))
    }

    fn delete_synonym_set(&mut self, tenant: &str, name: &str) -> Result<bool, KoshaError> {
        let deleted = self.inner.delete_synonym_set(tenant, name);
        if deleted {
            self.persist()?;
        }
        Ok(deleted)
    }

    fn delete_tenant_synonym_sets(&mut self, tenant: &str) -> Result<u64, KoshaError> {
        let deleted = self.inner.delete_tenant_synonym_sets(tenant);
        if deleted > 0 {
            self.persist()?;
        }
        Ok(deleted)
    }

    fn acquire_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        ttl: Duration,
    ) -> Result<Option<u64>, KoshaError> {
        Ok(self.inner.acquire_writer_lease(id, holder, ttl))
    }

    fn acquire_writer_lease_with_address(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        holder_address: Option<&str>,
        ttl: Duration,
    ) -> Result<Option<u64>, KoshaError> {
        Ok(self
            .inner
            .acquire_writer_lease_with_address(id, holder, holder_address, ttl))
    }

    fn writer_lease_info(
        &self,
        id: &NamespaceId,
    ) -> Result<Option<kosha_core::WriterLeaseInfo>, KoshaError> {
        Ok(self.inner.writer_lease_info(id))
    }

    fn heartbeat_ingest_member(
        &mut self,
        member: &kosha_core::IngestMember,
        ttl: Duration,
    ) -> Result<(), KoshaError> {
        self.inner.heartbeat_ingest_member(member, ttl);
        Ok(())
    }

    fn list_live_ingest_members(&self) -> Result<Vec<kosha_core::IngestMember>, KoshaError> {
        Ok(self.inner.list_live_ingest_members())
    }

    fn remove_ingest_member(&mut self, member_id: &str) -> Result<(), KoshaError> {
        self.inner.remove_ingest_member(member_id);
        Ok(())
    }

    fn heartbeat_pinned_member(
        &mut self,
        member: &kosha_core::PinnedMember,
        ttl: Duration,
    ) -> Result<(), KoshaError> {
        self.inner.heartbeat_pinned_member(member, ttl);
        Ok(())
    }

    fn list_live_pinned_members(&self) -> Result<Vec<kosha_core::PinnedMember>, KoshaError> {
        Ok(self.inner.list_live_pinned_members())
    }

    fn remove_pinned_member(&mut self, member_id: &str) -> Result<(), KoshaError> {
        self.inner.remove_pinned_member(member_id);
        Ok(())
    }

    fn upsert_pinned_replica_state(
        &mut self,
        state: &kosha_core::PinnedReplicaState,
    ) -> Result<(), KoshaError> {
        self.inner.upsert_pinned_replica_state(state);
        Ok(())
    }

    fn remove_pinned_replica_state(
        &mut self,
        namespace: &str,
        member_id: &str,
    ) -> Result<(), KoshaError> {
        self.inner.remove_pinned_replica_state(namespace, member_id);
        Ok(())
    }

    fn list_pinned_replica_states(
        &self,
        namespace: &str,
    ) -> Result<Vec<kosha_core::PinnedReplicaState>, KoshaError> {
        Ok(self.inner.list_pinned_replica_states(namespace))
    }

    fn renew_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
        ttl: Duration,
    ) -> Result<bool, KoshaError> {
        Ok(self.inner.renew_writer_lease(id, holder, token, ttl))
    }

    fn release_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
    ) -> Result<(), KoshaError> {
        self.inner.release_writer_lease(id, holder, token);
        Ok(())
    }

    fn compare_and_swap_manifest_fenced(
        &mut self,
        id: &NamespaceId,
        expected_version: u64,
        new_manifest: Manifest,
        token: Option<u64>,
    ) -> Result<(), KoshaError> {
        self.inner
            .compare_and_swap_manifest_fenced(id, expected_version, new_manifest, token)?;
        self.persist()
    }

    fn compare_and_swap_manifests_batch(
        &mut self,
        ops: Vec<kosha_core::ManifestCasOp>,
    ) -> Result<(), KoshaError> {
        self.inner.compare_and_swap_manifests_batch(ops)?;
        self.persist()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_core::ManifestEntry;

    fn temp_state_path(name: &str) -> (PathBuf, PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "kosha-file-control-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let path = dir.join("_control").join("state.json");
        (dir, path)
    }

    #[test]
    fn persists_namespaces_manifests_retired_aliases_and_synonyms_across_reopen() {
        let (dir, path) = temp_state_path("roundtrip");
        {
            let mut store = FileControlStore::open(&path).unwrap();
            let ns = NamespaceId("dev/legal".into());
            store.create_namespace(ns.clone()).unwrap();
            let mut m = Manifest::empty(1);
            m.segments.push(ManifestEntry::new(
                kosha_core::SegmentId("seg-001".into()),
                42,
            ));
            store.compare_and_swap_manifest(&ns, 0, m).unwrap();
            store.add_alias("dev", "active", "legal").unwrap();
            store
                .put_synonym_set("dev", "law", vec!["attorney, lawyer".into()])
                .unwrap();

            // Create and delete another namespace so `retired` version floor is persisted.
            let doomed = NamespaceId("dev/doomed".into());
            store.create_namespace(doomed.clone()).unwrap();
            store.delete_namespace(&doomed, 5).unwrap();

            // Ephemeral writer lease must NOT survive reopen.
            assert!(store
                .acquire_writer_lease(&ns, "holder-1", Duration::from_secs(60))
                .unwrap()
                .is_some());
        }

        // Reopen fresh from disk.
        let store = FileControlStore::open(&path).unwrap();
        let ns = NamespaceId("dev/legal".into());
        assert!(store.has_namespace(&ns));
        let m = store.manifest(&ns).unwrap();
        assert_eq!(m.version, 1);
        assert_eq!(m.segments.len(), 1);
        assert_eq!(m.segments[0].segment_id.0, "seg-001");
        assert_eq!(
            store.list_aliases("dev").unwrap().get("active"),
            Some(&vec!["legal".to_string()])
        );
        assert!(store.get_synonym_set("dev", "law").unwrap().is_some());
        assert_eq!(
            store
                .retired_version(&NamespaceId("dev/doomed".into()))
                .unwrap(),
            Some(5)
        );
        assert!(store.writer_lease_info(&ns).unwrap().is_none());

        // No leftover tmp files.
        let control_entries: Vec<_> = fs::read_dir(path.parent().unwrap())
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(control_entries, vec!["state.json"]);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_state_file_fails_closed() {
        let (dir, path) = temp_state_path("corrupt");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"{not valid json").unwrap();
        let err = FileControlStore::open(&path).err().unwrap();
        assert!(matches!(err, KoshaError::Io(_)), "got: {err:?}");
        let _ = fs::remove_dir_all(&dir);
    }
}
