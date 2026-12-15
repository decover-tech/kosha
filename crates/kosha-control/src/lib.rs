//! Control plane (DESIGN.md §5 and §6.3, implementation plan Epic 6): the
//! namespace/schema registry and the manifest pointer store backing
//! compare-and-swap manifest publishes.
//!
//! In-memory (`Controller`) is the default; Postgres (`PgStore`) is used in
//! production via the `postgres` feature and a `DATABASE_URL` env var.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

use kosha_core::deletion::{
    AckStatus, DeletionFilter, DeletionPosition, DeletionRecord, NewDeletion, PodHeartbeat,
};
use kosha_core::export::{ExportFilter, ExportRecord, ExportUpdate, NewExport};
use kosha_core::{ControlStore, KoshaError, Manifest, NamespaceId};

mod deletion;
mod export;
mod file_store;
pub use file_store::FileControlStore;

mod namespace_rename;
pub use namespace_rename::{rekey_manifest_references, NamespaceRename, RenameOutcome};

/// Sign-up, sessions, identities and SSO for the console (#345 part 2).
pub mod identity;
#[cfg(feature = "postgres")]
mod identity_pg;
pub mod orgs;

pub mod api_keys;
#[cfg(feature = "postgres")]
mod orgs_pg;
pub use api_keys::{hash_api_key, ApiKeyRecord, KeyAuthority, NewApiKey, Scope, Scopes};

#[cfg(feature = "postgres")]
mod api_key_store;

#[cfg(feature = "postgres")]
pub use api_key_store::{
    CredentialError, IssuedApiKey, LockoutGuard, OperatorCredentials, RotatedApiKey, ScrubStatus,
};

#[cfg(feature = "postgres")]
pub mod pg_pool;

#[cfg(feature = "postgres")]
mod postgres;

#[cfg(feature = "postgres")]
pub use postgres::{unusable_relations_warning, PgStore, UNUSABLE_RELATIONS_SQL};

#[cfg(feature = "postgres")]
mod hydration_lease;

#[cfg(feature = "postgres")]
pub use hydration_lease::{HydrationLease, HydrationLeaseStore};

/// The layout learner's evidence, state and rewrite throttle (G2/G3 phase C).
pub mod layout_evidence;

pub mod billing;
pub mod billing_ledger;
pub mod dunning;
pub mod stripe_webhook;
pub mod usage;

#[cfg(feature = "postgres")]
mod writer_lease;

#[cfg(feature = "postgres")]
pub use writer_lease::PgWriterLeaseStore;

/// In-memory namespace registry and manifest store.
///
/// Tracks namespaces and their current segment manifests. Not internally
/// synchronized — the server guards it with a `Mutex`.
pub struct Controller {
    /// Maps namespace ID → current manifest.
    manifests: HashMap<NamespaceId, Manifest>,
    /// Track which namespaces have been created.
    namespaces: Vec<NamespaceId>,
    /// Deleted namespaces → the highest manifest version they reached. A
    /// re-created namespace continues above it (see
    /// [`ControlStore::delete_namespace`]).
    retired: HashMap<NamespaceId, u64>,
    /// Writer leases (#254), the in-memory twin of `kosha.writer_leases`.
    /// Rows are never removed: a released lease only expires, keeping its
    /// token for the next holder to exceed.
    writer_leases: HashMap<NamespaceId, WriterLease>,
    /// Live ingest members (sharding v2 P2-1), the in-memory twin of
    /// `kosha.ingest_members`.
    ingest_members: HashMap<String, (kosha_core::IngestMember, Instant)>,
    /// Live pinned query pool members (#808), the in-memory twin of
    /// `kosha.pinned_members`.
    pinned_members: HashMap<String, (kosha_core::PinnedMember, Instant)>,
    /// Per-replica readiness state of pinned namespaces (#808), the in-memory
    /// twin of `kosha.pinned_replica_state`: `(namespace, member_id) -> state`.
    pinned_replica_states: BTreeMap<(String, String), kosha_core::PinnedReplicaState>,
    /// Deletion records (#347), the in-memory twin of
    /// `kosha.deletion_records`.
    deletions: deletion::DeletionLog,
    /// Export jobs (#347), the in-memory twin of `kosha.exports`.
    exports: export::ExportLog,
    /// Tenant-scoped namespace aliases (#707), the in-memory twin of
    /// `kosha.namespace_aliases`: `(tenant, alias) -> {tenant-relative ns}`.
    aliases: HashMap<(String, String), BTreeSet<String>>,
    /// Tenant-scoped synonym sets (#947), the in-memory twin of
    /// `kosha.synonym_sets`: `(tenant, set_name) -> SynonymSet`.
    synonym_sets: BTreeMap<(String, String), kosha_core::SynonymSet>,
}

/// One namespace's writer lease.
#[derive(Debug, Clone)]
struct WriterLease {
    holder: String,
    holder_address: Option<String>,
    token: u64,
    expires_at: Instant,
}

fn empty_manifest(version: u64) -> Manifest {
    Manifest::empty(version)
}

impl Controller {
    pub fn new() -> Self {
        Self {
            manifests: HashMap::new(),
            namespaces: Vec::new(),
            retired: HashMap::new(),
            writer_leases: HashMap::new(),
            ingest_members: HashMap::new(),
            pinned_members: HashMap::new(),
            pinned_replica_states: BTreeMap::new(),
            deletions: deletion::DeletionLog::default(),
            exports: export::ExportLog::default(),
            aliases: HashMap::new(),
            synonym_sets: BTreeMap::new(),
        }
    }

    /// The version a new incarnation of `id` starts at.
    fn initial_version(&self, id: &NamespaceId) -> u64 {
        kosha_core::initial_manifest_version(self.retired.get(id).copied())
    }

    /// Create a new namespace. `NamespaceExists` if it already exists.
    pub fn create_namespace(&mut self, id: NamespaceId) -> Result<(), KoshaError> {
        if self.namespaces.contains(&id) {
            return Err(KoshaError::NamespaceExists(id));
        }
        self.ensure_namespace(id);
        Ok(())
    }

    /// Ensure a namespace exists, creating it if necessary.
    pub fn ensure_namespace(&mut self, id: NamespaceId) {
        if !self.namespaces.contains(&id) {
            let version = self.initial_version(&id);
            self.namespaces.push(id.clone());
            self.manifests.insert(id, empty_manifest(version));
        }
    }

    pub fn list_aliases(&self, tenant: &str) -> BTreeMap<String, Vec<String>> {
        let mut out = BTreeMap::new();
        for ((t, alias), targets) in &self.aliases {
            if t == tenant && !targets.is_empty() {
                out.insert(alias.clone(), targets.iter().cloned().collect());
            }
        }
        out
    }

    pub fn add_alias(&mut self, tenant: &str, alias: &str, namespace: &str) {
        self.aliases
            .entry((tenant.to_string(), alias.to_string()))
            .or_default()
            .insert(namespace.to_string());
    }

    pub fn remove_alias(&mut self, tenant: &str, alias: &str, namespace: &str) -> bool {
        let key = (tenant.to_string(), alias.to_string());
        let removed = self
            .aliases
            .get_mut(&key)
            .is_some_and(|targets| targets.remove(namespace));
        if self.aliases.get(&key).is_some_and(BTreeSet::is_empty) {
            self.aliases.remove(&key);
        }
        removed
    }

    pub fn remove_aliases_for_namespace(&mut self, tenant: &str, namespace: &str) {
        let mut empty_keys = Vec::new();
        for ((t, alias), targets) in &mut self.aliases {
            if t == tenant {
                targets.remove(namespace);
                if targets.is_empty() {
                    empty_keys.push((t.clone(), alias.clone()));
                }
            }
        }
        for key in empty_keys {
            self.aliases.remove(&key);
        }
    }

    pub fn put_synonym_set(
        &mut self,
        tenant: &str,
        name: &str,
        rules: Vec<String>,
    ) -> Result<kosha_core::SynonymSet, KoshaError> {
        kosha_core::synonyms::validate_synonym_set_name(name).map_err(KoshaError::InvalidQuery)?;
        let (normalized, rule_count) = kosha_core::synonyms::validate_and_normalize_rules(&rules)
            .map_err(KoshaError::InvalidQuery)?;
        let key = (tenant.to_string(), name.to_string());
        if !self.synonym_sets.contains_key(&key) {
            let existing_count = self
                .synonym_sets
                .range((tenant.to_string(), String::new())..)
                .take_while(|((t, _), _)| t == tenant)
                .count();
            if existing_count >= kosha_core::MAX_SYNONYM_SETS_PER_TENANT {
                return Err(KoshaError::InvalidQuery(format!(
                    "tenant has reached the maximum of {} synonym sets",
                    kosha_core::MAX_SYNONYM_SETS_PER_TENANT
                )));
            }
        }
        let revision = kosha_core::synonyms::synonym_set_revision(&normalized);
        let updated_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        let set = kosha_core::SynonymSet {
            name: name.to_string(),
            rules: normalized,
            rule_count,
            revision,
            updated_at_ms,
        };
        self.synonym_sets.insert(key, set.clone());
        Ok(set)
    }

    pub fn get_synonym_set(&self, tenant: &str, name: &str) -> Option<kosha_core::SynonymSet> {
        self.synonym_sets
            .get(&(tenant.to_string(), name.to_string()))
            .cloned()
    }

    pub fn list_synonym_sets(
        &self,
        tenant: &str,
        prefix: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> (Vec<kosha_core::SynonymSetSummary>, bool) {
        let cap = limit.clamp(1, kosha_core::MAX_SYNONYM_LIST_LIMIT);
        let start_name = match (prefix, after) {
            (Some(p), Some(a)) => {
                if a > p {
                    a.to_string()
                } else {
                    p.to_string()
                }
            }
            (Some(p), None) => p.to_string(),
            (None, Some(a)) => a.to_string(),
            (None, None) => String::new(),
        };
        let mut page = Vec::new();
        let mut has_more = false;
        for ((t, name), set) in self.synonym_sets.range((tenant.to_string(), start_name)..) {
            if t != tenant {
                break;
            }
            if let Some(a) = after {
                if name.as_str() <= a {
                    continue;
                }
            }
            if let Some(p) = prefix {
                if !name.starts_with(p) {
                    break;
                }
            }
            if page.len() == cap {
                has_more = true;
                break;
            }
            page.push(kosha_core::SynonymSetSummary::from(set));
        }
        (page, has_more)
    }

    pub fn delete_synonym_set(&mut self, tenant: &str, name: &str) -> bool {
        self.synonym_sets
            .remove(&(tenant.to_string(), name.to_string()))
            .is_some()
    }

    pub fn delete_tenant_synonym_sets(&mut self, tenant: &str) -> u64 {
        let keys: Vec<(String, String)> = self
            .synonym_sets
            .range((tenant.to_string(), String::new())..)
            .take_while(|((t, _), _)| t == tenant)
            .map(|(k, _)| k.clone())
            .collect();
        let count = keys.len() as u64;
        for key in keys {
            self.synonym_sets.remove(&key);
        }
        count
    }

    /// Delete a namespace, keeping its retired version. See
    /// [`ControlStore::delete_namespace`].
    pub fn delete_namespace(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
    ) -> Result<(Manifest, u64), KoshaError> {
        let Some(at) = self.namespaces.iter().position(|ns| ns == id) else {
            return Err(KoshaError::NamespaceNotFound(id.clone()));
        };
        self.namespaces.remove(at);
        if let Some((tenant, ns)) = id.0.split_once('/') {
            self.remove_aliases_for_namespace(tenant, ns);
        }
        if let Some(lease) = self.writer_leases.get_mut(id) {
            lease.holder.clear();
            lease.holder_address = None;
            lease.token += 1;
            lease.expires_at = Instant::now();
        }
        let manifest = self
            .manifests
            .remove(id)
            .unwrap_or_else(|| empty_manifest(0));
        let retired = self
            .retired
            .get(id)
            .copied()
            .unwrap_or(0)
            .max(manifest.version)
            .max(retire_at_least);
        self.retired.insert(id.clone(), retired);
        Ok((manifest, retired))
    }

    /// See [`ControlStore::delete_namespace_recorded`].
    pub fn delete_namespace_recorded(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
        deletion: &NewDeletion,
    ) -> Result<(Manifest, u64, DeletionRecord), KoshaError> {
        let (manifest, retired) = self.delete_namespace(id, retire_at_least)?;
        let record = self.deletions.begin(deletion, retired);
        Ok((manifest, retired, record))
    }

    /// See [`ControlStore::begin_deletion`].
    pub fn begin_deletion(&mut self, deletion: &NewDeletion, last_version: u64) -> DeletionRecord {
        self.deletions.begin(deletion, last_version)
    }

    /// See [`ControlStore::record_deletion_attempt`].
    pub fn record_deletion_attempt(
        &mut self,
        deletion_id: &str,
        objects_deleted: u64,
        error: Option<&str>,
    ) -> Result<DeletionRecord, KoshaError> {
        self.deletions
            .record_attempt(deletion_id, objects_deleted, error)
    }

    /// See [`ControlStore::deletion`].
    pub fn deletion(&self, deletion_id: &str) -> Option<DeletionRecord> {
        self.deletions.get(deletion_id)
    }

    /// See [`ControlStore::deletions`].
    pub fn deletions(&self, filter: &DeletionFilter) -> Vec<DeletionRecord> {
        self.deletions.list(filter)
    }

    /// See [`ControlStore::deletions_after`].
    pub fn deletions_after(
        &self,
        after: Option<&DeletionPosition>,
        limit: u32,
    ) -> Vec<DeletionRecord> {
        self.deletions.list_after(after, limit)
    }

    /// Check if a namespace exists.
    pub fn has_namespace(&self, id: &NamespaceId) -> bool {
        self.namespaces.contains(id)
    }

    /// Get the current manifest for a namespace.
    pub fn manifest(&self, id: &NamespaceId) -> Option<&Manifest> {
        self.manifests.get(id)
    }

    /// Get a mutable reference to the manifest for a namespace.
    pub fn manifest_mut(&mut self, id: &NamespaceId) -> Option<&mut Manifest> {
        self.manifests.get_mut(id)
    }

    /// Persist a manifest for a namespace (upsert, last-write-wins).
    /// Registers the namespace if it wasn't already known.
    pub fn save_manifest(
        &mut self,
        id: &NamespaceId,
        manifest: &Manifest,
    ) -> Result<(), KoshaError> {
        if !self.namespaces.contains(id) {
            self.namespaces.push(id.clone());
        }
        self.manifests.insert(id.clone(), manifest.clone());
        Ok(())
    }

    /// Atomically update the manifest for a namespace (compare-and-swap style).
    ///
    /// Returns an error if the manifest version doesn't match, indicating a
    /// concurrent modification.
    pub fn compare_and_swap_manifest(
        &mut self,
        id: &NamespaceId,
        expected_version: u64,
        new_manifest: Manifest,
    ) -> Result<(), KoshaError> {
        // A missing namespace is bootstrapped by a writer that knows
        // nothing (expected 0) or one that knows the version a re-created
        // namespace starts at. A bootstrap at a retired namespace's initial
        // version with expected 0 then conflicts, and the writer rebases
        // onto the empty manifest.
        if !self.manifests.contains_key(id)
            && (expected_version == 0 || expected_version == self.initial_version(id))
        {
            self.ensure_namespace(id.clone());
        }
        let current = self
            .manifests
            .get_mut(id)
            .ok_or_else(|| KoshaError::ManifestConflict {
                namespace: id.clone(),
                expected: expected_version,
                actual: None,
            })?;
        if current.same_contents(&new_manifest) {
            return Ok(());
        }
        if current.version != expected_version || new_manifest.version <= expected_version {
            return Err(KoshaError::ManifestConflict {
                namespace: id.clone(),
                expected: expected_version,
                actual: Some(current.version),
            });
        }

        *current = new_manifest;
        Ok(())
    }

    /// See [`ControlStore::acquire_writer_lease`].
    pub fn acquire_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        ttl: Duration,
    ) -> Option<u64> {
        self.acquire_writer_lease_with_address(id, holder, None, ttl)
    }

    /// See [`ControlStore::acquire_writer_lease_with_address`].
    pub fn acquire_writer_lease_with_address(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        holder_address: Option<&str>,
        ttl: Duration,
    ) -> Option<u64> {
        let now = Instant::now();
        match self.writer_leases.get_mut(id) {
            Some(lease) if lease.holder == holder => {
                lease.expires_at = now + ttl;
                if holder_address.is_some() {
                    lease.holder_address = holder_address.map(str::to_owned);
                }
                Some(lease.token)
            }
            Some(lease) if lease.expires_at > now => None,
            Some(lease) => {
                lease.holder = holder.to_owned();
                lease.holder_address = holder_address.map(str::to_owned);
                lease.token += 1;
                lease.expires_at = now + ttl;
                Some(lease.token)
            }
            None => {
                self.writer_leases.insert(
                    id.clone(),
                    WriterLease {
                        holder: holder.to_owned(),
                        holder_address: holder_address.map(str::to_owned),
                        token: 1,
                        expires_at: now + ttl,
                    },
                );
                Some(1)
            }
        }
    }

    /// See [`ControlStore::writer_lease_info`].
    pub fn writer_lease_info(&self, id: &NamespaceId) -> Option<kosha_core::WriterLeaseInfo> {
        let now = Instant::now();
        let lease = self.writer_leases.get(id)?;
        (lease.expires_at > now).then(|| kosha_core::WriterLeaseInfo {
            holder: lease.holder.clone(),
            holder_address: lease.holder_address.clone(),
            token: lease.token,
        })
    }

    /// See [`ControlStore::heartbeat_ingest_member`].
    pub fn heartbeat_ingest_member(&mut self, member: &kosha_core::IngestMember, ttl: Duration) {
        self.ingest_members.insert(
            member.member_id.clone(),
            (member.clone(), Instant::now() + ttl),
        );
    }

    /// See [`ControlStore::list_live_ingest_members`].
    pub fn list_live_ingest_members(&self) -> Vec<kosha_core::IngestMember> {
        let now = Instant::now();
        let mut live: Vec<kosha_core::IngestMember> = self
            .ingest_members
            .values()
            .filter(|(_, exp)| *exp > now)
            .map(|(m, _)| m.clone())
            .collect();
        live.sort_by(|a, b| a.member_id.cmp(&b.member_id));
        live
    }

    /// See [`ControlStore::remove_ingest_member`].
    pub fn remove_ingest_member(&mut self, member_id: &str) {
        self.ingest_members.remove(member_id);
    }

    /// See [`ControlStore::heartbeat_pinned_member`].
    pub fn heartbeat_pinned_member(&mut self, member: &kosha_core::PinnedMember, ttl: Duration) {
        self.pinned_members.insert(
            member.member_id.clone(),
            (member.clone(), Instant::now() + ttl),
        );
    }

    /// See [`ControlStore::list_live_pinned_members`].
    pub fn list_live_pinned_members(&self) -> Vec<kosha_core::PinnedMember> {
        let now = Instant::now();
        let mut live: Vec<kosha_core::PinnedMember> = self
            .pinned_members
            .values()
            .filter(|(_, exp)| *exp > now)
            .map(|(m, _)| m.clone())
            .collect();
        live.sort_by(|a, b| a.member_id.cmp(&b.member_id));
        live
    }

    /// See [`ControlStore::remove_pinned_member`].
    pub fn remove_pinned_member(&mut self, member_id: &str) {
        self.pinned_members.remove(member_id);
        self.pinned_replica_states
            .retain(|(_, m), _| m != member_id);
    }

    /// See [`ControlStore::upsert_pinned_replica_state`].
    pub fn upsert_pinned_replica_state(&mut self, state: &kosha_core::PinnedReplicaState) {
        self.pinned_replica_states.insert(
            (state.namespace.clone(), state.member_id.clone()),
            state.clone(),
        );
    }

    /// See [`ControlStore::remove_pinned_replica_state`].
    pub fn remove_pinned_replica_state(&mut self, namespace: &str, member_id: &str) {
        self.pinned_replica_states
            .remove(&(namespace.to_string(), member_id.to_string()));
    }

    /// See [`ControlStore::list_pinned_replica_states`].
    pub fn list_pinned_replica_states(
        &self,
        namespace: &str,
    ) -> Vec<kosha_core::PinnedReplicaState> {
        self.pinned_replica_states
            .iter()
            .filter(|((ns, _), _)| ns == namespace)
            .map(|(_, s)| s.clone())
            .collect()
    }

    /// See [`ControlStore::renew_writer_lease`].
    pub fn renew_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
        ttl: Duration,
    ) -> bool {
        match self.writer_leases.get_mut(id) {
            Some(lease) if lease.holder == holder && lease.token == token => {
                lease.expires_at = Instant::now() + ttl;
                true
            }
            _ => false,
        }
    }

    /// See [`ControlStore::release_writer_lease`].
    pub fn release_writer_lease(&mut self, id: &NamespaceId, holder: &str, token: u64) {
        if let Some(lease) = self.writer_leases.get_mut(id) {
            if lease.holder == holder && lease.token == token {
                lease.expires_at = Instant::now();
            }
        }
    }

    /// The current lease token on `id`, if any writer ever took one.
    pub fn writer_lease_token(&self, id: &NamespaceId) -> Option<u64> {
        self.writer_leases.get(id).map(|lease| lease.token)
    }

    /// See [`ControlStore::compare_and_swap_manifest_fenced`].
    pub fn compare_and_swap_manifest_fenced(
        &mut self,
        id: &NamespaceId,
        expected_version: u64,
        new_manifest: Manifest,
        token: Option<u64>,
    ) -> Result<(), KoshaError> {
        if let (Some(token), Some(current)) = (token, self.writer_lease_token(id)) {
            if token != current {
                return Err(KoshaError::Fenced {
                    namespace: id.clone(),
                    token,
                    current,
                });
            }
        }
        self.compare_and_swap_manifest(id, expected_version, new_manifest)
    }

    /// See [`ControlStore::compare_and_swap_manifests_batch`].
    /// Validates every op's fencing token and expected version before mutating
    /// any row, guaranteeing all-or-nothing atomicity.
    pub fn compare_and_swap_manifests_batch(
        &mut self,
        ops: Vec<kosha_core::ManifestCasOp>,
    ) -> Result<(), KoshaError> {
        let mut seen = std::collections::HashSet::with_capacity(ops.len());
        for op in &ops {
            if !seen.insert(&op.namespace) {
                return Err(KoshaError::InvalidQuery(format!(
                    "duplicate namespace '{}' in batch manifest CAS",
                    op.namespace.0
                )));
            }
            if let (Some(token), Some(current)) = (op.token, self.writer_lease_token(&op.namespace))
            {
                if token != current {
                    return Err(KoshaError::Fenced {
                        namespace: op.namespace.clone(),
                        token,
                        current,
                    });
                }
            }
            match self.manifests.get(&op.namespace) {
                Some(current) => {
                    if current.same_contents(&op.new_manifest) {
                        continue;
                    }
                    if current.version != op.expected_version
                        || op.new_manifest.version <= op.expected_version
                    {
                        return Err(KoshaError::ManifestConflict {
                            namespace: op.namespace.clone(),
                            expected: op.expected_version,
                            actual: Some(current.version),
                        });
                    }
                }
                None => {
                    let initial = self.initial_version(&op.namespace);
                    if op.expected_version != initial || op.new_manifest.version <= initial {
                        return Err(KoshaError::ManifestConflict {
                            namespace: op.namespace.clone(),
                            expected: op.expected_version,
                            actual: (initial > 0).then_some(initial),
                        });
                    }
                }
            }
        }
        for op in ops {
            if !self.manifests.contains_key(&op.namespace) {
                self.ensure_namespace(op.namespace.clone());
            }
            if let Some(current) = self.manifests.get_mut(&op.namespace) {
                if !current.same_contents(&op.new_manifest) {
                    *current = op.new_manifest;
                }
            }
        }
        Ok(())
    }

    /// Remove a namespace and its manifest; `None` if it did not exist.
    pub fn remove_namespace(&mut self, id: &NamespaceId) -> Option<Manifest> {
        let at = self.namespaces.iter().position(|ns| ns == id)?;
        self.namespaces.remove(at);
        Some(self.manifests.remove(id).unwrap_or_else(|| Manifest {
            version: 0,
            segments: Vec::new(),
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
        }))
    }

    /// List all registered namespaces.
    pub fn list_namespaces(&self) -> &[NamespaceId] {
        &self.namespaces
    }

    /// Return the total number of namespaces.
    pub fn namespace_count(&self) -> usize {
        self.namespaces.len()
    }
}

impl Default for Controller {
    fn default() -> Self {
        Self::new()
    }
}

impl ControlStore for Controller {
    fn create_namespace(&mut self, id: NamespaceId) -> Result<(), KoshaError> {
        self.create_namespace(id)
    }
    fn ensure_namespace(&mut self, id: NamespaceId) {
        self.ensure_namespace(id)
    }
    fn has_namespace(&self, id: &NamespaceId) -> bool {
        self.has_namespace(id)
    }
    fn manifest(&self, id: &NamespaceId) -> Option<&Manifest> {
        self.manifest(id)
    }
    fn manifest_mut(&mut self, id: &NamespaceId) -> Option<&mut Manifest> {
        self.manifest_mut(id)
    }
    fn manifest_version(&self, id: &NamespaceId) -> Result<Option<u64>, KoshaError> {
        Ok(self.manifest(id).map(|manifest| manifest.version))
    }
    fn manifest_versions(&self) -> Result<Vec<(NamespaceId, u64)>, KoshaError> {
        Ok(self
            .manifests
            .iter()
            .map(|(id, manifest)| (id.clone(), manifest.version))
            .collect())
    }
    fn save_manifest(&mut self, id: &NamespaceId, manifest: &Manifest) -> Result<(), KoshaError> {
        self.save_manifest(id, manifest)
    }
    fn compare_and_swap_manifest(
        &mut self,
        id: &NamespaceId,
        expected_version: u64,
        new_manifest: Manifest,
    ) -> Result<(), KoshaError> {
        self.compare_and_swap_manifest(id, expected_version, new_manifest)
    }
    fn list_namespaces(&self) -> Vec<NamespaceId> {
        self.list_namespaces().to_vec()
    }
    fn namespace_count(&self) -> usize {
        self.namespace_count()
    }
    fn delete_namespace(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
    ) -> Result<(Manifest, u64), KoshaError> {
        self.delete_namespace(id, retire_at_least)
    }
    fn remove_namespace(&mut self, id: &NamespaceId) -> Result<Option<Manifest>, KoshaError> {
        Ok(self.remove_namespace(id))
    }
    fn retired_version(&self, id: &NamespaceId) -> Result<Option<u64>, KoshaError> {
        Ok(self.retired.get(id).copied())
    }
    fn delete_namespace_recorded(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
        deletion: &NewDeletion,
    ) -> Result<(Manifest, u64, DeletionRecord), KoshaError> {
        self.delete_namespace_recorded(id, retire_at_least, deletion)
    }
    fn begin_deletion(
        &mut self,
        deletion: &NewDeletion,
        last_version: u64,
    ) -> Result<DeletionRecord, KoshaError> {
        Ok(self.begin_deletion(deletion, last_version))
    }
    fn record_deletion_attempt(
        &mut self,
        deletion_id: &str,
        objects_deleted: u64,
        error: Option<&str>,
    ) -> Result<DeletionRecord, KoshaError> {
        self.record_deletion_attempt(deletion_id, objects_deleted, error)
    }
    fn deletion(&self, deletion_id: &str) -> Result<Option<DeletionRecord>, KoshaError> {
        Ok(self.deletion(deletion_id))
    }
    fn deletions(&self, filter: &DeletionFilter) -> Result<Vec<DeletionRecord>, KoshaError> {
        Ok(self.deletions(filter))
    }
    fn deletions_after(
        &self,
        after: Option<&DeletionPosition>,
        limit: u32,
    ) -> Result<Vec<DeletionRecord>, KoshaError> {
        Ok(self.deletions_after(after, limit))
    }
    fn note_deletion_exports(&mut self, deletion_id: &str, count: u64) -> Result<(), KoshaError> {
        self.deletions.note_exports(deletion_id, count)
    }
    fn heartbeat_pod(&mut self, pod: &PodHeartbeat) -> Result<(), KoshaError> {
        self.deletions.heartbeat(pod);
        Ok(())
    }
    fn acknowledge_deletion(&mut self, deletion_id: &str, pod_id: &str) -> Result<(), KoshaError> {
        self.deletions.acknowledge(deletion_id, pod_id)
    }
    fn deletion_ack_status(
        &self,
        deletion_id: &str,
        live_within_ms: u64,
    ) -> Result<AckStatus, KoshaError> {
        Ok(self.deletions.ack_status(deletion_id, live_within_ms))
    }
    fn finalize_deletion(
        &mut self,
        deletion_id: &str,
        live_within_ms: u64,
    ) -> Result<DeletionRecord, KoshaError> {
        self.deletions.finalize(deletion_id, live_within_ms)
    }
    fn create_export(&mut self, export: &NewExport) -> Result<ExportRecord, KoshaError> {
        Ok(self.exports.create(export))
    }
    fn export(&self, export_id: &str) -> Result<Option<ExportRecord>, KoshaError> {
        Ok(self.exports.get(export_id))
    }
    fn exports(&self, filter: &ExportFilter) -> Result<Vec<ExportRecord>, KoshaError> {
        Ok(self.exports.list(filter))
    }
    fn update_export(
        &mut self,
        export_id: &str,
        update: &ExportUpdate,
    ) -> Result<Option<ExportRecord>, KoshaError> {
        Ok(self.exports.update(export_id, update))
    }
    fn claim_export(
        &mut self,
        export_id: &str,
        holder: &str,
        stale_after_ms: u64,
    ) -> Result<Option<ExportRecord>, KoshaError> {
        Ok(self.exports.claim(export_id, holder, stale_after_ms))
    }
    fn delete_exports(&mut self, export_ids: &[String]) -> Result<u64, KoshaError> {
        Ok(self.exports.delete(export_ids))
    }
    fn list_aliases(&self, tenant: &str) -> Result<BTreeMap<String, Vec<String>>, KoshaError> {
        Ok(self.list_aliases(tenant))
    }
    fn add_alias(&mut self, tenant: &str, alias: &str, namespace: &str) -> Result<(), KoshaError> {
        self.add_alias(tenant, alias, namespace);
        Ok(())
    }
    fn remove_alias(
        &mut self,
        tenant: &str,
        alias: &str,
        namespace: &str,
    ) -> Result<bool, KoshaError> {
        Ok(self.remove_alias(tenant, alias, namespace))
    }
    fn remove_aliases_for_namespace(
        &mut self,
        tenant: &str,
        namespace: &str,
    ) -> Result<(), KoshaError> {
        self.remove_aliases_for_namespace(tenant, namespace);
        Ok(())
    }
    fn put_synonym_set(
        &mut self,
        tenant: &str,
        name: &str,
        rules: Vec<String>,
    ) -> Result<kosha_core::SynonymSet, KoshaError> {
        self.put_synonym_set(tenant, name, rules)
    }
    fn get_synonym_set(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<Option<kosha_core::SynonymSet>, KoshaError> {
        Ok(self.get_synonym_set(tenant, name))
    }
    fn list_synonym_sets(
        &self,
        tenant: &str,
        prefix: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<kosha_core::SynonymSetSummary>, bool), KoshaError> {
        Ok(self.list_synonym_sets(tenant, prefix, after, limit))
    }
    fn delete_synonym_set(&mut self, tenant: &str, name: &str) -> Result<bool, KoshaError> {
        Ok(self.delete_synonym_set(tenant, name))
    }
    fn delete_tenant_synonym_sets(&mut self, tenant: &str) -> Result<u64, KoshaError> {
        Ok(self.delete_tenant_synonym_sets(tenant))
    }
    fn acquire_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        ttl: Duration,
    ) -> Result<Option<u64>, KoshaError> {
        Ok(self.acquire_writer_lease(id, holder, ttl))
    }
    fn acquire_writer_lease_with_address(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        holder_address: Option<&str>,
        ttl: Duration,
    ) -> Result<Option<u64>, KoshaError> {
        Ok(self.acquire_writer_lease_with_address(id, holder, holder_address, ttl))
    }
    fn writer_lease_info(
        &self,
        id: &NamespaceId,
    ) -> Result<Option<kosha_core::WriterLeaseInfo>, KoshaError> {
        Ok(self.writer_lease_info(id))
    }
    fn heartbeat_ingest_member(
        &mut self,
        member: &kosha_core::IngestMember,
        ttl: Duration,
    ) -> Result<(), KoshaError> {
        self.heartbeat_ingest_member(member, ttl);
        Ok(())
    }
    fn list_live_ingest_members(&self) -> Result<Vec<kosha_core::IngestMember>, KoshaError> {
        Ok(self.list_live_ingest_members())
    }
    fn remove_ingest_member(&mut self, member_id: &str) -> Result<(), KoshaError> {
        self.remove_ingest_member(member_id);
        Ok(())
    }
    fn heartbeat_pinned_member(
        &mut self,
        member: &kosha_core::PinnedMember,
        ttl: Duration,
    ) -> Result<(), KoshaError> {
        self.heartbeat_pinned_member(member, ttl);
        Ok(())
    }
    fn list_live_pinned_members(&self) -> Result<Vec<kosha_core::PinnedMember>, KoshaError> {
        Ok(self.list_live_pinned_members())
    }
    fn remove_pinned_member(&mut self, member_id: &str) -> Result<(), KoshaError> {
        self.remove_pinned_member(member_id);
        Ok(())
    }
    fn upsert_pinned_replica_state(
        &mut self,
        state: &kosha_core::PinnedReplicaState,
    ) -> Result<(), KoshaError> {
        self.upsert_pinned_replica_state(state);
        Ok(())
    }
    fn remove_pinned_replica_state(
        &mut self,
        namespace: &str,
        member_id: &str,
    ) -> Result<(), KoshaError> {
        self.remove_pinned_replica_state(namespace, member_id);
        Ok(())
    }
    fn list_pinned_replica_states(
        &self,
        namespace: &str,
    ) -> Result<Vec<kosha_core::PinnedReplicaState>, KoshaError> {
        Ok(self.list_pinned_replica_states(namespace))
    }
    fn renew_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
        ttl: Duration,
    ) -> Result<bool, KoshaError> {
        Ok(self.renew_writer_lease(id, holder, token, ttl))
    }
    fn release_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
    ) -> Result<(), KoshaError> {
        self.release_writer_lease(id, holder, token);
        Ok(())
    }
    fn compare_and_swap_manifest_fenced(
        &mut self,
        id: &NamespaceId,
        expected_version: u64,
        new_manifest: Manifest,
        token: Option<u64>,
    ) -> Result<(), KoshaError> {
        self.compare_and_swap_manifest_fenced(id, expected_version, new_manifest, token)
    }
    fn compare_and_swap_manifests_batch(
        &mut self,
        ops: Vec<kosha_core::ManifestCasOp>,
    ) -> Result<(), KoshaError> {
        self.compare_and_swap_manifests_batch(ops)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_core::ManifestEntry;

    fn manifest_at(version: u64, segment: &str) -> Manifest {
        let mut manifest = Manifest::empty(version);
        manifest.segments.push(ManifestEntry {
            segment_id: kosha_core::SegmentId(segment.into()),
            doc_count: 1,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        });
        manifest
    }

    /// Deleting a namespace revokes its writer lease: the holder can no
    /// longer renew it or commit under its token, and the next holder takes
    /// it at once, above that token.
    #[test]
    fn deleting_a_namespace_revokes_its_writer_lease() {
        let mut ctrl = Controller::new();
        let ns = NamespaceId("leased".into());
        let ttl = Duration::from_secs(60);
        let a = ctrl.acquire_writer_lease(&ns, "writer-a", ttl).unwrap();
        ctrl.compare_and_swap_manifest_fenced(&ns, 0, manifest_at(1, "a1"), Some(a))
            .unwrap();
        ctrl.delete_namespace(&ns, 0).unwrap();
        assert!(!ctrl.renew_writer_lease(&ns, "writer-a", a, ttl));
        assert!(ctrl.writer_lease_info(&ns).is_none());
        assert!(matches!(
            ctrl.compare_and_swap_manifest_fenced(&ns, 0, manifest_at(2, "a2"), Some(a)),
            Err(KoshaError::Fenced { .. })
        ));
        let b = ctrl.acquire_writer_lease(&ns, "writer-b", ttl).unwrap();
        assert!(
            b > a + 1,
            "the next holder's token {b} must exceed the revoked {}",
            a + 1
        );
        // A namespace that was never leased has nothing to revoke.
        let plain = NamespaceId("plain".into());
        ctrl.ensure_namespace(plain.clone());
        ctrl.delete_namespace(&plain, 0).unwrap();
        assert_eq!(ctrl.writer_lease_token(&plain), None);
    }

    /// #254: one holder at a time; a takeover after expiry bumps the token
    /// and the stale holder can neither renew nor commit.
    #[test]
    fn writer_lease_takeover_bumps_the_token_and_fences_the_stale_holder() {
        let mut ctrl = Controller::new();
        let ns = NamespaceId("leased".into());
        let ttl = Duration::from_millis(40);

        let a = ctrl.acquire_writer_lease(&ns, "writer-a", ttl).unwrap();
        assert_eq!(a, 1);
        // The holder re-acquires under the same token; a second holder is
        // refused while the lease is live.
        assert_eq!(ctrl.acquire_writer_lease(&ns, "writer-a", ttl), Some(1));
        assert_eq!(ctrl.acquire_writer_lease(&ns, "writer-b", ttl), None);
        ctrl.compare_and_swap_manifest_fenced(&ns, 0, manifest_at(1, "a1"), Some(a))
            .unwrap();

        // Writer A stalls past its TTL; B takes over with token 2.
        std::thread::sleep(ttl + Duration::from_millis(20));
        let b = ctrl.acquire_writer_lease(&ns, "writer-b", ttl).unwrap();
        assert_eq!(b, a + 1);
        assert!(!ctrl.renew_writer_lease(&ns, "writer-a", a, ttl));
        assert!(ctrl.renew_writer_lease(&ns, "writer-b", b, ttl));

        // A's late publish, over the right version, is fenced and changes
        // nothing.
        let late = ctrl
            .compare_and_swap_manifest_fenced(&ns, 1, manifest_at(2, "a2"), Some(a))
            .unwrap_err();
        assert!(
            matches!(
                late,
                KoshaError::Fenced {
                    token: 1,
                    current: 2,
                    ..
                }
            ),
            "{late}"
        );
        assert_eq!(ctrl.manifest(&ns).unwrap().segments[0].segment_id.0, "a1");
        ctrl.compare_and_swap_manifest_fenced(&ns, 1, manifest_at(2, "b2"), Some(b))
            .unwrap();
        // Version conflicts stay conflicts, not fencing.
        assert!(matches!(
            ctrl.compare_and_swap_manifest_fenced(&ns, 1, manifest_at(3, "b3"), Some(b)),
            Err(KoshaError::ManifestConflict { .. })
        ));
        // An unfenced writer (no token) behaves exactly as before.
        ctrl.compare_and_swap_manifest_fenced(&ns, 2, manifest_at(3, "x3"), None)
            .unwrap();
    }

    /// #347: a recorded delete leaves a pending record at the retired
    /// version; it completes only on an attempt without an error, and a
    /// completed record never changes again.
    #[test]
    fn deletion_records_stay_pending_until_an_attempt_succeeds() {
        use kosha_core::deletion::{DeletionScope, DeletionState};
        let mut ctrl = Controller::new();
        let ns = NamespaceId("acme/docs".into());
        let request = NewDeletion::namespace(&ns.0, Some("acme"), None);
        // Nothing to delete: nothing recorded.
        assert!(matches!(
            ctrl.delete_namespace_recorded(&ns, 0, &request),
            Err(KoshaError::NamespaceNotFound(_))
        ));
        assert!(ctrl.deletions(&DeletionFilter::default()).is_empty());

        ctrl.compare_and_swap_manifest(&ns, 0, manifest_at(3, "s"))
            .unwrap();
        let (manifest, retired, record) = ctrl.delete_namespace_recorded(&ns, 7, &request).unwrap();
        assert_eq!((manifest.version, retired), (3, 7));
        assert!(!ctrl.has_namespace(&ns));
        assert_eq!(record.scope, DeletionScope::Namespace);
        assert_eq!(record.subject, "acme/docs");
        assert_eq!(record.tenant_id.as_deref(), Some("acme"));
        assert_eq!(record.last_version, 7);
        assert_eq!(record.state, DeletionState::Pending);
        assert_eq!((record.attempts, record.objects_deleted), (0, 0));
        assert!(record.completed_at_ms.is_none());

        let failed = ctrl
            .record_deletion_attempt(&record.id, 4, Some("S3 delete_objects: throttled"))
            .unwrap();
        assert_eq!(failed.state, DeletionState::Pending);
        assert_eq!((failed.attempts, failed.objects_deleted), (1, 4));
        assert_eq!(
            failed.last_error.as_deref(),
            Some("S3 delete_objects: throttled")
        );
        assert_eq!(ctrl.deletions(&DeletionFilter::pending()), vec![failed]);

        let done = ctrl.record_deletion_attempt(&record.id, 2, None).unwrap();
        assert_eq!(done.state, DeletionState::Completed);
        assert_eq!((done.attempts, done.objects_deleted), (2, 6));
        assert!(done.last_error.is_none());
        assert!(done.completed_at_ms.is_some());
        assert!(ctrl.deletions(&DeletionFilter::pending()).is_empty());
        // A late attempt cannot reopen or rewrite a completed record.
        let late = ctrl
            .record_deletion_attempt(&record.id, 9, Some("late"))
            .unwrap();
        assert_eq!(late, done);
        assert_eq!(ctrl.deletion(&record.id), Some(done));

        assert!(matches!(
            ctrl.record_deletion_attempt("del-missing", 0, None),
            Err(KoshaError::NotFound(_))
        ));
    }

    #[test]
    fn deletion_listings_filter_by_tenant_and_state_oldest_first() {
        let mut ctrl = Controller::new();
        let tenant = ctrl.begin_deletion(&NewDeletion::tenant("acme"), 0);
        let child = ctrl.begin_deletion(
            &NewDeletion::namespace("acme/a", Some("acme"), Some(&tenant.id)),
            5,
        );
        let other =
            ctrl.begin_deletion(&NewDeletion::namespace("globex/a", Some("globex"), None), 1);
        assert_eq!(child.parent_id.as_deref(), Some(tenant.id.as_str()));
        ctrl.record_deletion_attempt(&child.id, 1, None).unwrap();

        let ids = |records: Vec<DeletionRecord>| -> Vec<String> {
            records.into_iter().map(|record| record.id).collect()
        };
        assert_eq!(
            ids(ctrl.deletions(&DeletionFilter::default())),
            vec![tenant.id.clone(), child.id.clone(), other.id.clone()]
        );
        let acme = DeletionFilter {
            tenant_id: Some("acme".into()),
            ..DeletionFilter::default()
        };
        assert_eq!(
            ids(ctrl.deletions(&acme)),
            vec![tenant.id.clone(), child.id.clone()]
        );
        assert_eq!(
            ids(ctrl.deletions(&DeletionFilter::pending())),
            vec![tenant.id.clone(), other.id]
        );
        let first = DeletionFilter {
            limit: Some(1),
            ..DeletionFilter::default()
        };
        assert_eq!(ids(ctrl.deletions(&first)), vec![tenant.id]);
    }

    /// #347: the purge on each pod pages through every record in
    /// `(requested_at_ms, id)` order.
    #[test]
    fn deletions_after_pages_through_every_record_in_position_order() {
        let mut ctrl = Controller::new();
        let mut issued = Vec::new();
        for i in 0..5 {
            let subject = format!("acme/ns{i}");
            let request = NewDeletion::namespace(&subject, Some("acme"), None);
            issued.push(ctrl.begin_deletion(&request, i));
        }
        // Completed records are listed too.
        ctrl.record_deletion_attempt(&issued[1].id, 0, None)
            .unwrap();

        let mut seen = Vec::new();
        let mut after: Option<DeletionPosition> = None;
        loop {
            let page = ctrl.deletions_after(after.as_ref(), 2);
            let Some(last) = page.last() else { break };
            after = Some(last.position());
            seen.extend(page);
        }
        assert_eq!(seen.len(), 5);
        let positions: Vec<DeletionPosition> = seen.iter().map(DeletionRecord::position).collect();
        let mut sorted = positions.clone();
        sorted.sort();
        assert_eq!(positions, sorted);
        let mut ids: Vec<&str> = seen.iter().map(|r| r.id.as_str()).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 5, "every record exactly once");

        // A window behind the newest position re-reads what is in it.
        let newest = seen.iter().map(|r| r.requested_at_ms).max().unwrap();
        let window = ctrl.deletions_after(Some(&DeletionPosition::at_ms(newest)), 100);
        assert!(!window.is_empty());
        assert!(window.iter().all(|r| r.requested_at_ms >= newest));
        assert!(ctrl
            .deletions_after(Some(&DeletionPosition::at_ms(newest + 1)), 100)
            .is_empty());
    }

    #[test]
    fn released_writer_lease_hands_over_and_tokens_only_grow() {
        let mut ctrl = Controller::new();
        let ns = NamespaceId("handover".into());
        let ttl = Duration::from_secs(60);
        let a = ctrl.acquire_writer_lease(&ns, "a", ttl).unwrap();
        // A release under a stale token is a no-op.
        ctrl.release_writer_lease(&ns, "a", a + 7);
        assert_eq!(ctrl.acquire_writer_lease(&ns, "b", ttl), None);
        ctrl.release_writer_lease(&ns, "a", a);
        let b = ctrl.acquire_writer_lease(&ns, "b", ttl).unwrap();
        assert!(b > a);
        ctrl.release_writer_lease(&ns, "b", b);
        let a2 = ctrl.acquire_writer_lease(&ns, "a", ttl).unwrap();
        assert!(a2 > b);
        // A namespace nobody leased accepts any token: there is no row to
        // compare it with.
        let free = NamespaceId("free".into());
        ctrl.compare_and_swap_manifest_fenced(&free, 0, manifest_at(1, "f"), Some(9))
            .unwrap();
    }

    #[test]
    fn cas_bootstrap_retries_and_rejects_nonadvancing_snapshots() {
        let mut ctrl = Controller::new();
        let ns = NamespaceId("cas".into());
        let candidate = Manifest {
            version: 3,
            segments: vec![],
            segment_footers: Default::default(),
            footer_crc32: Default::default(),
            wal_checkpoint: 2,
            wal_origin: Some("writer-a".into()),
            tombstones: Default::default(),
            deletion_vectors: Default::default(),
            deletion_snapshot: None,
            branch: None,
            schema: None,
            retired: Default::default(),
            shards: None,
            ..Default::default()
        };
        ctrl.compare_and_swap_manifest(&ns, 0, candidate.clone())
            .unwrap();
        ctrl.compare_and_swap_manifest(&ns, 0, candidate.clone())
            .unwrap();
        let mut different = candidate.clone();
        different.wal_origin = Some("writer-b".into());
        assert!(matches!(
            ctrl.compare_and_swap_manifest(&ns, 3, different),
            Err(KoshaError::ManifestConflict { .. })
        ));
        assert!(ctrl.manifest(&ns).unwrap().same_contents(&candidate));
        let mut older = candidate.clone();
        older.version = 2;
        assert!(ctrl.compare_and_swap_manifest(&ns, 3, older).is_err());
    }

    #[test]
    fn manifest_versions_lists_every_namespace_and_distinguishes_missing() {
        let mut ctrl = Controller::new();
        let a = NamespaceId("a".into());
        let b = NamespaceId("b".into());
        ctrl.ensure_namespace(a.clone());
        let mut manifest = ctrl.manifest(&a).unwrap().clone();
        manifest.version = 7;
        ctrl.save_manifest(&b, &manifest).unwrap();
        let mut versions = ControlStore::manifest_versions(&ctrl).unwrap();
        versions.sort_by(|x, y| x.0 .0.cmp(&y.0 .0));
        assert_eq!(versions, vec![(a.clone(), 0), (b.clone(), 7)]);
        assert_eq!(ControlStore::manifest_version(&ctrl, &b).unwrap(), Some(7));
        assert_eq!(
            ControlStore::manifest_version(&ctrl, &NamespaceId("missing".into())).unwrap(),
            None
        );
        assert!(
            ControlStore::try_manifest_cloned(&ctrl, &NamespaceId("missing".into()))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn remove_namespace_forgets_it_and_reports_what_it_held() {
        let mut ctrl = Controller::new();
        let ns = NamespaceId("t/branch".into());
        assert!(ControlStore::remove_namespace(&mut ctrl, &ns)
            .unwrap()
            .is_none());
        ctrl.ensure_namespace(ns.clone());
        let mut manifest = ctrl.manifest(&ns).unwrap().clone();
        manifest.version = 3;
        ctrl.compare_and_swap_manifest(&ns, 0, manifest).unwrap();
        let removed = ControlStore::remove_namespace(&mut ctrl, &ns)
            .unwrap()
            .unwrap();
        assert_eq!(removed.version, 3);
        assert!(!ctrl.has_namespace(&ns));
        assert!(ctrl.manifest(&ns).is_none());
        assert!(ControlStore::manifest_versions(&ctrl).unwrap().is_empty());
    }

    #[test]
    fn create_and_list_namespaces() {
        let mut ctrl = Controller::new();
        let ns = NamespaceId("org1/matter42".into());

        ctrl.create_namespace(ns.clone()).unwrap();
        assert!(ctrl.has_namespace(&ns));
        assert_eq!(ctrl.namespace_count(), 1);

        // Duplicate creation should fail with a conflict, not "not found".
        assert!(matches!(
            ctrl.create_namespace(ns),
            Err(KoshaError::NamespaceExists(_))
        ));
    }

    #[test]
    fn delete_namespace_retires_its_version_and_recreate_continues_above_it() {
        let mut ctrl = Controller::new();
        let ns = NamespaceId("t/docs".into());
        assert!(matches!(
            ctrl.delete_namespace(&ns, 0),
            Err(KoshaError::NamespaceNotFound(_))
        ));
        ctrl.create_namespace(ns.clone()).unwrap();
        let mut published = ctrl.manifest(&ns).unwrap().clone();
        published.version = 4;
        ctrl.compare_and_swap_manifest(&ns, 0, published).unwrap();

        let (last, retired) = ctrl.delete_namespace(&ns, 0).unwrap();
        assert_eq!((last.version, retired), (4, 4));
        assert!(!ctrl.has_namespace(&ns));
        assert!(ctrl.manifest(&ns).is_none());
        assert!(ctrl.list_namespaces().is_empty());

        // Explicit re-create starts above every version the old one used.
        ctrl.create_namespace(ns.clone()).unwrap();
        assert_eq!(ctrl.manifest(&ns).unwrap().version, 5);
        assert!(ctrl.manifest(&ns).unwrap().segments.is_empty());

        // A writer that remembers the deleted incarnation (published 4) can
        // never commit over the new one.
        let (_, retired) = ctrl.delete_namespace(&ns, 9).unwrap();
        assert_eq!(retired, 9, "retire_at_least raises the floor");
        let mut stale = empty_manifest(5);
        stale.wal_checkpoint = 1;
        assert!(matches!(
            ctrl.compare_and_swap_manifest(&ns, 4, stale),
            Err(KoshaError::ManifestConflict { actual: None, .. })
        ));
        assert!(
            !ctrl.has_namespace(&ns),
            "a stale writer must not resurrect it"
        );

        // Auto-create by a fresh writer (expected 0) bootstraps at 10 and
        // conflicts, so the writer rebases instead of publishing version 1.
        assert!(matches!(
            ctrl.compare_and_swap_manifest(&ns, 0, empty_manifest(1)),
            Err(KoshaError::ManifestConflict {
                actual: Some(10),
                ..
            })
        ));
        assert_eq!(ctrl.manifest(&ns).unwrap().version, 10);
        // A writer seeded with the initial version commits directly.
        ctrl.delete_namespace(&ns, 0).unwrap();
        ctrl.compare_and_swap_manifest(&ns, 11, empty_manifest(12))
            .unwrap();
        assert_eq!(ctrl.manifest(&ns).unwrap().version, 12);
    }

    #[test]
    fn ensure_namespace_idempotent() {
        let mut ctrl = Controller::new();
        let ns = NamespaceId("test".into());

        ctrl.ensure_namespace(ns.clone());
        assert_eq!(ctrl.namespace_count(), 1);

        // Second ensure should be a no-op.
        ctrl.ensure_namespace(ns);
        assert_eq!(ctrl.namespace_count(), 1);
    }

    #[test]
    fn save_manifest_upserts() {
        let mut ctrl = Controller::new();
        let ns = NamespaceId("tenant/idx".into());

        // Save without a prior create: registers the namespace too.
        ctrl.save_manifest(
            &ns,
            &Manifest {
                version: 3,
                segments: vec![ManifestEntry {
                    segment_id: kosha_core::SegmentId("tenant_idx-000000".into()),
                    doc_count: 7,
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
                branch: None,
                schema: None,
                retired: Default::default(),
                shards: None,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(ctrl.has_namespace(&ns));
        assert_eq!(ctrl.manifest(&ns).unwrap().version, 3);
        assert_eq!(ctrl.manifest(&ns).unwrap().segments.len(), 1);

        // Overwrite is last-write-wins.
        ctrl.save_manifest(
            &ns,
            &Manifest {
                version: 4,
                segments: vec![],
                segment_footers: Default::default(),
                footer_crc32: Default::default(),
                wal_checkpoint: 0,
                wal_origin: None,
                tombstones: Default::default(),
                deletion_vectors: Default::default(),
                deletion_snapshot: None,
                branch: None,
                schema: None,
                retired: Default::default(),
                shards: None,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(ctrl.manifest(&ns).unwrap().version, 4);
        assert_eq!(ctrl.namespace_count(), 1);

        // The trait's default `manifest_cloned` works off `manifest()`.
        assert_eq!(ctrl.manifest_cloned(&ns).unwrap().version, 4);
    }

    #[test]
    fn manifest_cas() {
        let mut ctrl = Controller::new();
        let ns = NamespaceId("test".into());
        ctrl.create_namespace(ns.clone()).unwrap();

        let manifest_v1 = Manifest {
            version: 1,
            segments: vec![ManifestEntry {
                segment_id: kosha_core::SegmentId("seg-001".into()),
                doc_count: 10,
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
            branch: None,
            schema: None,
            retired: Default::default(),
            shards: None,
            ..Default::default()
        };

        // CAS with version 0 → should succeed (initial version is 0).
        ctrl.compare_and_swap_manifest(&ns, 0, manifest_v1.clone())
            .unwrap();

        let stored = ctrl.manifest(&ns).unwrap();
        assert_eq!(stored.version, 1);
        assert_eq!(stored.segments.len(), 1);

        // CAS with wrong version → should fail.
        let manifest_v2 = Manifest {
            version: 2,
            segments: vec![],
            segment_footers: Default::default(),
            footer_crc32: Default::default(),
            wal_checkpoint: 0,
            wal_origin: None,
            tombstones: Default::default(),
            deletion_vectors: Default::default(),
            deletion_snapshot: None,
            branch: None,
            schema: None,
            retired: Default::default(),
            shards: None,
            ..Default::default()
        };
        assert!(ctrl.compare_and_swap_manifest(&ns, 0, manifest_v2).is_err());
    }

    #[test]
    fn acquire_records_holder_address() {
        let mut ctrl = Controller::new();
        let ns = NamespaceId("acme/big/_shard-0000".into());

        let token = ctrl
            .acquire_writer_lease_with_address(
                &ns,
                "ingest-0/1",
                Some("http://10.0.0.10:8080"),
                Duration::from_secs(30),
            )
            .expect("lease granted");
        assert_eq!(token, 1);

        let info = ctrl.writer_lease_info(&ns).expect("live lease info");
        assert_eq!(info.holder, "ingest-0/1");
        assert_eq!(
            info.holder_address.as_deref(),
            Some("http://10.0.0.10:8080")
        );
        assert_eq!(info.token, 1);

        // Another holder cannot steal while live.
        assert_eq!(
            ctrl.acquire_writer_lease_with_address(
                &ns,
                "ingest-1/2",
                Some("http://10.0.0.11:8080"),
                Duration::from_secs(30),
            ),
            None
        );

        // Release expires the lease; takeover records the new holder's address
        // and raises the fencing token.
        ctrl.release_writer_lease(&ns, "ingest-0/1", token);
        assert_eq!(ctrl.writer_lease_info(&ns), None);

        let token2 = ctrl
            .acquire_writer_lease_with_address(
                &ns,
                "ingest-1/2",
                Some("http://10.0.0.11:8080"),
                Duration::from_secs(30),
            )
            .expect("takeover succeeds");
        assert_eq!(token2, 2);
        let info2 = ctrl.writer_lease_info(&ns).expect("new holder info");
        assert_eq!(info2.holder, "ingest-1/2");
        assert_eq!(
            info2.holder_address.as_deref(),
            Some("http://10.0.0.11:8080")
        );
        assert_eq!(info2.token, 2);
    }

    #[test]
    fn members_expire_after_ttl() {
        let mut ctrl = Controller::new();
        let m0 = kosha_core::IngestMember {
            member_id: "kosha-ingest-0".into(),
            address: "http://10.0.0.10:8080".into(),
            wal_writer_id: Some("kosha-ingest-0".into()),
        };
        let m1 = kosha_core::IngestMember {
            member_id: "kosha-ingest-1".into(),
            address: "http://10.0.0.11:8080".into(),
            wal_writer_id: Some("kosha-ingest-1".into()),
        };
        ctrl.heartbeat_ingest_member(&m0, Duration::from_millis(30));
        ctrl.heartbeat_ingest_member(&m1, Duration::from_secs(30));
        assert_eq!(
            ctrl.list_live_ingest_members(),
            vec![m0.clone(), m1.clone()]
        );

        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(ctrl.list_live_ingest_members(), vec![m1.clone()]);

        ctrl.remove_ingest_member(&m1.member_id);
        assert!(ctrl.list_live_ingest_members().is_empty());
    }

    #[test]
    fn multi_row_commit_is_all_or_nothing() {
        let mut ctrl = Controller::new();
        let root = NamespaceId("acme/split".into());
        let s0 = NamespaceId("acme/split/_shard-0000".into());
        let s1 = NamespaceId("acme/split/_shard-0001".into());
        ctrl.create_namespace(root.clone()).unwrap();
        ctrl.compare_and_swap_manifest(&root, 0, manifest_at(1, "seg-orig"))
            .unwrap();
        let tok = ctrl
            .acquire_writer_lease(&root, "pod-0", Duration::from_secs(30))
            .unwrap();

        // Batch where op 2 has a conflicting expected version: op 0 (root) and
        // op 1 (s0) MUST remain completely untouched!
        ctrl.create_namespace(s1.clone()).unwrap();
        ctrl.compare_and_swap_manifest(&s1, 0, manifest_at(2, "seg-other"))
            .unwrap();

        let mut new_root = Manifest::empty(2);
        new_root.shards = Some(2);
        let err = ctrl
            .compare_and_swap_manifests_batch(vec![
                kosha_core::ManifestCasOp {
                    namespace: root.clone(),
                    expected_version: 1,
                    new_manifest: new_root.clone(),
                    token: Some(tok),
                },
                kosha_core::ManifestCasOp {
                    namespace: s0.clone(),
                    expected_version: 0,
                    new_manifest: manifest_at(1, "seg-orig"),
                    token: None,
                },
                kosha_core::ManifestCasOp {
                    namespace: s1.clone(),
                    expected_version: 0, // conflicts with actual version 2
                    new_manifest: manifest_at(1, "seg-orig"),
                    token: None,
                },
            ])
            .expect_err("conflicting third op must fail the whole batch");
        assert!(
            matches!(err, KoshaError::ManifestConflict { .. }),
            "{err:?}"
        );
        assert_eq!(ctrl.manifest(&root).unwrap().version, 1);
        assert_eq!(ctrl.manifest(&root).unwrap().shards, None);
        assert!(
            ctrl.manifest(&s0).is_none(),
            "op 1 must not have created s0 when op 2 conflicted"
        );
        assert_eq!(ctrl.manifest(&s1).unwrap().version, 2);

        // Batch with a stale fencing token on root must also leave every row untouched.
        let err = ctrl
            .compare_and_swap_manifests_batch(vec![
                kosha_core::ManifestCasOp {
                    namespace: s0.clone(),
                    expected_version: 0,
                    new_manifest: manifest_at(1, "seg-orig"),
                    token: None,
                },
                kosha_core::ManifestCasOp {
                    namespace: root.clone(),
                    expected_version: 1,
                    new_manifest: new_root.clone(),
                    token: Some(tok + 99),
                },
            ])
            .expect_err("fenced op must fail the whole batch");
        assert!(matches!(err, KoshaError::Fenced { .. }), "{err:?}");
        assert!(ctrl.manifest(&s0).is_none());
        assert_eq!(ctrl.manifest(&root).unwrap().version, 1);

        // Valid batch commits all rows atomically.
        ctrl.compare_and_swap_manifests_batch(vec![
            kosha_core::ManifestCasOp {
                namespace: root.clone(),
                expected_version: 1,
                new_manifest: new_root,
                token: Some(tok),
            },
            kosha_core::ManifestCasOp {
                namespace: s0.clone(),
                expected_version: 0,
                new_manifest: manifest_at(1, "seg-orig"),
                token: None,
            },
            kosha_core::ManifestCasOp {
                namespace: s1.clone(),
                expected_version: 2,
                new_manifest: manifest_at(3, "seg-orig"),
                token: None,
            },
        ])
        .unwrap();
        assert_eq!(ctrl.manifest(&root).unwrap().version, 2);
        assert_eq!(ctrl.manifest(&root).unwrap().shards, Some(2));
        assert_eq!(ctrl.manifest(&s0).unwrap().version, 1);
        assert_eq!(ctrl.manifest(&s1).unwrap().version, 3);
    }
}
