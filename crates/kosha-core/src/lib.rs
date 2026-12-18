pub mod analysis;
pub mod branch;
pub mod deletes;
pub mod deletion;
pub mod export;
pub mod fields;
pub mod fuzzy;
pub mod gc;
pub mod geo;
pub mod prefix;
pub mod rank;
pub mod reindex;
pub mod row_ids;
pub mod schema_evolution;
pub mod snapshot;
pub mod stopwords;
pub mod synonyms;
use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

// ─── Control store trait (in-memory or Postgres) ──────────────────────────

pub mod datetime;
pub mod histogram;
pub mod layout;
pub mod layout_learner;
pub use histogram::{
    AggDateHistogram, AggHistogram, DateHistogramBounds, DurationValue, HistogramBounds,
};
pub mod docset;
pub mod nested;
pub mod painless;
pub mod pattern;
pub mod sharding;
pub mod split;
pub mod tenancy;
pub use analysis::{
    AnalysisConfig, AnalyzerSpec, DistanceMetric, DynamicMappingMode, EmbeddingSpec, FieldSchema,
    KeySource, LayoutConfig, NamespaceEmbeddingSpec, NamespaceSchema, Pinning, RetentionPolicy,
    SegmentAnalysis, TimePartitionConfig, TokenFilterSpec, TokenizerKind, MAX_LAYOUT_KEY_COLUMNS,
    MAX_PINNED_REPLICAS,
};
pub use docset::{check_filter, evaluate_filter, DocSet};
pub use fields::{FieldBoost, FieldIndex, FieldStats, ALL_FIELD};
pub use fuzzy::{Fuzziness, FuzzyQuery};
pub use geo::{GeoBoundingBoxFilter, GeoDistanceSort, GeoPolygonFilter, GeoSortMode};
pub use prefix::{
    CompleteRequest, CompleteResponse, CompleteWeightAgg, CompletionItem, MatchBoolPrefixQuery,
    PrefixExpandResult, PrefixExpansion, DEFAULT_COMPLETE_SIZE, DEFAULT_PREFIX_MAX_EXPANSIONS,
    MAX_COMPLETE_SCAN_TERMS, MAX_COMPLETE_SIZE, MAX_PREFIX_MAX_EXPANSIONS,
};
pub use rank::{CompiledRankBy, RankBySpec};
pub use synonyms::{
    ResolvedSynonyms, SynonymAlt, SynonymLookup, SynonymRule, SynonymSet, SynonymSetSummary,
    SynonymSlot, DEFAULT_SYNONYM_LIST_LIMIT, MAX_SYNONYM_EXPANSIONS_PER_TOKEN,
    MAX_SYNONYM_LIST_LIMIT, MAX_SYNONYM_PHRASE_TOKENS, MAX_SYNONYM_RULES_PER_SET,
    MAX_SYNONYM_RULE_BYTES, MAX_SYNONYM_SETS_PER_TENANT, MAX_SYNONYM_SET_NAME_BYTES,
};

/// Live writer-lease holder metadata for a namespace or shard (sharding v2 P2-1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterLeaseInfo {
    pub holder: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holder_address: Option<String>,
    pub token: u64,
}

/// One live ingest pod registered in `kosha.ingest_members` (sharding v2 P2-1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestMember {
    pub member_id: String,
    pub address: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_writer_id: Option<String>,
}

/// One live pinned query pod registered in `kosha.pinned_members` (#808).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedMember {
    pub member_id: String,
    pub address: String,
    /// Usable disk cache capacity in bytes (`0` means unconstrained).
    #[serde(default)]
    pub capacity_bytes: u64,
    /// Advisory pinned bytes currently held locally on this pod.
    #[serde(default)]
    pub used_bytes: u64,
}

/// Per-replica readiness and utilization state of a pinned namespace on one
/// pinned query pod (`kosha.pinned_replica_state`, #808).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PinnedReplicaState {
    pub namespace: String,
    pub member_id: String,
    pub ready: bool,
    pub manifest_version: u64,
    /// Observed queries per second handled by this replica for `namespace`.
    #[serde(default)]
    pub qps: f64,
    /// Unix epoch milliseconds when this row was last updated.
    #[serde(default)]
    pub updated_at_ms: u64,
}

/// One namespace entry in an atomic multi-row manifest CAS batch
/// ([`ControlStore::compare_and_swap_manifests_batch`], sharding v2 P3-3).
#[derive(Debug, Clone)]
pub struct ManifestCasOp {
    pub namespace: NamespaceId,
    pub expected_version: u64,
    pub new_manifest: Manifest,
    pub token: Option<u64>,
}

/// Pluggable namespace registry and manifest store.
///
/// In-memory (`kosha_control::Controller`) is the default.
/// Postgres (`kosha_control::PgStore`) is used in production via the
/// `postgres` feature and a `DATABASE_URL` env var.
pub trait ControlStore: Send + Sync {
    /// Check that the backing store can accept writes.
    fn check_writable(&self) -> Result<(), KoshaError> {
        Ok(())
    }

    fn create_namespace(&mut self, id: NamespaceId) -> Result<(), KoshaError>;
    fn ensure_namespace(&mut self, id: NamespaceId);

    /// [`ControlStore::ensure_namespace`] that says whether it worked, and
    /// whether this call created the namespace (`Ok(true)`), for a caller
    /// that remembers the namespace as registered afterwards. The default
    /// cannot fail; stores that talk to a database override it.
    fn try_ensure_namespace(&mut self, id: NamespaceId) -> Result<bool, KoshaError> {
        let existed = self.has_namespace(&id);
        self.ensure_namespace(id);
        Ok(!existed)
    }
    fn has_namespace(&self, id: &NamespaceId) -> bool;
    fn manifest(&self, id: &NamespaceId) -> Option<&Manifest>;
    fn manifest_mut(&mut self, id: &NamespaceId) -> Option<&mut Manifest>;

    /// Owned copy of the manifest for a namespace.
    ///
    /// Default implementation clones `manifest()`; stores that cannot return
    /// a borrowed reference (e.g. Postgres) override this to read through.
    fn manifest_cloned(&self, id: &NamespaceId) -> Option<Manifest> {
        self.manifest(id).cloned()
    }

    /// Owned copy of the manifest, distinguishing "no such namespace"
    /// (`Ok(None)`) from "the control store could not be read"
    /// (`Err(KoshaError::ControlPlane)`).
    ///
    /// Query replicas use this to follow published manifests: an
    /// unreachable control plane must leave them serving their
    /// last-known-good manifest (DESIGN.md §17), not report the namespace
    /// missing. The default wraps `manifest_cloned`, which is infallible
    /// for in-memory stores; stores that talk to a database override it.
    fn try_manifest_cloned(&self, id: &NamespaceId) -> Result<Option<Manifest>, KoshaError> {
        Ok(self.manifest_cloned(id))
    }

    /// The stored manifest's version, without its segment list. `Ok(None)`
    /// means the namespace has no manifest; `Err` means the store could not
    /// be read and says nothing about the namespace.
    ///
    /// Has to be cheap: the manifest itself can run to megabytes for a few
    /// hundred segments. The default reads the whole manifest; stores that
    /// can do better override it.
    fn manifest_version(&self, id: &NamespaceId) -> Result<Option<u64>, KoshaError> {
        Ok(self
            .try_manifest_cloned(id)?
            .map(|manifest| manifest.version))
    }

    /// Every namespace's stored manifest version in one read: the query
    /// replicas' manifest refresher polls this (`SELECT namespace_id,
    /// version FROM kosha.manifests` on Postgres) instead of one round trip
    /// per namespace per search. `Err` means the store could not be read.
    fn manifest_versions(&self) -> Result<Vec<(NamespaceId, u64)>, KoshaError> {
        let mut versions = Vec::new();
        for id in self.list_namespaces() {
            if let Some(version) = self.manifest_version(&id)? {
                versions.push((id, version));
            }
        }
        Ok(versions)
    }

    /// Persist a manifest for a namespace (upsert, last-write-wins).
    ///
    /// Bootstrap and tests only: it can overwrite a concurrent writer's
    /// commit, so no publish path (flush, compaction, migrate, admin
    /// import) uses it. Publish with `compare_and_swap_manifest`.
    fn save_manifest(&mut self, id: &NamespaceId, manifest: &Manifest) -> Result<(), KoshaError>;

    /// Publish only over the writer's last committed version. An identical
    /// candidate is an idempotent retry, including after a lost commit reply.
    /// A missing namespace may be created with expected_version = 0.
    fn compare_and_swap_manifest(
        &mut self,
        id: &NamespaceId,
        expected_version: u64,
        new_manifest: Manifest,
    ) -> Result<(), KoshaError>;
    fn list_namespaces(&self) -> Vec<NamespaceId>;
    fn namespace_count(&self) -> usize;

    // ── Writer lease and fencing (#254) ───────────────────────────────────
    //
    // One writer process owns a namespace at a time. It takes the lease
    // before it publishes, renews it in the background, and presents the
    // lease's fencing token on every manifest CAS. A takeover after expiry
    // raises the token, so a writer that lost its lease (a long pause, a
    // partition, a second writer pod started by mistake) cannot commit
    // over its successor. The defaults keep a store without lease support
    // working exactly as before: every writer is granted token 0 and the
    // fenced CAS is the plain CAS.

    /// Take the writer lease on `id` for `holder`, valid for `ttl`, and
    /// return its fencing token. Succeeds when there is no lease, the
    /// lease expired, or `holder` already holds it (same token, extended).
    /// A takeover sets the token one above the previous one. `Ok(None)`:
    /// another holder's lease is live.
    fn acquire_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        ttl: std::time::Duration,
    ) -> Result<Option<u64>, KoshaError> {
        let _ = (id, holder, ttl);
        Ok(Some(0))
    }

    /// Take the writer lease on `id` and record the holder's reachable HTTP
    /// base address (`http://host:port` or `https://host:port`) for write
    /// forwarding and strong-read tail routing (sharding v2 P2-1).
    fn acquire_writer_lease_with_address(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        holder_address: Option<&str>,
        ttl: std::time::Duration,
    ) -> Result<Option<u64>, KoshaError> {
        let _ = holder_address;
        self.acquire_writer_lease(id, holder, ttl)
    }

    /// Live writer-lease holder info (including `holder_address`) for `id`,
    /// or `Ok(None)` when no unexpired lease exists (sharding v2 P2-1).
    fn writer_lease_info(&self, id: &NamespaceId) -> Result<Option<WriterLeaseInfo>, KoshaError> {
        let _ = id;
        Ok(None)
    }

    /// Record or refresh an ingest pod's membership heartbeat (`kosha.ingest_members`,
    /// sharding v2 P2-1).
    fn heartbeat_ingest_member(
        &mut self,
        member: &IngestMember,
        ttl: std::time::Duration,
    ) -> Result<(), KoshaError> {
        let _ = (member, ttl);
        Ok(())
    }

    /// All ingest pods with unexpired heartbeats, ordered by `member_id`
    /// (sharding v2 P2-1).
    fn list_live_ingest_members(&self) -> Result<Vec<IngestMember>, KoshaError> {
        Ok(Vec::new())
    }

    /// Remove an ingest pod from `kosha.ingest_members` on graceful shutdown.
    fn remove_ingest_member(&mut self, member_id: &str) -> Result<(), KoshaError> {
        let _ = member_id;
        Ok(())
    }

    // ── Pinned query pool membership and readiness (#808) ─────────────────

    /// Record or refresh a pinned query pod's membership heartbeat
    /// (`kosha.pinned_members`, #808).
    fn heartbeat_pinned_member(
        &mut self,
        member: &PinnedMember,
        ttl: std::time::Duration,
    ) -> Result<(), KoshaError> {
        let _ = (member, ttl);
        Ok(())
    }

    /// All pinned query pods with unexpired heartbeats, ordered by `member_id`.
    fn list_live_pinned_members(&self) -> Result<Vec<PinnedMember>, KoshaError> {
        Ok(Vec::new())
    }

    /// Remove a pinned query pod (and its replica states) on graceful shutdown.
    fn remove_pinned_member(&mut self, member_id: &str) -> Result<(), KoshaError> {
        let _ = member_id;
        Ok(())
    }

    /// Record a pinned replica's readiness and QPS for `state.namespace`.
    fn upsert_pinned_replica_state(
        &mut self,
        state: &PinnedReplicaState,
    ) -> Result<(), KoshaError> {
        let _ = state;
        Ok(())
    }

    /// Remove a pinned replica's readiness state for `namespace` (on unpin or
    /// rendezvous reassignment).
    fn remove_pinned_replica_state(
        &mut self,
        namespace: &str,
        member_id: &str,
    ) -> Result<(), KoshaError> {
        let _ = (namespace, member_id);
        Ok(())
    }

    /// Per-replica readiness states for `namespace`, ordered by `member_id`.
    fn list_pinned_replica_states(
        &self,
        namespace: &str,
    ) -> Result<Vec<PinnedReplicaState>, KoshaError> {
        let _ = namespace;
        Ok(Vec::new())
    }

    /// Extend `holder`'s lease on `id` to `ttl` from now. `Ok(false)` when
    /// the lease is no longer `holder`'s under `token` (taken over).
    fn renew_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
        ttl: std::time::Duration,
    ) -> Result<bool, KoshaError> {
        let _ = (id, holder, token, ttl);
        Ok(true)
    }

    /// Expire `holder`'s lease now so a successor need not wait out the
    /// TTL. Keeps the row, and so the token. A no-op when the lease is no
    /// longer `holder`'s under `token`.
    fn release_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
    ) -> Result<(), KoshaError> {
        let _ = (id, holder, token);
        Ok(())
    }

    /// [`ControlStore::compare_and_swap_manifest`] that also checks the
    /// writer's fencing token, atomically with the swap: when a lease row
    /// exists for `id` with a different token, nothing is written and the
    /// result is [`KoshaError::Fenced`]. `token: None` is the plain CAS.
    fn compare_and_swap_manifest_fenced(
        &mut self,
        id: &NamespaceId,
        expected_version: u64,
        new_manifest: Manifest,
        token: Option<u64>,
    ) -> Result<(), KoshaError> {
        let _ = token;
        self.compare_and_swap_manifest(id, expected_version, new_manifest)
    }

    /// Atomically commit multiple manifest compare-and-swap operations in one
    /// all-or-nothing transaction (sharding v2 P3-3, used by online split,
    /// shard growth, and sharded branching). If any row fails its version or
    /// fencing check, no row is modified.
    fn compare_and_swap_manifests_batch(
        &mut self,
        ops: Vec<ManifestCasOp>,
    ) -> Result<(), KoshaError> {
        for op in ops {
            self.compare_and_swap_manifest_fenced(
                &op.namespace,
                op.expected_version,
                op.new_manifest,
                op.token,
            )?;
        }
        Ok(())
    }

    /// Remove a namespace and its manifest (`DELETE /v1/namespaces/{ns}`).
    ///
    /// Returns the manifest the namespace last committed (so the caller can
    /// reclaim its segment objects) and the namespace's *retired version*:
    /// the highest manifest version any deleted incarnation of this id
    /// reached, raised to at least `retire_at_least`. The store keeps that
    /// number after the namespace is gone, and every later incarnation of
    /// the same id (explicit create, `ensure_namespace`, or a CAS
    /// bootstrap) starts at `retired + 1`. Manifest versions therefore never
    /// repeat across a delete and re-create, which is what keeps caches
    /// keyed by `(namespace, version)` on query replicas from serving the
    /// deleted incarnation's data.
    ///
    /// The namespace's writer lease, if any, is revoked in the same step:
    /// expired with its token raised and no holder. A writer on another
    /// pod that held it fails its next renewal (every TTL/3) and so learns
    /// of the delete within that interval; until then it may acknowledge
    /// writes into the deleted incarnation, which the delete discards. Its
    /// CAS under the old token is fenced. The next holder takes the lease
    /// at once, above that token.
    ///
    /// `NamespaceNotFound` if the namespace does not exist.
    fn delete_namespace(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
    ) -> Result<(Manifest, u64), KoshaError> {
        let _ = retire_at_least;
        Err(KoshaError::NotFound(format!(
            "this control store cannot delete namespace {}",
            id.0
        )))
    }

    /// The retired version of `id` (see [`ControlStore::delete_namespace`]):
    /// `Some` when an incarnation of it was ever deleted, whether or not
    /// it exists again now. The default refuses, so a store that cannot
    /// say never passes a deleted namespace off as one never created.
    fn retired_version(&self, id: &NamespaceId) -> Result<Option<u64>, KoshaError> {
        Err(KoshaError::ControlPlane(format!(
            "this control store cannot report the retired version of {}",
            id.0
        )))
    }

    /// Remove a namespace and its manifest from the registry, returning the
    /// manifest it held (`Ok(None)` if there was no such namespace). Used by
    /// branch deletion (#208); the caller reclaims the namespace's own
    /// objects afterwards, keeping every one another manifest references
    /// (see [`branch::References`]).
    ///
    /// The default refuses, so a store that cannot delete never silently
    /// keeps a namespace the caller then reclaims the objects of.
    fn remove_namespace(&mut self, id: &NamespaceId) -> Result<Option<Manifest>, KoshaError> {
        Err(KoshaError::ControlPlane(format!(
            "this control store cannot remove namespace {}",
            id.0
        )))
    }

    // ── Deletion records (#347) ───────────────────────────────────────────
    //
    // See [`deletion`]. The defaults refuse, so a store without them never
    // drops a namespace while silently recording nothing.

    /// [`ControlStore::delete_namespace`] that also writes a pending
    /// [`deletion::DeletionRecord`] for it, atomically: either the
    /// namespace's rows are gone and the record exists, or nothing changed.
    /// The record's `last_version` is the returned retired version.
    fn delete_namespace_recorded(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
        deletion: &deletion::NewDeletion,
    ) -> Result<(Manifest, u64, deletion::DeletionRecord), KoshaError> {
        let _ = (retire_at_least, deletion);
        Err(KoshaError::ControlPlane(format!(
            "this control store cannot record the deletion of namespace {}",
            id.0
        )))
    }

    /// Write a pending record for a deletion that has no namespace row to
    /// remove with it: a tenant, or a namespace only its writer knew.
    fn begin_deletion(
        &mut self,
        deletion: &deletion::NewDeletion,
        last_version: u64,
    ) -> Result<deletion::DeletionRecord, KoshaError> {
        let _ = last_version;
        Err(KoshaError::ControlPlane(format!(
            "this control store cannot record the deletion of {}",
            deletion.subject
        )))
    }

    /// Record one storage-reclaim attempt on a pending record: count it,
    /// add `objects_deleted`, and either complete the record (`error` is
    /// `None`: storage is verified empty) or keep it pending with `error`.
    /// A completed record is returned unchanged. `NotFound` if there is no
    /// such record.
    fn record_deletion_attempt(
        &mut self,
        deletion_id: &str,
        objects_deleted: u64,
        error: Option<&str>,
    ) -> Result<deletion::DeletionRecord, KoshaError> {
        let _ = (objects_deleted, error);
        Err(KoshaError::ControlPlane(format!(
            "this control store holds no deletion record {deletion_id}"
        )))
    }

    /// One deletion record by id.
    fn deletion(&self, deletion_id: &str) -> Result<Option<deletion::DeletionRecord>, KoshaError> {
        Err(KoshaError::ControlPlane(format!(
            "this control store holds no deletion record {deletion_id}"
        )))
    }

    /// Deletion records matching `filter`, oldest first.
    fn deletions(
        &self,
        filter: &deletion::DeletionFilter,
    ) -> Result<Vec<deletion::DeletionRecord>, KoshaError> {
        let _ = filter;
        Err(KoshaError::ControlPlane(
            "this control store holds no deletion records".into(),
        ))
    }

    /// Up to `limit` deletion records of any state, in
    /// `(requested_at_ms, id)` order, strictly after `after` (from the
    /// first record when `None`). For readers that work through every
    /// record, such as each pod's cache purge (#347); see
    /// [`deletion::DeletionPosition`] for what the order does not promise.
    fn deletions_after(
        &self,
        after: Option<&deletion::DeletionPosition>,
        limit: u32,
    ) -> Result<Vec<deletion::DeletionRecord>, KoshaError> {
        let _ = (after, limit);
        Err(KoshaError::ControlPlane(
            "this control store holds no deletion records".into(),
        ))
    }

    /// Add `count` to a record's `exports_deleted` (#347).
    fn note_deletion_exports(&mut self, deletion_id: &str, count: u64) -> Result<(), KoshaError> {
        let _ = count;
        Err(KoshaError::ControlPlane(format!(
            "this control store holds no deletion record {deletion_id}"
        )))
    }

    // ── Pod registry and per-pod acknowledgements (#347) ─────────────────

    /// Insert or refresh this pod's row in the pod registry, stamped with
    /// the store's clock.
    fn heartbeat_pod(&mut self, pod: &deletion::PodHeartbeat) -> Result<(), KoshaError> {
        Err(KoshaError::ControlPlane(format!(
            "this control store has no pod registry (pod {})",
            pod.pod_id
        )))
    }

    /// Record that `pod_id` purged its cached copies of a deletion's
    /// subject. Idempotent.
    fn acknowledge_deletion(&mut self, deletion_id: &str, pod_id: &str) -> Result<(), KoshaError> {
        let _ = pod_id;
        Err(KoshaError::ControlPlane(format!(
            "this control store cannot acknowledge deletion {deletion_id}"
        )))
    }

    /// Who acknowledged `deletion_id`, against the pods whose last
    /// heartbeat is under `live_within_ms` old by the store's clock.
    fn deletion_ack_status(
        &self,
        deletion_id: &str,
        live_within_ms: u64,
    ) -> Result<deletion::AckStatus, KoshaError> {
        let _ = live_within_ms;
        Err(KoshaError::ControlPlane(format!(
            "this control store cannot report acknowledgements of {deletion_id}"
        )))
    }

    /// Complete a record that waits only for acknowledgements once every
    /// live pod (as [`Self::deletion_ack_status`] counts them) has
    /// acknowledged it, atomically with that check. Returns the record as
    /// it is afterwards; unchanged when it is not ready.
    fn finalize_deletion(
        &mut self,
        deletion_id: &str,
        live_within_ms: u64,
    ) -> Result<deletion::DeletionRecord, KoshaError> {
        let _ = live_within_ms;
        Err(KoshaError::ControlPlane(format!(
            "this control store cannot finalize deletion {deletion_id}"
        )))
    }

    // ── Exports (#347) ───────────────────────────────────────────────────

    /// Record a new, pending export.
    fn create_export(
        &mut self,
        export: &export::NewExport,
    ) -> Result<export::ExportRecord, KoshaError> {
        Err(KoshaError::ControlPlane(format!(
            "this control store cannot record exports (namespace {})",
            export.namespace
        )))
    }

    /// One export by id, pins and upload URL included.
    fn export(&self, export_id: &str) -> Result<Option<export::ExportRecord>, KoshaError> {
        Err(KoshaError::ControlPlane(format!(
            "this control store holds no export {export_id}"
        )))
    }

    /// Exports matching `filter`, oldest first, pins included. A store
    /// without exports has none: segment GC asks every store for the pins
    /// of active exports.
    fn exports(
        &self,
        filter: &export::ExportFilter,
    ) -> Result<Vec<export::ExportRecord>, KoshaError> {
        let _ = filter;
        Ok(Vec::new())
    }

    /// Apply `update`; `Ok(None)` when there is no such export (or, with
    /// `update.holder`, when another pod holds the claim).
    fn update_export(
        &mut self,
        export_id: &str,
        update: &export::ExportUpdate,
    ) -> Result<Option<export::ExportRecord>, KoshaError> {
        let _ = update;
        Err(KoshaError::ControlPlane(format!(
            "this control store holds no export {export_id}"
        )))
    }

    /// Claim an active export for `holder`: it is pending, or running with
    /// a claim older than `stale_after_ms` (its pod died), or already
    /// `holder`'s. Marks it running, bumps `attempts` (unless `holder`
    /// already had it) and refreshes the claim time. `Ok(None)` when it is
    /// not claimable.
    fn claim_export(
        &mut self,
        export_id: &str,
        holder: &str,
        stale_after_ms: u64,
    ) -> Result<Option<export::ExportRecord>, KoshaError> {
        let _ = (holder, stale_after_ms);
        Err(KoshaError::ControlPlane(format!(
            "this control store holds no export {export_id}"
        )))
    }

    /// Remove export rows for good (hard delete of their namespace or
    /// tenant). Returns how many went.
    fn delete_exports(&mut self, export_ids: &[String]) -> Result<u64, KoshaError> {
        if export_ids.is_empty() {
            return Ok(0);
        }
        Err(KoshaError::ControlPlane(
            "this control store holds no exports".into(),
        ))
    }

    // ── Namespace aliases (#707) ──────────────────────────────────────────

    /// All aliases for `tenant` as `alias_name -> sorted tenant-relative
    /// namespace names`.
    fn list_aliases(
        &self,
        _tenant: &str,
    ) -> Result<std::collections::BTreeMap<String, Vec<String>>, KoshaError> {
        Ok(std::collections::BTreeMap::new())
    }

    /// Map `alias` to `namespace` (both tenant-relative) within `tenant`.
    /// Idempotent if the mapping already exists.
    fn add_alias(
        &mut self,
        _tenant: &str,
        _alias: &str,
        _namespace: &str,
    ) -> Result<(), KoshaError> {
        Ok(())
    }

    /// Remove the mapping `(alias, namespace)` within `tenant`. Returns `true`
    /// if a mapping was removed.
    fn remove_alias(
        &mut self,
        _tenant: &str,
        _alias: &str,
        _namespace: &str,
    ) -> Result<bool, KoshaError> {
        Ok(false)
    }

    /// Remove every alias pointing to `namespace` within `tenant`.
    fn remove_aliases_for_namespace(
        &mut self,
        _tenant: &str,
        _namespace: &str,
    ) -> Result<(), KoshaError> {
        Ok(())
    }

    // ── Tenant-scoped synonym sets (#947) ─────────────────────────────────

    /// Create or replace a named synonym set for `tenant`.
    fn put_synonym_set(
        &mut self,
        _tenant: &str,
        _name: &str,
        _rules: Vec<String>,
    ) -> Result<SynonymSet, KoshaError> {
        Err(KoshaError::ControlPlane(
            "this control store holds no synonym sets".into(),
        ))
    }

    /// Fetch one synonym set by `(tenant, name)`.
    fn get_synonym_set(
        &self,
        _tenant: &str,
        _name: &str,
    ) -> Result<Option<SynonymSet>, KoshaError> {
        Ok(None)
    }

    /// Fetch a batch of named synonym sets for `tenant` (used on the query path
    /// to resolve only the sets referenced by an active namespace schema).
    fn get_synonym_sets(
        &self,
        tenant: &str,
        names: &[String],
    ) -> Result<std::collections::BTreeMap<String, SynonymSet>, KoshaError> {
        let mut out = std::collections::BTreeMap::new();
        for name in names {
            if let Some(set) = self.get_synonym_set(tenant, name)? {
                out.insert(name.clone(), set);
            }
        }
        Ok(out)
    }

    /// Paginated listing of synonym sets for `tenant`, ordered by `name`.
    /// Returns `(page, has_more)`.
    fn list_synonym_sets(
        &self,
        _tenant: &str,
        _prefix: Option<&str>,
        _after: Option<&str>,
        _limit: usize,
    ) -> Result<(Vec<SynonymSetSummary>, bool), KoshaError> {
        Ok((Vec::new(), false))
    }

    /// Delete one synonym set by `(tenant, name)`. Returns `true` if removed.
    fn delete_synonym_set(&mut self, _tenant: &str, _name: &str) -> Result<bool, KoshaError> {
        Ok(false)
    }

    /// Delete every synonym set belonging to `tenant` (used by tenant erasure).
    /// Returns the number of sets removed.
    fn delete_tenant_synonym_sets(&mut self, _tenant: &str) -> Result<u64, KoshaError> {
        Ok(0)
    }
}

/// The manifest version a new incarnation of a namespace starts at, given
/// the version its last deleted incarnation retired at (`None` if it was
/// never deleted). See [`ControlStore::delete_namespace`].
pub fn initial_manifest_version(retired: Option<u64>) -> u64 {
    retired.map_or(0, |v| v.saturating_add(1))
}

// ─── Identifiers ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct NamespaceId(pub String);
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SegmentId(pub String);
/// A document id. On the wire it may also be a non-negative integer
/// (#825), stored as its decimal string, so `1` and `"1"` are the same
/// document.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct DocumentId(pub String);

impl<'de> Deserialize<'de> for DocumentId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl serde::de::Visitor<'_> for Visitor {
            type Value = DocumentId;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a string or non-negative integer document id")
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<DocumentId, E> {
                Ok(DocumentId(v.to_string()))
            }
            fn visit_string<E: serde::de::Error>(self, v: String) -> Result<DocumentId, E> {
                Ok(DocumentId(v))
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<DocumentId, E> {
                Ok(DocumentId(v.to_string()))
            }
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<DocumentId, E> {
                u64::try_from(v)
                    .map(|v| DocumentId(v.to_string()))
                    .map_err(|_| E::custom("a numeric document id must be non-negative"))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

impl DocumentId {
    /// The id a JSON value names (#825): a string as it is, a non-negative
    /// integer as its decimal string, so `1` and `"1"` name the same
    /// document wherever an id is accepted. `None` for anything else
    /// (a negative or fractional number, `null`, an array or object).
    pub fn from_json(value: &serde_json::Value) -> Option<DocumentId> {
        match value {
            serde_json::Value::String(id) => Some(DocumentId(id.clone())),
            serde_json::Value::Number(n) => n.as_u64().map(|id| DocumentId(id.to_string())),
            _ => None,
        }
    }
}

/// `deserialize_with` for a list of document ids (#825): each may be a
/// string or a non-negative integer, as [`DocumentId`] accepts, and comes
/// back as the id's string form.
pub fn deserialize_document_ids<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<String>, D::Error> {
    let ids = Vec::<DocumentId>::deserialize(deserializer)?;
    Ok(ids.into_iter().map(|id| id.0).collect())
}

/// Canonical form of a UUID field value (#825): lowercase, hyphenated.
/// Accepts any case, with or without hyphens or surrounding braces.
pub fn canonical_uuid(value: &str) -> Option<String> {
    let trimmed = value.trim();
    let inner = trimmed
        .strip_prefix('{')
        .and_then(|v| v.strip_suffix('}'))
        .unwrap_or(trimmed);
    let hex: String = inner.chars().filter(|c| *c != '-').collect();
    let hyphens_ok = !inner.contains('-')
        || inner.len() == 36 && [8, 13, 18, 23].iter().all(|&i| inner.as_bytes()[i] == b'-');
    if hex.len() != 32 || !hyphens_ok || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let hex = hex.to_ascii_lowercase();
    Some(format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    ))
}

/// The largest `Uint` field value (#825) a write accepts: integer filter
/// columns hold `i64`, so a larger value could be stored but never
/// filtered, sorted or aggregated on.
pub const MAX_UINT_FIELD_VALUE: u64 = i64::MAX as u64;

/// The value of a `Uint` field (#825): decimal digits, optionally with
/// surrounding whitespace and a leading `+`, from 0 to `u64::MAX`. No
/// sign, fraction, exponent or empty value.
pub fn parse_uint(value: &str) -> Option<u64> {
    let trimmed = value.trim();
    let digits = trimmed.strip_prefix('+').unwrap_or(trimmed);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// Canonical form of a `Bytes` field value (#825): standard, padded
/// base64 (RFC 4648 section 4). Accepts the standard or the URL-safe
/// alphabet, padded or not, with surrounding whitespace; `None` when the
/// value is not base64.
pub fn canonical_bytes(value: &str) -> Option<String> {
    use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig, STANDARD};
    use base64::engine::DecodePaddingMode;
    use base64::Engine as _;
    const LENIENT: GeneralPurposeConfig =
        GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent);
    const STANDARD_LENIENT: GeneralPurpose =
        GeneralPurpose::new(&base64::alphabet::STANDARD, LENIENT);
    const URL_SAFE_LENIENT: GeneralPurpose =
        GeneralPurpose::new(&base64::alphabet::URL_SAFE, LENIENT);
    let trimmed = value.trim();
    let bytes = STANDARD_LENIENT
        .decode(trimmed)
        .or_else(|_| URL_SAFE_LENIENT.decode(trimmed))
        .ok()?;
    Some(STANDARD.encode(bytes))
}

/// Bring a written field to the form it is stored in (#825), before
/// anything reads it: a `Uuid` becomes a canonical lowercase hyphenated
/// `Keyword`, a `Uint` a canonical decimal `Integer` (refused above
/// [`MAX_UINT_FIELD_VALUE`]), and a `Bytes` value canonical padded
/// base64. Other fields are left as they are. The error names the field
/// and its value; the caller adds the document.
pub fn normalize_written_field(field: &mut Field) -> Result<(), String> {
    match field.field_type {
        FieldType::Uuid => {
            field.value = canonical_uuid(&field.value).ok_or_else(|| {
                format!(
                    "uuid field {:?}: {:?} is not a UUID",
                    field.name, field.value
                )
            })?;
            field.field_type = FieldType::Keyword;
        }
        FieldType::Uint => {
            let value = parse_uint(&field.value).ok_or_else(|| {
                format!(
                    "uint field {:?}: {:?} is not an unsigned integer",
                    field.name, field.value
                )
            })?;
            if value > MAX_UINT_FIELD_VALUE {
                return Err(format!(
                    "uint field {:?}: {value} is above {MAX_UINT_FIELD_VALUE}, the largest \
                     value an integer filter column holds; store identifiers such as \
                     64-bit hashes as a Keyword",
                    field.name
                ));
            }
            field.value = value.to_string();
            field.field_type = FieldType::Integer;
        }
        FieldType::Bytes => {
            field.value = canonical_bytes(&field.value)
                .ok_or_else(|| format!("bytes field {:?}: the value is not base64", field.name))?;
        }
        _ => {}
    }
    Ok(())
}

// ─── Document model ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FieldType {
    Text,
    Keyword,
    Integer,
    Float,
    Date,
    Boolean,
    Vector,
    /// A latitude/longitude pair (issue #212). Accepted as `"lat,lon"`,
    /// `{"lat": .., "lon": ..}` or GeoJSON `[lon, lat]`; stored as given and
    /// copied into the filter columns as the canonical `"lat,lon"` text,
    /// where `geo_distance` filters and geo decays read it.
    GeoPoint,
    /// A sparse vector (G07, #806): `{"indices": [u32..], "values":
    /// [f32..]}`, searched exactly by dot product with `sparse_knn`.
    SparseVector,
    /// A UUID (#825). Accepted on writes only: canonicalized to lowercase
    /// hyphenated form and stored as a `Keyword`. Filters compare it as a
    /// keyword, so `term`/`terms` must use that canonical form.
    Uuid,
    /// An unsigned integer (#825). Accepted on writes only: validated (0 to
    /// [`MAX_UINT_FIELD_VALUE`]), canonicalized to its decimal digits and
    /// stored as an `Integer`, so filters, sorts and aggregations treat it
    /// as one.
    Uint,
    /// Arbitrary bytes (#825), sent as base64 and stored as canonical padded
    /// base64. Stored only: never tokenized and never in a filter column,
    /// so it is returned with the document but no filter, sort or
    /// aggregation sees it.
    Bytes,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Field {
    pub name: String,
    pub field_type: FieldType,
    pub value: String,
}

impl Field {
    pub fn text(n: impl Into<String>, v: impl Into<String>) -> Self {
        Self {
            name: n.into(),
            field_type: FieldType::Text,
            value: v.into(),
        }
    }
    pub fn keyword(n: impl Into<String>, v: impl Into<String>) -> Self {
        Self {
            name: n.into(),
            field_type: FieldType::Keyword,
            value: v.into(),
        }
    }
    pub fn integer(n: impl Into<String>, v: i64) -> Self {
        Self {
            name: n.into(),
            field_type: FieldType::Integer,
            value: v.to_string(),
        }
    }
    pub fn float_val(n: impl Into<String>, v: f64) -> Self {
        Self {
            name: n.into(),
            field_type: FieldType::Float,
            value: v.to_string(),
        }
    }
    pub fn date_val(n: impl Into<String>, v: impl Into<String>) -> Self {
        Self {
            name: n.into(),
            field_type: FieldType::Date,
            value: v.into(),
        }
    }
    pub fn boolean(n: impl Into<String>, v: bool) -> Self {
        Self {
            name: n.into(),
            field_type: FieldType::Boolean,
            value: v.to_string(),
        }
    }
    pub fn geo_point(n: impl Into<String>, lat: f64, lon: f64) -> Self {
        Self {
            name: n.into(),
            field_type: FieldType::GeoPoint,
            value: rank::canonical_geo(lat, lon),
        }
    }
    pub fn vector(n: impl Into<String>, v: Vec<f32>) -> Self {
        Self {
            name: n.into(),
            field_type: FieldType::Vector,
            value: serde_json::to_string(&v).unwrap_or_default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Document {
    pub id: DocumentId,
    pub fields: Vec<Field>,
}

// ─── Inverted index types (with positions for phrase queries) ──────────────

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Term(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Posting {
    pub doc_id: u32,
    pub term_frequency: u32,
    pub positions: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Bm25Params {
    pub k1: f64,
    pub b: f64,
}

impl Default for Bm25Params {
    fn default() -> Self {
        Self { k1: 1.2, b: 0.75 }
    }
}

/// Per-request BM25 overrides (`SearchQuery::bm25_params`).
///
/// Each parameter is optional. A parameter the request leaves out falls
/// back to the value the segment was built with (`Footer::bm25_params`,
/// 1.2 / 0.75 unless the namespace was built with other values), so a
/// request that says nothing scores exactly as the segment's owner
/// configured it, and `{"k1": 2.0}` changes `k1` alone.
///
/// Nothing on disk depends on these values: postings store raw term
/// frequencies and block summaries store `max_tf` / `min_field_length`,
/// so both the score and the block-max WAND ceiling are computed from the
/// effective parameters at query time.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Bm25Overrides {
    /// Term-frequency saturation. Must be finite and `>= 0`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub k1: Option<f64>,
    /// Length normalization. Must be finite and within `[0, 1]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub b: Option<f64>,
    /// Where IDF and `avgdl` come from (issue #246). Omitted means the
    /// engine default ([`Bm25StatsScope::Namespace`] unless the server
    /// runs with `KOSHA_BM25_STATS=segment`). Not serialized when omitted,
    /// so result-cache keys of requests that don't set it are unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stats: Option<Bm25StatsScope>,
}

/// Which corpus BM25's collection statistics (`N`, `df`, `avgdl`) are
/// taken from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Bm25StatsScope {
    /// Summed over every segment of the namespace's manifest, so a
    /// document scores the same whichever segment it landed in and scores
    /// from different segments can be merged by value.
    #[default]
    Namespace,
    /// Each segment's own `N`, `df` and `avgdl` — the pre-#246 behavior,
    /// kept as a debug / A-B switch. Scores from different segments are
    /// not comparable under this scope.
    Segment,
}

impl Bm25StatsScope {
    /// Parse the wire / env spelling (`namespace` or `segment`).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "namespace" => Some(Self::Namespace),
            "segment" => Some(Self::Segment),
            _ => None,
        }
    }
}

impl Bm25Overrides {
    /// Both parameters set explicitly.
    pub fn new(k1: f64, b: f64) -> Self {
        Self {
            k1: Some(k1),
            b: Some(b),
            stats: None,
        }
    }

    /// Reject values BM25 is not defined for. A negative `k1` or a `b`
    /// outside `[0, 1]` can make the length-normalization denominator zero
    /// or negative, producing infinite / negative scores, and breaks the
    /// monotonicity the block-max WAND upper bound relies on — so these
    /// are refused rather than clamped.
    pub fn validate(&self) -> Result<(), String> {
        if let Some(k1) = self.k1 {
            if !k1.is_finite() || k1 < 0.0 {
                return Err(format!(
                    "bm25_params.k1 must be a finite number >= 0, got {k1}"
                ));
            }
        }
        if let Some(b) = self.b {
            if !b.is_finite() || !(0.0..=1.0).contains(&b) {
                return Err(format!(
                    "bm25_params.b must be a finite number between 0 and 1, got {b}"
                ));
            }
        }
        Ok(())
    }

    /// The effective parameters for a segment built with `base`.
    pub fn resolve(&self, base: &Bm25Params) -> Bm25Params {
        Bm25Params {
            k1: self.k1.unwrap_or(base.k1),
            b: self.b.unwrap_or(base.b),
        }
    }
}

impl From<Bm25Params> for Bm25Overrides {
    fn from(p: Bm25Params) -> Self {
        Self::new(p.k1, p.b)
    }
}

// ─── Filter types ──────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum FilterClause {
    Term {
        term: std::collections::HashMap<String, String>,
    },
    Terms {
        terms: std::collections::HashMap<String, Vec<String>>,
    },
    Range {
        range: std::collections::HashMap<String, RangeBound>,
    },
    Bool {
        bool: BoolFilter,
    },
    MatchAll {
        match_all: Option<serde_json::Value>,
    },
    /// The document's id is one of `values`: OpenSearch's `ids` query, and
    /// `term` / `terms` on `_id`.
    Ids {
        ids: IdsFilter,
    },
    /// The document has a value for the field.
    Exists {
        exists: ExistsFilter,
    },
    /// The field's value (or, for a list value, one of its elements)
    /// starts with a given string. See [`PrefixFilter`].
    Prefix {
        prefix: PrefixFilter,
    },
    /// The field's value (or one of its list elements) matches a
    /// gitignore-style glob. See [`GlobFilter`].
    Glob {
        glob: GlobFilter,
    },
    /// The field's value (or one of its list elements) matches a regular
    /// expression (#813). See [`RegexFilter`].
    Regex {
        regex: RegexFilter,
    },
    /// A `GeoPoint` field within `distance` of a point (issue #212).
    GeoDistance {
        geo_distance: GeoDistanceFilter,
    },
    /// A `GeoPoint` field inside a latitude/longitude bounding box (issue #944).
    GeoBoundingBox {
        geo_bounding_box: GeoBoundingBoxFilter,
    },
    /// A `GeoPoint` field inside a simple polygon or GeoJSON `Polygon` (issue #944).
    GeoPolygon {
        geo_polygon: GeoPolygonFilter,
    },
    /// A `Text` field holds all (or any) of a list of indexed tokens. See
    /// [`ContainsTokensFilter`].
    ContainsTokens {
        contains_tokens: ContainsTokensFilter,
    },
    /// A `Text` field holds a list of indexed tokens at consecutive
    /// positions (an exact phrase). See [`ContainsTokenSequenceFilter`].
    ContainsTokenSequence {
        contains_token_sequence: ContainsTokenSequenceFilter,
    },
    /// A `Text` field holds tokens at positions that satisfy a span query
    /// (#716). See [`SpansFilter`].
    Spans {
        spans: SpansFilter,
    },
    /// One element of an array of objects passes a clause (#717). See
    /// [`NestedFilter`].
    Nested {
        nested: NestedFilter,
    },
}

/// Whether a [`ContainsTokensFilter`] needs every token or any one of them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TokenMatchMode {
    #[default]
    All,
    Any,
}

/// Body of a `contains_tokens` clause: the document's `field` holds every
/// token (`"mode": "all"`, the default) or at least one (`"any"`).
///
/// ```json
/// {"contains_tokens": {"field": "body", "tokens": ["breach", "contract"], "mode": "all"}}
/// ```
///
/// Tokens are matched as indexed terms, without running them through the
/// field's analyzer: send them already analyzed (lower-cased, split) the
/// way the field was. With `last_as_prefix`, the last token matches every
/// indexed term that starts with it.
///
/// Unlike the query text, this is a filter: it does not score, and it
/// combines with every other clause inside `bool` (including `must_not`)
/// and inside a kNN filter. It reads the field's own postings, so a
/// segment written before per-field indexes (#249) answers from the
/// combined index of all `Text` fields. The field `_all` (or `*`) names
/// the combined index on purpose.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContainsTokensFilter {
    pub field: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tokens: Vec<String>,
    /// Instead of `tokens`: text each segment runs through `field`'s own
    /// analyzer (#715), so the caller need not know how it was analyzed.
    /// Text that analyzes to no tokens (only stopwords) matches nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default)]
    pub mode: TokenMatchMode,
    /// With `"mode": "any"`: at least this many of the tokens (default 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum_should_match: Option<usize>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub last_as_prefix: bool,
}

/// Body of a `contains_token_sequence` clause: the document's `field`
/// holds `tokens` at consecutive positions within one value.
///
/// ```json
/// {"contains_token_sequence": {"field": "body", "tokens": ["new", "york"]}}
/// ```
///
/// Tokens are matched as indexed terms, as in [`ContainsTokensFilter`].
/// A sequence never matches across two values of a field (or, on the
/// combined index, across two fields): consecutive values are
/// [`fields::DEFAULT_POSITION_GAP`] positions apart. The exception is a
/// segment written before per-field indexes (#249), whose values all
/// start at position 0, exactly as for `match_phrase` there.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContainsTokenSequenceFilter {
    pub field: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tokens: Vec<String>,
    /// Instead of `tokens`: a phrase analyzed with `field`'s analyzer in
    /// each segment (#715). Positions a stop filter removed stay gaps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    /// How far the tokens may move from their places in the phrase, in
    /// positions summed over the tokens (`match_phrase` `slop`): `0` is
    /// an exact phrase, and two swapped tokens cost 2.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub slop: u32,
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}

/// Body of a `spans` clause (#716): the document's `field` holds tokens
/// at positions that satisfy `query`, OpenSearch's `span_*` and
/// `intervals` queries as a filter.
///
/// ```json
/// {"spans": {"field": "body", "query": {"near": {
///     "clauses": [{"term": "breach"}, {"prefix": {"value": "contract"}}],
///     "slop": 3, "in_order": true}}}}
/// ```
///
/// A span is a run of positions. `term`, `prefix` and `wildcard` match
/// indexed terms without analysis, one position each; `match` is text
/// run through the field's analyzer and matched as a `near` of its
/// tokens. `near` matches one span of each clause with at most `slop`
/// positions between them in total (no limit when absent), in clause
/// order and without overlap when `in_order`, as Lucene's span near
/// does; `or` matches any clause; `not` an `include` span that no
/// `exclude` span overlaps (with `pre` / `post` positions around it);
/// `first` a span ending at or before position `end`. Spans never join
/// two values of a field. The clause does not score.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpansFilter {
    pub field: String,
    pub query: SpanQuery,
}

/// Body of a `nested` clause: some one element of the objects at `path`
/// passes `query` on its own, as OpenSearch's `nested` query requires
/// (#717). `query` names the element's leaves by their full dotted path.
///
/// ```json
/// {"nested": {"path": "numbers", "query": {"bool": {"must": [
///     {"term": {"numbers.prefix": "415"}},
///     {"range": {"numbers.start": {"lte": 2000}}},
///     {"range": {"numbers.end": {"gte": 2000}}}]}}}}
/// ```
///
/// `path` is a nested container field (see [`crate::nested`]) or a path
/// inside one. `query` is evaluated against each element's leaves, so
/// text, `ids` and `spans` clauses (which read postings) are refused.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NestedFilter {
    pub path: String,
    pub query: Box<FilterClause>,
}

/// Most terms a `prefix` / `wildcard` span expands to in one segment when
/// it sets no `max_expansions` (OpenSearch's clause limit). Past it the
/// clause is refused.
pub const DEFAULT_SPAN_EXPANSIONS: usize = 1024;

/// Most clauses, at every depth, in one `spans` query.
pub const MAX_SPAN_CLAUSES: usize = 1024;

/// One node of a [`SpansFilter`] query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpanQuery {
    Term(String),
    Match(SpanMatch),
    Prefix(SpanMultiTerm),
    Wildcard(SpanMultiTerm),
    Near(SpanNear),
    Or(Vec<SpanQuery>),
    Not(SpanNot),
    First(SpanFirst),
}

/// `match`: analyzed text, its tokens within `slop` positions of each
/// other (no limit when absent), in order when `ordered`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpanMatch {
    pub text: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ordered: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slop: Option<u32>,
}

/// `prefix` / `wildcard` (`*` any run, `?` one character, `\` escapes):
/// every indexed term the value matches.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpanMultiTerm {
    pub value: String,
    /// Lower-case `value` first when the field's analyzer lower-cases,
    /// as OpenSearch's intervals `prefix` and `wildcard` do.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub normalize: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_expansions: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpanNear {
    pub clauses: Vec<SpanQuery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slop: Option<u32>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_order: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpanNot {
    pub include: Box<SpanQuery>,
    pub exclude: Box<SpanQuery>,
    /// Positions before `include` that `exclude` may not reach; negative
    /// lets it overlap `include`'s start by that many.
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub pre: i32,
    /// As `pre`, after `include`'s end.
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub post: i32,
}

fn is_zero_i32(v: &i32) -> bool {
    *v == 0
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpanFirst {
    pub query: Box<SpanQuery>,
    pub end: u32,
}

impl SpanQuery {
    /// Reject an empty term or group, and a query over
    /// [`MAX_SPAN_CLAUSES`] clauses.
    pub fn check(&self) -> Result<(), String> {
        self.check_counted(&mut 0)
    }

    fn check_counted(&self, seen: &mut usize) -> Result<(), String> {
        *seen += 1;
        if *seen > MAX_SPAN_CLAUSES {
            return Err(format!(
                "a `spans` query has more than {MAX_SPAN_CLAUSES} clauses"
            ));
        }
        match self {
            Self::Term(t) if t.is_empty() => Err("`spans` term must be non-empty".into()),
            Self::Term(_) | Self::Match(_) => Ok(()),
            Self::Prefix(m) | Self::Wildcard(m) => {
                if m.value.is_empty() {
                    Err("`spans` prefix / wildcard value must be non-empty".into())
                } else if m.max_expansions == Some(0) {
                    Err("`spans` max_expansions must be >= 1".into())
                } else {
                    Ok(())
                }
            }
            Self::Near(SpanNear { clauses, .. }) | Self::Or(clauses) => {
                if clauses.is_empty() {
                    return Err("`spans` near / or needs at least one clause".into());
                }
                clauses.iter().try_for_each(|c| c.check_counted(seen))
            }
            Self::Not(n) => {
                n.include.check_counted(seen)?;
                n.exclude.check_counted(seen)
            }
            Self::First(f) => f.query.check_counted(seen),
        }
    }

    /// Push the inverted-index keys of every `term` (see
    /// [`FilterClause::token_filter_terms`]); `false` when a clause's
    /// terms are only known per segment.
    fn collect_terms(&self, field: &str, out: &mut Vec<String>) -> bool {
        match self {
            Self::Term(t) => {
                out.push(token_filter_key(field, t));
                if !is_all_field(field) {
                    out.push(t.clone());
                }
                true
            }
            Self::Match(_) | Self::Prefix(_) | Self::Wildcard(_) => false,
            Self::Near(SpanNear { clauses, .. }) | Self::Or(clauses) => {
                clauses.iter().all(|c| c.collect_terms(field, out))
            }
            Self::Not(n) => {
                n.include.collect_terms(field, out) && n.exclude.collect_terms(field, out)
            }
            Self::First(f) => f.query.collect_terms(field, out),
        }
    }
}

/// The inverted-index key of `token` in `field`: its per-field key, or the
/// plain term for the combined index (`_all` / `*`).
pub fn token_filter_key(field: &str, token: &str) -> String {
    if is_all_field(field) {
        token.to_string()
    } else {
        fields::field_term_key(field, token)
    }
}

/// Whether a token clause's `field` names the combined index.
pub fn is_all_field(field: &str) -> bool {
    field == fields::ALL_FIELD || field == "*"
}

fn check_token_clause(
    kind: &str,
    field: &str,
    tokens: &[String],
    text: Option<&str>,
) -> Result<(), String> {
    if field.is_empty() || field.contains('\0') {
        return Err(format!("`{kind}` needs a non-empty `field`"));
    }
    if text.is_some() {
        if !tokens.is_empty() {
            return Err(format!("`{kind}` takes one of `tokens`, `text`"));
        }
        return Ok(());
    }
    if tokens.is_empty() {
        return Err(format!("`{kind}` needs at least one token (or `text`)"));
    }
    if tokens.iter().any(|t| t.is_empty()) {
        return Err(format!("`{kind}` tokens must be non-empty strings"));
    }
    Ok(())
}

/// Body of a `geo_distance` clause, in Elasticsearch's shape:
/// `{"distance": "10km", "<field>": {"lat": .., "lon": ..}}`. The point may
/// also be `"lat,lon"` or GeoJSON `[lon, lat]`; the distance a number of
/// meters or a string with a unit (`m`, `km`, `mi`, ...).
#[derive(Debug, Clone, PartialEq)]
pub struct GeoDistanceFilter {
    pub field: String,
    pub lat: f64,
    pub lon: f64,
    /// Meters.
    pub distance: f64,
}

impl Serialize for GeoDistanceFilter {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("distance", &self.distance)?;
        map.serialize_entry(
            &self.field,
            &serde_json::json!({"lat": self.lat, "lon": self.lon}),
        )?;
        map.end()
    }
}

impl<'de> Deserialize<'de> for GeoDistanceFilter {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let mut obj = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;
        let distance = obj
            .remove("distance")
            .ok_or_else(|| D::Error::custom("geo_distance needs a \"distance\""))?;
        let distance = rank::parse_distance_meters(&distance)
            .filter(|d| d.is_finite() && *d >= 0.0)
            .ok_or_else(|| {
                D::Error::custom(format!(
                    "geo_distance.distance {distance} is not a distance (e.g. \"10km\" or meters)"
                ))
            })?;
        // Elasticsearch options that only change precision are accepted
        // and ignored; everything else is the field.
        obj.remove("distance_type");
        obj.remove("validation_method");
        let mut fields = obj.into_iter();
        let (field, point) = fields
            .next()
            .ok_or_else(|| D::Error::custom("geo_distance needs a field and a point"))?;
        if let Some((extra, _)) = fields.next() {
            return Err(D::Error::custom(format!(
                "geo_distance takes one field, found `{field}` and `{extra}`"
            )));
        }
        let (lat, lon) = match &point {
            serde_json::Value::String(s) => rank::parse_geo_str(s),
            other => rank::parse_geo_json(other),
        }
        .ok_or_else(|| {
            D::Error::custom(format!(
                "geo_distance point for `{field}` must be {{\"lat\": .., \"lon\": ..}}, \"lat,lon\" or [lon, lat] within range"
            ))
        })?;
        Ok(Self {
            field,
            lat,
            lon,
            distance,
        })
    }
}

impl FilterClause {
    /// Call `f` with every field name this clause (recursively) reads.
    pub fn for_each_field(&self, f: &mut impl FnMut(&str)) {
        match self {
            Self::Term { term } => term.keys().for_each(|k| f(k)),
            Self::Terms { terms } => terms.keys().for_each(|k| f(k)),
            Self::Range { range } => range.keys().for_each(|k| f(k)),
            Self::Exists { exists } => f(&exists.field),
            Self::GeoDistance { geo_distance } => f(&geo_distance.field),
            Self::GeoBoundingBox { geo_bounding_box } => f(&geo_bounding_box.field),
            Self::GeoPolygon { geo_polygon } => f(&geo_polygon.field),
            Self::Prefix { prefix } => f(&prefix.field),
            Self::Glob { glob }
            | Self::Regex {
                regex: RegexFilter(glob),
            } => f(&glob.field),
            // Token clauses read postings, never filter columns.
            Self::MatchAll { .. }
            | Self::Ids { .. }
            | Self::ContainsTokens { .. }
            | Self::ContainsTokenSequence { .. }
            | Self::Spans { .. } => {}
            Self::Bool { bool } => {
                for clause in bool.must.iter().chain(&bool.must_not).chain(&bool.should) {
                    clause.for_each_field(f);
                }
            }
            // The container column, under whichever prefix of the path
            // names it, and the element leaves the query reads.
            Self::Nested { nested } => {
                for (container, _) in crate::nested::container_splits(&nested.path) {
                    f(container);
                }
                nested.query.for_each_field(f);
            }
        }
    }

    /// Call `f` with every field a token clause (recursively) reads from
    /// the postings. `_all` / `*` included.
    pub fn for_each_token_field(&self, f: &mut impl FnMut(&str)) {
        match self {
            Self::ContainsTokens { contains_tokens } => f(&contains_tokens.field),
            Self::ContainsTokenSequence {
                contains_token_sequence,
            } => f(&contains_token_sequence.field),
            Self::Spans { spans } => f(&spans.field),
            Self::Bool { bool } => {
                for clause in bool.must.iter().chain(&bool.must_not).chain(&bool.should) {
                    clause.for_each_token_field(f);
                }
            }
            _ => {}
        }
    }

    /// Reject a clause naming a store-only field (#727): it has no column
    /// or postings, so it would silently match nothing.
    pub fn check_indexed(&self, analysis: &AnalysisConfig) -> Result<(), KoshaError> {
        if analysis.unindexed.is_empty() {
            return Ok(());
        }
        let mut bad = None;
        let mut check = |field: &str| {
            if bad.is_none() && !analysis.is_indexed(field) {
                bad = Some(field.to_string());
            }
        };
        self.for_each_field(&mut check);
        self.for_each_token_field(&mut check);
        match bad {
            Some(field) => Err(unindexed_field_error(&field)),
            None => Ok(()),
        }
    }

    /// Reject a clause naming a field some of `manifest`'s segments still
    /// hold store-only ([`Manifest::reindex_pending`]): those segments have
    /// no column or postings for it, so it would silently match nothing
    /// there.
    pub fn check_reindex_pending(&self, manifest: &Manifest) -> Result<(), KoshaError> {
        if manifest.reindex_pending.is_empty() {
            return Ok(());
        }
        let mut names = Vec::new();
        self.for_each_field(&mut |field: &str| names.push(field.to_string()));
        self.for_each_token_field(&mut |field: &str| names.push(field.to_string()));
        reindex_pending_error(manifest, names.iter().map(String::as_str))
    }

    /// Whether this clause (recursively) holds a `contains_tokens` or
    /// `contains_token_sequence` clause, which only a segment's postings
    /// can answer.
    pub fn has_token_clause(&self) -> bool {
        match self {
            // `ids` reads the segment's document ids, which only the
            // segment reader has, so it takes the same path.
            Self::ContainsTokens { .. }
            | Self::ContainsTokenSequence { .. }
            | Self::Spans { .. }
            | Self::Ids { .. } => true,
            Self::Bool { bool } => bool
                .must
                .iter()
                .chain(&bool.must_not)
                .chain(&bool.should)
                .any(Self::has_token_clause),
            _ => false,
        }
    }

    /// The inverted-index keys this clause's token clauses read, for
    /// hydrating posting blobs: each token's per-field key and its plain
    /// term (a segment without per-field indexes answers from the combined
    /// index). `None` when some clause expands a prefix, whose terms are
    /// only known from each segment's dictionary.
    pub fn token_filter_terms(&self) -> Option<Vec<String>> {
        let mut out = Vec::new();
        self.collect_token_terms(&mut out).then_some(out)
    }

    fn collect_token_terms(&self, out: &mut Vec<String>) -> bool {
        let (field, tokens) = match self {
            // Analyzed `text` has its terms only once each segment's
            // analyzer has run.
            Self::ContainsTokens { contains_tokens: c } => {
                if c.last_as_prefix || c.text.is_some() {
                    return false;
                }
                (&c.field, &c.tokens)
            }
            Self::ContainsTokenSequence {
                contains_token_sequence: c,
            } => {
                if c.text.is_some() {
                    return false;
                }
                (&c.field, &c.tokens)
            }
            Self::Spans { spans } => return spans.query.collect_terms(&spans.field, out),
            Self::Bool { bool } => {
                return bool
                    .must
                    .iter()
                    .chain(&bool.must_not)
                    .chain(&bool.should)
                    .all(|c| c.collect_token_terms(out));
            }
            _ => return true,
        };
        for token in tokens {
            out.push(token_filter_key(field, token));
            if !is_all_field(field) {
                out.push(token.clone());
            }
        }
        true
    }
}

/// Body of an `exists` clause.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExistsFilter {
    pub field: String,
}

/// Body of a `prefix` clause: one field and the prefix its value must
/// start with.
///
/// Wire shape mirrors OpenSearch / Elasticsearch, in either form:
///
/// ```json
/// {"prefix": {"path": "/matters/2026/"}}
/// {"prefix": {"path": {"value": "/matters/2026/", "case_insensitive": true}}}
/// ```
///
/// **Case-sensitive by default**, like `term` (and like OpenSearch's
/// `prefix`). A filter decides which documents a search may return and
/// which documents `delete_by_query` removes, so it is exact unless asked
/// otherwise: `{"prefix": {"sku": "AB"}}` must not quietly also match
/// `ab-…`. The `wildcard` *query* defaults the other way because it is a
/// full-text convenience over analyzed (lowercased) terms; a filter runs
/// against raw keyword values, where case is data. `case_insensitive: true`
/// opts in, folding both sides with Unicode lowercase as `wildcard` does.
///
/// Parsing is strict (issue #170): exactly one field, a string prefix, and
/// in the long form only `value` and `case_insensitive`. Anything else is
/// an error rather than a clause that matches more than was asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrefixFilter {
    pub field: String,
    pub value: String,
    pub case_insensitive: bool,
}

impl Serialize for PrefixFilter {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;
        let mut map = serializer.serialize_map(Some(1))?;
        if self.case_insensitive {
            map.serialize_entry(
                &self.field,
                &serde_json::json!({"value": self.value, "case_insensitive": true}),
            )?;
        } else {
            // The short form, so the default clause re-serializes to exactly
            // what a client most likely sent.
            map.serialize_entry(&self.field, &self.value)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for PrefixFilter {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        let (field, value, case_insensitive) =
            parse_field_pattern(&value, "prefix", "/a/").map_err(serde::de::Error::custom)?;
        Ok(PrefixFilter {
            field,
            value,
            case_insensitive,
        })
    }
}

/// Parses the body shared by `prefix` and `glob`: exactly one field whose
/// value is a string, or `{"value": .., "case_insensitive": ..}`. Strict
/// (issue #170): anything else is an error, never a clause that matches
/// more than was asked for.
fn parse_field_pattern(
    value: &serde_json::Value,
    clause: &str,
    example: &str,
) -> Result<(String, String, bool), String> {
    let obj = value.as_object().ok_or_else(|| {
        format!(
            "{clause} clause must be an object with exactly one field, e.g. \
             {{\"{clause}\": {{\"path\": \"{example}\"}}}}"
        )
    })?;
    let mut entries = obj.iter();
    let (field, body) = entries
        .next()
        .ok_or_else(|| format!("{clause} clause names no field; expected exactly one"))?;
    if let Some((extra, _)) = entries.next() {
        return Err(format!(
            "{clause} clause must name exactly one field, found `{field}` and \
             `{extra}`; wrap multiple clauses in a `bool`"
        ));
    }
    let (pattern, case_insensitive) = match body {
        serde_json::Value::String(s) => (s.clone(), false),
        serde_json::Value::Object(opts) => {
            let mut pattern = None;
            let mut case_insensitive = false;
            for (key, v) in opts {
                match key.as_str() {
                    "value" => {
                        pattern = Some(
                            v.as_str()
                                .ok_or_else(|| {
                                    format!("{clause} `{field}`.value must be a string, got {v}")
                                })?
                                .to_owned(),
                        )
                    }
                    "case_insensitive" => {
                        case_insensitive = v.as_bool().ok_or_else(|| {
                            format!(
                                "{clause} `{field}`.case_insensitive must be a boolean, got {v}"
                            )
                        })?
                    }
                    other => {
                        return Err(format!(
                            "unknown {clause} option `{other}` for field `{field}`, \
                             expected: value, case_insensitive"
                        ))
                    }
                }
            }
            let pattern =
                pattern.ok_or_else(|| format!("{clause} `{field}` is missing `value`"))?;
            (pattern, case_insensitive)
        }
        other => {
            return Err(format!(
                "{clause} `{field}` must be a string or {{\"value\": ..., \
                 \"case_insensitive\": ...}}, got {other}"
            ))
        }
    };
    Ok((field.clone(), pattern, case_insensitive))
}

/// Body of a `glob` clause: one string field and a gitignore-style glob
/// its value must match in full.
///
/// ```json
/// {"glob": {"path": "**/contracts/**/*.pdf"}}
/// {"glob": {"path": {"value": "/Matters/*/notes.txt", "case_insensitive": true}}}
/// ```
///
/// gitignore-style, with `/` as the separator: `*`, `?` and classes never
/// match `/`, a `**` path component matches any number of components,
/// `[abc]` / `[!a-z]` are classes, `{a,b}` alternates (not nested), and
/// `\` escapes. It matches characters, not bytes, so `?` is one `é`.
/// Case-sensitive by default, like [`PrefixFilter`]; `case_insensitive:
/// true` folds both sides (Unicode simple case folding). A malformed glob,
/// or one longer than [`MAX_GLOB_PATTERN_BYTES`], is a parse error (a 400).
#[derive(Debug, Clone)]
pub struct GlobFilter {
    pub field: String,
    pub pattern: String,
    pub case_insensitive: bool,
    matcher: regex::Regex,
    literal_prefix: String,
}

impl PartialEq for GlobFilter {
    fn eq(&self, other: &Self) -> bool {
        self.field == other.field
            && self.pattern == other.pattern
            && self.case_insensitive == other.case_insensitive
    }
}

impl Eq for GlobFilter {}

impl GlobFilter {
    pub fn new(
        field: impl Into<String>,
        pattern: impl Into<String>,
        case_insensitive: bool,
    ) -> Result<Self, String> {
        let field = field.into();
        let pattern = pattern.into();
        let matcher = glob_regex(&pattern, case_insensitive)
            .map_err(|e| format!("glob `{field}`: invalid pattern {pattern:?}: {e}"))?;
        // Every match starts with the text before the first special
        // character, so a sorted dictionary can seek to it. Folding case
        // breaks byte order, so a case-insensitive glob has none.
        let literal_prefix = if case_insensitive {
            String::new()
        } else {
            pattern
                .split(['*', '?', '[', '{', '\\'])
                .next()
                .unwrap_or_default()
                .to_owned()
        };
        Ok(Self {
            field,
            pattern,
            case_insensitive,
            matcher,
            literal_prefix,
        })
    }

    /// A `regex` filter's matcher (see [`RegexFilter`]).
    pub fn regex(
        field: impl Into<String>,
        pattern: impl Into<String>,
        case_insensitive: bool,
    ) -> Result<Self, String> {
        Self::regex_with_max_len(field, pattern, case_insensitive, regex_max_len())
    }

    /// Like [`Self::regex`] with an explicit byte-length cap (for tests and
    /// custom limits).
    pub fn regex_with_max_len(
        field: impl Into<String>,
        pattern: impl Into<String>,
        case_insensitive: bool,
        max_len: usize,
    ) -> Result<Self, String> {
        let field = field.into();
        let pattern = pattern.into();
        if pattern.len() > max_len {
            return Err(format!(
                "regex `{field}`: pattern longer than {max_len} bytes"
            ));
        }
        let matcher = regex::RegexBuilder::new(&pattern)
            .case_insensitive(case_insensitive)
            .size_limit(REGEX_SIZE_LIMIT)
            .dfa_size_limit(REGEX_SIZE_LIMIT)
            .build()
            .map_err(|e| format!("regex `{field}`: invalid pattern {pattern:?}: {e}"))?;
        let literal_prefix = if case_insensitive {
            String::new()
        } else {
            regex_literal_prefix(&pattern)
        };
        Ok(Self {
            field,
            pattern,
            case_insensitive,
            matcher,
            literal_prefix,
        })
    }

    /// Whether one value (not a list's JSON text) matches the whole glob.
    pub fn is_match(&self, value: &str) -> bool {
        self.matcher.is_match(value)
    }

    /// A prefix every matching value starts with (empty when there is none
    /// to use, e.g. a case-insensitive glob or one starting with `*`).
    pub fn literal_prefix(&self) -> &str {
        &self.literal_prefix
    }
}

/// A `regex` filter (#813):
///
/// ```json
/// {"regex": {"path": "^src/.*\\.rs$"}}
/// {"regex": {"title": {"value": "kosha|turbopuffer", "case_insensitive": true}}}
/// ```
///
/// Rust `regex` syntax, unanchored (use `^`/`$`), so it runs in linear time:
/// look-around and backreferences are rejected. A pattern longer than
/// [`MAX_REGEX_PATTERN_BYTES`], or one that compiles past the size limit,
/// is a parse error (a 400). It is evaluated like [`GlobFilter`]: each
/// distinct dictionary value once, seeking to the literal prefix of a
/// `^`-anchored pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegexFilter(pub GlobFilter);

impl std::ops::Deref for RegexFilter {
    type Target = GlobFilter;
    fn deref(&self) -> &GlobFilter {
        &self.0
    }
}

impl Serialize for RegexFilter {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for RegexFilter {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        let (field, pattern, case_insensitive) =
            parse_regex_clause(&value).map_err(serde::de::Error::custom)?;
        GlobFilter::regex(field, pattern, case_insensitive)
            .map(RegexFilter)
            .map_err(serde::de::Error::custom)
    }
}

/// Parses either wire shape for `regex` (#813):
/// - Explicit form: `{"field": "path", "value": "^src/.*\\.rs$", "case_insensitive": false}`
/// - Shorthand / longhand form (matching `prefix`/`glob`):
///   `{"path": "^src/.*\\.rs$"}` or `{"path": {"value": "^src/.*\\.rs$", "case_insensitive": true}}`.
fn parse_regex_clause(value: &serde_json::Value) -> Result<(String, String, bool), String> {
    if let Some(obj) = value.as_object() {
        if obj.len() >= 2 && obj.contains_key("field") && obj.contains_key("value") {
            let field = obj
                .get("field")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "regex `field` must be a non-empty string".to_string())?;
            let pattern = obj
                .get("value")
                .and_then(|v| v.as_str())
                .ok_or_else(|| format!("regex `{field}`.value must be a string"))?;
            let mut case_insensitive = false;
            for (k, v) in obj {
                match k.as_str() {
                    "field" | "value" => {}
                    "case_insensitive" => {
                        case_insensitive = v.as_bool().ok_or_else(|| {
                            format!("regex `{field}`.case_insensitive must be a boolean, got {v}")
                        })?;
                    }
                    other => {
                        return Err(format!(
                            "unknown regex option `{other}` for field `{field}`, \
                             expected: field, value, case_insensitive"
                        ));
                    }
                }
            }
            return Ok((field.to_string(), pattern.to_string(), case_insensitive));
        }
    }
    parse_field_pattern(value, "regex", "^src/.*\\.rs$")
}

/// Default longest `regex` pattern accepted (overridable via `KOSHA_REGEX_MAX_LEN`).
pub const MAX_REGEX_PATTERN_BYTES: usize = 1024;
/// The compiled-program size limit of a `regex` filter.
const REGEX_SIZE_LIMIT: usize = 1 << 20;

/// Configured maximum `regex` pattern length in bytes (`KOSHA_REGEX_MAX_LEN`,
/// default [`MAX_REGEX_PATTERN_BYTES`]).
pub fn regex_max_len() -> usize {
    static MAX_LEN: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *MAX_LEN.get_or_init(|| {
        std::env::var("KOSHA_REGEX_MAX_LEN")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(MAX_REGEX_PATTERN_BYTES)
    })
}

/// Whether `pattern` contains an unescaped `|` at group depth 0 (outside any
/// `(...)` or `[...]`). A top-level alternation can start matches from either
/// branch, so a single anchored literal prefix cannot be read off the start.
fn has_top_level_alternation(pattern: &str) -> bool {
    let mut chars = pattern.chars();
    let mut depth = 0usize;
    let mut in_class = false;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                let _ = chars.next();
            }
            '[' if !in_class => in_class = true,
            ']' if in_class => in_class = false,
            '(' if !in_class => depth += 1,
            ')' if !in_class => depth = depth.saturating_sub(1),
            '|' if !in_class && depth == 0 => return true,
            _ => {}
        }
    }
    false
}

/// The text every match of a `^`- or `\A`-anchored, case-sensitive regex starts
/// with; empty when there is none to use.
fn regex_literal_prefix(pattern: &str) -> String {
    let rest = if let Some(r) = pattern.strip_prefix('^') {
        r
    } else if let Some(r) = pattern.strip_prefix(r"\A") {
        r
    } else {
        return String::new();
    };
    if has_top_level_alternation(rest) {
        return String::new();
    }
    let mut prefix = String::new();
    let mut chars = rest.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            // A quantifier may make the preceding literal optional (`c?`,
            // `c*`, `c{0}`, or chained `c+*`), so pop it and stop.
            '?' | '*' | '{' | '+' => {
                prefix.pop();
                break;
            }
            '.' | '^' | '$' | '(' | ')' | '[' | ']' | '}' | '|' => break,
            '\\' => match chars.next() {
                // Escaped ASCII punctuation/metacharacter is a single literal char.
                Some(esc) if esc.is_ascii_punctuation() => prefix.push(esc),
                // Character classes (\d, \w, \s, \p, ...), hex/unicode escapes,
                // or assertions stop prefix extraction cleanly.
                _ => break,
            },
            c => prefix.push(c),
        }
    }
    prefix
}

/// The longest `glob` pattern accepted.
pub const MAX_GLOB_PATTERN_BYTES: usize = 4096;

/// Translate a glob (syntax on [`GlobFilter`]) into an anchored regex.
/// The translation is iterative and alternates cannot nest, so an
/// adversarial pattern cannot exhaust the stack; `regex` bounds the rest.
fn glob_regex(pattern: &str, case_insensitive: bool) -> Result<regex::Regex, String> {
    if pattern.len() > MAX_GLOB_PATTERN_BYTES {
        return Err(format!("longer than {MAX_GLOB_PATTERN_BYTES} bytes"));
    }
    let chars: Vec<char> = pattern.chars().collect();
    let escaped = |i: usize| -> Result<char, String> {
        chars
            .get(i)
            .copied()
            .ok_or_else(|| "dangling `\\` at the end".to_string())
    };
    // `(?s)`: a value may hold newlines, and only `/` separates components.
    let mut re = String::from(if case_insensitive { "(?is)^" } else { "(?s)^" });
    // `Some(at_component_start)` inside `{...}`: whether the group starts
    // a path component, as each alternative then does.
    let mut alternate: Option<bool> = None;
    // Whether the next token starts a path component.
    let mut at_component_start = true;
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        i += 1;
        let starts_component = std::mem::replace(&mut at_component_start, false);
        match c {
            '\\' => {
                let next = escaped(i)?;
                i += 1;
                at_component_start = next == '/';
                re.push_str(&regex::escape(next.encode_utf8(&mut [0; 4])));
            }
            '*' if chars.get(i) == Some(&'*') => {
                i += 1;
                let next = chars.get(i).copied();
                let ends_pattern = next.is_none()
                    || (alternate.is_some()
                        && matches!(next, Some(',' | '}'))
                        && closing_brace(&chars, i).is_some_and(|close| close + 1 == chars.len()));
                if starts_component && next == Some('/') {
                    i += 1;
                    at_component_start = true;
                    re.push_str("(?:.*/)?");
                } else if starts_component && ends_pattern {
                    re.push_str(".*");
                } else {
                    re.push_str("[^/]*");
                }
            }
            '*' => re.push_str("[^/]*"),
            '?' => re.push_str("[^/]"),
            '[' => {
                let negated = matches!(chars.get(i), Some('!' | '^'));
                if negated {
                    i += 1;
                }
                let mut class = String::new();
                let mut first = true;
                loop {
                    let lo = match chars.get(i) {
                        None => return Err("unclosed character class; missing `]`".into()),
                        Some(']') if !first => {
                            i += 1;
                            break;
                        }
                        Some('\\') => {
                            i += 1;
                            escaped(i)?
                        }
                        Some(&c) => c,
                    };
                    i += 1;
                    first = false;
                    class.push_str(&class_escape(lo));
                    if chars.get(i) == Some(&'-') && chars.get(i + 1).is_some_and(|&n| n != ']') {
                        i += 1;
                        let hi = if chars[i] == '\\' {
                            i += 1;
                            escaped(i)?
                        } else {
                            chars[i]
                        };
                        i += 1;
                        if hi < lo {
                            return Err(format!("invalid range `{lo}-{hi}` in a class"));
                        }
                        class.push('-');
                        class.push_str(&class_escape(hi));
                    }
                }
                if negated {
                    re.push_str(&format!("[^/{class}]"));
                } else {
                    re.push_str(&format!("[[{class}]&&[^/]]"));
                }
            }
            '{' if alternate.is_some() => {
                return Err("nested `{` alternates are not supported".into())
            }
            '{' => {
                alternate = Some(starts_component);
                at_component_start = starts_component;
                re.push_str("(?:");
            }
            ',' if alternate.is_some() => {
                at_component_start = alternate == Some(true);
                re.push('|');
            }
            '/' => {
                at_component_start = true;
                re.push('/');
            }
            '}' if alternate.is_some() => {
                alternate = None;
                re.push(')');
            }
            '}' => return Err("unopened alternate: `}` without `{` (escape it as `\\}`)".into()),
            c => re.push_str(&regex::escape(c.encode_utf8(&mut [0; 4]))),
        }
    }
    if alternate.is_some() {
        return Err("unclosed alternate; missing `}`".into());
    }
    re.push('$');
    regex::RegexBuilder::new(&re)
        .size_limit(1 << 20)
        .build()
        .map_err(|e| e.to_string())
}

/// Index of the unescaped `}` closing the alternate group open at `from`.
fn closing_brace(chars: &[char], mut from: usize) -> Option<usize> {
    while from < chars.len() {
        match chars[from] {
            '\\' => from += 2,
            '}' => return Some(from),
            _ => from += 1,
        }
    }
    None
}

/// One character as a literal inside a regex class.
fn class_escape(c: char) -> String {
    match c {
        '\\' | '[' | ']' | '-' | '^' | '&' | '~' => format!("\\{c}"),
        c => c.to_string(),
    }
}

impl Serialize for GlobFilter {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;
        let mut map = serializer.serialize_map(Some(1))?;
        if self.case_insensitive {
            map.serialize_entry(
                &self.field,
                &serde_json::json!({"value": self.pattern, "case_insensitive": true}),
            )?;
        } else {
            map.serialize_entry(&self.field, &self.pattern)?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for GlobFilter {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        let (field, pattern, case_insensitive) =
            parse_field_pattern(&value, "glob", "**/*.pdf").map_err(serde::de::Error::custom)?;
        GlobFilter::new(field, pattern, case_insensitive).map_err(serde::de::Error::custom)
    }
}

/// One `term` / `terms` value on the wire: a string, or a JSON boolean.
///
/// A boolean becomes `"true"` / `"false"`, the text every ingest path stores
/// for a `Boolean` field (`Field::boolean`, the CLI shorthand, `migrate`,
/// the Python client), so `{"term": {"isHot": true}}` matches the same
/// documents as `{"term": {"isHot": "true"}}`. Elasticsearch accepts both
/// spellings; before this, the boolean one was a 400.
///
/// Numbers stay an error: a stored number's text depends on how it was
/// written (`3` vs `3.0`), so matching one needs a typed comparison, not a
/// string spelling chosen here.
struct FilterValue(String);

impl<'de> Deserialize<'de> for FilterValue {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl serde::de::Visitor<'_> for Visitor {
            type Value = FilterValue;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a string or a boolean")
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<FilterValue, E> {
                Ok(FilterValue(v.to_owned()))
            }
            fn visit_string<E: serde::de::Error>(self, v: String) -> Result<FilterValue, E> {
                Ok(FilterValue(v))
            }
            fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<FilterValue, E> {
                Ok(FilterValue(v.to_string()))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

/// Clause keys `FilterClause` accepts, as reported in parse errors.
const FILTER_CLAUSE_KEYS: [&str; 16] = [
    "term",
    "terms",
    "range",
    "bool",
    "match_all",
    "exists",
    "geo_distance",
    "geo_bounding_box",
    "geo_polygon",
    "prefix",
    "glob",
    "regex",
    "contains_tokens",
    "contains_token_sequence",
    "spans",
    "nested",
];

/// Deserialized by dispatching on the clause's single key rather than with
/// `#[serde(untagged)]`.
///
/// Untagged deserialization tries variants in order and takes the first that
/// fits, which made `MatchAll` a catch-all: every field of every variant is
/// either defaulted or an `Option`, so an object with an unrecognized key —
/// `{"bogus": 1}`, or OpenSearch's `{"bool": {"filter": [...]}}` once
/// `BoolFilter` started rejecting `filter` — deserialized as
/// `MatchAll { match_all: None }` and silently matched *everything* rather
/// than erroring. On `/search` that quietly returns the whole namespace; on
/// `/delete` (delete-by-query) it would quietly delete it. See issue #170.
impl<'de> Deserialize<'de> for FilterClause {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::Error as _;

        let expected = || FILTER_CLAUSE_KEYS.join(", ");
        let value = serde_json::Value::deserialize(deserializer)?;
        let obj = value.as_object().ok_or_else(|| {
            D::Error::custom(format!(
                "filter clause must be a JSON object with exactly one of: {}",
                expected()
            ))
        })?;

        let mut keys = obj.keys();
        let key = keys.next().ok_or_else(|| {
            D::Error::custom(format!(
                "empty filter clause; expected exactly one of: {}. Use \
                 {{\"match_all\": {{}}}} to match every document",
                expected()
            ))
        })?;
        if let Some(extra) = keys.next() {
            return Err(D::Error::custom(format!(
                "filter clause must have exactly one key, found `{key}` and \
                 `{extra}`; wrap multiple clauses in a `bool`"
            )));
        }

        // `from_value` on the inner value only — the key was matched above, so
        // an error here is about the clause body, not the clause kind.
        let inner = obj.get(key).cloned().unwrap_or(serde_json::Value::Null);
        fn body<T, E>(v: serde_json::Value) -> Result<T, E>
        where
            T: serde::de::DeserializeOwned,
            E: serde::de::Error,
        {
            serde_json::from_value(v).map_err(E::custom)
        }

        match key.as_str() {
            "term" => {
                let term: std::collections::HashMap<String, FilterValue> = body(inner)?;
                Ok(FilterClause::Term {
                    term: term.into_iter().map(|(k, v)| (k, v.0)).collect(),
                })
            }
            "terms" => {
                let terms: std::collections::HashMap<String, Vec<FilterValue>> = body(inner)?;
                Ok(FilterClause::Terms {
                    terms: terms
                        .into_iter()
                        .map(|(k, vs)| (k, vs.into_iter().map(|v| v.0).collect()))
                        .collect(),
                })
            }
            "range" => Ok(FilterClause::Range {
                range: body(inner)?,
            }),
            "bool" => Ok(FilterClause::Bool { bool: body(inner)? }),
            "match_all" => Ok(FilterClause::MatchAll {
                match_all: Some(inner),
            }),
            "ids" => Ok(FilterClause::Ids { ids: body(inner)? }),
            "exists" => {
                // serde's derived struct visitor also takes a sequence, so
                // `{"exists": ["tag"]}` would parse; only the object form
                // is the wire shape.
                if !inner.is_object() {
                    return Err(D::Error::custom(
                        "`exists` takes an object: {\"exists\": {\"field\": \"name\"}}",
                    ));
                }
                let exists: ExistsFilter = body(inner)?;
                if exists.field.is_empty() {
                    return Err(D::Error::custom("`exists` field must be non-empty"));
                }
                Ok(FilterClause::Exists { exists })
            }
            "geo_distance" => Ok(FilterClause::GeoDistance {
                geo_distance: body(inner)?,
            }),
            "geo_bounding_box" => Ok(FilterClause::GeoBoundingBox {
                geo_bounding_box: body(inner)?,
            }),
            "geo_polygon" => Ok(FilterClause::GeoPolygon {
                geo_polygon: body(inner)?,
            }),
            "prefix" => Ok(FilterClause::Prefix {
                prefix: body(inner)?,
            }),
            "glob" => Ok(FilterClause::Glob { glob: body(inner)? }),
            "regex" => Ok(FilterClause::Regex {
                regex: body(inner)?,
            }),
            "contains_tokens" => {
                let body: ContainsTokensFilter = body(inner)?;
                check_token_clause(
                    "contains_tokens",
                    &body.field,
                    &body.tokens,
                    body.text.as_deref(),
                )
                .map_err(D::Error::custom)?;
                if body.minimum_should_match == Some(0) {
                    return Err(D::Error::custom(
                        "`contains_tokens` minimum_should_match must be >= 1",
                    ));
                }
                Ok(FilterClause::ContainsTokens {
                    contains_tokens: body,
                })
            }
            "contains_token_sequence" => {
                let body: ContainsTokenSequenceFilter = body(inner)?;
                check_token_clause(
                    "contains_token_sequence",
                    &body.field,
                    &body.tokens,
                    body.text.as_deref(),
                )
                .map_err(D::Error::custom)?;
                Ok(FilterClause::ContainsTokenSequence {
                    contains_token_sequence: body,
                })
            }
            "spans" => {
                let body: SpansFilter = body(inner)?;
                if body.field.is_empty() || body.field.contains('\0') {
                    return Err(D::Error::custom("`spans` needs a non-empty `field`"));
                }
                body.query.check().map_err(D::Error::custom)?;
                Ok(FilterClause::Spans { spans: body })
            }
            "nested" => {
                let body: NestedFilter = body(inner)?;
                if body.path.is_empty() || body.path.contains('\0') {
                    return Err(D::Error::custom("`nested` needs a non-empty `path`"));
                }
                if body.query.has_token_clause() {
                    return Err(D::Error::custom(
                        "a `nested` query is matched against each element's values, so it \
                         cannot hold `contains_tokens`, `contains_token_sequence`, `spans` or \
                         `ids`",
                    ));
                }
                Ok(FilterClause::Nested { nested: body })
            }
            other => {
                let hint = match other {
                    "filter" | "must" | "must_not" | "should" | "minimum_should_match" => {
                        " — these belong inside a `bool` clause, e.g. \
                         {\"bool\": {\"must\": [...]}}"
                    }
                    "match" | "match_phrase" | "wildcard" | "regexp" => {
                        " — scored full-text matching is not part of the \
                         filter language; use the query text instead. To \
                         filter on indexed tokens use `contains_tokens` or \
                         `contains_token_sequence`; for a keyword prefix, \
                         path pattern, or regular expression, use `prefix`, \
                         `glob`, or `regex`"
                    }
                    "span_near" | "span_term" | "span_or" | "intervals" => {
                        " — positional queries are the `spans` clause, e.g. \
                         {\"spans\": {\"field\": \"body\", \"query\": \
                         {\"near\": {\"clauses\": [...], \"slop\": 2}}}}"
                    }
                    _ => "",
                };
                Err(D::Error::custom(format!(
                    "unknown filter clause `{other}`, expected one of: {}{hint}",
                    expected()
                )))
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RangeBound {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gte: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gt: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lte: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lt: Option<String>,
}

/// A boolean combination of filter clauses.
///
/// Parsed through [`BoolFilterWire`], which is `deny_unknown_fields`: an
/// unrecognized key is rejected rather than deserializing to an all-empty
/// `BoolFilter`, which matches every document (issue #170).
///
/// OpenSearch's `bool.filter` is accepted and folded into `must`. Inside a
/// filter nothing is scored, so `filter` and `must` mean exactly the same
/// thing: every clause has to match. Folding at parse time keeps a single
/// representation, so the three consumers (`FilterApplier::apply_bool`, the
/// delete-by-query applier in kosha-write, and `segment_may_match`) cannot
/// drift apart on it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(from = "BoolFilterWire")]
pub struct BoolFilter {
    #[serde(default)]
    pub must: Vec<FilterClause>,
    #[serde(default)]
    pub must_not: Vec<FilterClause>,
    #[serde(default)]
    pub should: Vec<FilterClause>,
    #[serde(default = "default_minimum_should_match")]
    pub minimum_should_match: usize,
}

/// The on-the-wire shape of [`BoolFilter`].
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BoolFilterWire {
    #[serde(default)]
    must: Vec<FilterClause>,
    /// OpenSearch spelling of `must` in filter context.
    #[serde(default)]
    filter: Vec<FilterClause>,
    #[serde(default)]
    must_not: Vec<FilterClause>,
    #[serde(default)]
    should: Vec<FilterClause>,
    #[serde(default = "default_minimum_should_match")]
    minimum_should_match: usize,
}

impl From<BoolFilterWire> for BoolFilter {
    fn from(wire: BoolFilterWire) -> Self {
        let mut must = wire.must;
        must.extend(wire.filter);
        Self {
            must,
            must_not: wire.must_not,
            should: wire.should,
            minimum_should_match: wire.minimum_should_match,
        }
    }
}
fn default_minimum_should_match() -> usize {
    1
}

/// [`FilterClause::Ids`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdsFilter {
    /// Document ids; on the wire each may also be a non-negative integer
    /// (#825), which names the same document as its decimal string.
    #[serde(deserialize_with = "deserialize_document_ids")]
    pub values: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SortOrder {
    pub order: String,
    /// Where documents without the field go: `"_first"` or `"_last"`, in
    /// either order. Unset: before every value, so first ascending and last
    /// descending.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing: Option<String>,
}

impl SortOrder {
    /// `Some(true)` for `missing: "_first"`, `Some(false)` for `"_last"`.
    pub fn missing_first(&self) -> Option<bool> {
        match self.missing.as_deref() {
            Some("_first") => Some(true),
            Some("_last") => Some(false),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SortSpec {
    pub fields: std::collections::HashMap<String, SortOrder>,
    /// A `_geo_distance` sort entry (issue #944). Mutually exclusive with
    /// `fields` on the wire.
    pub geo_distance: Option<GeoDistanceSort>,
}

impl SortSpec {
    pub fn geo_distance(spec: GeoDistanceSort) -> Self {
        Self {
            fields: std::collections::HashMap::new(),
            geo_distance: Some(spec),
        }
    }
}

impl Serialize for SortSpec {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        if let Some(ref geo) = self.geo_distance {
            let mut map = serializer.serialize_map(Some(1))?;
            map.serialize_entry("_geo_distance", geo)?;
            return map.end();
        }
        self.fields.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SortSpec {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let mut obj = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;
        if let Some(raw_geo) = obj.remove("_geo_distance") {
            if !obj.is_empty() {
                return Err(D::Error::custom(
                    "_geo_distance sort must be its own sort entry without sibling fields",
                ));
            }
            let geo: GeoDistanceSort = serde_json::from_value(raw_geo).map_err(D::Error::custom)?;
            return Ok(Self {
                fields: std::collections::HashMap::new(),
                geo_distance: Some(geo),
            });
        }
        let fields: std::collections::HashMap<String, SortOrder> =
            serde_json::from_value(serde_json::Value::Object(obj)).map_err(D::Error::custom)?;
        Ok(Self {
            fields,
            geo_distance: None,
        })
    }
}

/// A search request's `highlight` clause (#195).
///
/// Two JSON shapes are accepted and normalised into this one struct:
///
/// * the OpenSearch/Elasticsearch shape, any number of fields, each with
///   optional tags that fall back to the top-level tags and then to the
///   defaults (`<b>` / `</b>`):
///   `{"pre_tags"?, "post_tags"?, "fields": {"title": {}, "body": {"pre_tags": ["<em>"]}}}`
///   (`fields` may also be ES's ordered array form, `[{"title": {}}, {"body": {}}]`);
/// * the legacy single-field shape, `{"field": "body", "pre_tags"?, "post_tags"?}`.
///
/// Giving both `field` and `fields` is an error. Highlighter options Kosha
/// does not implement (`fragment_size`, `type`, ...) are ignored, as they
/// were before. Hits answer a `fields` request with the per-field
/// `ScoredDocument::highlight` map, and a legacy request with the flat
/// `ScoredDocument::highlights` list, exactly as before.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HighlightConfig {
    /// Fields to highlight, in request order.
    pub fields: Vec<HighlightField>,
    /// Top-level tags: the fallback for a field that sets none.
    pub pre_tags: Option<Vec<String>>,
    pub post_tags: Option<Vec<String>>,
    /// Parsed from the legacy `{"field": ...}` form: hits report the flat
    /// `highlights` list rather than the per-field `highlight` map.
    pub legacy_single_field: bool,
}

/// One entry of `HighlightConfig::fields`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HighlightField {
    pub name: String,
    pub pre_tags: Option<Vec<String>>,
    pub post_tags: Option<Vec<String>>,
}

const DEFAULT_PRE_TAG: &str = "<b>";
const DEFAULT_POST_TAG: &str = "</b>";

fn first_tag(tags: Option<&Vec<String>>) -> Option<&str> {
    tags.and_then(|t| t.first()).map(String::as_str)
}

impl HighlightConfig {
    /// The legacy single-field request, `{"field": name}`.
    pub fn single_field(name: impl Into<String>) -> Self {
        Self {
            fields: vec![HighlightField::new(name)],
            pre_tags: None,
            post_tags: None,
            legacy_single_field: true,
        }
    }

    /// An ES-shaped request for `names`, each with the default tags.
    pub fn for_fields<I, S>(names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            fields: names.into_iter().map(HighlightField::new).collect(),
            pre_tags: None,
            post_tags: None,
            legacy_single_field: false,
        }
    }

    /// The opening tag for `field`: its own first tag, else the top-level
    /// one, else `<b>`. An empty list counts as unset.
    pub fn pre_tag<'a>(&'a self, field: &'a HighlightField) -> &'a str {
        first_tag(field.pre_tags.as_ref())
            .or_else(|| first_tag(self.pre_tags.as_ref()))
            .unwrap_or(DEFAULT_PRE_TAG)
    }

    /// The closing tag for `field`; see [`HighlightConfig::pre_tag`].
    pub fn post_tag<'a>(&'a self, field: &'a HighlightField) -> &'a str {
        first_tag(field.post_tags.as_ref())
            .or_else(|| first_tag(self.post_tags.as_ref()))
            .unwrap_or(DEFAULT_POST_TAG)
    }
}

impl HighlightField {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            pre_tags: None,
            post_tags: None,
        }
    }
}

/// Per-field options inside `highlight.fields`. Unknown keys are ignored.
#[derive(Default, Serialize, Deserialize)]
struct HighlightFieldOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pre_tags: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    post_tags: Option<Vec<String>>,
}

/// `highlight.fields`, kept in request order: either an object
/// (`{"title": {}, "body": {}}`) or ES's ordered array of single-key
/// objects (`[{"title": {}}, {"body": {}}]`).
struct HighlightFieldList(Vec<HighlightField>);

impl<'de> Deserialize<'de> for HighlightFieldList {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct FieldsVisitor;

        fn push_entries<'de, A: serde::de::MapAccess<'de>>(
            mut map: A,
            out: &mut Vec<HighlightField>,
        ) -> Result<(), A::Error> {
            while let Some(name) = map.next_key::<String>()? {
                // `"title": null` is accepted as "default options".
                let options: Option<HighlightFieldOptions> = map.next_value()?;
                let options = options.unwrap_or_default();
                if out.iter().any(|f| f.name == name) {
                    return Err(serde::de::Error::custom(format!(
                        "highlight field `{name}` listed more than once"
                    )));
                }
                out.push(HighlightField {
                    name,
                    pre_tags: options.pre_tags,
                    post_tags: options.post_tags,
                });
            }
            Ok(())
        }

        impl<'de> serde::de::Visitor<'de> for FieldsVisitor {
            type Value = HighlightFieldList;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("an object of field name to highlight options, or an array of them")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut out = Vec::new();
                push_entries(map, &mut out)?;
                Ok(HighlightFieldList(out))
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut out = Vec::new();
                while let Some(entry) = seq.next_element::<HighlightFieldList>()? {
                    for field in entry.0 {
                        if out.iter().any(|f: &HighlightField| f.name == field.name) {
                            return Err(serde::de::Error::custom(format!(
                                "highlight field `{}` listed more than once",
                                field.name
                            )));
                        }
                        out.push(field);
                    }
                }
                Ok(HighlightFieldList(out))
            }
        }

        deserializer.deserialize_any(FieldsVisitor)
    }
}

/// The wire form both request shapes deserialize through.
#[derive(Deserialize)]
struct HighlightWire {
    #[serde(default)]
    field: Option<String>,
    #[serde(default)]
    fields: Option<HighlightFieldList>,
    #[serde(default)]
    pre_tags: Option<Vec<String>>,
    #[serde(default)]
    post_tags: Option<Vec<String>>,
}

impl<'de> Deserialize<'de> for HighlightConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let wire = HighlightWire::deserialize(deserializer)?;
        match (wire.field, wire.fields) {
            (Some(_), Some(_)) => Err(serde::de::Error::custom(
                "highlight: give either `fields` (a map of field name to options) or the legacy \
                 single `field`, not both",
            )),
            (Some(name), None) => Ok(HighlightConfig {
                fields: vec![HighlightField::new(name)],
                pre_tags: wire.pre_tags,
                post_tags: wire.post_tags,
                legacy_single_field: true,
            }),
            (None, Some(fields)) => Ok(HighlightConfig {
                fields: fields.0,
                pre_tags: wire.pre_tags,
                post_tags: wire.post_tags,
                legacy_single_field: false,
            }),
            (None, None) => Err(serde::de::Error::custom(
                "highlight: `fields` is required (e.g. {\"fields\": {\"body\": {}}})",
            )),
        }
    }
}

impl Serialize for HighlightConfig {
    /// Re-emits the shape the request used, so a serialized query (the CLI
    /// client, the result-cache key) deserializes back to the same value.
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(None)?;
        if self.legacy_single_field && self.fields.len() == 1 {
            let only = &self.fields[0];
            map.serialize_entry("field", &only.name)?;
            // The legacy form has no per-field tags; fold them into the top
            // level so they survive the round trip.
            let pre = only.pre_tags.as_ref().or(self.pre_tags.as_ref());
            let post = only.post_tags.as_ref().or(self.post_tags.as_ref());
            if let Some(pre) = pre {
                map.serialize_entry("pre_tags", pre)?;
            }
            if let Some(post) = post {
                map.serialize_entry("post_tags", post)?;
            }
        } else {
            if let Some(ref pre) = self.pre_tags {
                map.serialize_entry("pre_tags", pre)?;
            }
            if let Some(ref post) = self.post_tags {
                map.serialize_entry("post_tags", post)?;
            }
            map.serialize_entry("fields", &HighlightFieldsSer(&self.fields))?;
        }
        map.end()
    }
}

struct HighlightFieldsSer<'a>(&'a [HighlightField]);

impl Serialize for HighlightFieldsSer<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for field in self.0 {
            map.serialize_entry(
                &field.name,
                &HighlightFieldOptions {
                    pre_tags: field.pre_tags.clone(),
                    post_tags: field.post_tags.clone(),
                },
            )?;
        }
        map.end()
    }
}

// ─── Wildcard query ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WildcardQuery {
    pub field: String,
    pub pattern: String,
    #[serde(default = "default_case_insensitive")]
    pub case_insensitive: bool,
}
fn default_case_insensitive() -> bool {
    true
}

// ─── Match phrase query ────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchPhraseQuery {
    /// The field the phrase must occur in (#249). `_all`, `*` or empty
    /// means any one `Text` field — never across two of them. Segments
    /// written before #249 have no per-field index and match the phrase
    /// in their combined index.
    #[serde(default)]
    pub field: String,
    pub phrase: String,
    #[serde(default)]
    pub slop: u32,
    /// Several fields the phrase may occur in (any one of them, scored
    /// with the best). Overrides `field` when non-empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<String>,
    /// Expand the last analyzed token of `phrase` as a prefix
    /// (`match_phrase_prefix`, #945).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub last_as_prefix: bool,
    /// Most dictionary terms the last phrase token expands to per segment
    /// when `last_as_prefix` is true (default 50, max 1024).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_expansions: Option<usize>,
}

impl MatchPhraseQuery {
    /// Effective `max_expansions` when `last_as_prefix` is true.
    pub fn effective_max_expansions(&self) -> usize {
        self.max_expansions.unwrap_or(DEFAULT_PREFIX_MAX_EXPANSIONS)
    }

    /// The specific fields the phrase is restricted to, or `None` when it
    /// may occur in any field (`_all`, `*`, or no field named).
    pub fn restricted_fields(&self) -> Option<Vec<String>> {
        let named: Vec<&str> = if self.fields.is_empty() {
            vec![self.field.as_str()]
        } else {
            self.fields.iter().map(String::as_str).collect()
        };
        let mut out: Vec<String> = Vec::with_capacity(named.len());
        for name in named {
            let name = name.trim();
            if name.is_empty() || name == "*" || name == fields::ALL_FIELD {
                return None;
            }
            if !out.iter().any(|f| f == name) {
                out.push(name.to_string());
            }
        }
        Some(out)
    }
}

// ─── Aggregation types ─────────────────────────────────────────────────────

/// One named aggregation of a search request.
///
/// Serialized untagged (each variant is an object keyed by its type, so the
/// JSON of `terms`, `cardinality` and `composite` is unchanged), but
/// deserialized by dispatching on the type key — see the `Deserialize` impl
/// below — so a misspelled or unsupported type is an error rather than a
/// silent mis-match.
#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum Aggregation {
    Terms {
        terms: AggTerms,
        /// Metric sub-aggregations computed per bucket (ES `aggs`).
        #[serde(skip_serializing_if = "Option::is_none")]
        aggs: Option<std::collections::HashMap<String, Aggregation>>,
    },
    Cardinality {
        cardinality: AggCardinality,
    },
    Composite {
        composite: AggComposite,
        /// Metric sub-aggregations computed per bucket (ES `aggs`).
        #[serde(skip_serializing_if = "Option::is_none")]
        aggs: Option<std::collections::HashMap<String, Aggregation>>,
    },
    /// Smallest value of the field over the matched documents.
    Min {
        min: AggMetric,
    },
    /// Largest value of the field over the matched documents.
    Max {
        max: AggMetric,
    },
    /// Sum of the field's values over the matched documents.
    Sum {
        sum: AggMetric,
    },
    /// Mean of the field's values over the matched documents.
    Avg {
        avg: AggMetric,
    },
    /// Number of values the field has over the matched documents.
    ValueCount {
        value_count: AggMetric,
    },
    /// Percentiles of the field's values over the matched documents.
    Percentiles {
        percentiles: AggPercentiles,
    },
    /// Summary statistics (`count`, `min`, `max`, `avg`, `sum`) (#706).
    Stats {
        stats: AggMetric,
    },
    /// Extended summary statistics (includes `sum_of_squares`, `variance`,
    /// `std_deviation`, and `std_deviation_bounds`) (#706).
    ExtendedStats {
        extended_stats: AggExtendedStats,
    },
    /// Multi-bucket aggregation where each bucket corresponds to a filter (#706).
    Filters {
        filters: AggFilters,
        #[serde(skip_serializing_if = "Option::is_none")]
        aggs: Option<std::collections::HashMap<String, Aggregation>>,
    },
    /// Fixed-width numeric buckets (issue #219).
    Histogram {
        histogram: AggHistogram,
        /// Metric sub-aggregations computed per bucket (ES `aggs`).
        #[serde(skip_serializing_if = "Option::is_none")]
        aggs: Option<std::collections::HashMap<String, Aggregation>>,
    },
    /// Fixed-width date buckets over epoch milliseconds (issue #219).
    DateHistogram {
        date_histogram: AggDateHistogram,
        /// Metric sub-aggregations computed per bucket (ES `aggs`).
        #[serde(skip_serializing_if = "Option::is_none")]
        aggs: Option<std::collections::HashMap<String, Aggregation>>,
    },
    /// The elements of the object arrays at `path` of the matched
    /// documents (#717): `doc_count` is how many there are, and `aggs`
    /// run over them, each element counting as one document.
    Nested {
        nested: AggNested,
        #[serde(skip_serializing_if = "Option::is_none")]
        aggs: Option<std::collections::HashMap<String, Aggregation>>,
    },
    /// Inside a `nested` aggregation: how many root documents the
    /// elements (of the enclosing bucket) belong to (#717), and `aggs`
    /// run over those root documents.
    ReverseNested {
        reverse_nested: AggReverseNested,
        #[serde(skip_serializing_if = "Option::is_none")]
        aggs: Option<std::collections::HashMap<String, Aggregation>>,
    },
    /// One bucket: the documents (of the enclosing bucket) the filter
    /// matches, with `aggs` run over them (ES `filter`).
    Filter {
        filter: FilterClause,
        #[serde(skip_serializing_if = "Option::is_none")]
        aggs: Option<std::collections::HashMap<String, Aggregation>>,
    },
    /// The best documents of the enclosing bucket by `sort`, with their
    /// `_source` (ES `top_hits`).
    TopHits {
        top_hits: AggTopHits,
    },
}

/// Most documents one `top_hits` aggregation returns per bucket
/// (`from + size`), as OpenSearch's default `index.max_inner_result_window`.
pub const MAX_TOP_HITS_WINDOW: usize = 100;

/// Body of a `top_hits` aggregation. Serialized in its wire form, so a
/// query round-trips (shard fan-out, cache keys).
#[derive(Debug, Clone, PartialEq)]
pub struct AggTopHits {
    pub from: usize,
    pub size: usize,
    /// Empty: by score, best first (documents of a filter-only search all
    /// score alike, so index order).
    pub sort: Vec<TopHitsSort>,
    pub source: SourceFilter,
}

/// One `top_hits` sort key.
#[derive(Debug, Clone, PartialEq)]
pub struct TopHitsSort {
    /// A field, `_score` or `_doc` (index order).
    pub field: String,
    pub descending: bool,
    /// Where documents without a value go. Unset: last, as in OpenSearch.
    pub missing_first: bool,
    /// OpenSearch `unmapped_type`: a field the namespace does not know
    /// sorts every document as missing instead of failing the request.
    pub unmapped_type: Option<String>,
}

/// Which parts of a document's `_source` a hit returns (OpenSearch
/// `_source`: `false`, `true`, a pattern, a list, or `{includes, excludes}`).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SourceFilter {
    /// `false`: no `_source` at all.
    pub enabled: bool,
    /// Empty: everything (but `excludes`).
    pub includes: Vec<String>,
    pub excludes: Vec<String>,
}

impl SourceFilter {
    pub fn all() -> Self {
        Self {
            enabled: true,
            includes: Vec::new(),
            excludes: Vec::new(),
        }
    }

    fn from_json(value: &serde_json::Value) -> Result<Self, String> {
        let patterns = |v: &serde_json::Value, what: &str| -> Result<Vec<String>, String> {
            match v {
                serde_json::Value::Null => Ok(Vec::new()),
                serde_json::Value::String(s) => Ok(vec![s.clone()]),
                serde_json::Value::Array(items) => items
                    .iter()
                    .map(|item| {
                        item.as_str()
                            .map(str::to_string)
                            .ok_or_else(|| format!("`_source.{what}` must hold strings"))
                    })
                    .collect(),
                other => Err(format!(
                    "`_source.{what}` must be a string or a list of strings, got {other}"
                )),
            }
        };
        match value {
            serde_json::Value::Null => Ok(Self::all()),
            serde_json::Value::Bool(enabled) => Ok(Self {
                enabled: *enabled,
                ..Self::all()
            }),
            serde_json::Value::String(_) | serde_json::Value::Array(_) => Ok(Self {
                includes: patterns(value, "includes")?,
                ..Self::all()
            }),
            serde_json::Value::Object(obj) => {
                if let Some(extra) = obj
                    .keys()
                    .find(|k| !matches!(k.as_str(), "includes" | "excludes"))
                {
                    return Err(format!("unknown `_source` option `{extra}`"));
                }
                Ok(Self {
                    enabled: true,
                    includes: patterns(
                        obj.get("includes").unwrap_or(&serde_json::Value::Null),
                        "includes",
                    )?,
                    excludes: patterns(
                        obj.get("excludes").unwrap_or(&serde_json::Value::Null),
                        "excludes",
                    )?,
                })
            }
            other => Err(format!(
                "`_source` must be a boolean, a string, a list or an object, got {other}"
            )),
        }
    }

    /// The parts of `source` this filter keeps: a pattern names a dotted
    /// path (`a.b` keeps `{"a": {"b": ..}}`), `*` matches within a path,
    /// and an object or array is kept whole when its own path is
    /// included. Arrays of objects are filtered element by element.
    pub fn apply(
        &self,
        source: serde_json::Map<String, serde_json::Value>,
    ) -> Option<serde_json::Map<String, serde_json::Value>> {
        self.apply_at(source, "")
    }

    /// [`Self::apply`] to an object found at dotted path `prefix` (a nested
    /// element): patterns name full paths (`authors.name`), and the kept
    /// keys stay relative (`{"name": ..}`), as OpenSearch returns a
    /// nested hit's `_source`.
    pub fn apply_at(
        &self,
        source: serde_json::Map<String, serde_json::Value>,
        prefix: &str,
    ) -> Option<serde_json::Map<String, serde_json::Value>> {
        if !self.enabled {
            return None;
        }
        if self.includes.is_empty() && self.excludes.is_empty() {
            return Some(source);
        }
        Some(filter_source_object(
            source,
            prefix,
            &self.includes,
            &self.excludes,
        ))
    }
}

fn source_path_included(path: &str, includes: &[String]) -> bool {
    includes.is_empty() || includes.iter().any(|p| field_pattern_matches(p, path))
}

/// Whether some include pattern could match a path below `path`.
fn source_path_may_contain(path: &str, includes: &[String]) -> bool {
    includes.is_empty()
        || includes.iter().any(|p| {
            let prefix = format!("{path}.");
            p.starts_with(&prefix)
                || p.split('*')
                    .next()
                    .is_some_and(|lit| prefix.starts_with(lit) || lit.starts_with(&prefix))
        })
}

fn filter_source_value(
    value: serde_json::Value,
    path: &str,
    includes: &[String],
    excludes: &[String],
    included: bool,
) -> Option<serde_json::Value> {
    if excludes.iter().any(|p| field_pattern_matches(p, path)) {
        return None;
    }
    let included = included || source_path_included(path, includes);
    match value {
        serde_json::Value::Object(map) => {
            if !included && !source_path_may_contain(path, includes) {
                return None;
            }
            let inner = if included {
                filter_source_object(map, path, &[], excludes)
            } else {
                filter_source_object(map, path, includes, excludes)
            };
            (included || !inner.is_empty()).then_some(serde_json::Value::Object(inner))
        }
        serde_json::Value::Array(items) => {
            if !included && !source_path_may_contain(path, includes) {
                return None;
            }
            let kept: Vec<serde_json::Value> = items
                .into_iter()
                .filter_map(|item| match item {
                    serde_json::Value::Object(_) | serde_json::Value::Array(_) => {
                        filter_source_value(item, path, includes, excludes, included)
                    }
                    scalar => included.then_some(scalar),
                })
                .collect();
            (included || !kept.is_empty()).then_some(serde_json::Value::Array(kept))
        }
        scalar => included.then_some(scalar),
    }
}

fn filter_source_object(
    map: serde_json::Map<String, serde_json::Value>,
    prefix: &str,
    includes: &[String],
    excludes: &[String],
) -> serde_json::Map<String, serde_json::Value> {
    map.into_iter()
        .filter_map(|(key, value)| {
            let path = if prefix.is_empty() {
                key.clone()
            } else {
                format!("{prefix}.{key}")
            };
            filter_source_value(value, &path, includes, excludes, false).map(|v| (key, v))
        })
        .collect()
}

impl Serialize for AggTopHits {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_json().serialize(serializer)
    }
}

impl AggTopHits {
    /// The wire form [`AggTopHits::from_json`] reads back.
    pub fn to_json(&self) -> serde_json::Value {
        let sort: Vec<serde_json::Value> = self
            .sort
            .iter()
            .map(|s| {
                let mut opts = serde_json::Map::new();
                opts.insert(
                    "order".into(),
                    (if s.descending { "desc" } else { "asc" }).into(),
                );
                if s.field != "_score" && s.field != "_doc" {
                    opts.insert(
                        "missing".into(),
                        (if s.missing_first { "_first" } else { "_last" }).into(),
                    );
                }
                if let Some(t) = &s.unmapped_type {
                    opts.insert("unmapped_type".into(), t.clone().into());
                }
                serde_json::json!({ s.field.clone(): opts })
            })
            .collect();
        let source = if self.source.enabled {
            serde_json::json!({"includes": self.source.includes, "excludes": self.source.excludes})
        } else {
            serde_json::Value::Bool(false)
        };
        serde_json::json!({"from": self.from, "size": self.size, "sort": sort, "_source": source})
    }

    pub fn from_json(value: serde_json::Value) -> Result<Self, String> {
        let obj = match value {
            serde_json::Value::Null => serde_json::Map::new(),
            serde_json::Value::Object(obj) => obj,
            other => return Err(format!("body must be an object, got {other}")),
        };
        let mut out = Self {
            from: 0,
            size: 3,
            sort: Vec::new(),
            source: SourceFilter::all(),
        };
        for (key, v) in &obj {
            match key.as_str() {
                "from" | "size" => {
                    let n = v
                        .as_u64()
                        .ok_or_else(|| format!("`{key}` must be a non-negative integer"))?
                        as usize;
                    if key == "from" {
                        out.from = n;
                    } else {
                        out.size = n;
                    }
                }
                "sort" => out.sort = parse_top_hits_sort(v)?,
                "_source" => out.source = SourceFilter::from_json(v)?,
                "track_scores"
                | "version"
                | "seq_no_primary_term"
                | "explain"
                | "stored_fields"
                | "docvalue_fields"
                | "script_fields"
                | "highlight" => return Err(format!("`{key}` is not supported yet")),
                other => return Err(format!("unknown option `{other}`")),
            }
        }
        out.validate()?;
        Ok(out)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.from.saturating_add(self.size) > MAX_TOP_HITS_WINDOW {
            return Err(format!(
                "`from` + `size` ({}) exceeds the maximum of {MAX_TOP_HITS_WINDOW}",
                self.from.saturating_add(self.size)
            ));
        }
        Ok(())
    }

    /// Documents each segment and the merge keep per bucket.
    pub fn window(&self) -> usize {
        self.from.saturating_add(self.size)
    }

    /// Whether the hits are ordered by score (no sort, or a leading
    /// `_score`), so a hit carries its score as OpenSearch reports it.
    pub fn by_score(&self) -> bool {
        self.sort.is_empty() || self.sort.iter().any(|s| s.field == "_score")
    }
}

fn parse_top_hits_sort(value: &serde_json::Value) -> Result<Vec<TopHitsSort>, String> {
    let entries: Vec<&serde_json::Value> = match value {
        serde_json::Value::Array(items) => items.iter().collect(),
        other => vec![other],
    };
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        let (field, spec) = match entry {
            serde_json::Value::String(field) => (field.clone(), None),
            serde_json::Value::Object(obj) if obj.len() == 1 => {
                let (field, spec) = obj.iter().next().expect("one key");
                (field.clone(), Some(spec))
            }
            other => {
                return Err(format!(
                    "`sort` entries are a field name or `{{field: order}}`, got {other}"
                ))
            }
        };
        if field.is_empty() {
            return Err("`sort` names an empty field".into());
        }
        let default_desc = field == "_score";
        let mut sort = TopHitsSort {
            field,
            descending: default_desc,
            missing_first: false,
            unmapped_type: None,
        };
        let order = |v: &serde_json::Value| -> Result<bool, String> {
            match v.as_str() {
                Some("asc") => Ok(false),
                Some("desc") => Ok(true),
                _ => Err(format!("`order` must be \"asc\" or \"desc\", got {v}")),
            }
        };
        match spec {
            None => {}
            Some(v @ serde_json::Value::String(_)) => sort.descending = order(v)?,
            Some(serde_json::Value::Object(opts)) => {
                for (key, v) in opts {
                    match key.as_str() {
                        "order" => sort.descending = order(v)?,
                        "missing" => {
                            sort.missing_first = match v.as_str() {
                                Some("_first") => true,
                                Some("_last") => false,
                                _ => {
                                    return Err(format!(
                                        "`missing` must be \"_first\" or \"_last\", got {v}"
                                    ))
                                }
                            }
                        }
                        "unmapped_type" => {
                            sort.unmapped_type = Some(
                                v.as_str()
                                    .ok_or("`unmapped_type` must be a string")?
                                    .to_string(),
                            )
                        }
                        other => return Err(format!("unknown sort option `{other}`")),
                    }
                }
            }
            Some(other) => return Err(format!("sort order {other} must be a string or object")),
        }
        if (sort.field == "_score" || sort.field == "_doc")
            && (sort.missing_first || sort.unmapped_type.is_some())
        {
            return Err(format!("`{}` takes only `order`", sort.field));
        }
        out.push(sort);
    }
    Ok(out)
}

/// Body of a `nested` aggregation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggNested {
    pub path: String,
}

/// Body of a `reverse_nested` aggregation: always back to the root
/// document (an OpenSearch `path` to an intermediate level is refused).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggReverseNested {}

/// The single-value metric aggregations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MetricKind {
    Min,
    Max,
    Sum,
    Avg,
    ValueCount,
    Percentiles,
    Stats,
    ExtendedStats,
}

impl MetricKind {
    /// The wire name of the aggregation type.
    pub fn name(self) -> &'static str {
        match self {
            MetricKind::Min => "min",
            MetricKind::Max => "max",
            MetricKind::Sum => "sum",
            MetricKind::Avg => "avg",
            MetricKind::ValueCount => "value_count",
            MetricKind::Percentiles => "percentiles",
            MetricKind::Stats => "stats",
            MetricKind::ExtendedStats => "extended_stats",
        }
    }
}

/// Body of a metric aggregation (`min`, `max`, `sum`, `avg`,
/// `value_count`, `stats`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggMetric {
    pub field: String,
}

/// Body of an `extended_stats` aggregation (#706).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggExtendedStats {
    pub field: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sigma: Option<f64>,
}

/// Filters map or list inside a `filters` bucket aggregation (#706).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum AggFiltersSpec {
    Keyed(std::collections::BTreeMap<String, FilterClause>),
    Anonymous(Vec<FilterClause>),
}

/// Body of a `filters` bucket aggregation (#706).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggFilters {
    pub filters: AggFiltersSpec,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub other_bucket: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub other_bucket_key: Option<String>,
}

/// Body of a `percentiles` aggregation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggPercentiles {
    pub field: String,
    /// Percentiles to return, each in `[0, 100]`. Defaults to
    /// Elasticsearch's `[1, 5, 25, 50, 75, 95, 99]`.
    #[serde(default = "default_percents")]
    pub percents: Vec<f64>,
    /// `true` (the default) returns `values` as an object keyed by
    /// percentile; `false` returns a list of `{key, value}`.
    #[serde(default = "default_keyed", skip_serializing_if = "is_true")]
    pub keyed: bool,
}

fn default_percents() -> Vec<f64> {
    vec![1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0]
}

fn default_keyed() -> bool {
    true
}

fn is_true(value: &bool) -> bool {
    *value
}

/// Most percentiles one `percentiles` aggregation may ask for.
pub const MAX_PERCENTS: usize = 100;

impl AggPercentiles {
    pub fn validate(&self) -> Result<(), String> {
        if self.percents.is_empty() {
            return Err("`percents` must not be empty".into());
        }
        if self.percents.len() > MAX_PERCENTS {
            return Err(format!(
                "`percents` has {} entries; at most {MAX_PERCENTS} are allowed",
                self.percents.len()
            ));
        }
        for p in &self.percents {
            if !p.is_finite() || !(0.0..=100.0).contains(p) {
                return Err(format!("`percents` must be between 0 and 100, got {p}"));
            }
        }
        Ok(())
    }

    /// The key Elasticsearch writes a percentile under: `"50.0"`, `"99.9"`.
    pub fn key(percent: f64) -> String {
        if percent.fract() == 0.0 {
            format!("{percent:.1}")
        } else {
            format!("{percent}")
        }
    }
}

/// Elasticsearch `percentiles` options Kosha does not implement. They get a
/// specific message instead of serde's generic unknown-field one.
fn reject_unsupported_percentiles_options(body: &serde_json::Value) -> Result<(), String> {
    let Some(obj) = body.as_object() else {
        return Ok(());
    };
    for option in ["tdigest", "hdr", "missing", "script", "format"] {
        if obj.contains_key(option) {
            return Err(format!(
                "in `percentiles` aggregation: `{option}` is not supported yet (values are \
                 exact up to a few thousand values and estimated to within 1% beyond that; \
                 documents without the field are skipped)"
            ));
        }
    }
    Ok(())
}

/// Maximum nesting depth of bucket sub-aggregations (#706).
pub const MAX_AGG_DEPTH: usize = 4;

/// Default hard cap on `terms.size` and `composite.size` (#989).
/// Override with `KOSHA_MAX_AGG_BUCKETS` (`0` disables).
pub const DEFAULT_MAX_AGG_BUCKETS: usize = 10_000;

/// Default hard cap on `max_results` and `from + max_results` (#989).
/// Override with `KOSHA_MAX_RESULTS` (`0` disables).
pub const DEFAULT_MAX_RESULTS: usize = 10_000;

/// Default hard cap on `knn.k` (#989).
/// Override with `KOSHA_MAX_KNN_K` (`0` disables).
pub const DEFAULT_MAX_KNN_K: usize = 10_000;

/// Default hard cap on `knn.num_candidates` (#989).
/// Override with `KOSHA_MAX_KNN_NUM_CANDIDATES` (`0` disables).
pub const DEFAULT_MAX_KNN_NUM_CANDIDATES: usize = 10_000;

fn env_cap_usize(var: &str, default: usize) -> usize {
    std::env::var(var)
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(default)
}

pub fn max_agg_buckets_cap() -> usize {
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| env_cap_usize("KOSHA_MAX_AGG_BUCKETS", DEFAULT_MAX_AGG_BUCKETS))
}

pub fn max_results_cap() -> usize {
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| env_cap_usize("KOSHA_MAX_RESULTS", DEFAULT_MAX_RESULTS))
}

pub fn max_knn_k_cap() -> usize {
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| env_cap_usize("KOSHA_MAX_KNN_K", DEFAULT_MAX_KNN_K))
}

pub fn max_knn_num_candidates_cap() -> usize {
    static CAP: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *CAP.get_or_init(|| {
        env_cap_usize(
            "KOSHA_MAX_KNN_NUM_CANDIDATES",
            DEFAULT_MAX_KNN_NUM_CANDIDATES,
        )
    })
}

/// Aggregation type keys `Aggregation` accepts, as reported in parse errors.
const AGGREGATION_KEYS: [&str; 18] = [
    "terms",
    "nested",
    "reverse_nested",
    "filter",
    "top_hits",
    "cardinality",
    "composite",
    "histogram",
    "date_histogram",
    "filters",
    "min",
    "max",
    "sum",
    "avg",
    "value_count",
    "percentiles",
    "stats",
    "extended_stats",
];

impl Aggregation {
    /// The metric kind and field when this is a metric aggregation.
    pub fn metric(&self) -> Option<(MetricKind, &str)> {
        match self {
            Aggregation::Min { min } => Some((MetricKind::Min, &min.field)),
            Aggregation::Max { max } => Some((MetricKind::Max, &max.field)),
            Aggregation::Sum { sum } => Some((MetricKind::Sum, &sum.field)),
            Aggregation::Avg { avg } => Some((MetricKind::Avg, &avg.field)),
            Aggregation::ValueCount { value_count } => {
                Some((MetricKind::ValueCount, &value_count.field))
            }
            Aggregation::Percentiles { percentiles } => {
                Some((MetricKind::Percentiles, &percentiles.field))
            }
            Aggregation::Stats { stats } => Some((MetricKind::Stats, &stats.field)),
            Aggregation::ExtendedStats { extended_stats } => {
                Some((MetricKind::ExtendedStats, &extended_stats.field))
            }
            _ => None,
        }
    }

    /// Whether this aggregation produces buckets and can sit under another
    /// bucket aggregation (#706).
    pub fn is_bucket(&self) -> bool {
        matches!(
            self,
            Aggregation::Terms { .. }
                | Aggregation::Histogram { .. }
                | Aggregation::DateHistogram { .. }
                | Aggregation::Filters { .. }
                | Aggregation::Filter { .. }
                | Aggregation::Composite { .. }
        )
    }

    /// Whether, as a sub-aggregation, this needs the list of its bucket's
    /// documents rather than a per-document partial folded into the
    /// bucket: bucket aggregations, `top_hits` (which documents) and
    /// `reverse_nested` (whose root documents).
    pub fn needs_bucket_docs(&self) -> bool {
        self.is_bucket()
            || matches!(
                self,
                Aggregation::TopHits { .. } | Aggregation::ReverseNested { .. }
            )
    }

    /// The type key this aggregation is written under.
    pub fn type_name(&self) -> &'static str {
        match self {
            Aggregation::Terms { .. } => "terms",
            Aggregation::Cardinality { .. } => "cardinality",
            Aggregation::Composite { .. } => "composite",
            Aggregation::Histogram { .. } => "histogram",
            Aggregation::DateHistogram { .. } => "date_histogram",
            Aggregation::Filters { .. } => "filters",
            Aggregation::Nested { .. } => "nested",
            Aggregation::ReverseNested { .. } => "reverse_nested",
            Aggregation::Filter { .. } => "filter",
            Aggregation::TopHits { .. } => "top_hits",
            other => other.metric().map(|(kind, _)| kind.name()).unwrap_or(""),
        }
    }

    /// Sub-aggregations of a bucket aggregation, if any.
    pub fn sub_aggregations(&self) -> Option<&std::collections::HashMap<String, Aggregation>> {
        match self {
            Aggregation::Terms { aggs, .. }
            | Aggregation::Composite { aggs, .. }
            | Aggregation::Histogram { aggs, .. }
            | Aggregation::DateHistogram { aggs, .. }
            | Aggregation::Filters { aggs, .. }
            | Aggregation::Filter { aggs, .. }
            | Aggregation::ReverseNested { aggs, .. }
            | Aggregation::Nested { aggs, .. } => aggs.as_ref(),
            _ => None,
        }
    }

    /// Checks the parser enforces, repeated for values built in code.
    pub fn validate(&self, name: &str) -> Result<(), String> {
        self.validate_in(name, false, 1)
    }

    /// Whether `sub` may sit directly under this aggregation (#706): anything
    /// under `nested`; metrics, `cardinality`, `top_hits`, nested bucket
    /// aggs (`terms`, `histogram`, `date_histogram`, `filters`, `filter`,
    /// `composite`) up to [`MAX_AGG_DEPTH`], or (inside `nested`)
    /// `reverse_nested`.
    fn allows_sub(&self, sub: &Aggregation, in_nested: bool) -> bool {
        matches!(self, Aggregation::Nested { .. })
            || sub.metric().is_some()
            || sub.is_bucket()
            || matches!(
                sub,
                Aggregation::Cardinality { .. } | Aggregation::TopHits { .. }
            )
            || (in_nested && matches!(sub, Aggregation::ReverseNested { .. }))
    }

    fn validate_in(&self, name: &str, in_nested: bool, depth: usize) -> Result<(), String> {
        let in_agg = |e: String| format!("in aggregation `{name}`: {e}");
        if depth > MAX_AGG_DEPTH {
            return Err(in_agg(format!(
                "aggregation nesting depth exceeds maximum of {MAX_AGG_DEPTH}"
            )));
        }
        if matches!(self, Aggregation::ReverseNested { .. }) && !in_nested {
            return Err(format!(
                "`reverse_nested` aggregation `{name}` can only be used inside a `nested` \
                 aggregation"
            ));
        }
        if let Aggregation::Nested { nested, .. } = self {
            if nested.path.is_empty() || nested.path.contains('\0') {
                return Err(in_agg("`nested` needs a non-empty `path`".into()));
            }
        }
        // `reverse_nested`'s own aggregations run over the root documents.
        let in_nested = match self {
            Aggregation::Nested { .. } => true,
            Aggregation::ReverseNested { .. } => false,
            _ => in_nested,
        };
        let max_buckets = max_agg_buckets_cap();
        match self {
            Aggregation::Terms { terms, .. } => {
                if max_buckets > 0 && terms.size > max_buckets {
                    return Err(in_agg(format!(
                        "`terms.size` ({}) exceeds maximum of {max_buckets}",
                        terms.size
                    )));
                }
            }
            Aggregation::Composite { composite, .. } => {
                if max_buckets > 0 && composite.size > max_buckets {
                    return Err(in_agg(format!(
                        "`composite.size` ({}) exceeds maximum of {max_buckets}",
                        composite.size
                    )));
                }
            }
            Aggregation::Histogram { histogram, .. } => histogram.validate().map_err(in_agg)?,
            Aggregation::DateHistogram { date_histogram, .. } => {
                date_histogram.validate().map_err(in_agg)?
            }
            Aggregation::Percentiles { percentiles } => percentiles.validate().map_err(in_agg)?,
            Aggregation::TopHits { top_hits } => top_hits.validate().map_err(in_agg)?,
            Aggregation::ExtendedStats { extended_stats } => {
                if let Some(sigma) = extended_stats.sigma {
                    if !sigma.is_finite() || sigma < 0.0 {
                        return Err(in_agg(
                            "`sigma` must be a non-negative finite number".into(),
                        ));
                    }
                }
            }
            _ => {}
        }
        if let Some(subs) = self.sub_aggregations() {
            for (sub_name, sub) in subs {
                if !self.allows_sub(sub, in_nested) {
                    return Err(nested_bucket_error(name, sub_name, sub.type_name()));
                }
                sub.validate_in(sub_name, in_nested, depth + 1)?;
            }
        }
        Ok(())
    }
}

/// Aggregation types that may carry `aggs`: the bucket aggregations,
/// `nested`, and `reverse_nested` (over the root documents).
const BUCKET_AGGREGATION_KEYS: [&str; 8] = [
    "terms",
    "composite",
    "histogram",
    "date_histogram",
    "filters",
    "filter",
    "nested",
    "reverse_nested",
];

/// Elasticsearch histogram options Kosha does not implement yet. They get
/// a specific message instead of serde's generic unknown-field one, so a
/// caller knows the option is recognised but unsupported rather than
/// misspelled.
fn reject_unsupported_histogram_options(
    kind: &str,
    body: &serde_json::Value,
) -> Result<(), String> {
    let Some(obj) = body.as_object() else {
        return Ok(());
    };
    // `date_histogram` takes `format` (it sets `key_as_string`; see
    // `AggDateHistogram::format`). A numeric `histogram`'s `format` is a
    // Java DecimalFormat pattern, which Kosha does not implement.
    for option in ["keyed", "order", "missing", "format"] {
        if option == "format" && kind == "date_histogram" {
            continue;
        }
        if obj.contains_key(option) {
            return Err(format!(
                "in `{kind}` aggregation: `{option}` is not supported yet (buckets are sorted \
                 by key ascending, documents without a value are not counted, and \
                 `key_as_string` is RFC 3339)"
            ));
        }
    }
    if kind == "histogram" && obj.contains_key("time_zone") {
        return Err(
            "in `histogram` aggregation: `time_zone` applies only to `date_histogram`".into(),
        );
    }
    Ok(())
}

fn nested_bucket_error(parent: &str, name: &str, kind: &str) -> String {
    format!(
        "sub-aggregation `{name}` of `{parent}` is a `{kind}` aggregation, which cannot be \
         nested directly under `{parent}`"
    )
}

/// Deserialized by dispatching on the aggregation's type key rather than
/// with `#[serde(untagged)]`, for the same reason as [`FilterClause`]
/// (issue #170): untagged tries each variant in turn, so a misspelled type
/// or an unsupported one (`{"stats": ...}`) would at best produce serde's
/// unhelpful "did not match any variant", and a new variant whose body
/// happened to fit would silently capture another type's JSON.
///
/// The object holds exactly one type key, plus — for the bucket
/// aggregations `terms`, `composite`, `histogram` and `date_histogram`
/// only — an optional `aggs` (or `aggregations`) map of metric
/// sub-aggregations, as in Elasticsearch.
impl<'de> Deserialize<'de> for Aggregation {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::Error as _;
        let expected = || AGGREGATION_KEYS.join(", ");
        let value = serde_json::Value::deserialize(deserializer)?;
        let serde_json::Value::Object(mut obj) = value else {
            return Err(D::Error::custom(format!(
                "aggregation must be a JSON object with exactly one of: {}",
                expected()
            )));
        };

        let subs = match (obj.remove("aggs"), obj.remove("aggregations")) {
            (Some(_), Some(_)) => {
                return Err(D::Error::custom(
                    "aggregation has both `aggs` and `aggregations`; use one",
                ))
            }
            (Some(v), None) | (None, Some(v)) => Some(v),
            (None, None) => None,
        };

        let mut keys = obj.keys();
        let key = keys
            .next()
            .ok_or_else(|| {
                D::Error::custom(format!(
                    "aggregation has no type; expected exactly one of: {}",
                    expected()
                ))
            })?
            .clone();
        if let Some(extra) = keys.next() {
            return Err(D::Error::custom(format!(
                "aggregation must have exactly one type, found `{key}` and `{extra}`; give \
                 each aggregation its own name"
            )));
        }
        let inner = obj.remove(&key).unwrap_or(serde_json::Value::Null);
        fn body<T, E>(kind: &str, v: serde_json::Value) -> Result<T, E>
        where
            T: serde::de::DeserializeOwned,
            E: serde::de::Error,
        {
            serde_json::from_value(v)
                .map_err(|e| E::custom(format!("in `{kind}` aggregation: {e}")))
        }

        let subs: Option<std::collections::HashMap<String, Aggregation>> = match subs {
            None => None,
            Some(v) => {
                if !BUCKET_AGGREGATION_KEYS.contains(&key.as_str()) {
                    return Err(D::Error::custom(format!(
                        "`{key}` aggregation cannot have sub-aggregations; only the bucket \
                         aggregations ({}) take `aggs`",
                        BUCKET_AGGREGATION_KEYS.join(", ")
                    )));
                }
                let map: std::collections::HashMap<String, Aggregation> =
                    serde_json::from_value(v).map_err(D::Error::custom)?;
                for (name, sub) in &map {
                    let allowed = key == "nested"
                        || sub.metric().is_some()
                        || sub.is_bucket()
                        || matches!(
                            sub,
                            Aggregation::Cardinality { .. }
                                | Aggregation::ReverseNested { .. }
                                | Aggregation::TopHits { .. }
                        );
                    if !allowed {
                        return Err(D::Error::custom(nested_bucket_error(
                            &key,
                            name,
                            sub.type_name(),
                        )));
                    }
                }
                Some(map)
            }
        };

        match key.as_str() {
            "terms" => Ok(Aggregation::Terms {
                terms: body(&key, inner)?,
                aggs: subs,
            }),
            "cardinality" => Ok(Aggregation::Cardinality {
                cardinality: body(&key, inner)?,
            }),
            "nested" => {
                let nested: AggNested = body(&key, inner)?;
                if nested.path.is_empty() || nested.path.contains('\0') {
                    return Err(D::Error::custom(
                        "`nested` aggregation needs a non-empty `path`",
                    ));
                }
                Ok(Aggregation::Nested { nested, aggs: subs })
            }
            "reverse_nested" => {
                if inner.get("path").is_some() {
                    return Err(D::Error::custom(
                        "in `reverse_nested` aggregation: `path` is not supported; it always \
                         joins back to the root document",
                    ));
                }
                let inner = if inner.is_null() {
                    serde_json::json!({})
                } else {
                    inner
                };
                Ok(Aggregation::ReverseNested {
                    reverse_nested: body(&key, inner)?,
                    aggs: subs,
                })
            }
            "filter" => {
                if inner.is_null() {
                    return Err(D::Error::custom("`filter` aggregation needs a filter"));
                }
                Ok(Aggregation::Filter {
                    filter: body(&key, inner)?,
                    aggs: subs,
                })
            }
            "top_hits" => Ok(Aggregation::TopHits {
                top_hits: AggTopHits::from_json(inner)
                    .map_err(|e| D::Error::custom(format!("in `top_hits` aggregation: {e}")))?,
            }),
            "composite" => Ok(Aggregation::Composite {
                composite: body(&key, inner)?,
                aggs: subs,
            }),
            "min" => Ok(Aggregation::Min {
                min: body(&key, inner)?,
            }),
            "max" => Ok(Aggregation::Max {
                max: body(&key, inner)?,
            }),
            "sum" => Ok(Aggregation::Sum {
                sum: body(&key, inner)?,
            }),
            "avg" => Ok(Aggregation::Avg {
                avg: body(&key, inner)?,
            }),
            "value_count" => Ok(Aggregation::ValueCount {
                value_count: body(&key, inner)?,
            }),
            "percentiles" => {
                reject_unsupported_percentiles_options(&inner).map_err(D::Error::custom)?;
                let percentiles: AggPercentiles = body(&key, inner)?;
                percentiles
                    .validate()
                    .map_err(|e| D::Error::custom(format!("in `percentiles` aggregation: {e}")))?;
                Ok(Aggregation::Percentiles { percentiles })
            }
            "stats" => Ok(Aggregation::Stats {
                stats: body(&key, inner)?,
            }),
            "extended_stats" => {
                let extended_stats: AggExtendedStats = body(&key, inner)?;
                if let Some(sigma) = extended_stats.sigma {
                    if !sigma.is_finite() || sigma < 0.0 {
                        return Err(D::Error::custom(
                            "in `extended_stats` aggregation: `sigma` must be a non-negative finite number",
                        ));
                    }
                }
                Ok(Aggregation::ExtendedStats { extended_stats })
            }
            "filters" => Ok(Aggregation::Filters {
                filters: body(&key, inner)?,
                aggs: subs,
            }),
            "histogram" => {
                reject_unsupported_histogram_options(&key, &inner).map_err(D::Error::custom)?;
                let histogram: AggHistogram = body(&key, inner)?;
                histogram
                    .validate()
                    .map_err(|e| D::Error::custom(format!("in `histogram` aggregation: {e}")))?;
                Ok(Aggregation::Histogram {
                    histogram,
                    aggs: subs,
                })
            }
            "date_histogram" => {
                reject_unsupported_histogram_options(&key, &inner).map_err(D::Error::custom)?;
                let date_histogram: AggDateHistogram = body(&key, inner)?;
                date_histogram.validate().map_err(|e| {
                    D::Error::custom(format!("in `date_histogram` aggregation: {e}"))
                })?;
                Ok(Aggregation::DateHistogram {
                    date_histogram,
                    aggs: subs,
                })
            }
            other => {
                let hint = match other {
                    "percentile_ranks"
                    | "auto_date_histogram"
                    | "variable_width_histogram"
                    | "range" => " (not supported yet)",
                    "count" => " — use `value_count`, or `total_hits` for the number of matches",
                    "average" | "mean" => " — did you mean `avg`?",
                    "minimum" => " — did you mean `min`?",
                    "maximum" => " — did you mean `max`?",
                    _ => "",
                };
                Err(D::Error::custom(format!(
                    "unknown aggregation type `{other}`{hint}; expected one of: {}",
                    expected()
                )))
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggTerms {
    pub field: String,
    #[serde(default = "default_agg_size")]
    pub size: usize,
    /// Minimum document count for a bucket to be returned (#706).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_doc_count: Option<usize>,
    /// Bucket key for documents missing the field (#706).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing: Option<String>,
    /// Sort order override, e.g. `{"_count": "asc"}`, `{"_key": "desc"}`, or
    /// `{"avg_latency": "desc"}` (#706).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<serde_json::Value>,
}
fn default_agg_size() -> usize {
    10
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggCardinality {
    pub field: String,
    #[serde(default = "default_precision")]
    pub precision_threshold: usize,
}
fn default_precision() -> usize {
    40000
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggComposite {
    pub size: usize,
    pub sources: Vec<AggCompositeSource>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<std::collections::HashMap<String, String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggCompositeSource {
    #[serde(flatten)]
    pub source: std::collections::HashMap<String, AggCompositeTerms>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggCompositeTerms {
    pub terms: AggCompositeField,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggCompositeField {
    pub field: String,
}

/// Aggregation results keyed by aggregation name.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggregationResults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub per_document: Option<AggBucketResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_documents: Option<AggMetricResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub matched_docs: Option<AggCompositeResult>,
    #[serde(flatten)]
    pub extra: std::collections::HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggBucketResult {
    pub buckets: Vec<AggBucket>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AggBucket {
    pub key: String,
    pub doc_count: usize,
    /// Results of the bucket aggregation's metric sub-aggregations, keyed
    /// by sub-aggregation name and serialized inline next to `key` and
    /// `doc_count`, as Elasticsearch does. Empty when none were asked for.
    #[serde(
        flatten,
        default,
        skip_serializing_if = "std::collections::BTreeMap::is_empty"
    )]
    pub sub_aggregations: std::collections::BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggMetricResult {
    pub value: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AggCompositeResult {
    pub buckets: Vec<AggCompositeBucket>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after_key: Option<std::collections::HashMap<String, String>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AggCompositeBucket {
    pub key: std::collections::HashMap<String, String>,
    pub doc_count: usize,
    /// See [`AggBucket::sub_aggregations`].
    #[serde(
        flatten,
        default,
        skip_serializing_if = "std::collections::BTreeMap::is_empty"
    )]
    pub sub_aggregations: std::collections::BTreeMap<String, serde_json::Value>,
}

// ─── Storage abstraction (local fs / S3 / etc.) ───────────────────────────

/// Storage backends implement this to provide file I/O for segments.
/// Kosha's core uses this instead of std::fs directly, so S3 / GCS / etc.
/// can be plugged in without modifying core code.
pub trait StorageBackend: std::fmt::Debug + Send + Sync {
    fn read(&self, path: &str) -> Result<Vec<u8>, KoshaError>;
    fn write(&self, path: &str, data: &[u8]) -> Result<(), KoshaError>;
    fn exists(&self, path: &str) -> bool;
    fn delete(&self, path: &str) -> Result<(), KoshaError>;
    /// Delete a batch of objects. Backends that support native bulk delete
    /// (such as S3 `DeleteObjects`, up to 1,000 keys per call) override this
    /// for high-throughput segment GC; the default falls back to sequential
    /// [`StorageBackend::delete`] calls.
    fn delete_batch(&self, paths: &[String]) -> Result<(), KoshaError> {
        for path in paths {
            self.delete(path)?;
        }
        Ok(())
    }
    fn list(&self, path: &str) -> Result<Vec<String>, KoshaError>;
    fn create_dir_all(&self, path: &str) -> Result<(), KoshaError>;

    /// Every object under `prefix`, recursively, with its size and
    /// last-modified time. Paths are relative to the storage root, like the
    /// ones the other methods take. Used by segment GC (#239), which must
    /// see what the object store holds rather than what a manifest says.
    /// Backends that cannot list return `Unsupported`.
    fn list_objects(&self, prefix: &str) -> Result<Vec<ObjectMeta>, KoshaError> {
        let _ = prefix;
        Err(KoshaError::Io(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "this storage backend cannot list objects",
        )))
    }
}

/// One stored object, as [`StorageBackend::list_objects`] reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    /// Path relative to the storage root, `/`-separated.
    pub path: String,
    pub size: u64,
    /// Unix epoch milliseconds.
    pub last_modified_ms: u64,
}

/// Local filesystem implementation of StorageBackend.
#[derive(Debug, Clone)]
pub struct LocalStorage {
    pub root: std::path::PathBuf,
}

impl LocalStorage {
    pub fn new(root: std::path::PathBuf) -> Self {
        Self { root }
    }
}

/// Overwrite `path` atomically: write to a sibling temp file, then `rename`
/// over the destination. POSIX (and Windows, via the same
/// `std::fs::rename`-backed semantics) guarantees a rename within one
/// directory is atomic — a reader always sees either the old complete file
/// or the new complete one, never a truncated/partial one.
///
/// `std::fs::write` (what this replaces) truncates the destination before
/// filling it back in. That's fine for a brand-new path nobody else can see
/// yet, but every `StorageBackend::write` call here can also be an in-place
/// rewrite of a file that's already published and being concurrently read
/// (a segment mid-search, a WAL file mid-recovery) — or can simply be
/// interrupted mid-write (process kill, OOM). Either way a reader landing in
/// the truncate-then-fill window, or a later read of a write that never
/// finished, sees a short file. For JSON that surfaces as `serde_json`
/// failing with "EOF while parsing a value"; for a segment's binary files it
/// silently corrupts data that then gets faithfully copied to S3 by whatever
/// syncs the segment afterward, baking the corruption into the source of
/// truth. See PR #45 (`kosha-segment`'s narrower fix for the same class of
/// bug in the footer-rewrite admin paths) for the incident this generalizes.
///
/// The temp filename includes the PID and a per-process atomic counter so
/// concurrent writes to the *same* path never collide on the same temp file.
pub fn atomic_write(path: &std::path::Path, data: &[u8]) -> Result<(), KoshaError> {
    atomic_write_with(path, |tmp| std::fs::write(tmp, data))
}

/// [`atomic_write`] with the temp file filled by `fill` (a copy, a
/// stream): `path` only ever appears complete. When `fill` or the rename
/// fails, the temp file is removed, so a failed write (`ENOSPC` part-way)
/// leaves neither a truncated `path` nor a stray temp file.
pub fn atomic_write_with(
    path: &std::path::Path,
    fill: impl FnOnce(&std::path::Path) -> std::io::Result<()>,
) -> Result<(), KoshaError> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);

    let dir = path.parent().ok_or_else(|| {
        KoshaError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("atomic_write: {} has no parent directory", path.display()),
        ))
    })?;
    let file_name = path.file_name().and_then(|n| n.to_str()).ok_or_else(|| {
        KoshaError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("atomic_write: {} has no file name", path.display()),
        ))
    })?;
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_path = dir.join(format!(".{file_name}.tmp.{}.{n}", std::process::id()));

    let written = fill(&tmp_path).and_then(|()| std::fs::rename(&tmp_path, path));
    if let Err(e) = written {
        if let Err(rm) = std::fs::remove_file(&tmp_path) {
            if rm.kind() != std::io::ErrorKind::NotFound {
                eprintln!(
                    "WARN: removing temp file {} after a failed write also failed: {rm}",
                    tmp_path.display()
                );
            }
        }
        return Err(e.into());
    }
    Ok(())
}

/// [`std::fs::create_dir_all`] whose error names the directory. A bare
/// `io::Error` says only "Permission denied", and a write after an ignored
/// failure reports NotFound on a file instead of the real cause.
pub fn create_dir_named(dir: &std::path::Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dir).map_err(|e| dir_error(dir, e))
}

/// `e`, a failure to create `dir`, with `dir` in its message.
pub fn dir_error(dir: &std::path::Path, e: std::io::Error) -> std::io::Error {
    std::io::Error::new(e.kind(), format!("cannot create {}: {e}", dir.display()))
}

/// The process's observer of files and directories removed from the local
/// segment cache (kosha-cache's evictions), set once by the one cache of
/// directory contents that must hear of them: kosha-segment's span listing
/// cache, which cannot see an unlink landing in the same filesystem
/// timestamp tick as a listing it holds. Lives here because neither crate
/// depends on the other.
static LOCAL_REMOVAL_OBSERVER: std::sync::OnceLock<fn(&std::path::Path)> =
    std::sync::OnceLock::new();

/// Register `observer` for [`note_local_removal`]. `false` when another
/// one is registered already (there is one by design).
pub fn observe_local_removals(observer: fn(&std::path::Path)) -> bool {
    LOCAL_REMOVAL_OBSERVER.set(observer).is_ok()
}

/// `path` (a file or a directory under the local cache root) was just
/// removed. Call after the removal, whether or not it fully succeeded,
/// and while holding no lock other threads wait on: the observer takes
/// its own lock.
pub fn note_local_removal(path: &std::path::Path) {
    if let Some(observer) = LOCAL_REMOVAL_OBSERVER.get() {
        observer(path);
    }
}

/// Bytes of files the local segment cache removed that still occupy disk
/// because the process holds them open (kosha-segment's mapped
/// `doc_store.offsets`, `KOSHA_DOC_IDS_MMAP=1`): an unlinked inode keeps its
/// blocks until its last map closes. kosha-cache counts them as in use
/// against its byte budget until then. Lives here because neither crate
/// depends on the other.
static REMOVED_LOCAL_BYTES_HELD: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// `bytes` of a removed file are still held on disk (see
/// [`removed_local_bytes_held`]).
pub fn hold_removed_local_bytes(bytes: u64) {
    REMOVED_LOCAL_BYTES_HELD.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
}

/// `bytes` held by [`hold_removed_local_bytes`] were released (the last
/// map of the unlinked file closed).
pub fn release_removed_local_bytes(bytes: u64) {
    use std::sync::atomic::Ordering::Relaxed;
    let mut held = REMOVED_LOCAL_BYTES_HELD.load(Relaxed);
    while let Err(now) = REMOVED_LOCAL_BYTES_HELD.compare_exchange_weak(
        held,
        held.saturating_sub(bytes),
        Relaxed,
        Relaxed,
    ) {
        held = now;
    }
}

/// Bytes of removed local files still held on disk by the process.
pub fn removed_local_bytes_held() -> u64 {
    REMOVED_LOCAL_BYTES_HELD.load(std::sync::atomic::Ordering::Relaxed)
}

impl StorageBackend for LocalStorage {
    fn read(&self, path: &str) -> Result<Vec<u8>, KoshaError> {
        Ok(std::fs::read(self.root.join(path))?)
    }
    fn write(&self, path: &str, data: &[u8]) -> Result<(), KoshaError> {
        let full = self.root.join(path);
        if let Some(dir) = full.parent() {
            create_dir_named(dir)?;
        }
        atomic_write(&full, data)
    }
    fn exists(&self, path: &str) -> bool {
        self.root.join(path).exists()
    }
    fn delete(&self, path: &str) -> Result<(), KoshaError> {
        let p = self.root.join(path);
        if p.is_dir() {
            std::fs::remove_dir_all(&p)?;
        } else {
            std::fs::remove_file(&p)?;
        }
        Ok(())
    }
    fn list(&self, path: &str) -> Result<Vec<String>, KoshaError> {
        let dir = self.root.join(path);
        let mut entries = Vec::new();
        if dir.exists() {
            for entry in std::fs::read_dir(&dir)? {
                let entry = entry?;
                if let Some(name) = entry.file_name().to_str() {
                    entries.push(name.to_string());
                }
            }
        }
        Ok(entries)
    }
    fn create_dir_all(&self, path: &str) -> Result<(), KoshaError> {
        Ok(std::fs::create_dir_all(self.root.join(path))?)
    }
    fn list_objects(&self, prefix: &str) -> Result<Vec<ObjectMeta>, KoshaError> {
        fn walk(
            dir: &std::path::Path,
            root: &std::path::Path,
            out: &mut Vec<ObjectMeta>,
        ) -> std::io::Result<()> {
            let entries = match std::fs::read_dir(dir) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                Err(e) => return Err(e),
            };
            for entry in entries {
                let entry = entry?;
                let meta = entry.metadata()?;
                let path = entry.path();
                if meta.is_dir() {
                    walk(&path, root, out)?;
                } else if let Ok(rel) = path.strip_prefix(root) {
                    let last_modified_ms = meta
                        .modified()
                        .ok()
                        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                        .map_or(0, |d| d.as_millis() as u64);
                    out.push(ObjectMeta {
                        path: rel.to_string_lossy().replace('\\', "/"),
                        size: meta.len(),
                        last_modified_ms,
                    });
                }
            }
            Ok(())
        }
        let mut out = Vec::new();
        // A prefix names a directory here: `ns/` and `ns` list the same.
        let start = self.root.join(prefix.trim_end_matches('/'));
        walk(&start, &self.root, &mut out)?;
        out.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(out)
    }
}

// ─── WAL (Write-Ahead Log) types ──────────────────────────────────────────

/// Recorded version of a conditionally deleted document (#948).
///
/// Kept on [`Manifest::versioned_tombstones`] (and WAL records until
/// published) so a late, out-of-order conditional upsert or delete at an
/// older version cannot resurrect or overwrite a newer deletion. Expired
/// tombstones are pruned during compaction once `deleted_at_ms` is older
/// than `KOSHA_VERSIONED_TOMBSTONE_GRACE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionedTombstone {
    /// Name of the version field checked by the delete condition (e.g. `"version"`).
    pub field: String,
    /// Version value at which the document was deleted.
    pub version: String,
    /// Wall-clock time (Unix milliseconds) when this tombstone was recorded.
    pub deleted_at_ms: u64,
}

/// One `(id, version)` pair in a version-checked `POST /delete` request (#948).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionedDeleteItem {
    pub id: DocumentId,
    pub version: String,
}

/// A single WAL record: a batch of documents for one namespace at a point in time.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WalRecord {
    pub namespace: NamespaceId,
    pub documents: Vec<Document>,
    #[serde(default)]
    pub deleted_ids: Vec<DocumentId>,
    /// Versioned tombstones carried by a conditional delete record (#948).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub versioned_deletes: Vec<(DocumentId, VersionedTombstone)>,
    pub timestamp: u64,
}

impl WalRecord {
    pub fn new(namespace: NamespaceId, documents: Vec<Document>) -> Self {
        use std::time::{SystemTime, UNIX_EPOCH};
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        Self {
            namespace,
            documents,
            deleted_ids: Vec::new(),
            versioned_deletes: Vec::new(),
            timestamp,
        }
    }
}

/// Summary of a WAL file for recovery ordering.
#[derive(Debug, Clone)]
pub struct WalFileInfo {
    pub path: String,
    pub record_count: u32,
    pub first_timestamp: u64,
}

// ─── Segment metadata ──────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DocRecord {
    pub doc_id: DocumentId,
    pub doc_seq: u32,
    pub field_length: u32,
    pub fields: Vec<Field>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Footer {
    pub segment_id: SegmentId,
    pub doc_count: u32,
    pub total_field_length: u64,
    pub avg_field_length: f64,
    pub bm25_params: Bm25Params,
    pub created_at: String,
    /// Per string-filter-field bloom filters for segment pruning.
    ///
    /// `None` means a legacy segment written before blooms existed — callers
    /// must not prune. `Some(map)` means field inventory is known: a missing
    /// field key means the segment has no values for that field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_blooms: Option<HashMap<String, BloomFilter>>,
    /// Bloom over the segment's inverted-index vocabulary (tokenized query
    /// terms). Used to skip segments that cannot contain required BM25 terms
    /// without opening `inverted.idx`.
    ///
    /// `None` means a legacy segment — callers must not prune on query terms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub term_bloom: Option<BloomFilter>,
    /// Segment format version. `0` (the `#[serde(default)]`) means a legacy
    /// segment written before `doc_store.offsets` existed — readers must not
    /// assume that sidecar is present or trustworthy even if it happens to
    /// exist on disk. `1` means the writer emitted `doc_store.offsets`
    /// alongside `doc_store.bin`, enabling lazy per-document loading instead
    /// of parsing the whole segment into memory to open it. `2` means
    /// `inverted.idx` is in the v2 table-of-contents layout
    /// (`kosha_segment::LazyInvertedIndex`), read lazily with zero parsing
    /// at open. Informational for `inverted.idx` — that file self-describes
    /// via a magic prefix, and readers fall back to the v1 stream parse for
    /// older segments regardless of this number.
    #[serde(default)]
    pub format_version: u32,
    /// `ignore_above` cap (in chars) the writer applied to `Text` values
    /// before copying them into `filters.bin` and `filter_blooms` (issue
    /// #243). A `Text` value longer than this is still tokenized into the
    /// inverted index and stored in the doc store, but is not filterable,
    /// sortable or aggregatable by exact value — the same semantics as
    /// Elasticsearch's dynamic-mapping `keyword` subfield (`ignore_above:
    /// 256`). `None` means no cap: a segment written before the cap existed
    /// (every `Text` value was copied) or one written with the cap disabled.
    /// Informational only — `filters.bin`'s byte layout is unchanged, so
    /// readers need not consult it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_filter_ignore_above: Option<u32>,
    /// `true` when the writer moved parsed `Vector` field values out of
    /// `doc_store.bin` into the binary `doc_vectors.bin` sidecar (#243).
    /// The doc store then keeps each such field with an **empty** value as
    /// a placeholder (name, type and position preserved), and
    /// `SegmentReader` fills it back in from the sidecar on every
    /// doc-record read. `false` (the default, and every segment written
    /// before #243) means vectors are inline JSON in the doc store.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub doc_vectors: bool,
    /// `true` when every `postings-*.bin` shard was written raw, never
    /// zstd-wrapped (#245). A raw shard's bytes are exactly the logical
    /// layout the `inverted.idx` TOC points into, so a query node can fetch
    /// just its query terms' `(postings_off, postings_len)` spans with
    /// ranged GETs instead of whole shards. `false` (the default, and every
    /// segment written before #245) means a shard of 4 KiB or more may be
    /// compressed as a whole file and must be fetched whole. Readers that
    /// predate the flag read raw shards unchanged (the wrapper was always
    /// optional), so a rollback still reads these segments.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub posting_blobs_raw: bool,
    /// Number of `postings-*.bin` shards when the writer sized it to the
    /// segment (`KOSHA_POSTING_SHARD_LAYOUT=sized`); `None` means the fixed
    /// 256. A copy of the `inverted.idx` header's count, which stays the
    /// authority: hydration never names files from this one, it only tells
    /// a presence miss that the header is worth reading (and the cache
    /// policy's read hints, #389, which file a query touched). Older readers
    /// ignore it, and reject the sized TOC itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub posting_blob_shards: Option<u32>,
    /// `true` when `inverted.idx` is written in the blocked dictionary layout
    /// (`BLOCKED_SPLIT_INVERTED_VERSION`, independently compressed ~32 KiB
    /// sorted blocks) accompanied by the tiny `inverted.prefix` sparse prefix
    /// index sidecar (`KOSHA_INVERTED_PREFIX_INDEX=on`). Query nodes fetch
    /// only `inverted.prefix` in the scoring round and range-GET only the
    /// dictionary block(s) covering the query's terms into
    /// `inverted.idx.spans/`, avoiding whole-file `inverted.idx` downloads
    /// and multi-GiB resident TOC memory on large namespaces. `false` (the
    /// default, and every legacy segment) uses the monolithic `inverted.idx`
    /// TOC layout.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub inverted_prefix_index: bool,
    /// The columnar filter index directory (#244): one entry per filter
    /// column, naming the `filters-NNN.col` file that holds it, plus its
    /// per-segment stats. `Some` means the segment's filter values live in
    /// `filters.toc` + those column files and it has **no** `filters.bin`;
    /// `None` (the default, and every segment written before #244 or with
    /// `KOSHA_FILTERS_WRITE_VERSION=1`) means they live in `filters.bin`.
    /// This field is how readers and the hydration planner pick the
    /// format: they never guess from which files happen to be local. It
    /// is also what lets a query node fetch only the columns a query
    /// touches without first fetching `filters.toc` to learn file names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_columns: Option<Vec<FilterColumnMeta>>,
    /// The analysis chains this segment's `Text` fields were indexed with
    /// (issues #220, #221). `None` — every segment written before
    /// analyzers existed, and every segment written since with default
    /// settings — means the legacy `standard@1` chain for every field.
    /// Queries are analyzed per segment with these chains, so a segment
    /// keeps matching the way it was written whatever the namespace's
    /// current schema says. See [`analysis`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub analysis: Option<SegmentAnalysis>,
    /// Per-field postings and statistics (issue #249). `None` — every
    /// segment written before per-field indexes existed, or with
    /// `KOSHA_FIELD_INDEX=off` — means the segment has only the combined
    /// index: a field-restricted query is answered from it (matching in
    /// any field), never with zero hits. See [`fields`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field_index: Option<FieldIndex>,
    /// Bloom over the deletion neighbourhood of the combined-index terms
    /// (each term and every string one character deletion away from it),
    /// for pruning one-edit fuzzy queries (issue #201): see
    /// [`fuzzy::build_fuzzy_bloom`]. `None` — segments written before
    /// #201, and segments whose neighbourhood is too large for a useful
    /// bloom — means fuzzy queries cannot prune the segment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fuzzy_bloom: Option<BloomFilter>,
    /// The vector columns this segment indexes, one ANN index each (#204).
    ///
    /// `None` — every segment written before vector columns existed — is a
    /// *legacy* segment: its one `vector.idx` (if any) holds vectors of an
    /// unknown field and answers a kNN on any field name (see
    /// `kosha_segment::SegmentReader::vector_field`). `Some(list)` is
    /// authoritative: a field not listed has no vectors in this segment,
    /// and `Some([])` means the segment has no vector index at all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_fields: Option<Vec<VectorFieldMeta>>,
    /// Late-interaction (multi-vector) fields in this segment (#205): one
    /// entry per `Vector` field whose values were bags of token vectors
    /// (`[[f32; dim]; n]`). Entry `i`'s files are
    /// `multivec.{i}.bags` and `multivec.{i}.ivf`. Empty — every segment
    /// written before #205, and every segment without a bag — means no
    /// late-interaction data; nothing is serialized then, so such footers
    /// stay byte-identical to before.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub multi_vectors: Vec<MultiVectorField>,
    /// How `doc_store.bin` records are compressed (research #388). `None`
    /// — every segment written before #388, and every segment written
    /// since without `KOSHA_DOC_STORE_COMPRESSION=zstd` — means records
    /// are stored raw, exactly as before; nothing is serialized then, so
    /// such footers stay byte-identical. `Some` means each record is its
    /// own zstd frame (or kept raw when compression would not shrink it),
    /// the per-segment dictionary sits in the `doc_store.offsets` trailer,
    /// and `doc_store.offsets` spans are of the stored (compressed) bytes,
    /// so ranged page reads still fetch only the records they need.
    /// Readers that predate #388 ignore this field and fail to parse such
    /// records ("truncated or malformed"): roll back only after compacting
    /// with `KOSHA_DOC_STORE_COMPRESSION=none`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub doc_store_compression: Option<DocStoreCompression>,
    /// Chronological epoch-millisecond bounds for the namespace's designated
    /// time field (default `@timestamp`), recorded for both row-format and
    /// columnar segments (#702) so time-range pruning works even before
    /// columnar filters are enabled and populates `ManifestEntry::time_bounds`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_bounds: Option<SegmentTimeBounds>,
    /// Fields this segment stored without indexing them (`indexed: false`,
    /// #727) because the schema said so when it was written. Empty —
    /// segments without store-only fields, and every segment written
    /// before this was recorded — serializes nothing, so such footers stay
    /// byte-identical. Read when the segment is published, to list it as
    /// [`Manifest::reindex_pending`] for a field whose indexing was enabled
    /// while it was being written (see [`reindex`]).
    #[serde(default, skip_serializing_if = "std::collections::BTreeSet::is_empty")]
    pub unindexed_fields: std::collections::BTreeSet<String>,
}

/// Per-segment chronological bounds for one time field (#702).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentTimeBounds {
    pub field: String,
    pub min_ms: i64,
    pub max_ms: i64,
}

/// `Footer::doc_store_compression` (research #388).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocStoreCompression {
    /// Codec id. Only [`DocStoreCompression::ZSTD_DICT`] exists; a reader
    /// refuses to open a segment naming any other codec rather than guess.
    pub codec: String,
    /// zstd level the records were compressed at (informational).
    pub level: i32,
    /// Length of the trained dictionary in the `doc_store.offsets`
    /// trailer; `0` means plain zstd without a dictionary.
    pub dict_bytes: u32,
}

impl DocStoreCompression {
    /// Per-record zstd frames with a per-segment trained dictionary.
    pub const ZSTD_DICT: &'static str = "zstd-dict";
}

/// Value type of one filter column (#244). A field name can appear with
/// more than one kind in one segment (documents disagree on its type), so
/// a column is keyed by `(name, kind)`, exactly like [`FilterStore`]'s
/// three maps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FilterColumnKind {
    /// Keyword, Boolean, Date and (capped) Text values.
    String,
    Integer,
    Float,
}

/// A min/max bound in [`FilterColumnStats`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum FilterStatValue {
    Integer(i64),
    Float(f64),
    String(String),
}

/// Per-segment statistics of one filter column (#244), recorded so later
/// work can skip segments by range the way `filter_blooms` skips them by
/// term. Every field is optional on the wire; `None` means "unknown", and
/// a reader must then not skip on it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FilterColumnStats {
    /// Number of `(doc, value)` entries.
    #[serde(default)]
    pub values: u64,
    /// Number of distinct documents holding at least one value.
    #[serde(default)]
    pub docs: u64,
    /// Number of distinct values. Exact (the dictionary size) for string
    /// columns; exact for numeric ones too (`f64` by bit pattern).
    #[serde(default)]
    pub distinct: u64,
    /// Smallest value. For floats only finite values count, and the bound
    /// is omitted if the column holds none. For strings it is omitted when
    /// longer than [`FILTER_STAT_MAX_STRING_BYTES`] (a truncated minimum
    /// would still be a bound, but a truncated maximum would not).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<FilterStatValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<FilterStatValue>,
    /// `true` when a float column holds a NaN or infinite value, which
    /// `min`/`max` do not describe.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub non_finite: bool,
    /// Chronological epoch-millisecond bounds when every non-empty value in a
    /// string column parsed as an ISO-8601/RFC 3339 date (#702). Enables exact
    /// chronological range pruning across mixed timezone offsets, variable
    /// fractional-second precision, and numeric `epoch_millis` bounds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_epoch_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_epoch_ms: Option<i64>,
    /// Numeric `[min_lat, max_lat, min_lon, max_lon]` bounding box when every
    /// term in a string column parses as a `GeoPoint` (#944). Enables segment
    /// pruning for `geo_bounding_box`, `geo_polygon`, and `geo_distance`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub geo_bounds: Option<[f64; 4]>,
    /// `true` when the writer checked that no term of a string column is a
    /// list value (#206: starts with `[`). Recorded only where `min`/`max`
    /// cannot already show it ([`string_list_free`]), e.g. UUID or hex keys
    /// whose values start with a digit or capital and end in lowercase, so
    /// it costs bytes only on those columns. `false` = unknown. Read only by
    /// manifest-level `term` pruning on clustering keys (G3).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub no_lists: bool,
}

/// Longest string min/max kept in [`FilterColumnStats`].
pub const FILTER_STAT_MAX_STRING_BYTES: usize = 64;

/// One entry of the columnar filter directory (#244, #704). See
/// `Footer::filter_columns`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FilterColumnMeta {
    pub name: String,
    pub kind: FilterColumnKind,
    /// Column id: in v2 the data lives in `filters-{id:03}.col`; in v3
    /// (`pack_offset.is_some()`) it lives inside `filters.pack` at
    /// `[pack_offset .. pack_offset + bytes]`.
    pub id: u32,
    /// Size of the encoded column payload in bytes.
    #[serde(default)]
    pub bytes: u64,
    /// Byte offset inside [`FILTERS_PACK_FILE`] (`KOSHA_FILTERS_WRITE_VERSION=3`,
    /// #704). `None` means the column lives in its own `filters-{id:03}.col`
    /// file (`KOSHA_FILTERS_WRITE_VERSION=2`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pack_offset: Option<u64>,
    #[serde(default)]
    pub stats: FilterColumnStats,
}

impl FilterColumnMeta {
    /// Basename of this column's file inside the segment directory.
    pub fn file_name(&self) -> String {
        if self.pack_offset.is_some() {
            FILTERS_PACK_FILE.to_string()
        } else {
            filter_column_file_name(self.id)
        }
    }
}

/// Name of the columnar filter directory file (#244).
pub const FILTERS_TOC_FILE: &str = "filters.toc";
/// Name of the packed columnar filter file (`KOSHA_FILTERS_WRITE_VERSION=3`, #704).
pub const FILTERS_PACK_FILE: &str = "filters.pack";
/// Name of the legacy row-oriented filter file.
pub const FILTERS_BIN_FILE: &str = "filters.bin";

/// Basename of filter column file `id` (#244): `filters-007.col`.
pub fn filter_column_file_name(id: u32) -> String {
    format!("filters-{id:03}.col")
}

/// Whether `name` is a columnar filter file (`filters.toc`, `filters.pack`,
/// or a `filters-NNN.col`).
pub fn is_filter_column_file(name: &str) -> bool {
    name == FILTERS_TOC_FILE
        || name == FILTERS_PACK_FILE
        || name.strip_prefix("filters-").is_some_and(|rest| {
            rest.strip_suffix(".col")
                .is_some_and(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
        })
}

impl Footer {
    /// The filter files a query touching `fields` needs locally (#244, #704):
    /// `filters.bin` for a legacy segment, otherwise `filters.toc` plus
    /// the file(s) of every `(name, kind)` whose name is in `fields`
    /// (deduplicated so packed `filters.pack` appears at most once).
    /// `fields == None` means every column (admin paths, compaction).
    pub fn filter_files_for(
        &self,
        fields: Option<&std::collections::BTreeSet<String>>,
    ) -> Vec<String> {
        match &self.filter_columns {
            None => vec![FILTERS_BIN_FILE.to_string()],
            Some(columns) => {
                let mut files = vec![FILTERS_TOC_FILE.to_string()];
                let mut seen_pack = false;
                for c in columns
                    .iter()
                    .filter(|c| fields.is_none_or(|f| f.contains(&c.name)))
                {
                    if c.pack_offset.is_some() {
                        if !seen_pack {
                            seen_pack = true;
                            files.push(FILTERS_PACK_FILE.to_string());
                        }
                    } else {
                        files.push(c.file_name());
                    }
                }
                files
            }
        }
    }
}

/// One vector column's ANN index inside a segment — an entry of
/// [`Footer::vector_fields`] (#204).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VectorFieldMeta {
    /// The document field name the vectors came from.
    pub name: String,
    /// Dimension of every vector indexed for this field in this segment.
    pub dim: u32,
    /// Number of vectors indexed.
    pub count: u32,
    /// Which pair of files holds the index: slot `0` is `vector.idx` +
    /// `vector.offsets` (the single-column layout, byte-identical to what
    /// segments have always had), slot `n` is `vector.<n>.idx` +
    /// `vector.<n>.offsets`. Field names never appear in file names.
    pub slot: u32,
    /// Whether the writer emitted the `offsets` sidecar (false only for the
    /// `KOSHA_VECTOR_WRITE_VERSION=1` flat format).
    #[serde(default)]
    pub offsets: bool,
    /// How the column's posting entries are stored (#210). Omitted from
    /// the JSON for `f32`, so a segment written without quantization has
    /// exactly the footer it always had, and every footer written before
    /// #210 reads as `f32`.
    #[serde(default, skip_serializing_if = "VectorQuantization::is_f32")]
    pub quantization: VectorQuantization,
    /// The embedding model the namespace schema declared for this field
    /// when the segment was written (#209). A kNN whose vector the server
    /// embedded with a different model skips this column (and counts it in
    /// `knn_degraded_segments`) rather than compare two vector spaces.
    /// `None` — client-supplied vectors, and every footer written before
    /// #209 — is omitted, so such footers stay byte-identical.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding_model: Option<String>,
    /// Quantized direction of this column's mean unit vector, for optional
    /// coarse kNN segment selection. Older segments omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub knn_segment_centroid: Option<Vec<i8>>,
    /// Posting radii of the from-scratch build this column's postings
    /// descend from (#464): what a LIRE compaction measures its radius
    /// inflation against. Written only by compaction; flush footers and
    /// every footer written before #464 omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub radius_reference: Option<VectorRadiusReference>,
    /// Distance metric this column was clustered and encoded under (#815).
    /// Omitted for `cosine` so existing cosine footers stay byte-identical;
    /// legacy footers without this field deserialize as `cosine`.
    #[serde(default, skip_serializing_if = "DistanceMetric::is_cosine")]
    pub distance_metric: DistanceMetric,
}

/// Median and p90 posting radius (cosine distance) of a vector index
/// build, and how many vectors it clustered (#464). Radii shrink as the
/// same space holds more vectors, so a reference taken at a smaller
/// `vectors` understates later inflation.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct VectorRadiusReference {
    pub p50: f32,
    pub p90: f32,
    pub vectors: u32,
}

// Radii are finite cosine distances, never NaN.
impl Eq for VectorRadiusReference {}

/// Storage of a vector column's ANN posting entries (#210). Centroids and
/// `doc_vectors.bin` stay `f32` either way.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VectorQuantization {
    /// Full-precision `f32` entries.
    #[default]
    F32,
    /// Scalar-quantized entries: one `f32` scale per vector and `dim`
    /// signed bytes, ~4x smaller than `f32`.
    I8,
    /// RaBitQ 1-bit codes against the posting centroid: two `f32`s and one
    /// bit per (power-of-two padded) dimension, ~30x smaller than `f32` at
    /// embedding dimensions.
    #[serde(rename = "rabitq")]
    RaBitQ,
    /// IEEE binary16 entries (the unit vector rounded to nearest even):
    /// half the bytes of `f32`, scored without rescoring. Rounding moves
    /// each component by at most 2^-11 of itself, so a cosine against a
    /// unit query moves by at most 2^-11 (~4.9e-4, Cauchy-Schwarz) and in
    /// practice by ~1e-5; `doc_vectors.bin` keeps the exact `f32` values.
    F16,
}

impl VectorQuantization {
    pub fn is_f32(&self) -> bool {
        *self == VectorQuantization::F32
    }

    /// Whether a probe's scores on this column are estimates that it
    /// rescores from `doc_vectors.bin` (i8, RaBitQ). `f32` and `f16`
    /// entries score directly.
    pub fn rescores(&self) -> bool {
        matches!(self, VectorQuantization::I8 | VectorQuantization::RaBitQ)
    }

    /// Parses `f32` / `i8` / `rabitq` / `f16` (case-insensitive); `None` for
    /// anything else.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "f32" => Some(Self::F32),
            "i8" | "int8" => Some(Self::I8),
            "rabitq" => Some(Self::RaBitQ),
            "f16" => Some(Self::F16),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::F32 => "f32",
            Self::I8 => "i8",
            Self::RaBitQ => "rabitq",
            Self::F16 => "f16",
        }
    }
}

impl VectorFieldMeta {
    /// File holding this field's vectors.
    pub fn idx_file(&self) -> String {
        vector_idx_file(self.slot)
    }
    /// File holding this field's posting centroids/ranges sidecar.
    pub fn offsets_file(&self) -> String {
        vector_offsets_file(self.slot)
    }
}

/// `vector.idx` for slot 0, `vector.<slot>.idx` otherwise (#204).
pub fn vector_idx_file(slot: u32) -> String {
    if slot == 0 {
        "vector.idx".to_string()
    } else {
        format!("vector.{slot}.idx")
    }
}

/// `vector.offsets` for slot 0, `vector.<slot>.offsets` otherwise (#204).
pub fn vector_offsets_file(slot: u32) -> String {
    if slot == 0 {
        "vector.offsets".to_string()
    } else {
        format!("vector.{slot}.offsets")
    }
}

/// Whether `name` is one of a segment's vector-index files (any slot) —
/// `vector.idx`, `vector.offsets`, `vector.<n>.idx` or `vector.<n>.offsets`.
pub fn is_vector_index_file(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("vector.") else {
        return false;
    };
    let tail = match rest.split_once('.') {
        Some((slot, tail)) => {
            if slot.is_empty() || !slot.bytes().all(|b| b.is_ascii_digit()) {
                return false;
            }
            tail
        }
        None => rest,
    };
    tail == "idx" || tail == "offsets"
}

/// The data file a segment file named `name` indexes, when `name` is such
/// an index sidecar: `doc_store.bin` for `doc_store.offsets`, and a vector
/// column's `.idx` for its `.offsets`. Both live in the same segment
/// directory. The disk cache keeps a sidecar while its data file is local
/// (see `kosha_cache::Cache`'s eviction): a reader opened with the data
/// file but not its sidecar either rebuilds the sidecar by scanning the
/// whole data file (`doc_store.bin`, often GiBs) or refetches it.
pub fn sidecar_data_file(name: &str) -> Option<std::borrow::Cow<'static, str>> {
    if name == "doc_store.offsets" {
        return Some(std::borrow::Cow::Borrowed("doc_store.bin"));
    }
    let column = name.strip_suffix(".offsets")?;
    if !is_vector_index_file(name) {
        return None;
    }
    Some(std::borrow::Cow::Owned(format!("{column}.idx")))
}

/// One late-interaction field of a segment; see [`Footer::multi_vectors`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultiVectorField {
    /// The document field name the bags were read from.
    pub name: String,
    /// Dimensionality of every token vector in the field.
    pub dim: u32,
    /// Documents with a bag in this field.
    pub docs: u32,
    /// Token vectors across all of those bags.
    pub tokens: u64,
}

/// Current segment format version written by `SegmentWriter`. See
/// `Footer::format_version`.
pub const SEGMENT_FORMAT_VERSION: u32 = 2;

/// Prefix of the transient segment ids (and directories) a strong-
/// consistency search builds from a namespace's unindexed tail (#255).
/// Never published in a manifest.
pub const TAIL_SEGMENT_PREFIX: &str = "_tail-";

/// Whether `segment_id` names a transient tail segment, including a shard's
/// tail in a sharded namespace's merged view (`_shard-0000/_tail-…`).
pub fn is_tail_segment_id(segment_id: &str) -> bool {
    segment_id
        .rsplit('/')
        .next()
        .is_some_and(|name| name.starts_with(TAIL_SEGMENT_PREFIX))
}

// ─── Bloom filter (segment pruning) ────────────────────────────────────────

/// Target false-positive rate when sizing blooms at write time.
pub const BLOOM_TARGET_FPR: f64 = 0.01;
/// Cap on bloom bitset size per field (keeps footer.json bounded).
pub const BLOOM_MAX_BYTES: usize = 64 * 1024;

/// Compact bloom filter over string filter values in one segment field.
///
/// Negatives are definitive (safe to skip the segment). Positives still require
/// opening `filters.bin` and applying the real predicate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BloomFilter {
    /// Base64-encoded bitset.
    pub bits_b64: String,
    /// Number of bits in the bitset.
    pub num_bits: u32,
    /// Number of hash functions.
    pub k: u8,
}

impl BloomFilter {
    /// Build a bloom from unique string values at ~[`BLOOM_TARGET_FPR`].
    pub fn build<'a, I>(values: I) -> Self
    where
        I: IntoIterator<Item = &'a str>,
    {
        let unique: Vec<&str> = {
            let mut seen = HashMap::new();
            for v in values {
                seen.insert(v, ());
            }
            seen.into_keys().collect()
        };
        let n = unique.len().max(1);
        let mut num_bits = bloom_num_bits(n, BLOOM_TARGET_FPR);
        let max_bits = BLOOM_MAX_BYTES * 8;
        if num_bits > max_bits {
            num_bits = max_bits;
        }
        num_bits = num_bits.max(64);
        let k = bloom_num_hashes(num_bits, n).clamp(1, 16) as u8;
        let mut bits = vec![0u8; num_bits.div_ceil(8)];
        let mut filter = Self {
            bits_b64: String::new(),
            num_bits: num_bits as u32,
            k,
        };
        for v in unique {
            filter.insert_into(&mut bits, v);
        }
        filter.bits_b64 = encode_base64(&bits);
        filter
    }

    /// Whether `value` may be in the set (`false` is definite).
    ///
    /// Reads the `k` bits it needs straight out of the base64 text, one
    /// 4-character group each. It used to decode the whole filter into a
    /// fresh buffer on every call, and a search asks this of every
    /// segment's term bloom for every query term, twice (when choosing what
    /// to fetch and again when scoring).
    ///
    /// A filter that cannot be read (empty, or a bit that falls outside the
    /// text) cannot prune: the answer is `true`.
    pub fn may_contain(&self, value: &str) -> bool {
        self.may_contain_hashed(bloom_key_hashes(value))
    }

    /// [`Self::may_contain`] for a value already hashed with
    /// [`bloom_key_hashes`]: the hashes do not depend on the filter, so a
    /// caller probing many blooms with many values hashes each value once.
    pub fn may_contain_hashed(&self, (h1, h2): (u64, u64)) -> bool {
        if self.num_bits == 0 || self.bits_b64.is_empty() {
            return true;
        }
        let text = self.bits_b64.as_bytes();
        let m = self.num_bits as u64;
        for i in 0..self.k {
            let bit = h1.wrapping_add((i as u64).wrapping_mul(h2)) % m;
            match base64_byte(text, (bit / 8) as usize) {
                Some(byte) if byte & (1u8 << (bit % 8)) == 0 => return false,
                Some(_) => {}
                None => return true,
            }
        }
        true
    }

    fn insert_into(&self, bits: &mut [u8], value: &str) {
        let m = self.num_bits as u64;
        let (h1, h2) = bloom_hashes(value);
        for i in 0..self.k {
            let bit = h1.wrapping_add((i as u64).wrapping_mul(h2)) % m;
            let idx = (bit / 8) as usize;
            let mask = 1u8 << (bit % 8);
            if idx < bits.len() {
                bits[idx] |= mask;
            }
        }
    }
}

/// The elements of a stored value that holds a list, or `None` when the
/// value is a plain scalar.
///
/// A list-valued field (tags, recipients, custodians) reaches Kosha from the
/// OpenSearch-compatible client as one field whose value is the list's JSON
/// text: `["urgent","sealed"]`. As a filter value that string equals nothing
/// a caller ever asks for, so `term: {tags: "urgent"}` never matched. Filter
/// evaluation, blooms and aggregations therefore treat such a value as its
/// elements. Strings are taken as they are; numbers and booleans by their
/// JSON text. Nested arrays and objects are not list elements and are
/// skipped.
pub fn list_elements(value: &str) -> Option<Vec<String>> {
    let trimmed = value.trim();
    if !(trimmed.starts_with('[') && trimmed.ends_with(']')) {
        return None;
    }
    let parsed: Vec<serde_json::Value> = serde_json::from_str(trimmed).ok()?;
    Some(
        parsed
            .into_iter()
            .filter_map(|element| match element {
                serde_json::Value::String(s) => Some(s),
                serde_json::Value::Number(n) => Some(n.to_string()),
                serde_json::Value::Bool(b) => Some(b.to_string()),
                _ => None,
            })
            .collect(),
    )
}

/// Build per-field blooms from columnar string filter entries.
///
/// A list value contributes its elements as well as its whole text (see
/// [`list_elements`]), so a segment is not pruned for a `term` on one
/// element. Segments written before this was the case have blooms without
/// the elements; `rebuild-filter-blooms` brings them up to date.
pub fn build_filter_blooms(
    string_fields: &HashMap<String, Vec<(u32, String)>>,
) -> HashMap<String, BloomFilter> {
    let mut out = HashMap::new();
    for (field, entries) in string_fields {
        if let Some(bloom) = build_filter_bloom(entries.iter().map(|(_, v)| v.as_str())) {
            out.insert(field.clone(), bloom);
        }
    }
    out
}

/// One field's filter bloom over its string `values` (list elements
/// included, see [`build_filter_blooms`]); `None` when there are no values,
/// as a field with no entries gets no bloom. The bloom depends only on the
/// *set* of values ([`BloomFilter::build`] dedups before sizing), so passing
/// each distinct value once — a columnar segment's dictionary — builds the
/// same bloom as passing every entry.
pub fn build_filter_bloom<'a, I>(values: I) -> Option<BloomFilter>
where
    I: IntoIterator<Item = &'a str>,
    I::IntoIter: Clone,
{
    let mut values = values.into_iter().peekable();
    values.peek()?;
    let elements: Vec<String> = values.clone().filter_map(list_elements).flatten().collect();
    // Shorten each value's lifetime to `elements`' so the two chain.
    let values = values.map(|v| {
        let v: &str = v;
        v
    });
    Some(BloomFilter::build(
        values.chain(elements.iter().map(String::as_str)),
    ))
}

/// Build a bloom over a segment's inverted-index term vocabulary.
pub fn build_term_bloom<'a, I>(terms: I) -> BloomFilter
where
    I: IntoIterator<Item = &'a str>,
{
    BloomFilter::build(terms)
}

/// How [`segment_may_contain_terms`] combines multiple query terms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TermBloomMode {
    /// All terms must possibly be present (multi-term BM25 / phrase).
    And,
    /// At least one term must possibly be present (wildcard OR expansion).
    Or,
}

/// Whether a segment with the given term bloom might contain `terms`.
///
/// Returns `true` when the segment must be opened (possible match, empty
/// term list, or legacy/`None` bloom). Returns `false` only when the bloom
/// proves the segment cannot satisfy the term constraint.
pub fn segment_may_contain_terms(
    terms: &[String],
    mode: TermBloomMode,
    bloom: Option<&BloomFilter>,
) -> bool {
    if terms.is_empty() {
        return true;
    }
    let Some(bloom) = bloom else {
        return true; // legacy footer — cannot prune
    };
    // A per-field key (#249) is checked as its plain term: the bloom
    // holds only combined-index terms, and every field term is one.
    // Per-field norms keys (`"\0field\0"`) are metadata, not terms in the bloom.
    let mut non_norms = terms.iter().filter(|t| !fields::is_norms_key(t)).peekable();
    if non_norms.peek().is_none() {
        return true;
    }
    let may_contain = |t: &String| bloom.may_contain(fields::bloom_term(t));
    match mode {
        TermBloomMode::And => non_norms.all(may_contain),
        TermBloomMode::Or => non_norms.any(may_contain),
    }
}

fn bloom_num_bits(n: usize, fpr: f64) -> usize {
    if n == 0 {
        return 64;
    }
    let n = n as f64;
    let bits = (-(n) * fpr.ln() / (2f64.ln().powi(2))).ceil() as usize;
    bits.max(64)
}

fn bloom_num_hashes(num_bits: usize, n: usize) -> usize {
    if n == 0 {
        return 1;
    }
    ((num_bits as f64 / n as f64) * 2f64.ln()).round() as usize
}

/// The two hashes a [`BloomFilter`] probes `value` with (stable FNV-1a
/// double hash; not `DefaultHasher`, which is not portable).
pub fn bloom_key_hashes(value: &str) -> (u64, u64) {
    bloom_hashes(value)
}

fn bloom_hashes(value: &str) -> (u64, u64) {
    let h1 = fnv1a64(value.as_bytes(), 0x9e3779b97f4a7c15);
    let h2 = fnv1a64(value.as_bytes(), 0xbf58476d1ce4e5b9) | 1; // odd → full period
    (h1, h2)
}

fn fnv1a64(data: &[u8], seed: u64) -> u64 {
    let mut hash = 0xcbf29ce484222325u64 ^ seed;
    for &b in data {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn encode_base64(data: &[u8]) -> String {
    const TABLE: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

/// Byte `index` of the data a base64 string encodes, decoding only the
/// 4-character group that byte sits in. `None` if the group is missing,
/// malformed, or padded at that position.
fn base64_byte(text: &[u8], index: usize) -> Option<u8> {
    fn val(c: u8) -> Option<u32> {
        match c {
            b'A'..=b'Z' => Some(u32::from(c - b'A')),
            b'a'..=b'z' => Some(u32::from(c - b'a') + 26),
            b'0'..=b'9' => Some(u32::from(c - b'0') + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            b'=' => Some(0),
            _ => None,
        }
    }
    let start = index / 3 * 4;
    let group = text.get(start..start + 4)?;
    let position = index % 3;
    // Byte 1 of a group is absent when its third character is padding, and
    // byte 2 when its fourth is.
    if position > 0 && group[position + 1] == b'=' {
        return None;
    }
    let n = group
        .iter()
        .try_fold(0u32, |n, &c| Some((n << 6) | val(c)?))?;
    Some((n >> (16 - 8 * position)) as u8)
}

/// [`KoshaError::ReindexPending`] for the first of `names` that reads a
/// field `manifest` still lists segments as pending for.
fn reindex_pending_error<'a>(
    manifest: &Manifest,
    names: impl IntoIterator<Item = &'a str>,
) -> Result<(), KoshaError> {
    for name in names {
        if name.is_empty() {
            continue;
        }
        if let Some((field, segments)) = manifest.reindex_pending_for(name) {
            return Err(KoshaError::ReindexPending {
                field: field.to_string(),
                segments,
            });
        }
    }
    Ok(())
}

/// Whether a segment with the given footer blooms might satisfy `filter`.
///
/// Returns `true` when the segment must be opened (possible match, or not
/// enough bloom metadata to decide). Returns `false` only when blooms prove
/// no document in the segment can match.
fn unindexed_field_error(field: &str) -> KoshaError {
    KoshaError::InvalidQuery(format!(
        "field {field:?} is store-only (schema indexed: false): it can be returned \
         but not searched, filtered, sorted or aggregated on"
    ))
}

/// The stored name behind an OpenSearch sub-field reference.
///
/// OpenSearch mappings give a text field an exact-match twin, addressed as
/// `<field>.keyword` (or `.raw`). Kosha stores one filterable value per
/// field and has no sub-fields, so `tags.keyword` and `tags` are the same
/// column. Callers look a field up by its exact name first and fall back to
/// this, so a field that really is named `a.keyword` still wins.
pub fn base_field_name(field: &str) -> &str {
    field
        .strip_suffix(".keyword")
        .or_else(|| field.strip_suffix(".raw"))
        .unwrap_or(field)
}

/// `map[field]`, or `map[base_field_name(field)]` when the exact name is
/// absent. See [`base_field_name`].
pub fn lookup_field<'a, V>(map: &'a HashMap<String, V>, field: &str) -> Option<&'a V> {
    map.get(field).or_else(|| {
        let base = base_field_name(field);
        if base.len() == field.len() {
            None
        } else {
            map.get(base)
        }
    })
}

/// Whether a segment with no bloom for a field could still hold `value`.
///
/// Blooms are only built for string columns (`build_filter_blooms`), so a
/// missing bloom means one of two things: the segment has no such field, or
/// the field is numeric. A numeric column can only ever equal a value that
/// parses as a number, so only such a value keeps the segment in play;
/// anything else is safe to prune on. Pruning unconditionally here is what
/// made a term filter on an Integer or Float field match nothing.
fn unbloomed_field_may_match(value: &str) -> bool {
    value.trim().parse::<f64>().is_ok()
}

pub fn segment_may_match(
    filter: &FilterClause,
    blooms: Option<&HashMap<String, BloomFilter>>,
) -> bool {
    segment_filter_may_match(filter, blooms, None)
}

/// [`segment_may_match`] on a footer: its blooms prune `term`/`terms`, and
/// its columnar filter stats (`Footer::filter_columns`) prune `range`
/// (#702), so a time-bounded log query skips segments outside the window
/// without hydrating them.
pub fn footer_may_match(filter: &FilterClause, footer: &Footer) -> bool {
    let columns = footer.filter_columns.as_deref();
    // Hydrate a segment whose evaluation rejects the filter, so pruning
    // never turns that HTTP 400 into zero hits.
    if columns.is_some_and(|columns| has_numeric_pattern(filter, columns)) {
        return true;
    }
    if let Some(tb) = footer.time_bounds.as_ref() {
        if !manifest_entry_may_match_range(filter, &tb.field, [tb.min_ms, tb.max_ms]) {
            return false;
        }
    }
    segment_filter_may_match(filter, footer.filter_blooms.as_ref(), columns)
}

/// [`footer_may_match`] on column stats alone, for delete-by-query (#702).
/// Blooms are not consulted: a segment written before blooms held list
/// elements, or a row-format one whose `filters.bin` would reject a
/// numeric `prefix`/`glob`, must still be opened so a delete neither
/// misses documents nor commits past a 400. Row-format segments (no
/// `filter_columns`) are pruned only when `Footer::time_bounds` rules out a
/// pure time-range filter (with no pattern clauses).
pub fn footer_stats_may_match(filter: &FilterClause, footer: &Footer) -> bool {
    if let Some(tb) = footer.time_bounds.as_ref() {
        if !manifest_entry_may_match_range(filter, &tb.field, [tb.min_ms, tb.max_ms]) {
            return false;
        }
    }
    let Some(columns) = footer.filter_columns.as_deref() else {
        return true;
    };
    has_numeric_pattern(filter, columns) || segment_filter_may_match(filter, None, Some(columns))
}

/// Whether `filter` holds a `prefix`/`glob` on a field with a numeric but
/// no string column, which `kosha_segment::filter_eval::check_filter_columns`
/// rejects.
fn has_numeric_pattern(filter: &FilterClause, columns: &[FilterColumnMeta]) -> bool {
    let field = match filter {
        FilterClause::Prefix { prefix } => &prefix.field,
        FilterClause::Glob { glob }
        | FilterClause::Regex {
            regex: RegexFilter(glob),
        } => &glob.field,
        FilterClause::Bool { bool: b } => {
            return b
                .must
                .iter()
                .chain(&b.must_not)
                .chain(&b.should)
                .any(|child| has_numeric_pattern(child, columns));
        }
        _ => return false,
    };
    find_column(columns, field, FilterColumnKind::String).is_none()
        && [FilterColumnKind::Integer, FilterColumnKind::Float]
            .into_iter()
            .any(|kind| find_column(columns, field, kind).is_some())
}

/// The `kind` column of `field`, by exact name and then by
/// [`base_field_name`], as `kosha_segment::filter_eval::resolve_column`.
fn find_column<'a>(
    columns: &'a [FilterColumnMeta],
    field: &str,
    kind: FilterColumnKind,
) -> Option<&'a FilterColumnMeta> {
    let named = |name: &str| columns.iter().find(|c| c.kind == kind && c.name == name);
    named(field).or_else(|| {
        let base = base_field_name(field);
        (base.len() != field.len()).then(|| named(base)).flatten()
    })
}

fn segment_filter_may_match(
    filter: &FilterClause,
    blooms: Option<&HashMap<String, BloomFilter>>,
    columns: Option<&[FilterColumnMeta]>,
) -> bool {
    if let FilterClause::Range { range } = filter {
        // Fields are OR'd by the evaluator, like `term`'s.
        return match columns {
            Some(columns) => {
                range.is_empty()
                    || range
                        .iter()
                        .any(|(field, bound)| range_may_match(columns, field, bound))
            }
            None => true, // no column stats (filters.bin segment) — cannot prune
        };
    }
    if let FilterClause::GeoBoundingBox { geo_bounding_box } = filter {
        return match columns {
            Some(columns) => geo_box_may_match(columns, geo_bounding_box),
            None => true,
        };
    }
    if let FilterClause::GeoPolygon { geo_polygon } = filter {
        return match columns {
            Some(columns) => geo_polygon_may_match(columns, geo_polygon),
            None => true,
        };
    }
    if let FilterClause::GeoDistance { geo_distance } = filter {
        return match columns {
            Some(columns) => geo_distance_may_match(columns, geo_distance),
            None => true,
        };
    }
    if let FilterClause::Bool { bool: b } = filter {
        for child in &b.must {
            if !segment_filter_may_match(child, blooms, columns) {
                return false;
            }
        }
        // FilterApplier always intersects should when non-empty.
        if !b.should.is_empty() && b.minimum_should_match > 0 {
            let matching = b
                .should
                .iter()
                .filter(|c| segment_filter_may_match(c, blooms, columns))
                .count();
            if matching < b.minimum_should_match {
                return false;
            }
        }
        // must_not cannot prove a segment has no matches.
        return true;
    }
    let Some(blooms) = blooms else {
        return true; // legacy footer — cannot prune
    };
    match filter {
        // Term/Terms field maps are OR'd by the filter evaluator — skip only
        // if every alternative is impossible.
        FilterClause::Term { term } => {
            term.is_empty()
                || term
                    .iter()
                    .any(|(field, value)| match lookup_field(blooms, field) {
                        Some(bloom) => bloom.may_contain(value),
                        None => unbloomed_field_may_match(value),
                    })
        }
        FilterClause::Terms { terms } => {
            terms.is_empty()
                || terms
                    .iter()
                    .any(|(field, values)| match lookup_field(blooms, field) {
                        Some(bloom) => values.iter().any(|v| bloom.may_contain(v)),
                        None => values.iter().any(|v| unbloomed_field_may_match(v)),
                    })
        }
        // Handled above.
        FilterClause::Range { .. }
        | FilterClause::Bool { .. }
        | FilterClause::GeoBoundingBox { .. }
        | FilterClause::GeoPolygon { .. }
        | FilterClause::GeoDistance { .. } => true,
        // A bloom answers "is this exact value present?", which says
        // nothing about values that merely start with a prefix, so `prefix`
        // and `glob` never prune.
        FilterClause::MatchAll { .. }
        | FilterClause::Ids { .. }
        | FilterClause::Exists { .. }
        | FilterClause::Prefix { .. }
        | FilterClause::Glob { .. }
        | FilterClause::Regex { .. }
        | FilterClause::ContainsTokens { .. }
        | FilterClause::ContainsTokenSequence { .. }
        | FilterClause::Spans { .. }
        | FilterClause::Nested { .. } => true,
    }
}

/// Whether a segment with columnar filter `columns` could hold a value of
/// `field` inside `bound`, judged from the per-segment column stats the way
/// `kosha_segment::filter_eval` evaluates a range: the field's integer
/// column if it has one, else its float column, else its string column,
/// each looked up by exact name and then by [`base_field_name`]. A bound
/// that does not parse as the column's type is ignored, as there. Unknown
/// stats, or a field with no column, never prune.
/// Widen segment geo bounds by two ULPs so JSON float round-tripping in a
/// reloaded footer never prunes a segment holding its own boundary point.
fn widened_geo_bounds(columns: &[FilterColumnMeta], field: &str) -> Option<(f64, f64, f64, f64)> {
    let column = find_column(columns, field, FilterColumnKind::String)?;
    let [min_lat, max_lat, min_lon, max_lon] = column.stats.geo_bounds?;
    if !(min_lat.is_finite() && max_lat.is_finite() && min_lon.is_finite() && max_lon.is_finite()) {
        return None;
    }
    Some((
        min_lat.next_down().next_down().max(-90.0),
        max_lat.next_up().next_up().min(90.0),
        min_lon.next_down().next_down().max(-180.0),
        max_lon.next_up().next_up().min(180.0),
    ))
}

fn geo_box_may_match(columns: &[FilterColumnMeta], bbox: &GeoBoundingBoxFilter) -> bool {
    let Some((min_lat, max_lat, min_lon, max_lon)) = widened_geo_bounds(columns, &bbox.field)
    else {
        return true;
    };
    bbox.overlaps_bounds(min_lat, max_lat, min_lon, max_lon)
}

fn geo_polygon_may_match(columns: &[FilterColumnMeta], poly: &GeoPolygonFilter) -> bool {
    let Some((min_lat, max_lat, min_lon, max_lon)) = widened_geo_bounds(columns, &poly.field)
    else {
        return true;
    };
    poly.overlaps_bounds(min_lat, max_lat, min_lon, max_lon)
}

fn geo_distance_may_match(columns: &[FilterColumnMeta], geo: &GeoDistanceFilter) -> bool {
    let Some((min_lat, max_lat, min_lon, max_lon)) = widened_geo_bounds(columns, &geo.field) else {
        return true;
    };
    geo::geo_distance_overlaps_bounds(
        geo.lat,
        geo.lon,
        geo.distance,
        min_lat,
        max_lat,
        min_lon,
        max_lon,
    )
}

fn range_may_match(columns: &[FilterColumnMeta], field: &str, bound: &RangeBound) -> bool {
    range_stats_may_match(
        |kind| find_column(columns, field, kind).map(|c| &c.stats),
        bound,
    )
}

/// [`range_may_match`] over a stats lookup, shared with the manifest-level
/// clustering-key bounds ([`key_bounds_may_match`]).
fn range_stats_may_match<'a>(
    find: impl Fn(FilterColumnKind) -> Option<&'a FilterColumnStats>,
    bound: &RangeBound,
) -> bool {
    if let Some(stats) = find(FilterColumnKind::Integer) {
        integer_range_may_match(stats, bound)
    } else if let Some(stats) = find(FilterColumnKind::Float) {
        float_range_may_match(stats, bound)
    } else if let Some(stats) = find(FilterColumnKind::String) {
        string_range_may_match(stats, bound)
    } else {
        true
    }
}

fn integer_range_may_match(stats: &FilterColumnStats, bound: &RangeBound) -> bool {
    let (Some(FilterStatValue::Integer(min)), Some(FilterStatValue::Integer(max))) =
        (&stats.min, &stats.max)
    else {
        return true;
    };
    let parse = |s: &Option<String>| s.as_ref().and_then(|s| s.trim().parse::<i64>().ok());
    let mut lo = i64::MIN;
    let mut hi = i64::MAX;
    if let Some(b) = parse(&bound.gte) {
        lo = lo.max(b);
    }
    if let Some(b) = parse(&bound.gt) {
        match b.checked_add(1) {
            Some(b) => lo = lo.max(b),
            None => return false,
        }
    }
    if let Some(b) = parse(&bound.lte) {
        hi = hi.min(b);
    }
    if let Some(b) = parse(&bound.lt) {
        match b.checked_sub(1) {
            Some(b) => hi = hi.min(b),
            None => return false,
        }
    }
    lo <= hi && *max >= lo && *min <= hi
}

fn float_range_may_match(stats: &FilterColumnStats, bound: &RangeBound) -> bool {
    // `min`/`max` ignore NaN and infinities, and an infinity can pass a
    // bound.
    if stats.non_finite {
        return true;
    }
    let as_f64 = |v: &Option<FilterStatValue>| match v {
        Some(FilterStatValue::Float(f)) => Some(*f),
        Some(FilterStatValue::Integer(i)) => Some(*i as f64),
        _ => None,
    };
    let (Some(min), Some(max)) = (as_f64(&stats.min), as_f64(&stats.max)) else {
        return true;
    };
    // The footer is JSON, and serde_json's default float parsing can land
    // an ULP off the written value; widen the bounds so a reloaded footer
    // never prunes a segment holding its own min or max.
    let (min, max) = (min.next_down().next_down(), max.next_up().next_up());
    let parse = |s: &Option<String>| s.as_ref().and_then(|s| s.trim().parse::<f64>().ok());
    !(parse(&bound.gte).is_some_and(|b| max < b)
        || parse(&bound.gt).is_some_and(|b| max <= b)
        || parse(&bound.lte).is_some_and(|b| min > b)
        || parse(&bound.lt).is_some_and(|b| min >= b))
}

/// Apply a namespace's [`RetentionPolicy`] cutoff to `query` at search time
/// (#708) so documents inside segments straddling `now_ms - max_age` are
/// immediately filtered out even before the whole segment expires and is
/// dropped from the manifest.
///
/// Returns `true` when a retention filter was injected (meaning any straddling
/// or untimed segment exists that could contain expired documents).
pub fn apply_retention_cutoff(query: &mut SearchQuery, manifest: &Manifest, now_ms: i64) -> bool {
    let Some(policy) = manifest.schema.as_ref().and_then(|s| s.retention.as_ref()) else {
        return false;
    };
    let cutoff_ms = policy.cutoff_epoch_ms(now_ms);
    let field = policy
        .effective_field(manifest.effective_time_field())
        .to_string();
    // Skip injecting a cutoff filter if every segment is provably newer than cutoff.
    let needs_cutoff = manifest
        .segments
        .iter()
        .any(|entry| match entry.time_bounds {
            Some([min_ms, _]) if field == manifest.effective_time_field() => min_ms < cutoff_ms,
            _ => true,
        });
    if !needs_cutoff {
        return false;
    }
    let cutoff_iso = datetime::format_epoch_millis(cutoff_ms);
    let cutoff_clause = FilterClause::Range {
        range: HashMap::from([(
            field,
            RangeBound {
                gte: Some(cutoff_iso),
                gt: None,
                lte: None,
                lt: None,
            },
        )]),
    };
    query.filter = Some(match query.filter.take() {
        None => cutoff_clause.clone(),
        Some(existing) => FilterClause::Bool {
            bool: BoolFilter {
                must: vec![existing, cutoff_clause.clone()],
                must_not: Vec::new(),
                should: Vec::new(),
                minimum_should_match: 0,
            },
        },
    });
    if query.is_pure_knn() {
        if let Some(knn) = query.knn.as_mut() {
            knn.filter = Some(match knn.filter.take() {
                None => cutoff_clause,
                Some(existing) => FilterClause::Bool {
                    bool: BoolFilter {
                        must: vec![existing, cutoff_clause],
                        must_not: Vec::new(),
                        should: Vec::new(),
                        minimum_should_match: 0,
                    },
                },
            });
        }
    }
    true
}

/// Extract the chronological epoch-millisecond timestamp for `time_field` from
/// a document's fields (used by time-window flush splitting, intra-segment
/// timestamp sorting, and streaming k-way compaction merge, #709).
pub fn extract_doc_epoch_ms(fields: &[Field], time_field: &str) -> Option<i64> {
    fields.iter().find_map(|field| {
        if field.name != time_field {
            return None;
        }
        match field.field_type {
            FieldType::Integer => field.value.trim().parse::<i64>().ok(),
            FieldType::Date | FieldType::Keyword | FieldType::Text => {
                datetime::parse_epoch_millis(&field.value)
                    .or_else(|| field.value.trim().parse::<i64>().ok())
            }
            _ => None,
        }
    })
}

/// Parse a range bound string as epoch milliseconds: accepts ISO-8601 / RFC
/// 3339 timestamps (via [`datetime::parse_epoch_millis`]) or a signed integer
/// epoch-ms literal (as Grafana sends with `format: "epoch_millis"`).
fn parse_bound_epoch_ms(raw: &str) -> Option<i64> {
    datetime::parse_epoch_millis(raw).or_else(|| raw.trim().parse::<i64>().ok())
}

/// Chronological range overlap check against `[min_ms, max_ms]`.
/// Bounds that do not parse as ISO-8601 or epoch-ms are ignored (never
/// false-pruning).
pub fn epoch_ms_range_may_match(min_ms: i64, max_ms: i64, bound: &RangeBound) -> bool {
    let mut lo = i64::MIN;
    let mut hi = i64::MAX;
    if let Some(b) = bound.gte.as_deref().and_then(parse_bound_epoch_ms) {
        lo = lo.max(b);
    }
    if let Some(b) = bound.gt.as_deref().and_then(parse_bound_epoch_ms) {
        match b.checked_add(1) {
            Some(b) => lo = lo.max(b),
            None => return false,
        }
    }
    if let Some(b) = bound.lte.as_deref().and_then(parse_bound_epoch_ms) {
        hi = hi.min(b);
    }
    if let Some(b) = bound.lt.as_deref().and_then(parse_bound_epoch_ms) {
        match b.checked_sub(1) {
            Some(b) => hi = hi.min(b),
            None => return false,
        }
    }
    lo <= hi && max_ms >= lo && min_ms <= hi
}

fn contains_pattern_clause(filter: &FilterClause) -> bool {
    match filter {
        FilterClause::Prefix { .. } | FilterClause::Glob { .. } | FilterClause::Regex { .. } => {
            true
        }
        FilterClause::Bool { bool: b } => b
            .must
            .iter()
            .chain(&b.must_not)
            .chain(&b.should)
            .any(contains_pattern_clause),
        _ => false,
    }
}

/// Pre-footer range pruning against a segment's manifest-level `[min_ms, max_ms]`
/// bounds on `time_field` (#702). Returns `false` only when `filter` proves
/// that no document inside `[min_ms, max_ms]` can match. Conservative when
/// `filter` contains a pattern clause (`prefix`/`glob`/`regex`) so numeric
/// pattern HTTP 400 validation is never masked.
pub fn manifest_entry_may_match_range(
    filter: &FilterClause,
    time_field: &str,
    bounds: [i64; 2],
) -> bool {
    if contains_pattern_clause(filter) {
        return true;
    }
    manifest_range_may_match_inner(filter, time_field, bounds)
}

/// Every pre-footer prune of one manifest entry (#702, G3 phase A): its
/// `time_bounds` on `time_field` ([`manifest_entry_may_match_range`]) and
/// its declared clustering-key bounds ([`key_bounds_may_match`]). Returns
/// `false` only when one of them proves no document of the segment can
/// match `filter`. Shared by search planning, scoring and delete-by-query.
pub fn manifest_entry_may_match(
    filter: &FilterClause,
    time_field: &str,
    entry: &ManifestEntry,
) -> bool {
    if let Some(bounds) = entry.time_bounds {
        if !manifest_entry_may_match_range(filter, time_field, bounds) {
            return false;
        }
    }
    match entry.key_bounds.as_deref() {
        Some(bounds) => key_bounds_may_match(filter, bounds),
        None => true,
    }
}

/// Whether a segment whose declared clustering-key columns have `bounds`
/// ([`ManifestEntry::key_bounds`]) could hold a document matching
/// `filter`. Judges `range`, `term` and `terms` on key fields with the
/// footer's own leaf predicates ([`range_stats_may_match`],
/// [`term_stats_may_match`]), combines `bool` like
/// [`segment_filter_may_match`], and keeps the segment for everything else,
/// for any field that is not a key, and (as
/// [`manifest_entry_may_match_range`]) for any filter holding a pattern
/// clause, so a numeric-pattern HTTP 400 is never masked.
pub fn key_bounds_may_match(filter: &FilterClause, bounds: &[KeyColumnBounds]) -> bool {
    if bounds.is_empty() || contains_pattern_clause(filter) {
        return true;
    }
    key_bounds_may_match_inner(filter, bounds)
}

/// `field`'s `kind` bounds when `field` is covered by `bounds`: its base
/// name is a recorded key, so every column the footer could resolve it to
/// (`field` itself, then its base name) was recorded and [`find_column`]'s
/// exact-then-base lookup picks the same column here as in the footer.
/// `None` for an uncovered field, which therefore never prunes.
fn key_bounds_stats<'a>(
    bounds: &'a [KeyColumnBounds],
    field: &str,
    kind: FilterColumnKind,
) -> Option<&'a FilterColumnStats> {
    let base = base_field_name(field);
    if !bounds.iter().any(|b| base_field_name(&b.name) == base) {
        return None;
    }
    let named = |name: &str| {
        bounds
            .iter()
            .find(|b| b.kind == kind && b.name == name)
            .map(|b| &b.stats)
    };
    named(field).or_else(|| (base.len() != field.len()).then(|| named(base)).flatten())
}

fn key_bounds_may_match_inner(filter: &FilterClause, bounds: &[KeyColumnBounds]) -> bool {
    match filter {
        FilterClause::Range { range } => {
            range.is_empty()
                || range.iter().any(|(field, bound)| {
                    range_stats_may_match(|kind| key_bounds_stats(bounds, field, kind), bound)
                })
        }
        FilterClause::Term { term } => {
            term.is_empty()
                || term.iter().any(|(field, value)| {
                    term_stats_may_match(
                        |kind| key_bounds_stats(bounds, field, kind),
                        std::slice::from_ref(value),
                    )
                })
        }
        FilterClause::Terms { terms } => {
            terms.is_empty()
                || terms.iter().any(|(field, values)| {
                    term_stats_may_match(|kind| key_bounds_stats(bounds, field, kind), values)
                })
        }
        FilterClause::Bool { bool: b } => {
            for child in &b.must {
                if !key_bounds_may_match_inner(child, bounds) {
                    return false;
                }
            }
            if !b.should.is_empty() && b.minimum_should_match > 0 {
                let matching = b
                    .should
                    .iter()
                    .filter(|c| key_bounds_may_match_inner(c, bounds))
                    .count();
                if matching < b.minimum_should_match {
                    return false;
                }
            }
            // must_not cannot prove a segment has no matches.
            true
        }
        _ => true,
    }
}

/// Whether a column whose stats `find(kind)` returns could hold one of
/// `values` under `term`/`terms`, resolving the field as
/// `kosha_segment::filter_eval::mark_equal` does: the string column if
/// there is one, else the integer column, else the float column. Exact:
/// a value outside a column's `[min, max]` is not in it. A value that does
/// not parse as the column's type, unknown bounds, a column that may hold
/// list values (#206, see [`string_list_free`]) or non-finite floats keep
/// the segment.
fn term_stats_may_match<'a>(
    find: impl Fn(FilterColumnKind) -> Option<&'a FilterColumnStats>,
    values: &[String],
) -> bool {
    if let Some(stats) = find(FilterColumnKind::String) {
        let (Some(FilterStatValue::String(min)), Some(FilterStatValue::String(max))) =
            (&stats.min, &stats.max)
        else {
            return true;
        };
        if !(stats.no_lists || string_list_free(min, max)) {
            return true;
        }
        values
            .iter()
            .any(|v| min.as_str() <= v.as_str() && v.as_str() <= max.as_str())
    } else if let Some(stats) = find(FilterColumnKind::Integer) {
        let (Some(FilterStatValue::Integer(min)), Some(FilterStatValue::Integer(max))) =
            (&stats.min, &stats.max)
        else {
            return true;
        };
        values.iter().any(|v| match v.trim().parse::<i64>() {
            Ok(x) => *min <= x && x <= *max,
            Err(_) => true,
        })
    } else if let Some(stats) = find(FilterColumnKind::Float) {
        if stats.non_finite {
            return true;
        }
        let as_f64 = |v: &Option<FilterStatValue>| match v {
            Some(FilterStatValue::Float(f)) => Some(*f),
            Some(FilterStatValue::Integer(i)) => Some(*i as f64),
            _ => None,
        };
        let (Some(min), Some(max)) = (as_f64(&stats.min), as_f64(&stats.max)) else {
            return true;
        };
        // Same JSON round-trip widening as `float_range_may_match`.
        let (min, max) = (min.next_down().next_down(), max.next_up().next_up());
        values.iter().any(|v| match v.trim().parse::<f64>() {
            Ok(x) if x.is_nan() => false,
            Ok(x) => min <= x && x <= max,
            Err(_) => true,
        })
    } else {
        true
    }
}

fn manifest_range_may_match_inner(
    filter: &FilterClause,
    time_field: &str,
    bounds: [i64; 2],
) -> bool {
    match filter {
        FilterClause::Range { range } => {
            if range.is_empty() {
                return true;
            }
            // Fields inside a single Range map are OR'd by the evaluator.
            range.iter().any(|(field, bound)| {
                if field == time_field || base_field_name(field) == time_field {
                    epoch_ms_range_may_match(bounds[0], bounds[1], bound)
                } else {
                    true
                }
            })
        }
        FilterClause::Bool { bool: b } => {
            for child in &b.must {
                if !manifest_range_may_match_inner(child, time_field, bounds) {
                    return false;
                }
            }
            if !b.should.is_empty() && b.minimum_should_match > 0 {
                let matching = b
                    .should
                    .iter()
                    .filter(|c| manifest_range_may_match_inner(c, time_field, bounds))
                    .count();
                if matching < b.minimum_should_match {
                    return false;
                }
            }
            true
        }
        _ => true,
    }
}

/// Whether a string column whose dictionary spans `[min, max]` provably
/// holds no list value (#206): every term's first byte lies between those
/// of `min` and `max`, so when both fall on the same side of `[` and above
/// ASCII whitespace (and below the lead bytes of Unicode whitespace) no
/// term can start, even after trimming, with `[`.
pub fn string_list_free(min: &str, max: &str) -> bool {
    let first = |s: &str| s.as_bytes().first().copied();
    match (first(min), first(max)) {
        (Some(lo), Some(hi)) => {
            ((b'!'..b'[').contains(&lo) && (b'!'..b'[').contains(&hi))
                || ((b'\\'..0x80).contains(&lo) && (b'\\'..0x80).contains(&hi))
        }
        _ => false,
    }
}

fn string_range_may_match(stats: &FilterColumnStats, bound: &RangeBound) -> bool {
    // Chronological date pruning when every value in the column parsed as a
    // date and every supplied range bound parses as a date or epoch-ms (#702).
    if let (Some(min_ms), Some(max_ms)) = (stats.min_epoch_ms, stats.max_epoch_ms) {
        let all_bounds_chrono = [&bound.gte, &bound.gt, &bound.lte, &bound.lt]
            .into_iter()
            .flatten()
            .all(|s| parse_bound_epoch_ms(s).is_some());
        if all_bounds_chrono {
            return epoch_ms_range_may_match(min_ms, max_ms, bound);
        }
    }
    let (Some(FilterStatValue::String(min)), Some(FilterStatValue::String(max))) =
        (&stats.min, &stats.max)
    else {
        return true;
    };
    // A list value is in range when one of its elements is (#206), and
    // those elements are not bounded by the column's min/max. Only skip
    // when the bounds prove no value is a list: every value's first byte
    // lies between those of min and max, so when both fall on the same
    // side of `[` and above ASCII whitespace (and below the lead bytes of
    // Unicode whitespace) no value can start, even after trimming, with `[`.
    if !string_list_free(min, max) {
        return true;
    }
    let (min, max) = (min.as_str(), max.as_str());
    !(bound.gte.as_deref().is_some_and(|b| max < b)
        || bound.gt.as_deref().is_some_and(|b| max <= b)
        || bound.lte.as_deref().is_some_and(|b| min > b)
        || bound.lt.as_deref().is_some_and(|b| min >= b))
}

// ─── Manifest ──────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub segment_id: SegmentId,
    pub doc_count: u32,
    /// Total serialized byte size of the files in this segment directory at
    /// flush, compaction, or import time. Omitted when `None` (0 B overhead on
    /// legacy manifests). Serialized as `"size_bytes"` so control-plane queries
    /// (dashboard, `owned_segment_bytes`, compaction planning) can sum live
    /// storage directly from manifests without listing object storage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    /// Compact persisted `[min_epoch_ms, max_epoch_ms]` for the namespace's
    /// designated time field (`Manifest::effective_time_field`, #702).
    /// Omitted on non-time-series segments (0 B); ~34 B/seg when populated.
    #[serde(default, rename = "tb", skip_serializing_if = "Option::is_none")]
    pub time_bounds: Option<[i64; 2]>,
    /// `true` when the segment was written with the v9 blocked dictionary +
    /// `inverted.prefix` sidecar (`Footer::inverted_prefix_index`). Omitted
    /// when `false` (0 B on legacy manifests). Lets cold query hydration fetch
    /// `inverted.prefix` (~12 KiB) instead of whole `inverted.idx` (~30 MiB)
    /// in Round 1 without an extra footer round trip.
    #[serde(default, rename = "ipx", skip_serializing_if = "std::ops::Not::not")]
    pub inverted_prefix_index: bool,
    /// Value bounds of the namespace's declared clustering-key columns
    /// (`NamespaceSchema::layout`, G3 phase A), copied from the footer's
    /// column stats when the segment was written. Omitted (0 B) when the
    /// namespace declares no layout and on every older segment; a missing
    /// entry means "unknown" and never prunes. See [`KeyColumnBounds`].
    #[serde(default, rename = "ck", skip_serializing_if = "Option::is_none")]
    pub key_bounds: Option<Vec<KeyColumnBounds>>,
    /// G2 phase B, arrival interval: the manifest versions `[first, last]`
    /// whose flushes this segment's rows came from (a merge spans its
    /// inputs). Written only while layout compaction is on; the arrival
    /// selector merges only neighbours in this order. Omitted (0 B) on
    /// every segment written with it off.
    #[serde(default, rename = "av", skip_serializing_if = "Option::is_none")]
    pub arrival: Option<[u64; 2]>,
    /// G2 phase B: clustered-layout placement (epoch, level, sort-key
    /// range). `None` = legacy / unclustered.
    #[serde(default, rename = "lv", skip_serializing_if = "Option::is_none")]
    pub level: Option<layout::LevelTag>,
    /// Stable row ids of this segment's documents (G4 step 1, see
    /// [`row_ids`]). Assigned at first publish when the namespace opts in;
    /// omitted otherwise (0 B on every other manifest).
    #[serde(default, rename = "rid", skip_serializing_if = "Option::is_none")]
    pub row_ids: Option<row_ids::RowIdSpan>,
}

/// One filter column's bounds in [`ManifestEntry::key_bounds`]: the subset
/// of its footer [`FilterColumnStats`] that segment pruning reads (min,
/// max, non-finite flag, chronological epoch bounds). Self-describing by
/// name and kind, so the bounds stay true for their segment whatever later
/// happens to the namespace's layout or field types.
///
/// For a declared key `k`, every footer column named `k`, `k.keyword` or
/// `k.raw` is recorded (all kinds, with or without known bounds), so a
/// filter on any of those names resolves to the same column here as in the
/// footer ([`find_column`]).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(from = "RawKeyColumnBounds", into = "RawKeyColumnBounds")]
pub struct KeyColumnBounds {
    pub name: String,
    pub kind: FilterColumnKind,
    /// Only `min`, `max`, `non_finite`, `min_epoch_ms` and `max_epoch_ms`
    /// are kept; the counters are zero.
    pub stats: FilterColumnStats,
}

/// Compact wire form of [`KeyColumnBounds`] (short keys, empty bounds
/// omitted) so a manifest entry grows by tens of bytes per column.
#[derive(Serialize, Deserialize)]
struct RawKeyColumnBounds {
    #[serde(rename = "n")]
    name: String,
    #[serde(rename = "k")]
    kind: FilterColumnKind,
    #[serde(default, rename = "lo", skip_serializing_if = "Option::is_none")]
    min: Option<FilterStatValue>,
    #[serde(default, rename = "hi", skip_serializing_if = "Option::is_none")]
    max: Option<FilterStatValue>,
    #[serde(default, rename = "nf", skip_serializing_if = "std::ops::Not::not")]
    non_finite: bool,
    #[serde(default, rename = "ms", skip_serializing_if = "Option::is_none")]
    epoch_ms: Option<[i64; 2]>,
    #[serde(default, rename = "nl", skip_serializing_if = "std::ops::Not::not")]
    no_lists: bool,
}

impl From<RawKeyColumnBounds> for KeyColumnBounds {
    fn from(raw: RawKeyColumnBounds) -> Self {
        Self {
            name: raw.name,
            kind: raw.kind,
            stats: FilterColumnStats {
                min: raw.min,
                max: raw.max,
                non_finite: raw.non_finite,
                min_epoch_ms: raw.epoch_ms.map(|[lo, _]| lo),
                max_epoch_ms: raw.epoch_ms.map(|[_, hi]| hi),
                no_lists: raw.no_lists,
                ..FilterColumnStats::default()
            },
        }
    }
}

impl From<KeyColumnBounds> for RawKeyColumnBounds {
    fn from(b: KeyColumnBounds) -> Self {
        Self {
            name: b.name,
            kind: b.kind,
            min: b.stats.min,
            max: b.stats.max,
            non_finite: b.stats.non_finite,
            epoch_ms: b
                .stats
                .min_epoch_ms
                .zip(b.stats.max_epoch_ms)
                .map(|(lo, hi)| [lo, hi]),
            no_lists: b.stats.no_lists,
        }
    }
}

/// The [`KeyColumnBounds`] of every `footer` filter column whose
/// [`base_field_name`] is one of `key_columns` (already base names, see
/// `LayoutConfig::key_columns`). `None` when no key is declared, the
/// segment is row-format (`filters.bin`), or it holds no key column.
pub fn footer_key_bounds(footer: &Footer, key_columns: &[String]) -> Option<Vec<KeyColumnBounds>> {
    if key_columns.is_empty() {
        return None;
    }
    let columns = footer.filter_columns.as_deref()?;
    let bounds: Vec<KeyColumnBounds> = columns
        .iter()
        .filter(|c| {
            let base = base_field_name(&c.name);
            key_columns.iter().any(|k| k == base)
        })
        .map(|c| KeyColumnBounds {
            name: c.name.clone(),
            kind: c.kind,
            stats: FilterColumnStats {
                min: c.stats.min.clone(),
                max: c.stats.max.clone(),
                non_finite: c.stats.non_finite,
                min_epoch_ms: c.stats.min_epoch_ms,
                max_epoch_ms: c.stats.max_epoch_ms,
                no_lists: c.stats.no_lists,
                ..FilterColumnStats::default()
            },
        })
        .collect();
    (!bounds.is_empty()).then_some(bounds)
}

impl ManifestEntry {
    pub fn new(segment_id: SegmentId, doc_count: u32) -> Self {
        Self {
            segment_id,
            doc_count,
            size_bytes: None,
            time_bounds: None,
            inverted_prefix_index: false,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        }
    }

    /// Record the declared clustering-key bounds of `footer`'s segment
    /// ([`footer_key_bounds`]). A no-op when `key_columns` is empty, so a
    /// namespace without a layout writes exactly the entry it wrote before.
    pub fn with_key_bounds(mut self, footer: &Footer, key_columns: &[String]) -> Self {
        self.key_bounds = footer_key_bounds(footer, key_columns);
        self
    }

    /// Build a manifest entry from a freshly finalized segment footer,
    /// carrying `[min_ms, max_ms]` when the footer recorded bounds for
    /// `time_field`.
    pub fn from_footer(footer: &Footer, time_field: &str) -> Self {
        let time_bounds = footer
            .time_bounds
            .as_ref()
            .filter(|tb| tb.field == time_field)
            .map(|tb| [tb.min_ms, tb.max_ms]);
        Self {
            segment_id: footer.segment_id.clone(),
            doc_count: footer.doc_count,
            size_bytes: None,
            time_bounds,
            inverted_prefix_index: footer.inverted_prefix_index,
            key_bounds: None,
            arrival: None,
            level: None,
            row_ids: None,
        }
    }

    /// Attach a measured on-disk or object-store byte size, treating `0` as
    /// unknown (`None`) so an empty or unreadable directory never masks a real
    /// segment size.
    pub fn with_size_bytes(mut self, size_bytes: Option<u64>) -> Self {
        self.size_bytes = size_bytes.filter(|&b| b > 0);
        self
    }
}
/// Highest `Manifest::min_reader_version` this binary understands (sharding v2
/// P1-6). Any manifest whose `min_reader_version` exceeds this constant is
/// refused on deserialization so an older binary never silently ignores new
/// persisted manifest fields.
pub const MANIFEST_READER_VERSION: u32 = 2;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "RawManifest")]
pub struct Manifest {
    pub version: u64,
    pub segments: Vec<ManifestEntry>,
    /// In-memory cache of parsed per-segment footers for search-time
    /// pruning/open. Readers fall back to `footer.json` when an entry is
    /// missing.
    ///
    /// **Never persisted** (issue #241). Footers carry the filter and term
    /// blooms (up to [`BLOOM_MAX_BYTES`] per field), so inlining them made
    /// every publish rewrite O(segments × footer size) bytes into the
    /// control store — a 12 MB row at 1,529 segments. `footer.json` in the
    /// segment prefix is the source of truth; segments are immutable, so a
    /// parsed footer stays valid for the life of its segment id and is
    /// carried across manifest versions by
    /// [`Manifest::carry_segment_footers_from`].
    ///
    /// Still *deserialized* so manifests written before #241 (which inline
    /// footers) keep their warm-start benefit until the next publish.
    /// Stored as `Arc` so cloning a manifest per request stays cheap.
    #[serde(default, skip_serializing)]
    pub segment_footers: HashMap<SegmentId, Arc<Footer>>,
    /// CRC32 of the current `footer.json` for each segment whose footer was
    /// **rewritten after the segment was committed** (e.g. an admin bloom
    /// rebuild). Absent for a segment means its footer is the immutable one
    /// written at flush/compaction time — the normal case, so this map is
    /// usually empty and costs nothing in the row.
    ///
    /// Persisted, because footers themselves are not (#241): it is how a
    /// reader learns that a footer it already parsed, or a `footer.json`
    /// already on its local disk, is stale. A cached footer is only carried
    /// to a new version when this value is unchanged.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub footer_crc32: HashMap<SegmentId, u32>,
    /// WAL records through this sequence are represented by this manifest.
    #[serde(default)]
    pub wal_checkpoint: u64,
    /// Identity of the WAL whose records the checkpoint covers. Independent
    /// ingest disks may have overlapping sequence numbers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wal_origin: Option<String>,
    /// Per-origin WAL checkpoints (sharding v2 P2-4): maps each WAL stream
    /// origin UUID that has ever written this namespace to the highest LSN of
    /// that stream reflected in this manifest. Prevents stale WAL replay when
    /// a shard moves `A -> B -> A` across pods.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub wal_checkpoints: std::collections::BTreeMap<String, u64>,
    /// Durable deletions, shared by ingest and query replicas.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub tombstones: HashMap<SegmentId, std::collections::HashSet<u32>>,
    /// Versioned tombstones recorded by conditional deletes (#948):
    /// `doc_id -> VersionedTombstone`. Omitted when empty so namespaces
    /// without conditional deletes keep byte-identical manifests.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub versioned_tombstones: std::collections::BTreeMap<String, VersionedTombstone>,
    /// Immutable deletion generations keyed by segment. `tombstones` remains
    /// readable for legacy manifests and is populated in memory by readers.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub deletion_vectors: HashMap<SegmentId, deletes::DeletionVector>,
    /// All of `deletion_vectors` in one object, written with the manifest
    /// so a reader loads a namespace's deletes with one read (#858).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deletion_snapshot: Option<deletes::DeletionSnapshot>,
    /// Namespace schema (`POST /v1/namespaces/{ns}/schema`). Read by the
    /// segment writers (flush and compaction) for each field's analyzer
    /// and persisted embedding model id.
    /// Segments record the chains they actually used in their own footer,
    /// so editing the schema never changes how an existing segment is
    /// searched. `None` = no schema: every field uses `standard`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<NamespaceSchema>,
    /// Segments and deletion generations earlier versions referenced and
    /// this one no longer does, with when they were dropped (#239). Segment
    /// GC deletes their objects once they have been retired longer than
    /// the grace window, then drops the record. Optional, so manifests
    /// written before it existed still parse and older binaries ignore it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retired: Vec<gc::RetiredObject>,
    /// Fields whose indexing was enabled after some of this manifest's
    /// segments were written, with the segments that still hold them
    /// store-only (see [`reindex`]). Searches and deletes naming such a
    /// field are refused until compaction rewrites those segments. Omitted
    /// when empty; a manifest that carries one requires
    /// [`reindex::REINDEX_PENDING_READER_VERSION`].
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub reindex_pending: reindex::ReindexPending,
    /// Fixed shard count (#207), set once when the namespace is created
    /// sharded. `Some(n)` with `n > 1` marks a *root* manifest: it lists no
    /// segments itself; documents live in the shard namespaces
    /// [`sharding::shard_namespace`] names. `None` (every manifest written
    /// before sharding existed) is an ordinary, unsharded namespace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shards: Option<u32>,
    /// Set on a namespace created by `POST /v1/namespaces/{ns}/branch`
    /// (#208): where it was branched from, and which of its segments live
    /// in another namespace's storage prefix. `None` for every other
    /// namespace (and every manifest written before branching existed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<branch::BranchInfo>,
    /// Minimum binary reader version required to interpret this manifest
    /// safely (sharding v2 P1-6). Omitted when `None`; any value greater than
    /// [`MANIFEST_READER_VERSION`] is refused on deserialization.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_reader_version: Option<u32>,
    /// In-memory per-shard manifest versions populated by
    /// [`sharding::merge_shard_manifests`] for sharded kNN centroid planning
    /// (sharding v2 P1-4). Never persisted.
    #[serde(default, skip_serializing)]
    pub shard_manifest_versions: HashMap<u32, u64>,
    /// In-memory shared RoaringBitmap view of `tombstones` (sharding v2 P3-1).
    /// Allows [`sharding::merge_shard_manifests_for`] to share bitmaps by `Arc`
    /// and intersect shared-segment route masks in bitmap space without
    /// cloning large `HashSet<u32>`s. Never persisted.
    #[serde(skip)]
    pub tombstone_bitmaps: HashMap<SegmentId, Arc<roaring::RoaringBitmap>>,
    /// The next row id to hand out (G4 step 1, [`row_ids`]): every
    /// [`ManifestEntry::row_ids`] span lies below it. Advanced only by
    /// [`Manifest::assign_row_ids`], inside a publish's compare-and-swap.
    /// Omitted while 0 (every namespace that never opted in).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub next_row_id: u64,
    /// Namespace-wide vector indexes built for this namespace, by vector
    /// field (G4 step 1). Written only by the index builder's
    /// compare-and-swap; every other publisher carries it unchanged.
    /// Omitted when empty.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub vector_indexes: std::collections::BTreeMap<String, row_ids::VectorIndexRef>,
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

#[derive(Deserialize)]
struct RawManifest {
    version: u64,
    segments: Vec<ManifestEntry>,
    #[serde(default)]
    segment_footers: HashMap<SegmentId, Arc<Footer>>,
    #[serde(default)]
    footer_crc32: HashMap<SegmentId, u32>,
    #[serde(default)]
    wal_checkpoint: u64,
    #[serde(default)]
    wal_origin: Option<String>,
    #[serde(default)]
    wal_checkpoints: std::collections::BTreeMap<String, u64>,
    #[serde(default)]
    tombstones: HashMap<SegmentId, std::collections::HashSet<u32>>,
    #[serde(default)]
    versioned_tombstones: std::collections::BTreeMap<String, VersionedTombstone>,
    #[serde(default)]
    deletion_vectors: HashMap<SegmentId, deletes::DeletionVector>,
    #[serde(default)]
    deletion_snapshot: Option<deletes::DeletionSnapshot>,
    #[serde(default)]
    schema: Option<NamespaceSchema>,
    #[serde(default)]
    retired: Vec<gc::RetiredObject>,
    #[serde(default)]
    reindex_pending: reindex::ReindexPending,
    #[serde(default)]
    shards: Option<u32>,
    #[serde(default)]
    branch: Option<branch::BranchInfo>,
    #[serde(default)]
    min_reader_version: Option<u32>,
    #[serde(default)]
    shard_manifest_versions: HashMap<u32, u64>,
    #[serde(default)]
    next_row_id: u64,
    #[serde(default)]
    vector_indexes: std::collections::BTreeMap<String, row_ids::VectorIndexRef>,
}

impl TryFrom<RawManifest> for Manifest {
    type Error = String;

    fn try_from(raw: RawManifest) -> Result<Self, Self::Error> {
        if let Some(required) = raw.min_reader_version {
            if required > MANIFEST_READER_VERSION {
                return Err(format!(
                    "manifest requires reader version {required}, but this binary supports up to {MANIFEST_READER_VERSION}"
                ));
            }
        }
        Ok(Self {
            version: raw.version,
            segments: raw.segments,
            segment_footers: raw.segment_footers,
            footer_crc32: raw.footer_crc32,
            wal_checkpoint: raw.wal_checkpoint,
            wal_origin: raw.wal_origin,
            wal_checkpoints: raw.wal_checkpoints,
            tombstones: raw.tombstones,
            versioned_tombstones: raw.versioned_tombstones,
            deletion_vectors: raw.deletion_vectors,
            deletion_snapshot: raw.deletion_snapshot,
            schema: raw.schema,
            retired: raw.retired,
            reindex_pending: raw.reindex_pending,
            shards: raw.shards,
            branch: raw.branch,
            min_reader_version: raw.min_reader_version,
            shard_manifest_versions: raw.shard_manifest_versions,
            tombstone_bitmaps: Default::default(),
            next_row_id: raw.next_row_id,
            vector_indexes: raw.vector_indexes,
        })
    }
}

impl Default for Manifest {
    fn default() -> Self {
        Self::empty(0)
    }
}

impl Manifest {
    /// Namespace whose storage prefix (`{home}/{segment}/` on local disk
    /// and in S3) holds `segment`'s files. A branch lists its parent's
    /// segments without copying them (#208); everything else, and every
    /// segment a branch writes itself, lives under the listing namespace.
    pub fn segment_home<'a>(&'a self, ns: &'a NamespaceId, segment: &SegmentId) -> &'a NamespaceId {
        self.branch
            .as_ref()
            .and_then(|branch| branch.segment_homes.get(segment))
            .unwrap_or(ns)
    }

    /// Logical (data-dir / S3-key relative) directory of `segment`, as
    /// listed by the manifest of `ns`: `{home}/{segment}`.
    pub fn segment_rel_dir(&self, ns: &NamespaceId, segment: &SegmentId) -> String {
        format!("{}/{}", self.segment_home(ns, segment).0, segment.0)
    }

    /// Local directory of `segment` under `data_dir`, as listed by the
    /// manifest of `ns`.
    pub fn segment_dir(
        &self,
        data_dir: &std::path::Path,
        ns: &NamespaceId,
        segment: &SegmentId,
    ) -> std::path::PathBuf {
        data_dir
            .join(&self.segment_home(ns, segment).0)
            .join(&segment.0)
    }

    /// Whether `segment` lives in another namespace's prefix (inherited
    /// from a branch parent). Such a segment is already durable: the
    /// listing namespace never uploads, rewrites or deletes it.
    pub fn is_inherited_segment(&self, ns: &NamespaceId, segment: &SegmentId) -> bool {
        self.segment_home(ns, segment) != ns
    }

    /// Drop branch bookkeeping for segments the manifest no longer lists
    /// (compacted away). Keeps the row from growing with history.
    pub fn retain_listed_segment_homes(&mut self) {
        if let Some(branch) = self.branch.as_mut() {
            if branch.segment_homes.is_empty() {
                return;
            }
            let listed: std::collections::HashSet<&SegmentId> = self
                .segments
                .iter()
                .map(|entry| &entry.segment_id)
                .collect();
            branch
                .segment_homes
                .retain(|segment, _| listed.contains(segment));
        }
    }

    /// The analysis settings new segments of this namespace are written
    /// with. A schema this binary cannot resolve (one set by a newer
    /// version naming an analyzer this one lacks) falls back to the
    /// default chain: the segments written are then recorded as such in
    /// their footers, so they stay searchable either way.
    pub fn analysis_config(&self) -> AnalysisConfig {
        match self.schema.as_ref().map(NamespaceSchema::resolve) {
            Some(Ok(config)) => config,
            Some(Err(e)) => {
                eprintln!("kosha: namespace schema not resolvable ({e}); using default analysis");
                AnalysisConfig::default()
            }
            None => AnalysisConfig::default(),
        }
    }

    /// A manifest with no segments, deletes or WAL checkpoint.
    pub fn empty(version: u64) -> Self {
        Self {
            version,
            segments: Vec::new(),
            segment_footers: Default::default(),
            footer_crc32: Default::default(),
            wal_checkpoint: 0,
            wal_origin: None,
            wal_checkpoints: Default::default(),
            tombstones: Default::default(),
            versioned_tombstones: Default::default(),
            deletion_vectors: Default::default(),
            deletion_snapshot: None,
            schema: None,
            retired: Default::default(),
            reindex_pending: Default::default(),
            shards: None,
            branch: None,
            min_reader_version: None,
            shard_manifest_versions: Default::default(),
            tombstone_bitmaps: Default::default(),
            next_row_id: 0,
            vector_indexes: Default::default(),
        }
    }

    /// Whether this namespace assigns row ids (G4 step 1): the process
    /// switch ([`row_ids::namespace_ivf_enabled`]) is on and the schema's
    /// `vector_index.mode` is `shadow` (an unknown mode counts as off).
    pub fn row_ids_wanted(&self) -> bool {
        row_ids::namespace_ivf_enabled()
            && self
                .schema
                .as_ref()
                .and_then(|s| s.vector_index)
                .is_some_and(|v| v.mode == row_ids::VectorIndexMode::Shadow)
    }

    /// Give every listed segment without a row-id span an implicit one
    /// (`row_id = lo + doc_seq`) from [`Self::next_row_id`], in list order,
    /// and advance the counter. Returns how many entries got a span.
    ///
    /// Call only on the manifest a compare-and-swap is about to commit: the
    /// span and the counter then become durable together or not at all, so
    /// a writer that loses the CAS re-assigns from the winner's counter
    /// after its rebase, and no id is ever handed out twice. The counter
    /// never moves backwards and never below an existing span or the
    /// coverage of a built index, so ids are never reused even if an older
    /// binary once republished the manifest without them.
    pub fn assign_row_ids(&mut self) -> usize {
        let floor = self
            .segments
            .iter()
            .filter_map(|e| e.row_ids.map(|s| s.hi.saturating_add(1)))
            .chain(self.vector_indexes.values().map(|v| v.covered_below))
            .max()
            .unwrap_or(0);
        let mut next = self.next_row_id.max(floor);
        let mut assigned = 0;
        for entry in &mut self.segments {
            if entry.row_ids.is_some() {
                continue;
            }
            if let Some(span) = row_ids::RowIdSpan::implicit(next, entry.doc_count) {
                entry.row_ids = Some(span);
                next = span.hi + 1;
                assigned += 1;
            }
        }
        self.next_row_id = next;
        assigned
    }

    /// Designated timestamp field tracked in [`ManifestEntry::time_bounds`] (#702).
    pub fn effective_time_field(&self) -> &str {
        self.schema
            .as_ref()
            .map_or(analysis::DEFAULT_TIME_FIELD, |s| s.effective_time_field())
    }

    /// Declared clustering-key columns (`NamespaceSchema::layout_key_columns`),
    /// empty without a layout.
    pub fn layout_key_columns(&self) -> Vec<String> {
        self.schema
            .as_ref()
            .map(|s| s.layout_key_columns())
            .unwrap_or_default()
    }

    /// True if any segment in this manifest carries persisted `time_bounds`.
    pub fn has_time_bounds(&self) -> bool {
        self.segments.iter().any(|e| e.time_bounds.is_some())
    }

    /// Verify that this binary supports reading `self.min_reader_version`.
    pub fn check_reader_version(&self) -> Result<(), KoshaError> {
        if let Some(required) = self.min_reader_version {
            if required > MANIFEST_READER_VERSION {
                return Err(KoshaError::ControlPlane(format!(
                    "manifest requires reader version {required}, but this binary supports up to {MANIFEST_READER_VERSION}"
                )));
            }
        }
        Ok(())
    }

    /// Highest checkpointed LSN recorded in this manifest for `origin`,
    /// consulting both the per-origin map (`wal_checkpoints`) and the legacy
    /// `(wal_origin, wal_checkpoint)` pair.
    pub fn wal_checkpoint_for(&self, origin: &str) -> u64 {
        let map_cp = self.wal_checkpoints.get(origin).copied().unwrap_or(0);
        if self.wal_origin.as_deref() == Some(origin) {
            map_cp.max(self.wal_checkpoint)
        } else {
            map_cp
        }
    }

    /// Record that this manifest reflects `origin` through at least `lsn`.
    /// Updates `wal_checkpoints[origin]` monotonically (never regressing a
    /// prior checkpoint for `origin`, and never clobbering other origins) as
    /// well as the legacy `(wal_origin, wal_checkpoint)` fields.
    pub fn record_wal_checkpoint(&mut self, origin: impl Into<String>, lsn: u64) {
        let origin = origin.into();
        let next = self.wal_checkpoint_for(&origin).max(lsn);
        // Preserve any previously recorded legacy origin before overwriting it.
        if let Some(prev_origin) = self.wal_origin.as_ref() {
            if prev_origin != &origin && self.wal_checkpoint > 0 {
                let entry = self.wal_checkpoints.entry(prev_origin.clone()).or_insert(0);
                *entry = (*entry).max(self.wal_checkpoint);
            }
        }
        self.wal_checkpoints.insert(origin.clone(), next);
        self.wal_origin = Some(origin);
        self.wal_checkpoint = next;
    }

    /// Merge all per-origin checkpoints from `other` into `self`, taking the
    /// maximum LSN per origin.
    pub fn merge_wal_checkpoints(&mut self, other: &Manifest) {
        if let Some(prev) = self.wal_origin.as_ref() {
            if self.wal_checkpoint > 0 {
                let entry = self.wal_checkpoints.entry(prev.clone()).or_insert(0);
                *entry = (*entry).max(self.wal_checkpoint);
            }
        }
        for (origin, &lsn) in &other.wal_checkpoints {
            let entry = self.wal_checkpoints.entry(origin.clone()).or_insert(0);
            *entry = (*entry).max(lsn);
        }
        if let Some(origin) = other.wal_origin.as_ref() {
            if other.wal_checkpoint > 0 {
                let entry = self.wal_checkpoints.entry(origin.clone()).or_insert(0);
                *entry = (*entry).max(other.wal_checkpoint);
            }
        }
        if let Some(origin) = self.wal_origin.as_ref() {
            self.wal_checkpoint = self.wal_checkpoint_for(origin);
        }
    }

    /// Populate `tombstone_bitmaps` from `tombstones` so downstream readers
    /// and `merge_shard_manifests_for` can share bitmaps by `Arc`.
    pub fn rebuild_tombstone_bitmaps(&mut self) {
        self.tombstone_bitmaps.clear();
        for (segment, ids) in &self.tombstones {
            if !ids.is_empty() {
                let bm: roaring::RoaringBitmap = ids.iter().copied().collect();
                self.tombstone_bitmaps.insert(segment.clone(), Arc::new(bm));
            }
        }
    }

    /// Return the tombstone bitmap for `segment`, preferring the cached
    /// `Arc<RoaringBitmap>` when present and falling back to `tombstones`.
    pub fn tombstone_bitmap(&self, segment: &SegmentId) -> Option<Arc<roaring::RoaringBitmap>> {
        if let Some(bm) = self.tombstone_bitmaps.get(segment) {
            return Some(Arc::clone(bm));
        }
        self.tombstones
            .get(segment)
            .filter(|ids| !ids.is_empty())
            .map(|ids| Arc::new(ids.iter().copied().collect()))
    }

    /// Semantic equality, independent of hash-map serialization order.
    pub fn same_contents(&self, other: &Self) -> bool {
        if self.tombstones != other.tombstones {
            return false;
        }
        match (serde_json::to_value(self), serde_json::to_value(other)) {
            (Ok(mut a), Ok(mut b)) => {
                // Sets serialize as arrays with arbitrary iteration order.
                a.as_object_mut().unwrap().remove("tombstones");
                b.as_object_mut().unwrap().remove("tombstones");
                a == b
            }
            _ => false,
        }
    }

    pub fn segment_footer(&self, segment_id: &SegmentId) -> Option<&Footer> {
        self.segment_footers.get(segment_id).map(Arc::as_ref)
    }

    pub fn segment_footer_arc(&self, segment_id: &SegmentId) -> Option<Arc<Footer>> {
        self.segment_footers.get(segment_id).cloned()
    }

    /// The segment's footer for pruning: the manifest's own copy, borrowed,
    /// or `read()` (from the segment's `footer.json`) when the manifest
    /// carries none.
    ///
    /// Borrowed on purpose. A footer holds the segment's term bloom and a
    /// bloom per filter field, and every search looks at every segment's
    /// footer; cloning it per segment per search copied megabytes to read a
    /// few bits.
    pub fn footer_or_read<'a>(
        &'a self,
        segment_id: &SegmentId,
        read: impl FnOnce() -> Option<Footer>,
    ) -> Option<std::borrow::Cow<'a, Footer>> {
        match self.segment_footer(segment_id) {
            Some(footer) => Some(std::borrow::Cow::Borrowed(footer)),
            None => read().map(std::borrow::Cow::Owned),
        }
    }

    pub fn remember_segment_footer(&mut self, footer: impl Into<Arc<Footer>>) {
        let footer = footer.into();
        self.segment_footers
            .insert(footer.segment_id.clone(), footer);
    }

    /// Cache a footer only if its segment is listed in this manifest and no
    /// footer is cached for it yet. Returns whether it was inserted.
    pub fn remember_listed_segment_footer(&mut self, footer: impl Into<Arc<Footer>>) -> bool {
        let footer = footer.into();
        if self.segment_footers.contains_key(&footer.segment_id)
            || !self
                .segments
                .iter()
                .any(|entry| entry.segment_id == footer.segment_id)
        {
            return false;
        }
        self.segment_footers
            .insert(footer.segment_id.clone(), footer);
        true
    }

    /// Reuse already-parsed footers from `previous` for every segment this
    /// manifest still lists but has no footer for, and drop cached footers
    /// for segments it no longer lists. A footer is only carried when the
    /// segment's [`Manifest::footer_crc32`] is the same in both versions —
    /// otherwise the footer was rewritten in between and must be re-read.
    /// Zero I/O.
    pub fn carry_segment_footers_from(&mut self, previous: &Manifest) {
        let listed: std::collections::HashSet<&SegmentId> = self
            .segments
            .iter()
            .map(|entry| &entry.segment_id)
            .collect();
        self.segment_footers.retain(|id, _| listed.contains(id));
        for id in listed {
            if self.footer_crc32.get(id) != previous.footer_crc32.get(id) {
                continue;
            }
            if !self.segment_footers.contains_key(id) {
                if let Some(footer) = previous.segment_footers.get(id) {
                    self.segment_footers.insert(id.clone(), Arc::clone(footer));
                }
            }
        }
    }
}

// ─── Sparse kNN query ─────────────────────────────────────────────────────

/// A sparse vector: parallel `indices` (dimension ids) and `values`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SparseVector {
    pub indices: Vec<u32>,
    pub values: Vec<f32>,
}

impl SparseVector {
    pub fn validate(&self) -> Result<(), String> {
        if self.indices.len() != self.values.len() {
            return Err(format!(
                "sparse vector has {} indices and {} values",
                self.indices.len(),
                self.values.len()
            ));
        }
        let mut seen = std::collections::HashSet::with_capacity(self.indices.len());
        if let Some(dup) = self.indices.iter().find(|i| !seen.insert(**i)) {
            return Err(format!("sparse vector repeats index {dup}"));
        }
        if self.values.iter().any(|v| !v.is_finite()) {
            return Err("sparse vector values must be finite".into());
        }
        Ok(())
    }

    /// Dot product with `other`.
    pub fn dot(&self, other: &SparseVector) -> f64 {
        let lookup: std::collections::HashMap<u32, f32> = other
            .indices
            .iter()
            .copied()
            .zip(other.values.iter().copied())
            .collect();
        self.indices
            .iter()
            .zip(&self.values)
            .filter_map(|(i, v)| lookup.get(i).map(|w| f64::from(*v) * f64::from(*w)))
            .sum()
    }
}

/// `sparse_knn` (G07, #806): the `k` documents whose `field` sparse vector
/// has the highest dot product with `vector`, scored exactly. Only
/// documents sharing a dimension with the query are candidates.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SparseKnnQuery {
    pub field: String,
    #[serde(flatten)]
    pub vector: SparseVector,
    #[serde(default = "default_sparse_k")]
    pub k: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<FilterClause>,
}

fn default_sparse_k() -> usize {
    10
}

impl SparseKnnQuery {
    pub fn validate(&self) -> Result<(), String> {
        if self.field.is_empty() {
            return Err("sparse_knn.field is required".into());
        }
        if self.vector.indices.is_empty() {
            return Err("sparse_knn needs at least one index".into());
        }
        if self.k == 0 || self.k > 10_000 {
            return Err("sparse_knn.k must be in 1..=10000".into());
        }
        self.vector.validate()
    }
}

// ─── kNN query ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KnnQuery {
    pub field: String,
    /// The query vector for single-vector kNN. Empty (and omitted) for a
    /// late-interaction query that sends `vectors` instead.
    #[serde(default, deserialize_with = "deserialize_vector")]
    pub vector: Vec<f32>,
    #[serde(default = "default_knn_k")]
    pub k: usize,
    /// Single-vector kNN: the whole-query posting probe budget. Late
    /// interaction: how many candidate documents per segment are re-scored
    /// with exact MaxSim (at least `k`).
    #[serde(default = "default_knn_num_candidates")]
    pub num_candidates: usize,
    #[serde(default)]
    pub filter: Option<FilterClause>,
    /// Late interaction (#205): the query's bag of token vectors. Setting
    /// it selects [`KnnScoring::LateInteraction`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vectors: Option<Vec<Vec<f32>>>,
    /// How documents are scored against the query. `None` is inferred:
    /// late interaction when `vectors` is set, single-vector cosine
    /// otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scoring: Option<KnnScoring>,
    /// Native embedding (#209): text the server embeds into `vector` with
    /// the model the namespace schema declares for `field`. Resolved by
    /// the HTTP layer before the query reaches the searcher.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_text: Option<String>,
    /// The embedding model `vector` came from. Set by the server when it
    /// embeds `query_text`; a segment whose column records another model
    /// contributes no kNN hits and is counted in `knn_degraded_segments`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding_model: Option<String>,
    /// Score every document the filters let through exactly instead of
    /// probing the ANN index: the ground truth `_debug/recall` (#805)
    /// compares against. Costs a full scan of the vector column.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub exact: bool,
}

/// `knn.scoring`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KnnScoring {
    /// One query vector against one document vector, cosine similarity.
    Cosine,
    /// ColBERT-style MaxSim (#205): the query and each document are bags
    /// of token vectors, and the score is the sum over query tokens of the
    /// best cosine similarity against any of the document's tokens.
    LateInteraction,
    /// Squared Euclidean distance on the raw vectors (#815): `_score = 1 / (1 + d²)`,
    /// raw squared distance returned in `distance` (`_distance` in OpenSearch).
    EuclideanSquared,
    /// Raw inner (dot) product on unnormalized vectors (#815).
    DotProduct,
}

impl KnnQuery {
    /// Whether this query explicitly asks for Euclidean scoring (#815).
    pub fn is_euclidean(&self) -> bool {
        self.scoring == Some(KnnScoring::EuclideanSquared)
    }

    /// Whether this query is scored with late interaction (MaxSim).
    pub fn is_late_interaction(&self) -> bool {
        match self.scoring {
            Some(KnnScoring::LateInteraction) => true,
            Some(KnnScoring::Cosine | KnnScoring::EuclideanSquared | KnnScoring::DotProduct) => {
                false
            }
            None => self.vectors.is_some(),
        }
    }

    /// The query's token vectors for late interaction: `vectors`, or the
    /// single `vector` as a one-token bag.
    pub fn query_tokens(&self) -> Vec<&[f32]> {
        match self.vectors {
            Some(ref bag) => bag.iter().map(Vec::as_slice).collect(),
            None if !self.vector.is_empty() => vec![self.vector.as_slice()],
            None => Vec::new(),
        }
    }

    /// Shape checks that need no segment. An `Err` is a client error.
    pub fn validate(&self) -> Result<(), String> {
        let max_k = max_knn_k_cap();
        if max_k > 0 && self.k > max_k {
            return Err(format!("knn.k ({}) exceeds maximum of {max_k}", self.k));
        }
        let max_nc = max_knn_num_candidates_cap();
        if max_nc > 0 && self.num_candidates > max_nc {
            return Err(format!(
                "knn.num_candidates ({}) exceeds maximum of {max_nc}",
                self.num_candidates
            ));
        }
        if let Some(ref text) = self.query_text {
            // Exactly one of vector / vectors / query_text.
            if !self.vector.is_empty() || self.vectors.is_some() {
                return Err("knn takes exactly one of vector, vectors or query_text".into());
            }
            if text.trim().is_empty() {
                return Err("knn.query_text must not be empty".into());
            }
            if self.scoring == Some(KnnScoring::LateInteraction) {
                return Err("knn.query_text cannot be used with late_interaction scoring".into());
            }
            return Ok(());
        }
        if self.vectors.is_some() && !self.vector.is_empty() {
            return Err("knn takes either vector or vectors, not both".into());
        }
        if matches!(
            self.scoring,
            Some(KnnScoring::Cosine | KnnScoring::EuclideanSquared)
        ) && self.vectors.is_some()
        {
            return Err(
                "knn.vectors is a bag of token vectors and needs scoring \"late_interaction\""
                    .into(),
            );
        }
        if self.exact && self.is_late_interaction() {
            return Err("knn.exact is not supported with late_interaction scoring".into());
        }
        if !self.is_late_interaction() {
            // `vector` used to be a required field; it may be omitted now
            // only because `vectors` can stand in for it.
            if self.vector.is_empty() {
                return Err("knn needs a vector (or vectors, for late interaction)".into());
            }
            return Ok(());
        }
        let tokens = self.query_tokens();
        let Some(first) = tokens.first() else {
            return Err("late-interaction knn needs at least one query vector".into());
        };
        if first.is_empty() {
            return Err("knn.vectors entries must not be empty".into());
        }
        if tokens.iter().any(|t| t.len() != first.len()) {
            return Err("every knn.vectors entry must have the same dimension".into());
        }
        if tokens.iter().any(|t| t.iter().any(|x| !x.is_finite())) {
            return Err("knn.vectors must hold finite numbers".into());
        }
        Ok(())
    }
}
/// Decodes a base64 vector (#822): standard-alphabet base64 of
/// little-endian `f32`s. Rejects a length that is not a multiple of 4
/// bytes and NaN or infinite components.
pub fn decode_base64_vector(encoded: &str) -> Result<Vec<f32>, String> {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded.trim())
        .map_err(|e| format!("invalid base64 vector: {e}"))?;
    if bytes.len() % 4 != 0 {
        return Err(format!(
            "base64 vector is {} bytes; expected a multiple of 4 (little-endian f32)",
            bytes.len()
        ));
    }
    let vector: Vec<f32> = bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|c| f32::from_le_bytes(*c))
        .collect();
    if vector.iter().any(|x| !x.is_finite()) {
        return Err("base64 vector has a NaN or infinite component".into());
    }
    Ok(vector)
}

/// Encodes a vector as base64 little-endian `f32`s (#822).
pub fn encode_base64_vector(vector: &[f32]) -> String {
    use base64::Engine as _;
    let bytes: Vec<u8> = vector.iter().flat_map(|x| x.to_le_bytes()).collect();
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// Rewrites a base64 `vector` field value to the JSON array form stored
/// everywhere else; an array value is left untouched.
pub fn normalize_vector_value(value: &mut String) -> Result<(), String> {
    if value.trim_start().starts_with('[') {
        return Ok(());
    }
    let vector = decode_base64_vector(value)?;
    *value = serde_json::to_string(&vector).map_err(|e| e.to_string())?;
    Ok(())
}

fn deserialize_vector<'de, D>(deserializer: D) -> Result<Vec<f32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Wire {
        Floats(Vec<f32>),
        Base64(String),
    }
    match Wire::deserialize(deserializer)? {
        Wire::Floats(v) => Ok(v),
        Wire::Base64(s) => decode_base64_vector(&s).map_err(serde::de::Error::custom),
    }
}

fn default_knn_k() -> usize {
    10
}
fn default_knn_num_candidates() -> usize {
    100
}

/// Vector store for a segment: doc_seq → embedding vector.
#[derive(Debug, Clone, Default)]
pub struct VectorStore {
    pub vectors: Vec<(u32, Vec<f32>)>,
    pub dimensions: usize,
}

// ─── Query / result types ──────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchQuery {
    pub query_text: String,
    #[serde(default = "default_max_results")]
    pub max_results: usize,
    #[serde(default)]
    pub from: usize,
    /// Per-request BM25 `k1` / `b`; unset parameters use the segment's
    /// build-time values. Checked by [`SearchQuery::validate`].
    #[serde(default)]
    pub bm25_params: Bm25Overrides,
    #[serde(default)]
    pub filter: Option<FilterClause>,
    #[serde(default)]
    pub sort: Vec<SortSpec>,
    /// OpenSearch-compatible search_after cursor. Values align with `sort`
    /// (or `_id` when sorting by document id). Results strictly after this
    /// cursor in sort order are returned.
    #[serde(default)]
    pub search_after: Option<Vec<String>>,
    #[serde(default)]
    pub highlight: Option<HighlightConfig>,
    #[serde(default)]
    pub aggs: std::collections::HashMap<String, Aggregation>,
    #[serde(default)]
    pub wildcard: Option<WildcardQuery>,
    /// Typo-tolerant term matching (issue #201): each token of
    /// `fuzzy.value` matches the terms within `fuzziness` edits of it. A
    /// lexical retriever of its own, so it cannot be combined with
    /// `query_text`, `wildcard`, `match_phrase` or `match_bool_prefix`; it
    /// can be the lexical leg of a hybrid request. See [`fuzzy`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fuzzy: Option<FuzzyQuery>,
    /// Scored search-as-you-type prefix query (issue #945): leading tokens
    /// score with BM25 and the last token expands as a prefix (with optional
    /// fuzziness). A lexical retriever of its own; can be the lexical leg of
    /// a hybrid request. See [`prefix`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub match_bool_prefix: Option<MatchBoolPrefixQuery>,
    #[serde(default)]
    pub match_phrase: Option<MatchPhraseQuery>,
    #[serde(default)]
    pub knn: Option<KnnQuery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sparse_knn: Option<SparseKnnQuery>,
    /// `None` (default) defers to the engine-wide `KOSHA_EXACT_TOTAL_HITS`
    /// setting (itself `false` unless set) — `total_hits` is capped at
    /// `total_hits_cap` and reported with `relation: "gte"` once exceeded,
    /// OpenSearch `track_total_hits`-style. `Some(true)` forces an exact
    /// count for this query regardless of the engine default: every AND-join
    /// intersection member is visited (no early exit), which is the cost a
    /// broad multi-term query pays to get an exact number nobody reads past
    /// page 1 of. See [`TotalHitsRelation`].
    #[serde(default)]
    pub exact_total_hits: Option<bool>,
    /// Per-query override for the capped-count threshold (only consulted
    /// when `total_hits` isn't being counted exactly). `None` defers to the
    /// engine-wide `KOSHA_TOTAL_HITS_CAP` setting (default `10_000`).
    #[serde(default)]
    pub total_hits_cap: Option<usize>,
    /// `None` (default) is strict AND: a document must contain every
    /// `query_text` term to match at all — unchanged from before this
    /// field existed. `Some(Or)` matches a document containing ANY query
    /// term (union), scored by summing whichever terms it actually
    /// matched — OpenSearch's `operator: or` on a `match` query.
    ///
    /// OR's fast path skips over non-contributing postings the same way
    /// AND's capped-mode early exit does, which is exactly why an exact
    /// union count is incompatible with it: a skipped stretch is never
    /// visited, so it can never be counted either. `exact_total_hits:
    /// true` with `operator: or` therefore falls back to a full,
    /// unskipped union scan instead of the fast join — still correct,
    /// just without OR's speed advantage. See [`QueryOperator`].
    #[serde(default)]
    pub operator: Option<QueryOperator>,
    /// Bypass the server's whole-response result cache for this request:
    /// the search executes in full and its response is not stored. For
    /// measurement and read-after-write tests. `None`/`false` = normal
    /// caching (when the engine has it enabled).
    #[serde(default)]
    pub no_cache: Option<bool>,
    /// Keep only the best hit for each distinct value of a field
    /// (OpenSearch `collapse`). "Best" is by the request's own ordering.
    /// `total_hits` still counts matching documents, not groups.
    #[serde(default)]
    pub collapse: Option<CollapseSpec>,
    /// Result diversification (issue #211): at most `max` hits per distinct
    /// value of `field`, applied while the result list is collected, so the
    /// page is filled from the next-best groups rather than cut short.
    /// `collapse` is the `max: 1` special case with one difference:
    /// documents with no value for the field are never capped here.
    ///
    /// The cap is a function of the result order alone: a hit is kept when
    /// fewer than `max` hits of its group rank above it. A `search_after`
    /// cursor therefore needs no extra state: each page is the same capped
    /// list resumed after the cursor, so a document appears at most once
    /// and a group spent on earlier pages is never refilled.
    ///
    /// `total_hits` (and aggregations) count matching documents before the
    /// cap, as with `collapse`. A pure kNN request is the exception it
    /// already was: there `total_hits` is the size of the returned
    /// neighbour set, which is the diversified one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit_per: Option<LimitPerSpec>,
    /// Return only these stored fields with each hit (OpenSearch
    /// `_source.includes`). `None` returns every field.
    #[serde(default)]
    pub source_includes: Option<Vec<String>>,
    /// Leave these stored fields out of each hit (OpenSearch
    /// `_source.excludes`). The common use is dropping the embedding, which
    /// is by far the largest field and almost never read back.
    #[serde(default)]
    pub source_excludes: Option<Vec<String>>,
    /// How a hybrid request (a lexical query plus `knn`) fuses its two
    /// result lists. Elasticsearch's `"rank": {"rrf": {...}}` shape.
    /// `None` on a hybrid request is RRF with the default parameters; on a
    /// request that is not hybrid it must be `None` (see
    /// [`SearchQuery::validate`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank: Option<RankSpec>,
    /// Which retrievers the request intends to run (proto
    /// `RetrievalMode`). `None` infers it from the clauses present. When
    /// given it is checked against them, so a client that asks for
    /// `hybrid` and forgot the vector gets a 400, not lexical-only hits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<RetrievalMode>,
    /// Restrict `query_text` to these `Text` fields, each optionally
    /// boosted: `["title^2", "content"]` (issue #249; Elasticsearch
    /// `multi_match` `most_fields`). A document's score is the sum over
    /// fields of `boost × BM25` computed with that field's own length and
    /// statistics. With the AND operator every query term has to match in
    /// at least one of the fields. Empty (the default) searches the
    /// combined index of every `Text` field, as before; `_all` names that
    /// combined index and may be listed alongside real fields.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<String>,
    /// Score modifiers (issue #212): blend numeric, date and geo attributes
    /// into the score with field-value boosts and linear / exp / gauss
    /// decays. Applied in a rescore window: the query is ranked by its own
    /// score first (BM25, fused RRF, or vector similarity, exactly as
    /// without `rank_by`), the best `window_size` hits are rescored from
    /// the filter columns and re-sorted, and only those are returned. See
    /// [`rank::RankBySpec`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank_by: Option<RankBy>,
    /// Rerank the top `rerank.top_n` first-stage hits (the fused list for a
    /// hybrid request) with an external model before paging. The searcher
    /// itself never calls a provider: see `kosha_query::rerank`. Part of
    /// the serialized query, so part of every result-cache key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerank: Option<RerankSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum RankBy {
    Modifiers(RankBySpec),
    Fusion(RrfRankBy),
    Composite(CompositeRankBy),
}

/// Composite lexical ranking (#728): a document's score is the `sum` or
/// `max` of its clauses' scores — per-field BM25 clauses, each with its own
/// field and query, and constant-score filters. The candidates are the
/// documents any clause matches; the request's `filter` still applies.
/// turbopuffer's `rank_by: ["Sum", [["title", "BM25", "q"], ...]]`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompositeRankBy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sum: Option<Vec<RankClause>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<Vec<RankClause>>,
}

/// How a [`CompositeRankBy`] combines its clauses' scores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RankCombine {
    Sum,
    Max,
}

/// One clause of a [`CompositeRankBy`]: exactly one of `bm25` / `filter`,
/// times `weight` (default 1). A filter clause scores `weight` for every
/// document it matches.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RankClause {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bm25: Option<Bm25RankClause>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<FilterClause>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<f64>,
}

/// BM25 of `query` (analyzed with the field's analyzer, terms OR-ed) over
/// one field's own postings and statistics. `_all` reads the combined
/// index.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bm25RankClause {
    pub field: String,
    pub query: String,
}

/// At most this many clauses in one composite `rank_by`.
pub const MAX_RANK_CLAUSES: usize = 64;

impl RankClause {
    pub fn weight(&self) -> f64 {
        self.weight.unwrap_or(1.0)
    }
}

impl CompositeRankBy {
    /// How the clauses combine, and the clauses. Call after
    /// [`Self::validate`]: an invalid spec reads as an empty `sum`.
    pub fn parts(&self) -> (RankCombine, &[RankClause]) {
        match (&self.sum, &self.max) {
            (Some(sum), None) => (RankCombine::Sum, sum),
            (None, Some(max)) => (RankCombine::Max, max),
            _ => (RankCombine::Sum, &[]),
        }
    }

    /// The BM25 clauses, in order.
    pub fn bm25_clauses(&self) -> impl Iterator<Item = (&Bm25RankClause, f64)> {
        self.parts()
            .1
            .iter()
            .filter_map(|c| c.bm25.as_ref().map(|b| (b, c.weight())))
    }

    /// The filter clauses, in order.
    pub fn filter_clauses(&self) -> impl Iterator<Item = (&FilterClause, f64)> {
        self.parts()
            .1
            .iter()
            .filter_map(|c| c.filter.as_ref().map(|f| (f, c.weight())))
    }

    /// Whether every clause is BM25 (the clauses can then be pruned with
    /// block-max bounds instead of scoring every candidate).
    pub fn all_bm25(&self) -> bool {
        self.parts().1.iter().all(|c| c.bm25.is_some())
    }

    pub fn validate(&self) -> Result<(), String> {
        let clauses = match (&self.sum, &self.max) {
            (Some(c), None) | (None, Some(c)) => c,
            _ => return Err("rank_by needs exactly one of sum, max".into()),
        };
        if clauses.is_empty() || clauses.len() > MAX_RANK_CLAUSES {
            return Err(format!(
                "rank_by sum/max takes 1..={MAX_RANK_CLAUSES} clauses, got {}",
                clauses.len()
            ));
        }
        for (i, clause) in clauses.iter().enumerate() {
            if clause.bm25.is_some() == clause.filter.is_some() {
                return Err(format!(
                    "rank_by clause {i}: needs exactly one of bm25, filter"
                ));
            }
            // A filter clause may weigh 0: it only adds candidates (#715).
            let weight = clause.weight();
            let floor_ok = if clause.filter.is_some() {
                weight >= 0.0
            } else {
                weight > 0.0
            };
            if !weight.is_finite() || !floor_ok {
                return Err(format!(
                    "rank_by clause {i}: weight must be > 0 (>= 0 for a filter)"
                ));
            }
            if let Some(ref bm25) = clause.bm25 {
                let field = bm25.field.trim();
                if field.is_empty() || field.contains('^') || (field.contains('*') && field != "*")
                {
                    return Err(format!(
                        "rank_by clause {i}: bm25.field must name one field, got {:?}",
                        bm25.field
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RrfRankBy {
    pub rrf: MultiRrfSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultiRrfSpec {
    pub queries: Vec<RrfSubquery>,
    #[serde(default = "default_rrf_constant")]
    pub k: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weights: Option<Vec<f64>>,
    #[serde(default = "default_rrf_window")]
    pub rank_window_size: usize,
}

fn default_rrf_constant() -> u32 {
    DEFAULT_RRF_RANK_CONSTANT
}

fn default_rrf_window() -> usize {
    100
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RrfSubquery {
    #[serde(default)]
    pub query_text: String,
    #[serde(default)]
    pub fields: Vec<String>,
    #[serde(default)]
    pub operator: Option<QueryOperator>,
    #[serde(default)]
    pub wildcard: Option<WildcardQuery>,
    #[serde(default)]
    pub match_phrase: Option<MatchPhraseQuery>,
    #[serde(default)]
    pub fuzzy: Option<FuzzyQuery>,
    #[serde(default)]
    pub match_bool_prefix: Option<MatchBoolPrefixQuery>,
    #[serde(default)]
    pub knn: Option<KnnQuery>,
    #[serde(default)]
    pub filter: Option<FilterClause>,
}

fn intersect_filters(a: Option<FilterClause>, b: Option<FilterClause>) -> Option<FilterClause> {
    match (a, b) {
        (Some(a), Some(b)) => Some(FilterClause::Bool {
            bool: BoolFilter {
                must: vec![a, b],
                must_not: Vec::new(),
                should: Vec::new(),
                minimum_should_match: 0,
            },
        }),
        (a, b) => a.or(b),
    }
}

/// See `SearchQuery.rerank`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RerankSpec {
    /// A provider name the server has configured (e.g. `"cohere"`). An
    /// unknown name is a 400.
    pub provider: String,
    /// Model id passed to the provider. `None` uses the provider's
    /// configured default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Stored field whose text is sent as each candidate document.
    pub field: String,
    /// How many first-stage hits to rerank. Default `from + max_results`;
    /// must be at least that, at most [`MAX_RERANK_TOP_N`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_n: Option<usize>,
    /// How long to wait for the provider before falling back to the
    /// first-stage order. Default [`DEFAULT_RERANK_TIMEOUT_MS`], at most
    /// [`MAX_RERANK_TIMEOUT_MS`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    /// Text the candidates are scored against. Default `query_text`, or
    /// the `match_phrase` phrase; required when the request has neither.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
}

/// Default `rerank.timeout_ms`.
pub const DEFAULT_RERANK_TIMEOUT_MS: u64 = 2_000;
/// Upper bound on `rerank.timeout_ms`.
pub const MAX_RERANK_TIMEOUT_MS: u64 = 60_000;
/// Upper bound on `rerank.top_n` (Cohere's per-request document limit).
pub const MAX_RERANK_TOP_N: usize = 1_000;
const DEFAULT_MULTI_RRF_RERANK_TOP_N: usize = 100;

/// Proto `RetrievalMode`, as the JSON API spells it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RetrievalMode {
    /// `query_text` / `wildcard` / `match_phrase` (or a filter alone); no `knn`.
    Lexical,
    /// `knn` only.
    Semantic,
    /// A lexical query and `knn`, fused by Reciprocal Rank Fusion.
    Hybrid,
}

/// See `SearchQuery.rank`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RankSpec {
    #[serde(default)]
    pub rrf: Option<RrfSpec>,
}

/// Reciprocal Rank Fusion parameters (Elasticsearch-compatible names and
/// defaults): `score(d) = Σ_r 1 / (rank_constant + rank_r(d))` over the
/// retrievers `r` whose top-`rank_window_size` list contains `d`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RrfSpec {
    /// How many results each retriever contributes, and how long the fused
    /// list is. Defaults to `max_results` (Elasticsearch: `size`). Must be
    /// at least `max_results`.
    #[serde(default)]
    pub rank_window_size: Option<usize>,
    /// Damps the advantage of the very top ranks. Default 60; must be ≥ 1.
    #[serde(default)]
    pub rank_constant: Option<u32>,
}

/// Default `rank_constant` (Elasticsearch and the original RRF paper).
pub const DEFAULT_RRF_RANK_CONSTANT: u32 = 60;

/// Resolved RRF parameters for one request; see [`SearchQuery::rrf`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RrfParams {
    pub rank_window_size: usize,
    pub rank_constant: u32,
}

/// Per-retriever ranks of a fused hit (`ScoredDocument.rank_details`).
/// Ranks are 1-based positions in each retriever's namespace-wide list;
/// `None` means the hit was not in that retriever's window.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RankDetails {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lexical_rank: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lexical_score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub knn_rank: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub knn_score: Option<f64>,
    /// `rank_by` requests only: the hit's score before the modifiers (BM25,
    /// fused RRF or vector score); `score` is the modified one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_score: Option<f64>,
}

/// See `SearchQuery.collapse`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CollapseSpec {
    pub field: String,
}

/// See `SearchQuery.limit_per`. JSON: `"limit_per": {"field": "author", "max": 2}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LimitPerSpec {
    /// A keyword (or other filterable) field. Documents without a value
    /// for it are not capped.
    pub field: String,
    /// Hits allowed per distinct value; must be >= 1.
    pub max: usize,
}

impl SearchQuery {
    pub fn score_modifiers(&self) -> Option<&RankBySpec> {
        match self.rank_by.as_ref()? {
            RankBy::Modifiers(spec) => Some(spec),
            _ => None,
        }
    }

    /// The composite lexical ranking (#728), when `rank_by` is one.
    pub fn composite_rank(&self) -> Option<&CompositeRankBy> {
        match self.rank_by.as_ref()? {
            RankBy::Composite(spec) => Some(spec),
            _ => None,
        }
    }

    pub fn multi_rrf(&self) -> Option<&MultiRrfSpec> {
        match self.rank_by.as_ref()? {
            RankBy::Fusion(spec) => Some(&spec.rrf),
            _ => None,
        }
    }

    /// Independent, namespace-wide ranked lists, never paged by the outer request.
    pub fn rrf_subqueries(&self) -> Option<impl Iterator<Item = SearchQuery> + '_> {
        let rrf = self.multi_rrf()?;
        let mut base = self.clone();
        base.rank_by = None;
        base.rerank = None;
        base.from = 0;
        base.max_results = rrf.rank_window_size;
        base.search_after = None;
        base.sort.clear();
        base.exact_total_hits = Some(false);
        base.total_hits_cap = None;
        Some(rrf.queries.iter().map(move |subquery| {
            let mut leg = base.clone();
            leg.query_text.clone_from(&subquery.query_text);
            leg.fields.clone_from(&subquery.fields);
            leg.operator = subquery.operator;
            leg.wildcard.clone_from(&subquery.wildcard);
            leg.match_phrase.clone_from(&subquery.match_phrase);
            leg.fuzzy.clone_from(&subquery.fuzzy);
            leg.match_bool_prefix
                .clone_from(&subquery.match_bool_prefix);
            leg.knn.clone_from(&subquery.knn);
            leg.filter = intersect_filters(self.filter.clone(), subquery.filter.clone());
            if let Some(knn) = &mut leg.knn {
                knn.filter = intersect_filters(knn.filter.take(), leg.filter.take());
                leg.max_results = leg.max_results.min(knn.k);
            }
            leg
        }))
    }

    fn validate_multi_rrf(&self, rrf: &MultiRrfSpec) -> Result<(), KoshaError> {
        let invalid = |message: &str| KoshaError::InvalidQuery(format!("rank_by.rrf {message}"));
        if !(1..=16).contains(&rrf.queries.len()) {
            return Err(invalid("requires between 1 and 16 queries"));
        }
        if rrf.k == 0 || !(1..=1000).contains(&rrf.rank_window_size) {
            return Err(invalid(
                "requires k >= 1 and rank_window_size between 1 and 1000",
            ));
        }
        if let Some(weights) = &rrf.weights {
            let sum: f64 = weights.iter().sum();
            if weights.len() != rrf.queries.len()
                || weights.iter().any(|w| !w.is_finite() || *w < 0.0)
                || !sum.is_finite()
                || sum == 0.0
            {
                return Err(invalid(
                    "requires one finite nonnegative weight per query, with a positive finite sum",
                ));
            }
        }
        if self.has_lexical_query()
            || self.knn.is_some()
            || !self.fields.is_empty()
            || self.operator.is_some()
            || self.rank.is_some()
            || self.mode.is_some()
            || self.collapse.is_some()
            || self.limit_per.is_some()
            || self.highlight.is_some()
            || !self.aggs.is_empty()
        {
            return Err(invalid("cannot be combined with outer retrievers, rank, mode, collapse, limit_per, highlight or aggs"));
        }
        let sort_by_id = self.multi_rrf_sorts_by_id();
        if !sort_by_id && !sort_is_by_score(&self.sort) {
            return Err(invalid(
                "only sorts by _score descending then _id ascending, or by _id ascending alone",
            ));
        }
        if let Some(after) = &self.search_after {
            if sort_by_id {
                if after.len() != 1 {
                    return Err(invalid("ID-only search_after requires [document ID]"));
                }
            } else if !matches!(after.as_slice(), [score, _] if score.parse::<f64>().is_ok_and(f64::is_finite))
            {
                return Err(invalid("search_after requires [score, document ID]"));
            }
        }
        for (i, leg) in self.rrf_subqueries().into_iter().flatten().enumerate() {
            let lexical_retrievers = usize::from(!leg.query_text.trim().is_empty())
                + usize::from(leg.wildcard.is_some())
                + usize::from(leg.match_phrase.is_some())
                + usize::from(leg.fuzzy.is_some())
                + usize::from(leg.match_bool_prefix.is_some());
            if lexical_retrievers > 1
                || leg.has_lexical_query() == leg.knn.is_some()
                || (!leg.has_lexical_query() && (!leg.fields.is_empty() || leg.operator.is_some()))
            {
                return Err(invalid(&format!(
                    "queries[{i}] needs one lexical or knn retriever"
                )));
            }
            leg.validate()
                .map_err(|err| invalid(&format!("queries[{i}]: {err}")))?;
        }
        Ok(())
    }

    pub fn multi_rrf_sorts_by_id(&self) -> bool {
        matches!(self.sort.as_slice(), [spec] if spec.geo_distance.is_none()
            && spec.fields.len() == 1
            && spec.fields.get("_id").is_some_and(|order| order.order == "asc"))
    }

    /// Request-level checks that do not need any segment: currently the
    /// BM25 parameter ranges. An `Err` is a client error (HTTP 400).
    pub fn validate(&self) -> Result<(), KoshaError> {
        let max_res = max_results_cap();
        if max_res > 0 {
            if self.max_results > max_res {
                return Err(KoshaError::InvalidQuery(format!(
                    "max_results ({}) exceeds maximum of {max_res}",
                    self.max_results
                )));
            }
            let window = self.from.saturating_add(self.max_results);
            if window > max_res {
                return Err(KoshaError::InvalidQuery(format!(
                    "from + max_results ({window}) exceeds maximum of {max_res}; \
                     use search_after for deep pagination"
                )));
            }
        }
        self.bm25_params
            .validate()
            .map_err(KoshaError::InvalidQuery)?;
        if let Some(sparse) = &self.sparse_knn {
            sparse.validate().map_err(KoshaError::InvalidQuery)?;
            if self.knn.is_some() || !self.query_text.trim().is_empty() {
                return Err(KoshaError::InvalidQuery(
                    "sparse_knn cannot be combined with knn or query_text".into(),
                ));
            }
            let unsupported = [
                ("search_after", self.search_after.is_some()),
                ("sort", !self.sort.is_empty()),
                ("aggs", !self.aggs.is_empty()),
                ("highlight", self.highlight.is_some()),
                ("collapse", self.collapse.is_some()),
                ("limit_per", self.limit_per.is_some()),
                ("rank_by", self.score_modifiers().is_some()),
            ];
            if let Some((name, _)) = unsupported.iter().find(|(_, set)| *set) {
                return Err(KoshaError::InvalidQuery(format!(
                    "sparse_knn does not support {name}; page with from/max_results"
                )));
            }
        }
        if let Some(rrf) = self.multi_rrf() {
            self.validate_multi_rrf(rrf)?;
        }
        if let Some(ref fuzzy) = self.fuzzy {
            fuzzy.validate().map_err(KoshaError::InvalidQuery)?;
            if !self.query_text.trim().is_empty()
                || self.wildcard.is_some()
                || self.match_phrase.is_some()
                || self.match_bool_prefix.is_some()
                || !self.fields.is_empty()
            {
                return Err(KoshaError::InvalidQuery(
                    "fuzzy is a lexical query of its own; it cannot be combined with \
                     query_text, fields, wildcard, match_phrase or match_bool_prefix \
                     (restrict it with fuzzy.field)"
                        .into(),
                ));
            }
        }
        if let Some(ref mbp) = self.match_bool_prefix {
            mbp.validate().map_err(KoshaError::InvalidQuery)?;
            if !self.query_text.trim().is_empty()
                || self.wildcard.is_some()
                || self.match_phrase.is_some()
                || !self.fields.is_empty()
            {
                return Err(KoshaError::InvalidQuery(
                    "match_bool_prefix is a lexical query of its own; it cannot be combined with \
                     query_text, fields, wildcard, match_phrase or fuzzy (restrict it with \
                     match_bool_prefix.field / fields)"
                        .into(),
                ));
            }
        }
        if !self.fields.is_empty() {
            fields::parse_field_boosts(&self.fields).map_err(KoshaError::InvalidQuery)?;
            if self.match_phrase.is_some() || self.wildcard.is_some() {
                return Err(KoshaError::InvalidQuery(
                    "fields applies to query_text; restrict match_phrase with its own \
                     field / fields, and wildcard with its field"
                        .into(),
                ));
            }
        }
        if let Some(ref phrase) = self.match_phrase {
            for name in phrase.fields.iter().chain(std::iter::once(&phrase.field)) {
                if name.contains('^') || (name.contains('*') && name.trim() != "*") {
                    return Err(KoshaError::InvalidQuery(format!(
                        "match_phrase field {name:?}: boosts and field patterns are not supported"
                    )));
                }
            }
            if let Some(max) = phrase.max_expansions {
                if !phrase.last_as_prefix {
                    return Err(KoshaError::InvalidQuery(
                        "match_phrase.max_expansions requires last_as_prefix: true".into(),
                    ));
                }
                if max == 0 || max > MAX_PREFIX_MAX_EXPANSIONS {
                    return Err(KoshaError::InvalidQuery(format!(
                        "match_phrase.max_expansions must be between 1 and {MAX_PREFIX_MAX_EXPANSIONS}, got {max}"
                    )));
                }
            }
        }
        if let Some(composite) = self.composite_rank() {
            composite.validate().map_err(KoshaError::InvalidQuery)?;
            if self.has_lexical_query_besides_rank()
                || !self.fields.is_empty()
                || self.knn.is_some()
            {
                return Err(KoshaError::InvalidQuery(
                    "rank_by sum/max is the lexical query: it cannot be combined with \
                     query_text, fields, wildcard, match_phrase, fuzzy or knn"
                        .into(),
                ));
            }
            if !sort_is_by_score(&self.sort) {
                return Err(KoshaError::InvalidQuery(
                    "rank_by sum/max ranks by its score; it cannot be combined with a \
                     sort other than [_score desc] / [_score desc, _id asc]"
                        .into(),
                ));
            }
        }
        if let Some(ref limit) = self.limit_per {
            if limit.max == 0 {
                return Err(KoshaError::InvalidQuery(
                    "limit_per.max must be >= 1".into(),
                ));
            }
            let field = limit.field.trim();
            if field.is_empty() || field == "_id" || field == "_score" {
                return Err(KoshaError::InvalidQuery(format!(
                    "limit_per.field must name a stored keyword field, not {:?}",
                    limit.field
                )));
            }
            if self.collapse.is_some() {
                return Err(KoshaError::InvalidQuery(
                    "collapse and limit_per cannot be combined; collapse is limit_per with max 1"
                        .into(),
                ));
            }
        }
        if let Some(rank_by) = self.score_modifiers() {
            rank_by
                .compile(self.max_results, 0)
                .map_err(KoshaError::InvalidQuery)?;
            if !sort_is_by_score(&self.sort) {
                return Err(KoshaError::InvalidQuery(
                    "rank_by reorders by the modified score; it cannot be combined with a \
                     sort other than [_score desc] / [_score desc, _id asc]"
                        .into(),
                ));
            }
            // The window is the best hits by the query's own score. A
            // filter alone scores every document the same, so its "best"
            // window would be an arbitrary cut that drops correct results.
            if !self.has_lexical_query() && self.knn.is_none() {
                return Err(KoshaError::InvalidQuery(
                    "rank_by rescores the best hits of a query; it needs query_text, \
                     wildcard, match_phrase, fuzzy or knn, not a filter alone"
                        .into(),
                ));
            }
        }
        for (name, agg) in &self.aggs {
            agg.validate(name).map_err(KoshaError::InvalidQuery)?;
        }
        if let Some(ref knn) = self.knn {
            knn.validate().map_err(KoshaError::InvalidQuery)?;
        }
        let has_lexical = self.has_lexical_query();
        let has_knn = self.knn.is_some();
        match self.mode {
            Some(RetrievalMode::Hybrid) if !(has_lexical && has_knn) => {
                return Err(KoshaError::InvalidQuery(
                    "mode \"hybrid\" needs both a lexical query (query_text, wildcard, \
                     match_phrase or fuzzy) and knn"
                        .into(),
                ));
            }
            Some(RetrievalMode::Lexical) if has_knn => {
                return Err(KoshaError::InvalidQuery(
                    "mode \"lexical\" cannot have a knn clause".into(),
                ));
            }
            Some(RetrievalMode::Semantic) if !has_knn || has_lexical => {
                return Err(KoshaError::InvalidQuery(
                    "mode \"semantic\" needs knn and no lexical query".into(),
                ));
            }
            _ => {}
        }
        if let Some(ref rerank) = self.rerank {
            self.validate_rerank(rerank)?;
        }
        if let Some(ref rank) = self.rank {
            let Some(ref rrf) = rank.rrf else {
                return Err(KoshaError::InvalidQuery(
                    "rank needs a method; only \"rrf\" is supported".into(),
                ));
            };
            if !self.is_hybrid() {
                return Err(KoshaError::InvalidQuery(
                    "rank.rrf fuses a lexical query with knn; the request needs both \
                     (query_text, wildcard, match_phrase or fuzzy, plus knn)"
                        .into(),
                ));
            }
            if rrf.rank_constant == Some(0) {
                return Err(KoshaError::InvalidQuery(
                    "rank.rrf.rank_constant must be >= 1".into(),
                ));
            }
            if let Some(window) = rrf.rank_window_size {
                if window == 0 || window < self.max_results {
                    return Err(KoshaError::InvalidQuery(format!(
                        "rank.rrf.rank_window_size ({window}) must be >= 1 and >= \
                         max_results ({})",
                        self.max_results
                    )));
                }
            }
        }
        Ok(())
    }

    /// The compiled `rank_by` for this request, `"now"` resolved to the
    /// current time. `None` without `rank_by`; an invalid one is an error
    /// ([`Self::validate`] reports it first).
    pub fn compiled_rank_by(&self) -> Result<Option<CompiledRankBy>, KoshaError> {
        let Some(rank_by) = self.score_modifiers() else {
            return Ok(None);
        };
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        rank_by
            .compile(self.max_results, now_ms)
            .map(Some)
            .map_err(KoshaError::InvalidQuery)
    }

    /// How many hits each segment must hand back, best first by the
    /// query's own score, for the page to be right: `from + max_results`,
    /// widened to the rescore window under `rank_by` (0 stays 0: nothing
    /// is returned, so nothing is rescored).
    pub fn collect_depth(&self) -> usize {
        let page = self.from.saturating_add(self.max_results);
        match self.score_modifiers() {
            Some(rank_by) if page > 0 => page.max(rank_by.window(self.max_results)),
            _ => page,
        }
    }

    fn validate_rerank(&self, rerank: &RerankSpec) -> Result<(), KoshaError> {
        let bad = |msg: String| Err(KoshaError::InvalidQuery(msg));
        if rerank.provider.trim().is_empty() {
            return bad("rerank.provider must not be empty".into());
        }
        if rerank.field.trim().is_empty() {
            return bad("rerank.field must not be empty".into());
        }
        if rerank.model.as_deref().is_some_and(|m| m.trim().is_empty()) {
            return bad("rerank.model must not be empty when given".into());
        }
        let page_end = self.from.saturating_add(self.max_results);
        let top_n = self.rerank_top_n().unwrap_or(page_end);
        if top_n == 0 || top_n > MAX_RERANK_TOP_N {
            return bad(format!(
                "rerank.top_n ({top_n}) must be between 1 and {MAX_RERANK_TOP_N}"
            ));
        }
        if top_n < page_end {
            return bad(format!(
                "rerank.top_n ({top_n}) must be >= from + max_results ({page_end}): only \
                 reranked hits can be returned"
            ));
        }
        if let Some(timeout) = rerank.timeout_ms {
            if timeout == 0 || timeout > MAX_RERANK_TIMEOUT_MS {
                return bad(format!(
                    "rerank.timeout_ms ({timeout}) must be between 1 and {MAX_RERANK_TIMEOUT_MS}"
                ));
            }
        }
        if !self.sort.is_empty() || self.search_after.is_some() {
            return bad(
                "rerank orders hits by the reranker's score; it cannot be combined with \
                 sort or search_after (page with from/max_results)"
                    .into(),
            );
        }
        if self.rerank_query_text().is_none() {
            return bad(
                "rerank needs query text: set rerank.query, or use query_text, \
                 match_phrase or fuzzy"
                    .into(),
            );
        }
        if let Some(window) = self
            .rank
            .as_ref()
            .and_then(|r| r.rrf.as_ref())
            .and_then(|r| r.rank_window_size)
        {
            if window < top_n {
                return bad(format!(
                    "rerank.top_n ({top_n}) must be <= rank.rrf.rank_window_size ({window}): \
                     the fused list is only that long"
                ));
            }
        }
        Ok(())
    }

    /// The fixed weighted RRF default keeps offset pages in the same rerank window.
    pub fn rerank_top_n(&self) -> Option<usize> {
        let rerank = self.rerank.as_ref()?;
        Some(rerank.top_n.unwrap_or_else(|| {
            if self.multi_rrf().is_some() {
                DEFAULT_MULTI_RRF_RERANK_TOP_N
            } else {
                self.from.saturating_add(self.max_results)
            }
        }))
    }

    /// The text a reranker scores candidates against: `rerank.query`,
    /// else `query_text`, else the `match_phrase` phrase, else the `fuzzy`
    /// value.
    pub fn rerank_query_text(&self) -> Option<&str> {
        let rerank = self.rerank.as_ref()?;
        [
            rerank.query.as_deref(),
            Some(self.query_text.as_str()),
            self.match_phrase.as_ref().map(|p| p.phrase.as_str()),
            self.fuzzy.as_ref().map(|f| f.value.as_str()),
            self.match_bool_prefix.as_ref().map(|p| p.query.as_str()),
        ]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|t| !t.is_empty())
    }

    /// The query the searcher runs for a reranked request: the top
    /// `top_n` hits from offset 0, with the rerank field returned even if
    /// the source filter would drop it. `None` when the request does not
    /// rerank. Totals, aggregations and fusion are those of this query;
    /// for a hybrid request without an explicit `rank_window_size` the
    /// fused window defaults to `top_n` rather than `max_results`.
    pub fn first_stage_query(&self) -> Option<SearchQuery> {
        let rerank = self.rerank.as_ref()?;
        let top_n = self.rerank_top_n()?;
        let mut first = self.clone();
        first.rerank = None;
        first.from = 0;
        first.max_results = top_n;
        if let Some(ref mut includes) = first.source_includes {
            if !includes.contains(&rerank.field) {
                includes.push(rerank.field.clone());
            }
        }
        if let Some(ref mut excludes) = first.source_excludes {
            excludes.retain(|f| !field_pattern_matches(f, &rerank.field));
        }
        Some(first)
    }

    /// True when the request has a lexical retriever: query text, a
    /// wildcard, a phrase, fuzzy or match_bool_prefix. A filter alone is not one.
    pub fn has_lexical_query(&self) -> bool {
        !self.query_text.trim().is_empty()
            || self.wildcard.is_some()
            || self.match_phrase.is_some()
            || self.fuzzy.is_some()
            || self.match_bool_prefix.is_some()
            || self.composite_rank().is_some()
    }

    fn has_lexical_query_besides_rank(&self) -> bool {
        !self.query_text.trim().is_empty()
            || self.wildcard.is_some()
            || self.match_phrase.is_some()
            || self.fuzzy.is_some()
            || self.match_bool_prefix.is_some()
    }

    /// True when the request expands a last-token prefix against segment
    /// dictionaries (`match_bool_prefix`, or `match_phrase` with
    /// `last_as_prefix: true`) (#945).
    pub fn has_prefix_expansion(&self) -> bool {
        self.match_bool_prefix.is_some()
            || self
                .match_phrase
                .as_ref()
                .is_some_and(|mp| mp.last_as_prefix)
    }

    /// The parsed `fields` list, or `None` when `query_text` searches the
    /// combined index (no `fields`, or only `_all` unboosted). An invalid
    /// list is `None` too; [`Self::validate`] rejects it first.
    pub fn field_boosts(&self) -> Option<Vec<FieldBoost>> {
        if self.fields.is_empty() {
            return None;
        }
        let parsed = fields::parse_field_boosts(&self.fields).ok()?;
        if parsed.len() == 1 && parsed[0].is_all() && parsed[0].boost == 1.0 {
            return None;
        }
        Some(parsed)
    }

    /// True when the request has both a lexical retriever and `knn`: its
    /// two result lists are fused with Reciprocal Rank Fusion.
    pub fn is_hybrid(&self) -> bool {
        self.knn.is_some() && self.has_lexical_query()
    }

    /// The RRF parameters for a hybrid request (defaults filled in), or
    /// `None` when the request is not hybrid.
    pub fn rrf(&self) -> Option<RrfParams> {
        if !self.is_hybrid() {
            return None;
        }
        let spec = self.rank.as_ref().and_then(|r| r.rrf.as_ref());
        Some(RrfParams {
            rank_window_size: spec
                .and_then(|s| s.rank_window_size)
                .unwrap_or(self.max_results)
                .max(1),
            rank_constant: spec
                .and_then(|s| s.rank_constant)
                .unwrap_or(DEFAULT_RRF_RANK_CONSTANT)
                .max(1),
        })
    }

    /// True when the vector leg is the only thing that can produce a hit:
    /// `knn` with no lexical query (query text, wildcard, phrase, fuzzy).
    ///
    /// A top-level filter does not change that. It is a restriction, not a
    /// retriever ([`Self::has_lexical_query`]): it scopes the vector list
    /// exactly as `knn.filter` does, so `knn` plus a top-level filter and no
    /// lexical query returns the same neighbours, scores, `total_hits` and
    /// aggregations as the same filter in `knn.filter`.
    pub fn is_pure_knn(&self) -> bool {
        self.knn.is_some() && !self.has_lexical_query()
    }

    /// Whether a segment with this footer could contribute a hit, judged
    /// from its filter blooms and column stats ([`footer_may_match`]).
    ///
    /// The top-level filter always applies. `knn.filter` only rules a
    /// segment out when the vector leg is the sole source of hits; next to
    /// a text query, a segment can still contribute text hits whatever the
    /// kNN filter says.
    ///
    /// Segment pruning is decided twice per request, once when choosing
    /// what to fetch from S3 and once when scoring. Both ask this, so they
    /// cannot disagree about which segments are in play.
    pub fn segment_may_match_filters(&self, footer: &Footer) -> bool {
        self.filters_may_match(|filter| footer_may_match(filter, footer))
    }

    /// Whether [`Self::segment_may_match_filters`] rules this footer's
    /// segment out only through its column stats on a `range` (#702): its
    /// filter blooms alone would have kept it.
    pub fn segment_pruned_by_range(&self, footer: &Footer) -> bool {
        !self.segment_may_match_filters(footer)
            && self.filters_may_match(|filter| {
                segment_may_match(filter, footer.filter_blooms.as_ref())
            })
    }

    /// Whether a manifest entry's persisted `time_bounds` allows this query's
    /// range filters to match, without opening or fetching `footer.json` (#702).
    ///
    /// Also consults the entry's declared clustering-key bounds
    /// ([`ManifestEntry::key_bounds`], G3 phase A) through
    /// [`manifest_entry_may_match`], so every pre-footer check site prunes
    /// on the same predicate. An entry without either keeps the segment.
    pub fn manifest_entry_may_match_range(&self, time_field: &str, entry: &ManifestEntry) -> bool {
        if entry.time_bounds.is_none() && entry.key_bounds.is_none() {
            return true;
        }
        self.filters_may_match(|filter| manifest_entry_may_match(filter, time_field, entry))
    }

    /// True when `entry` is definitely ruled out by its manifest `time_bounds`
    /// before fetching or reading `footer.json` (#702).
    pub fn manifest_entry_pruned_by_range(&self, time_field: &str, entry: &ManifestEntry) -> bool {
        !self.manifest_entry_may_match_range(time_field, entry)
    }

    /// [`Self::manifest_entry_pruned_by_range`] on the entry's `time_bounds`
    /// alone (#702), ignoring its clustering-key bounds. The #702 rule that
    /// a pre-open prune switches BM25 to segment-level statistics
    /// (`KOSHA_RANGE_PRUNE_SKIPS_BM25_STATS`) keys on this, so key-bound
    /// prunes (G3) never change a ranking: their segments still count in
    /// namespace statistics.
    pub fn manifest_entry_pruned_by_time_bounds(
        &self,
        time_field: &str,
        entry: &ManifestEntry,
    ) -> bool {
        entry.time_bounds.is_some_and(|bounds| {
            !self.filters_may_match(|filter| {
                manifest_entry_may_match_range(filter, time_field, bounds)
            })
        })
    }

    fn filters_may_match(&self, may_match: impl Fn(&FilterClause) -> bool) -> bool {
        if let Some(ref filter) = self.filter {
            if !may_match(filter) {
                return false;
            }
        }
        if self.is_pure_knn() {
            if let Some(filter) = self.knn.as_ref().and_then(|knn| knn.filter.as_ref()) {
                if !may_match(filter) {
                    return false;
                }
            }
        }
        true
    }

    /// True when any filter is present that [`Self::segment_may_match_filters`]
    /// can prune on.
    pub fn has_prunable_filter(&self) -> bool {
        self.filter.is_some()
            || (self.is_pure_knn() && self.knn.as_ref().is_some_and(|k| k.filter.is_some()))
    }

    /// Whether answering needs a segment's filter columns (`filters.bin`):
    /// any filter, any aggregation, a collapse or `limit_per`, `rank_by`
    /// (its modifiers read the columns), or a sort on a stored field.
    pub fn needs_filter_columns(&self) -> bool {
        self.filter.is_some()
            || self.collapse.is_some()
            || self.limit_per.is_some()
            || self.score_modifiers().is_some()
            || self
                .composite_rank()
                .is_some_and(|c| c.filter_clauses().next().is_some())
            || self.knn.as_ref().is_some_and(|k| k.filter.is_some())
            || self.sparse_knn.is_some()
            || !self.aggs.is_empty()
            || self.sort.iter().any(|spec| {
                spec.geo_distance.is_some()
                    || spec
                        .fields
                        .keys()
                        .any(|field| field != "_score" && field != "_id")
            })
    }

    /// The filter-column names answering this query can read (#244): every
    /// field named by the filter, the kNN filter, a field sort, the
    /// collapse, `limit_per`, `rank_by` and the aggregations. Each `x.keyword`/`x.raw` name also
    /// adds its base `x`, because lookups fall back to it (see
    /// [`lookup_field`]). Empty when [`Self::needs_filter_columns`] is
    /// false. The query node hydrates only these columns of a columnar
    /// segment.
    pub fn filter_column_fields(&self) -> std::collections::BTreeSet<String> {
        let mut out = std::collections::BTreeSet::new();
        let mut add = |field: &str| {
            out.insert(field.to_string());
            let base = base_field_name(field);
            if base.len() != field.len() {
                out.insert(base.to_string());
            }
        };
        if let Some(filter) = &self.filter {
            filter.for_each_field(&mut add);
        }
        if let Some(filter) = self.knn.as_ref().and_then(|k| k.filter.as_ref()) {
            filter.for_each_field(&mut add);
        }
        // `sparse_knn` finds its candidates in the field's dimension terms.
        if let Some(sparse) = &self.sparse_knn {
            add(&sparse.field);
            if let Some(filter) = &sparse.filter {
                filter.for_each_field(&mut add);
            }
        }
        if let Some(composite) = self.composite_rank() {
            for (filter, _) in composite.filter_clauses() {
                filter.for_each_field(&mut add);
            }
        }
        if let Some(collapse) = &self.collapse {
            add(&collapse.field);
        }
        // `limit_per` groups hits by a field's value and `rank_by` reads
        // its modifiers' fields from the filter columns (#211, #212).
        if let Some(limit_per) = &self.limit_per {
            add(&limit_per.field);
        }
        if let Some(rank_by) = self.score_modifiers() {
            rank_by.fields().for_each(&mut add);
        }
        for spec in &self.sort {
            if let Some(ref geo) = spec.geo_distance {
                add(&geo.field);
            }
            for field in spec.fields.keys() {
                if field != "_score" && field != "_id" {
                    add(field);
                }
            }
        }
        // Walk aggregations and arbitrarily nested sub-aggregations recursively (#706).
        fn collect_agg_fields(agg: &Aggregation, add: &mut impl FnMut(&str)) {
            match agg {
                Aggregation::Terms { terms, .. } => add(&terms.field),
                Aggregation::Cardinality { cardinality } => add(&cardinality.field),
                Aggregation::Composite { composite, .. } => {
                    for source in &composite.sources {
                        for terms in source.source.values() {
                            add(&terms.terms.field);
                        }
                    }
                }
                Aggregation::Histogram { histogram, .. } => add(&histogram.field),
                Aggregation::DateHistogram { date_histogram, .. } => add(&date_histogram.field),
                Aggregation::Filters { filters, .. } => match &filters.filters {
                    AggFiltersSpec::Keyed(map) => {
                        for clause in map.values() {
                            clause.for_each_field(add);
                        }
                    }
                    AggFiltersSpec::Anonymous(list) => {
                        for clause in list {
                            clause.for_each_field(add);
                        }
                    }
                },
                Aggregation::Filter { filter, .. } => filter.for_each_field(add),
                // The sort keys are read from columns; `_source` comes from
                // the stored document, so a store-only field may be returned.
                Aggregation::TopHits { top_hits } => {
                    for sort in &top_hits.sort {
                        if sort.field != "_score" && sort.field != "_doc" {
                            add(&sort.field);
                        }
                    }
                }
                Aggregation::Nested { nested, .. } => {
                    for (container, _) in nested::container_splits(&nested.path) {
                        add(container);
                    }
                    // Nested sub-aggs read elements inside the container, not top-level columns.
                    return;
                }
                _ => {
                    if let Some((_, field)) = agg.metric() {
                        add(field);
                    }
                }
            }
            if let Some(subs) = agg.sub_aggregations() {
                for sub in subs.values() {
                    collect_agg_fields(sub, add);
                }
            }
        }
        for agg in self.aggs.values() {
            collect_agg_fields(agg, &mut add);
        }
        out
    }

    /// Reject a query that filters, sorts, aggregates or searches on a
    /// store-only field (#727): `indexed: false` fields have no postings,
    /// column or vector index, so it would quietly return nothing. An
    /// `Err` is a client error (HTTP 400).
    pub fn check_indexed(&self, analysis: &AnalysisConfig) -> Result<(), KoshaError> {
        if analysis.unindexed.is_empty() {
            return Ok(());
        }
        if let Some(field) = self
            .searched_fields()
            .iter()
            .find(|name| !name.is_empty() && !analysis.is_indexed(name))
        {
            return Err(unindexed_field_error(field));
        }
        if let Some(subqueries) = self.rrf_subqueries() {
            for subquery in subqueries {
                subquery.check_indexed(analysis)?;
            }
        }
        Ok(())
    }

    /// Reject a query that filters, sorts, aggregates or searches on a
    /// field some of `manifest`'s segments still hold store-only
    /// ([`Manifest::reindex_pending`], see [`reindex`]): those segments
    /// have no postings or column for it, so the answer would silently
    /// leave out their documents. An `Err` is
    /// [`KoshaError::ReindexPending`] (HTTP 409).
    pub fn check_reindex_pending(&self, manifest: &Manifest) -> Result<(), KoshaError> {
        if manifest.reindex_pending.is_empty() {
            return Ok(());
        }
        let names = self.searched_fields();
        reindex_pending_error(manifest, names.iter().map(String::as_str))?;
        if let Some(subqueries) = self.rrf_subqueries() {
            for subquery in subqueries {
                subquery.check_reindex_pending(manifest)?;
            }
        }
        Ok(())
    }

    /// Every field this query (not its RRF subqueries) reads postings,
    /// columns or vectors of: what [`Self::check_indexed`] and
    /// [`Self::check_reindex_pending`] check.
    fn searched_fields(&self) -> Vec<String> {
        let mut names: Vec<String> = self.filter_column_fields().into_iter().collect();
        let mut add = |field: &str| names.push(field.to_string());
        for filter in self
            .filter
            .iter()
            .chain(self.knn.as_ref().and_then(|k| k.filter.as_ref()))
        {
            filter.for_each_token_field(&mut add);
        }
        if let Ok(boosts) = fields::parse_field_boosts(&self.fields) {
            boosts.iter().for_each(|b| add(&b.field));
        }
        if let Some(ref phrase) = self.match_phrase {
            phrase.fields.iter().for_each(|f| add(f));
            add(&phrase.field);
        }
        if let Some(ref wildcard) = self.wildcard {
            add(&wildcard.field);
        }
        if let Some(ref fuzzy) = self.fuzzy {
            add(&fuzzy.field);
        }
        if let Some(ref knn) = self.knn {
            add(&knn.field);
        }
        if let Some(composite) = self.composite_rank() {
            for (bm25, _) in composite.bm25_clauses() {
                add(&bm25.field);
            }
            for (filter, _) in composite.filter_clauses() {
                filter.for_each_token_field(&mut add);
            }
        }
        names
    }

    /// Whether `field` should be returned with a hit, per
    /// `source_includes` / `source_excludes`.
    /// A pattern may use `*` for any run of characters, as OpenSearch
    /// `_source` filters do.
    pub fn returns_field(&self, field: &str) -> bool {
        self.source_includes
            .as_ref()
            .is_none_or(|wanted| wanted.iter().any(|p| field_pattern_matches(p, field)))
            && !self
                .source_excludes
                .as_ref()
                .is_some_and(|unwanted| unwanted.iter().any(|p| field_pattern_matches(p, field)))
    }
}

/// Combine an optional request filter with a mandatory document-level security
/// (DLS) filter using logical AND (`bool.must`) (#991).
pub fn merge_mandatory_filter(
    existing: Option<FilterClause>,
    mandatory: FilterClause,
) -> FilterClause {
    match existing {
        None => mandatory,
        Some(existing) => FilterClause::Bool {
            bool: BoolFilter {
                must: vec![existing, mandatory],
                must_not: Vec::new(),
                should: Vec::new(),
                minimum_should_match: 0,
            },
        },
    }
}

/// Whether `field` (or its base field when `.keyword`/`.raw` is used) is
/// barred by a principal's field-level security (FLS) `excluded_fields` list (#991).
pub fn field_is_excluded(field: &str, excluded: &[String]) -> bool {
    let base = base_field_name(field);
    excluded.iter().any(|pat| {
        field_pattern_matches(pat, field)
            || field_pattern_matches(pat, base)
            || field_pattern_matches(base_field_name(pat), base)
    })
}

fn agg_references_excluded_field(agg: &Aggregation, excluded: &[String]) -> Option<String> {
    let filter_fields = |clause: &FilterClause| -> Option<String> {
        let mut hit = None;
        clause.for_each_field(&mut |f: &str| {
            if hit.is_none() && field_is_excluded(f, excluded) {
                hit = Some(f.to_string());
            }
        });
        hit
    };
    let direct: Vec<&str> = match agg {
        Aggregation::Terms { terms, .. } => vec![terms.field.as_str()],
        Aggregation::Cardinality { cardinality } => vec![cardinality.field.as_str()],
        Aggregation::Composite { composite, .. } => composite
            .sources
            .iter()
            .flat_map(|s| s.source.values().map(|t| t.terms.field.as_str()))
            .collect(),
        Aggregation::Min { min } => vec![min.field.as_str()],
        Aggregation::Max { max } => vec![max.field.as_str()],
        Aggregation::Sum { sum } => vec![sum.field.as_str()],
        Aggregation::Avg { avg } => vec![avg.field.as_str()],
        Aggregation::ValueCount { value_count } => vec![value_count.field.as_str()],
        Aggregation::Percentiles { percentiles } => vec![percentiles.field.as_str()],
        Aggregation::Stats { stats } => vec![stats.field.as_str()],
        Aggregation::ExtendedStats { extended_stats } => vec![extended_stats.field.as_str()],
        Aggregation::Histogram { histogram, .. } => vec![histogram.field.as_str()],
        Aggregation::DateHistogram { date_histogram, .. } => vec![date_histogram.field.as_str()],
        Aggregation::Nested { nested, .. } => vec![nested.path.as_str()],
        Aggregation::Filter { filter, .. } => {
            if let Some(hit) = filter_fields(filter) {
                return Some(hit);
            }
            Vec::new()
        }
        Aggregation::Filters { filters, .. } => {
            let clauses: Vec<&FilterClause> = match &filters.filters {
                AggFiltersSpec::Keyed(map) => map.values().collect(),
                AggFiltersSpec::Anonymous(list) => list.iter().collect(),
            };
            if let Some(hit) = clauses.into_iter().find_map(filter_fields) {
                return Some(hit);
            }
            Vec::new()
        }
        Aggregation::TopHits { top_hits } => top_hits
            .sort
            .iter()
            .map(|s| s.field.as_str())
            .filter(|f| *f != "_score" && *f != "_doc")
            .collect(),
        Aggregation::ReverseNested { .. } => Vec::new(),
    };
    if let Some(hit) = direct.into_iter().find(|f| field_is_excluded(f, excluded)) {
        return Some(hit.to_string());
    }
    if let Some(subs) = agg.sub_aggregations() {
        for sub in subs.values() {
            if let Some(hit) = agg_references_excluded_field(sub, excluded) {
                return Some(hit);
            }
        }
    }
    None
}

impl SearchQuery {
    /// Enforce document-level security (`mandatory_filter`) and field-level
    /// security (`excluded_fields`) on this search query (#991).
    ///
    /// Must be called BEFORE caching (`canonical_query_for_cache`) and before
    /// execution so results for restricted callers cannot bypass filters, leak
    /// excluded fields via `_source`/highlights/aggregations/sort/collapse, or
    /// collide in the result cache with unrestricted callers.
    pub fn apply_dls_fls(
        &mut self,
        mandatory_filter: Option<&FilterClause>,
        excluded_fields: Option<&[String]>,
    ) -> Result<(), String> {
        if let Some(excluded) = excluded_fields.filter(|e| !e.is_empty()) {
            let check_filter = |f: &FilterClause| -> Result<(), String> {
                let mut forbidden: Option<String> = None;
                f.for_each_field(&mut |field| {
                    if forbidden.is_none() && field_is_excluded(field, excluded) {
                        forbidden = Some(field.to_string());
                    }
                });
                f.for_each_token_field(&mut |field| {
                    if forbidden.is_none() && field_is_excluded(field, excluded) {
                        forbidden = Some(field.to_string());
                    }
                });
                if let Some(field) = forbidden {
                    return Err(format!("filter references excluded field '{field}'"));
                }
                Ok(())
            };
            if let Some(ref f) = self.filter {
                check_filter(f)?;
            }
            if let Some(RankBy::Fusion(ref fusion)) = self.rank_by {
                for sub in &fusion.rrf.queries {
                    if let Some(ref f) = sub.filter {
                        check_filter(f)?;
                    }
                    if let Some(ref knn) = sub.knn {
                        if field_is_excluded(&knn.field, excluded) {
                            return Err(format!(
                                "knn subquery references excluded field '{}'",
                                knn.field
                            ));
                        }
                    }
                    for field in &sub.fields {
                        let base = field.split('^').next().unwrap_or(field);
                        if field_is_excluded(base, excluded) {
                            return Err(format!("subquery references excluded field '{base}'"));
                        }
                    }
                }
            }
            for field in &self.fields {
                let base = field.split('^').next().unwrap_or(field);
                if field_is_excluded(base, excluded) {
                    return Err(format!("query references excluded field '{base}'"));
                }
            }
            if let Some(ref knn) = self.knn {
                if field_is_excluded(&knn.field, excluded) {
                    return Err(format!("knn references excluded field '{}'", knn.field));
                }
            }
            if let Some(ref sparse) = self.sparse_knn {
                if field_is_excluded(&sparse.field, excluded) {
                    return Err(format!(
                        "sparse_knn references excluded field '{}'",
                        sparse.field
                    ));
                }
            }
            if let Some(ref rerank) = self.rerank {
                if field_is_excluded(&rerank.field, excluded) {
                    return Err(format!(
                        "rerank references excluded field '{}'",
                        rerank.field
                    ));
                }
            }
            for agg in self.aggs.values() {
                if let Some(field) = agg_references_excluded_field(agg, excluded) {
                    return Err(format!("aggregation references excluded field '{field}'"));
                }
            }
            if let Some(ref c) = self.collapse {
                if field_is_excluded(&c.field, excluded) {
                    return Err(format!("collapse references excluded field '{}'", c.field));
                }
            }
            if let Some(ref lp) = self.limit_per {
                if field_is_excluded(&lp.field, excluded) {
                    return Err(format!(
                        "limit_per references excluded field '{}'",
                        lp.field
                    ));
                }
            }
            for spec in &self.sort {
                for field in spec.fields.keys() {
                    if field != "_score" && field != "_id" && field_is_excluded(field, excluded) {
                        return Err(format!("sort references excluded field '{field}'"));
                    }
                }
                if let Some(ref geo) = spec.geo_distance {
                    if field_is_excluded(&geo.field, excluded) {
                        return Err(format!(
                            "geo_distance sort references excluded field '{}'",
                            geo.field
                        ));
                    }
                }
            }
            // `top_hits` returns stored documents too: they hide the same
            // fields a hit's `_source` does.
            fn hide_in_top_hits(agg: &mut Aggregation, excluded: &[String]) {
                if let Aggregation::TopHits { top_hits } = agg {
                    for field in excluded {
                        if !top_hits.source.excludes.iter().any(|e| e == field) {
                            top_hits.source.excludes.push(field.clone());
                        }
                    }
                }
                let subs = match agg {
                    Aggregation::Terms { aggs, .. }
                    | Aggregation::Composite { aggs, .. }
                    | Aggregation::Histogram { aggs, .. }
                    | Aggregation::DateHistogram { aggs, .. }
                    | Aggregation::Filters { aggs, .. }
                    | Aggregation::Filter { aggs, .. }
                    | Aggregation::ReverseNested { aggs, .. }
                    | Aggregation::Nested { aggs, .. } => aggs.as_mut(),
                    _ => None,
                };
                for sub in subs.into_iter().flat_map(|s| s.values_mut()) {
                    hide_in_top_hits(sub, excluded);
                }
            }
            for agg in self.aggs.values_mut() {
                hide_in_top_hits(agg, excluded);
            }
            let target = self.source_excludes.get_or_insert_with(Vec::new);
            for field in excluded {
                if !target.iter().any(|existing| existing == field) {
                    target.push(field.clone());
                }
            }
            if let Some(ref mut hl) = self.highlight {
                hl.fields.retain(|f| !field_is_excluded(&f.name, excluded));
            }
        }
        if let Some(mandatory) = mandatory_filter {
            self.filter = Some(merge_mandatory_filter(
                self.filter.take(),
                mandatory.clone(),
            ));
            if let Some(RankBy::Fusion(ref mut fusion)) = self.rank_by {
                for sub in &mut fusion.rrf.queries {
                    sub.filter = Some(merge_mandatory_filter(sub.filter.take(), mandatory.clone()));
                }
            }
        }
        Ok(())
    }
}

/// Whether `field` matches a `_source` pattern, where `*` matches any run
/// of characters.
pub fn field_pattern_matches(pattern: &str, field: &str) -> bool {
    let Some((first, rest)) = pattern.split_once('*') else {
        return pattern == field;
    };
    let Some(mut tail) = field.strip_prefix(first) else {
        return false;
    };
    let mut parts: Vec<&str> = rest.split('*').collect();
    let last = parts.pop().unwrap_or("");
    for part in parts {
        match tail.find(part) {
            Some(at) => tail = &tail[at + part.len()..],
            None => return false,
        }
    }
    tail.len() >= last.len() && tail.ends_with(last)
}

#[cfg(test)]
mod sidecar_data_file_tests {
    use super::sidecar_data_file as data;

    #[test]
    fn index_sidecars_name_their_data_file() {
        assert_eq!(data("doc_store.offsets").as_deref(), Some("doc_store.bin"));
        assert_eq!(data("vector.offsets").as_deref(), Some("vector.idx"));
        assert_eq!(data("vector.3.offsets").as_deref(), Some("vector.3.idx"));
        for other in [
            "doc_store.bin",
            "vector.idx",
            "vector.x.offsets",
            "inverted.idx",
            "footer.json",
            "filters.offsets",
        ] {
            assert_eq!(data(other), None, "{other}");
        }
    }
}

#[cfg(test)]
mod field_pattern_tests {
    use super::field_pattern_matches as m;

    #[test]
    fn source_patterns_match_wildcards() {
        assert!(m("title", "title"));
        assert!(!m("title", "title.keyword"));
        assert!(m("meta.*", "meta.author"));
        assert!(!m("meta.*", "metadata"));
        assert!(m("*_at", "created_at"));
        assert!(m("a*b*c", "aXbYc"));
        assert!(!m("a*b*c", "aXcYb"));
        assert!(!m("ab*ba", "aba"));
        assert!(m("*", "anything"));
    }
}

/// True when `sort` orders by score, best first (ties by `_id`): no sort,
/// `[_score desc]` or `[_score desc, _id asc]`.
pub fn sort_is_by_score(sort: &[SortSpec]) -> bool {
    if sort.iter().any(|spec| spec.geo_distance.is_some()) {
        return false;
    }
    let keys: Vec<(&str, &str)> = sort
        .iter()
        .flat_map(|spec| spec.fields.iter())
        .map(|(field, order)| (field.as_str(), order.order.as_str()))
        .collect();
    matches!(
        keys.as_slice(),
        [] | [("_score", "desc")] | [("_score", "desc"), ("_id", "asc")]
    )
}

/// See `SearchQuery.operator`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum QueryOperator {
    And,
    Or,
}
fn default_max_results() -> usize {
    10
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScoredDocument {
    pub doc_id: DocumentId,
    pub score: f64,
    pub fields: Vec<Field>,
    /// Legacy single-field highlight fragments: set only for a request
    /// that used the legacy `{"highlight": {"field": ...}}` form.
    /// Deprecated: request `highlight.fields` and read `highlight` instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub highlights: Option<Vec<String>>,
    /// Highlight fragments keyed by field name, ES-shaped
    /// (`"highlight": {"title": ["..."], "body": ["..."]}`), for a request
    /// that used `highlight.fields`. A requested field the hit lacks, or
    /// that is not a text field, is left out; no matching field at all
    /// leaves the map unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub highlight: Option<std::collections::BTreeMap<String, Vec<String>>>,
    /// Hybrid (RRF) requests only: where this hit ranked in each
    /// retriever's list. `score` is then the fused RRF score.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rank_details: Option<RankDetails>,
    /// Reranked requests only: the first-stage score (the RRF score for a
    /// hybrid request) before reranking. Set on every hit of a reranked
    /// request, including when the rerank degraded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fused_score: Option<f64>,
    /// Reranked requests only: the provider's relevance score. `score`
    /// equals it. Absent when the rerank degraded (`score` is then the
    /// first-stage score).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerank_score: Option<f64>,
    /// Values this hit sorted by, in `SearchQuery::sort` order (#944).
    /// Set whenever `SearchQuery::sort` is non-empty; for `_geo_distance`,
    /// holds the numeric distance in the requested `unit` (or `null` if the
    /// hit lacks the field).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sort: Option<Vec<serde_json::Value>>,
    /// Raw vector distance for kNN hits (#815): squared L2 distance `d²` for
    /// `euclidean_squared`, `1 - cos` for `cosine`, `-dot` for `dot_product`.
    /// Omitted on non-kNN hits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distance: Option<f64>,
}

/// Whether `SearchResult.total_hits` is the exact match count or a capped
/// lower bound (OpenSearch/Elasticsearch `hits.total.relation` naming).
/// See `SearchQuery.exact_total_hits`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TotalHitsRelation {
    Eq,
    Gte,
}
fn default_total_hits_relation() -> TotalHitsRelation {
    TotalHitsRelation::Eq
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResult {
    pub results: Vec<ScoredDocument>,
    pub total_hits: usize,
    #[serde(default = "default_total_hits_relation")]
    pub total_hits_relation: TotalHitsRelation,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aggregations: Option<AggregationResults>,
    /// `None` for a non-kNN query (the concept doesn't apply). For a kNN
    /// query, the number of segments whose vector index search failed and
    /// silently contributed zero candidates for this request — `Some(0)`
    /// means every segment searched cleanly. A page that "succeeded" (200,
    /// non-empty `results`) can still be missing whatever the failed
    /// segment(s) would have contributed; this is the only client-visible
    /// signal of that. Was previously an `eprintln!` on the server only
    /// (kosha-query's `score_segment`) — invisible to callers, so a
    /// benchmark harness checking only HTTP status/latency could not have
    /// told a degraded response from a healthy one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub knn_degraded_segments: Option<u32>,
    /// `None` when the request did not ask for a rerank. `Some(true)` when
    /// the provider timed out or failed and the hits are in first-stage
    /// order instead; `Some(false)` when the rerank applied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerank_degraded: Option<bool>,
    /// Why the rerank degraded (`"timeout after 500 ms"`, a provider
    /// error). Never contains credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerank_degraded_reason: Option<String>,
    /// How a kNN query that carries a filter searched (#252): `"ann"` when
    /// every segment probed its vector postings, `"exact"` when every
    /// segment scored each filter-passing document's vector (recall 1.0
    /// over the filtered set), `"mixed"` when some did each. `None` for a
    /// query without kNN; `"ann"` for an unfiltered kNN.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub knn_mode: Option<String>,
    /// For a filtered kNN query, how many documents passed the filter (and
    /// were not deleted) across the segments searched — the set kNN chose
    /// from. `None` when the query has no kNN or no filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub knn_filtered_candidates: Option<u64>,
    /// Acknowledged-but-unindexed documents this search scored
    /// exhaustively (#255): the namespace's unindexed tail under
    /// `consistency: "strong"`, `0` under `"eventual"` or when everything
    /// was already indexed.
    #[serde(default)]
    pub exhaustive_search_count: u64,
    /// Set when a `consistency: "strong"` search was answered as
    /// `"eventual"` instead (#255): the writer is ahead of every manifest
    /// this node can read, because a publication is in progress or
    /// failing, so its unindexed tail cannot be combined with any of them.
    /// Says why. Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consistency_fallback: Option<String>,
    /// Set on prefix-expanding queries (`match_bool_prefix`, or `match_phrase`
    /// with `last_as_prefix: true`) (#945): `Some(true)` when at least one
    /// segment capped prefix term expansion at `max_expansions`, `Some(false)`
    /// when every matching dictionary term was scored. Absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix_expansions_truncated: Option<bool>,
}

// ─── Indexing types ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexRequest {
    pub namespace: NamespaceId,
    pub documents: Vec<Document>,
    /// Write each document only if this holds against the latest committed
    /// version of it (#729); failing documents are skipped and reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<WriteCondition>,
    /// Skip the unindexed-backlog 429 (#819) for bulk loaders that accept
    /// eventual consistency; body-size and storage limits still apply.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub disable_backpressure: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexResponse {
    /// Opt-in lower-bound token for native local unsharded writes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_token: Option<snapshot::ReadToken>,
    pub indexed_count: usize,
    pub namespace: NamespaceId,
    /// Per document, in request order, when the request had a `condition`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub results: Option<Vec<WriteItemResult>>,
}

/// One document's outcome under a conditional write or delete (#729, #948).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteItemResult {
    pub id: String,
    /// `applied`, `skipped`, or `unchanged` (idempotent retry at the same version).
    pub status: String,
}

/// Decision for one document under a conditional write or delete (#729, #948).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteDecision {
    Applied,
    Skipped,
    Unchanged,
}

impl WriteDecision {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Skipped => "skipped",
            Self::Unchanged => "unchanged",
        }
    }
}

/// Compare two condition values using Kosha's conditional-write ordering:
/// exact `i128` integers first (so nanosecond versions do not lose precision),
/// then finite `f64` numbers, else raw string order.
pub fn compare_condition_values(old: &str, new: &str) -> Option<std::cmp::Ordering> {
    let (a, b) = (old.trim(), new.trim());
    match (a.parse::<i128>(), b.parse::<i128>()) {
        (Ok(a), Ok(b)) => Some(a.cmp(&b)),
        _ => match (a.parse::<f64>(), b.parse::<f64>()) {
            (Ok(a), Ok(b)) => a.partial_cmp(&b),
            _ => Some(old.cmp(new)),
        },
    }
}

/// Whether `order` satisfies `op` (`stored op incoming`).
pub fn condition_op_holds(op: ConditionOp, order: Option<std::cmp::Ordering>) -> bool {
    use std::cmp::Ordering::{Equal, Less};
    matches!(
        (op, order),
        (ConditionOp::Lt, Some(Less))
            | (ConditionOp::Lte, Some(Less | Equal))
            | (ConditionOp::Eq, Some(Equal))
    )
}

/// Merge a partial patch into a stored document's fields (same semantics as
/// `POST /replace`): matching field names replace in place; new names append.
pub fn merge_document_fields(mut base: Vec<Field>, patch: Vec<Field>) -> Vec<Field> {
    for field in patch {
        if let Some(existing) = base
            .iter_mut()
            .find(|candidate| candidate.name == field.name)
        {
            *existing = field;
        } else {
            base.push(field);
        }
    }
    base
}

/// Remove every field listed in `remove_fields` from `base`, then merge `patch`
/// into the remaining fields (#983).
pub fn merge_document_fields_with_removals(
    mut base: Vec<Field>,
    patch: Vec<Field>,
    remove_fields: &[String],
) -> Vec<Field> {
    if !remove_fields.is_empty() {
        base.retain(|candidate| !remove_fields.iter().any(|r| r == &candidate.name));
    }
    merge_document_fields(base, patch)
}

fn parse_vector_f32(raw: &str) -> Option<Vec<f32>> {
    serde_json::from_str::<Vec<f32>>(raw).ok()
}

fn field_values_equal(a: &Field, b: &Field) -> bool {
    if a.name != b.name || a.field_type != b.field_type {
        return false;
    }
    if a.value == b.value {
        return true;
    }
    if a.field_type == FieldType::Vector {
        if let (Some(va), Some(vb)) = (parse_vector_f32(&a.value), parse_vector_f32(&b.value)) {
            return va.len() == vb.len()
                && va
                    .iter()
                    .zip(vb.iter())
                    .all(|(x, y)| x.to_bits() == y.to_bits() || (*x - *y).abs() <= 1e-6);
        }
    }
    false
}

/// Whether two documents hold the same fields regardless of field ordering
/// (used for conditional-write retry detection, #948).
pub fn fields_equal(a: &[Field], b: &[Field]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    fn field_sort_key(f: &Field) -> (&str, u8, &str) {
        let ty = match f.field_type {
            FieldType::Text => 0u8,
            FieldType::Keyword => 1,
            FieldType::Integer => 2,
            FieldType::Float => 3,
            FieldType::Date => 4,
            FieldType::Boolean => 5,
            FieldType::Vector => 6,
            FieldType::GeoPoint => 7,
            FieldType::SparseVector => 8,
            FieldType::Uuid => 9,
            FieldType::Uint => 10,
            FieldType::Bytes => 11,
        };
        (f.name.as_str(), ty, f.value.as_str())
    }
    let mut sa: Vec<&Field> = a.iter().collect();
    let mut sb: Vec<&Field> = b.iter().collect();
    sa.sort_by(|x, y| field_sort_key(x).cmp(&field_sort_key(y)));
    sb.sort_by(|x, y| field_sort_key(x).cmp(&field_sort_key(y)));
    sa.iter()
        .zip(sb.iter())
        .all(|(x, y)| field_values_equal(x, y))
}

fn last_field_value<'a>(fields: &'a [Field], name: &str) -> Option<&'a str> {
    fields
        .iter()
        .rev()
        .find(|f| f.name == name)
        .map(|f| f.value.as_str())
}

/// A conditional write (#729): `{"field": "version", "op": "lt", "ref":
/// "new"}` writes a document when its latest committed version's `field`
/// is `op` the incoming document's (`lt`: strictly older), and
/// `{"not_exists": true}` only when no live document has its id. A
/// document with no live version is always written under a comparison;
/// one whose stored or incoming value is missing is skipped. Values
/// compare as numbers when both parse as numbers, else as strings.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriteCondition {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op: Option<ConditionOp>,
    #[serde(default, rename = "ref", skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub not_exists: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConditionOp {
    Lt,
    Lte,
    Eq,
}

impl WriteCondition {
    pub fn validate(&self) -> Result<(), String> {
        if self.not_exists {
            if self.field.is_some() || self.op.is_some() || self.reference.is_some() {
                return Err("condition: not_exists takes no field, op or ref".into());
            }
            return Ok(());
        }
        if self.field.as_deref().is_none_or(|f| f.trim().is_empty()) || self.op.is_none() {
            return Err(
                "condition needs {\"field\", \"op\": lt|lte|eq, \"ref\": \"new\"} or \
                 {\"not_exists\": true}"
                    .into(),
            );
        }
        match self.reference.as_deref() {
            None | Some("new") => Ok(()),
            Some(other) => Err(format!("condition: ref must be \"new\", got {other:?}")),
        }
    }

    /// Validate this condition for a version-checked `POST /delete` (#948).
    /// Deletes require a comparison (`lt` / `lte` / `eq`), never `not_exists`.
    pub fn validate_for_delete(&self) -> Result<(&str, ConditionOp), String> {
        self.validate()?;
        if self.not_exists {
            return Err(
                "delete condition does not support not_exists; use {\"field\", \"op\": lt|lte|eq, \"ref\": \"new\"}"
                    .into(),
            );
        }
        let field = self
            .field
            .as_deref()
            .filter(|f| !f.trim().is_empty())
            .ok_or_else(|| "delete condition needs a non-empty field".to_string())?;
        let op = self
            .op
            .ok_or_else(|| "delete condition needs op: lt|lte|eq".to_string())?;
        Ok((field, op))
    }

    /// Whether `new` may be written over `existing`, the latest committed
    /// fields of its id (`None`: no live document).
    pub fn holds(&self, existing: Option<&[Field]>, new: &[Field]) -> bool {
        let Some(existing) = existing else {
            return true;
        };
        if self.not_exists {
            return false;
        }
        let (Some(field), Some(op)) = (self.field.as_deref(), self.op) else {
            return false;
        };
        let (Some(old), Some(new)) = (
            last_field_value(existing, field),
            last_field_value(new, field),
        ) else {
            return false;
        };
        condition_op_holds(op, compare_condition_values(old, new))
    }

    /// Whether `new` may resurrect an id that currently holds a
    /// [`VersionedTombstone`] (no live document, #948).
    pub fn holds_against_tombstone(&self, tombstone: &VersionedTombstone, new: &[Field]) -> bool {
        if self.not_exists {
            return true;
        }
        let (Some(field), Some(op)) = (self.field.as_deref(), self.op) else {
            return false;
        };
        if tombstone.field != field {
            return true;
        }
        let Some(incoming) = last_field_value(new, field) else {
            return false;
        };
        condition_op_holds(op, compare_condition_values(&tombstone.version, incoming))
    }

    /// Evaluate a conditional upsert or partial replace against both live
    /// fields and any [`VersionedTombstone`] (#729, #948).
    ///
    /// Returns [`WriteDecision::Unchanged`] when an `lt` write retries at the
    /// exact same version and produces identical fields to the stored live
    /// document.
    pub fn eval_upsert(
        &self,
        live_fields: Option<&[Field]>,
        tombstone: Option<&VersionedTombstone>,
        incoming: &[Field],
        replace: bool,
    ) -> WriteDecision {
        if self.not_exists {
            return if live_fields.is_some() {
                WriteDecision::Skipped
            } else {
                WriteDecision::Applied
            };
        }
        let (Some(field), Some(op)) = (self.field.as_deref(), self.op) else {
            return WriteDecision::Skipped;
        };
        if let Some(existing) = live_fields {
            let (Some(old), Some(new_val)) = (
                last_field_value(existing, field),
                last_field_value(incoming, field),
            ) else {
                return WriteDecision::Skipped;
            };
            let order = compare_condition_values(old, new_val);
            if condition_op_holds(op, order) {
                return WriteDecision::Applied;
            }
            if op == ConditionOp::Lt && order == Some(std::cmp::Ordering::Equal) {
                let identical = if replace {
                    fields_equal(
                        existing,
                        &merge_document_fields(existing.to_vec(), incoming.to_vec()),
                    )
                } else {
                    fields_equal(existing, incoming)
                };
                return if identical {
                    WriteDecision::Unchanged
                } else {
                    WriteDecision::Skipped
                };
            }
            return WriteDecision::Skipped;
        }
        if let Some(tomb) = tombstone {
            return if self.holds_against_tombstone(tomb, incoming) {
                WriteDecision::Applied
            } else {
                WriteDecision::Skipped
            };
        }
        WriteDecision::Applied
    }

    /// Evaluate a version-checked delete against the current live fields or
    /// [`VersionedTombstone`] for an id (#948).
    pub fn eval_delete(
        &self,
        live_fields: Option<&[Field]>,
        tombstone: Option<&VersionedTombstone>,
        incoming_version: &str,
    ) -> WriteDecision {
        let (Some(field), Some(op)) = (self.field.as_deref(), self.op) else {
            return WriteDecision::Skipped;
        };
        if let Some(existing) = live_fields {
            let Some(old) = last_field_value(existing, field) else {
                return WriteDecision::Skipped;
            };
            let order = compare_condition_values(old, incoming_version);
            return if condition_op_holds(op, order) {
                WriteDecision::Applied
            } else {
                WriteDecision::Skipped
            };
        }
        if let Some(tomb) = tombstone {
            if tomb.field == field {
                let order = compare_condition_values(&tomb.version, incoming_version);
                if order == Some(std::cmp::Ordering::Equal) {
                    return WriteDecision::Unchanged;
                }
                return if condition_op_holds(op, order) {
                    WriteDecision::Applied
                } else {
                    WriteDecision::Skipped
                };
            }
        }
        WriteDecision::Applied
    }
}

// ─── Errors ────────────────────────────────────────────────────────────────

#[derive(Debug)]
pub enum KoshaError {
    NamespaceNotFound(NamespaceId),
    /// An explicit create named a namespace that already exists. Maps to
    /// HTTP 409.
    NamespaceExists(NamespaceId),
    ManifestConflict {
        namespace: NamespaceId,
        expected: u64,
        actual: Option<u64>,
    },
    SegmentNotFound(SegmentId),
    Io(std::io::Error),
    Serde(serde_json::Error),
    NotFound(String),
    InvalidFilter(String),
    /// A segment's sidecar index (e.g. `doc_store.offsets`) exists but fails
    /// a sanity check (bad header, doc-count mismatch, truncated file).
    /// Callers should treat this as a signal to fall back to the legacy
    /// full-parse path for that component, not as a fatal error for the
    /// whole segment.
    CorruptSegment(String),
    /// The server is shedding load: admitting this request would push live
    /// segment memory past the configured watermark and it did not free up
    /// within the admission timeout (see `kosha_query::MemoryLedger`).
    /// Transient by construction: maps to HTTP 429 `overloaded` with
    /// `retryable: true` and `Retry-After`, and clients should retry then.
    Overloaded(String),
    /// The control store (Postgres) could not be reached or returned an
    /// error. Says nothing about whether a namespace or manifest exists —
    /// callers that can (query replicas) keep serving their last-known-good
    /// manifest instead of failing (DESIGN.md §17).
    ControlPlane(String),
    /// A manifest CAS hit a database error before it attempted to commit.
    ManifestCommitNotAttempted(String),
    /// The request itself is malformed or out of range (e.g. BM25 `b`
    /// outside `[0, 1]`). A client error: maps to HTTP 400.
    InvalidQuery(String),
    /// This writer no longer owns the namespace (#254): another writer
    /// holds its writer lease under a newer fencing token. Nothing was
    /// published. The fenced writer stops accepting writes for the
    /// namespace. Maps to HTTP 503 with `Retry-After`, so a client retries
    /// against whichever pod owns the namespace now.
    Fenced {
        namespace: NamespaceId,
        /// The token this writer presented (0: it held none).
        token: u64,
        /// The lease's current token (0: unknown).
        current: u64,
    },
    /// The object store failed transiently: a 5xx or throttling answer
    /// (`503 SlowDown`, `500 InternalError`), a timeout, or a connection
    /// that failed or dropped mid-body — after the SDK's own retries.
    /// Classified where the S3 SDK error is still typed
    /// (`s3_storage::s3_error`), never from message text. The identical
    /// request may succeed later: maps to HTTP 503 `unavailable` with
    /// `details.reason: "object_store"`, `retryable: true` and
    /// `Retry-After`. A permanent store answer (403, 400, a missing key)
    /// stays [`KoshaError::NotFound`] or [`KoshaError::Io`].
    StorageUnavailable {
        message: String,
        /// Whether the failed request may have taken effect in the store:
        /// a put that timed out, lost its connection mid-request or got a
        /// 5xx other than 503 after sending its body. `false` when the
        /// store refused it before acting (429, `503 SlowDown`, throttling
        /// codes) or it was never sent. Write routes report it as
        /// `details.outcome` (`not_applied` / `unknown`).
        maybe_applied: bool,
    },
    /// The segment or request requires a compile-time Cargo feature (such as
    /// `cjk` for Lindera Chinese/Japanese/Korean tokenizers, #814) that is not
    /// enabled in this binary. Surfaces loudly (HTTP 501 `not_implemented`).
    UnsupportedFeature(String),
    /// The request filters, sorts, aggregates or searches on a field whose
    /// indexing was enabled after some of the namespace's segments were
    /// written, and `segments` of them still hold it store-only
    /// ([`Manifest::reindex_pending`]): answering would silently leave out
    /// their documents. Clears once compaction has rewritten them (`POST
    /// /v1/namespaces/{ns}/reindex` starts that now). Maps to HTTP 409
    /// `field_reindex_pending`, not retryable: the wait is minutes to
    /// hours, not a backoff.
    ReindexPending {
        field: String,
        segments: usize,
    },
}

impl std::fmt::Display for KoshaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ManifestConflict { namespace, expected, actual } => write!(f,
                "manifest conflict for {}: expected version {expected}, actual {actual:?}; stale writer must reload before publishing", namespace.0),
            Self::NamespaceNotFound(id) => write!(f, "namespace not found: {}", id.0),
            Self::NamespaceExists(id) => write!(f, "namespace already exists: {}", id.0),
            Self::SegmentNotFound(id) => write!(f, "segment not found: {}", id.0),
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Serde(e) => write!(f, "serialization error: {e}"),
            Self::NotFound(msg) => write!(f, "{msg}"),
            Self::InvalidFilter(msg) => write!(f, "invalid filter: {msg}"),
            Self::CorruptSegment(msg) => write!(f, "corrupt segment data: {msg}"),
            Self::Overloaded(msg) => write!(f, "overloaded: {msg}"),
            Self::ControlPlane(msg) => write!(f, "control plane unavailable: {msg}"),
            Self::ManifestCommitNotAttempted(msg) => write!(f, "manifest commit not attempted: {msg}"),
            Self::InvalidQuery(msg) => write!(f, "invalid query: {msg}"),
            Self::Fenced { namespace, token, current } => match (*token, *current) {
                (0, 0) => write!(
                    f,
                    "writer fenced for {}: lease is held by another writer (this writer holds no lease)",
                    namespace.0
                ),
                (token, 0) => write!(
                    f,
                    "writer fenced for {}: previously held fencing token {token}; lease is now held by another writer",
                    namespace.0
                ),
                (token, current) => write!(
                    f,
                    "writer fenced for {}: presented fencing token {token}, current token {current}; \
                     another writer owns this namespace",
                    namespace.0
                ),
            },
            Self::StorageUnavailable { message, .. } => {
                write!(f, "object store unavailable: {message}")
            }
            Self::UnsupportedFeature(msg) => write!(f, "unsupported feature: {msg}"),
            Self::ReindexPending { field, segments } => write!(
                f,
                "field {field:?} is not yet indexed in {segments} segment(s) written before its \
                 indexing was enabled; they are rewritten by compaction (POST \
                 /v1/namespaces/{{ns}}/reindex starts it now), and until then searches on it \
                 would leave out their documents"
            ),
        }
    }
}
impl std::error::Error for KoshaError {}

impl KoshaError {
    /// A transient object-store failure ([`KoshaError::StorageUnavailable`]).
    pub fn storage_unavailable(message: impl Into<String>, maybe_applied: bool) -> Self {
        Self::StorageUnavailable {
            message: message.into(),
            maybe_applied,
        }
    }

    /// This error from a write whose records were already durable in the
    /// WAL when it happened: a transient object-store failure says the
    /// write may have taken effect (`maybe_applied`), whatever the failed
    /// request itself did. Any other error is unchanged.
    pub fn after_durable(self) -> Self {
        match self {
            Self::StorageUnavailable { message, .. } => Self::storage_unavailable(message, true),
            other => other,
        }
    }

    /// An equal error for one more waiter on a shared failure
    /// (`KoshaError` is not `Clone`): an I/O error keeps its kind, a
    /// transient object-store failure stays
    /// [`KoshaError::StorageUnavailable`] with its outcome, anything else
    /// becomes an I/O error carrying its text.
    pub fn replica(&self) -> Self {
        match self {
            Self::StorageUnavailable {
                message,
                maybe_applied,
            } => Self::storage_unavailable(message.clone(), *maybe_applied),
            Self::Io(io) => std::io::Error::new(io.kind(), io.to_string()).into(),
            other => std::io::Error::other(other.to_string()).into(),
        }
    }
}
impl From<std::io::Error> for KoshaError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<serde_json::Error> for KoshaError {
    fn from(e: serde_json::Error) -> Self {
        Self::Serde(e)
    }
}

// ─── Filter value store ─────────────────────────────────────────────────────

/// One segment's filterable values, row by row. Each field's entries are in
/// non-decreasing doc_seq order (a document with several values keeps them
/// adjacent, in its field order): the writer appends them as documents
/// arrive, columns are validated to be in that order, and the `filters.bin`
/// parser restores it. Readers rely on it to look up a few documents by
/// galloping instead of scanning every entry.
#[derive(Debug, Clone, Default)]
pub struct FilterStore {
    pub string_fields: std::collections::HashMap<String, Vec<(u32, String)>>,
    pub integer_fields: std::collections::HashMap<String, Vec<(u32, i64)>>,
    pub float_fields: std::collections::HashMap<String, Vec<(u32, f64)>>,
}

#[cfg(test)]
mod filter_clause_parsing {
    //! Issue #170: an unrecognized filter key must be rejected, never
    //! silently parsed into something that matches every document. The
    //! consequence is asymmetric — on `/search` a match-everything filter
    //! quietly returns the whole namespace, and on `/delete` (delete-by-query)
    //! it would quietly delete it.
    use super::*;

    fn parse(s: &str) -> Result<FilterClause, serde_json::Error> {
        serde_json::from_str(s)
    }

    #[test]
    fn opensearch_bool_filter_key_means_must() {
        // `bool.filter` is OpenSearch's spelling of `bool.must` in filter
        // context. It once deserialized into an all-empty BoolFilter that
        // matched everything (issue #170), then was rejected outright. It
        // now folds into `must`, so the clause is enforced.
        match parse(r#"{"bool": {"filter": [{"term": {"a": "b"}}]}}"#).unwrap() {
            FilterClause::Bool { bool } => {
                assert_eq!(bool.must.len(), 1, "filter clause must be kept");
                assert!(matches!(bool.must[0], FilterClause::Term { .. }));
            }
            other => panic!("expected Bool, got {other:?}"),
        }
    }

    #[test]
    fn bool_filter_and_must_are_combined_and_nest() {
        // The backend's matter clause sits two levels down:
        // bool.filter -> bool.filter -> bool.should.
        let nested = parse(
            r#"{"bool": {"must": [{"term": {"a": "b"}}],
                        "filter": [{"bool": {"filter": [
                            {"bool": {"should": [{"term": {"m": "1"}}, {"term": {"n": "1"}}]}}
                        ]}}]}}"#,
        )
        .unwrap();
        let FilterClause::Bool { bool: outer } = nested else {
            panic!("expected Bool");
        };
        assert_eq!(outer.must.len(), 2, "must and filter are both kept");
        let FilterClause::Bool { bool: mid } = &outer.must[1] else {
            panic!("expected nested Bool");
        };
        let FilterClause::Bool { bool: inner } = &mid.must[0] else {
            panic!("expected innermost Bool");
        };
        assert_eq!(inner.should.len(), 2);
    }

    #[test]
    fn unknown_bool_key_is_still_rejected() {
        let err = parse(r#"{"bool": {"bogus": [{"term": {"a": "b"}}]}}"#)
            .expect_err("unknown bool key must be rejected");
        assert!(err.to_string().contains("unknown field `bogus`"), "{err}");
    }

    #[test]
    fn unknown_clause_does_not_fall_through_to_match_all() {
        // Untagged deserialization made MatchAll a catch-all, because every
        // field of every variant is defaulted or Option: `{"bogus": 1}` parsed
        // as MatchAll { match_all: None }.
        let err = parse(r#"{"bogus": 1}"#).expect_err("unknown clause must be rejected");
        assert!(
            err.to_string().contains("unknown filter clause `bogus`"),
            "{err}"
        );
    }

    /// Issue #194: an `exists` body that does not parse must be a 400,
    /// never a match-all (the #170 failure mode) or a silently dropped
    /// clause.
    #[test]
    fn malformed_exists_bodies_are_rejected() {
        for body in [
            r#"{"exists": {}}"#,
            r#"{"exists": null}"#,
            r#"{"exists": "tag"}"#,
            r#"{"exists": ["tag"]}"#,
            r#"{"exists": {"field": 7}}"#,
            r#"{"exists": {"field": null}}"#,
            r#"{"exists": {"field": ["a", "b"]}}"#,
            r#"{"exists": {"field": "a", "boost": 2}}"#,
            r#"{"exists": {"fields": ["a"]}}"#,
            r#"{"exists": {"field": ""}}"#,
            r#"{"bool": {"must_not": [{"exists": {}}]}}"#,
        ] {
            assert!(parse(body).is_err(), "{body} must be rejected");
        }
        let err = parse(r#"{"exists": {"field": "a", "boost": 2}}"#).unwrap_err();
        assert!(err.to_string().contains("unknown field `boost`"), "{err}");
        let err = parse(r#"{"exists": {}}"#).unwrap_err();
        assert!(err.to_string().contains("missing field `field`"), "{err}");
    }

    #[test]
    fn exists_round_trips_and_is_not_hinted_as_full_text() {
        let json = r#"{"bool": {"must_not": [{"exists": {"field": "matterId"}}]}}"#;
        let clause = parse(json).unwrap();
        let again = parse(&serde_json::to_string(&clause).unwrap()).unwrap();
        let FilterClause::Bool { bool } = again else {
            panic!("expected Bool");
        };
        match &bool.must_not[..] {
            [FilterClause::Exists { exists }] => assert_eq!(exists.field, "matterId"),
            other => panic!("expected one Exists, got {other:?}"),
        }
        let err = parse(r#"{"match": {"a": "b"}}"#).unwrap_err().to_string();
        assert!(
            err.contains("exists"),
            "exists is listed as a clause: {err}"
        );
        assert!(err.contains("use the query text"), "{err}");
    }

    #[test]
    fn bool_inner_clauses_are_validated_recursively() {
        let err = parse(r#"{"bool": {"must": [{"bogus": 1}]}}"#)
            .expect_err("nested unknown clause must be rejected");
        assert!(
            err.to_string().contains("unknown filter clause `bogus`"),
            "{err}"
        );
    }

    #[test]
    fn empty_clause_is_rejected_rather_than_matching_everything() {
        let err = parse("{}").expect_err("empty clause must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("empty filter clause"), "{msg}");
        assert!(
            msg.contains("match_all"),
            "error should point at the explicit form: {msg}"
        );
    }

    #[test]
    fn multiple_keys_are_rejected() {
        let err = parse(r#"{"term": {"a": "b"}, "terms": {"c": ["d"]}}"#)
            .expect_err("two clause keys must be rejected");
        assert!(err.to_string().contains("exactly one key"), "{err}");
    }

    #[test]
    fn bool_only_keys_at_clause_level_get_a_hint() {
        let err = parse(r#"{"must": [{"term": {"a": "b"}}]}"#).expect_err("must is not a clause");
        assert!(err.to_string().contains("inside a `bool` clause"), "{err}");
    }

    /// Finding 37: Elasticsearch takes a JSON boolean in `term` / `terms`;
    /// it becomes the `"true"` / `"false"` text ingest stores. Numbers and
    /// null are still rejected, nested inside `bool` too.
    #[test]
    fn term_and_terms_accept_booleans_as_stored_text() {
        match parse(r#"{"term": {"isHot": true}}"#).unwrap() {
            FilterClause::Term { term } => assert_eq!(term["isHot"], "true"),
            other => panic!("{other:?}"),
        }
        match parse(r#"{"terms": {"isHot": [false, "true", true]}}"#).unwrap() {
            FilterClause::Terms { terms } => {
                assert_eq!(terms["isHot"], ["false", "true", "true"])
            }
            other => panic!("{other:?}"),
        }
        let nested = parse(r#"{"bool": {"must_not": [{"term": {"isFiltered": false}}]}}"#);
        match nested.unwrap() {
            FilterClause::Bool { bool } => match &bool.must_not[0] {
                FilterClause::Term { term } => assert_eq!(term["isFiltered"], "false"),
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        }
        // One canonical form: the result-cache key is the same either way.
        assert_eq!(
            serde_json::to_string(&parse(r#"{"term": {"a": true}}"#).unwrap()).unwrap(),
            serde_json::to_string(&parse(r#"{"term": {"a": "true"}}"#).unwrap()).unwrap(),
        );
        for bad in [
            r#"{"term": {"page": 3}}"#,
            r#"{"term": {"score": 0.5}}"#,
            r#"{"term": {"a": null}}"#,
            r#"{"term": {"a": ["x"]}}"#,
            r#"{"terms": {"page": [1, 2]}}"#,
            r#"{"terms": {"a": [null]}}"#,
        ] {
            let err = parse(bad).expect_err(bad);
            assert!(err.to_string().contains("invalid type"), "{bad}: {err}");
        }
    }

    #[test]
    fn non_object_clause_is_rejected() {
        assert!(parse("[]").is_err());
        assert!(parse("\"term\"").is_err());
        assert!(parse("null").is_err());
    }

    #[test]
    fn every_valid_clause_still_parses() {
        assert!(matches!(
            parse(r#"{"term": {"a": "b"}}"#).unwrap(),
            FilterClause::Term { .. }
        ));
        assert!(matches!(
            parse(r#"{"terms": {"a": ["b", "c"]}}"#).unwrap(),
            FilterClause::Terms { .. }
        ));
        assert!(matches!(
            parse(r#"{"range": {"n": {"gte": "1", "lt": "9"}}}"#).unwrap(),
            FilterClause::Range { .. }
        ));
        assert!(matches!(
            parse(r#"{"match_all": {}}"#).unwrap(),
            FilterClause::MatchAll { .. }
        ));

        let nested = parse(
            r#"{"bool": {"must": [{"term": {"a": "b"}}],
                        "must_not": [{"terms": {"c": ["d"]}}],
                        "should": [{"range": {"n": {"gte": "1"}}}],
                        "minimum_should_match": 2}}"#,
        )
        .unwrap();
        match nested {
            FilterClause::Bool { bool } => {
                assert_eq!(bool.must.len(), 1);
                assert_eq!(bool.must_not.len(), 1);
                assert_eq!(bool.should.len(), 1);
                assert_eq!(bool.minimum_should_match, 2);
            }
            other => panic!("expected Bool, got {other:?}"),
        }
    }

    fn prefix_of(clause: FilterClause) -> PrefixFilter {
        match clause {
            FilterClause::Prefix { prefix } => prefix,
            other => panic!("expected Prefix, got {other:?}"),
        }
    }

    #[test]
    fn prefix_short_form_parses_case_sensitive() {
        let p = prefix_of(parse(r#"{"prefix": {"path": "/matters/2026/"}}"#).unwrap());
        assert_eq!(
            p,
            PrefixFilter {
                field: "path".into(),
                value: "/matters/2026/".into(),
                case_insensitive: false,
            }
        );
    }

    #[test]
    fn prefix_long_form_parses() {
        let p = prefix_of(
            parse(r#"{"prefix": {"sku": {"value": "ab", "case_insensitive": true}}}"#).unwrap(),
        );
        assert_eq!(p.field, "sku");
        assert_eq!(p.value, "ab");
        assert!(p.case_insensitive);
        let p = prefix_of(parse(r#"{"prefix": {"sku": {"value": "ab"}}}"#).unwrap());
        assert!(!p.case_insensitive, "long form defaults to case-sensitive");
        let p = prefix_of(parse(r#"{"prefix": {"sku": ""}}"#).unwrap());
        assert_eq!(
            p.value, "",
            "an empty prefix is allowed (behaves like exists)"
        );
    }

    #[test]
    fn prefix_round_trips_through_serde() {
        for json in [
            r#"{"prefix":{"path":"/a/b/"}}"#,
            r#"{"prefix":{"sku":{"value":"AB","case_insensitive":true}}}"#,
            r#"{"bool":{"must":[{"prefix":{"status":"arch"}}],"must_not":[],"should":[],"minimum_should_match":1}}"#,
        ] {
            let parsed = parse(json).unwrap();
            let out = serde_json::to_string(&parsed).unwrap();
            let expected: serde_json::Value = serde_json::from_str(json).unwrap();
            let actual: serde_json::Value = serde_json::from_str(&out).unwrap();
            assert_eq!(actual, expected, "{json} re-serialized as {out}");
            // And the re-serialized form parses back to the same clause.
            assert_eq!(serde_json::to_string(&parse(&out).unwrap()).unwrap(), out);
        }
        // Long form without the flag normalizes to the short form.
        let out =
            serde_json::to_string(&parse(r#"{"prefix": {"p": {"value": "x"}}}"#).unwrap()).unwrap();
        assert_eq!(out, r#"{"prefix":{"p":"x"}}"#);
    }

    #[test]
    fn malformed_prefix_is_rejected_never_match_all() {
        // Issue #170: each of these must be an error, not a clause that
        // matches more than was asked for.
        for (json, needle) in [
            (r#"{"prefix": {"path": 7}}"#, "must be a string"),
            (r#"{"prefix": {"path": null}}"#, "must be a string"),
            (r#"{"prefix": {"path": ["a"]}}"#, "must be a string"),
            (r#"{"prefix": {"a": "x", "b": "y"}}"#, "exactly one field"),
            (r#"{"prefix": {}}"#, "no field"),
            (r#"{"prefix": "path"}"#, "exactly one field"),
            (r#"{"prefix": null}"#, "exactly one field"),
            (r#"{"prefix": {"path": {"value": 1}}}"#, "must be a string"),
            (r#"{"prefix": {"path": {}}}"#, "missing `value`"),
            (
                r#"{"prefix": {"path": {"case_insensitive": true}}}"#,
                "missing `value`",
            ),
            (
                r#"{"prefix": {"path": {"value": "a", "case_insensitive": "yes"}}}"#,
                "must be a boolean",
            ),
            (
                r#"{"prefix": {"path": {"value": "a", "boost": 2}}}"#,
                "unknown prefix option `boost`",
            ),
            (
                r#"{"bool": {"must": [{"prefix": {"path": {"value": "a", "rewrite": "x"}}}]}}"#,
                "unknown prefix option `rewrite`",
            ),
        ] {
            let err = parse(json).expect_err(json);
            assert!(err.to_string().contains(needle), "{json}: {err}");
        }
    }

    #[test]
    fn wildcard_filter_hint_points_at_prefix() {
        let err = parse(r#"{"wildcard": {"a": "b*"}}"#).unwrap_err();
        assert!(err.to_string().contains("`prefix`"), "{err}");
    }

    #[test]
    fn prefix_never_prunes_a_segment_by_bloom() {
        let blooms = HashMap::from([("path".to_string(), BloomFilter::build(["abc"]))]);
        // A term on a value the bloom has never seen is pruned...
        let term = parse(r#"{"term": {"path": "zzz"}}"#).unwrap();
        assert!(!segment_may_match(&term, Some(&blooms)));
        // ...but a prefix cannot be answered by an exact-value bloom.
        let clause = parse(r#"{"prefix": {"path": "zzz"}}"#).unwrap();
        assert!(segment_may_match(&clause, Some(&blooms)));
        let clause = parse(r#"{"prefix": {"other": "zzz"}}"#).unwrap();
        assert!(segment_may_match(&clause, Some(&blooms)));
    }

    #[test]
    fn bool_defaults_are_unchanged() {
        match parse(r#"{"bool": {"must": [{"term": {"a": "b"}}]}}"#).unwrap() {
            FilterClause::Bool { bool } => {
                assert!(bool.must_not.is_empty());
                assert!(bool.should.is_empty());
                assert_eq!(bool.minimum_should_match, 1);
            }
            other => panic!("expected Bool, got {other:?}"),
        }
    }

    #[test]
    fn round_trips_through_serialize() {
        for s in [
            r#"{"term":{"a":"b"}}"#,
            r#"{"terms":{"a":["b","c"]}}"#,
            r#"{"match_all":{}}"#,
            r#"{"bool":{"must":[{"term":{"a":"b"}}],"must_not":[],"should":[],"minimum_should_match":1}}"#,
        ] {
            let parsed = parse(s).unwrap();
            let back = serde_json::to_string(&parsed).unwrap();
            assert!(parse(&back).is_ok(), "re-parse of {back} failed");
        }
    }
}

#[cfg(test)]
mod tests {
    /// A flush stamps its own WAL stream's checkpoint. When the manifest's
    /// legacy `(wal_origin, wal_checkpoint)` names another stream, the new
    /// origin's checkpoint is its own LSN, not the larger LSN of the other
    /// stream, which stays recorded under its own origin.
    #[test]
    fn recording_a_checkpoint_for_a_new_origin_does_not_inherit_the_old_one() {
        let mut manifest = super::Manifest::empty(1);
        manifest.record_wal_checkpoint("indexer-stream", 100);
        manifest.record_wal_checkpoint("ingest-stream", 5);
        assert_eq!(manifest.wal_origin.as_deref(), Some("ingest-stream"));
        assert_eq!(manifest.wal_checkpoint, 5);
        assert_eq!(manifest.wal_checkpoint_for("ingest-stream"), 5);
        assert_eq!(manifest.wal_checkpoint_for("indexer-stream"), 100);
        // Same origin: monotonic.
        manifest.record_wal_checkpoint("ingest-stream", 3);
        assert_eq!(manifest.wal_checkpoint_for("ingest-stream"), 5);
    }

    #[test]
    fn conditions_compare_large_integer_versions_exactly() {
        let lt = WriteCondition {
            field: Some("v".into()),
            op: Some(ConditionOp::Lt),
            reference: None,
            not_exists: false,
        };
        let eq = WriteCondition {
            op: Some(ConditionOp::Eq),
            ..lt.clone()
        };
        let old = [Field::integer("v", 1_700_000_000_000_000_000)];
        let newer = [Field::integer("v", 1_700_000_000_000_000_001)];
        assert!(lt.holds(Some(&old), &newer));
        assert!(!lt.holds(Some(&newer), &old));
        assert!(!eq.holds(Some(&old), &newer));
        assert!(eq.holds(Some(&old), &old));
    }

    #[test]
    fn versioned_delete_and_retry_decisions() {
        let lt = WriteCondition {
            field: Some("version".into()),
            op: Some(ConditionOp::Lt),
            reference: Some("new".into()),
            not_exists: false,
        };
        let v5 = [Field::integer("version", 5), Field::text("body", "hello")];
        let v5_reordered = [Field::text("body", "hello"), Field::integer("version", 5)];
        let v5_diff = [Field::integer("version", 5), Field::text("body", "changed")];
        let v8 = [Field::integer("version", 8), Field::text("body", "newer")];
        let tomb7 = VersionedTombstone {
            field: "version".into(),
            version: "7".into(),
            deleted_at_ms: 1000,
        };

        // Upsert retries at same version: identical fields => Unchanged, different => Skipped.
        assert_eq!(
            lt.eval_upsert(Some(&v5), None, &v5_reordered, false),
            WriteDecision::Unchanged
        );
        assert_eq!(
            lt.eval_upsert(Some(&v5), None, &v5_diff, false),
            WriteDecision::Skipped
        );
        // Partial replace retry producing identical merged doc => Unchanged.
        assert_eq!(
            lt.eval_upsert(Some(&v5), None, &[Field::integer("version", 5)], true),
            WriteDecision::Unchanged
        );
        assert_eq!(
            lt.eval_upsert(
                Some(&v5),
                None,
                &[Field::integer("version", 5), Field::text("body", "other")],
                true
            ),
            WriteDecision::Skipped
        );

        // Versioned tombstone blocks older or same-version upsert, allows newer upsert.
        assert_eq!(
            lt.eval_upsert(None, Some(&tomb7), &v5, false),
            WriteDecision::Skipped
        );
        assert_eq!(
            lt.eval_upsert(
                None,
                Some(&tomb7),
                &[Field::integer("version", 7), Field::text("body", "same")],
                false
            ),
            WriteDecision::Skipped
        );
        assert_eq!(
            lt.eval_upsert(None, Some(&tomb7), &v8, false),
            WriteDecision::Applied
        );

        // Versioned delete against live doc, tombstone, and absent doc.
        assert_eq!(lt.eval_delete(Some(&v5), None, "7"), WriteDecision::Applied);
        assert_eq!(lt.eval_delete(Some(&v5), None, "5"), WriteDecision::Skipped);
        assert_eq!(lt.eval_delete(Some(&v5), None, "3"), WriteDecision::Skipped);
        assert_eq!(
            lt.eval_delete(None, Some(&tomb7), "7"),
            WriteDecision::Unchanged
        );
        assert_eq!(
            lt.eval_delete(None, Some(&tomb7), "5"),
            WriteDecision::Skipped
        );
        assert_eq!(
            lt.eval_delete(None, Some(&tomb7), "9"),
            WriteDecision::Applied
        );
        assert_eq!(lt.eval_delete(None, None, "7"), WriteDecision::Applied);

        // `not_exists` is rejected for delete.
        let ne = WriteCondition {
            field: None,
            op: None,
            reference: None,
            not_exists: true,
        };
        assert!(ne.validate_for_delete().is_err());

        // Manifest JSON round-trip preserves versioned_tombstones and omits when empty.
        let mut m = Manifest::empty(1);
        assert!(!serde_json::to_string(&m)
            .unwrap()
            .contains("versioned_tombstones"));
        m.versioned_tombstones.insert("doc-1".into(), tomb7.clone());
        let json = serde_json::to_string(&m).unwrap();
        let back: Manifest = serde_json::from_str(&json).unwrap();
        assert_eq!(back.versioned_tombstones.get("doc-1"), Some(&tomb7));
    }

    use super::*;

    fn highlight(json: serde_json::Value) -> Result<HighlightConfig, String> {
        serde_json::from_value(json).map_err(|e| e.to_string())
    }

    /// #195: the ES `fields` map and the legacy `field` form normalise into
    /// one struct; per-field tags fall back to the top level, then `<b>`.
    #[test]
    fn highlight_config_accepts_both_shapes_and_resolves_tags() {
        // Parsed from text: `json!` would sort the keys.
        let es: HighlightConfig = serde_json::from_str(
            r#"{"pre_tags": ["<i>"], "fields": {
                "title": {},
                "body": {"pre_tags": ["<em>"], "post_tags": ["</em>"], "fragment_size": 150},
                "summary": null}}"#,
        )
        .unwrap();
        assert!(!es.legacy_single_field);
        let names: Vec<_> = es.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["title", "body", "summary"], "request order kept");
        let tags = |name: &str| {
            let field = es.fields.iter().find(|f| f.name == name).unwrap();
            (es.pre_tag(field), es.post_tag(field))
        };
        assert_eq!(tags("title"), ("<i>", "</b>"));
        assert_eq!(tags("body"), ("<em>", "</em>"));

        // ES's ordered array form.
        let arr = highlight(serde_json::json!({"fields": [{"b": {}}, {"a": {}}]})).unwrap();
        let names: Vec<_> = arr.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, ["b", "a"]);

        let legacy = highlight(serde_json::json!({"field": "body", "pre_tags": []})).unwrap();
        assert!(legacy.legacy_single_field);
        assert_eq!(legacy.fields, vec![HighlightField::new("body")]);
        // An empty tag list counts as unset, as it always did.
        assert_eq!(legacy.pre_tag(&legacy.fields[0]), "<b>");

        let err = highlight(serde_json::json!({"field": "a", "fields": {"b": {}}})).unwrap_err();
        assert!(err.contains("not both"), "{err}");
        assert!(highlight(serde_json::json!({})).is_err());
        assert!(highlight(serde_json::json!({"fields": "body"})).is_err());
        assert!(highlight(serde_json::json!({"fields": [{"a": {}}, {"a": {}}]})).is_err());
    }

    /// The serialized form deserializes back to the same value (the CLI
    /// client and the result-cache key both serialize the query), and the
    /// two shapes serialize differently since they answer differently.
    #[test]
    fn highlight_config_serde_round_trips() {
        for json in [
            serde_json::json!({"field": "body"}),
            serde_json::json!({"field": "body", "pre_tags": ["<em>"], "post_tags": ["</em>"]}),
            serde_json::json!({"fields": {"body": {}}}),
            serde_json::json!({"pre_tags": ["<i>"], "fields": {"z": {"post_tags": ["]"]}, "a": {}}}),
        ] {
            let parsed = highlight(json.clone()).unwrap();
            let again = serde_json::to_value(&parsed).unwrap();
            assert_eq!(
                highlight(again.clone()).unwrap(),
                parsed,
                "{json} -> {again}"
            );
        }
        assert_ne!(
            serde_json::to_string(&HighlightConfig::single_field("body")).unwrap(),
            serde_json::to_string(&HighlightConfig::for_fields(["body"])).unwrap()
        );
    }

    #[test]
    fn base64_byte_reads_any_byte_without_decoding_the_rest() {
        // Lengths 1..=8 cover every padding shape; 300 spans many groups.
        for len in (1..=8).chain([300]) {
            let data: Vec<u8> = (0..len).map(|i| (i * 37 + 11) as u8).collect();
            let text = encode_base64(&data);
            for (i, byte) in data.iter().enumerate() {
                assert_eq!(
                    base64_byte(text.as_bytes(), i),
                    Some(*byte),
                    "len {len} byte {i}"
                );
            }
            assert_eq!(
                base64_byte(text.as_bytes(), len),
                None,
                "one past the end, len {len}"
            );
        }
        assert_eq!(base64_byte(b"!!!!", 0), None, "malformed group");
    }

    #[test]
    fn bloom_answers_are_unchanged_by_reading_bits_in_place() {
        let values: Vec<String> = (0..500).map(|i| format!("term{i}")).collect();
        let bloom = BloomFilter::build(values.iter().map(String::as_str));
        assert!(
            values.iter().all(|v| bloom.may_contain(v)),
            "no false negatives"
        );
        let false_positives = (0..2000)
            .filter(|i| bloom.may_contain(&format!("absent{i}")))
            .count();
        assert!(false_positives < 200, "{false_positives} of 2000");
        // Unreadable filters cannot prune.
        let empty = BloomFilter {
            bits_b64: String::new(),
            ..bloom.clone()
        };
        assert!(empty.may_contain("anything"));
        let truncated = BloomFilter {
            bits_b64: bloom.bits_b64[..8].to_string(),
            ..bloom
        };
        assert!(values.iter().all(|v| truncated.may_contain(v)));
    }

    #[test]
    fn ids_wrap_strings() {
        let ns = NamespaceId("org1/matter42".to_string());
        let seg = SegmentId("seg-0001".to_string());
        assert_eq!(ns.0, "org1/matter42");
        assert_ne!(ns.0, seg.0);
    }

    #[test]
    fn posting_with_positions() {
        let p = Posting {
            doc_id: 0,
            term_frequency: 2,
            positions: vec![0, 3],
        };
        assert_eq!(p.positions.len(), 2);
        let json = serde_json::to_string(&p).unwrap();
        let back: Posting = serde_json::from_str(&json).unwrap();
        assert_eq!(back.positions, vec![0, 3]);
    }

    #[test]
    fn aggregation_serde() {
        let json = r#"{"per_document": {"terms": {"field": "documentId", "size": 1000}}}"#;
        let aggs: std::collections::HashMap<String, Aggregation> =
            serde_json::from_str(json).unwrap();
        assert!(aggs.contains_key("per_document"));

        let json = r#"{"total_documents": {"cardinality": {"field": "documentId"}}}"#;
        let aggs: std::collections::HashMap<String, Aggregation> =
            serde_json::from_str(json).unwrap();
        assert!(aggs.contains_key("total_documents"));
    }

    #[test]
    fn wildcard_query_serde() {
        let json = r#"{"field": "caseName", "pattern": "*Smith*", "case_insensitive": true}"#;
        let w: WildcardQuery = serde_json::from_str(json).unwrap();
        assert_eq!(w.pattern, "*Smith*");
        assert!(w.case_insensitive);
    }

    #[test]
    fn match_phrase_query_serde() {
        let json = r#"{"field": "content", "phrase": "tribal tax credit", "slop": 2}"#;
        let p: MatchPhraseQuery = serde_json::from_str(json).unwrap();
        assert_eq!(p.phrase, "tribal tax credit");
        assert_eq!(p.slop, 2);
    }

    #[test]
    fn bloom_contains_inserted_values() {
        let bloom = BloomFilter::build(["m1", "m2", "m3"]);
        assert!(bloom.may_contain("m1"));
        assert!(bloom.may_contain("m2"));
        assert!(bloom.may_contain("m3"));
        assert!(!bloom.may_contain("matter-definitely-absent-xyz"));
    }

    #[test]
    fn bloom_roundtrips_through_serde() {
        let bloom = BloomFilter::build(["matter-a"]);
        let json = serde_json::to_string(&bloom).unwrap();
        let back: BloomFilter = serde_json::from_str(&json).unwrap();
        assert!(back.may_contain("matter-a"));
        assert!(!back.may_contain("matter-absent"));
    }

    fn bloomy_footer(id: &str, docs: u32) -> Footer {
        let values: Vec<String> = (0..1_000).map(|i| format!("{id}-value-{i}")).collect();
        let mut filter_blooms = HashMap::new();
        filter_blooms.insert(
            "status".to_string(),
            BloomFilter::build(values.iter().map(String::as_str)),
        );
        Footer {
            segment_id: SegmentId(id.to_string()),
            doc_count: docs,
            total_field_length: 10,
            avg_field_length: 1.0,
            bm25_params: Bm25Params::default(),
            created_at: "2026-01-01T00:00:00Z".into(),
            filter_blooms: Some(filter_blooms),
            term_bloom: Some(BloomFilter::build(values.iter().map(String::as_str))),
            format_version: SEGMENT_FORMAT_VERSION,
            text_filter_ignore_above: Some(256),
            doc_vectors: false,
            posting_blobs_raw: false,
            posting_blob_shards: None,
            inverted_prefix_index: false,
            filter_columns: None,
            analysis: None,
            field_index: None,
            fuzzy_bloom: None,
            vector_fields: None,
            multi_vectors: Vec::new(),
            doc_store_compression: None,
            time_bounds: None,
            unindexed_fields: Default::default(),
        }
    }

    fn manifest_with(ids: &[&str]) -> Manifest {
        Manifest {
            version: 7,
            segments: ids
                .iter()
                .map(|id| ManifestEntry {
                    segment_id: SegmentId(id.to_string()),
                    doc_count: 1_000,
                    size_bytes: None,
                    time_bounds: None,
                    inverted_prefix_index: false,
                    key_bounds: None,
                    arrival: None,
                    level: None,
                    row_ids: None,
                })
                .collect(),
            segment_footers: Default::default(),
            footer_crc32: Default::default(),
            wal_checkpoint: 0,
            wal_origin: None,
            wal_checkpoints: Default::default(),
            tombstones: Default::default(),
            versioned_tombstones: Default::default(),
            deletion_vectors: Default::default(),
            deletion_snapshot: None,
            branch: None,
            schema: None,
            retired: Default::default(),
            shards: None,
            ..Default::default()
        }
    }

    /// #241: footers are an in-memory cache, never part of the persisted
    /// manifest, so a publish costs O(segments × ~100 B), not
    /// O(segments × footer size).
    #[test]
    fn persisted_manifest_excludes_segment_footers() {
        let mut m = manifest_with(&["s1"]);
        m.remember_segment_footer(bloomy_footer("s1", 1_000));
        assert!(m.segment_footer(&SegmentId("s1".into())).is_some());
        let json = serde_json::to_string(&m).unwrap();
        assert!(!json.contains("segment_footers"), "{json}");
        assert!(!json.contains("bits_b64"), "no bloom bytes in the row");
        let back: Manifest = serde_json::from_str(&json).unwrap();
        assert!(back.segment_footers.is_empty());
        assert!(
            back.same_contents(&m),
            "footers must not affect CAS idempotency checks"
        );
    }

    #[test]
    fn manifest_with_newer_min_reader_is_refused() {
        let m = manifest_with(&["s1"]);
        let json = serde_json::to_string(&m).unwrap();
        assert!(!json.contains("min_reader_version"), "omitted when None");

        let supported = serde_json::json!({
            "version": 1,
            "segments": [],
            "min_reader_version": MANIFEST_READER_VERSION,
        });
        let parsed: Manifest = serde_json::from_value(supported).unwrap();
        assert_eq!(parsed.min_reader_version, Some(MANIFEST_READER_VERSION));
        parsed.check_reader_version().unwrap();

        let newer = serde_json::json!({
            "version": 1,
            "segments": [],
            "min_reader_version": MANIFEST_READER_VERSION + 1,
        });
        let err = serde_json::from_value::<Manifest>(newer).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("reader version"),
            "expected reader version error, got: {msg}"
        );
    }

    /// Acceptance criterion from #241: a 1,500-segment manifest is < 200 KB,
    /// even when every segment's footer (with blooms) is cached in memory.
    #[test]
    fn fifteen_hundred_segment_manifest_row_is_under_200kb() {
        let ids: Vec<String> = (0..1_500)
            .map(|i| format!("paragraph_index_hnsw-{i:06x}"))
            .collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let mut m = manifest_with(&refs);
        for id in &ids {
            m.remember_segment_footer(bloomy_footer(id, 1_000));
        }
        let bytes = serde_json::to_vec(&m).unwrap().len();
        assert!(bytes < 200 * 1024, "manifest row is {bytes} bytes");
        assert!(
            bytes / 1_500 < 100,
            "~{} B per segment row, want < 100",
            bytes / 1_500
        );
    }

    /// Persisted `time_bounds` on 1,500 segments still stays slim (< 200 KB, < 100 B/seg).
    #[test]
    fn fifteen_hundred_segment_manifest_with_time_bounds_stays_slim() {
        let ids: Vec<String> = (0..1_500).map(|i| format!("logs-{i:06x}")).collect();
        let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
        let mut m = manifest_with(&refs);
        for (i, entry) in m.segments.iter_mut().enumerate() {
            let start = 1_764_547_200_000i64 + (i as i64) * 3_600_000;
            entry.time_bounds = Some([start, start + 3_599_999]);
        }
        let bytes = serde_json::to_vec(&m).unwrap().len();
        assert!(bytes < 200 * 1024, "manifest row is {bytes} bytes");
        assert!(
            bytes / 1_500 < 100,
            "~{} B per segment row with time_bounds, want < 100",
            bytes / 1_500
        );
    }

    #[test]
    fn chronological_date_and_manifest_time_bounds_pruning() {
        let day1_start = datetime::parse_epoch_millis("2026-12-01T00:00:00Z").unwrap();
        let day1_end = datetime::parse_epoch_millis("2026-12-01T23:59:59.999Z").unwrap();
        let bounds = [day1_start, day1_end];

        // Mixed timezone offset: 2026-12-01T20:00:00-08:00 == 2026-12-02T04:00:00Z (after day 1).
        let after_offset: FilterClause = serde_json::from_value(serde_json::json!({
            "range": {"@timestamp": {"gte": "2026-12-01T20:00:00-08:00"}}
        }))
        .unwrap();
        assert!(!manifest_entry_may_match_range(
            &after_offset,
            "@timestamp",
            bounds
        ));

        // Grafana epoch_millis integer bounds inside day 1 match; outside day 1 prune.
        let inside_epoch: FilterClause = serde_json::from_value(serde_json::json!({
            "range": {"@timestamp": {"gte": (day1_start + 1000).to_string(), "lte": day1_end.to_string()}}
        }))
        .unwrap();
        assert!(manifest_entry_may_match_range(
            &inside_epoch,
            "@timestamp",
            bounds
        ));
        let before_epoch: FilterClause = serde_json::from_value(serde_json::json!({
            "range": {"@timestamp": {"lt": day1_start.to_string()}}
        }))
        .unwrap();
        assert!(!manifest_entry_may_match_range(
            &before_epoch,
            "@timestamp",
            bounds
        ));

        // String column stats with min_epoch_ms/max_epoch_ms also prune chronologically.
        let stats = FilterColumnStats {
            values: 10,
            docs: 10,
            distinct: 10,
            min: Some(FilterStatValue::String("2026-12-01T00:00:00Z".into())),
            max: Some(FilterStatValue::String("2026-12-01T23:59:59Z".into())),
            non_finite: false,
            min_epoch_ms: Some(day1_start),
            max_epoch_ms: Some(day1_end),
            geo_bounds: None,
            no_lists: false,
        };
        let bound: RangeBound =
            serde_json::from_value(serde_json::json!({"gte": "2026-12-01T20:00:00-08:00"}))
                .unwrap();
        assert!(!string_range_may_match(&stats, &bound));
    }

    /// Manifests written before #241 inline footers; they must still load,
    /// and keep the footers as a warm cache until the next publish.
    #[test]
    fn legacy_manifest_with_inline_footers_still_deserializes() {
        let legacy = serde_json::json!({
            "version": 3,
            "segments": [{"segment_id": "s1", "doc_count": 1000}],
            "segment_footers": {"s1": bloomy_footer("s1", 1000)},
        });
        let m: Manifest = serde_json::from_value(legacy).unwrap();
        let footer = m.segment_footer(&SegmentId("s1".into())).unwrap();
        assert!(footer.filter_blooms.is_some());
        assert!(!serde_json::to_string(&m).unwrap().contains("bits_b64"));
    }

    #[test]
    fn carry_segment_footers_keeps_listed_and_drops_unlisted() {
        let mut prev = manifest_with(&["s1", "s2"]);
        prev.remember_segment_footer(bloomy_footer("s1", 1));
        prev.remember_segment_footer(bloomy_footer("s2", 2));

        // s2 compacted away into s3; s1 survives.
        let mut next = manifest_with(&["s1", "s3"]);
        next.remember_segment_footer(bloomy_footer("s2", 2)); // stale entry
        next.carry_segment_footers_from(&prev);

        let s1 = SegmentId("s1".into());
        assert!(Arc::ptr_eq(
            &next.segment_footers[&s1],
            &prev.segment_footers[&s1]
        ));
        assert!(!next.segment_footers.contains_key(&SegmentId("s2".into())));
        assert!(!next.segment_footers.contains_key(&SegmentId("s3".into())));
    }

    /// A footer rewritten after commit (bloom rebuild) gets a new CRC in
    /// the persisted manifest; readers must drop the old parsed copy.
    #[test]
    fn carry_segment_footers_skips_rewritten_footers() {
        let mut prev = manifest_with(&["s1", "s2"]);
        prev.remember_segment_footer(bloomy_footer("s1", 1));
        prev.remember_segment_footer(bloomy_footer("s2", 2));
        prev.footer_crc32.insert(SegmentId("s2".into()), 7);

        let mut next = manifest_with(&["s1", "s2"]);
        next.footer_crc32.insert(SegmentId("s1".into()), 9); // s1 rewritten
        next.footer_crc32.insert(SegmentId("s2".into()), 7); // s2 unchanged
        next.carry_segment_footers_from(&prev);
        assert!(!next.segment_footers.contains_key(&SegmentId("s1".into())));
        assert!(next.segment_footers.contains_key(&SegmentId("s2".into())));

        let json = serde_json::to_string(&next).unwrap();
        let back: Manifest = serde_json::from_str(&json).unwrap();
        assert_eq!(back.footer_crc32, next.footer_crc32, "CRCs are persisted");
    }

    #[test]
    fn remember_listed_segment_footer_ignores_unlisted_and_existing() {
        let mut m = manifest_with(&["s1"]);
        assert!(!m.remember_listed_segment_footer(bloomy_footer("other", 1)));
        assert!(m.remember_listed_segment_footer(bloomy_footer("s1", 1)));
        assert!(!m.remember_listed_segment_footer(bloomy_footer("s1", 99)));
        assert_eq!(
            m.segment_footer(&SegmentId("s1".into())).unwrap().doc_count,
            1
        );
    }

    #[test]
    fn footer_legacy_without_blooms_deserializes() {
        let json = r#"{
            "segment_id": "s1",
            "doc_count": 1,
            "total_field_length": 3,
            "avg_field_length": 3.0,
            "bm25_params": {"k1": 1.2, "b": 0.75},
            "created_at": "2026-01-01T00:00:00Z"
        }"#;
        let footer: Footer = serde_json::from_str(json).unwrap();
        assert!(footer.filter_blooms.is_none());
        assert!(footer.term_bloom.is_none());
    }

    #[test]
    fn segment_may_contain_terms_and_or() {
        let bloom = build_term_bloom(["contract", "warranty"]);
        let both = vec!["contract".into(), "warranty".into()];
        // Distinctive absent tokens avoid rare bloom false positives at 1% FPR.
        let absent = "definitely-absent-term-xyz-qqq";
        let missing = vec!["contract".into(), absent.into()];
        let only_absent = vec![absent.into()];
        assert!(segment_may_contain_terms(
            &both,
            TermBloomMode::And,
            Some(&bloom)
        ));
        assert!(!segment_may_contain_terms(
            &missing,
            TermBloomMode::And,
            Some(&bloom)
        ));
        assert!(segment_may_contain_terms(
            &missing,
            TermBloomMode::Or,
            Some(&bloom)
        ));
        assert!(!segment_may_contain_terms(
            &only_absent,
            TermBloomMode::Or,
            Some(&bloom)
        ));
        assert!(
            segment_may_contain_terms(&missing, TermBloomMode::And, None),
            "legacy footer never pruned"
        );
    }

    fn range_footer(columns: Vec<(&str, FilterColumnKind, FilterColumnStats)>) -> Footer {
        let mut footer: Footer = serde_json::from_value(serde_json::json!({
            "segment_id": "s", "doc_count": 1, "total_field_length": 0,
            "avg_field_length": 0.0, "bm25_params": {"k1": 1.2, "b": 0.75},
            "created_at": ""}))
        .unwrap();
        footer.filter_blooms = Some(HashMap::new());
        footer.filter_columns = Some(
            columns
                .into_iter()
                .enumerate()
                .map(|(id, (name, kind, stats))| FilterColumnMeta {
                    name: name.into(),
                    kind,
                    id: id as u32,
                    bytes: 0,
                    pack_offset: None,
                    stats,
                })
                .collect(),
        );
        footer
    }

    fn bounds(min: FilterStatValue, max: FilterStatValue) -> FilterColumnStats {
        FilterColumnStats {
            values: 2,
            docs: 2,
            distinct: 2,
            min: Some(min),
            max: Some(max),
            non_finite: false,
            min_epoch_ms: None,
            max_epoch_ms: None,
            geo_bounds: None,
            no_lists: false,
        }
    }

    fn range(json: serde_json::Value) -> FilterClause {
        serde_json::from_value(serde_json::json!({ "range": json })).unwrap()
    }

    /// Delete-by-query prunes on column stats only, never on blooms.
    #[test]
    fn footer_stats_may_match_ignores_blooms() {
        let term: FilterClause =
            serde_json::from_value(serde_json::json!({"term": {"status": "missing"}})).unwrap();
        let bloomy = bloomy_footer("s1", 10);
        assert!(!footer_may_match(&term, &bloomy));
        assert!(footer_stats_may_match(&term, &bloomy));
        assert!(footer_stats_may_match(
            &range(serde_json::json!({"n": {"gte": "100"}})),
            &bloomy
        ));

        let footer = range_footer(vec![(
            "n",
            FilterColumnKind::Integer,
            bounds(FilterStatValue::Integer(1), FilterStatValue::Integer(9)),
        )]);
        assert!(!footer_stats_may_match(
            &range(serde_json::json!({"n": {"gte": "100"}})),
            &footer
        ));
        assert!(footer_stats_may_match(
            &range(serde_json::json!({"n": {"gte": "5"}})),
            &footer
        ));
        let prefix: FilterClause =
            serde_json::from_value(serde_json::json!({"prefix": {"n": "1"}})).unwrap();
        assert!(footer_stats_may_match(&prefix, &footer));
    }

    /// #702: `range` prunes a segment on its column stats, for every
    /// column kind, and never when the stats cannot prove it.
    #[test]
    fn footer_may_match_prunes_range_on_column_stats() {
        use FilterStatValue::{Float, Integer, String as Str};
        let footer = range_footer(vec![
            (
                "@timestamp",
                FilterColumnKind::String,
                bounds(
                    Str("2026-11-30T00:00:00Z".into()),
                    Str("2026-11-30T23:59:59Z".into()),
                ),
            ),
            (
                "status",
                FilterColumnKind::Integer,
                bounds(Integer(200), Integer(404)),
            ),
            (
                "size",
                FilterColumnKind::Float,
                bounds(Float(0.5), Float(10.0)),
            ),
            (
                "level",
                FilterColumnKind::String,
                bounds(Str("debug".into()), Str("warn".into())),
            ),
        ]);
        let may = |json| footer_may_match(&range(json), &footer);
        // Dates (ISO strings).
        assert!(may(
            serde_json::json!({"@timestamp": {"gte": "2026-11-30T12:00:00Z"}})
        ));
        assert!(!may(
            serde_json::json!({"@timestamp": {"gte": "2026-12-01T00:00:00Z"}})
        ));
        assert!(!may(
            serde_json::json!({"@timestamp": {"gt": "2026-11-30T23:59:59Z"}})
        ));
        assert!(may(
            serde_json::json!({"@timestamp": {"lte": "2026-11-30T00:00:00Z"}})
        ));
        assert!(!may(
            serde_json::json!({"@timestamp": {"lt": "2026-11-30T00:00:00Z"}})
        ));
        assert!(!may(
            serde_json::json!({"@timestamp.keyword": {"lt": "2026-11-01"}})
        ));
        // Integers, with `gt`/`lt` folded into inclusive bounds.
        assert!(may(serde_json::json!({"status": {"gte": "404"}})));
        assert!(!may(serde_json::json!({"status": {"gt": "404"}})));
        assert!(!may(
            serde_json::json!({"status": {"gte": "500", "lt": "600"}})
        ));
        assert!(!may(
            serde_json::json!({"status": {"gte": "300", "lt": "300"}})
        ));
        assert!(
            may(serde_json::json!({"status": {"gte": "not a number"}})),
            "ignored bound"
        );
        // Floats.
        assert!(may(serde_json::json!({"size": {"lte": "0.5"}})));
        assert!(!may(serde_json::json!({"size": {"lt": "0.4999"}})));
        assert!(!may(serde_json::json!({"size": {"gt": "10.001"}})));
        // Lowercase keywords.
        assert!(!may(serde_json::json!({"level": {"gt": "x"}})));
        assert!(may(
            serde_json::json!({"level": {"gte": "info", "lte": "info"}})
        ));
        // Fields are OR'd; an absent field, or no stats, never prunes.
        assert!(may(
            serde_json::json!({"status": {"gt": "999"}, "size": {"lte": "1"}})
        ));
        assert!(may(serde_json::json!({"missing": {"gt": "1"}})));
        let clause = range(serde_json::json!({"status": {"gt": "999"}}));
        assert!(
            segment_may_match(&clause, Some(&HashMap::new())),
            "blooms alone"
        );
        // Inside bool: `must` prunes, `must_not` does not.
        let must: FilterClause = serde_json::from_value(serde_json::json!({"bool": {
            "must": [{"range": {"status": {"gte": "500"}}}]}}))
        .unwrap();
        assert!(!footer_may_match(&must, &footer));
        let must_not: FilterClause = serde_json::from_value(serde_json::json!({"bool": {
            "must_not": [{"range": {"status": {"gte": "0"}}}]}}))
        .unwrap();
        assert!(footer_may_match(&must_not, &footer));
    }

    #[test]
    fn footer_may_match_prunes_geo_on_geo_bounds() {
        let nyc_stats = FilterColumnStats {
            values: 100,
            docs: 100,
            distinct: 100,
            geo_bounds: Some([40.5, 40.9, -74.2, -73.7]),
            ..Default::default()
        };
        let nyc = range_footer(vec![("loc", FilterColumnKind::String, nyc_stats)]);

        let clause = |v: serde_json::Value| -> FilterClause { serde_json::from_value(v).unwrap() };

        // Overlapping box keeps NYC segment; Paris box prunes it (for both search and delete).
        let nyc_box = clause(serde_json::json!({
            "geo_bounding_box": {"loc": {"top_left": {"lat": 41.0, "lon": -74.5}, "bottom_right": {"lat": 40.6, "lon": -73.8}}}
        }));
        let paris_box = clause(serde_json::json!({
            "geo_bounding_box": {"loc": {"top": 49.0, "left": 2.0, "bottom": 48.5, "right": 2.6}}
        }));
        assert!(footer_may_match(&nyc_box, &nyc));
        assert!(!footer_may_match(&paris_box, &nyc));
        assert!(!footer_stats_may_match(&paris_box, &nyc));

        // Antimeridian box prunes NYC (lon ~ -74) but keeps Tokyo (lon ~ 139..140 -> wait, check Fiji lon 175).
        let fiji_box = clause(serde_json::json!({
            "geo_bounding_box": {"loc": {"top": 50.0, "left": 170.0, "bottom": -50.0, "right": -170.0}}
        }));
        assert!(!footer_may_match(&fiji_box, &nyc));
        let fiji_stats = FilterColumnStats {
            geo_bounds: Some([-18.5, -17.5, -179.0, -177.0]),
            ..Default::default()
        };
        let fiji = range_footer(vec![("loc", FilterColumnKind::String, fiji_stats)]);
        assert!(footer_may_match(&fiji_box, &fiji));

        // Polygon and geo_distance also prune on geo_bounds.
        let paris_poly = clause(serde_json::json!({
            "geo_polygon": {"loc": {"points": [{"lat": 48.8, "lon": 2.2}, {"lat": 48.8, "lon": 2.5}, {"lat": 49.0, "lon": 2.35}]}}
        }));
        assert!(!footer_may_match(&paris_poly, &nyc));
        let nyc_poly = clause(serde_json::json!({
            "geo_polygon": {"loc": {"type": "Polygon", "coordinates": [[[-74.3, 40.4], [-73.6, 40.4], [-73.6, 41.0], [-74.3, 41.0], [-74.3, 40.4]]]}}
        }));
        assert!(footer_may_match(&nyc_poly, &nyc));

        let paris_dist = clause(serde_json::json!({
            "geo_distance": {"distance": "50km", "loc": {"lat": 48.8566, "lon": 2.3522}}
        }));
        assert!(!footer_may_match(&paris_dist, &nyc));
        let nyc_dist = clause(serde_json::json!({
            "geo_distance": {"distance": "50km", "loc": {"lat": 40.7128, "lon": -74.0060}}
        }));
        assert!(footer_may_match(&nyc_dist, &nyc));

        // Missing geo_bounds never prunes.
        let no_geo = range_footer(vec![(
            "loc",
            FilterColumnKind::String,
            FilterColumnStats::default(),
        )]);
        assert!(footer_may_match(&paris_box, &no_geo));

        // SearchQuery::filter_column_fields & validate with _geo_distance sort.
        let q: SearchQuery = serde_json::from_value(serde_json::json!({
            "query_text": "coffee",
            "filter": {"bool": {"must": [
                {"geo_bounding_box": {"loc_a": {"top": 41.0, "left": -75.0, "bottom": 40.0, "right": -73.0}}},
                {"geo_polygon": {"loc_b": {"points": [{"lat": 40.0, "lon": -75.0}, {"lat": 40.0, "lon": -73.0}, {"lat": 41.0, "lon": -74.0}]}}}
            ]}},
            "sort": [{"_geo_distance": {"loc_c": {"lat": 40.7, "lon": -74.0}, "order": "asc", "unit": "km"}}]
        }))
        .unwrap();
        assert!(q.validate().is_ok());
        assert!(!sort_is_by_score(&q.sort));
        let cols: Vec<String> = q.filter_column_fields().into_iter().collect();
        assert_eq!(cols, vec!["loc_a", "loc_b", "loc_c"]);

        // rank_by rejects _geo_distance sort.
        let bad: SearchQuery = serde_json::from_value(serde_json::json!({
            "query_text": "coffee",
            "rank_by": {"functions": [{"field_value": {"field": "rating"}}]},
            "sort": [{"_geo_distance": {"loc": {"lat": 40.7, "lon": -74.0}}}]
        }))
        .unwrap();
        assert!(matches!(bad.validate(), Err(KoshaError::InvalidQuery(_))));
    }

    /// Stats that cannot bound every value a range compares never prune:
    /// a string column that may hold a list (its elements are compared,
    /// not its text), a float column with non-finite values, or a bound
    /// longer than the stats keep.
    #[test]
    fn footer_may_match_keeps_range_when_stats_cannot_prove_it() {
        use FilterStatValue::{Float, String as Str};
        for (min, max) in [
            ("2026-01-01", "[\"zzz\"]"),
            ("[\"a\"]", "x"),
            (" [\"zzz\"]", "2026"),
            ("", "2026"),
            ("2026", "\u{a0}[\"zzz\"]"),
        ] {
            let footer = range_footer(vec![(
                "tags",
                FilterColumnKind::String,
                bounds(Str(min.into()), Str(max.into())),
            )]);
            let clause = range(serde_json::json!({"tags": {"gte": "zz"}}));
            assert!(footer_may_match(&clause, &footer), "{min:?}..{max:?}");
        }
        let mut stats = bounds(Float(0.0), Float(1.0));
        stats.non_finite = true;
        let footer = range_footer(vec![("x", FilterColumnKind::Float, stats)]);
        assert!(footer_may_match(
            &range(serde_json::json!({"x": {"gt": "5"}})),
            &footer
        ));
        // A float bound one ULP inside the stats, as a JSON round trip of
        // the footer can produce, still keeps the segment holding it.
        let footer = range_footer(vec![(
            "x",
            FilterColumnKind::Float,
            bounds(Float(0.1), Float(0.3_f64.next_down())),
        )]);
        assert!(footer_may_match(
            &range(serde_json::json!({"x": {"gte": "0.3"}})),
            &footer
        ));
        assert!(footer_may_match(
            &range(serde_json::json!({"x": {"lte": 0.1_f64.next_down().to_string()}})),
            &footer
        ));
        // A numeric `prefix`/`glob` is a 400 at evaluation, so a range in
        // the same filter must not prune the segment that reports it.
        let footer = range_footer(vec![(
            "status",
            FilterColumnKind::Integer,
            bounds(FilterStatValue::Integer(200), FilterStatValue::Integer(299)),
        )]);
        for pattern in [
            serde_json::json!({"prefix": {"status": "5"}}),
            serde_json::json!({"glob": {"status": "5*"}}),
        ] {
            let clause: FilterClause = serde_json::from_value(serde_json::json!({
                "bool": {"must": [{"range": {"status": {"gte": "500"}}}, pattern]}
            }))
            .unwrap();
            assert!(footer_may_match(&clause, &footer), "{clause:?}");
        }
        let mut stats = bounds(Str("a".into()), Str("b".into()));
        stats.max = None;
        let footer = range_footer(vec![("k", FilterColumnKind::String, stats)]);
        assert!(footer_may_match(
            &range(serde_json::json!({"k": {"gt": "c"}})),
            &footer
        ));
    }

    #[test]
    fn segment_may_match_prunes_absent_matter() {
        let blooms = HashMap::from([("matterId".into(), BloomFilter::build(["m1"]))]);
        let keep = FilterClause::Term {
            term: HashMap::from([("matterId".into(), "m1".into())]),
        };
        let skip = FilterClause::Term {
            term: HashMap::from([("matterId".into(), "m2".into())]),
        };
        assert!(segment_may_match(&keep, Some(&blooms)));
        assert!(!segment_may_match(&skip, Some(&blooms)));
        assert!(segment_may_match(&skip, None), "legacy footer never pruned");
    }

    #[test]
    fn segment_may_match_terms_and_bool() {
        let blooms = HashMap::from([
            ("matterId".into(), BloomFilter::build(["m1"])),
            ("tag".into(), BloomFilter::build(["alpha"])),
        ]);
        let terms = FilterClause::Terms {
            terms: HashMap::from([("matterId".into(), vec!["m2".into(), "m1".into()])]),
        };
        assert!(segment_may_match(&terms, Some(&blooms)));

        let terms_miss = FilterClause::Terms {
            terms: HashMap::from([("matterId".into(), vec!["m9".into()])]),
        };
        assert!(!segment_may_match(&terms_miss, Some(&blooms)));

        let must = FilterClause::Bool {
            bool: BoolFilter {
                must: vec![
                    FilterClause::Term {
                        term: HashMap::from([("matterId".into(), "m1".into())]),
                    },
                    FilterClause::Term {
                        term: HashMap::from([("tag".into(), "missing".into())]),
                    },
                ],
                must_not: vec![],
                should: vec![],
                minimum_should_match: 1,
            },
        };
        assert!(!segment_may_match(&must, Some(&blooms)));
    }

    /// A key under a directory that does not exist yet (`_warmset/query.json`
    /// on a fresh query pod) is written, not refused with NotFound.
    #[test]
    fn local_storage_write_creates_missing_parent_directories() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-core-test-write-creates-parent-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let storage = LocalStorage::new(dir.clone());
        storage.write("_warmset/query.json", b"{}").unwrap();
        assert_eq!(storage.read("_warmset/query.json").unwrap(), b"{}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Regression test for the staging incident this generalizes PR #45's
    /// fix for: `SegmentWriter::finalize()` (and every other caller of
    /// `StorageBackend::write`, e.g. WAL, the S3-hydration local cache
    /// mirror) rewrites files through `LocalStorage::write`. A reader
    /// racing a rewrite of the same path must never observe a
    /// truncated/torn file — before `atomic_write`, plain `fs::write`
    /// (truncate then fill) could hand back anywhere from 0 bytes up to a
    /// partial mix, which is exactly how staging ended up with 0-byte
    /// `doc_store.bin`/`footer.json` in already-published, already-synced
    /// segments.
    #[test]
    fn concurrent_local_storage_write_never_yields_truncated_read() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-core-test-atomic-write-race-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        std::fs::create_dir_all(&dir).unwrap();

        let content_a = vec![b'a'; 5_000];
        let content_b = vec![b'b'; 9_000];
        LocalStorage::new(dir.clone())
            .write("segment.bin", &content_a)
            .unwrap();

        let (writer_dir, reader_dir) = (dir.clone(), dir.clone());
        let (a, b) = (content_a.clone(), content_b.clone());
        let writer = std::thread::spawn(move || {
            let backend = LocalStorage::new(writer_dir);
            for i in 0..200 {
                let data = if i % 2 == 0 { &a } else { &b };
                backend.write("segment.bin", data).unwrap();
            }
        });
        let reader = std::thread::spawn(move || {
            let backend = LocalStorage::new(reader_dir);
            for _ in 0..200 {
                let data = backend.read("segment.bin").unwrap();
                assert!(
                    data == content_a || data == content_b,
                    "read a torn/truncated write: {} bytes (expected {} or {})",
                    data.len(),
                    content_a.len(),
                    content_b.len()
                );
            }
        });
        writer.join().unwrap();
        reader.join().unwrap();

        let leftover: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains(".tmp."))
            .collect();
        assert!(
            leftover.is_empty(),
            "leftover temp files after atomic_write: {leftover:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A fill that fails part-way (`ENOSPC`, a broken download stream)
    /// leaves the published file as it was and no temp file behind.
    #[test]
    fn failed_atomic_write_keeps_the_old_file_and_removes_its_temp() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-core-test-atomic-write-fail-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("doc_store.bin");
        std::fs::write(&path, b"complete").unwrap();

        let result = atomic_write_with(&path, |tmp| {
            std::fs::write(tmp, b"par")?;
            Err(std::io::Error::other("no space left on device"))
        });
        assert!(result.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"complete");
        let names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            names,
            vec!["doc_store.bin".to_string()],
            "no temp file left"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod bm25_overrides {
    //! Issue #247: per-request BM25 parameters.
    use super::*;

    fn query(json: &str) -> SearchQuery {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn absent_params_defer_to_the_segment() {
        let q = query(r#"{"query_text": "x"}"#);
        assert_eq!(q.bm25_params, Bm25Overrides::default());
        let seg = Bm25Params { k1: 2.0, b: 0.2 };
        let p = q.bm25_params.resolve(&seg);
        assert_eq!((p.k1, p.b), (2.0, 0.2));
    }

    #[test]
    fn full_and_partial_params_parse() {
        // The pre-#247 wire shape (both keys) still parses unchanged.
        let q = query(r#"{"query_text": "x", "bm25_params": {"k1": 1.2, "b": 0.75}}"#);
        assert_eq!(q.bm25_params, Bm25Overrides::new(1.2, 0.75));
        let q = query(r#"{"query_text": "x", "bm25_params": {"b": 0.0}}"#);
        let p = q.bm25_params.resolve(&Bm25Params::default());
        assert_eq!((p.k1, p.b), (1.2, 0.0));
    }

    #[test]
    fn stats_scope_parses_and_defaults() {
        let q = query(r#"{"query_text": "x"}"#);
        assert_eq!(q.bm25_params.stats, None);
        let q = query(r#"{"query_text": "x", "bm25_params": {"stats": "segment"}}"#);
        assert_eq!(q.bm25_params.stats, Some(Bm25StatsScope::Segment));
        let q = query(r#"{"query_text": "x", "bm25_params": {"stats": "namespace", "b": 0.5}}"#);
        assert_eq!(q.bm25_params.stats, Some(Bm25StatsScope::Namespace));
        assert_eq!(q.bm25_params.b, Some(0.5));
        assert!(serde_json::from_str::<SearchQuery>(
            r#"{"query_text": "x", "bm25_params": {"stats": "shard"}}"#
        )
        .is_err());
        assert_eq!(
            Bm25StatsScope::parse(" Segment "),
            Some(Bm25StatsScope::Segment)
        );
        assert_eq!(Bm25StatsScope::parse("bogus"), None);
        let v = serde_json::to_value(Bm25Overrides {
            stats: Some(Bm25StatsScope::Segment),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(v, serde_json::json!({"stats": "segment"}));
    }

    #[test]
    fn default_overrides_serialize_empty() {
        // Keeps result-cache keys and fan-out payloads small, and an older
        // node reading this falls back to its own 1.2 / 0.75 default.
        let v = serde_json::to_value(Bm25Overrides::default()).unwrap();
        assert_eq!(v, serde_json::json!({}));
    }

    #[test]
    fn ranges_are_validated() {
        for ok in [
            Bm25Overrides::default(),
            Bm25Overrides::new(0.0, 0.0),
            Bm25Overrides::new(0.0, 1.0),
            Bm25Overrides::new(1e6, 0.5),
        ] {
            assert!(ok.validate().is_ok(), "{ok:?}");
        }
        for bad in [
            Bm25Overrides::new(-1.0, 0.5),
            Bm25Overrides::new(f64::NAN, 0.5),
            Bm25Overrides::new(f64::INFINITY, 0.5),
            Bm25Overrides::new(1.2, -0.1),
            Bm25Overrides::new(1.2, 1.5),
            Bm25Overrides {
                k1: None,
                b: Some(f64::NAN),
                stats: None,
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?}");
        }
        let q = query(r#"{"query_text": "x", "bm25_params": {"b": 2}}"#);
        assert!(matches!(q.validate(), Err(KoshaError::InvalidQuery(_))));
    }
}

#[cfg(test)]
mod filter_column_field_tests {
    //! #244: which filter columns a query reads decides which column files
    //! a query node hydrates, so a field it misses would be filtered
    //! against a column that was never fetched.
    use super::*;

    #[test]
    fn filter_column_fields_covers_every_clause_that_reads_columns() {
        let q: SearchQuery = serde_json::from_value(serde_json::json!({
            "query_text": "x",
            "filter": {"bool": {
                "must": [{"term": {"a.keyword": "1"}}],
                "must_not": [{"range": {"b": {"gte": "2"}}}],
                "should": [{"exists": {"field": "c"}}, {"terms": {"d": ["e"]}}]}},
            "knn": {"field": "v", "vector": [1.0], "filter": {"term": {"k": "1"}}},
            "sort": [{"s": {"order": "asc"}}, {"_score": {"order": "desc"}}, {"_id": {"order": "asc"}}],
            "collapse": {"field": "g"},
            "aggs": {
                "t": {"terms": {"field": "h"}},
                "c": {"cardinality": {"field": "i"}},
                "p": {"composite": {"size": 10, "sources": [{"x": {"terms": {"field": "j"}}}]}}
            }
        }))
        .unwrap();
        let got: Vec<String> = q.filter_column_fields().into_iter().collect();
        assert_eq!(
            got,
            [
                "a",
                "a.keyword",
                "b",
                "c",
                "d",
                "g",
                "h",
                "i",
                "j",
                "k",
                "s"
            ]
        );
        let plain: SearchQuery =
            serde_json::from_value(serde_json::json!({"query_text": "x"})).unwrap();
        assert!(plain.filter_column_fields().is_empty());
    }

    /// `limit_per`, `rank_by` and `geo_distance` read filter columns too:
    /// a query node that hydrated only the columns this set names must
    /// still hold them, or they would silently read as absent.
    #[test]
    fn filter_column_fields_covers_limit_per_rank_by_and_geo() {
        let q: SearchQuery = serde_json::from_value(serde_json::json!({
            "query_text": "x",
            "filter": {"geo_distance": {"distance": "10km", "loc": "0,0"}},
            "limit_per": {"field": "author.keyword", "max": 1},
            "rank_by": {"functions": [
                {"field_value": {"field": "votes", "modifier": "log1p"}},
                {"decay": {"field": "published", "function": "exp",
                           "origin": "2026-01-01", "scale": "30d"}}
            ]}
        }))
        .unwrap();
        assert!(q.needs_filter_columns());
        let got: Vec<String> = q.filter_column_fields().into_iter().collect();
        assert_eq!(
            got,
            ["author", "author.keyword", "loc", "published", "votes"]
        );
    }

    #[test]
    fn column_file_names() {
        assert_eq!(filter_column_file_name(7), "filters-007.col");
        assert_eq!(filter_column_file_name(1234), "filters-1234.col");
        for yes in [
            "filters.toc",
            "filters.pack",
            "filters-000.col",
            "filters-1234.col",
        ] {
            assert!(is_filter_column_file(yes), "{yes}");
        }
        for no in [
            "filters.bin",
            "filters-.col",
            "filters-a1.col",
            "filters-001.col.tmp",
        ] {
            assert!(!is_filter_column_file(no), "{no}");
        }
    }
}

#[cfg(test)]
mod aggregation_parsing {
    //! Issues #196 / #218 / #202: aggregations parse by their single type
    //! key, so a misspelled or unsupported type is an error, the existing
    //! JSON of `terms` / `cardinality` / `composite` is unchanged, and only
    //! metric aggregations nest under a bucket aggregation.
    use super::*;
    use std::collections::HashMap;

    fn parse(s: &str) -> Result<Aggregation, serde_json::Error> {
        serde_json::from_str(s)
    }

    #[test]
    fn existing_bucket_aggregations_round_trip_byte_for_byte() {
        for json in [
            r#"{"terms":{"field":"documentId","size":1000}}"#,
            r#"{"cardinality":{"field":"documentId","precision_threshold":40000}}"#,
            r#"{"composite":{"size":2,"sources":[{"label":{"terms":{"field":"color"}}}],"after":{"label":"x"}}}"#,
            r#"{"composite":{"size":2,"sources":[{"label":{"terms":{"field":"color"}}}]}}"#,
        ] {
            let agg = parse(json).unwrap();
            assert_eq!(serde_json::to_string(&agg).unwrap(), json);
        }
        // Defaults still apply.
        let Aggregation::Terms { terms, aggs } = parse(r#"{"terms":{"field":"f"}}"#).unwrap()
        else {
            panic!("expected terms");
        };
        assert_eq!(terms.size, 10);
        assert!(aggs.is_none());
    }

    #[test]
    fn metric_aggregations_parse_and_round_trip() {
        for (json, kind) in [
            (r#"{"min":{"field":"price"}}"#, MetricKind::Min),
            (r#"{"max":{"field":"price"}}"#, MetricKind::Max),
            (r#"{"sum":{"field":"price"}}"#, MetricKind::Sum),
            (r#"{"avg":{"field":"price"}}"#, MetricKind::Avg),
            (
                r#"{"value_count":{"field":"price"}}"#,
                MetricKind::ValueCount,
            ),
        ] {
            let agg = parse(json).unwrap();
            let (parsed_kind, field) = agg.metric().unwrap();
            assert_eq!(parsed_kind, kind);
            assert_eq!(field, "price");
            assert_eq!(agg.type_name(), kind.name());
            assert_eq!(serde_json::to_string(&agg).unwrap(), json);
        }
    }

    #[test]
    fn percentiles_parse_with_defaults_and_round_trip() {
        let agg = parse(r#"{"percentiles":{"field":"latency"}}"#).unwrap();
        let (kind, field) = agg.metric().unwrap();
        assert_eq!(kind, MetricKind::Percentiles);
        assert_eq!(field, "latency");
        assert_eq!(agg.type_name(), "percentiles");
        let Aggregation::Percentiles { percentiles } = &agg else {
            panic!("expected percentiles");
        };
        assert_eq!(
            percentiles.percents,
            [1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0]
        );
        assert!(percentiles.keyed);
        // Round trip: defaults are written out, `keyed: true` is not.
        let json = serde_json::to_string(&agg).unwrap();
        assert!(!json.contains("keyed"), "{json}");
        let again = parse(&json).unwrap();
        assert_eq!(serde_json::to_string(&again).unwrap(), json);

        let agg =
            parse(r#"{"percentiles":{"field":"latency","percents":[50,99.9],"keyed":false}}"#)
                .unwrap();
        let Aggregation::Percentiles { percentiles } = &agg else {
            panic!("expected percentiles");
        };
        assert_eq!(percentiles.percents, [50.0, 99.9]);
        assert!(!percentiles.keyed);
        assert!(serde_json::to_string(&agg)
            .unwrap()
            .contains(r#""keyed":false"#));
    }

    #[test]
    fn percentile_keys_match_elasticsearch() {
        for (percent, key) in [
            (1.0, "1.0"),
            (50.0, "50.0"),
            (99.9, "99.9"),
            (99.99, "99.99"),
            (0.0, "0.0"),
            (100.0, "100.0"),
        ] {
            assert_eq!(AggPercentiles::key(percent), key);
        }
    }

    #[test]
    fn invalid_percentiles_are_rejected() {
        for (json, needle) in [
            (
                r#"{"percentiles":{"field":"a","percents":[]}}"#,
                "must not be empty",
            ),
            (
                r#"{"percentiles":{"field":"a","percents":[50,101]}}"#,
                "between 0 and 100",
            ),
            (
                r#"{"percentiles":{"field":"a","percents":[-1]}}"#,
                "between 0 and 100",
            ),
            (
                r#"{"percentiles":{"field":"a","tdigest":{"compression":200}}}"#,
                "`tdigest` is not supported yet",
            ),
            (
                r#"{"percentiles":{"field":"a","hdr":{"number_of_significant_value_digits":3}}}"#,
                "`hdr` is not supported yet",
            ),
            (
                r#"{"percentiles":{"field":"a","missing":0}}"#,
                "`missing` is not supported yet",
            ),
            (
                r#"{"percentiles":{"field":"a","percent":[50]}}"#,
                "in `percentiles` aggregation",
            ),
            (r#"{"percentiles":{}}"#, "in `percentiles` aggregation"),
            (
                r#"{"percentiles":{"field":"a"},"aggs":{"m":{"min":{"field":"a"}}}}"#,
                "cannot have sub-aggregations",
            ),
        ] {
            let err = parse(json).unwrap_err().to_string();
            assert!(err.contains(needle), "{json}: {err}");
        }
        let too_many: Vec<u32> = (0..=MAX_PERCENTS as u32).map(|i| i % 100).collect();
        let err = parse(
            &serde_json::json!({"percentiles": {"field": "a", "percents": too_many}}).to_string(),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("at most 100"), "{err}");

        // A value built in code is checked by `validate`, also when nested.
        let nested = Aggregation::Terms {
            terms: AggTerms {
                field: "c".into(),
                size: 10,
                min_doc_count: None,
                missing: None,
                order: None,
            },
            aggs: Some(
                [(
                    "p".to_string(),
                    Aggregation::Percentiles {
                        percentiles: AggPercentiles {
                            field: "a".into(),
                            percents: vec![150.0],
                            keyed: true,
                        },
                    },
                )]
                .into(),
            ),
        };
        let err = nested.validate("by_c").unwrap_err();
        assert!(err.contains("between 0 and 100"), "{err}");
    }

    #[test]
    fn percentiles_nest_under_bucket_aggregations() {
        let agg = parse(
            r#"{"terms":{"field":"c"},"aggs":{"p":{"percentiles":{"field":"a","percents":[50]}}}}"#,
        )
        .unwrap();
        let subs = agg.sub_aggregations().unwrap();
        assert_eq!(subs["p"].metric().unwrap().0, MetricKind::Percentiles);
    }

    #[test]
    fn unknown_or_misspelled_types_are_rejected_with_the_valid_list() {
        for (json, needle) in [
            (
                r#"{"percentile_ranks":{"field":"price","values":[50]}}"#,
                "unknown aggregation type `percentile_ranks`",
            ),
            (r#"{"average":{"field":"price"}}"#, "did you mean `avg`"),
            (
                r#"{"term":{"field":"price"}}"#,
                "unknown aggregation type `term`",
            ),
            (r#"{}"#, "aggregation has no type"),
            (r#"[]"#, "must be a JSON object"),
        ] {
            let err = parse(json).unwrap_err().to_string();
            assert!(err.contains(needle), "{json}: {err}");
            if needle.starts_with("unknown") || needle.starts_with("did") {
                assert!(err.contains("value_count"), "{json}: {err}");
            }
        }
        let err = parse(r#"{"min":{"field":"a"},"max":{"field":"a"}}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("exactly one type"), "{err}");
        let err = parse(r#"{"min":{"field":"a","missing":0}}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("in `min` aggregation"), "{err}");
    }

    #[test]
    fn metric_sub_aggregations_nest_under_terms_and_composite() {
        let agg =
            parse(r#"{"terms":{"field":"category"},"aggs":{"total":{"sum":{"field":"amount"}}}}"#)
                .unwrap();
        let subs = agg.sub_aggregations().unwrap();
        assert_eq!(subs["total"].metric().unwrap().0, MetricKind::Sum);
        let json = serde_json::to_value(&agg).unwrap();
        assert_eq!(json["aggs"]["total"]["sum"]["field"], "amount");

        let agg = parse(
            r#"{"composite":{"size":5,"sources":[{"c":{"terms":{"field":"category"}}}]},
                "aggregations":{"avg_amount":{"avg":{"field":"amount"}}}}"#,
        )
        .unwrap();
        assert!(agg.sub_aggregations().unwrap().contains_key("avg_amount"));
    }

    #[test]
    fn nested_bucket_aggregations_parse_and_misplaced_aggs_are_rejected() {
        // Nested bucket sub-aggregations (`date_histogram` -> `terms`, etc.) are supported (#706).
        let nested =
            parse(r#"{"date_histogram":{"field":"@timestamp","interval":"1m"},"aggs":{"by_level":{"terms":{"field":"level"}}}}"#)
                .unwrap();
        assert!(nested.validate("over_time").is_ok());
        assert!(parse(r#"{"stats":{"field":"latency"}}"#).is_ok());
        assert!(parse(r#"{"extended_stats":{"field":"latency","sigma":3}}"#).is_ok());
        assert!(parse(r#"{"filters":{"filters":{"errs":{"term":{"level":"ERROR"}}}}}"#).is_ok());
        let err = parse(r#"{"min":{"field":"a"},"aggs":{"x":{"max":{"field":"b"}}}}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("cannot have sub-aggregations"), "{err}");
        let err = parse(r#"{"terms":{"field":"a"},"aggs":{},"aggregations":{}}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("both `aggs` and `aggregations`"), "{err}");
        let err = parse(r#"{"terms":{"field":"a"},"aggs":{"x":{"bogus":{}}}}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown aggregation type `bogus`"), "{err}");
    }

    #[test]
    fn search_query_validate_rejects_excessive_bucket_nesting_depth() {
        let mut query: SearchQuery = serde_json::from_str(r#"{"query_text":""}"#).unwrap();
        let make_terms = |field: &str, child: Option<Aggregation>| Aggregation::Terms {
            terms: AggTerms {
                field: field.into(),
                size: 10,
                min_doc_count: None,
                missing: None,
                order: None,
            },
            aggs: child.map(|c| HashMap::from([("sub".into(), c)])),
        };
        // Depth 5 exceeds MAX_AGG_DEPTH (4).
        let deep = make_terms(
            "l1",
            Some(make_terms(
                "l2",
                Some(make_terms(
                    "l3",
                    Some(make_terms("l4", Some(make_terms("l5", None)))),
                )),
            )),
        );
        query.aggs.insert("outer".into(), deep);
        let err = query.validate().unwrap_err().to_string();
        assert!(err.contains("nesting depth"), "{err}");
    }

    #[test]
    fn histogram_aggregations_parse_round_trip_and_take_metric_sub_aggs() {
        for json in [
            r#"{"histogram":{"field":"bytes","interval":1024.0}}"#,
            r#"{"histogram":{"field":"bytes","interval":0.5,"offset":-3.0,"min_doc_count":1}}"#,
            r#"{"date_histogram":{"field":"sentAt","fixed_interval":"1h"}}"#,
            r#"{"date_histogram":{"field":"sentAt","calendar_interval":"1w","offset":"+6h","min_doc_count":2}}"#,
            r#"{"date_histogram":{"field":"sentAt","fixed_interval":"30s","offset":1500}}"#,
        ] {
            let agg = parse(json).unwrap();
            assert_eq!(serde_json::to_string(&agg).unwrap(), json);
            assert!(agg.validate("x").is_ok());
        }
        let agg = parse(r#"{"histogram":{"field":"bytes","interval":1024}}"#).unwrap();
        assert_eq!(agg.type_name(), "histogram");
        let Aggregation::Histogram { histogram, .. } = &agg else {
            panic!("expected histogram");
        };
        assert_eq!((histogram.offset, histogram.min_doc_count), (0.0, 0));

        let agg = parse(
            r#"{"date_histogram":{"field":"sentAt","fixed_interval":"1d"},
                "aggs":{"total":{"sum":{"field":"amount"}}}}"#,
        )
        .unwrap();
        assert_eq!(agg.type_name(), "date_histogram");
        assert!(agg.sub_aggregations().unwrap().contains_key("total"));
        let nested = parse(
            r#"{"histogram":{"field":"b","interval":1},"aggs":{"x":{"histogram":{"field":"b","interval":1}}}}"#,
        )
        .unwrap();
        assert_eq!(nested.type_name(), "histogram");
        assert!(nested.sub_aggregations().unwrap().contains_key("x"));
        let err = parse(r#"{"sum":{"field":"b"},"aggs":{"x":{"sum":{"field":"b"}}}}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("bucket aggregations"), "{err}");
    }

    #[test]
    fn histogram_aggregations_reject_garbage() {
        for (json, needle) in [
            (
                r#"{"histogram":{"field":"b","interval":0}}"#,
                "greater than 0",
            ),
            (
                r#"{"histogram":{"field":"b","interval":-5}}"#,
                "greater than 0",
            ),
            (r#"{"histogram":{"field":"b"}}"#, "missing field `interval`"),
            (
                r#"{"histogram":{"field":"b","interval":"1h"}}"#,
                "in `histogram` aggregation",
            ),
            (
                r#"{"histogram":{"field":"b","interval":1,"min_doc_count":-1}}"#,
                "in `histogram` aggregation",
            ),
            (
                r#"{"histogram":{"field":"b","interval":1,"extended_bounds":{"min":9,"max":0}}}"#,
                "`extended_bounds` `min` (9) is greater than `max` (0)",
            ),
            (
                r#"{"histogram":{"field":"b","interval":1,"hard_bounds":{"min":"a"}}}"#,
                "in `histogram` aggregation",
            ),
            (
                r#"{"histogram":{"field":"b","interval":1,"time_zone":"UTC"}}"#,
                "`time_zone` applies only to `date_histogram`",
            ),
            (
                r#"{"histogram":{"field":"b","interval":1,"keyed":true}}"#,
                "`keyed` is not supported yet",
            ),
            (
                r#"{"histogram":{"field":"b","interval":1,"bogus":1}}"#,
                "unknown field `bogus`",
            ),
            (
                r#"{"date_histogram":{"field":"t","fixed_interval":"1 banana"}}"#,
                "invalid `fixed_interval` \"1 banana\"",
            ),
            (
                r#"{"date_histogram":{"field":"t","fixed_interval":"0h"}}"#,
                "greater than 0",
            ),
            (
                r#"{"date_histogram":{"field":"t","fixed_interval":"-1h"}}"#,
                "fixed_interval",
            ),
            (
                r#"{"date_histogram":{"field":"t","fixed_interval":0}}"#,
                "in `date_histogram` aggregation",
            ),
            (
                r#"{"date_histogram":{"field":"t","calendar_interval":"2M"}}"#,
                "calendar intervals take a single unit",
            ),
            (
                r#"{"date_histogram":{"field":"t","fixed_interval":"1M"}}"#,
                "use `calendar_interval`",
            ),
            (
                r#"{"date_histogram":{"field":"t"}}"#,
                "needs `fixed_interval`",
            ),
            (
                r#"{"date_histogram":{"field":"t","interval":"1 banana"}}"#,
                "invalid `fixed_interval` \"1 banana\"",
            ),
            (
                r#"{"date_histogram":{"field":"t","fixed_interval":"1h","time_zone":"Europe/Atlantis"}}"#,
                "unknown `time_zone` \"Europe/Atlantis\"",
            ),
            (
                r#"{"date_histogram":{"field":"t","fixed_interval":"1h","hard_bounds":{"min":"2024-02-01","max":"2024-01-01"}}}"#,
                "`hard_bounds` `min` (2024-02-01T00:00:00.000Z) is after `max`",
            ),
            (
                r#"{"date_histogram":{"field":"t","fixed_interval":"1h","extended_bounds":{"min":"soon"}}}"#,
                "`extended_bounds` `min` must be a date",
            ),
            (
                r#"{"date_histogram":{"field":"t","fixed_interval":"1h","format":"yyyy"}}"#,
                "`format` \"yyyy\" is not supported yet",
            ),
            (
                r##"{"histogram":{"field":"n","interval":10,"format":"#.##"}}"##,
                "in `histogram` aggregation: `format` is not supported yet",
            ),
            (
                r#"{"date_histogram":{"field":"t","fixed_interval":"1h","offset":"soon"}}"#,
                "invalid `date_histogram` `offset`",
            ),
        ] {
            let err = parse(json).unwrap_err().to_string();
            assert!(err.contains(needle), "{json}: {err}");
        }
    }

    #[test]
    fn bucket_sub_results_serialize_inline_and_round_trip() {
        let bucket = AggBucket {
            key: "k".into(),
            doc_count: 2,
            sub_aggregations: std::collections::BTreeMap::from([(
                "total".to_string(),
                serde_json::json!({"value": 3.5}),
            )]),
        };
        let json = serde_json::to_value(&bucket).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"key":"k","doc_count":2,"total":{"value":3.5}})
        );
        let back: AggBucket = serde_json::from_value(json).unwrap();
        assert_eq!(back.sub_aggregations["total"]["value"], 3.5);
        // No sub-aggregations: the historical shape exactly.
        let plain = AggBucket {
            key: "k".into(),
            doc_count: 2,
            ..Default::default()
        };
        assert_eq!(
            serde_json::to_string(&plain).unwrap(),
            r#"{"key":"k","doc_count":2}"#
        );
    }
}

#[cfg(test)]
mod rerank_spec {
    //! Issue #251: request-level checks and the first-stage query.
    use super::*;

    fn query(json: &str) -> SearchQuery {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn defaults_and_first_stage_query() {
        let q = query(
            r#"{"query_text": "breach", "from": 5, "max_results": 5,
                "source_includes": ["title"], "source_excludes": ["body", "emb"],
                "rerank": {"provider": "cohere", "field": "body"}}"#,
        );
        assert!(q.validate().is_ok());
        assert_eq!(q.rerank_top_n(), Some(10));
        assert_eq!(q.rerank_query_text(), Some("breach"));
        let first = q.first_stage_query().unwrap();
        assert!(first.rerank.is_none());
        assert_eq!((first.from, first.max_results), (0, 10));
        // The field is fetched for the reranker even when the caller's
        // source filter drops it.
        assert_eq!(first.source_includes.unwrap(), vec!["title", "body"]);
        assert_eq!(first.source_excludes.unwrap(), vec!["emb"]);
        let wildcard = query(
            r#"{"query_text": "breach", "source_excludes": ["bo*", "emb"],
                "rerank": {"provider": "cohere", "field": "body"}}"#,
        );
        let first = wildcard.first_stage_query().unwrap();
        assert_eq!(first.source_excludes.unwrap(), vec!["emb"]);
        assert!(query(r#"{"query_text": "x"}"#)
            .first_stage_query()
            .is_none());
    }

    #[test]
    fn rerank_query_text_falls_back_to_phrase_then_needs_explicit_text() {
        let q = query(
            r#"{"query_text": "", "match_phrase": {"field": "t", "phrase": "material breach"},
                "rerank": {"provider": "p", "field": "t"}}"#,
        );
        assert_eq!(q.rerank_query_text(), Some("material breach"));
        let q = query(
            r#"{"query_text": "", "knn": {"field": "e", "vector": [1.0]},
                "rerank": {"provider": "p", "field": "t"}}"#,
        );
        assert!(matches!(q.validate(), Err(KoshaError::InvalidQuery(_))));
        let q = query(
            r#"{"query_text": "", "knn": {"field": "e", "vector": [1.0]},
                "rerank": {"provider": "p", "field": "t", "query": "termination"}}"#,
        );
        assert!(q.validate().is_ok());
        assert_eq!(q.rerank_query_text(), Some("termination"));
    }

    #[test]
    fn invalid_rerank_requests_are_rejected() {
        for bad in [
            r#""rerank": {"provider": "", "field": "t"}"#,
            r#""rerank": {"provider": "p", "field": ""}"#,
            r#""rerank": {"provider": "p", "field": "t", "model": " "}"#,
            r#""rerank": {"provider": "p", "field": "t", "top_n": 0}"#,
            r#""rerank": {"provider": "p", "field": "t", "top_n": 5}"#,
            r#""rerank": {"provider": "p", "field": "t", "top_n": 1001}"#,
            r#""rerank": {"provider": "p", "field": "t", "timeout_ms": 0}"#,
            r#""rerank": {"provider": "p", "field": "t", "timeout_ms": 60001}"#,
            r#""rerank": {"provider": "p", "field": "t"}, "sort": [{"date": {"order": "asc"}}]"#,
            r#""rerank": {"provider": "p", "field": "t"}, "search_after": ["a"]"#,
            r#""rerank": {"provider": "p", "field": "t", "top_n": 50},
               "knn": {"field": "e", "vector": [1.0]},
               "rank": {"rrf": {"rank_window_size": 20}}"#,
        ] {
            let q = query(&format!(
                r#"{{"query_text": "x", "max_results": 10, {bad}}}"#
            ));
            assert!(
                matches!(q.validate(), Err(KoshaError::InvalidQuery(_))),
                "{bad}"
            );
        }
        // Unknown keys are a parse error (400), not silently ignored.
        assert!(serde_json::from_str::<SearchQuery>(
            r#"{"query_text": "x", "rerank": {"provider": "p", "field": "t", "topn": 5}}"#
        )
        .is_err());
        let ok = query(
            r#"{"query_text": "x", "max_results": 10,
                "knn": {"field": "e", "vector": [1.0]},
                "rank": {"rrf": {"rank_window_size": 50}},
                "rerank": {"provider": "p", "field": "t", "top_n": 50, "timeout_ms": 60000}}"#,
        );
        assert!(ok.validate().is_ok());
    }

    #[test]
    fn absent_rerank_serializes_as_before() {
        // A request without rerank keeps its pre-#251 JSON, so existing
        // result-cache keys and fan-out payloads are unchanged.
        let v = serde_json::to_value(query(r#"{"query_text": "x"}"#)).unwrap();
        assert!(v.get("rerank").is_none());
        let hit: ScoredDocument =
            serde_json::from_str(r#"{"doc_id": "a", "score": 1.0, "fields": []}"#).unwrap();
        let v = serde_json::to_value(hit).unwrap();
        assert!(v.get("fused_score").is_none() && v.get("rerank_score").is_none());
    }
}

#[cfg(test)]
mod knn_query_text {
    use super::*;

    fn knn(json: &str) -> KnnQuery {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn exactly_one_of_vector_vectors_or_query_text() {
        assert!(knn(r#"{"field": "e", "query_text": "red shoes"}"#)
            .validate()
            .is_ok());
        for bad in [
            r#"{"field": "e", "query_text": "x", "vector": [1.0]}"#,
            r#"{"field": "e", "query_text": "x", "vectors": [[1.0]]}"#,
            r#"{"field": "e", "query_text": "  "}"#,
            r#"{"field": "e", "query_text": "x", "scoring": "late_interaction"}"#,
            r#"{"field": "e"}"#,
            r#"{"field": "e", "vectors": [[1.0]], "scoring": "late_interaction", "exact": true}"#,
        ] {
            assert!(knn(bad).validate().is_err(), "{bad}");
        }
    }

    #[test]
    fn absent_fields_serialize_as_before() {
        let v = serde_json::to_value(knn(r#"{"field": "e", "vector": [1.0]}"#)).unwrap();
        assert!(v.get("query_text").is_none() && v.get("embedding_model").is_none());
        let meta: VectorFieldMeta =
            serde_json::from_str(r#"{"name": "e", "dim": 4, "count": 1, "slot": 0}"#).unwrap();
        assert_eq!(meta.embedding_model, None);
        let json = serde_json::to_string(&meta).unwrap();
        assert!(!json.contains("embedding_model"), "{json}");
    }
}

#[cfg(test)]
mod multi_rrf_validation {
    use super::*;

    fn rrf_query(leg: serde_json::Value) -> SearchQuery {
        serde_json::from_value(serde_json::json!({
            "query_text": "",
            "rank_by": {"rrf": {"queries": [leg]}}
        }))
        .unwrap()
    }

    #[test]
    fn a_leg_with_two_lexical_retrievers_is_rejected() {
        assert!(rrf_query(serde_json::json!({"query_text": "alpha"}))
            .validate()
            .is_ok());
        let err = rrf_query(serde_json::json!({
            "query_text": "alpha",
            "wildcard": {"field": "", "pattern": "al*"}
        }))
        .validate()
        .unwrap_err();
        assert!(err.to_string().contains("queries[0]"), "{err}");
    }
}

#[cfg(test)]
mod euclidean_knn_tests {
    use super::*;

    #[test]
    fn euclidean_scoring_parses_and_validates() {
        let q: KnnQuery = serde_json::from_value(serde_json::json!({
            "field": "v", "vector": [1.0, 0.0], "k": 3, "scoring": "euclidean_squared"
        }))
        .unwrap();
        assert!(q.is_euclidean() && !q.is_late_interaction());
        assert!(q.validate().is_ok());
        let bag: KnnQuery = serde_json::from_value(serde_json::json!({
            "field": "v", "vectors": [[1.0]], "scoring": "euclidean_squared"
        }))
        .unwrap();
        assert!(bag.validate().is_err());
    }

    #[test]
    fn footer_distance_metric_round_trips_and_legacy_defaults_to_cosine() {
        // Legacy footer without `distance_metric` parses as cosine and omits it on write.
        let legacy: VectorFieldMeta =
            serde_json::from_str(r#"{"name": "emb", "dim": 8, "count": 10, "slot": 0}"#).unwrap();
        assert_eq!(legacy.distance_metric, DistanceMetric::Cosine);
        let serialized_legacy = serde_json::to_string(&legacy).unwrap();
        assert!(
            !serialized_legacy.contains("distance_metric"),
            "cosine must omit distance_metric for byte-identical legacy footers: {serialized_legacy}"
        );

        // Non-cosine metrics round-trip faithfully.
        for (metric, expected_str) in [
            (DistanceMetric::EuclideanSquared, "euclidean_squared"),
            (DistanceMetric::DotProduct, "dot_product"),
        ] {
            let mut meta = legacy.clone();
            meta.distance_metric = metric;
            let json = serde_json::to_string(&meta).unwrap();
            assert!(json.contains(expected_str), "{json}");
            let back: VectorFieldMeta = serde_json::from_str(&json).unwrap();
            assert_eq!(back, meta);
        }
    }

    #[test]
    fn schema_distance_metric_validation_and_conflict() {
        let euclid: NamespaceSchema = serde_json::from_value(serde_json::json!({
            "embedding": {"distance_metric": "euclidean_squared"},
            "fields": {"emb": {"type": "vector"}}
        }))
        .unwrap();
        let cfg = euclid.resolve().unwrap();
        assert_eq!(
            cfg.distance_metric_for("emb"),
            DistanceMetric::EuclideanSquared
        );
        assert_eq!(
            cfg.distance_metric_for("other"),
            DistanceMetric::EuclideanSquared
        );

        let cosine = NamespaceSchema::default();
        assert!(cosine.distance_metric_conflict(&euclid).is_some());
        assert!(euclid.distance_metric_conflict(&cosine).is_some());
        assert!(euclid.distance_metric_conflict(&euclid).is_none());

        // Per-field metric-only spec works without model/dims, and invalid metric fails.
        let per_field: NamespaceSchema = serde_json::from_value(serde_json::json!({
            "fields": {
                "emb": {"type": "vector", "embedding": {"distance_metric": "dot_product"}}
            }
        }))
        .unwrap();
        let cfg = per_field.resolve().unwrap();
        assert_eq!(cfg.distance_metric_for("emb"), DistanceMetric::DotProduct);
        assert_eq!(cfg.distance_metric_for("other"), DistanceMetric::Cosine);
        assert!(per_field.embedded_fields().next().is_none());

        let bad: NamespaceSchema = serde_json::from_value(serde_json::json!({
            "embedding": {"distance_metric": "euclidean"}
        }))
        .unwrap();
        assert!(bad.resolve().is_err());
    }
}

#[cfg(test)]
mod base64_vector_tests {
    use super::*;

    #[test]
    fn round_trips_little_endian_f32() {
        let v = vec![1.0f32, -0.5, 3.25];
        let encoded = encode_base64_vector(&v);
        assert_eq!(encoded, "AACAPwAAAL8AAFBA");
        assert_eq!(decode_base64_vector(&encoded).unwrap(), v);
    }

    #[test]
    fn rejects_bad_input() {
        assert!(decode_base64_vector("not base64!")
            .unwrap_err()
            .contains("invalid base64"));
        assert!(decode_base64_vector("AAA=")
            .unwrap_err()
            .contains("multiple of 4"));
        let nan = encode_base64_vector(&[f32::NAN]);
        assert!(decode_base64_vector(&nan).unwrap_err().contains("NaN"));
        let inf = encode_base64_vector(&[f32::INFINITY]);
        assert!(decode_base64_vector(&inf).is_err());
    }

    #[test]
    fn normalizes_field_values() {
        let mut value = encode_base64_vector(&[0.5, 2.0]);
        normalize_vector_value(&mut value).unwrap();
        assert_eq!(value, "[0.5,2.0]");
        let mut array = "[1, 2]".to_string();
        normalize_vector_value(&mut array).unwrap();
        assert_eq!(array, "[1, 2]");
    }

    #[test]
    fn knn_query_accepts_either_form() {
        let b64 = encode_base64_vector(&[1.0, 0.0]);
        let q: KnnQuery =
            serde_json::from_str(&format!(r#"{{"field":"v","vector":"{b64}"}}"#)).unwrap();
        assert_eq!(q.vector, [1.0, 0.0]);
        let q: KnnQuery = serde_json::from_str(r#"{"field":"v","vector":[1.0,0.0]}"#).unwrap();
        assert_eq!(q.vector, [1.0, 0.0]);
        assert!(serde_json::from_str::<KnnQuery>(r#"{"field":"v","vector":"AAA="}"#).is_err());
    }
}

#[cfg(test)]
mod id_and_uuid_tests {
    use super::*;

    #[test]
    fn document_ids_accept_non_negative_integers() {
        let id = |json: &str| serde_json::from_str::<DocumentId>(json);
        assert_eq!(id(r#""doc-1""#).unwrap().0, "doc-1");
        assert_eq!(id("1").unwrap(), id(r#""1""#).unwrap());
        assert_eq!(id("18446744073709551615").unwrap().0, u64::MAX.to_string());
        assert!(id("-1").is_err());
        assert!(id("1.5").is_err());
        assert_eq!(serde_json::to_string(&id("7").unwrap()).unwrap(), r#""7""#);
    }

    #[test]
    fn uuids_canonicalize() {
        let want = Some("123e4567-e89b-12d3-a456-426614174000".to_string());
        assert_eq!(canonical_uuid("123E4567-E89B-12D3-A456-426614174000"), want);
        assert_eq!(canonical_uuid("123e4567e89b12d3a456426614174000"), want);
        assert_eq!(
            canonical_uuid("{123e4567-e89b-12d3-a456-426614174000}"),
            want
        );
        for bad in [
            "",
            "123e4567",
            "123e4567-e89b-12d3-a456-42661417400g",
            "123e-4567e89b-12d3-a456-426614174000",
        ] {
            assert_eq!(canonical_uuid(bad), None, "{bad}");
        }
    }

    #[test]
    fn uints_parse_the_whole_u64_range() {
        assert_eq!(parse_uint("0"), Some(0));
        assert_eq!(parse_uint(" +007 "), Some(7));
        assert_eq!(parse_uint("9223372036854775807"), Some(i64::MAX as u64));
        assert_eq!(parse_uint("9223372036854775808"), Some(1 << 63));
        assert_eq!(parse_uint("18446744073709551615"), Some(u64::MAX));
        for bad in [
            "",
            "+",
            "-1",
            "-0",
            "1.0",
            "1e3",
            "0x10",
            "1 2",
            "++1",
            "18446744073709551616",
        ] {
            assert_eq!(parse_uint(bad), None, "{bad}");
        }
    }

    #[test]
    fn bytes_canonicalize_to_padded_standard_base64_and_round_trip() {
        use base64::Engine as _;
        let raw: Vec<u8> = (0..=255u8).collect();
        let canonical = base64::engine::general_purpose::STANDARD.encode(&raw);
        let url_safe_unpadded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&raw);
        assert_ne!(canonical, url_safe_unpadded);
        for form in [
            canonical.clone(),
            format!(" {canonical}\n"),
            canonical.trim_end_matches('=').to_string(),
            url_safe_unpadded,
        ] {
            let got = canonical_bytes(&form).unwrap();
            assert_eq!(got, canonical, "{form}");
            let back = base64::engine::general_purpose::STANDARD
                .decode(&got)
                .unwrap();
            assert_eq!(back, raw);
        }
        assert_eq!(canonical_bytes("").as_deref(), Some(""));
        assert_eq!(canonical_bytes("AQ").as_deref(), Some("AQ=="));
        // Not base64: a stray character, a mix of the two alphabets, a
        // length no encoding produces, padding in the middle.
        for bad in ["AQ$=", "+-==", "A", "AQ==AQ==", "QQ=Q"] {
            assert_eq!(canonical_bytes(bad), None, "{bad}");
        }
    }

    #[test]
    fn written_fields_normalize_to_their_stored_form() {
        let field = |field_type: FieldType, value: &str| Field {
            name: "f".into(),
            field_type,
            value: value.into(),
        };
        let normalized = |mut f: Field| normalize_written_field(&mut f).map(|()| f);

        let uint = normalized(field(FieldType::Uint, "+0042")).unwrap();
        assert_eq!(
            (uint.field_type, uint.value.as_str()),
            (FieldType::Integer, "42")
        );
        let max = normalized(field(FieldType::Uint, "9223372036854775807")).unwrap();
        assert_eq!(max.value, i64::MAX.to_string());
        let err = normalized(field(FieldType::Uint, "18446744073709551615")).unwrap_err();
        assert!(
            err.contains("\"f\"") && err.contains("9223372036854775807"),
            "{err}"
        );
        let err = normalized(field(FieldType::Uint, "-1")).unwrap_err();
        assert!(err.contains("not an unsigned integer"), "{err}");

        let uuid = normalized(field(FieldType::Uuid, "123E4567E89B12D3A456426614174000")).unwrap();
        assert_eq!(uuid.field_type, FieldType::Keyword);
        assert_eq!(uuid.value, "123e4567-e89b-12d3-a456-426614174000");
        assert!(normalized(field(FieldType::Uuid, "nope")).is_err());

        let bytes = normalized(field(FieldType::Bytes, "AQI")).unwrap();
        assert_eq!(
            (bytes.field_type, bytes.value.as_str()),
            (FieldType::Bytes, "AQI=")
        );
        let err = normalized(field(FieldType::Bytes, "not base64!")).unwrap_err();
        assert!(err.contains("bytes field"), "{err}");

        let text = normalized(field(FieldType::Text, " As Sent ")).unwrap();
        assert_eq!(
            (text.field_type, text.value.as_str()),
            (FieldType::Text, " As Sent ")
        );
    }

    #[test]
    fn ids_accept_strings_and_non_negative_integers() {
        use serde_json::json;
        // `1` and `"1"` are one id, on documents and in id lists alike.
        assert_eq!(
            DocumentId::from_json(&json!(1)),
            Some(DocumentId("1".into()))
        );
        assert_eq!(
            DocumentId::from_json(&json!("1")),
            Some(DocumentId("1".into()))
        );
        assert_eq!(
            DocumentId::from_json(&json!(u64::MAX)),
            Some(DocumentId(u64::MAX.to_string()))
        );
        for bad in [
            json!(-1),
            json!(1.5),
            json!(null),
            json!([1]),
            json!({"id": 1}),
        ] {
            assert_eq!(DocumentId::from_json(&bad), None, "{bad}");
        }
        let doc: DocumentId = serde_json::from_value(json!(u64::MAX)).unwrap();
        assert_eq!(doc.0, "18446744073709551615");

        let ids: FilterClause =
            serde_json::from_value(json!({"ids": {"values": [1, "b", u64::MAX]}})).unwrap();
        let FilterClause::Ids { ids } = ids else {
            panic!("expected an ids clause");
        };
        assert_eq!(ids.values, ["1", "b", "18446744073709551615"]);
        // Serialized back, the ids are strings, as before.
        assert_eq!(
            serde_json::to_value(&ids).unwrap(),
            json!({"values": ["1", "b", "18446744073709551615"]})
        );
        for bad in [json!([-1]), json!([1.5]), json!([null])] {
            let err = serde_json::from_value::<FilterClause>(json!({"ids": {"values": bad}}))
                .unwrap_err();
            assert!(err.to_string().contains("document id"), "{err}");
        }
    }

    #[test]
    fn hard_query_caps_reject_unbounded_sizes_and_accept_boundaries() {
        // max_results boundary
        let ok: SearchQuery =
            serde_json::from_str(r#"{"query_text":"a","max_results":10000}"#).unwrap();
        assert!(ok.validate().is_ok());

        let bad_max: SearchQuery =
            serde_json::from_str(r#"{"query_text":"a","max_results":10001}"#).unwrap();
        assert!(bad_max.validate().is_err());

        let bad_window: SearchQuery =
            serde_json::from_str(r#"{"query_text":"a","from":9995,"max_results":10}"#).unwrap();
        assert!(bad_window.validate().is_err());

        // knn.k and knn.num_candidates boundaries
        let ok_knn: SearchQuery = serde_json::from_str(
            r#"{"query_text":"","knn":{"field":"v","vector":[1.0,0.0],"k":10000,"num_candidates":10000}}"#,
        )
        .unwrap();
        assert!(ok_knn.validate().is_ok());

        let bad_k: SearchQuery = serde_json::from_str(
            r#"{"query_text":"","knn":{"field":"v","vector":[1.0,0.0],"k":10001,"num_candidates":100}}"#,
        )
        .unwrap();
        assert!(bad_k.validate().is_err());

        let bad_nc: SearchQuery = serde_json::from_str(
            r#"{"query_text":"","knn":{"field":"v","vector":[1.0,0.0],"k":10,"num_candidates":10001}}"#,
        )
        .unwrap();
        assert!(bad_nc.validate().is_err());

        // terms.size and composite.size boundaries
        let bad_terms: SearchQuery = serde_json::from_str(
            r#"{"query_text":"","aggs":{"t":{"terms":{"field":"k","size":10001}}}}"#,
        )
        .unwrap();
        assert!(bad_terms.validate().is_err());

        let bad_comp: SearchQuery = serde_json::from_str(
            r#"{"query_text":"","aggs":{"c":{"composite":{"size":10001,"sources":[{"a":{"terms":{"field":"k"}}}]}}}}"#,
        )
        .unwrap();
        assert!(bad_comp.validate().is_err());
    }

    #[test]
    fn fenced_error_display_distinguishes_unacquired_and_stale_tokens() {
        let ns = NamespaceId("t/idx".into());
        let unacquired = KoshaError::Fenced {
            namespace: ns.clone(),
            token: 0,
            current: 0,
        }
        .to_string();
        assert!(unacquired.contains("holds no lease"), "{unacquired}");
        assert!(!unacquired.contains("token 0"), "{unacquired}");

        let lost_unknown_current = KoshaError::Fenced {
            namespace: ns.clone(),
            token: 2,
            current: 0,
        }
        .to_string();
        assert!(
            lost_unknown_current.contains("previously held fencing token 2"),
            "{lost_unknown_current}"
        );
        assert!(
            !lost_unknown_current.contains("current token 0"),
            "{lost_unknown_current}"
        );

        let stale = KoshaError::Fenced {
            namespace: ns,
            token: 2,
            current: 5,
        }
        .to_string();
        assert!(
            stale.contains("presented fencing token 2, current token 5"),
            "{stale}"
        );
    }

    #[test]
    fn manifest_entry_size_bytes_serde_roundtrip_and_backcompat() {
        // Legacy manifests omit "size_bytes"; deserialize as None and omit on re-serialize.
        let legacy: ManifestEntry =
            serde_json::from_str(r#"{"segment_id":"seg-1","doc_count":42}"#).unwrap();
        assert_eq!(legacy.size_bytes, None);
        let reserialized = serde_json::to_string(&legacy).unwrap();
        assert!(!reserialized.contains("size_bytes"), "{reserialized}");

        // Zero is normalized to None so empty/unreadable dirs do not mask real sizes.
        let zero = ManifestEntry::new(SegmentId("seg-0".into()), 1).with_size_bytes(Some(0));
        assert_eq!(zero.size_bytes, None);

        // Positive sizes persist under exact JSON key `"size_bytes"` and round-trip cleanly.
        let sized = ManifestEntry::new(SegmentId("seg-2".into()), 10).with_size_bytes(Some(98_765));
        let json = serde_json::to_string(&sized).unwrap();
        assert!(json.contains(r#""size_bytes":98765"#), "{json}");
        let decoded: ManifestEntry = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.size_bytes, Some(98_765));
    }
}

#[cfg(test)]
mod key_bounds_tests {
    //! G3 phase A: `ManifestEntry::key_bounds` wire format, recording, and
    //! the manifest-level predicate ([`key_bounds_may_match`]).
    use super::*;
    use serde_json::json;

    fn stats(min: Option<FilterStatValue>, max: Option<FilterStatValue>) -> FilterColumnStats {
        FilterColumnStats {
            values: 9,
            docs: 9,
            distinct: 9,
            min,
            max,
            ..FilterColumnStats::default()
        }
    }

    fn s(v: &str) -> Option<FilterStatValue> {
        Some(FilterStatValue::String(v.into()))
    }

    fn i(v: i64) -> Option<FilterStatValue> {
        Some(FilterStatValue::Integer(v))
    }

    fn fl(v: f64) -> Option<FilterStatValue> {
        Some(FilterStatValue::Float(v))
    }

    fn footer(columns: Vec<(&str, FilterColumnKind, FilterColumnStats)>) -> Footer {
        let mut footer: Footer = serde_json::from_value(serde_json::json!({
            "segment_id": "s", "doc_count": 9, "total_field_length": 0,
            "avg_field_length": 0.0, "bm25_params": {"k1": 1.2, "b": 0.75},
            "created_at": ""}))
        .unwrap();
        footer.filter_columns = Some(
            columns
                .into_iter()
                .enumerate()
                .map(|(id, (name, kind, stats))| FilterColumnMeta {
                    name: name.into(),
                    kind,
                    id: id as u32,
                    bytes: 0,
                    pack_offset: None,
                    stats,
                })
                .collect(),
        );
        footer
    }

    fn keys(k: &[&str]) -> Vec<String> {
        LayoutConfig {
            key: k.iter().map(|s| s.to_string()).collect(),
            ..Default::default()
        }
        .key_columns()
    }

    fn clause(json: serde_json::Value) -> FilterClause {
        serde_json::from_value(json).unwrap()
    }

    fn entry_for(f: &Footer, k: &[&str]) -> ManifestEntry {
        ManifestEntry::from_footer(f, "@timestamp").with_key_bounds(f, &keys(k))
    }

    fn may(entry: &ManifestEntry, json: serde_json::Value) -> bool {
        manifest_entry_may_match(&clause(json), "@timestamp", entry)
    }

    #[test]
    fn without_a_layout_the_entry_and_its_json_are_unchanged() {
        let f = footer(vec![(
            "cat",
            FilterColumnKind::String,
            stats(s("a"), s("m")),
        )]);
        let plain = ManifestEntry::from_footer(&f, "@timestamp");
        let with_none = plain.clone().with_key_bounds(&f, &[]);
        assert!(with_none.key_bounds.is_none());
        let json = serde_json::to_string(&with_none).unwrap();
        assert_eq!(json, serde_json::to_string(&plain).unwrap());
        assert!(!json.contains("ck"), "{json}");
        // An old manifest entry (no `ck`) parses to "unknown".
        let old: ManifestEntry =
            serde_json::from_str(r#"{"segment_id":"s","doc_count":3,"tb":[1,2]}"#).unwrap();
        assert!(old.key_bounds.is_none());
        assert!(may(&old, serde_json::json!({"term": {"cat": "zzz"}})));
        // A schema without `layout` serializes as before.
        let schema = NamespaceSchema {
            time_partition: Some(TimePartitionConfig {
                field: None,
                window_secs: 3600,
                sort_within_segment: true,
                split_late_events: true,
                max_windows_per_flush: 8,
            }),
            ..Default::default()
        };
        assert!(!serde_json::to_string(&schema).unwrap().contains("layout"));
        assert!(schema.layout_key_columns().is_empty());
    }

    #[test]
    fn key_bounds_wire_form_is_compact_and_round_trips() {
        let mut date = stats(s("2026-01-01T00:00:00Z"), s("2026-01-02T00:00:00Z"));
        date.min_epoch_ms = Some(1_767_225_600_000);
        date.max_epoch_ms = Some(1_767_312_000_000);
        let mut nonfinite = stats(fl(0.5), fl(2.5));
        nonfinite.non_finite = true;
        let f = footer(vec![
            ("cat", FilterColumnKind::String, stats(s("c00"), s("c09"))),
            ("n", FilterColumnKind::Integer, stats(i(-5), i(1_000))),
            ("x", FilterColumnKind::Float, nonfinite),
            ("d", FilterColumnKind::String, date),
            ("long", FilterColumnKind::String, stats(None, None)),
            ("other", FilterColumnKind::String, stats(s("a"), s("b"))),
        ]);
        let e = entry_for(&f, &["cat", "n", "x", "d", "long"]);
        let json = serde_json::to_string(&e).unwrap();
        assert!(
            json.contains(
                r#""ck":[{"n":"cat","k":"string","lo":"c00","hi":"c09"},{"n":"n","k":"integer","lo":-5,"hi":1000},{"n":"x","k":"float","lo":0.5,"hi":2.5,"nf":true},{"n":"d","k":"string","lo":"2026-01-01T00:00:00Z","hi":"2026-01-02T00:00:00Z","ms":[1767225600000,1767312000000]},{"n":"long","k":"string"}]"#
            ),
            "{json}"
        );
        assert!(!json.contains("other"), "a non-key column is not recorded");
        let back: ManifestEntry = serde_json::from_str(&json).unwrap();
        assert_eq!(back.key_bounds, e.key_bounds);
        // Size of the addition [measured here]: printed for the handoff.
        let plain = serde_json::to_string(&ManifestEntry::from_footer(&f, "@timestamp")).unwrap();
        eprintln!(
            "key bounds add {} B to a {} B entry (5 columns)",
            json.len() - plain.len(),
            plain.len()
        );
    }

    #[test]
    fn footer_key_bounds_records_every_variant_of_a_key_and_nothing_else() {
        let f = footer(vec![
            ("tag", FilterColumnKind::String, stats(s("t1"), s("t2"))),
            (
                "tag.keyword",
                FilterColumnKind::String,
                stats(s("k1"), s("k2")),
            ),
            ("tag.raw", FilterColumnKind::Integer, stats(i(1), i(2))),
            (
                "tag.keyword.raw",
                FilterColumnKind::String,
                stats(s("z"), s("z")),
            ),
            ("tagx", FilterColumnKind::String, stats(s("a"), s("a"))),
        ]);
        // Declaring `tag.keyword` declares `tag`.
        for declared in [["tag"], ["tag.keyword"]] {
            let names: Vec<String> = footer_key_bounds(&f, &keys(&declared))
                .unwrap()
                .into_iter()
                .map(|b| b.name)
                .collect();
            assert_eq!(names, ["tag", "tag.keyword", "tag.raw"]);
        }
        assert!(footer_key_bounds(&f, &keys(&["absent"])).is_none());
        let mut row = f.clone();
        row.filter_columns = None;
        assert!(footer_key_bounds(&row, &keys(&["tag"])).is_none());
    }

    #[test]
    fn term_terms_and_range_prune_on_key_bounds() {
        let mut date = stats(s("2026-01-05T00:00:00Z"), s("2026-01-06T00:00:00Z"));
        date.min_epoch_ms = Some(1_767_571_200_000);
        date.max_epoch_ms = Some(1_767_657_600_000);
        let f = footer(vec![
            ("cat", FilterColumnKind::String, stats(s("c10"), s("c19"))),
            ("n", FilterColumnKind::Integer, stats(i(100), i(199))),
            ("x", FilterColumnKind::Float, stats(fl(1.0), fl(2.0))),
            ("d", FilterColumnKind::String, date),
            ("g", FilterColumnKind::String, stats(s("g0"), s("g1"))),
        ]);
        let e = entry_for(&f, &["cat", "n", "x", "d"]);
        // String term / terms, including `.keyword` falling back to `cat`.
        assert!(may(&e, json!({"term": {"cat": "c15"}})));
        assert!(may(&e, json!({"term": {"cat": "c10"}})));
        assert!(may(&e, json!({"term": {"cat": "c19"}})));
        assert!(!may(&e, json!({"term": {"cat": "c20"}})));
        assert!(!may(&e, json!({"term": {"cat.keyword": "c09"}})));
        assert!(!may(&e, json!({"terms": {"cat": ["a", "c2", "d"]}})));
        assert!(may(&e, json!({"terms": {"cat": ["a", "c11"]}})));
        // Integer: wrong-type values never prune.
        assert!(!may(&e, json!({"term": {"n": "200"}})));
        assert!(may(&e, json!({"term": {"n": " 150 "}})));
        assert!(may(&e, json!({"term": {"n": "abc"}})));
        assert!(may(&e, json!({"term": {"n": "150.5"}})));
        assert!(!may(&e, json!({"range": {"n": {"gte": "200"}}})));
        assert!(!may(&e, json!({"range": {"n": {"lt": "100"}}})));
        assert!(may(&e, json!({"range": {"n": {"lte": "100"}}})));
        // Float.
        assert!(may(&e, json!({"term": {"x": "1.5"}})));
        assert!(may(&e, json!({"term": {"x": "2"}})));
        assert!(!may(&e, json!({"term": {"x": "2.5"}})));
        assert!(!may(&e, json!({"term": {"x": "NaN"}})));
        assert!(may(&e, json!({"term": {"x": "one"}})));
        assert!(!may(&e, json!({"range": {"x": {"gt": "2.0001"}}})));
        // Date: chronological range, exact-string term.
        assert!(!may(
            &e,
            json!({"range": {"d": {"gte": "2026-01-07T00:00:00Z"}}})
        ));
        assert!(may(
            &e,
            json!({"range": {"d": {"gte": "2026-01-05T12:00:00+02:00"}}})
        ));
        assert!(!may(&e, json!({"term": {"d": "2026-01-07T00:00:00Z"}})));
        // A field that is not a key never prunes, whatever its stats say.
        assert!(may(&e, json!({"term": {"g": "zzz"}})));
        assert!(may(&e, json!({"term": {"missing": "1"}})));
        // Term fields are OR'd: one possible alternative keeps it.
        assert!(may(&e, json!({"term": {"cat": "zzz", "g": "zzz"}})));
        assert!(!may(&e, json!({"term": {"cat": "zzz", "n": "5"}})));
        // bool: must AND, should with minimum_should_match, must_not never.
        assert!(!may(
            &e,
            json!({"bool": {"must": [{"term": {"cat": "c11"}}, {"term": {"n": "5"}}]}})
        ));
        assert!(may(
            &e,
            json!({"bool": {"must_not": [{"term": {"cat": "c11"}}]}})
        ));
        assert!(!may(
            &e,
            json!({"bool": {"must_not": [], "should": [{"term": {"cat": "a"}}, {"term": {"n": "5"}}], "minimum_should_match": 1}})
        ));
        assert!(may(
            &e,
            json!({"bool": {"should": [{"term": {"cat": "a"}}, {"term": {"n": "150"}}], "minimum_should_match": 1}})
        ));
        assert!(!may(
            &e,
            json!({"bool": {"should": [{"term": {"cat": "a"}}, {"term": {"n": "150"}}], "minimum_should_match": 2}})
        ));
        assert!(may(
            &e,
            json!({"bool": {"should": [{"term": {"cat": "a"}}], "minimum_should_match": 0}})
        ));
        // A pattern clause anywhere keeps the segment (numeric-pattern 400s).
        assert!(may(
            &e,
            json!({"bool": {"must": [{"term": {"cat": "zzz"}}, {"prefix": {"n": {"value": "1"}}}]}})
        ));
        // Other clause types never prune.
        assert!(may(&e, json!({"exists": {"field": "cat"}})));
        assert!(may(&e, json!({"match_all": {}})));
    }

    #[test]
    fn unprovable_bounds_keep_the_segment() {
        let mut nonfinite = stats(fl(1.0), fl(2.0));
        nonfinite.non_finite = true;
        let f = footer(vec![
            // A list value (#206): `[` sorts below letters, elements are
            // not bounded by min/max.
            (
                "cat",
                FilterColumnKind::String,
                stats(s("[\"a\",\"z\"]"), s("c19")),
            ),
            ("long", FilterColumnKind::String, stats(None, s("m"))),
            ("x", FilterColumnKind::Float, nonfinite),
            ("n", FilterColumnKind::Integer, stats(None, None)),
        ]);
        let e = entry_for(&f, &["cat", "long", "x", "n"]);
        assert!(may(&e, json!({"term": {"cat": "z"}})));
        assert!(may(&e, json!({"term": {"long": "zzz"}})));
        assert!(may(&e, json!({"term": {"x": "99"}})));
        assert!(may(&e, json!({"range": {"x": {"gte": "99"}}})));
        assert!(may(&e, json!({"term": {"n": "99"}})));
    }

    /// UUID/hex-like keys: min starts with a digit, max with a lowercase
    /// letter, so min/max cannot rule out list values; the writer's
    /// `no_lists` flag can, and survives the manifest round trip.
    #[test]
    fn no_lists_flag_enables_term_pruning() {
        let mut flagged = stats(s("0a1b"), s("ab12"));
        flagged.no_lists = true;
        let f = footer(vec![
            ("u", FilterColumnKind::String, flagged),
            ("v", FilterColumnKind::String, stats(s("0a1b"), s("ab12"))),
        ]);
        let e = entry_for(&f, &["u", "v"]);
        let json = serde_json::to_string(&e).unwrap();
        assert!(
            json.contains(r#""n":"u","k":"string","lo":"0a1b","hi":"ab12","nl":true"#),
            "{json}"
        );
        let e: ManifestEntry = serde_json::from_str(&json).unwrap();
        assert!(!may(&e, json!({"term": {"u": "zz"}})));
        assert!(!may(&e, json!({"term": {"u": "0000"}})));
        assert!(may(&e, json!({"term": {"u": "5"}})));
        assert!(
            may(&e, json!({"term": {"v": "zz"}})),
            "unflagged: may hold a list"
        );
    }

    /// The column a filter field resolves to is the footer's: exact name
    /// first, then the base name, and the string column before numeric
    /// ones for `term` (as `mark_equal`), integer before float before
    /// string for `range` (as `mark_in_range`).
    #[test]
    fn a_field_resolves_to_the_same_column_as_in_the_footer() {
        let f = footer(vec![
            ("tag", FilterColumnKind::String, stats(s("t1"), s("t2"))),
            (
                "tag.keyword",
                FilterColumnKind::String,
                stats(s("k1"), s("k2")),
            ),
            ("mix", FilterColumnKind::String, stats(s("a"), s("b"))),
            ("mix", FilterColumnKind::Integer, stats(i(1), i(2))),
        ]);
        let e = entry_for(&f, &["tag", "mix"]);
        assert!(may(&e, json!({"term": {"tag.keyword": "k1"}})));
        assert!(!may(&e, json!({"term": {"tag.keyword": "t1"}})));
        assert!(may(&e, json!({"term": {"tag": "t1"}})));
        assert!(!may(&e, json!({"term": {"tag": "k1"}})));
        // `tag.raw` has no column of its own: it falls back to `tag`.
        assert!(!may(&e, json!({"term": {"tag.raw": "k1"}})));
        // `term` on `mix` reads the string column only (5 is not in a..b).
        assert!(!may(&e, json!({"term": {"mix": "1"}})));
        assert!(may(&e, json!({"term": {"mix": "a"}})));
        // `range` on `mix` reads the integer column.
        assert!(may(&e, json!({"range": {"mix": {"gte": "2"}}})));
        assert!(!may(&e, json!({"range": {"mix": {"gte": "3"}}})));
        // A name two suffixes deep is not covered (its fallback, `tag.keyword`,
        // is not described by `tag`'s bounds as a key column of its own).
        assert!(may(&e, json!({"term": {"tag.keyword.raw": "zzz"}})));
    }

    /// Range pruning from manifest bounds is never stricter than the
    /// footer's own (#702) on the same columns: random columns, random
    /// range / bool filters over key and non-key fields.
    #[test]
    fn manifest_range_pruning_never_stricter_than_the_footer() {
        let state = std::cell::Cell::new(0x9e37_79b9_7f4a_7c15u64);
        let next = |n: u64| {
            let v = state
                .get()
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state.set(v);
            (v >> 33) % n
        };
        let fields = ["a", "a.keyword", "b", "c", "c.raw", "d"];
        let kinds = [
            FilterColumnKind::String,
            FilterColumnKind::Integer,
            FilterColumnKind::Float,
        ];
        let mut pruned = 0;
        for _ in 0..4000 {
            let mut columns = Vec::new();
            for name in fields {
                for kind in kinds {
                    if next(3) != 0 {
                        continue;
                    }
                    let (lo, hi) = (next(50) as i64, next(50) as i64);
                    let (lo, hi) = (lo.min(hi), lo.max(hi));
                    let st = match kind {
                        FilterColumnKind::String => {
                            stats(s(&format!("v{lo:02}")), s(&format!("v{hi:02}")))
                        }
                        FilterColumnKind::Integer => stats(i(lo), i(hi)),
                        FilterColumnKind::Float => stats(fl(lo as f64), fl(hi as f64 + 0.5)),
                    };
                    columns.push((name, kind, st));
                }
            }
            let f = footer(columns);
            let e = entry_for(&f, &["a", "c"]);
            let leaf = || {
                let field = fields[next(fields.len() as u64) as usize];
                let v = next(55);
                let bound = if next(2) == 0 {
                    serde_json::json!(v.to_string())
                } else {
                    serde_json::json!(format!("v{v:02}"))
                };
                let op = ["gte", "gt", "lte", "lt"][next(4) as usize];
                serde_json::json!({"range": {field: {op: bound}}})
            };
            let filter = if next(2) == 0 {
                leaf()
            } else {
                let must: Vec<_> = (0..next(3)).map(|_| leaf()).collect();
                let should: Vec<_> = (0..next(3)).map(|_| leaf()).collect();
                let msm = next(should.len() as u64 + 1);
                serde_json::json!({"bool": {"must": must, "should": should, "minimum_should_match": msm}})
            };
            let c = clause(filter.clone());
            let manifest = manifest_entry_may_match(&c, "@timestamp", &e);
            let footer_says = footer_stats_may_match(&c, &f);
            assert!(
                manifest || !footer_says,
                "manifest pruned what the footer keeps: {filter} over {:?}",
                f.filter_columns
            );
            pruned += usize::from(!manifest);
        }
        assert!(pruned > 100, "vacuous: {pruned}");
    }

    #[test]
    fn shard_merge_carries_key_bounds() {
        let f = footer(vec![(
            "cat",
            FilterColumnKind::String,
            stats(s("c1"), s("c2")),
        )]);
        let mut entry = entry_for(&f, &["cat"]);
        entry.segment_id = SegmentId("seg-a".into());
        let shard = Manifest {
            version: 1,
            segments: vec![entry.clone()],
            ..Default::default()
        };
        let merged =
            sharding::merge_shard_manifests(&Manifest::empty(1), &[Some(Arc::new(shard)), None]);
        assert_eq!(merged.segments.len(), 1);
        assert_eq!(merged.segments[0].key_bounds, entry.key_bounds);
    }

    #[test]
    fn layout_validation() {
        let schema = |layout: serde_json::Value| -> Result<(), String> {
            let s: NamespaceSchema = serde_json::from_value(serde_json::json!({
                "fields": {"emb": {"type": "vector"}, "loc": {"type": "geo_point"},
                           "blob": {"type": "text", "indexed": false}},
                "honours_indexed": true,
                "layout": layout,
            }))
            .unwrap();
            s.resolve().map(|_| ())
        };
        assert!(schema(json!({"key": ["matter_id"]})).is_ok());
        assert!(schema(json!({"key": ["a", "b.keyword", "c", "d"]})).is_ok());
        assert!(schema(json!({"key": []})).is_err());
        assert!(schema(json!({"key": ["a", "b", "c", "d", "e"]})).is_err());
        assert!(schema(json!({"key": [" "]})).is_err());
        assert!(schema(json!({"key": ["emb"]})).is_err());
        assert!(schema(json!({"key": ["loc"]})).is_err());
        assert!(schema(json!({"key": ["blob"]})).is_err());
        assert!(schema(json!({"key": ["a.keyword.raw"]})).is_err());
        assert!(schema(json!({"disabled": true})).is_ok());
        let off: NamespaceSchema =
            serde_json::from_value(json!({"layout": {"key": ["a"], "disabled": true}})).unwrap();
        assert!(off.layout_key_columns().is_empty());
        let s: NamespaceSchema =
            serde_json::from_value(json!({"layout": {"key": ["a.keyword", "a", "b"]}})).unwrap();
        assert_eq!(s.layout_key_columns(), ["a", "b"]);
    }
}
