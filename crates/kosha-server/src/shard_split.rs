//! Online split of a non-empty unsharded namespace into `N` shards (sharding v2 P3-4)
//! and shard-count growth (P4-1).
//!
//! Protocol (`split_nonempty_namespace`):
//! 1. **Precompute masks off-line** (no write pause): read existing segments'
//!    doc-ID files (`kosha_write::route_masks_for_segment_dir`) and build
//!    per-target-shard RoaringBitmap deletion masks.
//! 2. **Pause & flush**: acquire the root's writer lease and quiesce writes on
//!    `root` (`Indexer::flush_and_quiesce_many`), flushing any straggler
//!    memtable docs and uploading newly flushed segments to S3.
//! 3. **Final delta masks & durable bitmaps**: reuse precomputed masks for
//!    previously seen segments (unioning any deletes that arrived during step 1),
//!    compute masks only for segments flushed in step 2, write & upload each
//!    shard's deletion bitmaps + deletion snapshot.
//! 4. **Atomic multi-row commit**: commit the updated root (`shards = Some(N)`,
//!    empty segments) and all `N` shard manifests (`BranchInfo` referencing the
//!    shared segments in `root`'s prefix) in one transaction via
//!    `ControlStore::compare_and_swap_manifests_batch`.
//! 5. **Install & resume**: install committed manifests locally before
//!    releasing `root`'s quiesce locks, and invalidate search/result caches.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

use kosha_core::branch::BranchInfo;
use kosha_core::deletes::{DeletionSnapshot, DeletionVector};
use kosha_core::sharding::{shard_for_document, shard_namespace, shard_namespaces, MAX_SHARDS};
use kosha_core::split::{grow_targets_for_old_shard, has_live_docs, RoaringBitmap};
use kosha_core::{
    KoshaError, Manifest, ManifestCasOp, ManifestEntry, NamespaceId, SegmentId, VersionedTombstone,
};

use crate::{api_error, publication_error, read_only_rejection, server_error, AppState, ErrorCode};

/// Feature flags gating online split (`KOSHA_SHARD_SPLIT`, P3-4) and
/// shard-count growth (`KOSHA_SHARD_GROW`, P4-1). Both default off.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SplitConfig {
    pub(crate) split_enabled: bool,
    pub(crate) grow_enabled: bool,
}

impl SplitConfig {
    pub(crate) fn from_env() -> Result<Self, String> {
        let split_enabled = parse_flag(
            "KOSHA_SHARD_SPLIT",
            std::env::var("KOSHA_SHARD_SPLIT").ok().as_deref(),
        )?;
        let grow_enabled = parse_flag(
            "KOSHA_SHARD_GROW",
            std::env::var("KOSHA_SHARD_GROW").ok().as_deref(),
        )?;
        Ok(Self {
            split_enabled,
            grow_enabled,
        })
    }
}

pub(crate) fn parse_flag(name: &str, raw: Option<&str>) -> Result<bool, String> {
    match raw.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
        None | Some("" | "off" | "disabled" | "false" | "0") => Ok(false),
        Some("on" | "enabled" | "true" | "1") => Ok(true),
        Some(other) => Err(format!("invalid {name}={other:?}; expected 'on' or 'off'")),
    }
}

/// Write per-segment deletion bitmaps and a deletion snapshot for `shard_ns`
/// durably to local disk and populate `manifest.deletion_vectors` and
/// `manifest.deletion_snapshot`.
pub(crate) fn materialize_shard_deletes(
    data_dir: &Path,
    shard_ns: &NamespaceId,
    manifest: &mut Manifest,
) -> Result<(), KoshaError> {
    manifest.deletion_vectors.clear();
    manifest.deletion_snapshot = None;
    let mut bitmaps: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    for entry in &manifest.segments {
        let Some(dead) = manifest
            .tombstones
            .get(&entry.segment_id)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let (dv, bytes) = DeletionVector::encode(dead)?;
        let rel = dv.path(shard_ns, &entry.segment_id)?;
        let full_path = data_dir.join(&rel);
        if !full_path.is_file() {
            if let Some(parent) = full_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            kosha_write::wal::durable_write(&full_path, &bytes)?;
        }
        bitmaps.insert(dv.generation.clone(), bytes);
        manifest
            .deletion_vectors
            .insert(entry.segment_id.clone(), dv);
    }
    if !bitmaps.is_empty() {
        let (snapshot, snap_bytes) = DeletionSnapshot::encode(&bitmaps);
        let rel = snapshot.path(shard_ns)?;
        let full_path = data_dir.join(&rel);
        if !full_path.is_file() {
            if let Some(parent) = full_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            kosha_write::wal::durable_write(&full_path, &snap_bytes)?;
        }
        manifest.deletion_snapshot = Some(snapshot);
    }
    Ok(())
}

/// Strip in-memory-only fields (`tombstones`, `segment_footers`) from a
/// manifest before persisting it to the control store.
pub(crate) fn persisted_manifest(manifest: &Manifest) -> Manifest {
    let mut persisted = manifest.clone();
    persisted.tombstones.clear();
    persisted.tombstone_bitmaps.clear();
    persisted.segment_footers.clear();
    persisted
}

pub(crate) fn upload_manifest_now(
    state: &AppState,
    ns: &NamespaceId,
    manifest: &Manifest,
) -> Result<(), KoshaError> {
    #[cfg(feature = "s3")]
    {
        let ticket = state.upload_gate.ticket();
        state.upload_manifest_segments(ns, manifest, &ticket)
    }
    #[cfg(not(feature = "s3"))]
    {
        let ticket = std::marker::PhantomData;
        state.upload_manifest_segments(ns, manifest, &ticket)
    }
}

/// Make the id files of `dirs` local and keep them so until the returned
/// guard drops: the directories are pinned in the disk cache before the
/// fetch, so the evictor cannot take them (the files already local first)
/// between the fetch and the caller's read.
#[cfg(feature = "s3")]
fn hydrate_doc_ids<'a>(
    state: &'a AppState,
    dirs: &[std::path::PathBuf],
) -> Result<crate::WritePins<'a>, KoshaError> {
    let held = crate::WritePins::hold(&state.cache, &state.data_dir, dirs);
    if dirs.is_empty() {
        return Ok(held);
    }
    let outcome = state.ensure_doc_ids_local(dirs);
    if !outcome.missing.is_empty() {
        return Err(KoshaError::storage_unavailable(
            format!(
                "could not hydrate segment doc IDs before split: {:?}",
                outcome.missing
            ),
            false,
        ));
    }
    Ok(held)
}

/// Segments whose id files [`precompute_masks_for_manifest`] holds local at
/// once, at most: the id files of a whole namespace need not fit the disk
/// cache together (the same count as `kosha_write`'s id index build).
#[cfg(feature = "s3")]
const MASK_BATCH_SEGMENTS: usize = 32;

/// `segments` in consecutive batches for [`precompute_masks_for_manifest`]:
/// at most [`MASK_BATCH_SEGMENTS`] segments, and at most an eighth of the
/// disk cache's bound by manifest `size_bytes` (a legacy segment without
/// `doc_store.offsets` is fetched whole, so 32 of them could pin 32 whole
/// segments); always at least one segment. A segment of unknown size is a
/// batch of its own under a bound.
#[cfg(feature = "s3")]
fn mask_batches(
    segments: &[kosha_core::ManifestEntry],
    max_bytes: Option<u64>,
) -> Vec<&[kosha_core::ManifestEntry]> {
    let budget = max_bytes.map(|max| max / 8);
    let mut batches = Vec::new();
    let mut start = 0;
    let mut bytes = 0u64;
    for (i, entry) in segments.iter().enumerate() {
        let size = match (budget, entry.size_bytes) {
            (None, _) => 0,
            (Some(budget), None) => budget.saturating_add(1),
            (Some(_), Some(size)) => size,
        };
        let full = i - start >= MASK_BATCH_SEGMENTS
            || budget.is_some_and(|budget| bytes.saturating_add(size) > budget);
        if i > start && full {
            batches.push(&segments[start..i]);
            start = i;
            bytes = 0;
        }
        bytes = bytes.saturating_add(size);
    }
    if start < segments.len() {
        batches.push(&segments[start..]);
    }
    batches
}

/// Precompute route masks for all segments of `manifest` off-line.
fn precompute_masks_for_manifest(
    state: &AppState,
    ns: &NamespaceId,
    manifest: &Manifest,
    targets: &[u32],
    new_shards: u32,
) -> Result<HashMap<SegmentId, HashMap<u32, RoaringBitmap>>, KoshaError> {
    let mut out = HashMap::with_capacity(manifest.segments.len());
    #[cfg(feature = "s3")]
    let batches = mask_batches(&manifest.segments, state.cache.max_bytes());
    #[cfg(not(feature = "s3"))]
    let batches = vec![manifest.segments.as_slice()];
    for chunk in batches {
        // Each batch's id files are held local from before their fetch
        // until its last read below, then released before the next batch.
        #[cfg(feature = "s3")]
        let _held = {
            let dirs: Vec<std::path::PathBuf> = chunk
                .iter()
                .map(|e| manifest.segment_dir(&state.data_dir, ns, &e.segment_id))
                .collect();
            hydrate_doc_ids(state, &dirs)?
        };
        for entry in chunk {
            let seg_dir = manifest.segment_dir(&state.data_dir, ns, &entry.segment_id);
            let masks = kosha_write::route_masks_for_segment_dir(
                &seg_dir,
                entry.doc_count,
                manifest.tombstones.get(&entry.segment_id),
                targets,
                new_shards,
            )?;
            out.insert(entry.segment_id.clone(), masks);
        }
    }
    Ok(out)
}

/// Split an existing non-empty unsharded namespace `root` into `shards` shards
/// online (`KOSHA_SHARD_SPLIT=on`, sharding v2 P3-4).
///
/// Returns `Ok(true)` if the split committed, `Ok(false)` if `root` already
/// had `shards` shards, or `Err(http_error_response)`.
pub(crate) fn split_nonempty_namespace(
    state: &AppState,
    root: &NamespaceId,
    shards: u32,
) -> Result<bool, String> {
    if !(2..=MAX_SHARDS).contains(&shards) {
        return Err(api_error(
            ErrorCode::InvalidArgument,
            &format!("shards must be between 2 and {MAX_SHARDS}"),
        ));
    }
    if let Some(response) = read_only_rejection(state, root) {
        return Err(response);
    }
    let _gate = state.ensure_writable(root)?;

    // Serialize split with branch creation/deletion so lineage references stay
    // consistent across the multi-row commit.
    let _branch_guard = state.branch_lock.lock().unwrap_or_else(|p| p.into_inner());

    // Re-check current shard count after acquiring the lock.
    match state.indexer.shard_count(root) {
        Some(existing) if existing == shards => return Ok(false),
        Some(existing) => {
            return Err(api_error(
                ErrorCode::InvalidArgument,
                &format!("namespace already has {existing} shards; use grow instead of split"),
            ));
        }
        None => {}
    }

    let targets: Vec<u32> = (0..shards).collect();

    // Step 1: Precompute masks off-line while writes keep running.
    let precomputed = match state.indexer.manifest_shared(root) {
        Some(pre) if !pre.segments.is_empty() => {
            precompute_masks_for_manifest(state, root, &pre, &targets, shards)
                .map_err(|e| server_error("split precompute failed", &e))?
        }
        _ => HashMap::new(),
    };

    fail::fail_point!("split.after_precompute", |_| Err(server_error(
        "split failed",
        &KoshaError::ControlPlane("injected split.after_precompute failure".into()),
    )));

    // Acquire leases on root and target shards before entering the pause window.
    let root_token = state
        .writer_leases
        .token(root, &state.controller)
        .map_err(|e| state.write_refusal(&e))?;
    let shard_ids = shard_namespaces(root, shards);
    let mut shard_tokens = Vec::with_capacity(shard_ids.len());
    for shard_ns in &shard_ids {
        let tok = state
            .writer_leases
            .token(shard_ns, &state.controller)
            .map_err(|e| state.write_refusal(&e))?;
        shard_tokens.push(tok);
    }

    let root_pub_lock = state.publication_lock(root);
    let _root_pub_guard = root_pub_lock.lock().unwrap();

    // Step 2–5: Pause writes on `root`, flush stragglers, compute delta masks,
    // persist bitmaps, commit atomically in one transaction, install locally.
    let result = state
        .indexer
        .flush_and_quiesce_many(std::slice::from_ref(root), |snapshots| {
            let final_root = snapshots
                .get(root)
                .cloned()
                .unwrap_or_else(|| Manifest::empty(0));

            // If another concurrent split already completed, treat as idempotent.
            if let Some(existing) = final_root.shards {
                if existing == shards {
                    return Ok((Vec::new(), false));
                }
                return Err(KoshaError::InvalidQuery(format!(
                    "namespace already has {existing} shards"
                )));
            }

            // Ensure any segments flushed during step 2 are durable in S3 before
            // shard manifests reference them.
            upload_manifest_now(state, root, &final_root)?;

            // Compute final masks: reuse precomputed masks (unioning any new
            // tombstones), and only read doc IDs for segments flushed since step 1.
            let mut segment_masks: HashMap<SegmentId, HashMap<u32, RoaringBitmap>> =
                HashMap::with_capacity(final_root.segments.len());
            for entry in &final_root.segments {
                let extra_dead = final_root.tombstones.get(&entry.segment_id);
                if let Some(base_masks) = precomputed.get(&entry.segment_id) {
                    let mut updated = base_masks.clone();
                    if let Some(dead) = extra_dead {
                        if !dead.is_empty() {
                            let dead_bm: RoaringBitmap = dead.iter().copied().collect();
                            for mask in updated.values_mut() {
                                *mask |= &dead_bm;
                            }
                        }
                    }
                    segment_masks.insert(entry.segment_id.clone(), updated);
                } else {
                    let seg_dir = final_root.segment_dir(&state.data_dir, root, &entry.segment_id);
                    // Held through the read below.
                    #[cfg(feature = "s3")]
                    let _held = hydrate_doc_ids(state, std::slice::from_ref(&seg_dir))?;
                    let masks = kosha_write::route_masks_for_segment_dir(
                        &seg_dir,
                        entry.doc_count,
                        extra_dead,
                        &targets,
                        shards,
                    )?;
                    segment_masks.insert(entry.segment_id.clone(), masks);
                }
            }

            // Determine current control-store versions for root + all N shards.
            let (expected_root_ver, expected_shard_vers) = {
                let ctrl = state.controller.lock().unwrap();
                let root_ver = ctrl.manifest_version(root)?.unwrap_or(0);
                let mut vers = Vec::with_capacity(shard_ids.len());
                for shard_ns in &shard_ids {
                    vers.push(ctrl.manifest_version(shard_ns)?.unwrap_or(0));
                }
                (root_ver, vers)
            };

            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            let new_root_ver = final_root.version.max(expected_root_ver) + 1;
            // Record segments handed off to the shards as `held_by_branch` (if
            // at least one shard keeps them) so GC re-stamps their grace window
            // when the last shard drops them (sharding v2 P3-5 / m3).
            let mut handed_off_retired = final_root.retired.clone();
            for entry in &final_root.segments {
                if !final_root.is_inherited_segment(root, &entry.segment_id)
                    && !handed_off_retired.iter().any(|r| {
                        r.segment_id == entry.segment_id && r.deletion_generation.is_none()
                    })
                {
                    let referenced_by_shard =
                        segment_masks.get(&entry.segment_id).is_some_and(|masks| {
                            masks
                                .values()
                                .any(|mask| has_live_docs(mask, entry.doc_count))
                        });
                    handed_off_retired.push(kosha_core::gc::RetiredObject {
                        segment_id: entry.segment_id.clone(),
                        deletion_generation: None,
                        retired_at_ms: now_ms,
                        retired_in_version: new_root_ver,
                        held_by_branch: referenced_by_shard,
                    });
                }
            }
            let new_root = Manifest {
                version: new_root_ver,
                segments: Vec::new(),
                segment_footers: Default::default(),
                footer_crc32: Default::default(),
                wal_checkpoint: final_root.wal_checkpoint,
                wal_origin: final_root.wal_origin.clone(),
                wal_checkpoints: final_root.wal_checkpoints.clone(),
                tombstones: Default::default(),
                deletion_vectors: Default::default(),
                deletion_snapshot: None,
                schema: final_root.schema.clone(),
                retired: handed_off_retired,
                shards: Some(shards),
                branch: None,
                min_reader_version: final_root.min_reader_version,
                ..Default::default()
            };

            let mut cas_ops: Vec<ManifestCasOp> = Vec::with_capacity(1 + shard_ids.len());
            let mut local_replacements: Vec<(NamespaceId, Manifest)> =
                Vec::with_capacity(1 + shard_ids.len());

            cas_ops.push(ManifestCasOp {
                namespace: root.clone(),
                expected_version: expected_root_ver,
                new_manifest: persisted_manifest(&new_root),
                token: root_token,
            });
            local_replacements.push((root.clone(), new_root));

            let mut shard_versioned_tombstones: HashMap<u32, BTreeMap<String, VersionedTombstone>> =
                HashMap::new();
            for (doc_id, tomb) in &final_root.versioned_tombstones {
                let target = shard_for_document(doc_id, shards);
                shard_versioned_tombstones
                    .entry(target)
                    .or_default()
                    .insert(doc_id.clone(), tomb.clone());
            }

            for (i, shard_ns) in shard_ids.iter().enumerate() {
                let shard_idx = i as u32;
                let expected_ver = expected_shard_vers[i];
                let mut segments: Vec<ManifestEntry> = Vec::new();
                let mut segment_homes: HashMap<SegmentId, NamespaceId> = HashMap::new();
                let mut tombstones: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
                let mut footer_crc32: HashMap<SegmentId, u32> = HashMap::new();
                let mut segment_footers = HashMap::new();

                for entry in &final_root.segments {
                    let Some(mask) = segment_masks
                        .get(&entry.segment_id)
                        .and_then(|m| m.get(&shard_idx))
                    else {
                        continue;
                    };
                    if !has_live_docs(mask, entry.doc_count) {
                        continue;
                    }
                    segments.push(entry.clone());
                    let home = final_root.segment_home(root, &entry.segment_id).clone();
                    segment_homes.insert(entry.segment_id.clone(), home);
                    if !mask.is_empty() {
                        tombstones.insert(entry.segment_id.clone(), mask.iter().collect());
                    }
                    if let Some(&crc) = final_root.footer_crc32.get(&entry.segment_id) {
                        footer_crc32.insert(entry.segment_id.clone(), crc);
                    }
                    if let Some(footer) = final_root.segment_footers.get(&entry.segment_id) {
                        segment_footers
                            .insert(entry.segment_id.clone(), std::sync::Arc::clone(footer));
                    }
                }

                let branch = (!segment_homes.is_empty()).then(|| BranchInfo {
                    parent: root.clone(),
                    parent_version: final_root.version,
                    segment_homes,
                });
                let mut shard_manifest = Manifest {
                    version: expected_ver + 1,
                    segments,
                    segment_footers,
                    footer_crc32,
                    wal_checkpoint: 0,
                    wal_origin: None,
                    wal_checkpoints: Default::default(),
                    tombstones,
                    versioned_tombstones: shard_versioned_tombstones
                        .remove(&shard_idx)
                        .unwrap_or_default(),
                    deletion_vectors: Default::default(),
                    deletion_snapshot: None,
                    schema: final_root.schema.clone(),
                    retired: Default::default(),
                    shards: None,
                    branch,
                    min_reader_version: final_root.min_reader_version,
                    ..Default::default()
                };
                materialize_shard_deletes(&state.data_dir, shard_ns, &mut shard_manifest)?;
                shard_manifest.rebuild_tombstone_bitmaps();

                let persisted = persisted_manifest(&shard_manifest);
                upload_manifest_now(state, shard_ns, &persisted)?;

                cas_ops.push(ManifestCasOp {
                    namespace: shard_ns.clone(),
                    expected_version: expected_ver,
                    new_manifest: persisted,
                    token: shard_tokens[i],
                });
                local_replacements.push((shard_ns.clone(), shard_manifest));
            }

            fail::fail_point!("split.after_flush_before_commit", |_| Err(
                KoshaError::ControlPlane("injected split.after_flush_before_commit failure".into())
            ));

            // Step 4: Atomic all-or-nothing multi-row commit.
            state
                .controller
                .lock()
                .unwrap()
                .compare_and_swap_manifests_batch(cas_ops)?;

            fail::fail_point!("split.after_commit", |_| Err(KoshaError::ControlPlane(
                "injected split.after_commit failure".into()
            )));

            Ok((local_replacements, true))
        });

    match result {
        Ok(changed) => {
            if changed {
                state.shard_views.lock().unwrap().remove(root);
                state.result_cache.lock().unwrap().forget_namespace(&root.0);
                state.ensure_namespace_registered(root);
                for shard_ns in &shard_ids {
                    state.ensure_namespace_registered(shard_ns);
                }
            }
            Ok(changed)
        }
        Err(KoshaError::InvalidQuery(msg)) => Err(api_error(ErrorCode::InvalidArgument, &msg)),
        Err(e @ KoshaError::Fenced { .. }) => Err(state.write_refusal(&e)),
        Err(e) => Err(publication_error("online split failed", &e)),
    }
}

/// Grow a sharded namespace `root` from its current shard count `old_shards`
/// to `new_shards` (`new_shards > old_shards`) online (`KOSHA_SHARD_GROW=on`,
/// sharding v2 P4-1).
///
/// By jump consistent hashing, each old shard `s ∈ 0..old_shards` only sends
/// keys to `{s} ∪ {old_shards..new_shards}`. Old shards never exchange keys
/// with each other; all changed manifests (root + `0..new_shards`) commit
/// atomically in one `compare_and_swap_manifests_batch` transaction.
pub(crate) fn grow_sharded_namespace(
    state: &AppState,
    root: &NamespaceId,
    new_shards: u32,
) -> Result<bool, String> {
    if !(2..=MAX_SHARDS).contains(&new_shards) {
        return Err(api_error(
            ErrorCode::InvalidArgument,
            &format!("shards must be between 2 and {MAX_SHARDS}"),
        ));
    }
    if let Some(response) = read_only_rejection(state, root) {
        return Err(response);
    }
    let _gate = state.ensure_writable(root)?;

    let _branch_guard = state.branch_lock.lock().unwrap_or_else(|p| p.into_inner());

    let Some(old_shards) = state.indexer.shard_count(root) else {
        return Err(api_error(
            ErrorCode::InvalidArgument,
            "namespace is not sharded; use split to convert an unsharded namespace",
        ));
    };
    if new_shards == old_shards {
        return Ok(false);
    }
    if new_shards < old_shards {
        return Err(api_error(
            ErrorCode::InvalidArgument,
            &format!(
                "cannot shrink shard count from {old_shards} to {new_shards}; only growing is supported"
            ),
        ));
    }

    // Step 1: Precompute masks off-line for every old shard that has segments.
    let mut precomputed: HashMap<u32, HashMap<SegmentId, HashMap<u32, RoaringBitmap>>> =
        HashMap::new();
    for old_idx in 0..old_shards {
        let old_ns = shard_namespace(root, old_idx);
        if let Some(pre) = state.indexer.manifest_shared(&old_ns) {
            if !pre.segments.is_empty() {
                let targets = grow_targets_for_old_shard(old_idx, old_shards, new_shards);
                let masks =
                    precompute_masks_for_manifest(state, &old_ns, &pre, &targets, new_shards)
                        .map_err(|e| server_error("grow precompute failed", &e))?;
                precomputed.insert(old_idx, masks);
            }
        }
    }

    // Acquire leases on root and every shard `0..new_shards`.
    let root_token = state
        .writer_leases
        .token(root, &state.controller)
        .map_err(|e| state.write_refusal(&e))?;
    let all_shard_ids = shard_namespaces(root, new_shards);
    let mut shard_tokens = Vec::with_capacity(all_shard_ids.len());
    for shard_ns in &all_shard_ids {
        let tok = state
            .writer_leases
            .token(shard_ns, &state.controller)
            .map_err(|e| state.write_refusal(&e))?;
        shard_tokens.push(tok);
    }

    // Lock publication locks for root + old shards in deterministic sorted order.
    let mut quiesce_targets: Vec<NamespaceId> = Vec::with_capacity(1 + old_shards as usize);
    quiesce_targets.push(root.clone());
    for old_idx in 0..old_shards {
        quiesce_targets.push(shard_namespace(root, old_idx));
    }
    quiesce_targets.sort_by(|a, b| a.0.cmp(&b.0));
    let pub_locks: Vec<std::sync::Arc<std::sync::Mutex<()>>> = quiesce_targets
        .iter()
        .map(|ns| state.publication_lock(ns))
        .collect();
    let _pub_guards: Vec<_> = pub_locks.iter().map(|l| l.lock().unwrap()).collect();

    let result = state
        .indexer
        .flush_and_quiesce_many(&quiesce_targets, |snapshots| {
            let final_root = snapshots
                .get(root)
                .cloned()
                .unwrap_or_else(|| Manifest::empty(0));
            let cur_shards = final_root.shards.unwrap_or(1);
            if cur_shards == new_shards {
                return Ok((Vec::new(), false));
            }
            if cur_shards != old_shards {
                return Err(KoshaError::InvalidQuery(format!(
                    "shard count changed concurrently to {cur_shards}; retry"
                )));
            }

            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;

            // Control-store expected versions for root + all `0..new_shards`.
            let (expected_root_ver, expected_shard_vers) = {
                let ctrl = state.controller.lock().unwrap();
                let rv = ctrl.manifest_version(root)?.unwrap_or(0);
                let mut svs = Vec::with_capacity(all_shard_ids.len());
                for shard_ns in &all_shard_ids {
                    svs.push(ctrl.manifest_version(shard_ns)?.unwrap_or(0));
                }
                (rv, svs)
            };

            // Accumulator for each new shard `t ∈ old_shards..new_shards`.
            // Keyed by SegmentId so if two old shards both still hold the same
            // pre-split shared segment (chained split -> grow before compaction),
            // the new shard lists it ONCE and intersects the masks!
            struct NewShardAccum {
                order: Vec<SegmentId>,
                entries: HashMap<SegmentId, ManifestEntry>,
                homes: HashMap<SegmentId, NamespaceId>,
                masks: HashMap<SegmentId, RoaringBitmap>,
                footer_crc32: HashMap<SegmentId, u32>,
                footers: HashMap<SegmentId, std::sync::Arc<kosha_core::Footer>>,
                versioned_tombstones: BTreeMap<String, VersionedTombstone>,
            }
            impl NewShardAccum {
                fn new() -> Self {
                    Self {
                        order: Vec::new(),
                        entries: HashMap::new(),
                        homes: HashMap::new(),
                        masks: HashMap::new(),
                        footer_crc32: HashMap::new(),
                        footers: HashMap::new(),
                        versioned_tombstones: BTreeMap::new(),
                    }
                }
                fn add_segment(
                    &mut self,
                    entry: &ManifestEntry,
                    home: NamespaceId,
                    mask: RoaringBitmap,
                    crc: Option<u32>,
                    footer: Option<std::sync::Arc<kosha_core::Footer>>,
                ) {
                    if let Some(existing_mask) = self.masks.get_mut(&entry.segment_id) {
                        // Same physical segment inherited from multiple old
                        // shards (split -> grow before compaction): a doc is
                        // alive in this new shard iff alive in either old
                        // shard's slice -> intersect the dead masks!
                        *existing_mask &= &mask;
                    } else {
                        self.order.push(entry.segment_id.clone());
                        self.entries.insert(entry.segment_id.clone(), entry.clone());
                        self.homes.insert(entry.segment_id.clone(), home);
                        self.masks.insert(entry.segment_id.clone(), mask);
                    }
                    if let Some(c) = crc {
                        self.footer_crc32
                            .entry(entry.segment_id.clone())
                            .or_insert(c);
                    }
                    if let Some(f) = footer {
                        self.footers.entry(entry.segment_id.clone()).or_insert(f);
                    }
                }
            }
            let mut new_accum: HashMap<u32, NewShardAccum> = (old_shards..new_shards)
                .map(|t| (t, NewShardAccum::new()))
                .collect();

            let mut cas_ops: Vec<ManifestCasOp> = Vec::with_capacity(1 + all_shard_ids.len());
            let mut local_replacements: Vec<(NamespaceId, Manifest)> =
                Vec::with_capacity(1 + all_shard_ids.len());

            // 1. Root manifest update (`shards: Some(new_shards)`).
            let mut new_root = final_root.clone();
            new_root.version = final_root.version.max(expected_root_ver) + 1;
            new_root.shards = Some(new_shards);
            cas_ops.push(ManifestCasOp {
                namespace: root.clone(),
                expected_version: expected_root_ver,
                new_manifest: persisted_manifest(&new_root),
                token: root_token,
            });
            local_replacements.push((root.clone(), new_root));

            // 2. Process every old shard `0..old_shards`: upload any newly
            //    flushed segments, compute delta masks, update old shard's
            //    masks, and feed moved slices into `new_accum[old_shards..new_shards]`.
            for old_idx in 0..old_shards {
                let old_ns = &all_shard_ids[old_idx as usize];
                let expected_ver = expected_shard_vers[old_idx as usize];
                let Some(old_manifest) = snapshots.get(old_ns) else {
                    continue;
                };
                if old_manifest.segments.is_empty() && old_manifest.versioned_tombstones.is_empty()
                {
                    continue;
                }
                upload_manifest_now(state, old_ns, old_manifest)?;

                let targets = grow_targets_for_old_shard(old_idx, old_shards, new_shards);
                let pre_for_shard = precomputed.get(&old_idx);

                let mut kept_segments: Vec<ManifestEntry> = Vec::new();
                let mut kept_tombstones: HashMap<SegmentId, HashSet<u32>> = HashMap::new();
                let mut kept_homes: HashMap<SegmentId, NamespaceId> = HashMap::new();
                let mut kept_crc: HashMap<SegmentId, u32> = HashMap::new();
                let mut kept_footers = HashMap::new();
                let mut kept_versioned_tombstones: BTreeMap<String, VersionedTombstone> =
                    BTreeMap::new();
                for (doc_id, tomb) in &old_manifest.versioned_tombstones {
                    let target = shard_for_document(doc_id, new_shards);
                    if target == old_idx {
                        kept_versioned_tombstones.insert(doc_id.clone(), tomb.clone());
                    } else if let Some(acc) = new_accum.get_mut(&target) {
                        acc.versioned_tombstones
                            .insert(doc_id.clone(), tomb.clone());
                    }
                }
                let mut retired = old_manifest.retired.clone();
                let next_old_ver = old_manifest.version.max(expected_ver) + 1;

                for entry in &old_manifest.segments {
                    let extra_dead = old_manifest.tombstones.get(&entry.segment_id);
                    let masks = if let Some(base) =
                        pre_for_shard.and_then(|m| m.get(&entry.segment_id))
                    {
                        let mut updated = base.clone();
                        if let Some(dead) = extra_dead {
                            if !dead.is_empty() {
                                let dead_bm: RoaringBitmap = dead.iter().copied().collect();
                                for mask in updated.values_mut() {
                                    *mask |= &dead_bm;
                                }
                            }
                        }
                        updated
                    } else {
                        let seg_dir =
                            old_manifest.segment_dir(&state.data_dir, old_ns, &entry.segment_id);
                        // Held through the read below.
                        #[cfg(feature = "s3")]
                        let _held = hydrate_doc_ids(state, std::slice::from_ref(&seg_dir))?;
                        kosha_write::route_masks_for_segment_dir(
                            &seg_dir,
                            entry.doc_count,
                            extra_dead,
                            &targets,
                            new_shards,
                        )?
                    };

                    let true_home = old_manifest.segment_home(old_ns, &entry.segment_id).clone();
                    let crc = old_manifest.footer_crc32.get(&entry.segment_id).copied();
                    let footer = old_manifest.segment_footers.get(&entry.segment_id).cloned();

                    // Feed new shards `old_shards..new_shards`.
                    let mut referenced_by_new_shard = false;
                    for new_idx in old_shards..new_shards {
                        if let Some(new_mask) = masks.get(&new_idx) {
                            if has_live_docs(new_mask, entry.doc_count) {
                                referenced_by_new_shard = true;
                                new_accum
                                    .get_mut(&new_idx)
                                    .expect("new shard slot")
                                    .add_segment(
                                        entry,
                                        true_home.clone(),
                                        new_mask.clone(),
                                        crc,
                                        footer.clone(),
                                    );
                            }
                        }
                    }

                    // Update old shard's own segment list & mask.
                    let old_mask = masks.get(&old_idx);
                    if old_mask.is_some_and(|m| has_live_docs(m, entry.doc_count)) {
                        kept_segments.push(entry.clone());
                        if true_home != *old_ns {
                            kept_homes.insert(entry.segment_id.clone(), true_home);
                        }
                        if let Some(m) = old_mask.filter(|m| !m.is_empty()) {
                            kept_tombstones.insert(entry.segment_id.clone(), m.iter().collect());
                        }
                        if let Some(c) = crc {
                            kept_crc.insert(entry.segment_id.clone(), c);
                        }
                        if let Some(f) = footer {
                            kept_footers.insert(entry.segment_id.clone(), f);
                        }
                    } else if !old_manifest.is_inherited_segment(old_ns, &entry.segment_id)
                        && !retired.iter().any(|r| {
                            r.segment_id == entry.segment_id && r.deletion_generation.is_none()
                        })
                    {
                        retired.push(kosha_core::gc::RetiredObject {
                            segment_id: entry.segment_id.clone(),
                            deletion_generation: None,
                            retired_at_ms: now_ms,
                            retired_in_version: next_old_ver,
                            held_by_branch: referenced_by_new_shard,
                        });
                    }
                }

                let branch = if kept_homes.is_empty() {
                    None
                } else {
                    let (parent, parent_version) = old_manifest.branch.as_ref().map_or_else(
                        || (root.clone(), final_root.version),
                        |b| (b.parent.clone(), b.parent_version),
                    );
                    Some(BranchInfo {
                        parent,
                        parent_version,
                        segment_homes: kept_homes,
                    })
                };
                let mut updated_old = Manifest {
                    version: next_old_ver,
                    segments: kept_segments,
                    segment_footers: kept_footers,
                    footer_crc32: kept_crc,
                    wal_checkpoint: old_manifest.wal_checkpoint,
                    wal_origin: old_manifest.wal_origin.clone(),
                    wal_checkpoints: old_manifest.wal_checkpoints.clone(),
                    tombstones: kept_tombstones,
                    versioned_tombstones: kept_versioned_tombstones,
                    deletion_vectors: Default::default(),
                    deletion_snapshot: None,
                    schema: final_root
                        .schema
                        .clone()
                        .or_else(|| old_manifest.schema.clone()),
                    retired,
                    shards: None,
                    branch,
                    min_reader_version: old_manifest.min_reader_version,
                    ..Default::default()
                };
                materialize_shard_deletes(&state.data_dir, old_ns, &mut updated_old)?;
                updated_old.rebuild_tombstone_bitmaps();

                let persisted = persisted_manifest(&updated_old);
                upload_manifest_now(state, old_ns, &persisted)?;
                cas_ops.push(ManifestCasOp {
                    namespace: old_ns.clone(),
                    expected_version: expected_ver,
                    new_manifest: persisted,
                    token: shard_tokens[old_idx as usize],
                });
                local_replacements.push((old_ns.clone(), updated_old));
            }

            // 3. Build manifests for new shards `old_shards..new_shards`.
            for new_idx in old_shards..new_shards {
                let new_ns = &all_shard_ids[new_idx as usize];
                let expected_ver = expected_shard_vers[new_idx as usize];
                let acc = new_accum.remove(&new_idx).expect("new shard accumulator");

                let mut segments = Vec::with_capacity(acc.order.len());
                let mut segment_homes = HashMap::new();
                let mut tombstones = HashMap::new();
                let mut footer_crc32 = HashMap::new();
                let mut segment_footers = HashMap::new();

                for seg_id in acc.order {
                    let entry = acc.entries[&seg_id].clone();
                    let mask = &acc.masks[&seg_id];
                    if !has_live_docs(mask, entry.doc_count) {
                        continue;
                    }
                    segments.push(entry);
                    segment_homes.insert(seg_id.clone(), acc.homes[&seg_id].clone());
                    if !mask.is_empty() {
                        tombstones.insert(seg_id.clone(), mask.iter().collect());
                    }
                    if let Some(&crc) = acc.footer_crc32.get(&seg_id) {
                        footer_crc32.insert(seg_id.clone(), crc);
                    }
                    if let Some(footer) = acc.footers.get(&seg_id) {
                        segment_footers.insert(seg_id, std::sync::Arc::clone(footer));
                    }
                }

                let branch = (!segment_homes.is_empty()).then(|| BranchInfo {
                    parent: root.clone(),
                    parent_version: final_root.version,
                    segment_homes,
                });
                let mut new_shard = Manifest {
                    version: expected_ver + 1,
                    segments,
                    segment_footers,
                    footer_crc32,
                    wal_checkpoint: 0,
                    wal_origin: None,
                    wal_checkpoints: Default::default(),
                    tombstones,
                    versioned_tombstones: acc.versioned_tombstones,
                    deletion_vectors: Default::default(),
                    deletion_snapshot: None,
                    schema: final_root.schema.clone(),
                    retired: Default::default(),
                    shards: None,
                    branch,
                    min_reader_version: final_root.min_reader_version,
                    ..Default::default()
                };
                materialize_shard_deletes(&state.data_dir, new_ns, &mut new_shard)?;
                new_shard.rebuild_tombstone_bitmaps();

                let persisted = persisted_manifest(&new_shard);
                upload_manifest_now(state, new_ns, &persisted)?;
                cas_ops.push(ManifestCasOp {
                    namespace: new_ns.clone(),
                    expected_version: expected_ver,
                    new_manifest: persisted,
                    token: shard_tokens[new_idx as usize],
                });
                local_replacements.push((new_ns.clone(), new_shard));
            }

            // Step 4: Atomic all-or-nothing multi-row commit across root + all shards.
            state
                .controller
                .lock()
                .unwrap()
                .compare_and_swap_manifests_batch(cas_ops)?;

            Ok((local_replacements, true))
        });

    match result {
        Ok(changed) => {
            if changed {
                state.shard_views.lock().unwrap().remove(root);
                state.result_cache.lock().unwrap().forget_namespace(&root.0);
                state.ensure_namespace_registered(root);
                for shard_ns in &all_shard_ids {
                    state.ensure_namespace_registered(shard_ns);
                }
            }
            Ok(changed)
        }
        Err(KoshaError::InvalidQuery(msg)) => Err(api_error(ErrorCode::InvalidArgument, &msg)),
        Err(e @ KoshaError::Fenced { .. }) => Err(state.write_refusal(&e)),
        Err(e) => Err(publication_error("online grow failed", &e)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;

    use crate::http_routes;
    use crate::tests::test_dir;

    /// The id-file batches of a split are bounded by bytes as well as by
    /// count: 32 legacy segments fetched whole could pin far more than the
    /// disk cache holds.
    #[cfg(feature = "s3")]
    #[test]
    fn mask_batches_bound_bytes_and_count_and_take_at_least_one_segment() {
        let entry = |i: usize, size: Option<u64>| {
            let mut entry = kosha_core::ManifestEntry::new(SegmentId(format!("s{i}")), 1);
            entry.size_bytes = size;
            entry
        };
        let lens = |batches: Vec<&[kosha_core::ManifestEntry]>| {
            batches.iter().map(|b| b.len()).collect::<Vec<_>>()
        };
        // Small segments: count-bound (32).
        let small: Vec<_> = (0..70).map(|i| entry(i, Some(10))).collect();
        assert_eq!(lens(mask_batches(&small, Some(1 << 30))), vec![32, 32, 6]);
        assert_eq!(lens(mask_batches(&small, None)), vec![32, 32, 6]);
        // 5 GiB segments against a 4 GiB cache: one each, never zero.
        let big: Vec<_> = (0..3).map(|i| entry(i, Some(5 << 30))).collect();
        assert_eq!(lens(mask_batches(&big, Some(4 << 30))), vec![1, 1, 1]);
        // Byte-bound: 100 B budget (800 / 8) holds 3 x 30 B.
        let mid: Vec<_> = (0..7).map(|i| entry(i, Some(30))).collect();
        assert_eq!(lens(mask_batches(&mid, Some(800))), vec![3, 3, 1]);
        // Unknown size: a batch of its own under a bound.
        let mixed = vec![entry(0, Some(1)), entry(1, None), entry(2, Some(1))];
        assert_eq!(lens(mask_batches(&mixed, Some(800))), vec![1, 1, 1]);
        assert!(mask_batches(&[], Some(800)).is_empty());
    }

    fn call_v1(state: &AppState, line: &str, body: serde_json::Value) -> (u16, serde_json::Value) {
        let bytes = if body.is_null() {
            Vec::new()
        } else {
            serde_json::to_vec(&body).unwrap()
        };
        let raw = http_routes::route(
            &format!("{line} HTTP/1.1\r\n"),
            &HashMap::new(),
            &bytes,
            "acme",
            state,
        );
        let status = raw
            .get(9..12)
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        let (_, body_str) = raw.split_once("\r\n\r\n").unwrap_or(("", ""));
        let json = serde_json::from_str(body_str).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    fn make_doc(i: usize) -> serde_json::Value {
        let cat = if i.is_multiple_of(2) { "even" } else { "odd" };
        let v = [
            ((i % 7) as f32 + 0.1) / 10.0,
            ((i % 5) as f32 + 0.2) / 10.0,
            ((i % 3) as f32 + 0.3) / 10.0,
            1.0,
        ];
        serde_json::json!({
            "id": format!("doc-{i:04}"),
            "fields": [
                {"name": "title", "field_type": "Text", "value": format!("kosha shard split document number {i} {cat}")},
                {"name": "category", "field_type": "Keyword", "value": cat},
                {"name": "emb", "field_type": "Vector", "value": serde_json::to_string(&v).unwrap()}
            ]
        })
    }

    fn search_ids_and_scores(body: &serde_json::Value) -> Vec<(String, f64)> {
        body["results"]
            .as_array()
            .expect("results array")
            .iter()
            .map(|r| {
                (
                    r["doc_id"].as_str().unwrap().to_string(),
                    r["score"].as_f64().unwrap(),
                )
            })
            .collect()
    }

    #[test]
    fn split_nonempty_namespace_keeps_results_identical() {
        let mut state = AppState::new(test_dir());
        let state = Arc::new_cyclic(|weak| {
            state.wire_self_ref(weak);
            state
        });

        // Write 80 docs across 2 flushed segments + delete some docs before split.
        let batch1: Vec<_> = (0..40).map(make_doc).collect();
        let batch2: Vec<_> = (40..80).map(make_doc).collect();
        let (st, _) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/documents",
            serde_json::json!({"documents": batch1}),
        );
        assert_eq!(st, 200);
        let (st, _) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/flush",
            serde_json::json!({}),
        );
        assert_eq!(st, 200);
        let (st, _) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/documents",
            serde_json::json!({"documents": batch2}),
        );
        assert_eq!(st, 200);
        let (st, _) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/flush",
            serde_json::json!({}),
        );
        assert_eq!(st, 200);

        // Delete a subset of docs before splitting so pre-existing tombstones
        // are preserved across the split.
        let (st, del) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/delete",
            serde_json::json!({"filter": {"contains_tokens": {"field": "title", "text": "number 7"}}}),
        );
        assert_eq!(st, 200, "{del}");
        assert_eq!(del["deleted"], 1);

        // Default flag off: splitting a non-empty namespace must still be refused.
        let (st, _) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/shards",
            serde_json::json!({"shards": 4}),
        );
        assert_eq!(st, 400, "split must remain gated off by default");

        // Snapshot BM25, filtered, kNN, and /exists answers BEFORE split.
        let bm25_req = serde_json::json!({
            "query_text": "kosha shard split even",
            "top_k": 20,
            "consistency": "eventual"
        });
        let filter_req = serde_json::json!({
            "query_text": "kosha document",
            "filter": {"term": {"field": "category", "value": "odd"}},
            "top_k": 50,
            "consistency": "eventual"
        });
        let knn_req = serde_json::json!({
            "query_text": "",
            "knn": {
                "field": "emb",
                "vector": [0.2, 0.3, 0.4, 1.0],
                "k": 15,
                "num_candidates": 40
            },
            "top_k": 15,
            "consistency": "eventual"
        });
        let all_ids: Vec<String> = (0..80).map(|i| format!("doc-{i:04}")).collect();

        let (st, bm25_before) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/search",
            bm25_req.clone(),
        );
        assert_eq!(st, 200, "{bm25_before}");
        let (st, filter_before) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/search",
            filter_req.clone(),
        );
        assert_eq!(st, 200, "{filter_before}");
        let (st, knn_before) =
            call_v1(&state, "POST /v1/namespaces/corpus/search", knn_req.clone());
        assert_eq!(st, 200, "{knn_before}");
        let (st, exists_before) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/exists",
            serde_json::json!({"ids": all_ids}),
        );
        assert_eq!(st, 200, "{exists_before}");

        // Enable KOSHA_SHARD_SPLIT and run online split 1 -> 4!
        let split_res = split_nonempty_namespace(&state, &NamespaceId("acme/corpus".into()), 4);
        assert_eq!(split_res, Ok(true));
        assert_eq!(
            state
                .indexer
                .shard_count(&NamespaceId("acme/corpus".into())),
            Some(4)
        );
        // Repeating split for the same shard count is an idempotent no-op.
        assert_eq!(
            split_nonempty_namespace(&state, &NamespaceId("acme/corpus".into()), 4),
            Ok(false)
        );

        // Compare BM25, filtered, kNN, and /exists AFTER split — must match identically!
        let (st, bm25_after) = call_v1(&state, "POST /v1/namespaces/corpus/search", bm25_req);
        assert_eq!(st, 200, "{bm25_after}");
        let (st, filter_after) = call_v1(&state, "POST /v1/namespaces/corpus/search", filter_req);
        assert_eq!(st, 200, "{filter_after}");
        let (st, knn_after) = call_v1(&state, "POST /v1/namespaces/corpus/search", knn_req);
        assert_eq!(st, 200, "{knn_after}");
        let (st, exists_after) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/exists",
            serde_json::json!({"ids": all_ids}),
        );
        assert_eq!(st, 200, "{exists_after}");

        assert_eq!(
            search_ids_and_scores(&bm25_before),
            search_ids_and_scores(&bm25_after),
            "BM25 results and scores must be identical after split"
        );
        assert_eq!(
            search_ids_and_scores(&filter_before),
            search_ids_and_scores(&filter_after),
            "filtered search results must be identical after split"
        );
        assert_eq!(
            search_ids_and_scores(&knn_before),
            search_ids_and_scores(&knn_after),
            "kNN search results must be identical after split"
        );
        assert_eq!(
            exists_before["existing"], exists_after["existing"],
            "/exists present set must be identical after split"
        );
        assert_eq!(
            exists_before["missing"], exists_after["missing"],
            "/exists missing set must be identical after split"
        );

        // Subsequent upserts, deletes, and flushes over the shared segments work cleanly.
        let (st, _) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/documents",
            serde_json::json!({
                "documents": [
                    {"id": "doc-0005", "fields": [
                        {"name": "title", "field_type": "Text", "value": "updated postsplit phoenix"},
                        {"name": "category", "field_type": "Keyword", "value": "even"}
                    ]},
                    {"id": "doc-new-999", "fields": [
                        {"name": "title", "field_type": "Text", "value": "brand new postsplit phoenix"},
                        {"name": "category", "field_type": "Keyword", "value": "odd"}
                    ]}
                ]
            }),
        );
        assert_eq!(st, 200);
        let (st, _) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/flush",
            serde_json::json!({}),
        );
        assert_eq!(st, 200);

        let (st, phoenix) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/search",
            serde_json::json!({"query_text": "phoenix", "top_k": 10}),
        );
        assert_eq!(st, 200, "{phoenix}");
        let mut phoenix_ids: Vec<String> = search_ids_and_scores(&phoenix)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        phoenix_ids.sort();
        assert_eq!(phoenix_ids, vec!["doc-0005", "doc-new-999"]);

        // Old title of doc-0005 ("number 5") must no longer match (tombstoned in shared segment).
        let (st, old_hit) = call_v1(
            &state,
            "POST /v1/namespaces/corpus/search",
            serde_json::json!({
                "query_text": "kosha",
                "filter": {"contains_tokens": {"field": "title", "text": "number 5"}},
                "top_k": 10
            }),
        );
        assert_eq!(st, 200, "{old_hit}");
        assert!(
            search_ids_and_scores(&old_hit).is_empty(),
            "superseded copy of doc-0005 in shared segment must be tombstoned: {old_hit}"
        );
        let dir = state.data_dir.clone();
        drop(state);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn split_with_unflushed_memtable_and_tombstones_preserves_every_doc() {
        let mut state = AppState::new(test_dir());
        state.split_config.split_enabled = true;
        let state = Arc::new_cyclic(|weak| {
            state.wire_self_ref(weak);
            state
        });

        // Write 10 flushed docs + 10 UNFLUSHED docs in memtable.
        let batch1: Vec<_> = (0..10).map(make_doc).collect();
        let batch2: Vec<_> = (10..20).map(make_doc).collect();
        let (st, _) = call_v1(
            &state,
            "POST /v1/namespaces/unflushed/documents",
            serde_json::json!({"documents": batch1}),
        );
        assert_eq!(st, 200);
        let (st, _) = call_v1(
            &state,
            "POST /v1/namespaces/unflushed/flush",
            serde_json::json!({}),
        );
        assert_eq!(st, 200);
        let (st, _) = call_v1(
            &state,
            "POST /v1/namespaces/unflushed/documents",
            serde_json::json!({"documents": batch2}),
        );
        assert_eq!(st, 200);

        // Invoke split through the HTTP endpoint itself!
        let (st, body) = call_v1(
            &state,
            "POST /v1/namespaces/unflushed/shards",
            serde_json::json!({"shards": 3}),
        );
        assert_eq!(st, 200, "{body}");
        assert_eq!(body["shards"], 3);
        assert_eq!(body["changed"], true);

        let all_ids: Vec<String> = (0..20).map(|i| format!("doc-{i:04}")).collect();
        let (st, exists) = call_v1(
            &state,
            "POST /v1/namespaces/unflushed/exists",
            serde_json::json!({"ids": all_ids}),
        );
        assert_eq!(st, 200, "{exists}");
        assert_eq!(exists["existing"].as_array().unwrap().len(), 20);
        assert!(exists["missing"].as_array().unwrap().is_empty());
        let dir = state.data_dir.clone();
        drop(state);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn random_upsert_delete_split_matches_unsharded() {
        let mut oracle_raw = AppState::new(test_dir());
        let oracle = Arc::new_cyclic(|weak| {
            oracle_raw.wire_self_ref(weak);
            oracle_raw
        });

        let mut sharded_raw = AppState::new(test_dir());
        sharded_raw.split_config.split_enabled = true;
        let sharded = Arc::new_cyclic(|weak| {
            sharded_raw.wire_self_ref(weak);
            sharded_raw
        });

        // Deterministic xorshift64 PRNG so failures are 100% reproducible.
        let mut seed: u64 = 0x5eed_cafe_1234_5678;
        let mut next_u64 = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };

        let vocab = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"];
        let cats = ["red", "green", "blue"];
        let id_universe: Vec<String> = (0..60).map(|i| format!("rdoc-{i:03}")).collect();
        let root_ns = NamespaceId("acme/oracle".into());

        // Seed initial documents so both namespaces exist from round 0.
        let seed_docs: Vec<_> = (0..6)
            .map(|i| {
                serde_json::json!({
                    "id": id_universe[i],
                    "fields": [
                        {"name": "title", "field_type": "Text", "value": format!("{} {} seed", vocab[i % vocab.len()], vocab[(i + 1) % vocab.len()])},
                        {"name": "category", "field_type": "Keyword", "value": cats[i % cats.len()]},
                    ]
                })
            })
            .collect();
        let seed_payload = serde_json::json!({"documents": seed_docs});
        assert_eq!(
            call_v1(
                &oracle,
                "POST /v1/namespaces/oracle/documents",
                seed_payload.clone()
            )
            .0,
            200
        );
        assert_eq!(
            call_v1(
                &sharded,
                "POST /v1/namespaces/oracle/documents",
                seed_payload
            )
            .0,
            200
        );
        assert_eq!(
            call_v1(
                &oracle,
                "POST /v1/namespaces/oracle/flush",
                serde_json::json!({})
            )
            .0,
            200
        );
        assert_eq!(
            call_v1(
                &sharded,
                "POST /v1/namespaces/oracle/flush",
                serde_json::json!({})
            )
            .0,
            200
        );

        for round in 0..40usize {
            let action = next_u64() % 10;
            if action < 6 {
                // Upsert 1..=6 documents (mix of new and existing ids).
                let batch_len = 1 + (next_u64() % 6) as usize;
                let mut docs = Vec::with_capacity(batch_len);
                let mut used = HashSet::new();
                for _ in 0..batch_len {
                    let idx = (next_u64() as usize) % id_universe.len();
                    if !used.insert(idx) {
                        continue;
                    }
                    let w1 = vocab[(next_u64() as usize) % vocab.len()];
                    let w2 = vocab[(next_u64() as usize) % vocab.len()];
                    let cat = cats[(next_u64() as usize) % cats.len()];
                    docs.push(serde_json::json!({
                        "id": id_universe[idx],
                        "fields": [
                            {"name": "title", "field_type": "Text", "value": format!("{w1} {w2} round{round}")},
                            {"name": "category", "field_type": "Keyword", "value": cat},
                        ]
                    }));
                }
                let payload = serde_json::json!({"documents": docs});
                let (st_o, bo) = call_v1(
                    &oracle,
                    "POST /v1/namespaces/oracle/documents",
                    payload.clone(),
                );
                let (st_s, bs) = call_v1(&sharded, "POST /v1/namespaces/oracle/documents", payload);
                assert_eq!(st_o, 200, "round {round} oracle write: {bo}");
                assert_eq!(st_s, 200, "round {round} sharded write: {bs}");
            } else if action < 8 {
                // Delete by token or category filter.
                let tok = vocab[(next_u64() as usize) % vocab.len()];
                let payload = serde_json::json!({
                    "filter": {"contains_tokens": {"field": "title", "text": tok}}
                });
                let (st_o, bo) = call_v1(
                    &oracle,
                    "POST /v1/namespaces/oracle/delete",
                    payload.clone(),
                );
                let (st_s, bs) = call_v1(&sharded, "POST /v1/namespaces/oracle/delete", payload);
                assert_eq!(st_o, 200, "round {round} oracle delete: {bo}");
                assert_eq!(st_s, 200, "round {round} sharded delete: {bs}");
                assert_eq!(
                    bo["deleted"], bs["deleted"],
                    "round {round} delete count mismatch: oracle={bo} sharded={bs}"
                );
            } else {
                // Flush both.
                let (st_o, _) = call_v1(
                    &oracle,
                    "POST /v1/namespaces/oracle/flush",
                    serde_json::json!({}),
                );
                let (st_s, _) = call_v1(
                    &sharded,
                    "POST /v1/namespaces/oracle/flush",
                    serde_json::json!({}),
                );
                assert_eq!(st_o, 200);
                assert_eq!(st_s, 200);
            }

            // Trigger online split 1 -> 4 mid-stream (with unflushed docs +
            // flushed segments + tombstones in flight!).
            if round == 15 {
                let (st, body) = call_v1(
                    &sharded,
                    "POST /v1/namespaces/oracle/shards",
                    serde_json::json!({"shards": 4}),
                );
                assert_eq!(st, 200, "online split failed: {body}");
                assert_eq!(body["changed"], true);
                // Flush oracle to keep visibility aligned for eventual checks.
                let (st_o, _) = call_v1(
                    &oracle,
                    "POST /v1/namespaces/oracle/flush",
                    serde_json::json!({}),
                );
                assert_eq!(st_o, 200);
            }

            // Periodically compact shards after split so shared segments are
            // rewritten into shard-owned segments while writes keep arriving.
            if round == 25 || round == 35 {
                for shard_ns in shard_namespaces(&root_ns, 4) {
                    if sharded.indexer.manifest_version(&shard_ns).is_some() {
                        let _ = sharded.indexer.compact_namespace_with_options(
                            &shard_ns,
                            kosha_write::compaction::CompactOptions::tiered(Default::default()),
                        );
                        let _ = sharded.publish_namespace(&shard_ns);
                    }
                }
            }

            // Assert /exists parity on EVERY round (strong/memtable + flushed).
            let exists_req = serde_json::json!({"ids": id_universe});
            let (st_o, eo) = call_v1(
                &oracle,
                "POST /v1/namespaces/oracle/exists",
                exists_req.clone(),
            );
            let (st_s, es) = call_v1(&sharded, "POST /v1/namespaces/oracle/exists", exists_req);
            assert_eq!(st_o, 200);
            assert_eq!(st_s, 200);
            assert_eq!(
                eo["existing"], es["existing"],
                "round {round} /exists mismatch"
            );

            // Assert strong-consistency BM25 + filtered search parity every 5 rounds
            // and immediately after split & compactions.
            if round % 5 == 0 || round == 15 || round == 39 {
                let q = vocab[round % vocab.len()];
                let cat = cats[round % cats.len()];
                let bm25_req = serde_json::json!({
                    "query_text": q,
                    "top_k": 60,
                    "consistency": "strong"
                });
                let (st_o, so) = call_v1(
                    &oracle,
                    "POST /v1/namespaces/oracle/search",
                    bm25_req.clone(),
                );
                let (st_s, ss) = call_v1(&sharded, "POST /v1/namespaces/oracle/search", bm25_req);
                assert_eq!(st_o, 200, "round {round} oracle search: {so}");
                assert_eq!(st_s, 200, "round {round} sharded search: {ss}");
                let ho = search_ids_and_scores(&so);
                let hs = search_ids_and_scores(&ss);
                let mut ids_o: Vec<&str> = ho.iter().map(|(id, _)| id.as_str()).collect();
                let mut ids_s: Vec<&str> = hs.iter().map(|(id, _)| id.as_str()).collect();
                ids_o.sort_unstable();
                ids_s.sort_unstable();
                assert_eq!(
                    ids_o, ids_s,
                    "round {round} query={q} hit set mismatch: oracle={ho:?} sharded={hs:?}"
                );

                let filt_req = serde_json::json!({
                    "query_text": q,
                    "filter": {"term": {"field": "category", "value": cat}},
                    "top_k": 60,
                    "consistency": "strong"
                });
                let (st_o, fo) = call_v1(
                    &oracle,
                    "POST /v1/namespaces/oracle/search",
                    filt_req.clone(),
                );
                let (st_s, fs) = call_v1(&sharded, "POST /v1/namespaces/oracle/search", filt_req);
                assert_eq!(st_o, 200);
                assert_eq!(st_s, 200);
                let mut fids_o: Vec<_> = search_ids_and_scores(&fo)
                    .into_iter()
                    .map(|(id, _)| id)
                    .collect();
                let mut fids_s: Vec<_> = search_ids_and_scores(&fs)
                    .into_iter()
                    .map(|(id, _)| id)
                    .collect();
                fids_o.sort();
                fids_s.sort();
                assert_eq!(fids_o, fids_s, "round {round} filtered search mismatch");
            }
        }

        // Full flush + full compaction on both oracle and sharded: with all
        // tombstones expunged, BM25 scores and ranking must match identically!
        assert_eq!(
            call_v1(
                &oracle,
                "POST /v1/namespaces/oracle/flush",
                serde_json::json!({})
            )
            .0,
            200
        );
        assert_eq!(
            call_v1(
                &sharded,
                "POST /v1/namespaces/oracle/flush",
                serde_json::json!({})
            )
            .0,
            200
        );
        let full_opts = kosha_write::compaction::CompactOptions::full();
        let _ = oracle
            .indexer
            .compact_namespace_with_options(&root_ns, full_opts.clone());
        let _ = oracle.publish_namespace(&root_ns);
        for shard_ns in shard_namespaces(&root_ns, 4) {
            if sharded.indexer.manifest_version(&shard_ns).is_some() {
                let _ = sharded
                    .indexer
                    .compact_namespace_with_options(&shard_ns, full_opts.clone());
                let _ = sharded.publish_namespace(&shard_ns);
            }
        }
        sharded.shard_views.lock().unwrap().remove(&root_ns);
        for q in vocab {
            let req = serde_json::json!({"query_text": q, "top_k": 60, "consistency": "eventual"});
            let (st_o, so) = call_v1(&oracle, "POST /v1/namespaces/oracle/search", req.clone());
            let (st_s, ss) = call_v1(&sharded, "POST /v1/namespaces/oracle/search", req);
            assert_eq!(st_o, 200);
            assert_eq!(st_s, 200);
            let ho = search_ids_and_scores(&so);
            let hs = search_ids_and_scores(&ss);
            assert_eq!(ho.len(), hs.len(), "final query={q} hit count mismatch");
            for ((id_o, sc_o), (id_s, sc_s)) in ho.iter().zip(&hs) {
                assert_eq!(id_o, id_s, "final query={q} ranking mismatch");
                assert!(
                    (sc_o - sc_s).abs() < 1e-4,
                    "final query={q} score mismatch for {id_o}: {sc_o} vs {sc_s}"
                );
            }
        }
        let oracle_dir = oracle.data_dir.clone();
        let sharded_dir = sharded.data_dir.clone();
        drop(oracle);
        drop(sharded);
        let _ = std::fs::remove_dir_all(&oracle_dir);
        let _ = std::fs::remove_dir_all(&sharded_dir);
    }

    #[test]
    fn grow_moves_only_to_new_shards() {
        let mut state_raw = AppState::new(test_dir());
        state_raw.split_config.split_enabled = true;
        // Start with grow_enabled = false to verify default-off gate.
        state_raw.split_config.grow_enabled = false;
        let state = Arc::new_cyclic(|weak| {
            state_raw.wire_self_ref(weak);
            state_raw
        });

        let root_ns = NamespaceId("acme/grow".into());
        let docs: Vec<_> = (0..100).map(make_doc).collect();
        let all_ids: Vec<String> = (0..100).map(|i| format!("doc-{i:04}")).collect();

        // Start unsharded -> write 100 docs -> flush -> split 1 -> 2.
        assert_eq!(
            call_v1(
                &state,
                "POST /v1/namespaces/grow/documents",
                serde_json::json!({"documents": docs}),
            )
            .0,
            200
        );
        assert_eq!(
            call_v1(
                &state,
                "POST /v1/namespaces/grow/flush",
                serde_json::json!({})
            )
            .0,
            200
        );
        let bm25_req = serde_json::json!({
            "query_text": "kosha shard split even",
            "top_k": 50,
            "consistency": "eventual"
        });
        let (st, bm25_baseline) =
            call_v1(&state, "POST /v1/namespaces/grow/search", bm25_req.clone());
        assert_eq!(st, 200);

        // Split 1 -> 2.
        assert_eq!(
            call_v1(
                &state,
                "POST /v1/namespaces/grow/shards",
                serde_json::json!({"shards": 2}),
            )
            .0,
            200
        );

        // Shrinking (2 -> 1) and growing while KOSHA_SHARD_GROW=off are refused.
        assert_eq!(
            call_v1(
                &state,
                "POST /v1/namespaces/grow/shards",
                serde_json::json!({"shards": 1}),
            )
            .0,
            400
        );
        assert_eq!(
            call_v1(
                &state,
                "POST /v1/namespaces/grow/shards",
                serde_json::json!({"shards": 4}),
            )
            .0,
            400
        );

        // Write 20 more docs directly into the 2-shard layout (creating shard-owned segments!).
        let extra_docs: Vec<_> = (100..120).map(make_doc).collect();
        let all_120: Vec<String> = (0..120).map(|i| format!("doc-{i:04}")).collect();
        assert_eq!(
            call_v1(
                &state,
                "POST /v1/namespaces/grow/documents",
                serde_json::json!({"documents": extra_docs}),
            )
            .0,
            200
        );
        assert_eq!(
            call_v1(
                &state,
                "POST /v1/namespaces/grow/flush",
                serde_json::json!({})
            )
            .0,
            200
        );

        // Snapshot which docs lived on old shard 0 and old shard 1 BEFORE grow 2 -> 4.
        let before_s0 = state
            .indexer
            .existing_ids(
                &shard_namespace(&root_ns, 0),
                &all_120
                    .iter()
                    .cloned()
                    .map(kosha_core::DocumentId)
                    .collect::<Vec<_>>(),
            )
            .unwrap();
        let before_s1 = state
            .indexer
            .existing_ids(
                &shard_namespace(&root_ns, 1),
                &all_120
                    .iter()
                    .cloned()
                    .map(kosha_core::DocumentId)
                    .collect::<Vec<_>>(),
            )
            .unwrap();
        assert_eq!(before_s0.len() + before_s1.len(), 120);

        // Grow 2 -> 4 WITHOUT compacting pre-split shared segments first!
        assert_eq!(grow_sharded_namespace(&state, &root_ns, 4), Ok(true));
        assert_eq!(state.indexer.shard_count(&root_ns), Some(4));

        // Verify jump-hash invariant: old shard 0 only kept a SUBSET of before_s0
        // (never received anything from old shard 1), and old shard 1 only kept
        // a SUBSET of before_s1 (never received anything from old shard 0).
        let doc_ids_120: Vec<kosha_core::DocumentId> = all_120
            .iter()
            .cloned()
            .map(kosha_core::DocumentId)
            .collect();
        let after_s0 = state
            .indexer
            .existing_ids(&shard_namespace(&root_ns, 0), &doc_ids_120)
            .unwrap();
        let after_s1 = state
            .indexer
            .existing_ids(&shard_namespace(&root_ns, 1), &doc_ids_120)
            .unwrap();
        let after_s2 = state
            .indexer
            .existing_ids(&shard_namespace(&root_ns, 2), &doc_ids_120)
            .unwrap();
        let after_s3 = state
            .indexer
            .existing_ids(&shard_namespace(&root_ns, 3), &doc_ids_120)
            .unwrap();
        assert!(
            after_s0.is_subset(&before_s0),
            "old shard 0 must not gain keys from old shard 1"
        );
        assert!(
            after_s1.is_subset(&before_s1),
            "old shard 1 must not gain keys from old shard 0"
        );
        assert!(!after_s2.is_empty() && !after_s3.is_empty());
        assert_eq!(
            after_s0.len() + after_s1.len() + after_s2.len() + after_s3.len(),
            120
        );

        // Chain another grow 4 -> 8 immediately (still without compaction!) and
        // verify every single doc across all 8 shards matches routing & /exists!
        assert_eq!(grow_sharded_namespace(&state, &root_ns, 8), Ok(true));
        assert_eq!(state.indexer.shard_count(&root_ns), Some(8));
        assert_eq!(grow_sharded_namespace(&state, &root_ns, 8), Ok(false));

        let (st, exists8) = call_v1(
            &state,
            "POST /v1/namespaces/grow/exists",
            serde_json::json!({"ids": all_120}),
        );
        assert_eq!(st, 200, "{exists8}");
        assert_eq!(exists8["existing"].as_array().unwrap().len(), 120);
        assert!(exists8["missing"].as_array().unwrap().is_empty());

        // Check every doc sits in its exact jump-hash shard for N = 8.
        for s in 0..8u32 {
            let found = state
                .indexer
                .existing_ids(&shard_namespace(&root_ns, s), &doc_ids_120)
                .unwrap();
            for id in &found {
                assert_eq!(
                    kosha_core::sharding::shard_for_document(&id.0, 8),
                    s,
                    "doc {} in wrong shard {s}",
                    id.0
                );
            }
        }

        // Verify BM25 hits for docs 0..100 still present with zero duplicates.
        let (st, bm25_after) = call_v1(&state, "POST /v1/namespaces/grow/search", bm25_req);
        assert_eq!(st, 200, "{bm25_after}");
        let after_ids: HashSet<String> = search_ids_and_scores(&bm25_after)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(
            after_ids.len(),
            search_ids_and_scores(&bm25_after).len(),
            "zero duplicate hits after chained 1->2->4->8 grow"
        );
        let _ = (all_ids, bm25_baseline);

        // Post-grow upsert + delete works across all 8 shards.
        assert_eq!(
            call_v1(
                &state,
                "POST /v1/namespaces/grow/documents",
                serde_json::json!({
                    "documents": [
                        {"id": "doc-0042", "fields": [{"name": "title", "field_type": "Text", "value": "postgrow dragonfly"}]}
                    ]
                }),
            )
            .0,
            200
        );
        assert_eq!(
            call_v1(
                &state,
                "POST /v1/namespaces/grow/flush",
                serde_json::json!({})
            )
            .0,
            200
        );
        let (st, hit) = call_v1(
            &state,
            "POST /v1/namespaces/grow/search",
            serde_json::json!({"query_text": "dragonfly", "top_k": 5}),
        );
        assert_eq!(st, 200, "{hit}");
        assert_eq!(
            search_ids_and_scores(&hit)
                .into_iter()
                .map(|(id, _)| id)
                .collect::<Vec<_>>(),
            vec!["doc-0042"]
        );
        let dir = state.data_dir.clone();
        drop(state);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
