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
use kosha_core::sharding::{shard_namespaces, MAX_SHARDS};
use kosha_core::split::{has_live_docs, RoaringBitmap};
use kosha_core::{KoshaError, Manifest, ManifestCasOp, ManifestEntry, NamespaceId, SegmentId};

use crate::{api_error, publication_error, read_only_rejection, server_error, AppState, ErrorCode};

/// Feature flags gating online split (`KOSHA_SHARD_SPLIT`, P3-4).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SplitConfig {
    pub(crate) split_enabled: bool,
}

impl SplitConfig {
    pub(crate) fn from_env() -> Result<Self, String> {
        let split_enabled = parse_flag(
            "KOSHA_SHARD_SPLIT",
            std::env::var("KOSHA_SHARD_SPLIT").ok().as_deref(),
        )?;
        Ok(Self { split_enabled })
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

#[cfg(feature = "s3")]
fn hydrate_doc_ids(state: &AppState, dirs: &[std::path::PathBuf]) -> Result<(), KoshaError> {
    if dirs.is_empty() {
        return Ok(());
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
    Ok(())
}

/// Precompute route masks for all segments of `manifest` off-line.
fn precompute_masks_for_manifest(
    state: &AppState,
    ns: &NamespaceId,
    manifest: &Manifest,
    targets: &[u32],
    new_shards: u32,
) -> Result<HashMap<SegmentId, HashMap<u32, RoaringBitmap>>, KoshaError> {
    #[cfg(feature = "s3")]
    {
        let dirs: Vec<std::path::PathBuf> = manifest
            .segments
            .iter()
            .map(|e| manifest.segment_dir(&state.data_dir, ns, &e.segment_id))
            .collect();
        hydrate_doc_ids(state, &dirs)?;
    }
    let mut out = HashMap::with_capacity(manifest.segments.len());
    for entry in &manifest.segments {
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
    if let Err(e) = state.ensure_writable(root) {
        return Err(e);
    }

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
                    #[cfg(feature = "s3")]
                    {
                        let seg_dir =
                            final_root.segment_dir(&state.data_dir, root, &entry.segment_id);
                        hydrate_doc_ids(state, &[seg_dir])?;
                    }
                    let seg_dir = final_root.segment_dir(&state.data_dir, root, &entry.segment_id);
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Arc;

    use crate::http_routes;
    use crate::tests::test_dir;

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
        let cat = if i % 2 == 0 { "even" } else { "odd" };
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
    }
}
