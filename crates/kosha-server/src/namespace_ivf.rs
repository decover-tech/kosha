//! G4 step 1 server glue (`work/handoffs/design-g4-namespace-ivf.md`):
//! the on-demand namespace index build (`POST /v1/admin/namespace-ivf`)
//! and shadow kNN reads.
//!
//! Everything here is inert unless `KOSHA_NAMESPACE_IVF=1` **and** the
//! namespace's schema sets `vector_index.mode = "shadow"`:
//!
//! - **Build** reads the committed manifest, gives segments without one a
//!   row-id span (its own compare-and-swap), builds the index from the
//!   segments' `doc_vectors.bin` (`kosha_segment::namespace_ivf::build`),
//!   uploads the objects under `{ns}/ivf/{field}/g{generation}/` and then
//!   references them from `Manifest::vector_indexes` with one more CAS.
//!   Rebuild-on-demand only: segments published later are *uncovered*.
//! - **Shadow**: a pure single-vector kNN search of an opted-in namespace
//!   that has an index is queued (bounded, dropped when full) after its
//!   result is computed; a background thread probes the index, resolves
//!   the row ids to documents, and records recall@k against the served
//!   hits, the work done and its latency (metrics + one log line). The
//!   served response is built from the served result only: the shadow
//!   never sees the response and the response never waits for it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::mpsc::{sync_channel, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use kosha_core::row_ids::{namespace_ivf_enabled, VectorIndexMode, VectorIndexRef, ROW_IDS_FILE};
use kosha_core::{
    DistanceMetric, FilterClause, KnnQuery, KoshaError, Manifest, NamespaceId, SearchQuery,
    SearchResult,
};
use kosha_segment::namespace_ivf::{
    self as ivf, BuildSegment, LocalCells, NamespaceIvf, ProbeParams, RowIdResolver, SegmentRowIds,
};

use crate::api_error::{api_error, ErrorCode};
use crate::AppState;

/// Shadow jobs waiting for the worker. A job holds an `Arc` of the
/// manifest, the query vector and the served ids (~2 KB at 384-d), so
/// the queue is bounded at well under a megabyte; a full queue drops the
/// job (`kosha_ivf_shadow_queries{outcome="dropped"}`).
const SHADOW_QUEUE: usize = 64;
/// Cell cluster tables kept parsed per loaded index (the design's L2 LRU).
const HEADER_CACHE_BYTES: usize = 64 << 20;
/// Indexes kept loaded (top level resident, ~cells x 4 x dim bytes each).
const LOADED_INDEXES: usize = 4;
/// Document ids kept for resolving shadow hits, over all segments
/// (~30 bytes each: ~120 MB). A segment's ids are loaded whole on its
/// first hit and evicted oldest-first.
const DOC_ID_CACHE_IDS: usize = 4_000_000;
/// Row-id resolvers kept (one per namespace manifest version).
const RESOLVERS: usize = 8;
/// Most a filter's selectivity widens the shadow budget and cells: today's
/// `KOSHA_KNN_FILTER_BUDGET_MAX_SCALE` default (kosha-query), the same
/// rule the served planner applies to its budget.
const FILTER_MAX_SCALE: f64 = 8.0;

/// `(namespace, manifest version)` a cached resolver belongs to.
type ResolverKey = (String, u64);

/// Per-process state of the namespace index.
#[derive(Default)]
pub(crate) struct IvfRuntime {
    /// Build status by namespace: the last build's report, or "running".
    builds: Mutex<HashMap<String, serde_json::Value>>,
    loaded: Mutex<VecDeque<(String, Arc<Loaded>)>>,
    resolvers: Mutex<VecDeque<(ResolverKey, Arc<RowIdResolver>)>>,
    doc_ids: Mutex<DocIdCache>,
    queue: OnceLock<SyncSender<ShadowJob>>,
}

struct Loaded {
    ivf: NamespaceIvf,
    cells: LocalCells,
}

#[derive(Default)]
struct DocIdCache {
    map: HashMap<(String, String), Arc<Vec<Box<str>>>>,
    order: VecDeque<(String, String)>,
    ids: usize,
}

/// Field name as a storage path component.
fn path_component(field: &str) -> String {
    field
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

/// Make `data_dir/rel` local: streamed from object storage when the
/// server has one, else it must already be on disk.
fn fetch_file(state: &AppState, rel: &str) -> Result<(), KoshaError> {
    let dest = state.data_dir.join(rel);
    if dest.is_file() {
        return Ok(());
    }
    #[cfg(feature = "s3")]
    if let Some(s3) = &state.s3_storage {
        let tmp = dest.with_extension(format!("ivf-tmp-{}", std::process::id()));
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let fetched = s3.get_object_to_file(rel, &tmp);
        if let Err(e) = fetched {
            let _ = std::fs::remove_file(&tmp);
            return Err(e);
        }
        std::fs::rename(&tmp, &dest)?;
        return Ok(());
    }
    Err(KoshaError::Io(std::io::Error::new(
        std::io::ErrorKind::NotFound,
        format!("{rel} is not local and there is no object store"),
    )))
}

/// Upload `rels` (paths under the data dir) to object storage, if any.
fn upload_files(state: &AppState, rels: &[String]) -> Result<(), KoshaError> {
    #[cfg(feature = "s3")]
    if let Some(s3) = &state.s3_storage {
        return s3.put_local_files(rels, |_| {});
    }
    let _ = (state, rels);
    Ok(())
}

// ─── Build ─────────────────────────────────────────────────────────────────

/// `POST /v1/admin/namespace-ivf`: `{"namespace", "field", "action":
/// "build" | "status", "async": bool}`. A build runs on a background thread
/// when `async` is true (poll `status`), else in the request.
pub(crate) fn handle_admin(body: &[u8], tenant: &str, state: &AppState) -> String {
    let req: serde_json::Value = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => return api_error(ErrorCode::InvalidArgument, &format!("invalid JSON: {e}")),
    };
    let Some(ns_raw) = req.get("namespace").and_then(|v| v.as_str()) else {
        return api_error(ErrorCode::InvalidArgument, "missing 'namespace'");
    };
    let ns = {
        let controller = state.controller.lock().unwrap();
        let known = |n: &NamespaceId| controller.manifest_version(n).ok().flatten().is_some();
        let bare = NamespaceId(ns_raw.to_string());
        let scoped = NamespaceId(crate::tenant_namespace(tenant, ns_raw));
        if known(&bare) {
            bare
        } else if known(&scoped) {
            scoped
        } else {
            return crate::namespace_not_found(ns_raw);
        }
    };
    match req
        .get("action")
        .and_then(|v| v.as_str())
        .unwrap_or("status")
    {
        "status" => {
            let status = state.ivf.builds.lock().unwrap().get(&ns.0).cloned();
            let indexes = state
                .controller
                .lock()
                .unwrap()
                .manifest_cloned(&ns)
                .map(|m| serde_json::to_value(&m.vector_indexes).unwrap_or_default());
            crate::json_ok(&serde_json::json!({
                "namespace": ns.0,
                "enabled": namespace_ivf_enabled(),
                "build": status,
                "vector_indexes": indexes,
            }))
        }
        "build" => {
            let Some(field) = req.get("field").and_then(|v| v.as_str()) else {
                return api_error(ErrorCode::InvalidArgument, "missing 'field'");
            };
            if !namespace_ivf_enabled() {
                return api_error(
                    ErrorCode::InvalidArgument,
                    "namespace vector indexes are off on this server (KOSHA_NAMESPACE_IVF)",
                );
            }
            {
                let mut builds = state.ivf.builds.lock().unwrap();
                if builds.get(&ns.0).is_some_and(|s| s["state"] == "running") {
                    return api_error(ErrorCode::Conflict, "a build of this namespace is running");
                }
                builds.insert(
                    ns.0.clone(),
                    serde_json::json!({"state": "running", "field": field}),
                );
            }
            let run_async = req.get("async").and_then(|v| v.as_bool()).unwrap_or(false);
            let field = field.to_string();
            if run_async {
                let Some(owner) = state.self_ref.upgrade() else {
                    state.ivf.builds.lock().unwrap().remove(&ns.0);
                    return api_error(ErrorCode::Internal, "server state unavailable");
                };
                let ns2 = ns.clone();
                std::thread::Builder::new()
                    .name("kosha-ivf-build".into())
                    .spawn(move || {
                        let _ = run_build(&owner, &ns2, &field);
                    })
                    .map(|_| {
                        crate::json_ok(&serde_json::json!({"namespace": ns.0, "state": "running"}))
                    })
                    .unwrap_or_else(|e| api_error(ErrorCode::Internal, &e.to_string()))
            } else {
                let status = run_build(state, &ns, &field);
                if status["state"] == "done" {
                    crate::json_ok(&status)
                } else {
                    api_error(
                        ErrorCode::InvalidArgument,
                        status["error"].as_str().unwrap_or("build failed"),
                    )
                }
            }
        }
        "emulate_today" => {
            if !namespace_ivf_enabled() {
                return api_error(
                    ErrorCode::InvalidArgument,
                    "namespace vector indexes are off on this server (KOSHA_NAMESPACE_IVF)",
                );
            }
            match emulate_today(state, &ns, &req) {
                Ok(v) => crate::json_ok(&v),
                Err(e) => api_error(ErrorCode::InvalidArgument, &e.to_string()),
            }
        }
        other => api_error(
            ErrorCode::InvalidArgument,
            &format!("unknown action '{other}' (build|status|emulate_today)"),
        ),
    }
}

/// Build and publish; record and return the status.
fn run_build(state: &AppState, ns: &NamespaceId, field: &str) -> serde_json::Value {
    let started = Instant::now();
    let status = match build_and_publish(state, ns, field) {
        Ok(mut report) => {
            report["state"] = "done".into();
            report["wall_ms"] = (started.elapsed().as_secs_f64() * 1e3).into();
            state.metrics.record_ivf_build(true);
            report
        }
        Err(e) => {
            state.metrics.record_ivf_build(false);
            eprintln!(
                "WARN: namespace ivf build of {} field '{field}' failed: {e}",
                ns.0
            );
            serde_json::json!({"state": "failed", "field": field, "error": e.to_string()})
        }
    };
    println!("namespace ivf build: ns={} field={field} {status}", ns.0);
    state
        .ivf
        .builds
        .lock()
        .unwrap()
        .insert(ns.0.clone(), status.clone());
    status
}

/// One compare-and-swap of the committed manifest, retried on conflict,
/// under this namespace's publication lock (a local writer sees it as an
/// ordinary concurrent commit and rebases, carrying what this changed).
/// `change` returns `false` for "nothing to do".
fn cas_manifest(
    state: &AppState,
    ns: &NamespaceId,
    mut change: impl FnMut(&mut Manifest) -> Result<bool, KoshaError>,
) -> Result<Option<u64>, KoshaError> {
    let lock = state.publication_lock(ns);
    let _guard = lock.lock().unwrap();
    for _ in 0..8 {
        let Some(mut manifest) = state.controller.lock().unwrap().manifest_cloned(ns) else {
            return Err(KoshaError::NamespaceNotFound(ns.clone()));
        };
        let expected = manifest.version;
        if !change(&mut manifest)? {
            return Ok(None);
        }
        manifest.version = expected + 1;
        let version = manifest.version;
        match state
            .controller
            .lock()
            .unwrap()
            .compare_and_swap_manifest(ns, expected, manifest)
        {
            Ok(()) => return Ok(Some(version)),
            Err(KoshaError::ManifestConflict { .. }) => continue,
            Err(e) => return Err(e),
        }
    }
    Err(KoshaError::Io(std::io::Error::other(
        "the manifest kept changing; try again",
    )))
}

fn build_and_publish(
    state: &AppState,
    ns: &NamespaceId,
    field: &str,
) -> Result<serde_json::Value, KoshaError> {
    // Segments without a row-id span (written before the opt-in, or not
    // published since) get one now.
    let assigned = cas_manifest(state, ns, |m| {
        if !m.row_ids_wanted() {
            return Err(KoshaError::InvalidQuery(
                "the namespace does not opt in: set schema vector_index.mode=\"shadow\"".into(),
            ));
        }
        Ok(m.assign_row_ids() > 0)
    })?;
    let manifest = state
        .hydrated_remote_manifest(ns)?
        .ok_or_else(|| KoshaError::NamespaceNotFound(ns.clone()))?;
    let mut segments: Vec<(u64, String, BuildSegment)> = Vec::new();
    for entry in &manifest.segments {
        let Some(span) = entry.row_ids else { continue };
        let dir = manifest.segment_dir(&state.data_dir, ns, &entry.segment_id);
        let rel = manifest.segment_rel_dir(ns, &entry.segment_id);
        fetch_file(state, &format!("{rel}/footer.json"))?;
        let footer = kosha_segment::SegmentReader::read_footer(&dir)?;
        let holds_field = footer.doc_vectors
            && footer
                .vector_fields
                .as_ref()
                .is_some_and(|fields| fields.iter().any(|f| f.name == field));
        if !holds_field {
            // No vector of this field: nothing to index, nothing to fetch.
            continue;
        }
        fetch_file(state, &format!("{rel}/{}", kosha_segment::DOC_VECTORS_FILE))?;
        if span.f {
            fetch_file(state, &format!("{rel}/{ROW_IDS_FILE}"))?;
        }
        segments.push((
            span.lo,
            entry.segment_id.0.clone(),
            BuildSegment {
                dir,
                doc_count: entry.doc_count,
                span,
                dead: manifest
                    .tombstones
                    .get(&entry.segment_id)
                    .cloned()
                    .unwrap_or_default(),
            },
        ));
    }
    segments.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let segments: Vec<BuildSegment> = segments.into_iter().map(|s| s.2).collect();

    let generation = crate::unix_millis();
    let prefix = format!("{}/ivf/{}/g{generation}", ns.0, path_component(field));
    let out = state.data_dir.join(&prefix);
    let scratch = state
        .data_dir
        .join(".ivf-build")
        .join(format!("{}-{generation}", path_component(&ns.0)));
    let build_started = Instant::now();
    let built = ivf::build(field, &segments, &scratch, &out);
    let _ = std::fs::remove_dir_all(&scratch);
    let report = built?;
    let build_ms = build_started.elapsed().as_secs_f64() * 1e3;

    let upload_started = Instant::now();
    let rels: Vec<String> = report
        .files
        .iter()
        .map(|(name, _)| format!("{prefix}/{name}"))
        .collect();
    upload_files(state, &rels)?;
    let upload_ms = upload_started.elapsed().as_secs_f64() * 1e3;

    let reference = VectorIndexRef {
        generation,
        prefix: prefix.clone(),
        dim: report.dim,
        metric: DistanceMetric::Cosine,
        cells: report.cells,
        clusters: report.clusters,
        docs: report.docs,
        covered_below: manifest.next_row_id,
        built_from_version: manifest.version,
        bytes: report.bytes,
        built_at_ms: generation,
    };
    let published = cas_manifest(state, ns, |m| {
        if m.vector_indexes
            .get(field)
            .is_some_and(|r| r.generation >= generation)
        {
            return Err(KoshaError::InvalidQuery(
                "a newer index of this field was published meanwhile".into(),
            ));
        }
        m.vector_indexes
            .insert(field.to_string(), reference.clone());
        Ok(true)
    })?;
    let mut value = serde_json::to_value(&report).unwrap_or_default();
    value["field"] = field.into();
    value["reference"] = serde_json::to_value(&reference).unwrap_or_default();
    value["spans_assigned_version"] = assigned.into();
    value["published_version"] = published.into();
    value["segments"] = segments.len().into();
    value["build_ms"] = build_ms.into();
    value["upload_ms"] = upload_ms.into();
    Ok(value)
}

/// Diagnostic (G4 step 1, item e): the offline prototype's model of
/// today's kNN run over **this server's actual segments**: every posting
/// centroid of every segment scored by cosine distance (radius alpha 0),
/// the best `budget` postings namespace-wide probed (`auto` = today's
/// `max(nc, min(ceil(0.05 P), 20000))`), their members scanned exactly
/// from `doc_vectors.bin`, top `k`. No per-segment refill, two-stage
/// bounds, relative cutoff or exact plan: what the prototype's `seg` mode
/// does. Comparing its recall with the served path's and the prototype's
/// separates "different segments" from "different probe rules".
/// Unfiltered only; reads whole vector files of every segment (fetched to
/// the local disk), so run it on a test stack, never in production.
fn emulate_today(
    state: &AppState,
    ns: &NamespaceId,
    req: &serde_json::Value,
) -> Result<serde_json::Value, KoshaError> {
    use kosha_segment::vector_dot as dot;
    let normalize_in_place = |v: &mut [f32]| {
        let n = dot(v, v).sqrt();
        if n > 0.0 {
            v.iter_mut().for_each(|x| *x /= n);
        }
    };
    let field = req["field"].as_str().unwrap_or("vec");
    let k = req["k"].as_u64().unwrap_or(10) as usize;
    let nc = req["num_candidates"].as_u64().unwrap_or(100) as usize;
    let queries: Vec<Vec<f32>> = serde_json::from_value(req["queries"].clone())
        .map_err(|e| KoshaError::InvalidQuery(format!("queries: {e}")))?;
    let manifest = state
        .hydrated_remote_manifest(ns)?
        .ok_or_else(|| KoshaError::NamespaceNotFound(ns.clone()))?;
    // (segment index, centroid, member doc_seqs) of every posting.
    let mut postings: Vec<(usize, Vec<f32>, Vec<u32>)> = Vec::new();
    let mut segs = Vec::new();
    for (si, entry) in manifest.segments.iter().enumerate() {
        let rel = manifest.segment_rel_dir(ns, &entry.segment_id);
        for f in [
            "footer.json",
            "vector.idx",
            "vector.offsets",
            kosha_segment::DOC_VECTORS_FILE,
        ]
        .into_iter()
        .chain(kosha_segment::DOC_ID_FILES)
        {
            fetch_file(state, &format!("{rel}/{f}"))?;
        }
        let dir = manifest.segment_dir(&state.data_dir, ns, &entry.segment_id);
        let reader = kosha_segment::SegmentReader::open_with_arc_footer_lazy(
            dir.clone(),
            true,
            None,
            None,
            false,
            false,
        )?;
        let Some(layout) = reader.vector_posting_layout(field)? else {
            continue;
        };
        for p in layout.postings {
            let mut c = p.centroid;
            normalize_in_place(&mut c);
            postings.push((si, c, p.doc_seqs));
        }
        segs.push(si);
    }
    let total = postings.len();
    let budget = match req["budget"].as_u64() {
        Some(b) => b as usize,
        None => nc.max(((total as f64 * 0.05).ceil() as usize).min(20_000)),
    };
    // Per query: the probed postings; per segment: which docs to score.
    let mut probed: Vec<Vec<usize>> = Vec::with_capacity(queries.len());
    let mut wanted: HashMap<usize, Vec<u32>> = HashMap::new();
    let mut qn: Vec<Vec<f32>> = Vec::with_capacity(queries.len());
    for q in &queries {
        let mut q = q.clone();
        normalize_in_place(&mut q);
        let mut scored: Vec<(f32, usize)> = postings
            .iter()
            .enumerate()
            .map(|(i, p)| ((1.0f32 - dot(&q, &p.1)).max(0.0), i))
            .collect();
        if budget < scored.len() {
            scored.select_nth_unstable_by(budget, |a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
            scored.truncate(budget);
        }
        let ids: Vec<usize> = scored.into_iter().map(|(_, i)| i).collect();
        for &i in &ids {
            wanted
                .entry(postings[i].0)
                .or_default()
                .extend(&postings[i].2);
        }
        probed.push(ids);
        qn.push(q);
    }
    // Score every wanted (segment, doc) once against every query that
    // probed it: vectors read segment by segment.
    let mut scores: HashMap<(usize, u32), Vec<f32>> = HashMap::new();
    for (si, mut docs) in wanted {
        docs.sort_unstable();
        docs.dedup();
        let dir = manifest.segment_dir(&state.data_dir, ns, &manifest.segments[si].segment_id);
        let dv = kosha_segment::DocVectors::open(dir.join(kosha_segment::DOC_VECTORS_FILE))?;
        for chunk in docs.chunks(4096) {
            dv.visit_field_vectors(field, chunk, |seq, v| {
                let mut v = v.to_vec();
                normalize_in_place(&mut v);
                scores.insert((si, seq), qn.iter().map(|q| dot(q, &v)).collect());
            })?;
        }
    }
    let mut results = Vec::with_capacity(queries.len());
    let mut docs_scanned = Vec::with_capacity(queries.len());
    for (qi, ids) in probed.iter().enumerate() {
        let mut top: Vec<(f32, usize, u32)> = Vec::new();
        let mut scanned = 0usize;
        for &i in ids {
            let si = postings[i].0;
            for &seq in &postings[i].2 {
                if manifest
                    .tombstones
                    .get(&manifest.segments[si].segment_id)
                    .is_some_and(|t| t.contains(&seq))
                {
                    continue;
                }
                scanned += 1;
                if let Some(s) = scores.get(&(si, seq)) {
                    top.push((s[qi], si, seq));
                }
            }
        }
        top.sort_by(|a, b| b.0.total_cmp(&a.0).then((a.1, a.2).cmp(&(b.1, b.2))));
        top.dedup_by(|a, b| a.1 == b.1 && a.2 == b.2);
        top.truncate(k);
        let mut out = Vec::with_capacity(k);
        for (_, si, seq) in top {
            let ids = doc_ids(state, ns, &manifest, si)?;
            out.push(
                ids.get(seq as usize)
                    .map(|s| s.to_string())
                    .unwrap_or_default(),
            );
        }
        results.push(out);
        docs_scanned.push(scanned);
    }
    let sizes: Vec<usize> = postings.iter().map(|p| p.2.len()).collect();
    Ok(serde_json::json!({
        "segments": segs.len(),
        "postings": total,
        "mean_posting_size": sizes.iter().sum::<usize>() as f64 / total.max(1) as f64,
        "budget": budget,
        "docs_scanned": docs_scanned,
        "results": results,
    }))
}

// ─── Shadow reads ──────────────────────────────────────────────────────────

/// One served kNN search to replay on the namespace index.
pub(crate) struct ShadowJob {
    ns: NamespaceId,
    /// The manifest the served search scored (deletes hydrated).
    manifest: Arc<Manifest>,
    knn: KnnQuery,
    filter: Option<FilterClause>,
    served: Vec<String>,
    served_ms: f64,
    served_vectors: usize,
    served_postings: usize,
    served_segments: usize,
    served_mode: &'static str,
}

/// What one shadow probe found.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub(crate) struct ShadowOutcome {
    pub ids: Vec<String>,
    pub hits: usize,
    pub served: usize,
    pub stats: ivf::ProbeStats,
    pub selectivity: Option<f64>,
    pub filter_scale: f64,
    pub dead: usize,
    pub uncovered_docs: u64,
    pub filter_ms: f64,
    pub probe_ms: f64,
    pub resolve_ms: f64,
    pub total_ms: f64,
    pub fetched_bytes: u64,
}

/// Queue a shadow probe of a served search when this namespace and query
/// qualify; never blocks, never touches `result`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn maybe_submit(
    state: &AppState,
    ns: &NamespaceId,
    manifest: &Arc<Manifest>,
    plain: bool,
    query: &SearchQuery,
    result: &SearchResult,
    phases: &kosha_query::SearchPhaseStats,
    served_ms: f64,
) {
    if !namespace_ivf_enabled() || !plain {
        return;
    }
    let shadow = manifest
        .schema
        .as_ref()
        .and_then(|s| s.vector_index)
        .is_some_and(|v| v.mode == VectorIndexMode::Shadow);
    let Some(knn) = query.knn.as_ref() else {
        return;
    };
    if !shadow || !manifest.vector_indexes.contains_key(&knn.field) {
        return;
    }
    // Pure single-vector kNN in score order: `results` are the neighbours.
    let pure = query.query_text.is_empty()
        && !knn.exact
        && knn.vectors.is_none()
        && !knn.vector.is_empty()
        && query.sort.is_empty()
        && query.from == 0
        && query.rrf_subqueries().is_none();
    if !pure {
        return;
    }
    let served: Vec<String> = result
        .results
        .iter()
        .take(knn.k)
        .map(|hit| hit.doc_id.0.clone())
        .collect();
    let job = ShadowJob {
        ns: ns.clone(),
        manifest: Arc::clone(manifest),
        knn: knn.clone(),
        filter: query.filter.clone(),
        served,
        served_ms,
        served_vectors: phases.knn_vectors_scored,
        served_postings: phases.knn_postings_probed,
        served_segments: phases.knn_segments_probed,
        served_mode: phases.knn_mode.map(|m| m.as_str()).unwrap_or("-"),
    };
    let tx = state.ivf.queue.get_or_init(|| {
        let (tx, rx) = sync_channel::<ShadowJob>(SHADOW_QUEUE);
        let weak = state.self_ref.clone();
        let _ = std::thread::Builder::new()
            .name("kosha-ivf-shadow".into())
            .spawn(move || {
                while let Ok(job) = rx.recv() {
                    let Some(state) = weak.upgrade() else { break };
                    run_and_record(&state, &job);
                }
            });
        tx
    });
    match tx.try_send(job) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
            state.metrics.record_ivf_shadow_dropped();
        }
    }
}

fn run_and_record(state: &AppState, job: &ShadowJob) {
    match run_shadow(state, job) {
        Ok(out) => {
            state
                .metrics
                .record_ivf_shadow(&out, job.served_ms, job.served_vectors);
            let filter = job
                .knn
                .filter
                .as_ref()
                .or(job.filter.as_ref())
                .and_then(|f| serde_json::to_string(f).ok())
                .unwrap_or_else(|| "-".into());
            // Joins a line to its query offline: FNV-1a of the query
            // vector's f32 LE bytes (what a base64 vector decodes to).
            let qhash = job
                .knn
                .vector
                .iter()
                .flat_map(|x| x.to_le_bytes())
                .fold(0xCBF2_9CE4_8422_2325u64, |h, b| {
                    (h ^ b as u64).wrapping_mul(0x0000_0100_0000_01B3)
                });
            let ids = if out.ids.is_empty() {
                "-".to_string()
            } else {
                out.ids.join(",")
            };
            println!(
                "ivf shadow: ns={} field={} k={} qhash={qhash:016x} ids={ids} served={} hits={} recall={:.3} filter={filter} \
                 selectivity={} scale={:.2} budget={} cells={} centroids={} clusters={} \
                 entries={} accepted={} rescored={} bytes={} dead={} uncovered_docs={} \
                 fetched_bytes={} shadow_ms={:.2} filter_ms={:.2} probe_ms={:.2} resolve_ms={:.2} \
                 served_ms={:.2} served_mode={} served_vectors={} served_postings={} \
                 served_segments={}",
                job.ns.0,
                job.knn.field,
                job.knn.k,
                out.served,
                out.hits,
                if out.served == 0 { 1.0 } else { out.hits as f64 / out.served as f64 },
                out.selectivity.map_or("-".into(), |s| format!("{s:.4}")),
                out.filter_scale,
                out.stats.budget,
                out.stats.cells_probed,
                out.stats.centroids_scored,
                out.stats.clusters_probed,
                out.stats.entries_scanned,
                out.stats.entries_accepted,
                out.stats.rescored,
                out.stats.bytes_scanned,
                out.dead,
                out.uncovered_docs,
                out.fetched_bytes,
                out.total_ms,
                out.filter_ms,
                out.probe_ms,
                out.resolve_ms,
                job.served_ms,
                job.served_mode,
                job.served_vectors,
                job.served_postings,
                job.served_segments,
            );
        }
        Err(e) => {
            state.metrics.record_ivf_shadow_error();
            eprintln!("WARN: ivf shadow of {} failed: {e}", job.ns.0);
        }
    }
}

fn loaded_index(state: &AppState, reference: &VectorIndexRef) -> Result<Arc<Loaded>, KoshaError> {
    if let Some((_, hit)) = state
        .ivf
        .loaded
        .lock()
        .unwrap()
        .iter()
        .find(|(p, _)| *p == reference.prefix)
    {
        return Ok(Arc::clone(hit));
    }
    let top_rel = format!("{}/{}", reference.prefix, ivf::TOP_FILE);
    fetch_file(state, &top_rel)?;
    let top = NamespaceIvf::parse(&std::fs::read(state.data_dir.join(&top_rel))?)?;
    let weak = state.self_ref.clone();
    let prefix = reference.prefix.clone();
    let ensure: ivf::EnsureLocal = Box::new(move |name: &str| {
        let state = weak
            .upgrade()
            .ok_or_else(|| KoshaError::Io(std::io::Error::other("server state unavailable")))?;
        fetch_file(&state, &format!("{prefix}/{name}"))
    });
    let cells = LocalCells::new(
        state.data_dir.join(&reference.prefix),
        &top,
        HEADER_CACHE_BYTES,
        Some(ensure),
    );
    let loaded = Arc::new(Loaded { ivf: top, cells });
    let mut cache = state.ivf.loaded.lock().unwrap();
    cache.push_back((reference.prefix.clone(), Arc::clone(&loaded)));
    while cache.len() > LOADED_INDEXES {
        cache.pop_front();
    }
    Ok(loaded)
}

fn resolver(state: &AppState, ns: &NamespaceId, manifest: &Manifest) -> Arc<RowIdResolver> {
    let key = (ns.0.clone(), manifest.version);
    let mut cache = state.ivf.resolvers.lock().unwrap();
    if let Some((_, r)) = cache.iter().find(|(k, _)| *k == key) {
        return Arc::clone(r);
    }
    let r = Arc::new(RowIdResolver::new(manifest));
    cache.push_back((key, Arc::clone(&r)));
    while cache.len() > RESOLVERS {
        cache.pop_front();
    }
    r
}

fn segment_row_ids(
    state: &AppState,
    ns: &NamespaceId,
    manifest: &Manifest,
    seg: usize,
) -> Result<SegmentRowIds, KoshaError> {
    let entry = &manifest.segments[seg];
    let span = entry
        .row_ids
        .ok_or_else(|| KoshaError::Io(std::io::Error::other("segment has no row ids")))?;
    if span.f {
        let rel = manifest.segment_rel_dir(ns, &entry.segment_id);
        fetch_file(state, &format!("{rel}/{ROW_IDS_FILE}"))?;
    }
    SegmentRowIds::load(
        &span,
        &manifest.segment_dir(&state.data_dir, ns, &entry.segment_id),
    )
}

fn doc_ids(
    state: &AppState,
    ns: &NamespaceId,
    manifest: &Manifest,
    seg: usize,
) -> Result<Arc<Vec<Box<str>>>, KoshaError> {
    let entry = &manifest.segments[seg];
    let key = (ns.0.clone(), entry.segment_id.0.clone());
    if let Some(ids) = state.ivf.doc_ids.lock().unwrap().map.get(&key) {
        return Ok(Arc::clone(ids));
    }
    let rel = manifest.segment_rel_dir(ns, &entry.segment_id);
    for file in kosha_segment::DOC_ID_FILES {
        fetch_file(state, &format!("{rel}/{file}"))?;
    }
    let dir = manifest.segment_dir(&state.data_dir, ns, &entry.segment_id);
    let mut pairs = kosha_segment::segment_doc_ids(&dir)?;
    pairs.sort_unstable_by_key(|p| p.1);
    let ids: Arc<Vec<Box<str>>> = Arc::new(pairs.into_iter().map(|p| p.0).collect());
    let mut cache = state.ivf.doc_ids.lock().unwrap();
    if !cache.map.contains_key(&key) {
        cache.ids += ids.len();
        cache.map.insert(key.clone(), Arc::clone(&ids));
        cache.order.push_back(key);
        while cache.ids > DOC_ID_CACHE_IDS && cache.order.len() > 1 {
            if let Some(old) = cache.order.pop_front() {
                if let Some(gone) = cache.map.remove(&old) {
                    cache.ids -= gone.len();
                }
            }
        }
    }
    Ok(ids)
}

/// Probe the index for `job` and resolve the hits; pure function of the
/// job and the stored objects (tests call it directly).
pub(crate) fn run_shadow(state: &AppState, job: &ShadowJob) -> Result<ShadowOutcome, KoshaError> {
    let started = Instant::now();
    let manifest = &*job.manifest;
    let reference = manifest
        .vector_indexes
        .get(&job.knn.field)
        .ok_or_else(|| KoshaError::InvalidQuery("no index for this field".into()))?;
    let loaded = loaded_index(state, reference)?;
    let fetched_before = loaded
        .cells
        .fetched_bytes
        .load(std::sync::atomic::Ordering::Relaxed);
    let mut out = ShadowOutcome {
        served: job.served.len(),
        filter_scale: 1.0,
        ..Default::default()
    };
    let dead_in = |seg: usize, seq: u32| {
        manifest
            .tombstones
            .get(&manifest.segments[seg].segment_id)
            .is_some_and(|t| t.contains(&seq))
    };
    for entry in &manifest.segments {
        let uncovered = entry
            .row_ids
            .is_none_or(|s| s.hi >= reference.covered_below);
        if uncovered {
            let dead = manifest
                .tombstones
                .get(&entry.segment_id)
                .map_or(0, |t| t.len());
            out.uncovered_docs += (entry.doc_count as usize).saturating_sub(dead) as u64;
        }
    }

    // A filter: the row ids of the live documents passing it (the per-
    // segment pre-filter today's probe uses, design F2), and its
    // selectivity over the live documents.
    let filter_started = Instant::now();
    let clauses: Vec<&FilterClause> = [job.filter.as_ref(), job.knn.filter.as_ref()]
        .into_iter()
        .flatten()
        .collect();
    let passing = if clauses.is_empty() {
        None
    } else {
        let mut set = roaring::RoaringTreemap::new();
        let mut live_total = 0u64;
        for (seg, entry) in manifest.segments.iter().enumerate() {
            let tomb = manifest.tombstones.get(&entry.segment_id);
            live_total +=
                (entry.doc_count as usize).saturating_sub(tomb.map_or(0, |t| t.len())) as u64;
            if entry.row_ids.is_none() {
                continue;
            }
            let mut docs: Option<kosha_core::DocSet> = None;
            for clause in &clauses {
                let s = state
                    .searcher
                    .segment_filter_set(&job.ns, manifest, entry, clause)?;
                match docs.as_mut() {
                    None => docs = Some((*s).clone()),
                    Some(d) => d.intersect_with(&s),
                }
            }
            let Some(docs) = docs else { continue };
            let ids = segment_row_ids(state, &job.ns, manifest, seg)?;
            for seq in docs.iter() {
                if tomb.is_some_and(|t| t.contains(&seq)) {
                    continue;
                }
                let rid = ids.get(seq);
                if rid != kosha_core::row_ids::NO_ROW_ID {
                    set.insert(rid);
                }
            }
        }
        let s = if live_total == 0 {
            0.0
        } else {
            set.len() as f64 / live_total as f64
        };
        out.selectivity = Some(s);
        out.filter_scale = if s > 0.0 {
            (1.0 / s).clamp(1.0, FILTER_MAX_SCALE)
        } else {
            1.0
        };
        Some(set)
    };
    out.filter_ms = filter_started.elapsed().as_secs_f64() * 1e3;

    let probe_started = Instant::now();
    let params = ProbeParams {
        k: job.knn.k,
        budget: job.knn.num_candidates.max(job.knn.k),
        filter_scale: out.filter_scale,
    };
    let accept_fn;
    let accept: Option<&(dyn Fn(u64) -> bool + Sync)> = match &passing {
        Some(set) => {
            accept_fn = move |rid: u64| set.contains(rid);
            Some(&accept_fn)
        }
        None => None,
    };
    let (candidates, stats) = if passing.as_ref().is_some_and(|s| s.is_empty()) {
        (Vec::new(), ivf::ProbeStats::default())
    } else {
        ivf::probe(&loaded.ivf, &loaded.cells, &job.knn.vector, &params, accept)?
    };
    out.stats = stats;
    out.probe_ms = probe_started.elapsed().as_secs_f64() * 1e3;

    let resolve_started = Instant::now();
    let resolver = resolver(state, &job.ns, manifest);
    let want = job.served.len().max(1).min(job.knn.k);
    let load = |seg: usize| -> Result<Vec<u64>, KoshaError> {
        match segment_row_ids(state, &job.ns, manifest, seg)? {
            SegmentRowIds::File(ids) => Ok(ids),
            SegmentRowIds::Implicit(_) => Ok(Vec::new()),
        }
    };
    let mut seen = HashSet::new();
    for (rid, _) in candidates {
        if out.ids.len() >= want {
            break;
        }
        match resolver.resolve(manifest, rid, &load)? {
            Some((seg, seq)) if !dead_in(seg, seq) => {
                let ids = doc_ids(state, &job.ns, manifest, seg)?;
                if let Some(id) = ids.get(seq as usize) {
                    if seen.insert(id.to_string()) {
                        out.ids.push(id.to_string());
                    }
                }
            }
            _ => out.dead += 1,
        }
    }
    out.resolve_ms = resolve_started.elapsed().as_secs_f64() * 1e3;
    let served: HashSet<&str> = job.served.iter().map(String::as_str).collect();
    out.hits = out
        .ids
        .iter()
        .filter(|id| served.contains(id.as_str()))
        .count();
    out.fetched_bytes = loaded
        .cells
        .fetched_bytes
        .load(std::sync::atomic::Ordering::Relaxed)
        .saturating_sub(fetched_before);
    out.total_ms = started.elapsed().as_secs_f64() * 1e3;
    Ok(out)
}

#[cfg(test)]
pub(crate) fn shadow_job_for_tests(
    ns: &NamespaceId,
    manifest: Arc<Manifest>,
    knn: KnnQuery,
    served: Vec<String>,
) -> ShadowJob {
    ShadowJob {
        ns: ns.clone(),
        manifest,
        knn,
        filter: None,
        served,
        served_ms: 0.0,
        served_vectors: 0,
        served_postings: 0,
        served_segments: 0,
        served_mode: "-",
    }
}
