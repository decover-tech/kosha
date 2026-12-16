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
//!
//! A shadow must never measurably affect the served path, so its work is
//! bounded ([`ShadowConfig`], `KOSHA_IVF_SHADOW_*`): a sampled fraction of
//! queries; a share of wall time (after each sample the shadow waits in
//! proportion to the time it worked, which bounds its disk, network and
//! page-cache traffic whatever their bandwidth); an index larger than the
//! local disk cap is never shadowed; a probe is priced before it runs
//! (exact cell file sizes from the resident top level) and **skipped
//! whole** when its missing files exceed the sample's fetch budget (never
//! below one cell pair, the atomic fetch unit) or do not fit the disk cap;
//! files a probe reads are pinned, and only files of superseded index
//! generations are ever evicted; a filter that matches fewer documents than
//! the probe would read (and no more than the served exact threshold) is
//! scored exactly from local vectors instead (`ivf::exact_is_cheaper`).
//! Every skip is counted (`kosha_ivf_shadow_skips_total{reason}`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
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
const SHADOW_QUEUE: usize = 8;
/// Default of `KOSHA_IVF_SHADOW_DISK_BYTES`: index files a query node keeps
/// local for shadow probes, over all loaded indexes. The previous fixed cap
/// (1 GiB holds a 300K x 384-d index, 585 MB, whole); an index larger than
/// it is not shadowed (a 1M x 384-d index is 1.95 GB: raise it to shadow
/// one).
const SHADOW_DISK_BYTES: u64 = 1 << 30;
/// Default of `KOSHA_IVF_SHADOW_IO_SHARE`: the most of wall time the
/// shadow may spend working (fetching, reading its local index files or
/// the served segments' vectors, scoring). A policy fraction, not a
/// bandwidth: after each sample the shadow waits `elapsed x (1 - share) /
/// share` before the next, so it works at most `share` of wall time. What
/// that protects: it limits the **fraction of served queries that overlap
/// shadow work** to ~`share`, not how much an overlapped query is slowed
/// (that is unbounded by this knob). At 5 % about 1 query in 20 may overlap:
/// p50 and p90 are protected, p95 sits at the edge, p99 is not protected.
const SHADOW_IO_SHARE: f64 = 0.05;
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
    /// Shadow limits: from the environment on first use; tests set them.
    config: Mutex<Option<ShadowConfig>>,
    /// Qualifying searches seen, for the deterministic sample.
    seen: AtomicU64,
    /// When the next sample may start (the I/O time share).
    share: Mutex<TimeShare>,
    /// Newest generation loaded per index family (`{ns}/ivf/{field}`):
    /// older generations' files are the only evictable ones.
    newest: Mutex<HashMap<String, u64>>,
    /// Index files local for shadow probes: sizes, owners, pins.
    pub(crate) disk: Mutex<ShadowDisk>,
    /// Tests: a directory standing in for object storage.
    #[cfg(test)]
    pub(crate) test_remote: Mutex<Option<PathBuf>>,
}

impl IvfRuntime {
    pub(crate) fn config(&self) -> ShadowConfig {
        *self
            .config
            .lock()
            .unwrap()
            .get_or_insert_with(ShadowConfig::from_env)
    }

    #[cfg(test)]
    pub(crate) fn set_config_for_tests(&self, config: ShadowConfig) {
        *self.config.lock().unwrap() = Some(config);
        *self.share.lock().unwrap() = TimeShare::default();
    }
}

// ─── Shadow I/O limits ─────────────────────────────────────────────────────

/// Shadow limits, `KOSHA_IVF_SHADOW_*` (docs/configuration.md).
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct ShadowConfig {
    /// `KOSHA_IVF_SHADOW_SAMPLE_RATE`: fraction of qualifying searches
    /// shadowed (0..=1). Default 1: every one, as before.
    pub sample_rate: f64,
    /// `KOSHA_IVF_SHADOW_QUERY_FETCH_BYTES`: most index bytes one sample may
    /// fetch. Never below the index's largest cell pair (`.bin` + `.f32`,
    /// the atomic fetch unit: a smaller budget could never fetch that cell
    /// and would silently drop every query near it). Default 0 = exactly
    /// that pair, the least that always makes progress.
    pub query_fetch_bytes: u64,
    /// `KOSHA_IVF_SHADOW_IO_SHARE`: fraction of wall time the shadow may
    /// work (0..=1; 0 = never run, 1 = no wait).
    pub io_share: f64,
    /// `KOSHA_IVF_SHADOW_DISK_BYTES`: local index bytes; an index larger
    /// than this is never shadowed.
    pub disk_bytes: u64,
    /// `KOSHA_IVF_SHADOW_THREADS`: shadow worker threads (1..=8).
    pub threads: usize,
}

impl Default for ShadowConfig {
    fn default() -> Self {
        Self {
            sample_rate: 1.0,
            query_fetch_bytes: 0,
            io_share: SHADOW_IO_SHARE,
            disk_bytes: SHADOW_DISK_BYTES,
            threads: 1,
        }
    }
}

impl ShadowConfig {
    fn from_env() -> Self {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// Unparsable or out-of-range values keep the default (and warn).
    fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Self {
        let d = Self::default();
        fn read<T: std::str::FromStr>(
            get: &impl Fn(&str) -> Option<String>,
            key: &str,
            ok: impl Fn(&T) -> bool,
            default: T,
        ) -> T {
            match get(key) {
                None => default,
                Some(raw) => match raw.trim().parse::<T>() {
                    Ok(v) if ok(&v) => v,
                    _ => {
                        eprintln!("WARN: {key}={raw:?} is not valid; using the default");
                        default
                    }
                },
            }
        }
        Self {
            sample_rate: read(
                &get,
                "KOSHA_IVF_SHADOW_SAMPLE_RATE",
                |r: &f64| (0.0..=1.0).contains(r),
                d.sample_rate,
            ),
            query_fetch_bytes: read(
                &get,
                "KOSHA_IVF_SHADOW_QUERY_FETCH_BYTES",
                |_| true,
                d.query_fetch_bytes,
            ),
            io_share: read(
                &get,
                "KOSHA_IVF_SHADOW_IO_SHARE",
                |r: &f64| (0.0..=1.0).contains(r),
                d.io_share,
            ),
            disk_bytes: read(&get, "KOSHA_IVF_SHADOW_DISK_BYTES", |_| true, d.disk_bytes),
            threads: read(
                &get,
                "KOSHA_IVF_SHADOW_THREADS",
                |t: &usize| (1..=8).contains(t),
                d.threads,
            ),
        }
    }

    #[cfg(test)]
    pub(crate) fn from_lookup_for_tests(get: impl Fn(&str) -> Option<String>) -> Self {
        Self::from_lookup(get)
    }

    #[cfg(test)]
    pub(crate) fn sampled_for_tests(&self, n: u64) -> bool {
        self.sampled(n)
    }

    /// Whether the `n`-th qualifying search (0-based) is shadowed: exactly
    /// `floor(n x rate)` of the first `n`, spread evenly, no randomness.
    fn sampled(&self, n: u64) -> bool {
        if self.sample_rate >= 1.0 {
            return true;
        }
        ((n + 1) as f64 * self.sample_rate).floor() > (n as f64 * self.sample_rate).floor()
    }

    /// The fetch budget of one sample of an index whose largest atomic
    /// fetch unit (a cell pair, or its top level) is `unit` bytes.
    fn query_budget(&self, unit: u64) -> u64 {
        self.query_fetch_bytes.max(unit)
    }
}

/// Why a shadow sample was not run. Every skip is whole: nothing of the
/// probe ran (warming may have fetched files within the budgets).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SkipReason {
    /// The index is larger than `KOSHA_IVF_SHADOW_DISK_BYTES`.
    IndexTooLarge,
    /// The probe's missing files exceed the per-sample fetch budget (it
    /// warms; transient by construction, since the budget holds any cell).
    QueryBudget,
    /// The I/O time share is spent: the previous samples' work has not
    /// been paid off yet. Independent of the query, so unbiased.
    Share,
    /// The files do not fit the disk cap beside the files of current
    /// (non-superseded) indexes and pinned files.
    Disk,
    /// Exact scoring needs vectors that are not whole on local disk.
    NotLocal,
}

impl SkipReason {
    pub(crate) const ALL: [SkipReason; 5] = [
        Self::IndexTooLarge,
        Self::QueryBudget,
        Self::Share,
        Self::Disk,
        Self::NotLocal,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::IndexTooLarge => "index_too_large",
            Self::QueryBudget => "query_budget",
            Self::Share => "share",
            Self::Disk => "disk",
            Self::NotLocal => "not_local",
        }
    }
}

/// The I/O time share: a sample may start only once the work of earlier
/// ones is paid off, `elapsed x (1 - share) / share` after it. Over any
/// long window the shadow works at most `share` of wall time (x threads at
/// worst, when workers start together), so at most ~`share` of served
/// queries overlap its work; it does not bound the slowdown of those that
/// do (tail percentiles above `1 - share` are not protected).
#[derive(Debug, Default)]
pub(crate) struct TimeShare {
    next: Option<Instant>,
}

impl TimeShare {
    pub(crate) fn ready(&self, share: f64, now: Instant) -> bool {
        share > 0.0 && self.next.is_none_or(|t| now >= t)
    }

    pub(crate) fn charge(&mut self, share: f64, spent: std::time::Duration, now: Instant) {
        if share <= 0.0 || share >= 1.0 {
            return;
        }
        let start = self.next.map_or(now, |t| t.max(now));
        self.next = Some(start + spent.mul_f64((1.0 - share) / share));
    }
}

/// Charges a running sample's wall time to the share when it ends,
/// however it ends.
struct ShareCharge<'a> {
    state: &'a AppState,
    share: f64,
    started: Instant,
}

impl Drop for ShareCharge<'_> {
    fn drop(&mut self) {
        let now = Instant::now();
        self.state.ivf.share.lock().unwrap().charge(
            self.share,
            now.duration_since(self.started),
            now,
        );
    }
}

/// One local index file.
#[derive(Debug)]
struct LocalFile {
    bytes: u64,
    /// The index prefix it belongs to.
    index: String,
    /// Fetch order, for oldest-first eviction.
    seq: u64,
}

/// The local index files of shadow probes. A file is deleted only to make
/// room, only when it is not pinned (no probe is reading it) and its index
/// is not `keep` (the caller keeps every non-superseded index), oldest
/// first; when that cannot make room the caller skips. So a probe never
/// loses a file mid-read, and current indexes never evict each other's
/// files (no fetch / evict loop).
#[derive(Debug, Default)]
pub(crate) struct ShadowDisk {
    files: HashMap<PathBuf, LocalFile>,
    pins: HashMap<PathBuf, u32>,
    /// Bytes of `files`.
    total: u64,
    /// Bytes admitted by [`Self::make_room`] and not yet fetched.
    reserved: u64,
    seq: u64,
    /// Bytes deleted so far.
    pub(crate) evicted: u64,
}

impl ShadowDisk {
    /// Count a local file (just fetched, or found on disk).
    pub(crate) fn track(&mut self, path: &Path, index: &str, bytes: u64) {
        self.seq += 1;
        let file = LocalFile {
            bytes,
            index: index.to_string(),
            seq: self.seq,
        };
        if let Some(old) = self.files.insert(path.to_path_buf(), file) {
            self.total -= old.bytes;
        }
        self.total += bytes;
    }

    pub(crate) fn is_tracked(&self, path: &Path) -> bool {
        self.files.contains_key(path)
    }

    pub(crate) fn pin(&mut self, paths: &[PathBuf]) {
        for p in paths {
            *self.pins.entry(p.clone()).or_default() += 1;
        }
    }

    pub(crate) fn unpin(&mut self, paths: &[PathBuf]) {
        for p in paths {
            if let Some(n) = self.pins.get_mut(p) {
                *n -= 1;
                if *n == 0 {
                    self.pins.remove(p);
                }
            }
        }
    }

    /// Admit `incoming` more bytes under `cap`: if they do not fit, delete
    /// evictable files (unpinned, index not `keep`), oldest first — but
    /// only when that is enough; otherwise delete nothing and return
    /// `false`. Admitted bytes stay reserved until [`Self::release`].
    pub(crate) fn make_room(
        &mut self,
        incoming: u64,
        cap: u64,
        keep: &dyn Fn(&str) -> bool,
        remove: &mut dyn FnMut(&Path),
    ) -> bool {
        let need = self.total + self.reserved + incoming;
        if need <= cap {
            self.reserved += incoming;
            return true;
        }
        let mut victims: Vec<(u64, PathBuf, u64)> = self
            .files
            .iter()
            .filter(|(p, f)| !self.pins.contains_key(*p) && !keep(&f.index))
            .map(|(p, f)| (f.seq, p.clone(), f.bytes))
            .collect();
        let evictable: u64 = victims.iter().map(|v| v.2).sum();
        if need - evictable > cap {
            return false;
        }
        victims.sort_unstable();
        let mut over = need - cap;
        for (_, path, bytes) in victims {
            if over == 0 {
                break;
            }
            remove(&path);
            self.files.remove(&path);
            self.total -= bytes;
            self.evicted += bytes;
            over = over.saturating_sub(bytes);
        }
        self.reserved += incoming;
        true
    }

    /// End of a reservation made by [`Self::make_room`].
    pub(crate) fn release(&mut self, reserved: u64) {
        self.reserved = self.reserved.saturating_sub(reserved);
    }
}

/// Unpins on drop, so an error or a panic in a probe never leaves a file
/// pinned.
struct Pinned<'a> {
    disk: &'a Mutex<ShadowDisk>,
    paths: Vec<PathBuf>,
}

impl Drop for Pinned<'_> {
    fn drop(&mut self) {
        self.disk.lock().unwrap().unpin(&self.paths);
    }
}

struct Loaded {
    ivf: NamespaceIvf,
    cells: LocalCells,
    /// Bytes of the largest cell pair (`.bin` + `.f32`).
    largest_cell: u64,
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
    #[cfg(test)]
    if let Some(remote) = state.ivf.test_remote.lock().unwrap().clone() {
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::copy(remote.join(rel), &dest)?;
        return Ok(());
    }
    #[cfg(feature = "s3")]
    if let Some(s3) = &state.s3_storage {
        // Unique per fetch: shadow workers may fetch the same file at once.
        static FETCHES: AtomicU64 = AtomicU64::new(0);
        let tmp = dest.with_extension(format!(
            "ivf-tmp-{}-{}",
            std::process::id(),
            FETCHES.fetch_add(1, Ordering::Relaxed)
        ));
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

fn has_object_store(state: &AppState) -> bool {
    #[cfg(feature = "s3")]
    if state.s3_storage.is_some() {
        return true;
    }
    let _ = state;
    false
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
            let params = match build_params(&req) {
                Ok(p) => p,
                Err(e) => return api_error(ErrorCode::InvalidArgument, &e),
            };
            {
                let mut builds = state.ivf.builds.lock().unwrap();
                let running = builds.get(&ns.0).is_some_and(|s| {
                    s["state"] == "running"
                        && crate::unix_millis()
                            .saturating_sub(s["started_ms"].as_u64().unwrap_or(0))
                            < BUILD_STALE_MS
                });
                if running {
                    return api_error(ErrorCode::Conflict, "a build of this namespace is running");
                }
                builds.insert(
                    ns.0.clone(),
                    serde_json::json!({"state": "running", "field": field,
                                       "started_ms": crate::unix_millis()}),
                );
            }
            // Always in the background: a build reads every segment's
            // vectors and must not hold an HTTP worker. Poll `status`.
            let Some(owner) = state.self_ref.upgrade() else {
                state.ivf.builds.lock().unwrap().remove(&ns.0);
                return api_error(ErrorCode::Internal, "server state unavailable");
            };
            let (ns2, field) = (ns.clone(), field.to_string());
            std::thread::Builder::new()
                .name("kosha-ivf-build".into())
                .spawn(move || {
                    let _ = run_build(&owner, &ns2, &field, &params);
                })
                .map(|_| {
                    crate::json_ok(&serde_json::json!({"namespace": ns.0, "state": "running"}))
                })
                .unwrap_or_else(|e| {
                    state.ivf.builds.lock().unwrap().remove(&ns.0);
                    api_error(ErrorCode::Internal, &e.to_string())
                })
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

/// A build status older than this while "running" is treated as stale
/// (a process that died mid-build never recorded its end): 24 h, longer
/// than any build this step can run within its disk limit.
const BUILD_STALE_MS: u64 = 24 * 3600 * 1000;

/// `threads` (default 2) and `max_disk_gb` (default 64) from the request.
fn build_params(req: &serde_json::Value) -> Result<ivf::BuildParams, String> {
    let mut p = ivf::BuildParams::default();
    if let Some(t) = req.get("threads") {
        p.threads = t
            .as_u64()
            .filter(|t| (1..=64).contains(t))
            .ok_or("threads must be 1..=64")? as usize;
    }
    if let Some(g) = req.get("max_disk_gb") {
        p.max_disk_bytes = g
            .as_u64()
            .filter(|g| *g > 0)
            .ok_or("max_disk_gb must be > 0")?
            << 30;
    }
    Ok(p)
}

/// Build and publish; record and return the status. A panic inside the
/// build is caught and recorded as a failure, so the status never stays
/// "running".
pub(crate) fn run_build(
    state: &AppState,
    ns: &NamespaceId,
    field: &str,
    params: &ivf::BuildParams,
) -> serde_json::Value {
    let started = Instant::now();
    let instr_building = crate::instr_obs::InProgress::start(crate::instr_obs::Work::G4Build);
    let instr_rss = crate::instr_obs::RssWatch::start();
    let instr_purpose = crate::instr_obs::s3_purpose(crate::instr_obs::S3Purpose::G4Build);
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        build_and_publish(state, ns, field, params)
    }))
    .unwrap_or_else(|panic| {
        let why = panic
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| panic.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "panic".into());
        Err(KoshaError::Io(std::io::Error::other(format!(
            "build panicked: {why}"
        ))))
    });
    let status = match outcome {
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
    drop(instr_purpose);
    drop(instr_building);
    let (rss_start, rss_end, rss_peak) = instr_rss.finish();
    let num = |k: &str| status.get(k).and_then(|v| v.as_u64()).unwrap_or(0);
    let g4 = crate::instr_obs::G4Build {
        elapsed: started.elapsed(),
        peak_spill_bytes: num("peak_spill_bytes"),
        bytes: num("bytes"),
        fetched_bytes: num("fetched_vector_bytes"),
        rss_start,
        rss_peak,
    };
    crate::instr_obs::record_g4_build(&g4);
    println!(
        "instr: event=g4_build ns={} field={field} outcome={} wall_ms={:.1} build_ms={:.1} \
         upload_ms={:.1} docs={} segments={} peak_spill_bytes={} bytes={} fetched_vector_bytes={} \
         rss_start_bytes={rss_start} rss_end_bytes={rss_end} rss_peak_bytes={rss_peak}",
        ns.0,
        status.get("state").and_then(|v| v.as_str()).unwrap_or("-"),
        g4.elapsed.as_secs_f64() * 1e3,
        status
            .get("build_ms")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0),
        status
            .get("upload_ms")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0),
        num("docs"),
        num("segments"),
        g4.peak_spill_bytes,
        g4.bytes,
        g4.fetched_bytes,
    );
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

/// [`ivf::VectorSource`] for a writer pod: a segment's `doc_vectors.bin`
/// that is not on local disk is streamed from object storage into the
/// build's scratch directory and deleted when the pass releases it, so a
/// build holds one fetched segment's vectors at a time (each segment is
/// fetched once per pass: two passes).
struct FetchedVectors<'a> {
    state: &'a AppState,
    rels: Vec<String>,
    scratch: std::path::PathBuf,
    fetched: Mutex<HashMap<usize, std::path::PathBuf>>,
    fetched_bytes: std::sync::atomic::AtomicU64,
}

impl ivf::VectorSource for FetchedVectors<'_> {
    fn acquire(&self, seg: usize) -> Result<std::path::PathBuf, KoshaError> {
        let rel = format!("{}/{}", self.rels[seg], kosha_segment::DOC_VECTORS_FILE);
        // Keeps the file name: `DocVectors` reads its directory's
        // `doc_vectors.bin`.
        let dest = self
            .scratch
            .join(seg.to_string())
            .join(kosha_segment::DOC_VECTORS_FILE);
        let fetched = pin_or_fetch(self.state, &rel, &dest)?;
        self.fetched_bytes
            .fetch_add(fetched, std::sync::atomic::Ordering::Relaxed);
        self.fetched.lock().unwrap().insert(seg, dest.clone());
        Ok(dest)
    }

    fn release(&self, seg: usize) {
        if let Some(path) = self.fetched.lock().unwrap().remove(&seg) {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Delete every generation of `field`'s index under `{ns}/ivf/` except
/// `keep` (the new one and the one it replaced: a query node may still
/// serve a manifest naming the previous one for a while). Best effort;
/// returns how many were removed.
fn collect_old_generations(
    state: &AppState,
    ns: &NamespaceId,
    field: &str,
    keep: &[String],
) -> usize {
    let dir = format!("{}/ivf/{}", ns.0, path_component(field));
    let mut gens: Vec<String> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(state.data_dir.join(&dir)) {
        gens.extend(
            entries
                .flatten()
                .filter_map(|e| e.file_name().into_string().ok()),
        );
    }
    #[cfg(feature = "s3")]
    if let Some(s3) = &state.s3_storage {
        if let Ok(children) = s3.list_child_dirs(&dir) {
            gens.extend(children.into_iter().map(|c| {
                c.trim_end_matches('/')
                    .rsplit('/')
                    .next()
                    .unwrap_or("")
                    .to_string()
            }));
        }
    }
    gens.sort();
    gens.dedup();
    let mut removed = 0;
    for g in gens.into_iter().filter(|g| g.starts_with('g')) {
        let prefix = format!("{dir}/{g}");
        if keep.contains(&prefix) {
            continue;
        }
        let _ = std::fs::remove_dir_all(state.data_dir.join(&prefix));
        #[cfg(feature = "s3")]
        if let Some(s3) = &state.s3_storage {
            if let Err(e) = s3.delete_prefix(&prefix) {
                eprintln!("WARN: namespace ivf gc of {prefix}: {e}");
                continue;
            }
        }
        removed += 1;
    }
    removed
}

fn build_and_publish(
    state: &AppState,
    ns: &NamespaceId,
    field: &str,
    params: &ivf::BuildParams,
) -> Result<serde_json::Value, KoshaError> {
    if state.indexer.shard_count(ns).is_some() {
        return Err(KoshaError::InvalidQuery(
            "sharded namespaces are not supported by the namespace index yet".into(),
        ));
    }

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
    // Every file the build reads is pinned into its own scratch directory
    // (a hard link to a local copy, else a download): the writer's disk
    // cache may evict the segment files under it while the build runs.
    let scratch = state.data_dir.join(".ivf-build").join(format!(
        "{}-{}",
        path_component(&ns.0),
        crate::unix_millis()
    ));
    let result =
        build_segments_and_publish(state, ns, field, params, &manifest, &scratch, assigned);
    let _ = std::fs::remove_dir_all(&scratch);
    result
}

/// Make `rel` (a storage path) available at `dest`, outside the disk
/// cache: a hard link to the local file when there is one (it survives an
/// eviction of the original), else a copy, else a download.
fn pin_or_fetch(state: &AppState, rel: &str, dest: &std::path::Path) -> Result<u64, KoshaError> {
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let local = state.data_dir.join(rel);
    if std::fs::hard_link(&local, dest).is_ok() || std::fs::copy(&local, dest).is_ok() {
        return Ok(0);
    }
    #[cfg(feature = "s3")]
    if let Some(s3) = &state.s3_storage {
        return s3.get_object_to_file(rel, dest);
    }
    Err(KoshaError::Io(std::io::Error::new(
        std::io::ErrorKind::NotFound,
        format!("{rel} is not local and there is no object store"),
    )))
}

#[allow(clippy::too_many_arguments)]
fn build_segments_and_publish(
    state: &AppState,
    ns: &NamespaceId,
    field: &str,
    params: &ivf::BuildParams,
    manifest: &Manifest,
    scratch: &std::path::Path,
    assigned: Option<u64>,
) -> Result<serde_json::Value, KoshaError> {
    let mut segments: Vec<(u64, String, BuildSegment, String)> = Vec::new();
    for (si, entry) in manifest.segments.iter().enumerate() {
        let Some(span) = entry.row_ids else { continue };
        let dir = scratch.join("segs").join(si.to_string());
        let rel = manifest.segment_rel_dir(ns, &entry.segment_id);
        pin_or_fetch(
            state,
            &format!("{rel}/footer.json"),
            &dir.join("footer.json"),
        )?;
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
        if span.f {
            pin_or_fetch(
                state,
                &format!("{rel}/{ROW_IDS_FILE}"),
                &dir.join(ROW_IDS_FILE),
            )?;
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
            rel,
        ));
    }
    segments.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let rels: Vec<String> = segments.iter().map(|s| s.3.clone()).collect();
    let segments: Vec<BuildSegment> = segments.into_iter().map(|s| s.2).collect();

    // Strictly above the current generation, so a rebuild within the same
    // millisecond still gets its own prefix.
    let generation = crate::unix_millis().max(
        manifest
            .vector_indexes
            .get(field)
            .map_or(0, |r| r.generation + 1),
    );
    let prefix = format!("{}/ivf/{}/g{generation}", ns.0, path_component(field));
    let out = state.data_dir.join(&prefix);
    let build_started = Instant::now();
    let source = FetchedVectors {
        state,
        rels,
        scratch: scratch.join("vectors"),
        fetched: Mutex::new(HashMap::new()),
        fetched_bytes: Default::default(),
    };
    let built = ivf::build(
        field,
        &segments,
        &source,
        &scratch.join("spill"),
        &out,
        params,
    );
    if built.is_err() {
        let _ = std::fs::remove_dir_all(&out);
    }
    // A local-only server keeps the index in the data dir (it is the copy).
    let report = built?;
    let fetched_vector_bytes = source
        .fetched_bytes
        .load(std::sync::atomic::Ordering::Relaxed);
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
    let mut replaced: Option<String> = None;
    let published = cas_manifest(state, ns, |m| {
        if m.vector_indexes
            .get(field)
            .is_some_and(|r| r.generation >= generation)
        {
            return Err(KoshaError::InvalidQuery(
                "a newer index of this field was published meanwhile".into(),
            ));
        }
        replaced = m
            .vector_indexes
            .insert(field.to_string(), reference.clone())
            .map(|old| old.prefix);
        Ok(true)
    })?;
    // With an object store the output does not stay on the writer's disk:
    // query nodes fetch it by cell (under the shadow's byte cap). Without
    // one the local copy is the index.
    if has_object_store(state) {
        let _ = std::fs::remove_dir_all(&out);
    }
    let mut keep = vec![prefix.clone()];
    keep.extend(replaced);
    let collected = collect_old_generations(state, ns, field, &keep);
    let mut value = serde_json::to_value(&report).unwrap_or_default();
    value["field"] = field.into();
    value["reference"] = serde_json::to_value(&reference).unwrap_or_default();
    value["spans_assigned_version"] = assigned.into();
    value["published_version"] = published.into();
    value["segments"] = segments.len().into();
    value["build_ms"] = build_ms.into();
    value["fetched_vector_bytes"] = fetched_vector_bytes.into();
    value["generations_collected"] = collected.into();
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

/// What one shadow sample did.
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
    /// Index bytes the probe itself made local (within its budget).
    pub fetched_bytes: u64,
    /// `probe`, `exact` (the filter's matches scored exactly), `empty`
    /// (nothing passes the filter) or `skipped`.
    pub plan: &'static str,
    /// Set when the sample was skipped; nothing else ran.
    pub skipped: Option<SkipReason>,
    /// Index bytes fetched for a skipped probe so a later one fits.
    pub warmed_bytes: u64,
    /// Documents scored exactly, and their vector bytes read (local).
    pub exact_docs: usize,
    pub exact_bytes: u64,
}

/// Queue a shadow probe of a served search when this namespace and query
/// qualify and the sample picks it; never blocks, never touches `result`.
/// Runs on the request thread: only checks, a clone of the query vector
/// and the served ids, and a non-blocking `try_send`.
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
    if !namespace_ivf_enabled() || !plain || manifest.shards.is_some() {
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
    let config = state.ivf.config();
    if !config.sampled(state.ivf.seen.fetch_add(1, Ordering::Relaxed)) {
        state.metrics.record_ivf_shadow_unsampled();
        return;
    }
    // Shed under load: a search waiting for a scoring slot means the pod
    // is busy, and the shadow is optional work.
    if state.search_semaphore.waiters() > 0 {
        state.metrics.record_ivf_shadow_dropped();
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
        // `threads` workers share one bounded queue: the shadow's own
        // concurrency, off every request thread.
        let (tx, rx) = sync_channel::<ShadowJob>(SHADOW_QUEUE);
        let rx = Arc::new(Mutex::new(rx));
        for i in 0..config.threads {
            let weak = state.self_ref.clone();
            let rx = Arc::clone(&rx);
            let _ = std::thread::Builder::new()
                .name(format!("kosha-ivf-shadow-{i}"))
                .spawn(move || loop {
                    let next = rx.lock().unwrap().recv();
                    let Ok(job) = next else { break };
                    let Some(state) = weak.upgrade() else { break };
                    run_and_record(&state, &job);
                });
        }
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
        Ok(out) if out.skipped.is_some() => {
            state.metrics.record_ivf_shadow_skipped(&out);
        }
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
                 plan={} selectivity={} scale={:.2} budget={} cells={} centroids={} clusters={} \
                 entries={} accepted={} rescored={} bytes={} exact_docs={} exact_bytes={} dead={} uncovered_docs={} \
                 fetched_bytes={} shadow_ms={:.2} filter_ms={:.2} probe_ms={:.2} resolve_ms={:.2} \
                 served_ms={:.2} served_mode={} served_vectors={} served_postings={} \
                 served_segments={}",
                job.ns.0,
                job.knn.field,
                job.knn.k,
                out.served,
                out.hits,
                if out.served == 0 { 1.0 } else { out.hits as f64 / out.served as f64 },
                out.plan,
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
                out.exact_docs,
                out.exact_bytes,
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

/// `{ns}/ivf/{field}` of an index prefix `{ns}/ivf/{field}/g{generation}`.
fn index_family(prefix: &str) -> &str {
    prefix.rsplit_once('/').map_or(prefix, |(dir, _)| dir)
}

/// The generation of an index prefix `.../g{generation}`.
fn index_generation(prefix: &str) -> Option<u64> {
    prefix.rsplit_once("/g").and_then(|(_, g)| g.parse().ok())
}

/// Record `prefix` as a current generation of its family: older
/// generations of the same field become superseded (evictable). Called for
/// every index a manifest references when it is shadowed, before anything
/// is admitted, so a new generation can make room from an old one's files
/// (also ones adopted from an earlier process) before its first load.
fn note_current(state: &AppState, prefix: &str) {
    if let Some(g) = index_generation(prefix) {
        let mut newest = state.ivf.newest.lock().unwrap();
        let n = newest.entry(index_family(prefix).to_string()).or_insert(g);
        *n = (*n).max(g);
    }
}

/// Drop the page-cache pages of shadow index files once a sample is done
/// with them (Linux `POSIX_FADV_DONTNEED` through [`crate::writeback::start`]:
/// clean pages are dropped, freshly fetched dirty ones are submitted for
/// writeback and dropped by the next sample that reads them). So the
/// shadow's page-cache footprint is at most the files of the samples in
/// flight (`threads` x one sample's planned cells, plus what a fetch has
/// not written back yet), not its whole local index (up to
/// `KOSHA_IVF_SHADOW_DISK_BYTES`) kept hot beside the served working set.
/// The price is that each probe reads its cells from local disk, which the
/// time share bounds. Elsewhere a no-op.
fn release_pages(paths: &[PathBuf]) {
    for p in paths {
        if let Ok(f) = std::fs::File::open(p) {
            crate::writeback::start(&f, 0, 0);
        }
    }
}

/// Which indexes' files may be deleted to make room: only **superseded**
/// generations (a newer generation of the same family has been loaded).
/// Any other index's files stay however long ago it was used, so several
/// shadowed indexes over the cap never evict each other in a loop: the
/// one that does not fit is skipped (`disk`). Without an object store the
/// local files are the only copy: nothing is evictable.
fn evictable(state: &AppState) -> impl Fn(&str) -> bool {
    #[cfg(test)]
    let can_evict = has_object_store(state) || state.ivf.test_remote.lock().unwrap().is_some();
    #[cfg(not(test))]
    let can_evict = has_object_store(state);
    let newest = state.ivf.newest.lock().unwrap().clone();
    move |index: &str| {
        can_evict
            && index_generation(index).is_some_and(|g| {
                newest
                    .get(index_family(index))
                    .is_some_and(|&newer| newer > g)
            })
    }
}

/// Reserve `bytes` of fetching within what is left of the sample's budget
/// and the disk cap (deleting only unpinned files of superseded indexes,
/// and only if that makes room). On `Err` nothing is reserved. [`settle`]
/// ends the reservation.
fn admit(
    state: &AppState,
    config: &ShadowConfig,
    bytes: u64,
    budget_left: u64,
    evictable: &dyn Fn(&str) -> bool,
) -> Result<(), SkipReason> {
    if bytes == 0 {
        return Ok(());
    }
    if bytes > budget_left {
        return Err(SkipReason::QueryBudget);
    }
    let mut disk = state.ivf.disk.lock().unwrap();
    let evicted_before = disk.evicted;
    let room = disk.make_room(
        bytes,
        config.disk_bytes,
        &|index| !evictable(index),
        &mut |path| {
            let _ = std::fs::remove_file(path);
        },
    );
    state
        .metrics
        .record_ivf_shadow_evicted(disk.evicted - evicted_before);
    if room {
        Ok(())
    } else {
        Err(SkipReason::Disk)
    }
}

/// End a disk reservation of `reserved` bytes (fetched files are tracked
/// by now).
fn settle(state: &AppState, reserved: u64) {
    if reserved > 0 {
        state.ivf.disk.lock().unwrap().release(reserved);
    }
}

/// One index file a probe may read: storage path, local path, size.
struct IndexFile {
    rel: String,
    path: PathBuf,
    bytes: u64,
}

/// The files of `files` not on local disk; local ones found untracked
/// (fetched by an earlier process) are tracked now.
fn missing_files<'a>(state: &AppState, prefix: &str, files: &'a [IndexFile]) -> Vec<&'a IndexFile> {
    let mut disk = state.ivf.disk.lock().unwrap();
    files
        .iter()
        .filter(|f| {
            if disk.is_tracked(&f.path) {
                return false;
            }
            match std::fs::metadata(&f.path) {
                Ok(m) if m.is_file() => {
                    disk.track(&f.path, prefix, m.len());
                    false
                }
                _ => true,
            }
        })
        .collect()
}

/// Fetch whole files of `missing` in order (best cells first), each that
/// fits what is left of `budget` and is admitted (a file that does not fit
/// is passed over, not the end); returns the bytes fetched. Used after a
/// skip so that later probes of the same region fit their budget: the
/// budget holds any one cell pair and a current index's files are never
/// evicted, so this converges to the probe's cells being local.
fn warm(
    state: &AppState,
    config: &ShadowConfig,
    prefix: &str,
    missing: &[&IndexFile],
    budget: u64,
    evictable: &dyn Fn(&str) -> bool,
) -> u64 {
    let mut left = budget;
    let mut fetched = 0;
    for f in missing {
        match admit(state, config, f.bytes, left, evictable) {
            Ok(()) => {}
            Err(SkipReason::QueryBudget) => continue,
            Err(_) => break,
        }
        let pin = Pinned::new(&state.ivf.disk, vec![f.path.clone()]);
        let ok = fetch_file(state, &f.rel).is_ok();
        release_pages(std::slice::from_ref(&f.path));
        let len = std::fs::metadata(&f.path).map_or(0, |m| m.len());
        if ok {
            state.ivf.disk.lock().unwrap().track(&f.path, prefix, len);
        }
        drop(pin);
        settle(state, f.bytes);
        if !ok {
            break;
        }
        left -= f.bytes;
        fetched += len;
    }
    fetched
}

impl<'a> Pinned<'a> {
    fn new(disk: &'a Mutex<ShadowDisk>, paths: Vec<PathBuf>) -> Self {
        disk.lock().unwrap().pin(&paths);
        Self { disk, paths }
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
    let top_path = state.data_dir.join(&top_rel);
    let top_bytes = std::fs::read(&top_path)?;
    state
        .ivf
        .disk
        .lock()
        .unwrap()
        .track(&top_path, &reference.prefix, top_bytes.len() as u64);
    let top = NamespaceIvf::parse(&top_bytes)?;
    drop(top_bytes);
    // A probe's cell files are made local before it starts (admitted,
    // pinned, fetched whole by `run_shadow`); a read of any other file
    // fails rather than fetch outside the budgets.
    let prefix = reference.prefix.clone();
    let ensure: ivf::EnsureLocal = Box::new(move |name: &str| {
        Err(KoshaError::Io(std::io::Error::other(format!(
            "namespace ivf: {prefix}/{name} is not local and was not admitted for this probe"
        ))))
    });
    let cells = LocalCells::new(
        state.data_dir.join(&reference.prefix),
        &top,
        HEADER_CACHE_BYTES,
        Some(ensure),
    );
    let largest_cell = (0..top.cells as u32)
        .map(|c| {
            let (bin, f32s) = top.cell_file_bytes(c);
            bin + f32s
        })
        .max()
        .unwrap_or(0);
    let loaded = Arc::new(Loaded {
        ivf: top,
        cells,
        largest_cell,
    });
    let family = index_family(&reference.prefix).to_string();
    note_current(state, &reference.prefix);
    let mut cache = state.ivf.loaded.lock().unwrap();
    // A newer generation of the same field replaces the older ones (whose
    // files become evictable). Dropping an index out of this cache does
    // not make its files evictable: it is reloaded from them.
    cache.retain(|(p, _)| index_family(p) != family);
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

/// `(cosine similarity, segment index, doc_seq)`.
type ExactHit = (f32, usize, u32);

/// Exact cosine scores of the filter's matches, `(score, segment,
/// doc_seq)`, from the served segments' local vectors (already-open
/// readers of the searcher's cache, never a fetch). `None` when any
/// segment's vectors are not whole on local disk: the caller skips.
fn exact_scores(
    state: &AppState,
    job: &ShadowJob,
    matched: &[(usize, Vec<u32>)],
    query: &[f32],
    out: &mut ShadowOutcome,
) -> Result<Option<Vec<ExactHit>>, KoshaError> {
    use kosha_segment::vector_dot as dot;
    let manifest = &*job.manifest;
    let mut readers = Vec::with_capacity(matched.len());
    for (seg, _) in matched {
        let id = &manifest.segments[*seg].segment_id.0;
        match state.searcher.cached_segment_reader(&job.ns.0, id) {
            Some(r) => readers.push(r),
            None => return Ok(None),
        }
    }
    let mut scored = Vec::new();
    for ((seg, docs), reader) in matched.iter().zip(&readers) {
        let mut v_bytes = 0u64;
        let visited = reader.visit_local_field_vectors(&job.knn.field, docs, |seq, v| {
            v_bytes += v.len() as u64 * 4;
            let n = dot(v, v).sqrt();
            let s = if n > 0.0 { dot(query, v) / n } else { 0.0 };
            scored.push((s, *seg, seq));
        })?;
        let Some(visited) = visited else {
            return Ok(None);
        };
        out.exact_docs += visited;
        out.exact_bytes += v_bytes;
    }
    Ok(Some(scored))
}

/// Probe the index for `job` and resolve the hits; pure function of the
/// job and the stored objects (tests call it directly).
pub(crate) fn run_shadow(state: &AppState, job: &ShadowJob) -> Result<ShadowOutcome, KoshaError> {
    let started = Instant::now();
    let config = state.ivf.config();
    let manifest = &*job.manifest;
    let reference = manifest
        .vector_indexes
        .get(&job.knn.field)
        .ok_or_else(|| KoshaError::InvalidQuery("no index for this field".into()))?;
    let mut out = ShadowOutcome {
        served: job.served.len(),
        filter_scale: 1.0,
        plan: "probe",
        ..Default::default()
    };
    let skip = |mut out: ShadowOutcome, why: SkipReason| -> Result<ShadowOutcome, KoshaError> {
        out.plan = "skipped";
        out.skipped = Some(why);
        out.total_ms = started.elapsed().as_secs_f64() * 1e3;
        Ok(out)
    };
    // An index the local cap cannot hold would be fetched and evicted
    // over and over: never shadowed.
    // The manifest references this generation: older ones of the field are
    // superseded from now on (even if this one is never loaded).
    note_current(state, &reference.prefix);
    if reference.bytes > config.disk_bytes {
        return skip(out, SkipReason::IndexTooLarge);
    }
    // The time share: skipped (unbiased: by time, not by query) until the
    // earlier samples' work is paid off; this sample's work is charged
    // when it ends, whatever it does.
    if !state
        .ivf
        .share
        .lock()
        .unwrap()
        .ready(config.io_share, Instant::now())
    {
        return skip(out, SkipReason::Share);
    }
    let _charge = ShareCharge {
        state,
        share: config.io_share,
        started,
    };
    let evictable = evictable(state);
    // The resident top level, priced from the reference before fetching.
    let top = IndexFile {
        rel: format!("{}/{}", reference.prefix, ivf::TOP_FILE),
        path: state.data_dir.join(&reference.prefix).join(ivf::TOP_FILE),
        bytes: 28 + reference.cells as u64 * (4 * reference.dim as u64 + 8),
    };
    let top_missing = missing_files(state, &reference.prefix, std::slice::from_ref(&top));
    if let Some(top) = top_missing.first() {
        // The top level is fetched whole, like a cell: its budget is at
        // least its own size.
        let budget = config.query_budget(top.bytes);
        if let Err(why) = admit(state, &config, top.bytes, budget, &evictable) {
            return skip(out, why);
        }
        let _pin = Pinned::new(&state.ivf.disk, vec![top.path.clone()]);
        let loaded = loaded_index(state, reference);
        // Parsed into memory: its pages are not needed again.
        release_pages(std::slice::from_ref(&top.path));
        settle(state, top.bytes);
        out.fetched_bytes += top.bytes;
        loaded?;
    }
    let loaded = loaded_index(state, reference)?;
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

    let k = job.knn.k;
    let base = ProbeParams {
        k,
        budget: job.knn.num_candidates.max(k),
        filter_scale: 1.0,
    };
    let clauses: Vec<&FilterClause> = [job.filter.as_ref(), job.knn.filter.as_ref()]
        .into_iter()
        .flatten()
        .collect();
    // The most matches exact scoring can be cheaper for: at the widest
    // plan (its read bytes only grow with the scale). Matches are kept
    // per segment up to this many, for the exact path.
    let exact_cap = if clauses.is_empty() {
        0
    } else {
        let widest = ivf::plan(
            &loaded.ivf,
            &job.knn.vector,
            &ProbeParams {
                filter_scale: FILTER_MAX_SCALE,
                ..base
            },
        )?;
        // Never above the served path's own exact threshold: below it the
        // served plan has just read the same vectors (warm pages), above
        // it the shadow's exact reads would be cold reads the served path
        // does not make.
        let crossover = widest.read_bytes(&loaded.ivf, k) / (4 * loaded.ivf.dim as u64).max(1);
        crossover.min(state.searcher.knn_exact_threshold() as u64)
    };

    // A filter: the row ids of the live documents passing it (the per-
    // segment pre-filter today's probe uses, design F2), and its
    // selectivity over the live documents.
    let filter_started = Instant::now();
    let mut matched: Option<Vec<(usize, Vec<u32>)>> = Some(Vec::new());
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
            let mut kept = Vec::new();
            for seq in docs.iter() {
                if tomb.is_some_and(|t| t.contains(&seq)) {
                    continue;
                }
                let rid = ids.get(seq);
                if rid != kosha_core::row_ids::NO_ROW_ID {
                    set.insert(rid);
                    if matched.is_some() {
                        kept.push(seq);
                    }
                }
            }
            if set.len() > exact_cap {
                matched = None;
            }
            if let Some(m) = matched.as_mut() {
                if !kept.is_empty() {
                    m.push((seg, kept));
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

    let params = ProbeParams {
        filter_scale: out.filter_scale,
        ..base
    };
    let plan = ivf::plan(&loaded.ivf, &job.knn.vector, &params)?;
    let want = job.served.len().max(1).min(k);
    let probe_started = Instant::now();
    let candidates = match &passing {
        Some(set) if set.is_empty() => {
            out.plan = "empty";
            Vec::new()
        }
        Some(set)
            if matched.is_some() && ivf::exact_is_cheaper(&loaded.ivf, &plan, k, set.len()) =>
        {
            // Selective filter: score every match exactly (fewer bytes than
            // the probe, and recall 1 by construction) instead of widening
            // the probe.
            out.plan = "exact";
            let matched = matched.take().unwrap_or_default();
            let Some(mut scored) = exact_scores(state, job, &matched, &plan.query, &mut out)?
            else {
                return skip(out, SkipReason::NotLocal);
            };
            scored.sort_by(|a, b| b.0.total_cmp(&a.0).then((a.1, a.2).cmp(&(b.1, b.2))));
            out.probe_ms = probe_started.elapsed().as_secs_f64() * 1e3;
            let resolve_started = Instant::now();
            for (_, seg, seq) in scored {
                if out.ids.len() >= want {
                    break;
                }
                let ids = doc_ids(state, &job.ns, manifest, seg)?;
                if let Some(id) = ids.get(seq as usize) {
                    out.ids.push(id.to_string());
                }
            }
            out.resolve_ms = resolve_started.elapsed().as_secs_f64() * 1e3;
            return Ok(finish(out, job, started));
        }
        _ => {
            drop(matched);
            // Price the probe: every planned cell's two files, whole.
            let dir = state.data_dir.join(&reference.prefix);
            let files: Vec<IndexFile> = plan
                .cells
                .iter()
                .flat_map(|&c| {
                    let (bin, f32s) = loaded.ivf.cell_file_bytes(c);
                    [(ivf::cell_file(c), bin), (ivf::cell_f32_file(c), f32s)]
                })
                .map(|(name, bytes)| IndexFile {
                    rel: format!("{}/{name}", reference.prefix),
                    path: dir.join(&name),
                    bytes,
                })
                .collect();
            // Pinned before anything is checked: from here no eviction
            // can delete a file this probe reads.
            let _pin = Pinned::new(
                &state.ivf.disk,
                files.iter().map(|f| f.path.clone()).collect(),
            );
            let missing = missing_files(state, &reference.prefix, &files);
            let need: u64 = missing.iter().map(|f| f.bytes).sum();
            let budget = config.query_budget(loaded.largest_cell);
            if let Err(why) = admit(state, &config, need, budget, &evictable) {
                out.warmed_bytes = warm(
                    state,
                    &config,
                    &reference.prefix,
                    &missing,
                    budget,
                    &evictable,
                );
                return skip(out, why);
            }
            // Fetch the admitted files whole, before the probe: the probe
            // itself never fetches, so it cannot exceed the reservation.
            let mut fetched = Ok(());
            for f in &missing {
                fetched = fetch_file(state, &f.rel);
                if fetched.is_err() {
                    break;
                }
                let len = std::fs::metadata(&f.path).map_or(0, |m| m.len());
                state
                    .ivf
                    .disk
                    .lock()
                    .unwrap()
                    .track(&f.path, &reference.prefix, len);
                out.fetched_bytes += len;
            }
            settle(state, need);
            if fetched.is_err() {
                let partial: Vec<PathBuf> = missing.iter().map(|f| f.path.clone()).collect();
                release_pages(&partial);
            }
            fetched?;
            let accept_fn;
            let accept: Option<&(dyn Fn(u64) -> bool + Sync)> = match &passing {
                Some(set) => {
                    accept_fn = move |rid: u64| set.contains(rid);
                    Some(&accept_fn)
                }
                None => None,
            };
            let probed = ivf::probe_planned(&loaded.ivf, &loaded.cells, &plan, k, accept);
            let read: Vec<PathBuf> = files.iter().map(|f| f.path.clone()).collect();
            release_pages(&read);
            let (candidates, stats) = probed?;
            out.stats = stats;
            candidates
        }
    };
    out.probe_ms = probe_started.elapsed().as_secs_f64() * 1e3;

    let resolve_started = Instant::now();
    let resolver = resolver(state, &job.ns, manifest);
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
    Ok(finish(out, job, started))
}

/// Recall against the served hits and the total time.
fn finish(mut out: ShadowOutcome, job: &ShadowJob, started: Instant) -> ShadowOutcome {
    let served: HashSet<&str> = job.served.iter().map(String::as_str).collect();
    out.hits = out
        .ids
        .iter()
        .filter(|id| served.contains(id.as_str()))
        .count();
    out.total_ms = started.elapsed().as_secs_f64() * 1e3;
    out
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
