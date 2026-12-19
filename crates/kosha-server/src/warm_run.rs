//! Usage-driven warming (#213): the `AppState` half — recording reads on
//! the search path, the boot pass, the re-warm thread, warm-set
//! persistence and `GET /v1/admin/warmup-status`. Policy and bookkeeping
//! live in [`crate::warm`].
//!
//! Everything here fails open. A warming error is logged and reported; a
//! segment warming did not fetch is hydrated by the search that needs it,
//! exactly as before warming existed. Only the boot pass gates `/readyz`.

use super::*;
use crate::warm::{
    AccessConfig, AccessTracker, Candidate, FileClass, NamespaceRates, PlanItem, ReconcileCursor,
    ReconcileScope, Source, WarmConfig, WarmFailures, WarmLedger, WarmReport, WarmSet,
};
use std::collections::{HashSet, VecDeque};
use std::path::Path;

/// Re-warm reports kept for the status endpoint.
const REWARM_REPORTS_KEPT: usize = 16;

/// Warming state on [`AppState`].
pub(crate) struct Warming {
    pub cfg: WarmConfig,
    pub tracker: AccessTracker,
    pub ledger: WarmLedger,
    /// How far [`AppState::reconcile_warm_ledger`] has followed the disk
    /// cache's eviction log; held while a re-measure runs.
    pub reconcile: Mutex<ReconcileCursor>,
    /// Segments whose segment-cache open failed, backing off.
    pub failures: WarmFailures,
    pub boot: Mutex<Option<WarmReport>>,
    /// Report of the non-blocking post-readiness deep boot warm-up
    /// (`Postings`, `DocStore`, `Vectors`) when `KOSHA_WARMUP_BACKGROUND_DEEP`
    /// is enabled.
    pub deep_boot: Mutex<Option<WarmReport>>,
    pub rewarms: Mutex<VecDeque<WarmReport>>,
    pub persist: Mutex<PersistStatus>,
    /// Namespaces the boot pass is warming (explicit plus usage), for
    /// `/readyz` while it runs.
    pub boot_namespaces: Mutex<Vec<String>>,
    /// The manifest the warmer last saw per namespace: the re-warm tick's
    /// baseline for "which segments are new". It cannot be the local
    /// manifest before its own refresh, because the manifest refresher
    /// (#232) installs new versions on its own schedule and would hide the
    /// segments they added.
    pub observed: Mutex<HashMap<String, Arc<kosha_core::Manifest>>>,
    /// When each namespace was last hinted (#770); a repeat within
    /// `hint_ttl` starts no second pass.
    pub hints: Mutex<HashMap<String, Instant>>,
    /// When each namespace's last shed search was counted
    /// ([`AppState::record_shed_search_access`]): at most one per
    /// `hint_ttl`, so clients retrying a 429 add one search of heat per
    /// window, not one per retry. Entries older than `hint_ttl` are dropped
    /// on every insert, so it holds only namespaces shed within the window.
    pub shed_counted: Mutex<HashMap<String, Instant>>,
    /// `KOSHA_WARM_HINT_TTL_SECS` (default 60).
    pub hint_ttl: Duration,
    /// Hint passes running now, at most [`MAX_HINT_PASSES`].
    pub hint_passes: Arc<std::sync::atomic::AtomicUsize>,
}

/// What [`AppState::reconcile_warm_ledger`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct LedgerReconcile {
    /// Bytes given back to the warm budget.
    pub released: u64,
    /// Segment directories listed.
    pub segments_measured: usize,
    /// Whether it re-measured every charged segment (log overflow).
    pub full: bool,
}

/// Concurrent warm-hint passes per pod; a hint beyond it is answered
/// `busy` and starts nothing.
pub(crate) const MAX_HINT_PASSES: usize = 2;

/// What [`AppState::hint_cache_warm`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HintOutcome {
    Accepted,
    AlreadyHinted,
    Busy,
    NotFound,
}

impl Warming {
    pub fn new(cfg: WarmConfig, access: AccessConfig) -> Self {
        Self {
            cfg,
            failures: WarmFailures::new(access.max_segments),
            tracker: AccessTracker::new(access),
            ledger: WarmLedger::default(),
            reconcile: Mutex::new(ReconcileCursor::default()),
            boot: Mutex::new(None),
            deep_boot: Mutex::new(None),
            rewarms: Mutex::new(VecDeque::new()),
            persist: Mutex::new(PersistStatus::default()),
            boot_namespaces: Mutex::new(Vec::new()),
            observed: Mutex::new(HashMap::new()),
            hints: Mutex::new(HashMap::new()),
            shed_counted: Mutex::new(HashMap::new()),
            hint_ttl: Duration::from_secs(60),
            hint_passes: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    pub fn from_env() -> Self {
        let mut warming = Self::new(WarmConfig::from_env(), AccessConfig::from_env());
        if let Some(secs) = std::env::var("KOSHA_WARM_HINT_TTL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
        {
            warming.hint_ttl = Duration::from_secs(secs);
        }
        warming
    }
}

/// Warm-set persistence, for the status endpoint.
#[derive(Clone, Debug, Default, serde::Serialize)]
pub(crate) struct PersistStatus {
    /// Namespaces in the warm set loaded at boot (`None`: none found).
    pub loaded_namespaces: Option<usize>,
    pub loaded_written_at_unix_ms: Option<u64>,
    pub last_written_unix_ms: Option<u64>,
    pub last_written_namespaces: usize,
    pub last_error: Option<String>,
}

/// What one warm batch did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BatchOutcome {
    /// Files downloaded (already-local files are not counted).
    pub files: u64,
    pub bytes: u64,
    /// Files of the batch still not local afterwards.
    pub missing: usize,
}

/// The object-storage side of warming, behind a trait so the planning,
/// re-warm and persistence logic runs in tests against a directory that
/// stands in for S3 (the same approach as `CompactionStorage`).
pub(crate) trait WarmStorage {
    /// The active segments' objects in object storage: `<segment>/<file>` and
    /// size. Only lists `segments` (never dead un-GC'd segments under `ns`).
    fn list_objects(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        segments: &[String],
    ) -> Result<Vec<(String, u64)>, String>;
    /// Make `footer.json` local for every segment `manifest` carries no
    /// footer for, so the pass can plan from footers (see
    /// [`warm_fetches`]). Returns the files and bytes downloaded.
    fn fetch_footers(&self, ns: &NamespaceId, manifest: &kosha_core::Manifest) -> (u64, u64);
    /// Make `class` local for `segments` of `ns`. Holds a hydration permit
    /// for at most this one batch.
    fn warm_batch(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        class: FileClass,
        segments: &[String],
    ) -> BatchOutcome;
    /// Make additional segment files that ordinary usage warming skips
    /// (`filters.bin`, `filters.toc`, `filters-*.col`, `sort_keys.bin`,
    /// `doc_vectors.bin`) local for pinned namespaces (#808), so the first
    /// filtered/sorted/vector query incurs zero cold fetches.
    fn warm_pinned_extras(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        segments: &[String],
    ) -> BatchOutcome {
        let _ = (ns, manifest, segments);
        BatchOutcome::default()
    }
    /// The role's persisted warm set; `Ok(None)` when there is none yet.
    #[cfg_attr(not(feature = "s3"), allow(dead_code))]
    fn load_warm_set(&self, role: &str) -> Result<Option<WarmSet>, String>;
    fn store_warm_set(&self, role: &str, set: &WarmSet) -> Result<(), String>;
}

/// Group a namespace listing (`<segment>/<file>`, size) into bytes per
/// segment and [`FileClass`]. Deeper keys and unclassified files
/// (`_COMMIT`) are ignored.
#[cfg(test)]
pub(crate) fn group_class_sizes(
    objects: impl IntoIterator<Item = (String, u64)>,
) -> HashMap<(String, FileClass), u64> {
    let mut out = HashMap::new();
    for (relative, size) in objects {
        let Some((segment, file)) = relative.split_once('/') else {
            continue;
        };
        if segment.is_empty() || file.contains('/') {
            continue;
        }
        if let Some(class) = FileClass::of_file(file) {
            *out.entry((segment.to_string(), class)).or_insert(0) += size;
        }
    }
    out
}

/// Whether warm-up downloads `file` of `segment`: the one decision behind
/// both the bytes a pass plans for ([`warm_class_sizes`]) and what its
/// batches fetch (`AppState::warm_batch_s3`), taken from the same footer —
/// `manifest`'s copy, which [`AppState::run_warm_pass`] loads before
/// planning. Planning from anything else charged the budget for files
/// that were never downloaded and warmed fewer segments than it could.
///
/// - `doc_vectors.bin` only where readers need it whole
///   ([`kosha_segment::doc_vectors_kept_whole`]); an f32 sidecar is read by
///   range. With no footer it is not fetched, as the fetch has always done.
/// - Filter files never: the scaffolding probe is unfiltered, so the
///   scoring batch leaves them for the first filtered search.
pub(crate) fn warm_fetches(manifest: &kosha_core::Manifest, segment: &str, file: &str) -> bool {
    if file == kosha_segment::DOC_VECTORS_FILE {
        return manifest
            .segment_footer(&kosha_core::SegmentId(segment.to_string()))
            .is_some_and(kosha_segment::doc_vectors_kept_whole);
    }
    !(file == kosha_core::FILTERS_BIN_FILE || kosha_core::is_filter_column_file(file))
}

/// Which [`FileClass`] warm-up downloads `file` of `segment` under, or `None`
/// if warm-up skips it (filter columns, ranged `doc_vectors.bin`, `_COMMIT`).
///
/// When `ranged_dict` is `true` (`dict_read_mode == Ranged`) and `segment`'s
/// footer carries `inverted_prefix_index == true`, `FileClass::Scoring` fetches
/// only the small `inverted.prefix` sidecar — whole `inverted.idx` moves to
/// `FileClass::Postings` so boot scoring stays lean and deep warm-up promotes
/// whole dictionaries onto local NVMe alongside `postings-*.bin`.
pub(crate) fn warm_file_class(
    manifest: &kosha_core::Manifest,
    segment: &str,
    file: &str,
    ranged_dict: bool,
) -> Option<FileClass> {
    if !warm_fetches(manifest, segment, file) {
        return None;
    }
    if ranged_dict
        && file == "inverted.idx"
        && manifest
            .segment_footer(&kosha_core::SegmentId(segment.to_string()))
            .is_some_and(|f| f.inverted_prefix_index)
    {
        return Some(FileClass::Postings);
    }
    FileClass::of_file(file)
}

/// [`group_class_sizes`] of the files warm-up downloads, honoring
/// `ranged_dict` classification for blocked `inverted.idx` segments.
pub(crate) fn warm_class_sizes_for_mode(
    objects: Vec<(String, u64)>,
    manifest: &kosha_core::Manifest,
    ranged_dict: bool,
) -> HashMap<(String, FileClass), u64> {
    let mut out = HashMap::new();
    for (relative, size) in objects {
        let Some((segment, file)) = relative.split_once('/') else {
            continue;
        };
        if segment.is_empty() || file.contains('/') {
            continue;
        }
        if let Some(class) = warm_file_class(manifest, segment, file, ranged_dict) {
            *out.entry((segment.to_string(), class)).or_insert(0) += size;
        }
    }
    out
}

/// [`group_class_sizes`] of the files warm-up downloads ([`warm_fetches`]).
#[cfg(test)]
pub(crate) fn warm_class_sizes(
    objects: Vec<(String, u64)>,
    manifest: &kosha_core::Manifest,
) -> HashMap<(String, FileClass), u64> {
    warm_class_sizes_for_mode(objects, manifest, false)
}

/// The objects (`<segment>/<file>`, size) of a local namespace directory.
#[cfg(test)]
pub(crate) fn local_objects(ns_dir: &Path) -> Vec<(String, u64)> {
    let mut objects = Vec::new();
    if let Ok(segments) = std::fs::read_dir(ns_dir) {
        for seg in segments.flatten() {
            let Ok(files) = std::fs::read_dir(seg.path()) else {
                continue;
            };
            let seg_name = seg.file_name().to_string_lossy().into_owned();
            for f in files.flatten() {
                if let Ok(m) = f.metadata() {
                    if m.is_file() {
                        objects.push((
                            format!("{seg_name}/{}", f.file_name().to_string_lossy()),
                            m.len(),
                        ));
                    }
                }
            }
        }
    }
    objects
}

/// Local objects for only the active `segments` of `ns` (honoring branched
/// segment home directories).
pub(crate) fn local_objects_for_segments(
    data_dir: &Path,
    ns: &NamespaceId,
    manifest: &kosha_core::Manifest,
    segments: &[String],
) -> Vec<(String, u64)> {
    let mut objects = Vec::new();
    for seg_name in segments {
        let seg_dir = manifest.segment_dir(data_dir, ns, &kosha_core::SegmentId(seg_name.clone()));
        let Ok(files) = std::fs::read_dir(&seg_dir) else {
            continue;
        };
        for f in files.flatten() {
            if let Ok(m) = f.metadata() {
                if m.is_file() {
                    objects.push((
                        format!("{seg_name}/{}", f.file_name().to_string_lossy()),
                        m.len(),
                    ));
                }
            }
        }
    }
    objects
}

impl WarmStorage for AppState {
    fn list_objects(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        segments: &[String],
    ) -> Result<Vec<(String, u64)>, String> {
        if segments.is_empty() {
            return Ok(Vec::new());
        }
        #[cfg(feature = "s3")]
        if let Some(ref s3) = self.s3_storage {
            // List ONLY active manifest segment prefixes in parallel instead of
            // scanning the entire namespace prefix (which can contain millions
            // of un-GC'd retired segment objects across thousands of serial
            // ListObjectsV2 pages).
            let mut seg_paths = Vec::with_capacity(segments.len());
            for seg in segments {
                let dir =
                    manifest.segment_dir(&self.data_dir, ns, &kosha_core::SegmentId(seg.clone()));
                let rel = dir
                    .strip_prefix(&self.data_dir)
                    .map(|p| p.to_string_lossy().replace('\\', "/"))
                    .unwrap_or_else(|_| format!("{}/{seg}", ns.0));
                seg_paths.push((seg.as_str(), rel));
            }
            let prefixes: Vec<String> = seg_paths.iter().map(|(_, rel)| rel.clone()).collect();
            let listings = s3.list_many_with_sizes(&prefixes, 64);
            let mut out = Vec::new();
            for ((seg, _), (_, res)) in seg_paths.into_iter().zip(listings) {
                match res {
                    Ok(entries) => {
                        for (name, size) in entries {
                            out.push((format!("{seg}/{name}"), size));
                        }
                    }
                    Err(e) => {
                        return Err(format!("S3 size listing for '{}/{seg}' failed: {e}", ns.0));
                    }
                }
            }
            return Ok(out);
        }
        Ok(local_objects_for_segments(
            &self.data_dir,
            ns,
            manifest,
            segments,
        ))
    }

    fn fetch_footers(&self, ns: &NamespaceId, manifest: &kosha_core::Manifest) -> (u64, u64) {
        #[cfg(feature = "s3")]
        if self.s3_storage.is_some() {
            let (files, bytes) =
                self.fetch_missing_footers(ns, manifest, None, &RequestHydration::unlimited());
            return (files as u64, bytes);
        }
        // Local-only mode: every `footer.json` is already local.
        let _ = (ns, manifest);
        (0, 0)
    }

    fn warm_batch(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        class: FileClass,
        segments: &[String],
    ) -> BatchOutcome {
        #[cfg(feature = "s3")]
        if self.s3_storage.is_some() {
            return self.warm_batch_s3(ns, manifest, class, segments);
        }
        // Local-only mode: the data directory is the only copy, so there is
        // nothing to fetch.
        let _ = (ns, manifest, class, segments);
        BatchOutcome::default()
    }

    fn warm_pinned_extras(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        segments: &[String],
    ) -> BatchOutcome {
        #[cfg(feature = "s3")]
        if self.s3_storage.is_some() {
            return self.warm_pinned_extras_s3(ns, manifest, segments);
        }
        let _ = (ns, manifest, segments);
        BatchOutcome::default()
    }

    fn load_warm_set(&self, role: &str) -> Result<Option<WarmSet>, String> {
        let path = crate::warm::warm_set_path(role);
        #[cfg(feature = "s3")]
        if let Some(ref s3) = self.s3_storage {
            // List first: `read_remote` cannot tell a missing object (the
            // normal first boot) from a failed request.
            let (dir, name) = path.split_once('/').unwrap_or(("", &path));
            let listed = s3
                .list_remote_with_sizes(dir)
                .map_err(|e| format!("listing {dir}: {e}"))?;
            if !listed.iter().any(|(n, _)| n == name) {
                return Ok(None);
            }
            let bytes = s3
                .read_remote(&path)
                .map_err(|e| format!("reading {path}: {e}"))?;
            return serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| format!("parsing {path}: {e}"));
        }
        match std::fs::read(self.data_dir.join(&path)) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| format!("parsing {path}: {e}")),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("reading {path}: {e}")),
        }
    }

    fn store_warm_set(&self, role: &str, set: &WarmSet) -> Result<(), String> {
        let path = crate::warm::warm_set_path(role);
        let bytes = serde_json::to_vec(set).map_err(|e| e.to_string())?;
        #[cfg(feature = "s3")]
        if let Some(ref s3) = self.s3_storage {
            return s3
                .write(&path, &bytes)
                .map_err(|e| format!("writing {path}: {e}"));
        }
        LocalStorage::new(self.data_dir.clone())
            .write(&path, &bytes)
            .map_err(|e| format!("writing {path}: {e}"))
    }
}

/// One namespace offered to a warm pass.
#[derive(Clone)]
pub(crate) struct WarmSpec {
    pub ns: NamespaceId,
    pub source: Source,
    /// Restrict to these segments (re-warm: the ones a publish added).
    pub only: Option<HashSet<String>>,
}

impl AppState {
    /// The s3 half of [`WarmStorage::warm_batch`]: the same fetch paths the
    /// static warmup used, plus span promotion (#245) — a segment warmed
    /// whole no longer needs its sparse spans, so they are dropped just as
    /// the background promoters drop them.
    #[cfg(feature = "s3")]
    fn warm_batch_s3(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        class: FileClass,
        segments: &[String],
    ) -> BatchOutcome {
        // A branch's inherited segments live under their home namespace's
        // prefix (#208).
        let seg_paths: Vec<PathBuf> = segments
            .iter()
            .map(|s| manifest.segment_dir(&self.data_dir, ns, &kosha_core::SegmentId(s.clone())))
            .collect();
        let request = RequestHydration::unlimited();
        match class {
            FileClass::Scoring => {
                // A manifest holding just this batch, so the pass (which
                // takes its own hydration permit) covers only these
                // segments. Footers are `Arc`s; deletions are irrelevant to
                // which files are fetched.
                let wanted: HashSet<&str> = segments.iter().map(String::as_str).collect();
                let keep = |id: &kosha_core::SegmentId| wanted.contains(id.0.as_str());
                let subset = kosha_core::Manifest {
                    version: manifest.version,
                    segments: manifest
                        .segments
                        .iter()
                        .filter(|e| keep(&e.segment_id))
                        .cloned()
                        .collect(),
                    segment_footers: manifest
                        .segment_footers
                        .iter()
                        .filter(|(id, _)| keep(id))
                        .map(|(id, f)| (id.clone(), Arc::clone(f)))
                        .collect(),
                    footer_crc32: manifest
                        .footer_crc32
                        .iter()
                        .filter(|(id, _)| keep(id))
                        .map(|(id, c)| (id.clone(), *c))
                        .collect(),
                    wal_checkpoint: manifest.wal_checkpoint,
                    wal_origin: None,
                    tombstones: HashMap::new(),
                    deletion_vectors: HashMap::new(),
                    deletion_snapshot: None,
                    schema: None,
                    retired: Default::default(),
                    shards: None,
                    branch: None,
                    ..Default::default()
                };
                let o = self.hydrate_segments_for_search(
                    ns,
                    &subset,
                    &warmup_probe_query(),
                    &request,
                    None,
                );
                BatchOutcome {
                    files: o.files_fetched as u64,
                    bytes: o.bytes_fetched,
                    missing: o.missing.len(),
                }
            }
            FileClass::Postings => {
                // In ranged dictionary mode, `FileClass::Scoring` downloaded
                // only `inverted.prefix` for v9 blocked segments. Deep-warming
                // postings also pulls whole `inverted.idx` and drops its
                // sparse `.spans` dir so unseen terms hit local disk with zero
                // S3 dictionary or posting reads.
                let (mut dict_files, mut dict_bytes, mut dict_missing) = (0u64, 0u64, 0usize);
                if self.dict_read_mode == doc_spans::ReadMode::Ranged {
                    let blocked_segs: Vec<PathBuf> = segments
                        .iter()
                        .zip(&seg_paths)
                        .filter(|(seg_id, path)| {
                            manifest
                                .segment_footer(&kosha_core::SegmentId((*seg_id).clone()))
                                .is_some_and(|f| f.inverted_prefix_index)
                                && !file_present_nonempty(&path.join("inverted.idx"))
                        })
                        .map(|(_, path)| path.clone())
                        .collect();
                    if !blocked_segs.is_empty() {
                        let _permit = self.hydration_semaphore.acquire("warm_dict");
                        let (f, b) =
                            self.ensure_files_local(&blocked_segs, "inverted.idx", &request);
                        dict_files = f as u64;
                        dict_bytes = b;
                        for seg in &blocked_segs {
                            let dict = seg.join("inverted.idx");
                            if file_present_nonempty(&dict) {
                                self.dict_span_hydrator.finish_promotion(
                                    &self.cache,
                                    &self.span_writes,
                                    &dict,
                                    true,
                                );
                            } else {
                                dict_missing += 1;
                            }
                        }
                    }
                }
                // Takes its own permit for the batch.
                let all_blobs = kosha_segment::all_posting_blob_files();
                let o = self.ensure_posting_blobs_local(
                    ns,
                    manifest.version,
                    &seg_paths,
                    &all_blobs,
                    &request,
                );
                if self.posting_read_mode == doc_spans::ReadMode::Ranged {
                    for seg in &seg_paths {
                        for blob in &all_blobs {
                            let shard = seg.join(blob);
                            let spans = seg
                                .join(format!("{blob}{}", kosha_segment::span_cache::SPANS_SUFFIX));
                            if spans.exists() && file_present_nonempty(&shard) {
                                self.posting_span_hydrator.finish_promotion(
                                    &self.cache,
                                    &self.span_writes,
                                    &shard,
                                    true,
                                );
                            }
                        }
                    }
                }
                BatchOutcome {
                    files: dict_files + o.files_fetched as u64,
                    bytes: dict_bytes + o.bytes_fetched,
                    missing: dict_missing + o.missing.len(),
                }
            }
            FileClass::DocStore => {
                // `doc_vectors.bin` by the decision the plan counted it by.
                let segment_of: HashMap<&Path, &str> = seg_paths
                    .iter()
                    .map(PathBuf::as_path)
                    .zip(segments.iter().map(String::as_str))
                    .collect();
                let (files, bytes) = {
                    let _permit = self.hydration_semaphore.acquire("warm_doc_store");
                    self.ensure_doc_store_local(
                        &seg_paths,
                        &request,
                        |seg| {
                            segment_of.get(seg).is_some_and(|segment| {
                                warm_fetches(manifest, segment, kosha_segment::DOC_VECTORS_FILE)
                            })
                        },
                        // Written with a sidecar: the manifest's footer, or
                        // the local one (see `segment_is_lazy_capable`).
                        |seg| {
                            crate::segment_is_lazy_capable(
                                segment_of.get(seg).and_then(|segment| {
                                    manifest
                                        .segment_footer(&kosha_core::SegmentId(segment.to_string()))
                                        .map(|footer| footer.format_version)
                                }),
                                || {
                                    kosha_segment::SegmentReader::read_footer(seg)
                                        .ok()
                                        .map(|footer| footer.format_version)
                                },
                            )
                        },
                    )
                };
                let mut missing = 0;
                for seg in &seg_paths {
                    if crate::doc_store_promotion_landed(seg) {
                        self.span_hydrator.finish_promotion(
                            &self.cache,
                            &self.span_writes,
                            seg,
                            true,
                        );
                    } else {
                        missing += 1;
                    }
                }
                BatchOutcome {
                    files: files as u64,
                    bytes,
                    missing,
                }
            }
            FileClass::Vectors => {
                let (mut files, mut bytes) = (0usize, 0u64);
                // Every vector column's files (#204): `vector.idx` +
                // `vector.offsets`, then `vector.<n>.idx` + `vector.<n>.offsets`
                // as each segment's (already warmed) footer lists them.
                let mut by_file: std::collections::BTreeMap<String, Vec<PathBuf>> =
                    std::collections::BTreeMap::new();
                for seg in &seg_paths {
                    for file in kosha_segment::vector_index_files(seg) {
                        by_file.entry(file).or_default().push(seg.clone());
                    }
                }
                {
                    let _permit = self.hydration_semaphore.acquire("warm_vectors");
                    // Offsets sidecars first, as before: they are what an
                    // open reads.
                    let mut order: Vec<(&String, &Vec<PathBuf>)> = by_file.iter().collect();
                    order.sort_by_key(|(file, _)| !file.ends_with(".offsets"));
                    for (file, segs) in order {
                        let (f, b) = self.ensure_files_local(segs, file, &request);
                        files += f;
                        bytes += b;
                    }
                }
                let mut missing = 0;
                for (file, segs) in &by_file {
                    if !file.ends_with(".idx") {
                        continue;
                    }
                    for seg in segs {
                        let idx = seg.join(file);
                        if file_present_nonempty(&idx) {
                            self.posting_span_hydrator.finish_promotion(
                                &self.cache,
                                &self.span_writes,
                                &idx,
                                true,
                            );
                        } else {
                            missing += 1;
                        }
                    }
                }
                BatchOutcome {
                    files: files as u64,
                    bytes,
                    missing,
                }
            }
        }
    }

    /// Download filter files (`filters.bin`, `filters.toc`, `filters-*.col`),
    /// `sort_keys.bin`, and ranged `doc_vectors.bin` for pinned namespaces (#808)
    /// so every first query on a ready pinned replica has zero cold fetches.
    #[cfg(feature = "s3")]
    fn warm_pinned_extras_s3(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        segments: &[String],
    ) -> BatchOutcome {
        let Some(ref s3) = self.s3_storage else {
            return BatchOutcome::default();
        };
        let mut by_file: std::collections::BTreeMap<String, Vec<PathBuf>> =
            std::collections::BTreeMap::new();
        for seg in segments {
            let seg_id = kosha_core::SegmentId(seg.clone());
            let seg_path = manifest.segment_dir(&self.data_dir, ns, &seg_id);
            let home = manifest.segment_home(ns, &seg_id);
            let prefix = format!("{}/{}/", home.0, seg);
            let Ok(listed) = s3.list_remote_with_sizes(&prefix) else {
                continue;
            };
            for (name, _) in listed {
                if name.contains('/') || name == "_COMMIT" {
                    continue;
                }
                let is_extra = name == kosha_core::FILTERS_BIN_FILE
                    || kosha_core::is_filter_column_file(&name)
                    || name == kosha_segment::DOC_VECTORS_FILE
                    || name == "sort_keys.bin";
                if is_extra && !file_present_nonempty(&seg_path.join(&name)) {
                    by_file.entry(name).or_default().push(seg_path.clone());
                }
            }
        }
        if by_file.is_empty() {
            return BatchOutcome::default();
        }
        let request = RequestHydration::unlimited();
        let mut files = 0u64;
        let mut bytes = 0u64;
        let mut missing = 0usize;
        {
            let _permit = self.hydration_semaphore.acquire("warm_pinned_extras");
            for (file, segs) in &by_file {
                let (f, b) = self.ensure_files_local(segs, file, &request);
                files += f as u64;
                bytes += b;
                for seg in segs {
                    if !file_present_nonempty(&seg.join(file)) {
                        missing += 1;
                    }
                }
            }
        }
        BatchOutcome {
            files,
            bytes,
            missing,
        }
    }

    /// Warm every live segment of `root_ns` (and all shards if sharded) using
    /// `storage` BEFORE installing `manifest` into `self.indexer`, so a pinned
    /// replica has no cold window on initial pin, flush, or compaction (#808).
    /// Returns `true` when every segment warmed with zero missing files.
    pub(crate) fn warm_and_install_pinned_namespace(
        &self,
        storage: &dyn WarmStorage,
        root_ns: &NamespaceId,
        mut manifest: kosha_core::Manifest,
    ) -> bool {
        let mut all_ok = true;
        let mut shard_manifests: Vec<(NamespaceId, kosha_core::Manifest)> = Vec::new();
        if let Some(shards) = manifest.shards {
            for shard in kosha_core::sharding::shard_namespaces(root_ns, shards) {
                let Some(mut sm) = self
                    .controller
                    .lock()
                    .unwrap()
                    .try_manifest_cloned(&shard)
                    .ok()
                    .flatten()
                else {
                    continue;
                };
                if let Err(e) = self.hydrate_deletes(&shard, &mut sm) {
                    eprintln!("warn: pinning: hydrate_deletes '{}' failed: {e}", shard.0);
                    all_ok = false;
                }
                if !self.warm_pinned_manifest_segments(storage, &shard, &mut sm) {
                    all_ok = false;
                }
                shard_manifests.push((shard, sm));
            }
        } else {
            if let Err(e) = self.hydrate_deletes(root_ns, &mut manifest) {
                eprintln!("warn: pinning: hydrate_deletes '{}' failed: {e}", root_ns.0);
                all_ok = false;
            }
            if !self.warm_pinned_manifest_segments(storage, root_ns, &mut manifest) {
                all_ok = false;
            }
        }

        if !all_ok {
            return false;
        }
        // Install warmed manifests only AFTER every segment file is local.
        for (shard, sm) in shard_manifests {
            self.record_pinned_hydration_verdict(&shard, &sm);
            self.indexer.restore_manifest(shard, sm);
        }
        self.record_pinned_hydration_verdict(root_ns, &manifest);
        self.indexer.restore_manifest(root_ns.clone(), manifest);
        if let Some(installed) = self.indexer.manifest_shared(root_ns) {
            self.warming
                .observed
                .lock()
                .unwrap()
                .insert(root_ns.0.clone(), installed);
        }
        true
    }

    /// Download every class + extra filter/doc_vector files for all segments
    /// in `manifest` before `manifest` becomes active on this pinned pod.
    pub(crate) fn warm_pinned_manifest_segments(
        &self,
        storage: &dyn WarmStorage,
        ns: &NamespaceId,
        manifest: &mut kosha_core::Manifest,
    ) -> bool {
        if manifest.segments.is_empty() {
            return true;
        }
        let _ = storage.fetch_footers(ns, manifest);
        for entry in &manifest.segments {
            if manifest.segment_footer(&entry.segment_id).is_none() {
                let dir = manifest.segment_dir(&self.data_dir, ns, &entry.segment_id);
                if let Ok(footer) = kosha_segment::SegmentReader::read_footer(&dir) {
                    manifest
                        .segment_footers
                        .insert(entry.segment_id.clone(), Arc::new(footer));
                }
            }
        }
        let segments: Vec<String> = manifest
            .segments
            .iter()
            .map(|e| e.segment_id.0.clone())
            .collect();
        let mut missing = 0usize;
        for class in crate::warm::CLASSES {
            for chunk in segments.chunks(class.batch_len()) {
                let o = storage.warm_batch(ns, manifest, class, chunk);
                missing += o.missing;
            }
        }
        for chunk in segments.chunks(8) {
            let o = storage.warm_pinned_extras(ns, manifest, chunk);
            missing += o.missing;
        }
        if missing == 0 && self.warmup_hydrate_segment_cache {
            let has_vectors = manifest
                .segment_footers
                .values()
                .any(|f| f.vector_fields.as_ref().is_some_and(|v| !v.is_empty()));
            let mut summary = crate::warm::NamespaceSummary::default();
            if let Err(e) = self.warm_segment_cache(ns, manifest, has_vectors, None, &mut summary) {
                eprintln!(
                    "warn: warmup[pinned]: '{}' segment cache warm failed: {e}",
                    ns.0
                );
            }
        }
        missing == 0
    }

    pub(crate) fn record_pinned_hydration_verdict(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
    ) {
        let mut filter_fields = std::collections::BTreeSet::new();
        let mut vector_fields = std::collections::BTreeSet::new();
        if let Some(ref schema) = manifest.schema {
            for (name, field) in &schema.fields {
                let is_vector = field
                    .field_type
                    .as_ref()
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| s.eq_ignore_ascii_case("vector"));
                if is_vector {
                    vector_fields.insert(name.clone());
                } else {
                    filter_fields.insert(name.clone());
                }
            }
        }
        for footer in manifest.segment_footers.values() {
            if let Some(ref vfs) = footer.vector_fields {
                for vf in vfs {
                    vector_fields.insert(vf.name.clone());
                }
            }
            if let Some(ref fcs) = footer.filter_columns {
                for fc in fcs {
                    filter_fields.insert(fc.name.clone());
                }
            }
            if let Some(ref blooms) = footer.filter_blooms {
                for field in blooms.keys() {
                    filter_fields.insert(field.clone());
                }
            }
        }
        let mut map = self.completed_hydrations.lock().unwrap();
        let verdict = map.entry((ns.0.clone(), manifest.version)).or_default();
        verdict.merge(Some(&filter_fields), None);
        for vf in &vector_fields {
            verdict.merge(None, Some(vf));
        }
    }

    /// Count one successful search's reads (#213): the scoring scaffolding
    /// and — when the query has terms / a vector — the postings / vectors
    /// of every manifest segment, the doc store of every segment holding a
    /// page document, and the bytes this search fetched per class.
    pub(crate) fn record_search_access(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        query: &SearchQuery,
        phases: &kosha_query::SearchPhaseStats,
        hydration: &HydrationOutcome,
    ) {
        if !self.warming.cfg.usage {
            return;
        }
        let (reads_postings, reads_vectors) = search_reads(query, hydration);
        let mut reads: Vec<(&str, FileClass)> = Vec::with_capacity(
            manifest.segments.len() * (1 + reads_postings as usize + reads_vectors as usize)
                + phases.page_segments.len(),
        );
        for entry in &manifest.segments {
            let seg = entry.segment_id.0.as_str();
            reads.push((seg, FileClass::Scoring));
            if reads_postings {
                reads.push((seg, FileClass::Postings));
            }
            if reads_vectors {
                reads.push((seg, FileClass::Vectors));
            }
        }
        for dir in &phases.page_segments {
            if let Some(seg) = dir.file_name().and_then(|n| n.to_str()) {
                // A strong search's transient tail segment (#255) is local,
                // never published and gone once the tail changes.
                if seg.starts_with(crate::unindexed::TAIL_SEGMENT_PREFIX) {
                    continue;
                }
                reads.push((seg, FileClass::DocStore));
            }
        }
        self.warming
            .tracker
            .record(&ns.0, &reads, search_bytes(hydration));
    }

    /// Count a search shed during hydration (RC7) as demand for `ns`, so
    /// warmup starts on a namespace every search of which is shed. Only the
    /// namespace's per-class heat, never per-segment reads: the search read
    /// nothing, and a client retrying a 429 would otherwise add one tracker
    /// entry per manifest segment per retry ([`AccessTracker::record_classes`]).
    pub(crate) fn record_shed_search_access(
        &self,
        ns: &NamespaceId,
        query: &SearchQuery,
        hydration: &HydrationOutcome,
    ) {
        if !self.warming.cfg.usage {
            return;
        }
        // One per namespace per `KOSHA_WARM_HINT_TTL_SECS` (the window a
        // repeat warm hint is also ignored for): a retry storm is one
        // search's worth of demand, not hundreds.
        {
            let now = Instant::now();
            let ttl = self.warming.hint_ttl;
            let mut counted = self.warming.shed_counted.lock().unwrap();
            if counted
                .get(&ns.0)
                .is_some_and(|at| now.duration_since(*at) < ttl)
            {
                crate::instr_metrics::record_shed_access(false);
                return;
            }
            counted.retain(|_, at| now.duration_since(*at) < ttl);
            counted.insert(ns.0.clone(), now);
        }
        crate::instr_metrics::record_shed_access(true);
        let (reads_postings, reads_vectors) = search_reads(query, hydration);
        // Index order of `FileClass`: scoring, postings, doc store, vectors.
        let mut classes = [false; 4];
        classes[FileClass::Scoring.index()] = true;
        classes[FileClass::Postings.index()] = reads_postings;
        classes[FileClass::Vectors.index()] = reads_vectors;
        self.warming
            .tracker
            .record_classes(&ns.0, classes, search_bytes(hydration));
    }
}

/// Whether a search of `query` reads postings and vectors.
fn search_reads(query: &SearchQuery, hydration: &HydrationOutcome) -> (bool, bool) {
    let reads_postings = query.wildcard.is_some()
        || query.fuzzy.is_some()
        || query.match_phrase.is_some()
        || !query.query_text.trim().is_empty()
        || query.composite_rank().is_some()
        || query.rrf_subqueries().is_some_and(|mut legs| {
            legs.any(|leg| {
                leg.wildcard.is_some()
                    || leg.fuzzy.is_some()
                    || leg.match_phrase.is_some()
                    || !leg.query_text.trim().is_empty()
            })
        })
        || hydration.postings.ranged_bytes > 0
        || hydration.postings.whole_bytes > 0;
    let reads_vectors = query.knn.is_some()
        || query
            .rrf_subqueries()
            .is_some_and(|mut legs| legs.any(|leg| leg.knn.is_some()));
    (reads_postings, reads_vectors)
}

/// Bytes a search fetched per class (scoring, postings, doc store, vectors).
fn search_bytes(hydration: &HydrationOutcome) -> [u64; 4] {
    let postings = hydration.postings.ranged_bytes + hydration.postings.whole_bytes;
    [
        hydration.bytes_fetched.saturating_sub(postings),
        postings,
        hydration.page.ranged_bytes + hydration.page.whole_bytes,
        hydration.vectors.ranged_bytes + hydration.vectors.whole_bytes,
    ]
}

impl AppState {
    /// Classes to warm for a namespace. Explicit namespaces get everything
    /// the `KOSHA_WARMUP_*` flags allow, as before #213. Usage namespaces
    /// get the scoring scaffolding plus each class they were observed
    /// reading: no point warming the vector index of a namespace nobody
    /// runs kNN against.
    fn warm_classes(&self, source: Source, rates: Option<&NamespaceRates>) -> [bool; 4] {
        let deep = self.warmup_posting_blobs;
        match source {
            // Pinned namespaces (#808) always warm every class (Scoring,
            // Postings, DocStore, Vectors) regardless of KOSHA_WARMUP_POSTING_BLOBS.
            Source::Pinned => [true, true, true, true],
            Source::Explicit => [true, deep, deep, deep],
            Source::Usage => {
                let h = rates.map(|r| r.hits).unwrap_or_default();
                [
                    true,
                    deep && h.postings > 0.0,
                    deep && h.doc_store > 0.0,
                    deep && h.vectors > 0.0,
                ]
            }
        }
    }

    /// `KOSHA_WARMUP_NAMESPACES` first (always included), then hot
    /// namespaces from the tracker, deduplicated. On a pinned-pool pod
    /// (`KOSHA_QUERY_POOL=pinned`), only namespaces pinned and assigned to
    /// this pod via rendezvous are returned (never unpinned usage namespaces).
    fn hot_specs(&self) -> Vec<(NamespaceId, Source)> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        if self.pinned_pool {
            let live_members = self
                .controller
                .lock()
                .unwrap()
                .list_live_pinned_members()
                .unwrap_or_default();
            let member_id = &self.pinning.config.member_id;
            let all_namespaces = self.controller.lock().unwrap().list_namespaces();
            for ns in all_namespaces {
                if kosha_core::sharding::shard_index_of(&ns).is_some() {
                    continue;
                }
                let pinning = self
                    .controller
                    .lock()
                    .unwrap()
                    .try_manifest_cloned(&ns)
                    .ok()
                    .flatten()
                    .and_then(|m| m.schema.and_then(|s| s.pinning))
                    .or_else(|| {
                        self.indexer
                            .manifest_shared(&ns)
                            .and_then(|m| m.schema.as_ref().and_then(|s| s.pinning))
                    });
                if let Some(p) = pinning {
                    if crate::pinning::is_assigned_to(&ns.0, p.replicas, member_id, &live_members)
                        && seen.insert(ns.0.clone())
                    {
                        out.push((ns, Source::Pinned));
                    }
                }
            }
            return out;
        }
        for ns in &self.warmup_namespaces {
            if seen.insert(ns.clone()) {
                out.push((NamespaceId(ns.clone()), Source::Explicit));
            }
        }
        if self.warming.cfg.usage {
            let limits = &self.warming.cfg.limits;
            for n in self
                .warming
                .tracker
                .hot_namespaces(limits.top_namespaces, limits.min_score)
            {
                if seen.insert(n.namespace.clone()) {
                    out.push((NamespaceId(n.namespace), Source::Usage));
                }
            }
        }
        out
    }

    /// Whether `inverted.idx` of a blocked segment is warmed as `Postings`
    /// (ranged dictionary mode), as [`warm_file_class`] classifies it.
    fn warm_ranged_dict(&self) -> bool {
        #[cfg(feature = "s3")]
        return self.dict_read_mode == doc_spans::ReadMode::Ranged;
        #[cfg(not(feature = "s3"))]
        return false;
    }

    /// Bytes per `(segment, class)` of `segments` that are on local disk
    /// now, classified exactly as the plan classifies object-storage bytes
    /// ([`warm_class_sizes_for_mode`]), so a charge and its plan agree.
    fn resident_class_bytes(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        segments: &[String],
    ) -> HashMap<(String, FileClass), u64> {
        let files = local_objects_for_segments(&self.data_dir, ns, manifest, segments);
        let mut filters = HashMap::<String, u64>::new();
        // The ordinary unfiltered warm pass deliberately skips columns.
        // Include them in resident scoring bytes for overview precomputation
        // so eviction reconciliation also releases their disk charge.
        if self.searcher.aggregation_warm_query(ns).is_some() {
            for (path, size) in &files {
                if let Some((seg, file)) = path.split_once('/') {
                    if file == kosha_core::FILTERS_BIN_FILE
                        || kosha_core::is_filter_column_file(file)
                    {
                        *filters.entry(seg.to_owned()).or_default() += size;
                    }
                }
            }
        }
        let mut sizes = warm_class_sizes_for_mode(files, manifest, self.warm_ranged_dict());
        for (seg, bytes) in filters {
            *sizes.entry((seg, FileClass::Scoring)).or_default() += bytes;
        }
        sizes
    }

    /// Lower the warm ledger to the bytes still on disk for the segments
    /// the disk cache removed something from since the last look
    /// ([`kosha_cache::Cache::evicted_since`]): one directory listing per
    /// charged segment a removal touched, not per charged segment. When
    /// more removals happened than the cache's eviction log keeps, every
    /// charged segment is listed, at most once per
    /// [`crate::warm::FULL_RECONCILE_MIN_INTERVAL`] (in between the ledger
    /// can only over-count). A namespace whose manifest is not loaded here
    /// is left alone: its files may still be on disk and nothing says
    /// where (`segment_home`) without the manifest. A re-measure already
    /// running elsewhere makes this a no-op.
    pub(crate) fn reconcile_warm_ledger(&self) -> LedgerReconcile {
        let mut done = LedgerReconcile::default();
        let Ok(mut cursor) = self.warming.reconcile.try_lock() else {
            return done;
        };
        let ledger = &self.warming.ledger;
        let since = self.cache.evicted_since(cursor.cursor);
        let generation = since.generation;
        if ledger.is_empty() {
            cursor.cursor = generation;
            return done;
        }
        let now = Instant::now();
        let touched = match cursor.scope(since, now) {
            ReconcileScope::Nothing => return done,
            ReconcileScope::Evicted(keys) => Some(keys),
            ReconcileScope::Everything => None,
        };
        done.full = touched.is_none();
        let manifests: HashMap<String, (NamespaceId, Arc<kosha_core::Manifest>)> = ledger
            .namespaces()
            .into_iter()
            .filter_map(|name| {
                let ns = NamespaceId(name.clone());
                let manifest = self.indexer.manifest_shared(&ns)?;
                Some((name, (ns, manifest)))
            })
            .collect();
        let entries = ledger.entries_where(|ns, seg| {
            let Some((ns_id, manifest)) = manifests.get(ns) else {
                return false;
            };
            match &touched {
                None => true,
                Some(keys) => {
                    let home = manifest.segment_home(ns_id, &kosha_core::SegmentId(seg.into()));
                    keys.touches(&format!("{}/{seg}", home.0))
                }
            }
        });
        let mut by_ns: HashMap<&str, Vec<&(crate::warm::LedgerKey, crate::warm::LedgerEntry)>> =
            HashMap::new();
        for entry in &entries {
            by_ns.entry(entry.0 .0.as_str()).or_default().push(entry);
        }
        let mut updates = Vec::with_capacity(entries.len());
        for (ns_name, items) in by_ns {
            let (ns, manifest) = &manifests[ns_name];
            let mut segs: Vec<String> = items.iter().map(|((_, seg, _), _)| seg.clone()).collect();
            segs.sort_unstable();
            segs.dedup();
            done.segments_measured += segs.len();
            let resident = self.resident_class_bytes(ns, manifest, &segs);
            for ((n, seg, class), seen) in items {
                let on_disk = resident.get(&(seg.clone(), *class)).copied().unwrap_or(0);
                updates.push(((n.clone(), seg.clone(), *class), *seen, on_disk));
            }
        }
        done.released = ledger.clamp(&updates);
        cursor.cursor = generation;
        if done.full {
            cursor.last_full = Some(now);
        }
        if done.released > 0 {
            println!(
                "warmup: disk cache evictions released {:.1} MB of warm budget \
                 ({} segment(s) re-measured{}, {} entries left)",
                done.released as f64 / 1048576.0,
                done.segments_measured,
                if done.full { ", full" } else { "" },
                ledger.len()
            );
        }
        done
    }

    /// Open `only` (every manifest segment when `None`) into the
    /// searcher's segment cache ([`kosha_query::Searcher::warm_segments`]),
    /// skipping segments still backing off from a failed open, recording
    /// new failures with backoff and clearing them on success. Counts go
    /// to `summary`; a real failure logs one line, with its next attempt.
    pub(crate) fn warm_segment_cache(
        &self,
        ns: &NamespaceId,
        manifest: &kosha_core::Manifest,
        load_vectors: bool,
        only: Option<&HashSet<String>>,
        summary: &mut crate::warm::NamespaceSummary,
    ) -> Result<(), KoshaError> {
        let failures = &self.warming.failures;
        let now = Instant::now();
        let backed_off_start = summary.backed_off_segments;
        let mut try_now: HashSet<String> = HashSet::new();
        for entry in &manifest.segments {
            let seg = &entry.segment_id.0;
            if only.is_some_and(|only| !only.contains(seg)) {
                continue;
            }
            if failures.backing_off(&ns.0, seg, now) {
                // A search opened it since (its own hydration repaired
                // the local copy): no longer failing.
                if self.searcher.cached_segment_reader(&ns.0, seg).is_some() {
                    failures.record_success(&ns.0, seg);
                } else {
                    summary.backed_off_segments += 1;
                }
            } else {
                try_now.insert(seg.clone());
            }
        }
        let backed_off_before = summary.backed_off_segments - backed_off_start;
        if try_now.is_empty() {
            crate::instr_obs::record_warm_segments(0, 0, 0, 0, 0, backed_off_before);
            return Ok(());
        }
        let outcome = self
            .searcher
            .warm_segments(ns, manifest, load_vectors, Some(&try_now))?;
        crate::instr_obs::record_warm_segments(
            outcome.opened,
            outcome.already_cached,
            outcome.bytes,
            outcome.incomplete.len(),
            outcome.failed.len() + outcome.unreadable.len(),
            backed_off_before,
        );
        let not_ok: HashSet<&str> = outcome
            .incomplete
            .iter()
            .chain(&outcome.failed)
            .chain(&outcome.unreadable)
            .map(|(seg, _)| seg.as_str())
            .collect();
        for seg in &try_now {
            if !not_ok.contains(seg.as_str()) {
                failures.record_success(&ns.0, seg);
            }
        }
        summary.incomplete_segments += outcome.incomplete.len();
        summary.failed_segments += outcome.failed.len() + outcome.unreadable.len();
        for (seg, error) in &outcome.failed {
            let (count, wait) = failures.record_failure(&ns.0, seg, now);
            eprintln!(
                "warn: warmup: segment {}/{seg} failed to open (local copy complete, data \
                 corrupt): {error}; next attempt in {}s (failure #{count})",
                ns.0,
                wait.as_secs()
            );
        }
        for (seg, error) in &outcome.unreadable {
            let (count, wait) = failures.record_failure(&ns.0, seg, now);
            eprintln!(
                "warn: warmup: segment {}/{seg} failed to open (I/O error): {error}; next \
                 attempt in {}s (failure #{count})",
                ns.0,
                wait.as_secs()
            );
        }
        Ok(())
    }

    /// Plan and run one warm pass over `specs` within `available` bytes.
    ///
    /// Batches are small (8 segments, 2 for doc stores and vector indexes)
    /// and each holds a hydration permit only for itself, so live queries
    /// interleave with warming instead of queueing behind a whole namespace
    /// — the lesson of the original warmup's phase 2.
    pub(crate) fn run_warm_pass(
        &self,
        storage: &dyn WarmStorage,
        trigger: &str,
        specs: Vec<WarmSpec>,
        available: Option<u64>,
    ) -> WarmReport {
        self.run_warm_pass_masked(storage, trigger, specs, available, [true, true, true, true])
    }

    /// [`Self::run_warm_pass`] restricted to the file classes enabled in
    /// `class_mask` (`[Scoring, Postings, DocStore, Vectors]`). Used by
    /// two-stage boot warming so Stage 1 (`Scoring` only) unblocks `/readyz`
    /// quickly and Stage 2 (`Postings`, `DocStore`, `Vectors`) runs in the
    /// background after the pod is ready.
    pub(crate) fn run_warm_pass_masked(
        &self,
        storage: &dyn WarmStorage,
        trigger: &str,
        specs: Vec<WarmSpec>,
        available: Option<u64>,
        class_mask: [bool; 4],
    ) -> WarmReport {
        let started = Instant::now();
        let _purpose = crate::instr_obs::s3_purpose_if_unset(crate::instr_obs::S3Purpose::Warm);
        let _instr_caller = kosha_cache::instr::caller(kosha_cache::instr::Caller::Warmer);
        let mut report = WarmReport::new(trigger, self.warming.cfg.budget_bytes, available);
        let mut candidates = Vec::new();
        let mut manifests: HashMap<String, Arc<kosha_core::Manifest>> = HashMap::new();
        // Namespaces offered whole (not a re-warm's subset): when every
        // segment's scaffolding lands, the search path's hydration verdict
        // can be recorded, as the static warmup did.
        let mut whole: HashSet<String> = HashSet::new();
        // `footer.json` downloads per namespace, reported after the plan.
        let mut footer_fetches: Vec<(String, u64, u64)> = Vec::new();
        // A sharded namespace (#207) holds its segments in its shards,
        // ordinary namespaces nested under its prefix: warm each of them.
        let specs: Vec<WarmSpec> = specs
            .into_iter()
            .flat_map(|spec| match self.indexer.shard_count(&spec.ns) {
                None => vec![spec],
                Some(shards) => kosha_core::sharding::shard_namespaces(&spec.ns, shards)
                    .into_iter()
                    .enumerate()
                    .map(|(index, shard)| WarmSpec {
                        ns: shard,
                        source: spec.source,
                        // Merged-view ids (`_shard-XXXX/{id}`) back to the
                        // shard's own segment ids.
                        only: spec.only.as_ref().map(|only| {
                            only.iter()
                                .filter_map(|id| {
                                    kosha_core::sharding::split_merged_segment_id(
                                        &kosha_core::SegmentId(id.clone()),
                                    )
                                    .filter(|(i, _)| *i as usize == index)
                                    .map(|(_, local)| local.0)
                                })
                                .collect()
                        }),
                    })
                    .collect(),
            })
            .collect();
        for spec in specs {
            let Some(mut manifest) = self.indexer.manifest_shared(&spec.ns) else {
                report
                    .errors
                    .push(format!("namespace '{}' not found; skipped", spec.ns.0));
                continue;
            };
            if manifest.segments.is_empty() {
                continue;
            }
            // Plan from footers (`warm_fetches`). A query pod's manifest
            // comes without them (#241) until a search caches them, so a
            // boot pass loads them first: the footer phase every first
            // search runs anyway, one `footer.json` per segment.
            let (files, bytes) = storage.fetch_footers(&spec.ns, &manifest);
            if files > 0 {
                footer_fetches.push((spec.ns.0.clone(), files, bytes));
            }
            if !self.remember_local_footers(&spec.ns, &manifest).is_empty() {
                if let Some(with_footers) = self.indexer.manifest_shared(&spec.ns) {
                    manifest = with_footers;
                }
            }
            let segments: Vec<String> = manifest
                .segments
                .iter()
                .map(|e| e.segment_id.0.clone())
                .filter(|s| spec.only.as_ref().is_none_or(|only| only.contains(s)))
                .collect();
            let ranged_dict = self.warm_ranged_dict();
            let sizes = match storage.list_objects(&spec.ns, &manifest, &segments) {
                Ok(objects) => warm_class_sizes_for_mode(objects, &manifest, ranged_dict),
                Err(e) => {
                    report.errors.push(format!("{e}; '{}' skipped", spec.ns.0));
                    continue;
                }
            };
            let rates = self.warming.tracker.namespace(&spec.ns.0);
            let mut classes = self.warm_classes(spec.source, rates.as_ref());
            for (enabled, allowed) in classes.iter_mut().zip(class_mask) {
                *enabled &= allowed;
            }
            candidates.push(Candidate {
                namespace: spec.ns.0.clone(),
                source: spec.source,
                classes,
                segments,
                sizes,
                rates,
            });
            if spec.only.is_none() {
                whole.insert(spec.ns.0.clone());
            }
            manifests.insert(spec.ns.0, manifest);
        }

        let plan = crate::warm::plan(&candidates, available);
        report.add_plan(&plan);
        for (ns_name, files, bytes) in footer_fetches {
            report.fetched_files += files;
            report.fetched_bytes += bytes;
            let s = report.summary_mut(&ns_name);
            s.fetched_files += files;
            s.fetched_bytes += bytes;
        }

        // Namespaces whose vector indexes or scoring scaffolding this pass warmed.
        let mut vector_namespaces: Vec<&str> = Vec::new();
        let mut scoring_namespaces: Vec<&str> = Vec::new();
        let mut scaffolded: HashMap<&str, usize> = HashMap::new();
        let mut i = 0;
        while i < plan.warm.len() {
            let first: &PlanItem = &plan.warm[i];
            let mut segments = Vec::new();
            let mut j = i;
            while j < plan.warm.len()
                && plan.warm[j].namespace == first.namespace
                && plan.warm[j].class == first.class
                && segments.len() < first.class.batch_len()
            {
                segments.push(plan.warm[j].segment.clone());
                j += 1;
            }
            let ns = NamespaceId(first.namespace.clone());
            let o = storage.warm_batch(&ns, &manifests[&first.namespace], first.class, &segments);
            if first.class == FileClass::Scoring {
                *scaffolded.entry(first.namespace.as_str()).or_insert(0) += segments.len();
                if o.missing > 0 {
                    whole.remove(&first.namespace);
                }
                if !scoring_namespaces.contains(&first.namespace.as_str()) {
                    scoring_namespaces.push(&first.namespace);
                }
            }
            report.fetched_files += o.files;
            report.fetched_bytes += o.bytes;
            let s = report.summary_mut(&first.namespace);
            s.fetched_files += o.files;
            s.fetched_bytes += o.bytes;
            s.missing += o.missing;
            if first.class == FileClass::Vectors
                && !vector_namespaces.contains(&first.namespace.as_str())
            {
                vector_namespaces.push(&first.namespace);
            }
            i = j;
        }
        // Charge what is resident now, never more than planned: a file
        // the batch could not fetch is not warm and must not hold budget.
        let mut non_pinned_warm: Vec<PlanItem> = plan
            .warm
            .iter()
            .filter(|item| item.source != Source::Pinned)
            .cloned()
            .collect();
        let mut by_ns: HashMap<String, Vec<String>> = HashMap::new();
        for item in &non_pinned_warm {
            by_ns
                .entry(item.namespace.clone())
                .or_default()
                .push(item.segment.clone());
        }
        let resident: HashMap<String, HashMap<(String, FileClass), u64>> = by_ns
            .into_iter()
            .map(|(ns_name, mut segs)| {
                segs.sort_unstable();
                segs.dedup();
                let ns = NamespaceId(ns_name.clone());
                let sizes = self.resident_class_bytes(&ns, &manifests[&ns_name], &segs);
                (ns_name, sizes)
            })
            .collect();
        for item in &mut non_pinned_warm {
            let on_disk = resident
                .get(item.namespace.as_str())
                .and_then(|sizes| sizes.get(&(item.segment.clone(), item.class)))
                .copied()
                .unwrap_or(0);
            item.bytes = item.bytes.min(on_disk);
        }
        drop(resident);
        self.warming.ledger.charge(&non_pinned_warm);

        // For pinned namespaces (#808), also fetch filter/doc_vector/sort_key
        // extras, hold cache pins so disk LRU never evicts them, and record
        // full hydration verdicts.
        for c in &candidates {
            if c.source != Source::Pinned {
                continue;
            }
            let ns = NamespaceId(c.namespace.clone());
            let Some(manifest) = manifests.get(&c.namespace) else {
                continue;
            };
            let extra = storage.warm_pinned_extras(&ns, manifest, &c.segments);
            report.fetched_files += extra.files;
            report.fetched_bytes += extra.bytes;
            let s = report.summary_mut(&c.namespace);
            s.fetched_files += extra.files;
            s.fetched_bytes += extra.bytes;
            s.missing += extra.missing;
            crate::pinning::hold_cache_pins(self, &ns);
            if s.missing == 0 {
                self.record_pinned_hydration_verdict(&ns, manifest);
            }
        }

        // Mirror the search path's verdict caching for a namespace whose
        // whole scaffolding is now local. The probe query is unfiltered and
        // non-kNN, so the recorded verdict covers neither `filters.bin` nor
        // `vector.idx` (see `HydrationVerdict`): a later filtered or kNN
        // query still checks its own files.
        for ns_name in &whole {
            let manifest = &manifests[ns_name];
            if scaffolded.get(ns_name.as_str()).copied() == Some(manifest.segments.len()) {
                self.completed_hydrations
                    .lock()
                    .unwrap()
                    .entry((ns_name.clone(), manifest.version))
                    .or_default()
                    .merge(None, None);
            }
        }

        // Open segments into the searcher's live segment cache so the first
        // wave of queries does not pay every first-touch `open_segment` or
        // cold `inverted.idx` decompress itself. Namespaces whose vector
        // indexes were warmed open with `load_vectors = true`; lexical-only
        // namespaces open with `load_vectors = false` (matching the exact
        // cache key BM25 scoring and `cached_posting_term_spans` read).
        //
        // Only the segments this pass covered (a re-warm's new ones, the
        // whole manifest otherwise): before, every re-warm opened the full
        // manifest, retrying each partial old segment on every tick.
        if self.warmup_hydrate_segment_cache {
            let pass_segments = |ns_name: &str| -> HashSet<String> {
                candidates
                    .iter()
                    .find(|c| c.namespace == ns_name)
                    .map(|c| c.segments.iter().cloned().collect())
                    .unwrap_or_default()
            };
            for ns_name in &vector_namespaces {
                let ns = NamespaceId((*ns_name).to_string());
                let only = pass_segments(ns_name);
                let mut counts = crate::warm::NamespaceSummary::default();
                if let Err(e) = self.warm_segment_cache(
                    &ns,
                    &manifests[*ns_name],
                    true,
                    Some(&only),
                    &mut counts,
                ) {
                    report.errors.push(format!(
                        "'{ns_name}' segment cache warm failed: {e} (first kNN queries cold-open)"
                    ));
                }
                report.summary_mut(ns_name).add_segment_cache(&counts);
            }
            for ns_name in scoring_namespaces {
                if vector_namespaces.contains(&ns_name) {
                    continue;
                }
                let ns = NamespaceId(ns_name.to_string());
                let only = pass_segments(ns_name);
                let mut counts = crate::warm::NamespaceSummary::default();
                if let Err(e) = self.warm_segment_cache(
                    &ns,
                    &manifests[ns_name],
                    false,
                    Some(&only),
                    &mut counts,
                ) {
                    report.errors.push(format!(
                        "'{ns_name}' segment cache warm failed: {e} (first lexical queries cold-open)"
                    ));
                }
                report.summary_mut(ns_name).add_segment_cache(&counts);
            }
        }
        report.duration_ms = started.elapsed().as_millis() as u64;
        crate::instr_obs::record_warm_pass(&report);
        report.log();
        report
    }

    /// Load the persisted warm set (when enabled), refresh manifests for every
    /// hot/explicit/pinned namespace, and record `observed` + `boot_namespaces`.
    #[cfg_attr(not(feature = "s3"), allow(dead_code))]
    fn prepare_boot_specs(&self, storage: &dyn WarmStorage) -> (Vec<WarmSpec>, Vec<String>) {
        let mut load_error = None;
        if self.warming.cfg.usage {
            match storage.load_warm_set(&self.warming.cfg.role) {
                Ok(Some(set)) => {
                    println!(
                        "warmup: loaded warm set for role '{}': {} namespace(s)",
                        self.warming.cfg.role,
                        set.namespaces.len()
                    );
                    self.warming.tracker.seed(&set);
                    let mut p = self.warming.persist.lock().unwrap();
                    p.loaded_namespaces = Some(set.namespaces.len());
                    p.loaded_written_at_unix_ms = Some(set.written_at_unix_ms);
                }
                Ok(None) => println!(
                    "warmup: no persisted warm set for role '{}' yet",
                    self.warming.cfg.role
                ),
                Err(e) => load_error = Some(format!("warm set not loaded: {e}")),
            }
        }
        let mut errors: Vec<String> = load_error.into_iter().collect();
        let mut specs = Vec::new();
        for (ns, source) in self.hot_specs() {
            // A query pod may not hold this namespace's manifest yet.
            if let Err(e) = self.refresh_query_namespace(&ns, false) {
                errors.push(format!("'{}' manifest refresh failed: {e}; skipped", ns.0));
                continue;
            }
            if let Some(manifest) = self.indexer.manifest_shared(&ns) {
                self.warming
                    .observed
                    .lock()
                    .unwrap()
                    .insert(ns.0.clone(), manifest);
            }
            specs.push(WarmSpec {
                ns,
                source,
                only: None,
            });
        }
        *self.warming.boot_namespaces.lock().unwrap() =
            specs.iter().map(|s| s.ns.0.clone()).collect();
        (specs, errors)
    }

    /// Single-pass boot warm-up (every enabled class before `/readyz`): used
    /// when `KOSHA_WARMUP_BACKGROUND_DEEP=off` and by unit tests exercising the
    /// synchronous pass.
    #[cfg_attr(not(feature = "s3"), allow(dead_code))]
    pub(crate) fn run_boot_warmup(&self, storage: &dyn WarmStorage) -> WarmReport {
        let (specs, mut errors) = self.prepare_boot_specs(storage);
        let budget = self.warming.cfg.budget_bytes;
        let mut report = self.run_warm_pass(storage, "boot", specs, budget);
        for e in &errors {
            eprintln!("warn: warmup[boot]: {e}");
        }
        errors.append(&mut report.errors);
        report.errors = errors;
        *self.warming.boot.lock().unwrap() = Some(report.clone());
        report
    }

    /// Stage 1 of two-stage boot warm-up: warms only `FileClass::Scoring`
    /// (`footer.json`, `doc_store.offsets`, `inverted.prefix` / legacy
    /// `inverted.idx`) before `/readyz` flips Ready, returning the boot specs
    /// for Stage 2 ([`Self::run_boot_deep_warmup`]).
    #[cfg_attr(not(feature = "s3"), allow(dead_code))]
    pub(crate) fn run_boot_warmup_scoring(
        &self,
        storage: &dyn WarmStorage,
    ) -> (WarmReport, Vec<WarmSpec>) {
        let (specs, mut errors) = self.prepare_boot_specs(storage);
        let budget = self.warming.cfg.budget_bytes;
        let mut report = self.run_warm_pass_masked(
            storage,
            "boot",
            specs.clone(),
            budget,
            [true, false, false, false],
        );
        for e in &errors {
            eprintln!("warn: warmup[boot]: {e}");
        }
        errors.append(&mut report.errors);
        report.errors = errors;
        *self.warming.boot.lock().unwrap() = Some(report.clone());
        (report, specs)
    }

    /// Stage 2 of two-stage boot warm-up (runs asynchronously after `/readyz`
    /// is Ready): warms `Postings` (whole `inverted.idx` + `postings-*.bin`),
    /// `DocStore` (`doc_store.bin`), and `Vectors` within the remaining byte
    /// budget, releasing the hydration permit between batches so live searches
    /// interleave smoothly.
    #[cfg_attr(not(feature = "s3"), allow(dead_code))]
    pub(crate) fn run_boot_deep_warmup(
        &self,
        storage: &dyn WarmStorage,
        specs: Vec<WarmSpec>,
    ) -> Option<WarmReport> {
        if specs.is_empty() || !self.warmup_posting_blobs {
            return None;
        }
        self.reconcile_warm_ledger();
        let available = self
            .warming
            .cfg
            .budget_bytes
            .map(|b| b.saturating_sub(self.warming.ledger.total()));
        if available == Some(0) {
            return None;
        }
        let report = self.run_warm_pass_masked(
            storage,
            "boot_deep",
            specs,
            available,
            [false, true, true, true],
        );
        *self.warming.deep_boot.lock().unwrap() = Some(report.clone());
        Some(report)
    }

    /// One re-warm poll (query pods). For every hot namespace whose
    /// control-plane manifest is ahead of the local one — the cheap
    /// `manifest_version` check — install the new manifest and warm the
    /// segments it added (a flush's new segment, a compaction's output)
    /// before a user query has to. Removed segments give their warm bytes
    /// back to the budget. Never touches readiness.
    pub(crate) fn run_rewarm_tick(&self, storage: &dyn WarmStorage) -> Option<WarmReport> {
        if self.ingest_host.is_none() || !self.is_ready() {
            return None;
        }
        let mut specs = Vec::new();
        let mut summaries = Vec::new();
        let mut newly_ready_pinned: Vec<(NamespaceId, u64)> = Vec::new();
        let hot = self.hot_specs();
        if self.pinned_pool {
            // Release any previously pinned namespace that was unpinned,
            // deleted, or reassigned to another pod under rendezvous.
            let assigned_roots: HashSet<&str> = hot.iter().map(|(ns, _)| ns.0.as_str()).collect();
            for held in self.pinning.locally_pinned_namespaces() {
                if !assigned_roots.contains(held.as_str()) {
                    crate::pinning::release_pinned_namespace(self, &NamespaceId(held));
                }
            }
        }
        for (ns, source) in hot {
            // Baseline: what this poller last saw, else the local manifest
            // (see `Warming::observed`).
            let observed_before = self.warming.observed.lock().unwrap().get(&ns.0).cloned();
            let local = self.indexer.manifest_shared(&ns);
            if local.is_none() && source != Source::Pinned {
                // Non-pinned namespace never loaded here: first search loads it.
                continue;
            }
            let stored = match self.controller.lock().unwrap().manifest_version(&ns) {
                Ok(Some(stored)) => stored,
                Ok(None) => continue,
                Err(e) => {
                    eprintln!("warn: warmup[rewarm]: '{}' version check failed: {e}", ns.0);
                    continue;
                }
            };
            if source == Source::Pinned {
                let already_ready = self.pinning.local_ready_version(&ns.0) == Some(stored)
                    && observed_before.as_ref().is_some_and(|m| {
                        m.version >= stored
                            && m.schema.as_ref().is_some_and(|s| s.pinning.is_some())
                    });
                if already_ready {
                    crate::pinning::hold_cache_pins(self, &ns);
                    let _ = self.controller.lock().unwrap().upsert_pinned_replica_state(
                        &kosha_core::PinnedReplicaState {
                            namespace: ns.0.clone(),
                            member_id: self.pinning.config.member_id.clone(),
                            ready: true,
                            manifest_version: stored,
                            qps: self.pinning.qps.qps(&ns.0),
                            updated_at_ms: crate::pinning::unix_now_ms(),
                        },
                    );
                    continue;
                }
                if local.as_ref().is_none_or(|m| m.version < stored) {
                    if let Err(e) = self.refresh_query_namespace(&ns, false) {
                        eprintln!(
                            "warn: warmup[rewarm]: '{}' manifest refresh failed: {e}",
                            ns.0
                        );
                        continue;
                    }
                }
                let Some(after) = self.indexer.manifest_shared(&ns) else {
                    continue;
                };
                self.warming
                    .observed
                    .lock()
                    .unwrap()
                    .insert(ns.0.clone(), after.clone());
                if let Some(before) = &observed_before {
                    self.queue_summary_delta(&mut summaries, &ns, before, &after);
                }
                let only = observed_before.as_ref().and_then(|before| {
                    let was_pinned = before.schema.as_ref().is_some_and(|s| s.pinning.is_some());
                    if !was_pinned || self.pinning.local_ready_version(&ns.0).is_none() {
                        return None;
                    }
                    let old: HashSet<&str> = before
                        .segments
                        .iter()
                        .map(|e| e.segment_id.0.as_str())
                        .collect();
                    let added: HashSet<String> = after
                        .segments
                        .iter()
                        .map(|e| e.segment_id.0.clone())
                        .filter(|s| !old.contains(s.as_str()))
                        .collect();
                    Some(added)
                });
                crate::pinning::hold_cache_pins(self, &ns);
                newly_ready_pinned.push((ns.clone(), after.version));
                if only.as_ref().is_none_or(|set| !set.is_empty()) {
                    specs.push(WarmSpec {
                        ns,
                        source: Source::Pinned,
                        only,
                    });
                }
                continue;
            }
            let Some(local) = local else {
                continue;
            };
            let before = observed_before.clone().unwrap_or_else(|| local.clone());
            if local.version < stored {
                if let Err(e) = self.refresh_query_namespace(&ns, false) {
                    eprintln!(
                        "warn: warmup[rewarm]: '{}' manifest refresh failed: {e}",
                        ns.0
                    );
                    continue;
                }
            }
            let Some(after) = self.indexer.manifest_shared(&ns) else {
                continue;
            };
            self.warming
                .observed
                .lock()
                .unwrap()
                .insert(ns.0.clone(), after.clone());
            if after.version <= before.version {
                continue;
            }
            self.queue_summary_delta(&mut summaries, &ns, &before, &after);
            let old: HashSet<&str> = before
                .segments
                .iter()
                .map(|e| e.segment_id.0.as_str())
                .collect();
            let live: HashSet<String> = after
                .segments
                .iter()
                .map(|e| e.segment_id.0.clone())
                .collect();
            self.warming.ledger.retain_segments(&ns.0, &live);
            self.warming.failures.retain_segments(&ns.0, &live);
            self.warming.tracker.retain_segments(&ns.0, &live);
            let added: HashSet<String> = live
                .iter()
                .filter(|s| !old.contains(s.as_str()))
                .cloned()
                .collect();
            println!(
                "warmup[rewarm]: '{}' manifest {} -> {}: {} new segment(s)",
                ns.0,
                before.version,
                after.version,
                added.len()
            );
            if !added.is_empty() {
                specs.push(WarmSpec {
                    ns,
                    source,
                    only: Some(added),
                });
            }
        }
        if specs.is_empty() {
            for (ns, version) in newly_ready_pinned {
                self.pinning.mark_local_ready(&ns.0, version);
                let _ = self.controller.lock().unwrap().upsert_pinned_replica_state(
                    &kosha_core::PinnedReplicaState {
                        namespace: ns.0.clone(),
                        member_id: self.pinning.config.member_id.clone(),
                        ready: true,
                        manifest_version: version,
                        qps: self.pinning.qps.qps(&ns.0),
                        updated_at_ms: crate::pinning::unix_now_ms(),
                    },
                );
            }
            // A delete-only publication has no new scoring files.
            self.precompute_summaries(summaries);
            return None;
        }
        self.reconcile_warm_ledger();
        let available = self
            .warming
            .cfg
            .budget_bytes
            .map(|b| b.saturating_sub(self.warming.ledger.total()));
        let report = self.run_warm_pass(storage, "rewarm", specs, available);
        for (ns, version) in newly_ready_pinned {
            let missing = report
                .namespaces
                .iter()
                .find(|s| s.namespace == ns.0)
                .map_or(0, |summary| summary.missing);
            if missing == 0 {
                self.pinning.mark_local_ready(&ns.0, version);
                let _ = self.controller.lock().unwrap().upsert_pinned_replica_state(
                    &kosha_core::PinnedReplicaState {
                        namespace: ns.0.clone(),
                        member_id: self.pinning.config.member_id.clone(),
                        ready: true,
                        manifest_version: version,
                        qps: self.pinning.qps.qps(&ns.0),
                        updated_at_ms: crate::pinning::unix_now_ms(),
                    },
                );
            }
        }
        self.precompute_summaries(summaries);
        let mut kept = self.warming.rewarms.lock().unwrap();
        kept.push_back(report.clone());
        while kept.len() > REWARM_REPORTS_KEPT {
            kept.pop_front();
        }
        Some(report)
    }

    fn queue_summary_delta(
        &self,
        pending: &mut Vec<(NamespaceId, kosha_core::Manifest)>,
        ns: &NamespaceId,
        before: &kosha_core::Manifest,
        after: &kosha_core::Manifest,
    ) {
        if after.version <= before.version || self.searcher.aggregation_warm_query(ns).is_none() {
            return;
        }
        let old: HashSet<_> = before.segments.iter().map(|e| &e.segment_id).collect();
        let mut delta = kosha_core::Manifest {
            version: after.version,
            schema: after.schema.clone(),
            reindex_pending: after.reindex_pending.clone(),
            branch: after.branch.clone(),
            ..Default::default()
        };
        for entry in &after.segments {
            let id = &entry.segment_id;
            if old.contains(id)
                && before.deletion_vectors.get(id) == after.deletion_vectors.get(id)
                && before.tombstones.get(id) == after.tombstones.get(id)
            {
                continue;
            }
            delta.segments.push(entry.clone());
            if let Some(footer) = after.segment_footer_arc(id) {
                delta.segment_footers.insert(id.clone(), footer);
            }
            if let Some(crc) = after.footer_crc32.get(id) {
                delta.footer_crc32.insert(id.clone(), *crc);
            }
            if let Some(dead) = after.tombstones.get(id) {
                delta.tombstones.insert(id.clone(), dead.clone());
            }
            if let Some(vector) = after.deletion_vectors.get(id) {
                delta.deletion_vectors.insert(id.clone(), vector.clone());
            }
        }
        if !delta.segments.is_empty() {
            pending.push((ns.clone(), delta));
        }
    }

    /// Best effort, after the regular warm pass and readiness updates.
    /// Never publish the subset as a namespace result or hydration verdict.
    fn precompute_summaries(&self, pending: Vec<(NamespaceId, kosha_core::Manifest)>) {
        for (ns, delta) in pending {
            let Some(query) = self.searcher.aggregation_warm_query(&ns) else {
                continue;
            };
            if query.check_reindex_pending(&delta).is_err() {
                continue;
            }
            #[cfg(feature = "s3")]
            let mut pins = self.pin_search_footers(&ns, &delta);
            #[cfg(feature = "s3")]
            if self.s3_storage.is_some() {
                let available = self.warming.cfg.budget_bytes.map_or(u64::MAX, |limit| {
                    limit.saturating_sub(self.warming.ledger.total())
                });
                let ceiling = self.hydrate_request_max_bytes.min(256 << 20).min(available);
                let request = RequestHydration::background_with_ceiling(ceiling);
                let outcome = self.hydrate_segments_for_search(
                    &ns,
                    &delta,
                    &query,
                    &request,
                    Some((&mut pins, &delta)),
                );
                if request.fetched_bytes() > 0 {
                    let segments = delta
                        .segments
                        .iter()
                        .map(|e| e.segment_id.0.clone())
                        .collect::<Vec<_>>();
                    let items = self
                        .resident_class_bytes(&ns, &delta, &segments)
                        .into_iter()
                        .filter(|((_, class), _)| *class == FileClass::Scoring)
                        .map(|((segment, class), bytes)| PlanItem {
                            namespace: ns.0.clone(),
                            segment,
                            class,
                            bytes,
                            rate: 0.,
                            source: Source::Usage,
                        })
                        .collect::<Vec<_>>();
                    self.warming.ledger.charge(&items);
                }
                if request.is_shed() || !outcome.missing.is_empty() {
                    continue;
                }
            }
            match self.searcher.search_with_stats(&ns, &delta, &query, None) {
                Ok((_, stats)) => {
                    let a = stats.aggregations;
                    println!(
                        "warmup[rewarm]: '{}' aggregation summaries builds={} hits={} bypasses={}",
                        ns.0, a.summary_builds, a.summary_hits, a.summary_bypasses
                    );
                }
                Err(e) => eprintln!(
                    "warn: warmup[rewarm]: '{}' aggregation summaries skipped: {e}",
                    ns.0
                ),
            }
        }
    }

    /// Record a warm hint for `ns` (#770): `false` when one was already
    /// taken within the hint TTL.
    pub(crate) fn claim_warm_hint(&self, ns: &NamespaceId) -> bool {
        let ttl = self.warming.hint_ttl;
        let now = Instant::now();
        let mut hints = self.warming.hints.lock().unwrap();
        hints.retain(|_, at| now.duration_since(*at) < ttl);
        if hints.contains_key(&ns.0) {
            return false;
        }
        hints.insert(ns.0.clone(), now);
        true
    }

    /// Accept a warm hint: start a background [`Self::run_warm_hint`] for
    /// an existing namespace not hinted within the TTL, at most
    /// [`MAX_HINT_PASSES`] at a time.
    pub(crate) fn hint_cache_warm(&self, ns: &NamespaceId) -> HintOutcome {
        use std::sync::atomic::Ordering;
        // A query pod's cached manifest can outlive the namespace, so only
        // the ingest pod trusts its own.
        let exists = matches!(
            self.controller.lock().unwrap().manifest_version(ns),
            Ok(Some(_))
        ) || (self.ingest_host.is_none()
            && self.indexer.manifest_shared(ns).is_some());
        if !exists {
            return HintOutcome::NotFound;
        }
        let passes = self.warming.hint_passes.clone();
        if passes
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| {
                (n < MAX_HINT_PASSES).then_some(n + 1)
            })
            .is_err()
        {
            return HintOutcome::Busy;
        }
        if !self.claim_warm_hint(ns) {
            passes.fetch_sub(1, Ordering::SeqCst);
            return HintOutcome::AlreadyHinted;
        }
        let Some(state) = self.self_ref.upgrade() else {
            passes.fetch_sub(1, Ordering::SeqCst);
            return HintOutcome::Busy;
        };
        let ns = ns.clone();
        let release = passes.clone();
        if let Err(e) = std::thread::Builder::new()
            .name("kosha-warm-hint".into())
            .spawn(move || {
                state.run_warm_hint(&*state, &ns);
                release.fetch_sub(1, Ordering::SeqCst);
            })
        {
            passes.fetch_sub(1, Ordering::SeqCst);
            eprintln!("warn: warmup[hint]: could not start: {e}");
        }
        HintOutcome::Accepted
    }

    /// One hinted namespace's warm pass: the boot pass's plan for a single
    /// namespace, within what is left of the warm budget. Batches take
    /// hydration permits one at a time, so live queries interleave with it.
    pub(crate) fn run_warm_hint(&self, storage: &dyn WarmStorage, ns: &NamespaceId) -> WarmReport {
        // A sharded namespace's segments live in its shards.
        let refresh = |n: &NamespaceId| {
            if self.ingest_host.is_some() {
                if let Err(e) = self.refresh_query_namespace(n, false) {
                    eprintln!("warn: warmup[hint]: '{}' manifest refresh failed: {e}", n.0);
                }
            }
        };
        refresh(ns);
        let mut scope = vec![ns.clone()];
        if let Some(shards) = self.indexer.shard_count(ns) {
            for shard in kosha_core::sharding::shard_namespaces(ns, shards) {
                refresh(&shard);
                scope.push(shard);
            }
        }
        // Segments a compaction replaced give their bytes back; the pass
        // re-plans (and re-charges) the live ones, so only other
        // namespaces' bytes count against it.
        for n in &scope {
            if let Some(manifest) = self.indexer.manifest_shared(n) {
                let live = manifest
                    .segments
                    .iter()
                    .map(|e| e.segment_id.0.clone())
                    .collect();
                self.warming.failures.retain_segments(&n.0, &live);
                self.warming.ledger.retain_segments(&n.0, &live);
            }
        }
        self.reconcile_warm_ledger();
        let available = self
            .warming
            .cfg
            .budget_bytes
            .map(|b| b.saturating_sub(self.warming.ledger.total_excluding(&scope)));
        let spec = WarmSpec {
            ns: ns.clone(),
            source: Source::Explicit,
            only: None,
        };
        let report = self.run_warm_pass(storage, "hint", vec![spec], available);
        let mut kept = self.warming.rewarms.lock().unwrap();
        kept.push_back(report.clone());
        while kept.len() > REWARM_REPORTS_KEPT {
            kept.pop_front();
        }
        report
    }

    /// Write the role's warm set. Skipped while nothing is hot, so a pod
    /// that has not served traffic yet never overwrites a useful set with
    /// an empty one. Returns the namespaces written.
    pub(crate) fn persist_warm_set(&self, storage: &dyn WarmStorage) -> Result<usize, String> {
        let set = self
            .warming
            .tracker
            .warm_set(&self.warming.cfg.role, &self.warming.cfg.limits);
        if set.namespaces.is_empty() {
            return Ok(0);
        }
        let result = storage.store_warm_set(&self.warming.cfg.role, &set);
        let mut p = self.warming.persist.lock().unwrap();
        match result {
            Ok(()) => {
                p.last_written_unix_ms = Some(set.written_at_unix_ms);
                p.last_written_namespaces = set.namespaces.len();
                p.last_error = None;
                Ok(set.namespaces.len())
            }
            Err(e) => {
                p.last_error = Some(e.clone());
                Err(e)
            }
        }
    }

    /// Start the re-warm poller on a query pod (`KOSHA_INGEST_HOST` set):
    /// ingest pods write the segments themselves, so they are local there.
    pub(crate) fn spawn_rewarmer(self: &Arc<Self>) {
        if self.ingest_host.is_none() {
            return;
        }
        let Some(interval) = self.warming.cfg.rewarm_interval else {
            println!("warmup: re-warm on manifest change disabled (KOSHA_REWARM_INTERVAL_MS=0)");
            return;
        };
        let weak = Arc::downgrade(self);
        std::thread::Builder::new()
            .name("kosha-rewarm".into())
            .spawn(move || loop {
                std::thread::sleep(interval);
                let Some(state) = weak.upgrade() else { return };
                state.run_rewarm_tick(&*state);
            })
            .expect("failed to spawn re-warm thread");
    }

    /// Start the thread that persists the warm set every
    /// `KOSHA_WARMSET_PERSIST_SECS`.
    pub(crate) fn spawn_warm_set_persister(self: &Arc<Self>) {
        if !self.warming.cfg.usage {
            return;
        }
        let Some(interval) = self.warming.cfg.persist_interval else {
            return;
        };
        let weak = Arc::downgrade(self);
        std::thread::Builder::new()
            .name("kosha-warmset".into())
            .spawn(move || loop {
                std::thread::sleep(interval);
                let Some(state) = weak.upgrade() else { return };
                if let Err(e) = state.persist_warm_set(&*state) {
                    eprintln!("warn: warm set not persisted: {e}");
                }
            })
            .expect("failed to spawn warm-set persistence thread");
    }

    /// `GET /v1/admin/warmup-status`. Reports the ledger as the last pass
    /// left it: re-measuring here would list directories on every poll.
    pub(crate) fn warmup_status_json(&self) -> serde_json::Value {
        let w = &self.warming;
        let warm_bytes = w.ledger.total();
        let namespaces: Vec<serde_json::Value> = w
            .tracker
            .namespaces()
            .into_iter()
            .take(50)
            .map(|n| {
                serde_json::json!({
                    "namespace": n.namespace,
                    "score": n.score(),
                    "hits": n.hits,
                    "bytes_fetched": n.bytes,
                    "segments_tracked": n.segments.len(),
                })
            })
            .collect();
        serde_json::json!({
            "ready": self.is_ready(),
            "config": {
                "explicit_namespaces": self.warmup_namespaces,
                "budget_bytes": w.cfg.budget_bytes,
                "usage": w.cfg.usage,
                "role": w.cfg.role,
                "warm_set_limits": w.cfg.limits,
                "persist_interval_secs": w.cfg.persist_interval.map(|d| d.as_secs()),
                "rewarm_interval_ms": w.cfg.rewarm_interval.map(|d| d.as_millis() as u64),
                "posting_blobs": self.warmup_posting_blobs,
                "background_deep": w.cfg.background_deep,
                "hydrate_segment_cache": self.warmup_hydrate_segment_cache,
                "access_half_life_secs": w.tracker.config().half_life.as_secs(),
                "access_max_segments": w.tracker.config().max_segments,
            },
            "boot_namespaces": *w.boot_namespaces.lock().unwrap(),
            "warm_bytes": warm_bytes,
            "warm_items": w.ledger.len(),
            "warm_open_failures_tracked": w.failures.len(),
            "budget_remaining_bytes": w.cfg.budget_bytes.map(|b| b.saturating_sub(warm_bytes)),
            "access": {
                "tracked_segments": w.tracker.tracked_segments(),
                "namespaces": namespaces,
            },
            "warm_set": *w.persist.lock().unwrap(),
            "boot": *w.boot.lock().unwrap(),
            "deep_boot": *w.deep_boot.lock().unwrap(),
            "rewarms": w.rewarms.lock().unwrap().iter().collect::<Vec<_>>(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listing_groups_into_segment_classes() {
        let sizes = group_class_sizes(vec![
            ("s1/inverted.idx".to_string(), 10),
            ("s1/footer.json".to_string(), 1),
            ("s1/postings-00.bin".to_string(), 5),
            ("s1/postings-01.bin".to_string(), 7),
            ("s1/doc_store.bin".to_string(), 100),
            ("s1/_COMMIT".to_string(), 3),
            ("s2/vector.idx".to_string(), 50),
            ("s2/vector.offsets".to_string(), 2),
            ("s2/deeper/x.bin".to_string(), 99),
            ("stray".to_string(), 1),
        ]);
        assert_eq!(sizes[&("s1".into(), FileClass::Scoring)], 11);
        assert_eq!(sizes[&("s1".into(), FileClass::Postings)], 12);
        assert_eq!(sizes[&("s1".into(), FileClass::DocStore)], 100);
        assert_eq!(sizes[&("s2".into(), FileClass::Vectors)], 52);
        assert_eq!(sizes.len(), 4);
    }

    #[test]
    fn blocked_dict_ranged_mode_classifies_inverted_idx_as_postings() {
        let make_footer = |id: &str, inverted_prefix_index: bool| kosha_core::Footer {
            segment_id: kosha_core::SegmentId(id.into()),
            doc_count: 10,
            total_field_length: 70,
            avg_field_length: 7.0,
            bm25_params: kosha_core::Bm25Params::default(),
            created_at: "2026-12-06T00:00:00Z".into(),
            filter_blooms: None,
            term_bloom: None,
            format_version: 2,
            text_filter_ignore_above: None,
            doc_vectors: false,
            analysis: Default::default(),
            field_index: Default::default(),
            filter_columns: Default::default(),
            fuzzy_bloom: Default::default(),
            posting_blobs_raw: true,
            posting_blob_shards: Some(256),
            vector_fields: Default::default(),
            multi_vectors: Default::default(),
            doc_store_compression: None,
            time_bounds: None,
            inverted_prefix_index,
            unindexed_fields: Default::default(),
        };
        let mut manifest = kosha_core::Manifest::default();
        manifest.segment_footers.insert(
            kosha_core::SegmentId("seg-blocked".into()),
            Arc::new(make_footer("seg-blocked", true)),
        );
        manifest.segment_footers.insert(
            kosha_core::SegmentId("seg-legacy".into()),
            Arc::new(make_footer("seg-legacy", false)),
        );

        let objects = vec![
            ("seg-blocked/footer.json".into(), 100),
            ("seg-blocked/doc_store.offsets".into(), 700),
            ("seg-blocked/inverted.prefix".into(), 50),
            ("seg-blocked/inverted.idx".into(), 30_000),
            ("seg-blocked/postings-00.bin".into(), 5_000),
            ("seg-legacy/footer.json".into(), 100),
            ("seg-legacy/inverted.idx".into(), 20_000),
            ("seg-legacy/postings-00.bin".into(), 4_000),
        ];

        // Ranged dictionary mode: blocked `inverted.idx` moves out of Scoring
        // into Postings so boot scoring stays lean (only `inverted.prefix`).
        let ranged = warm_class_sizes_for_mode(objects.clone(), &manifest, true);
        assert_eq!(ranged[&("seg-blocked".into(), FileClass::Scoring)], 850);
        assert_eq!(ranged[&("seg-blocked".into(), FileClass::Postings)], 35_000);
        // Legacy monolithic segment still needs whole `inverted.idx` in Scoring.
        assert_eq!(ranged[&("seg-legacy".into(), FileClass::Scoring)], 20_100);
        assert_eq!(ranged[&("seg-legacy".into(), FileClass::Postings)], 4_000);

        // Whole dictionary mode: both segments keep `inverted.idx` in Scoring.
        let whole = warm_class_sizes_for_mode(objects, &manifest, false);
        assert_eq!(whole[&("seg-blocked".into(), FileClass::Scoring)], 30_850);
        assert_eq!(whole[&("seg-blocked".into(), FileClass::Postings)], 5_000);
    }

    #[test]
    fn local_objects_for_segments_ignores_dead_segments() {
        let root =
            std::env::temp_dir().join(format!("kosha-warm-active-segs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let ns = NamespaceId("acme/ns".into());
        std::fs::create_dir_all(root.join("acme/ns/seg-live")).unwrap();
        std::fs::create_dir_all(root.join("acme/ns/seg-dead-ungcd")).unwrap();
        std::fs::write(root.join("acme/ns/seg-live/footer.json"), b"1234").unwrap();
        std::fs::write(root.join("acme/ns/seg-dead-ungcd/footer.json"), b"999999").unwrap();

        let manifest = kosha_core::Manifest::default();
        let listed = local_objects_for_segments(&root, &ns, &manifest, &["seg-live".into()]);
        assert_eq!(listed, vec![("seg-live/footer.json".to_string(), 4)]);
        let _ = std::fs::remove_dir_all(&root);
    }
}
