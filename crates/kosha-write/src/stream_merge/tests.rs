//! Phase G: a streamed bulk job writes what the hydrated job writes, carries
//! deletes, uploads each output before its publish, survives read errors,
//! and leaves only orphans when it fails.

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Mutex;

use kosha_core::{Document, DocumentId, Field, FilterClause, Manifest, NamespaceId};

use super::*;
use crate::compaction::{plan_merge_group, CompactOptions, MergePlan};
use crate::layout_bulk::{BulkKind, BulkShape, BulkTrigger};
use crate::layout_compaction::LayoutPolicy;
use crate::Indexer;

fn ns() -> NamespaceId {
    NamespaceId("st".into())
}

fn root(name: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "kosha-stream-merge-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn noise(seed: u64, n: usize) -> Vec<f32> {
    let mut s = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..n)
        .map(|_| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            (s >> 40) as f32 / (1u64 << 23) as f32 - 1.0
        })
        .collect()
}

/// `n` documents of flush `flush`; keys interleave across flushes, so
/// every flush spans the whole key range (one overlap component).
fn docs(flush: i64, n: i64) -> Vec<Document> {
    (0..n)
        .map(|i| {
            let k = i * 8 + flush;
            Document {
                id: DocumentId(format!("d{flush}-{i}")),
                fields: vec![
                    Field::text(
                        "title",
                        format!("hello {} {}", i % 13, "x".repeat((i % 40) as usize)),
                    ),
                    Field::integer("k", k),
                    Field::keyword("odd", if k % 7 == 0 { "y" } else { "n" }),
                    Field::vector("emb", noise((flush * 1_000_000 + i) as u64, 8)),
                ],
            }
        })
        .collect()
}

fn policy() -> CompactionPolicy {
    let mut p = CompactionPolicy {
        max_mergeable_docs: 0,
        max_segments_per_merge: 32,
        min_mergeable_segments: 2,
        trigger_mergeable_segments: 8,
        max_merged_segment_bytes: 0,
        tombstone_ratio_bp: None,
        layout: LayoutPolicy::bulk_on(),
    };
    // Streamed plans (phase G), as on an S3 indexer.
    p.layout.bulk.streamed_job_bytes = Some(streamed_job_bytes(Duration::from_secs(86_400)));
    p
}

fn open(dir: &Path, streams: Option<Arc<dyn MergeStreams>>) -> Indexer {
    let idx = Indexer::new(dir.to_path_buf())
        .with_wal(false)
        .with_flush_threshold(100_000)
        .with_max_concurrent_flush_writers(1)
        .with_compaction_policy(policy());
    idx.set_initial_schema(
        &ns(),
        kosha_core::NamespaceSchema {
            layout: Some(kosha_core::LayoutConfig {
                key: vec!["k".into()],
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .unwrap();
    idx.set_merge_streams(streams);
    idx
}

/// Four flushes (`big`, 200, `big`, 200 documents), every 7th key deleted.
fn load(idx: &Indexer, big: i64) -> usize {
    for (flush, n) in [(0, big), (1, 200), (2, big), (3, 200)] {
        idx.index_documents(ns(), docs(flush, n)).unwrap();
        idx.flush_namespace(&ns()).unwrap();
    }
    delete_odd(idx)
}

fn delete_odd(idx: &Indexer) -> usize {
    let filter: FilterClause = serde_json::from_str(r#"{"term": {"odd": "y"}}"#).unwrap();
    let m = idx.manifest(&ns()).unwrap();
    idx.delete_by_query(&ns(), &m, &filter).unwrap()
}

/// The cold bulk of every run, outputs cut at a third of the data.
fn cold_plan(m: &Manifest) -> (CompactionPolicy, MergePlan) {
    let total: u64 = m.segments.iter().filter_map(|e| e.size_bytes).sum();
    let mut p = CompactionPolicy {
        max_merged_segment_bytes: total / 3,
        ..policy()
    };
    p.layout.bulk.cold_before_version = Some(m.version + 1);
    let sizes: HashMap<_, _> = m
        .segments
        .iter()
        .filter_map(|e| Some((e.segment_id.clone(), e.size_bytes?)))
        .collect();
    let plan = plan_merge_group(m, &CompactOptions::tiered(p.clone()), |id| {
        sizes.get(id).copied()
    })
    .unwrap();
    let job = plan.layout.as_ref().unwrap().bulk.clone().unwrap();
    assert_eq!((job.kind, job.trigger), (BulkKind::Bulk, BulkTrigger::Cold));
    assert_eq!(
        plan.inputs.len(),
        4,
        "{:?}",
        m.segments
            .iter()
            .map(|e| (
                &e.segment_id.0,
                e.doc_count,
                e.size_bytes,
                e.level.as_ref().map(|t| t.level)
            ))
            .collect::<Vec<_>>()
    );
    (p, plan)
}

/// Every live document id of the namespace, read from `dir`.
fn live_ids(idx: &Indexer, dir: &Path) -> BTreeSet<String> {
    let m = idx.manifest(&ns()).unwrap();
    let tombstones = idx
        .ns_handle(&ns())
        .state
        .lock()
        .unwrap()
        .tombstones
        .clone();
    let mut out = BTreeSet::new();
    for e in &m.segments {
        let r =
            kosha_segment::SegmentReader::open(dir.join(&ns().0).join(&e.segment_id.0)).unwrap();
        for rec in r.iter_doc_records_raw() {
            let rec = rec.unwrap().record;
            if !tombstones
                .get(&e.segment_id)
                .is_some_and(|t| t.contains(&rec.doc_seq))
            {
                assert!(out.insert(rec.doc_id.0.clone()), "{} twice", rec.doc_id.0);
            }
        }
    }
    out
}

fn expected_live(big: i64) -> BTreeSet<String> {
    [(0, big), (1, 200), (2, big), (3, 200)]
        .into_iter()
        .flat_map(|(f, n)| {
            (0..n)
                .filter(move |i| (i * 8 + f) % 7 != 0)
                .map(move |i| format!("d{f}-{i}"))
        })
        .collect()
}

/// Output segment dirs of the namespace's manifest, in key order.
fn outputs(idx: &Indexer, dir: &Path) -> Vec<PathBuf> {
    let m = idx.manifest(&ns()).unwrap();
    let mut outs: Vec<_> = m
        .segments
        .iter()
        .map(|e| (e.level.as_ref().unwrap().lo.clone(), e.segment_id.0.clone()))
        .collect();
    outs.sort();
    outs.into_iter()
        .map(|(_, id)| dir.join(&ns().0).join(id))
        .collect()
}

fn files(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter(|e| e.path().is_file())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| !n.starts_with('.') && !n.starts_with("deletes-"))
        .collect();
    v.sort();
    v
}

/// Same files with the same bytes; `footer.json` equal but for the
/// segment id and the wall-clock `created_at`.
fn assert_same_segment(a: &Path, b: &Path) {
    assert_eq!(files(a), files(b), "{a:?} vs {b:?}");
    for f in files(a) {
        let (x, y) = (
            std::fs::read(a.join(&f)).unwrap(),
            std::fs::read(b.join(&f)).unwrap(),
        );
        if f == "footer.json" {
            let strip = |bytes: &[u8]| {
                let mut v: serde_json::Value = serde_json::from_slice(bytes).unwrap();
                let o = v.as_object_mut().unwrap();
                o.remove("segment_id");
                o.remove("created_at");
                v
            };
            assert_eq!(strip(&x), strip(&y), "{f} of {a:?} vs {b:?}");
        } else {
            assert!(x == y, "{f} differs: {a:?} vs {b:?}");
        }
    }
}

/// Move `seg`'s data files into single span files (#245): a partially
/// local input.
fn to_spans(seg: &Path) {
    for file in [
        kosha_segment::DOC_STORE_FILE,
        kosha_segment::DOC_VECTORS_FILE,
    ] {
        let bytes = std::fs::read(seg.join(file)).unwrap();
        let spans = kosha_segment::span_cache::spans_dir(seg, file);
        std::fs::create_dir_all(&spans).unwrap();
        std::fs::write(
            spans.join(kosha_segment::span_cache::span_file_name(
                0,
                bytes.len() as u64,
            )),
            &bytes,
        )
        .unwrap();
        std::fs::remove_file(seg.join(file)).unwrap();
    }
}

#[test]
fn streamed_bulk_writes_byte_identical_outputs_to_the_hydrated_job() {
    let base = root("identical");
    let (a_dir, b_dir) = (base.join("streamed"), base.join("hydrated"));
    // Big flushes over the centroid-seeding threshold, so outputs' vector
    // indexes are built from streamed inputs' posting layouts.
    let big = CENTROID_SEED_MIN as i64 + 100;
    let local = LocalStreams {
        window: 4096,
        ..Default::default()
    };
    let streamed = Arc::clone(&local.streamed);
    let a = open(&a_dir, Some(Arc::new(local)));
    let b = open(&b_dir, None);
    assert_eq!(load(&a, big), load(&b, big));
    let (ma, mb) = (a.manifest(&ns()).unwrap(), b.manifest(&ns()).unwrap());
    let (_, plan_a) = cold_plan(&ma);
    let (_, plan_b) = cold_plan(&mb);
    // One streamed input is only partially local: span files, no whole
    // data files (the hydrated reader's #245 / #1050 path).
    to_spans(&a_dir.join(&ns().0).join(&plan_a.inputs[1].segment_id.0));

    let ra = a.compact_planned(&ns(), &plan_a).unwrap();
    let rb = b.compact_planned(&ns(), &plan_b).unwrap();
    assert!(ra.merged && rb.merged);
    // The streamed side streamed every input (review S5).
    let want: std::collections::HashSet<SegmentId> =
        plan_a.inputs.iter().map(|e| e.segment_id.clone()).collect();
    assert_eq!(
        *streamed.lock().unwrap(),
        want,
        "every input streamed its records"
    );
    assert!(ra.outputs.len() >= 2, "{:?}", ra.outputs);
    assert_eq!(ra.outputs.len(), rb.outputs.len());
    let (sa, sb) = (ra.vector_seeding.unwrap(), rb.vector_seeding.unwrap());
    assert!(sa.centroids > 0, "centroid seeding not exercised");
    assert_eq!((sa.centroids, sa.scratch), (sb.centroids, sb.scratch));
    for (x, y) in outputs(&a, &a_dir).iter().zip(outputs(&b, &b_dir).iter()) {
        assert_same_segment(x, y);
    }
    assert_eq!(live_ids(&a, &a_dir), expected_live(big));
    assert_eq!(live_ids(&b, &b_dir), expected_live(big));
    let _ = std::fs::remove_dir_all(&base);
}

const CENTROID_SEED_MIN: u64 = crate::CENTROID_SEED_MIN_SOURCE_VECTORS;

#[test]
fn deletes_landing_during_a_streamed_bulk_are_carried() {
    let dir = root("carry");
    let idx = open(
        &dir,
        Some(Arc::new(LocalStreams {
            window: 2048,
            ..Default::default()
        })),
    );
    for (flush, n) in [(0, 300), (1, 200), (2, 300), (3, 200)] {
        idx.index_documents(ns(), docs(flush, n)).unwrap();
        idx.flush_namespace(&ns()).unwrap();
    }
    let m = idx.manifest(&ns()).unwrap();
    let (p, _) = cold_plan(&m);
    let deleted = std::cell::Cell::new(0);
    let r = idx
        .compact_namespace_with_options_impl(&ns(), CompactOptions::tiered(p), || {
            deleted.set(delete_odd(&idx));
        })
        .unwrap();
    assert!(r.merged && r.outputs.len() >= 2);
    assert!(deleted.get() > 0);
    assert_eq!(live_ids(&idx, &dir), expected_live(300));
    let _ = std::fs::remove_dir_all(&dir);
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        if e.path().is_dir() {
            copy_tree(&e.path(), &to.join(e.file_name()));
        } else {
            std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
        }
    }
}

fn compact_dirs(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir(dir.join(&ns().0))
        .map(|rd| {
            rd.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.contains("-compact-"))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

fn dir_bytes(dir: &Path) -> u64 {
    crate::segment_dir_bytes(dir).unwrap_or(0)
}

/// An object store in a directory: inputs are read from it by range,
/// outputs are copied there and removed locally (an S3 indexer's streams).
struct Remote {
    remote: PathBuf,
    data_dir: PathBuf,
    window: u64,
    deadline: Option<Duration>,
    /// `(first failing read, failures, transient)` of the data files.
    faults: Option<(usize, usize, bool)>,
    reads: Arc<AtomicUsize>,
    /// Per upload: (output, its bytes, every local output's bytes then).
    uploads: Mutex<Vec<(SegmentId, u64, u64)>>,
    hydrated: AtomicUsize,
}

impl Remote {
    fn new(base: &Path, data_dir: &Path) -> Self {
        Self {
            remote: base.join("remote"),
            data_dir: data_dir.to_path_buf(),
            window: 4096,
            deadline: None,
            faults: None,
            reads: Arc::default(),
            uploads: Mutex::default(),
            hydrated: AtomicUsize::new(0),
        }
    }
}

struct FlakySource {
    inner: LocalRangeSource,
    faults: Option<(usize, usize, bool)>,
    reads: Arc<AtomicUsize>,
}

impl RangeSource for FlakySource {
    fn read(
        &self,
        file: &str,
        start: u64,
        len: u64,
        complete_len: Option<u64>,
    ) -> Result<Vec<u8>, KoshaError> {
        if complete_len.is_some() {
            let n = self.reads.fetch_add(1, Ordering::Relaxed);
            if let Some((at, count, transient)) = self.faults {
                if n >= at && n < at + count {
                    return Err(if transient {
                        KoshaError::storage_unavailable("injected S3 503 SlowDown", false)
                    } else {
                        KoshaError::NotFound("injected S3 403 AccessDenied".into())
                    });
                }
            }
        }
        self.inner.read(file, start, len, complete_len)
    }

    fn read_all(&self, file: &str) -> Result<Vec<u8>, KoshaError> {
        self.inner.read_all(file)
    }

    fn describe(&self) -> String {
        self.inner.describe()
    }
}

impl MergeStreams for Remote {
    fn source(
        &self,
        namespace: &NamespaceId,
        segment: &SegmentId,
        _dir: &Path,
    ) -> Arc<dyn RangeSource> {
        Arc::new(FlakySource {
            inner: LocalRangeSource::new(self.remote.join(&namespace.0).join(&segment.0)),
            faults: self.faults,
            reads: Arc::clone(&self.reads),
        })
    }

    fn hydrate(&self, namespace: &NamespaceId, dir: &Path) -> Result<(), KoshaError> {
        self.hydrated.fetch_add(1, Ordering::Relaxed);
        copy_tree(
            &self
                .remote
                .join(&namespace.0)
                .join(dir.file_name().unwrap()),
            dir,
        );
        Ok(())
    }

    fn output_finished(
        &self,
        namespace: &NamespaceId,
        segment: &SegmentId,
        dir: &Path,
    ) -> Result<bool, KoshaError> {
        let local_outputs: u64 = compact_dirs(&self.data_dir)
            .iter()
            .map(|n| dir_bytes(&self.data_dir.join(&namespace.0).join(n)))
            .sum();
        copy_tree(dir, &self.remote.join(&namespace.0).join(&segment.0));
        self.uploads
            .lock()
            .unwrap()
            .push((segment.clone(), dir_bytes(dir), local_outputs));
        std::fs::remove_dir_all(dir)?;
        Ok(true)
    }

    fn publish_deadline(&self) -> Option<Duration> {
        self.deadline
    }

    fn window_bytes(&self) -> u64 {
        self.window
    }
}

/// An indexer whose four flushes (plus deletes) exist only in `remote`.
fn remote_setup(
    name: &str,
    tweak: impl FnOnce(&mut Remote),
) -> (PathBuf, PathBuf, Indexer, Arc<Remote>, MergePlan) {
    let base = root(name);
    let dir = base.join("data");
    let mut remote = Remote::new(&base, &dir);
    tweak(&mut remote);
    let remote = Arc::new(remote);
    let idx = open(&dir, Some(Arc::clone(&remote) as Arc<dyn MergeStreams>));
    load(&idx, 300);
    let m = idx.manifest(&ns()).unwrap();
    for e in &m.segments {
        let local = dir.join(&ns().0).join(&e.segment_id.0);
        copy_tree(&local, &remote.remote.join(&ns().0).join(&e.segment_id.0));
        std::fs::remove_dir_all(&local).unwrap();
    }
    let (_, plan) = cold_plan(&m);
    (base, dir, idx, remote, plan)
}

fn segment_ids(idx: &Indexer) -> Vec<String> {
    let mut v: Vec<String> = idx
        .manifest(&ns())
        .unwrap()
        .segments
        .iter()
        .map(|e| e.segment_id.0.clone())
        .collect();
    v.sort();
    v
}

/// Copy the published segments back from `remote` (what a reader hydrates).
fn fetch_published(idx: &Indexer, dir: &Path, remote: &Remote) {
    for id in segment_ids(idx) {
        let local = dir.join(&ns().0).join(&id);
        if !local.join("footer.json").exists() {
            copy_tree(&remote.remote.join(&ns().0).join(&id), &local);
        }
    }
}

#[test]
fn outputs_are_uploaded_and_evicted_before_the_publish_one_at_a_time() {
    let (base, dir, idx, remote, plan) = remote_setup("upload", |_| {});
    let r = idx.compact_planned(&ns(), &plan).unwrap();
    assert!(r.merged && r.outputs.len() >= 2, "{:?}", r.outputs);
    assert!(r.keep_local.is_empty());
    // No input was hydrated, no output is local, every output is remote.
    assert_eq!(remote.hydrated.load(Ordering::Relaxed), 0);
    assert!(compact_dirs(&dir).is_empty(), "{:?}", compact_dirs(&dir));
    let uploads = remote.uploads.lock().unwrap().clone();
    assert_eq!(
        uploads.iter().map(|u| u.0.clone()).collect::<Vec<_>>(),
        r.outputs
    );
    // Local scratch held one output at a time: at each upload the only
    // local output was the one being uploaded.
    for (id, bytes, local) in &uploads {
        assert_eq!(bytes, local, "{} with others local", id.0);
    }
    // The manifest records each evicted output's size.
    let m = idx.manifest(&ns()).unwrap();
    for (id, bytes, _) in &uploads {
        let e = m.segments.iter().find(|e| &e.segment_id == id).unwrap();
        assert_eq!(e.size_bytes, Some(*bytes));
    }
    fetch_published(&idx, &dir, &remote);
    assert_eq!(live_ids(&idx, &dir), expected_live(300));
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn a_transient_read_error_mid_stream_is_retried() {
    let (base, dir, idx, remote, plan) = remote_setup("transient", |r| {
        r.faults = Some((
            7,
            (kosha_segment::stream_input::STREAM_READ_ATTEMPTS - 1) as usize,
            true,
        ));
    });
    let r = idx.compact_planned(&ns(), &plan).unwrap();
    assert!(r.merged);
    assert!(remote.reads.load(Ordering::Relaxed) > 7);
    fetch_published(&idx, &dir, &remote);
    assert_eq!(live_ids(&idx, &dir), expected_live(300));
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn a_failing_read_mid_stream_publishes_nothing() {
    for transient in [true, false] {
        let (base, dir, idx, remote, plan) = remote_setup("read-fail", |r| {
            r.faults = Some((20, usize::MAX / 2, transient));
        });
        let before = segment_ids(&idx);
        let err = idx.compact_planned(&ns(), &plan).unwrap_err();
        assert!(
            matches!(
                (&err, transient),
                (KoshaError::StorageUnavailable { .. }, true) | (KoshaError::NotFound(_), false)
            ),
            "{err:?}"
        );
        assert_eq!(segment_ids(&idx), before);
        assert!(compact_dirs(&dir).is_empty());
        // What was uploaded before the failure is an orphan: not listed.
        for (id, _, _) in remote.uploads.lock().unwrap().iter() {
            assert!(!before.contains(&id.0));
        }
        let _ = std::fs::remove_dir_all(&base);
    }
}

#[test]
fn past_the_publish_deadline_nothing_is_published() {
    let (base, dir, idx, remote, plan) = remote_setup("deadline", |r| {
        r.deadline = Some(Duration::ZERO);
    });
    let before = segment_ids(&idx);
    let err = idx.compact_planned(&ns(), &plan).unwrap_err();
    assert!(
        matches!(err, KoshaError::StorageUnavailable { .. }),
        "{err:?}"
    );
    assert_eq!(segment_ids(&idx), before);
    assert!(!remote.uploads.lock().unwrap().is_empty());
    assert!(compact_dirs(&dir).is_empty());
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn an_input_without_doc_store_offsets_is_hydrated_by_the_job() {
    let (base, dir, idx, remote, plan) = remote_setup("legacy-input", |_| {});
    let id = &plan.inputs[2].segment_id;
    std::fs::remove_file(
        remote
            .remote
            .join(&ns().0)
            .join(&id.0)
            .join("doc_store.offsets"),
    )
    .unwrap();
    let r = idx.compact_planned(&ns(), &plan).unwrap();
    assert!(r.merged);
    assert_eq!(remote.hydrated.load(Ordering::Relaxed), 1);
    fetch_published(&idx, &dir, &remote);
    assert_eq!(live_ids(&idx, &dir), expected_live(300));
    let _ = std::fs::remove_dir_all(&base);
}

/// A crash after uploads and before the publish (failpoints): the manifest
/// and the answers are unchanged, the uploads are orphans, and the redo
/// publishes fresh outputs.
#[cfg(feature = "failpoints")]
#[test]
fn a_crash_with_uploaded_unpublished_outputs_leaves_orphans_and_the_redo_publishes() {
    let (base, dir, idx, remote, plan) = remote_setup("crash", |_| {});
    let before = segment_ids(&idx);
    let scenario = fail::FailScenario::setup();
    let mut orphans = Vec::new();
    for (point, all) in [
        ("compaction.clustered.before_publish", true),
        ("compaction.stream.output_uploaded", false),
    ] {
        fail::cfg(point, "1*return").unwrap();
        let err = idx.compact_planned(&ns(), &plan).unwrap_err();
        assert!(err.to_string().contains(point), "{err}");
        fail::remove(point);
        assert_eq!(segment_ids(&idx), before, "{point}");
        assert!(compact_dirs(&dir).is_empty(), "{point}");
        let uploads: Vec<SegmentId> = remote
            .uploads
            .lock()
            .unwrap()
            .drain(..)
            .map(|u| u.0)
            .collect();
        assert!(!uploads.is_empty());
        if !all {
            assert_eq!(uploads.len(), 1, "stopped after the first upload");
        }
        orphans.extend(uploads);
    }
    drop(scenario);
    let r = idx.compact_planned(&ns(), &plan).unwrap();
    assert!(r.merged);
    for id in &r.outputs {
        assert!(!orphans.contains(id));
    }
    let after = segment_ids(&idx);
    for o in &orphans {
        assert!(!after.contains(&o.0), "an orphan was published");
        assert!(remote.remote.join(&ns().0).join(&o.0).is_dir());
    }
    fetch_published(&idx, &dir, &remote);
    assert_eq!(live_ids(&idx, &dir), expected_live(300));
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn streamed_job_bound_applies_when_one_output_and_windows_fit_scratch() {
    let mut p = policy();
    p.layout.bulk.streamed_job_bytes = None;
    p.layout.bulk.size_trigger_bytes = 50_000_000_000;
    p.max_merged_segment_bytes = 5 << 30;
    p.layout.concurrency = 2;
    p.layout.scratch_bytes = Some(20_000_000_000);
    let hydrated = BulkShape::of(&p);
    assert_eq!(hydrated.job_max, 5_000_000_000);
    p.layout.bulk.streamed_job_bytes = Some(streamed_job_bytes(Duration::from_secs(86_400)));
    let streamed = BulkShape::of(&p);
    // θ (default 50 GB) within the time bound (1.86 TB).
    assert_eq!(streamed.job_max, 50_000_000_000);
    p.layout.bulk.size_trigger_bytes = 3_000_000_000_000;
    assert_eq!(BulkShape::of(&p).job_max, 12 * 3600 * 43_000_000);
    p.layout.bulk.size_trigger_bytes = 50_000_000_000;
    assert_eq!(streamed.hydrated_max, 5_000_000_000);
    // 8 GB scratch, 2 jobs: 4 GB each < 5 GiB + 0.5 GiB of windows.
    p.layout.scratch_bytes = Some(8_000_000_000);
    assert_eq!(BulkShape::of(&p).job_max, 2_000_000_000);
    // Unknown scratch: θ.
    p.layout.scratch_bytes = None;
    assert_eq!(BulkShape::of(&p).job_max, 50_000_000_000);
}

#[test]
fn job_bound_and_deadline_follow_the_orphan_grace() {
    let day = Duration::from_secs(24 * 3600);
    assert_eq!(publish_deadline(day), Duration::from_secs(12 * 3600));
    assert_eq!(streamed_job_bytes(day), 12 * 3600 * 43_000_000);
    assert!(streamed_job_bytes(day) > 472_000_000_000);
    assert_eq!(streamed_job_bytes(Duration::ZERO), 1);
}

#[test]
fn memory_formula_at_prod_fan_in() {
    // 128 inputs x 2 files x 3 windows x 1 MiB = 768 MiB.
    assert_eq!(
        stream_job_memory_bytes(128, 0, STREAM_WINDOW_BYTES),
        768 << 20
    );
    assert_eq!(stream_job_memory_bytes(1, 10, 1), 6 + 80);
}

/// A delete that lands while the streamed job runs is carried onto the
/// output holding the document, although that output was already uploaded
/// and evicted: the publication writes the output's deletion vector into
/// its (recreated) directory, and nothing deleted comes back.
#[cfg(feature = "failpoints")]
#[test]
fn a_delete_during_a_streamed_job_lands_on_an_evicted_output_and_publishes() {
    let base = root("carry-evicted");
    let dir = base.join("data");
    let remote = Arc::new(Remote::new(&base, &dir));
    let idx = Arc::new(open(
        &dir,
        Some(Arc::clone(&remote) as Arc<dyn MergeStreams>),
    ));
    for (flush, n) in [(0, 300), (1, 200), (2, 300), (3, 200)] {
        idx.index_documents(ns(), docs(flush, n)).unwrap();
        idx.flush_namespace(&ns()).unwrap();
    }
    let m = idx.manifest(&ns()).unwrap();
    // The inputs stay local (the delete reads them); the job still streams
    // them from the remote copy and evicts its outputs.
    for e in &m.segments {
        copy_tree(
            &dir.join(&ns().0).join(&e.segment_id.0),
            &remote.remote.join(&ns().0).join(&e.segment_id.0),
        );
    }
    let (_, plan) = cold_plan(&m);
    let scenario = fail::FailScenario::setup();
    let deleted = Arc::new(AtomicUsize::new(0));
    {
        let (idx, deleted) = (Arc::clone(&idx), Arc::clone(&deleted));
        // Failpoints are process-wide: only this test's compaction deletes.
        let me = std::thread::current().id();
        fail::cfg_callback("compaction.planned", move || {
            if std::thread::current().id() == me {
                deleted.fetch_add(delete_odd(&idx), Ordering::Relaxed);
            }
        })
        .unwrap();
    }
    let r = idx.compact_planned(&ns(), &plan).unwrap();
    fail::remove("compaction.planned");
    drop(scenario);
    assert!(r.merged && r.outputs.len() >= 2);
    assert!(deleted.load(Ordering::Relaxed) > 0);
    assert!(
        compact_dirs(&dir).is_empty(),
        "outputs evicted before the publish"
    );
    // The publication writes the carried deletes of evicted outputs.
    let (_, published) = idx.prepare_publication(&ns()).unwrap().unwrap();
    let carried: Vec<_> = published
        .deletion_vectors
        .iter()
        .filter(|(seg, _)| r.outputs.contains(seg))
        .collect();
    assert!(!carried.is_empty(), "no carried delete on an output");
    for (seg, vector) in carried {
        assert!(dir.join(vector.path(&ns(), seg).unwrap()).is_file());
    }
    // Readers see the outputs' data (fetched) and every delete.
    for id in segment_ids(&idx) {
        let local = dir.join(&ns().0).join(&id);
        if !local.join("footer.json").exists() {
            copy_tree(&remote.remote.join(&ns().0).join(&id), &local);
        }
    }
    assert_eq!(live_ids(&idx, &dir), expected_live(300));
    let _ = std::fs::remove_dir_all(&base);
}
