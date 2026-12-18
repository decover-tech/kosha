//! G2/G3 phase G over the fake S3 bucket: an indexer's bulk job reads its
//! inputs by range (never hydrating them), uploads each output before the
//! publish and keeps none locally, survives a transient S3 error mid-stream
//! and publishes nothing when the bucket keeps refusing.

use super::doc_store_fallback_tests::{temp_dir, FakeS3, Fault};
use super::tests::shared_store;
use super::*;
use kosha_core::{Document, DocumentId, Field};
use std::collections::BTreeSet;
use std::fs;

const NS: &str = "stream-bulk";
const FLUSHES: i64 = 4;
const PER_FLUSH: i64 = 600;

fn ns() -> NamespaceId {
    NamespaceId(NS.into())
}

fn bulk_policy() -> kosha_write::CompactionPolicy {
    kosha_write::CompactionPolicy {
        layout: kosha_write::layout_compaction::LayoutPolicy::bulk_on(),
        ..Default::default()
    }
}

/// Flush `f`: ~4 KB rows, keys interleaved with every other flush (one
/// overlap component), 8-d vectors in the sidecar.
fn docs(f: i64) -> Vec<Document> {
    (0..PER_FLUSH)
        .map(|i| Document {
            id: DocumentId(format!("d{f}-{i}")),
            fields: vec![
                Field::text("body", format!("row {i} {}", "lorem ipsum ".repeat(330))),
                Field::integer("k", i * FLUSHES + f),
                Field::vector("emb", (0..8).map(|d| ((i * 8 + d) % 17) as f32).collect()),
            ],
        })
        .collect()
}

fn copy_dir(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// `FLUSHES` sorted level-0 runs written and committed by an ingest
/// writer, in the bucket only.
fn bucket_with_runs() -> (FakeS3, PathBuf, kosha_core::Manifest) {
    let writer_dir = temp_dir("stream-writer");
    let writer = kosha_write::Indexer::new(writer_dir.clone())
        .with_flush_threshold(100_000)
        .with_max_concurrent_flush_writers(1)
        .with_compaction_policy(bulk_policy());
    writer
        .set_initial_schema(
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
    for f in 0..FLUSHES {
        writer.index_documents(ns(), docs(f)).unwrap();
        writer.flush_namespace(&ns()).unwrap();
    }
    let (_, manifest) = writer.publication_snapshot(&ns()).unwrap();
    let (_, prepared) = writer.prepare_publication(&ns()).unwrap().unwrap();
    writer.acknowledge_manifest(&ns(), &prepared).unwrap();
    assert_eq!(manifest.segments.len(), FLUSHES as usize);
    assert!(manifest
        .segments
        .iter()
        .all(|e| e.level.as_ref().is_some_and(|t| t.level == 0)));
    let bucket = temp_dir("stream-bucket");
    copy_dir(&writer_dir.join(NS), &bucket.join(NS));
    let _ = fs::remove_dir_all(&writer_dir);
    (FakeS3::start(bucket.clone()), bucket, manifest)
}

/// A cold indexer node over the bucket, streaming bulk jobs.
fn indexer_node(s3: &FakeS3, manifest: &kosha_core::Manifest) -> Arc<AppState> {
    // The committed manifest, as the ingest writer published it.
    let mut control = shared_store();
    control.save_manifest(&ns(), manifest).unwrap();
    let dir = temp_dir("stream-indexer");
    let state = Arc::new(AppState::with_options(
        dir.clone(),
        StateOptions {
            control_store: Some(Box::new(control)),
            s3_storage: Some(s3.storage(&dir)),
            ..Default::default()
        },
    ));
    state.indexer.restore_manifest(ns(), manifest.clone());
    state.note_manifest_synced(&ns(), manifest);
    merge_streams::install_for_test(&state);
    state
}

/// One bulk of every run: the size trigger set at the data, outputs cut
/// at a third of it.
fn pass(state: &AppState) -> Result<compaction_sched::PassOutcome, PassError> {
    let total: u64 = state
        .indexer
        .manifest_cloned(&ns())
        .unwrap()
        .segments
        .iter()
        .filter_map(|e| e.size_bytes)
        .sum();
    let mut opts = compact_options(state, kosha_write::CompactMode::Tiered, None, None);
    opts.policy.layout = kosha_write::layout_compaction::LayoutPolicy::bulk_on();
    // θ = the namespace's bytes: the one key range is due, and (job
    // bound = θ when streaming) every run fits one job.
    opts.policy.layout.bulk.size_trigger_bytes = total;
    opts.policy.max_merged_segment_bytes = total / 3;
    compaction_pass(state, &ns(), opts, "stream-test")
}

fn ids(m: &kosha_core::Manifest) -> BTreeSet<String> {
    m.segments.iter().map(|e| e.segment_id.0.clone()).collect()
}

/// Live document ids of `segments`, read from the bucket.
fn bucket_docs(bucket: &Path, m: &kosha_core::Manifest) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for e in &m.segments {
        let r = kosha_segment::SegmentReader::open(bucket.join(NS).join(&e.segment_id.0)).unwrap();
        for rec in r.iter_doc_records_raw() {
            assert!(out.insert(rec.unwrap().record.doc_id.0));
        }
    }
    out
}

fn all_docs() -> BTreeSet<String> {
    (0..FLUSHES)
        .flat_map(|f| (0..PER_FLUSH).map(move |i| format!("d{f}-{i}")))
        .collect()
}

#[test]
fn a_streamed_bulk_reads_inputs_by_range_and_uploads_outputs_before_the_publish() {
    let (s3, bucket, manifest) = bucket_with_runs();
    let state = indexer_node(&s3, &manifest);
    let outcome = pass(&state).unwrap();
    assert!(outcome.merged, "{outcome:?}");
    assert_eq!(outcome.bytes_hydrated, 0, "no input was hydrated");

    // Every read of an input's data files was a ranged GET of at most one
    // window, and there were several per file.
    let gets = s3.get_requests.lock().unwrap().clone();
    let mut data_gets = 0;
    for (key, range) in &gets {
        if !(key.ends_with("doc_store.bin") || key.ends_with("doc_vectors.bin")) {
            continue;
        }
        data_gets += 1;
        let range = range
            .as_deref()
            .unwrap_or_else(|| panic!("whole GET of {key}"));
        let (from, to) = range.trim_start_matches("bytes=").split_once('-').unwrap();
        let len = to.parse::<u64>().unwrap() + 1 - from.parse::<u64>().unwrap();
        assert!(
            len <= kosha_write::stream_merge::STREAM_WINDOW_BYTES,
            "{key} {range}"
        );
    }
    assert!(data_gets > 2 * FLUSHES as usize, "{data_gets} data GETs");

    // The outputs are in the bucket (committed), not on the indexer's disk;
    // the inputs never were.
    let after = state.indexer.manifest_cloned(&ns()).unwrap();
    assert!(ids(&after).is_disjoint(&ids(&manifest)));
    assert!(after.segments.len() >= 2);
    for e in &after.segments {
        assert!(bucket
            .join(NS)
            .join(&e.segment_id.0)
            .join(segment_commit::COMMIT_FILE)
            .is_file());
        assert!(!state
            .data_dir
            .join(NS)
            .join(&e.segment_id.0)
            .join("doc_store.bin")
            .exists());
    }
    for e in &manifest.segments {
        assert!(!state
            .data_dir
            .join(NS)
            .join(&e.segment_id.0)
            .join("doc_store.bin")
            .exists());
    }
    assert_eq!(bucket_docs(&bucket, &after), all_docs());
}

#[test]
fn a_transient_s3_error_mid_stream_is_retried() {
    let (s3, bucket, manifest) = bucket_with_runs();
    let state = indexer_node(&s3, &manifest);
    s3.fail(
        "GET",
        "doc_store.bin",
        Fault::Status("503 Slow Down", "SlowDown"),
        2,
    );
    let outcome = pass(&state).unwrap();
    assert!(outcome.merged);
    let after = state.indexer.manifest_cloned(&ns()).unwrap();
    assert_eq!(bucket_docs(&bucket, &after), all_docs());
}

#[test]
fn a_bucket_that_keeps_refusing_reads_publishes_nothing() {
    let (s3, _bucket, manifest) = bucket_with_runs();
    let state = indexer_node(&s3, &manifest);
    s3.fail(
        "GET",
        "doc_vectors.bin",
        Fault::Status("403 Forbidden", "AccessDenied"),
        10_000,
    );
    let err = pass(&state).unwrap_err();
    assert!(!err.message.is_empty());
    let after = state.indexer.manifest_cloned(&ns()).unwrap();
    assert_eq!(ids(&after), ids(&manifest));
    // Review S3: the namespace backs off to hydrated jobs (nothing uploaded
    // before a publish) instead of re-running the streamed job at once.
    let mut policy = compact_options(&state, kosha_write::CompactMode::Tiered, None, None).policy;
    policy.layout = kosha_write::layout_compaction::LayoutPolicy::bulk_on();
    merge_streams::bulk_policy(&state, &ns(), &mut policy);
    assert_eq!(policy.layout.bulk.streamed_job_bytes, None);
    let mut other = policy.clone();
    merge_streams::bulk_policy(&state, &NamespaceId("other".into()), &mut other);
    assert!(other.layout.bulk.streamed_job_bytes.is_some());
    // No output was left on the indexer's disk.
    let local: Vec<String> = fs::read_dir(state.data_dir.join(NS))
        .map(|rd| {
            rd.flatten()
                .map(|e| e.file_name().to_string_lossy().into_owned())
                .filter(|n| n.contains("-compact-"))
                .collect()
        })
        .unwrap_or_default();
    assert!(local.is_empty(), "{local:?}");
}

/// Deletes `k < 100` on the first finished output: a delete landing
/// mid-job, carried onto outputs that are already uploaded and evicted.
struct DeleteMidJob {
    inner: Arc<dyn kosha_write::stream_merge::MergeStreams>,
    state: std::sync::Weak<AppState>,
    deleted: std::sync::atomic::AtomicUsize,
}

impl kosha_write::stream_merge::MergeStreams for DeleteMidJob {
    fn source(
        &self,
        namespace: &NamespaceId,
        segment: &kosha_core::SegmentId,
        dir: &Path,
    ) -> Arc<dyn kosha_segment::stream_input::RangeSource> {
        self.inner.source(namespace, segment, dir)
    }

    fn hydrate(&self, namespace: &NamespaceId, dir: &Path) -> Result<(), KoshaError> {
        self.inner.hydrate(namespace, dir)
    }

    fn output_finished(
        &self,
        namespace: &NamespaceId,
        segment: &kosha_core::SegmentId,
        dir: &Path,
    ) -> Result<bool, KoshaError> {
        let uploaded = self.inner.output_finished(namespace, segment, dir)?;
        if self.deleted.load(std::sync::atomic::Ordering::Relaxed) == 0 {
            let state = self.state.upgrade().unwrap();
            let m = state.indexer.manifest_cloned(namespace).unwrap();
            let filter: kosha_core::FilterClause =
                serde_json::from_str(r#"{"range": {"k": {"lt": "100"}}}"#).unwrap();
            let n = state
                .indexer
                .delete_by_query(namespace, &m, &filter)
                .unwrap();
            self.deleted.store(n, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(uploaded)
    }

    fn publish_deadline(&self) -> Option<Duration> {
        self.inner.publish_deadline()
    }
}

/// Review B1: an evicted output that receives a carried delete gets its
/// directory back holding only the deletion vector. Its recorded size (the
/// pass's size cache, which outranks the manifest for later plans, and the
/// `bytes_out` of the WA log line) must still be the segment's, not the
/// few hundred bytes of that file.
#[test]
fn a_delete_during_a_streamed_job_keeps_each_outputs_recorded_size() {
    let (s3, bucket, manifest) = bucket_with_runs();
    let state = indexer_node(&s3, &manifest);
    // Inputs local too, so the delete can evaluate its filter; the job
    // still streams them and uploads + evicts its outputs.
    copy_dir(&bucket.join(NS), &state.data_dir.join(NS));
    state.indexer.set_merge_streams(Some(Arc::new(DeleteMidJob {
        inner: merge_streams::s3_streams_for_test(&state),
        state: Arc::downgrade(&state),
        deleted: Default::default(),
    })));
    let outcome = pass(&state).unwrap();
    assert!(outcome.merged, "{outcome:?}");
    let after = state.indexer.manifest_cloned(&ns()).unwrap();
    let outputs: Vec<_> = after
        .segments
        .iter()
        .filter(|e| e.segment_id.0.contains("-compact-"))
        .collect();
    assert!(outputs.len() >= 2);
    // A carried delete recreated at least one evicted output's directory.
    let recreated = outputs
        .iter()
        .filter(|e| state.data_dir.join(NS).join(&e.segment_id.0).is_dir())
        .count();
    assert!(recreated > 0, "no carried delete reached an evicted output");
    let cache = state.compaction_size_cache.lock().unwrap();
    let sizes = cache.get(&ns()).unwrap();
    for e in &outputs {
        // The segment's files as uploaded (not its deletion vectors or
        // commit marker).
        let uploaded: u64 = fs::read_dir(bucket.join(NS).join(&e.segment_id.0))
            .unwrap()
            .flatten()
            .filter(|f| {
                let n = f.file_name().to_string_lossy().into_owned();
                f.path().is_file() && !n.starts_with("deletes-") && n != segment_commit::COMMIT_FILE
            })
            .map(|f| f.metadata().unwrap().len())
            .sum();
        let want = e.size_bytes.unwrap();
        assert_eq!(want, uploaded, "{}", e.segment_id.0);
        assert_eq!(sizes.get(&e.segment_id), Some(&want), "{}", e.segment_id.0);
    }
}
