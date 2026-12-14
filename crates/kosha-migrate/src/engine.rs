//! Parallel migration execution engine: dry-run, schema creation, batched
//! writes, checkpointing/resume, DLQ, S3-WAL segment-sprawl guardrails, and
//! post-copy count verification.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kosha_core::Document;
use serde::{Deserialize, Serialize};

use crate::checkpoint::{CheckpointStore, PartitionStatus};
use crate::connector::{InspectReport, MigrateError, Partition, RecordError, SourceConnector};
use crate::dlq::DlqWriter;
use crate::writer::KoshaSink;

/// Runtime configuration for `MigrationEngine::run`.
#[derive(Debug, Clone)]
pub struct MigrationConfig {
    pub namespace: String,
    pub dry_run: bool,
    pub emit_schema: Option<PathBuf>,
    pub create_schema: bool,
    pub workers: usize,
    pub batch_size: usize,
    pub max_batch_bytes: usize,
    pub checkpoint_file: Option<PathBuf>,
    pub resume: bool,
    pub dlq_file: Option<PathBuf>,
    pub verify: bool,
    pub allow_extra: bool,
    pub limit: Option<u64>,
    /// Pause briefly and warn when Kosha's namespace segment count exceeds this
    /// threshold (guardrail against S3-WAL flush sprawl, #785). `0` disables.
    pub max_segments_before_throttle: u64,
    pub throttle_sleep: Duration,
    pub quiet: bool,
}

impl MigrationConfig {
    pub fn new(namespace: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            dry_run: false,
            emit_schema: None,
            create_schema: true,
            workers: 4,
            batch_size: 250,
            max_batch_bytes: 8 * 1024 * 1024, // 8 MiB (well under 64 MiB server limit)
            checkpoint_file: None,
            resume: false,
            dlq_file: None,
            verify: true,
            allow_extra: false,
            limit: None,
            max_segments_before_throttle: 256,
            throttle_sleep: Duration::from_secs(2),
            quiet: false,
        }
    }
}

/// Structured summary returned by `MigrationEngine::run` (and emitted by
/// `kosha migrate --json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationReport {
    pub source_kind: String,
    pub source_uri: String,
    pub namespace: String,
    pub dry_run: bool,
    pub partitions_total: usize,
    pub partitions_completed: usize,
    pub partitions_skipped_resumed: usize,
    pub docs_written: u64,
    pub docs_failed: u64,
    pub bytes_written: u64,
    pub retries: u64,
    pub sprawl_throttles: u64,
    pub elapsed_secs: f64,
    pub docs_per_sec: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verified_kosha_docs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub count_verified: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inspect: Option<InspectReport>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

pub struct MigrationEngine;

impl MigrationEngine {
    pub fn run(
        connector: &dyn SourceConnector,
        sink: Option<&dyn KoshaSink>,
        cfg: &MigrationConfig,
    ) -> Result<MigrationReport, MigrateError> {
        let start = Instant::now();
        let inspect = connector.inspect()?;
        let mut warnings = inspect.warnings.clone();

        if let Some(schema_path) = &cfg.emit_schema {
            let pretty = serde_json::to_vec_pretty(&inspect.schema)
                .map_err(|e| MigrateError::Io(format!("serialize schema: {e}")))?;
            if let Some(parent) = schema_path.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)?;
                }
            }
            std::fs::write(schema_path, pretty)?;
        }

        if cfg.dry_run {
            return Ok(MigrationReport {
                source_kind: inspect.source_kind.clone(),
                source_uri: inspect.source_uri.clone(),
                namespace: cfg.namespace.clone(),
                dry_run: true,
                partitions_total: inspect.partitions.len(),
                partitions_completed: 0,
                partitions_skipped_resumed: 0,
                docs_written: 0,
                docs_failed: 0,
                bytes_written: 0,
                retries: 0,
                sprawl_throttles: 0,
                elapsed_secs: start.elapsed().as_secs_f64(),
                docs_per_sec: 0.0,
                verified_kosha_docs: None,
                count_verified: None,
                inspect: Some(inspect),
                warnings,
            });
        }

        let sink = sink.ok_or_else(|| {
            MigrateError::Config("Kosha sink is required when --dry-run is not set".into())
        })?;

        if cfg.create_schema {
            for (name, rules) in &inspect.synonym_sets {
                sink.ensure_synonym_set(name, rules)?;
            }
            sink.ensure_namespace(&cfg.namespace, Some(&inspect.schema))?;
        }

        let checkpoints = Arc::new(CheckpointStore::open(
            cfg.checkpoint_file.clone(),
            cfg.resume,
            connector.kind(),
            &inspect.source_uri,
            &cfg.namespace,
        )?);
        let dlq = Arc::new(match &cfg.dlq_file {
            Some(p) => DlqWriter::open(p)?,
            None => DlqWriter::none(),
        });

        let partitions = connector.partitions()?;
        let partitions_total = partitions.len();
        let mut work_queue = VecDeque::new();
        let mut skipped_resumed = 0usize;

        for p in partitions {
            let st = checkpoints.partition_state(&p.id);
            if st.status == PartitionStatus::Completed {
                skipped_resumed += 1;
            } else {
                work_queue.push_back((p, st.last_offset));
            }
        }

        let queue = Arc::new(Mutex::new(work_queue));
        let docs_written = Arc::new(AtomicU64::new(0));
        let docs_failed = Arc::new(AtomicU64::new(0));
        let bytes_written = Arc::new(AtomicU64::new(0));
        let retries = Arc::new(AtomicU64::new(0));
        let sprawl_throttles = Arc::new(AtomicU64::new(0));
        let partitions_done = Arc::new(AtomicU64::new(skipped_resumed as u64));
        let stop_flag = Arc::new(AtomicBool::new(false));
        let first_err: Arc<Mutex<Option<MigrateError>>> = Arc::new(Mutex::new(None));
        let sprawl_warned = Arc::new(AtomicBool::new(false));

        let workers = cfg.workers.max(1).min(partitions_total.max(1));

        std::thread::scope(|scope| {
            for _ in 0..workers {
                let queue = Arc::clone(&queue);
                let checkpoints = Arc::clone(&checkpoints);
                let dlq = Arc::clone(&dlq);
                let docs_written = Arc::clone(&docs_written);
                let docs_failed = Arc::clone(&docs_failed);
                let bytes_written = Arc::clone(&bytes_written);
                let retries = Arc::clone(&retries);
                let sprawl_throttles = Arc::clone(&sprawl_throttles);
                let partitions_done = Arc::clone(&partitions_done);
                let stop_flag = Arc::clone(&stop_flag);
                let first_err = Arc::clone(&first_err);
                let sprawl_warned = Arc::clone(&sprawl_warned);

                scope.spawn(move || {
                    let mut batches_since_stats = 0u64;
                    loop {
                        if stop_flag.load(Ordering::Relaxed) {
                            break;
                        }
                        let next_item = { queue.lock().unwrap().pop_front() };
                        let Some((partition, resume_after)) = next_item else {
                            break;
                        };

                        let res = process_partition(
                            connector,
                            sink,
                            cfg,
                            &partition,
                            resume_after,
                            &checkpoints,
                            &dlq,
                            &docs_written,
                            &docs_failed,
                            &bytes_written,
                            &retries,
                            &sprawl_throttles,
                            &stop_flag,
                            &sprawl_warned,
                            &mut batches_since_stats,
                            start,
                        );
                        match res {
                            Ok(completed) => {
                                if completed {
                                    partitions_done.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            Err(e) => {
                                stop_flag.store(true, Ordering::Relaxed);
                                let mut guard = first_err.lock().unwrap();
                                if guard.is_none() {
                                    *guard = Some(e);
                                }
                                break;
                            }
                        }
                    }
                });
            }
        });

        if let Some(err) = first_err.lock().unwrap().take() {
            return Err(err);
        }

        if sprawl_warned.load(Ordering::Relaxed) {
            warnings.push(format!(
                "namespace segment count exceeded {} during backfill; for 10M+ row loads prefer offline `kosha-build-segments` + `kosha import` (see #785)",
                cfg.max_segments_before_throttle
            ));
        }

        sink.flush(&cfg.namespace)?;

        let written_this_run = docs_written.load(Ordering::Relaxed);
        let failed_this_run = docs_failed.load(Ordering::Relaxed);
        let ckpt_snap = checkpoints.snapshot();
        let total_expected_written: u64 =
            ckpt_snap.partitions.values().map(|p| p.docs_written).sum();

        let (verified_kosha_docs, count_verified) = if cfg.verify {
            let stats = sink.namespace_stats(&cfg.namespace)?;
            let expected = total_expected_written.max(written_this_run);
            let ok = if cfg.allow_extra {
                stats.document_count >= expected
            } else {
                stats.document_count == expected
            };
            if !ok {
                warnings.push(format!(
                    "count mismatch: Kosha holds {} docs, migration wrote {} docs",
                    stats.document_count, expected
                ));
            }
            (Some(stats.document_count), Some(ok))
        } else {
            (None, None)
        };

        let elapsed = start.elapsed().as_secs_f64();
        let rate = if elapsed > 0.0 {
            written_this_run as f64 / elapsed
        } else {
            0.0
        };

        Ok(MigrationReport {
            source_kind: inspect.source_kind,
            source_uri: inspect.source_uri,
            namespace: cfg.namespace.clone(),
            dry_run: false,
            partitions_total,
            partitions_completed: partitions_done.load(Ordering::Relaxed) as usize,
            partitions_skipped_resumed: skipped_resumed,
            docs_written: written_this_run,
            docs_failed: failed_this_run,
            bytes_written: bytes_written.load(Ordering::Relaxed),
            retries: retries.load(Ordering::Relaxed),
            sprawl_throttles: sprawl_throttles.load(Ordering::Relaxed),
            elapsed_secs: elapsed,
            docs_per_sec: rate,
            verified_kosha_docs,
            count_verified,
            inspect: None,
            warnings,
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn process_partition(
    connector: &dyn SourceConnector,
    sink: &dyn KoshaSink,
    cfg: &MigrationConfig,
    partition: &Partition,
    resume_after: u64,
    checkpoints: &CheckpointStore,
    dlq: &DlqWriter,
    docs_written: &AtomicU64,
    docs_failed: &AtomicU64,
    bytes_written: &AtomicU64,
    retries: &AtomicU64,
    sprawl_throttles: &AtomicU64,
    stop_flag: &AtomicBool,
    sprawl_warned: &AtomicBool,
    batches_since_stats: &mut u64,
    start: Instant,
) -> Result<bool, MigrateError> {
    let mut batch: Vec<Document> = Vec::with_capacity(cfg.batch_size);
    let mut batch_bytes: usize = 0;
    let mut pending_failed: u64 = 0;
    let mut last_offset: u64 = resume_after;
    let mut hit_limit = false;

    let flush_batch = |batch: &mut Vec<Document>,
                       batch_bytes: &mut usize,
                       pending_failed: &mut u64,
                       last_offset: u64,
                       batches_since_stats: &mut u64|
     -> Result<(), MigrateError> {
        if batch.is_empty() && *pending_failed == 0 {
            return Ok(());
        }
        let mut written_now = 0u64;
        if !batch.is_empty() {
            // S3-WAL segment sprawl check every 16 batches per worker (#785).
            if cfg.max_segments_before_throttle > 0 && *batches_since_stats >= 16 {
                *batches_since_stats = 0;
                if let Ok(stats) = sink.namespace_stats(&cfg.namespace) {
                    if stats.segment_count >= cfg.max_segments_before_throttle {
                        sprawl_throttles.fetch_add(1, Ordering::Relaxed);
                        sprawl_warned.store(true, Ordering::Relaxed);
                        if !cfg.quiet {
                            eprintln!(
                                "kosha migrate: throttling ({} segments in {}; threshold {})",
                                stats.segment_count,
                                cfg.namespace,
                                cfg.max_segments_before_throttle
                            );
                        }
                        std::thread::sleep(cfg.throttle_sleep);
                    }
                }
            }

            let (w, r) = sink.write_batch(&cfg.namespace, batch)?;
            *batches_since_stats += 1;
            written_now = w;
            docs_written.fetch_add(w, Ordering::Relaxed);
            bytes_written.fetch_add(*batch_bytes as u64, Ordering::Relaxed);
            retries.fetch_add(r, Ordering::Relaxed);
            batch.clear();
            *batch_bytes = 0;
        }
        let failed_now = *pending_failed;
        *pending_failed = 0;

        checkpoints.record_progress(&partition.id, last_offset, written_now, failed_now)?;

        if !cfg.quiet {
            let total_w = docs_written.load(Ordering::Relaxed);
            if total_w > 0 && total_w % (cfg.batch_size as u64 * 10).max(1000) < written_now.max(1)
            {
                let secs = start.elapsed().as_secs_f64().max(0.001);
                eprintln!(
                    "kosha migrate: {} docs written ({:.0} docs/s, {} failed, {} retries)",
                    total_w,
                    total_w as f64 / secs,
                    docs_failed.load(Ordering::Relaxed),
                    retries.load(Ordering::Relaxed),
                );
            }
        }
        Ok(())
    };

    connector.read_partition(partition, resume_after, &mut |offset, record| {
        if stop_flag.load(Ordering::Relaxed) {
            return Ok(false);
        }
        if let Some(limit) = cfg.limit {
            let current = docs_written.load(Ordering::Relaxed) + batch.len() as u64;
            if current >= limit {
                hit_limit = true;
                stop_flag.store(true, Ordering::Relaxed);
                return Ok(false);
            }
        }
        last_offset = offset;
        match record {
            Ok(doc) => {
                let doc_bytes = estimate_doc_bytes(&doc);
                if !batch.is_empty()
                    && (batch.len() >= cfg.batch_size
                        || batch_bytes + doc_bytes > cfg.max_batch_bytes)
                {
                    flush_batch(
                        &mut batch,
                        &mut batch_bytes,
                        &mut pending_failed,
                        offset.saturating_sub(1),
                        batches_since_stats,
                    )?;
                }
                batch_bytes += doc_bytes;
                batch.push(doc);
            }
            Err(err) => {
                handle_record_error(dlq, &partition.id, offset, &err)?;
                docs_failed.fetch_add(1, Ordering::Relaxed);
                pending_failed += 1;
            }
        }
        Ok(true)
    })?;

    flush_batch(
        &mut batch,
        &mut batch_bytes,
        &mut pending_failed,
        last_offset,
        batches_since_stats,
    )?;

    if !hit_limit && !stop_flag.load(Ordering::Relaxed) {
        checkpoints.mark_completed(&partition.id, last_offset)?;
        Ok(true)
    } else {
        Ok(false)
    }
}

fn handle_record_error(
    dlq: &DlqWriter,
    partition_id: &str,
    offset: u64,
    err: &RecordError,
) -> Result<(), MigrateError> {
    if dlq.is_enabled() {
        dlq.push(partition_id, offset, err)
    } else {
        Err(MigrateError::Source(format!(
            "record error in {partition_id} at offset {offset} (pass --dlq <file> to skip bad records): {}",
            err.reason
        )))
    }
}

fn estimate_doc_bytes(doc: &Document) -> usize {
    let mut n = doc.id.0.len() + 32;
    for f in &doc.fields {
        n += f.name.len() + f.value.len() + 24;
    }
    n
}
