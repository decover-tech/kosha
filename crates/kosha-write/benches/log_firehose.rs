//! Sustained log-ingest firehose for one namespace (#703): many producer
//! threads index small (~200 B) structured log events while a flusher
//! thread flushes on a fixed interval, the way the server's
//! `KOSHA_FLUSH_MAX_AGE_MS` timer does. Before each batch a producer checks
//! the namespace's unindexed backlog against a cap, as the server's
//! `KOSHA_MAX_UNINDEXED_*` backpressure does before answering 429; a batch
//! over the cap counts as rejected and the producer backs off.
//!
//! Reports accepted events/sec, rejected batches and when rejections
//! started, and a per-second timeline of events, segment count and
//! unindexed backlog, so the point where flushing stops keeping up is
//! visible. Same conventions as `sustained_concurrent_flush`
//! (`KOSHA_BENCH_*` knobs, `KOSHA_BENCH_JSON` for a machine-readable report).
//!
//! ```text
//! cargo bench -p kosha-write --bench log_firehose
//! KOSHA_BENCH_THREADS=16 KOSHA_BENCH_DURATION_SECS=60 KOSHA_BENCH_MAX_UNINDEXED_DOCS=200000 \
//!   cargo bench -p kosha-write --bench log_firehose
//! ```

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

use kosha_core::{Document, DocumentId, Field, NamespaceId};
use kosha_write::Indexer;

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_bool(key: &str, default: bool) -> bool {
    match std::env::var(key).as_deref() {
        Ok("1" | "true" | "TRUE") => true,
        Ok("0" | "false" | "FALSE") => false,
        _ => default,
    }
}

const LEVELS: &[&str] = &["INFO", "INFO", "INFO", "INFO", "WARN", "ERROR", "DEBUG"];
const SERVICES: &[&str] = &["api", "auth", "billing", "search", "ingest", "web"];
const PATHS: &[&str] = &["/v1/search", "/v1/index", "/login", "/healthz", "/v1/stats"];

/// One small structured log event, like a Fluent Bit / Vector record.
fn log_event(thread_id: usize, seq: u64) -> Document {
    let n = thread_id as u64 * 1_000_003 + seq;
    let ms = seq % 86_400_000;
    let timestamp = format!(
        "2026-12-01T{:02}:{:02}:{:02}.{:03}Z",
        ms / 3_600_000,
        ms / 60_000 % 60,
        ms / 1000 % 60,
        ms % 1000
    );
    let status = [200, 200, 200, 201, 304, 404, 500][(n % 7) as usize];
    let path = PATHS[(n % PATHS.len() as u64) as usize];
    Document {
        id: DocumentId(format!("t{thread_id}-{seq}")),
        fields: vec![
            Field::date_val("@timestamp", timestamp),
            Field::keyword("level", LEVELS[(n % LEVELS.len() as u64) as usize]),
            Field::keyword(
                "service",
                SERVICES[(n / 7 % SERVICES.len() as u64) as usize],
            ),
            Field::keyword("host", format!("node-{}", n % 32)),
            Field::integer("status", status),
            Field::float_val("latency_ms", (n % 5000) as f64 / 10.0),
            Field::text(
                "message",
                format!("GET {path} returned {status} for request {n:x}"),
            ),
        ],
    }
}

struct Sample {
    secs: f64,
    accepted: u64,
    rejected_batches: u64,
    segments: usize,
    unindexed_docs: usize,
}

fn main() {
    let threads = env_usize("KOSHA_BENCH_THREADS", 8);
    let duration_secs = env_usize("KOSHA_BENCH_DURATION_SECS", 20);
    let batch_size = env_usize("KOSHA_BENCH_BATCH_SIZE", 500);
    let flush_interval_ms = env_usize("KOSHA_BENCH_FLUSH_INTERVAL_MS", 1000);
    let max_unindexed_docs = env_usize("KOSHA_BENCH_MAX_UNINDEXED_DOCS", 100_000);
    let wal_enabled = env_bool("KOSHA_BENCH_WAL_ENABLED", true);
    let adaptive_flush = env_bool("KOSHA_BENCH_ADAPTIVE_FLUSH", false);
    let append_only = env_bool("KOSHA_BENCH_APPEND_ONLY", false);
    let compact_enabled = env_bool("KOSHA_BENCH_COMPACT", false);
    // The server's `Retry-After` on a backpressure 429 is 1s; a shipper
    // usually retries sooner with jittered backoff.
    let backoff_ms = env_usize("KOSHA_BENCH_BACKOFF_MS", 50);

    let root: PathBuf =
        std::env::temp_dir().join(format!("kosha-bench-log-firehose-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let mut indexer = Indexer::new(root.clone())
        .with_wal(wal_enabled)
        .with_adaptive_flush(adaptive_flush, 50_000);
    if let Ok(threshold) = std::env::var("KOSHA_BENCH_FLUSH_THRESHOLD") {
        indexer =
            indexer.with_flush_threshold(threshold.parse().expect("KOSHA_BENCH_FLUSH_THRESHOLD"));
    }
    let idx = Arc::new(indexer);
    let ns = NamespaceId("logs".into());

    eprintln!(
        "log firehose: {threads} threads x {duration_secs}s, batch_size={batch_size}, \
         flush_interval={flush_interval_ms}ms, max_unindexed_docs={max_unindexed_docs}, \
         wal_enabled={wal_enabled}, adaptive_flush={adaptive_flush}, append_only={append_only}, \
         compact={compact_enabled}"
    );

    let stop = Arc::new(AtomicBool::new(false));
    let accepted = Arc::new(AtomicU64::new(0));
    let rejected = Arc::new(AtomicU64::new(0));
    let index_errors = Arc::new(AtomicU64::new(0));
    let first_rejection = Arc::new(Mutex::new(None::<f64>));
    let barrier = Arc::new(Barrier::new(threads + 1));
    let t_start = Arc::new(Mutex::new(None::<Instant>));

    let producers: Vec<_> = (0..threads)
        .map(|thread_id| {
            let (idx, ns, stop) = (idx.clone(), ns.clone(), stop.clone());
            let (accepted, rejected, index_errors) =
                (accepted.clone(), rejected.clone(), index_errors.clone());
            let (first_rejection, barrier, t_start) =
                (first_rejection.clone(), barrier.clone(), t_start.clone());
            std::thread::spawn(move || {
                barrier.wait();
                let started = t_start.lock().unwrap().unwrap();
                let mut seq = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    if idx.unindexed_usage(&ns).0 >= max_unindexed_docs {
                        rejected.fetch_add(1, Ordering::Relaxed);
                        first_rejection
                            .lock()
                            .unwrap()
                            .get_or_insert(started.elapsed().as_secs_f64());
                        std::thread::sleep(Duration::from_millis(backoff_ms as u64));
                        continue;
                    }
                    let batch: Vec<_> = (0..batch_size)
                        .map(|i| log_event(thread_id, seq + i as u64))
                        .collect();
                    seq += batch_size as u64;
                    let res = if append_only {
                        idx.index_documents_append_only(ns.clone(), batch)
                    } else {
                        idx.index_documents(ns.clone(), batch)
                    };
                    match res {
                        Ok(_) => {
                            accepted.fetch_add(batch_size as u64, Ordering::Relaxed);
                        }
                        Err(_) => {
                            index_errors.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            })
        })
        .collect();

    let flusher = {
        let (idx, ns, stop) = (idx.clone(), ns.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut flushes = 0u64;
            let mut flush_ms = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(flush_interval_ms as u64));
                let t = Instant::now();
                if idx.flush_namespace(&ns).is_ok() {
                    flushes += 1;
                    flush_ms.push(t.elapsed().as_secs_f64() * 1e3);
                }
            }
            (flushes, flush_ms)
        })
    };

    let compactor = compact_enabled.then(|| {
        let (idx, ns, stop) = (idx.clone(), ns.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut cycles = 0u64;
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(250));
                if let Ok(res) = idx.compact_namespace(&ns) {
                    if res.merged {
                        cycles += 1;
                    }
                }
            }
            cycles
        })
    });

    *t_start.lock().unwrap() = Some(Instant::now());
    barrier.wait();
    let started = t_start.lock().unwrap().unwrap();
    let mut timeline = Vec::new();
    for second in 1..=duration_secs {
        let next = started + Duration::from_secs(second as u64);
        std::thread::sleep(next.saturating_duration_since(Instant::now()));
        timeline.push(Sample {
            secs: started.elapsed().as_secs_f64(),
            accepted: accepted.load(Ordering::Relaxed),
            rejected_batches: rejected.load(Ordering::Relaxed),
            segments: idx.manifest(&ns).map_or(0, |m| m.segments.len()),
            unindexed_docs: idx.unindexed_usage(&ns).0,
        });
    }
    stop.store(true, Ordering::Relaxed);
    for producer in producers {
        producer.join().unwrap();
    }
    let wall = started.elapsed().as_secs_f64();
    let (flushes, mut flush_ms) = flusher.join().unwrap();
    let compactions = compactor.map_or(0, |h| h.join().unwrap());
    let t_drain = Instant::now();
    idx.flush_namespace(&ns).ok();
    let drain_ms = t_drain.elapsed().as_secs_f64() * 1e3;
    let wal_bytes: u64 = std::fs::read_dir(root.join("_wal"))
        .map(|entries| {
            entries
                .flatten()
                .filter_map(|e| e.metadata().ok())
                .filter(|m| m.is_file())
                .map(|m| m.len())
                .sum()
        })
        .unwrap_or(0);

    let accepted = accepted.load(Ordering::Relaxed);
    let rejected = rejected.load(Ordering::Relaxed);
    let index_errors = index_errors.load(Ordering::Relaxed);
    let first_rejection = *first_rejection.lock().unwrap();
    let manifest = idx.manifest(&ns);
    let segments = manifest.as_ref().map_or(0, |m| m.segments.len());
    let manifest_docs: u64 = manifest.as_ref().map_or(0, |m| {
        m.segments.iter().map(|e| u64::from(e.doc_count)).sum()
    });
    let events_per_sec = accepted as f64 / wall;
    flush_ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let pct = |p: f64| {
        flush_ms
            .get(((p / 100.0 * flush_ms.len() as f64).ceil() as usize).saturating_sub(1))
            .copied()
            .unwrap_or(0.0)
    };

    println!();
    println!(
        "{:>6} {:>12} {:>10} {:>9} {:>10}",
        "t(s)", "events", "rejected", "segments", "unindexed"
    );
    for s in &timeline {
        println!(
            "{:>6.1} {:>12} {:>10} {:>9} {:>10}",
            s.secs, s.accepted, s.rejected_batches, s.segments, s.unindexed_docs
        );
    }
    println!();
    println!("accepted:       {events_per_sec:>10.0} events/sec ({accepted} events / {wall:.2}s)");
    println!(
        "rejected:       {rejected} batch(es), first at {}",
        first_rejection.map_or("never".to_string(), |t| format!("{t:.1}s"))
    );
    println!("index errors:   {index_errors}");
    println!(
        "flushes:        {flushes}  p50={:.1}ms p99={:.1}ms max={:.1}ms  final drain={drain_ms:.1}ms",
        pct(50.0),
        pct(99.0),
        flush_ms.last().copied().unwrap_or(0.0)
    );
    println!("segments:       {segments}  ({manifest_docs} docs, compactions={compactions})");
    println!(
        "wal on disk:    {:.2} MB ({:.1} B/event)",
        wal_bytes as f64 / (1024.0 * 1024.0),
        if accepted > 0 {
            wal_bytes as f64 / accepted as f64
        } else {
            0.0
        }
    );

    if let Ok(path) = std::env::var("KOSHA_BENCH_JSON") {
        let report = serde_json::json!({
            "schema": 1,
            "config": {
                "threads": threads,
                "duration_secs": duration_secs,
                "batch_size": batch_size,
                "flush_interval_ms": flush_interval_ms,
                "max_unindexed_docs": max_unindexed_docs,
                "wal_enabled": wal_enabled,
                "backoff_ms": backoff_ms,
            },
            "events_accepted": accepted,
            "events_per_sec": events_per_sec,
            "wall_secs": wall,
            "rejected_batches": rejected,
            "first_rejection_secs": first_rejection,
            "index_errors": index_errors,
            "flushes": flushes,
            "flush_p50_ms": pct(50.0),
            "flush_p99_ms": pct(99.0),
            "final_drain_ms": drain_ms,
            "segments": segments,
            "manifest_docs": manifest_docs,
            "timeline": timeline.iter().map(|s| serde_json::json!({
                "secs": s.secs,
                "events": s.accepted,
                "rejected_batches": s.rejected_batches,
                "segments": s.segments,
                "unindexed_docs": s.unindexed_docs,
            })).collect::<Vec<_>>(),
        });
        std::fs::write(&path, serde_json::to_string_pretty(&report).unwrap())
            .unwrap_or_else(|e| panic!("write KOSHA_BENCH_JSON={path}: {e}"));
        eprintln!("wrote JSON report to {path}");
    }
    let _ = std::fs::remove_dir_all(&root);
}
