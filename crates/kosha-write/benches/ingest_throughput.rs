//! High-throughput ingest incremental benchmark (docs/design-high-throughput-ingest.md).
//!
//!     ulimit -n 8192 && cargo bench -p kosha-write --bench ingest_throughput
//!
//! Uses realistic high-entropy normalized vectors (xorshift64) + varied text +
//! integer version fields across 12 concurrent namespaces, and runs each Phase V
//! increment back-to-back on identical data so every gain is directly measurable:
//!
//!   0. Baseline: global conditional lock + full-doc lookup + unbuffered upserts + uncompressed 1-stripe WAL
//!   1. +Inc1:    per-namespace conditional lock + batched columnar `latest_fields_for()`
//!   2. +Inc2:    buffered upserts (no synchronous `-upsert-` segment builds on ID collisions)
//!   3. +Inc3a:   async WAL-only ingest (`flush_threshold=MAX`) + Zstd v4 WAL compression (1 stripe)
//!   4. +Inc3b:   8-stripe partitioned Zstd WAL (`StripedWalWriter`, concurrent S3 PUTs)
//!   5. Drain:    sequential 1-stripe WAL drain vs parallel 8-worker 8-stripe WAL drain
//!   6. Collide:  100% flushed-ID conditional updates (before vs after Inc1+Inc2)
//!
//! Environment knobs:
//!   - `KOSHA_BENCH_S3_PUT_MS`   (default 25): simulated per-PUT RTT in ms
//!   - `KOSHA_BENCH_S3_MBPS`     (default 100): simulated S3 upload bandwidth in MB/s
//!   - `KOSHA_BENCH_DIM`         (default 512): vector dimension per doc
//!   - `KOSHA_BENCH_BATCH_DOCS`  (default 200): docs per write batch
//!   - `KOSHA_BENCH_BATCHES`     (default 6): batches per worker namespace

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

use kosha_core::{
    ConditionOp, Document, DocumentId, Field, KoshaError, NamespaceId, WriteCondition,
};
use kosha_write::object_wal::{MemoryObjectBackend, ObjectWalStore, WalObjectBackend};
use kosha_write::wal::{GroupCommitConfig, StripedWalReader, WalCompression, WalReader, WalStore};
use kosha_write::Indexer;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn percentile(sorted: &[Duration], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 * p).ceil() as usize).clamp(1, sorted.len()) - 1;
    sorted[idx].as_secs_f64() * 1000.0
}

/// In-memory object backend that simulates S3 PUT latency (`base_ms + bytes / mbps`)
/// and tracks total PUT count and bytes uploaded.
#[derive(Debug, Clone)]
struct SimulatedS3Backend {
    inner: MemoryObjectBackend,
    base_put_ms: u64,
    mbps: u64,
    puts: Arc<AtomicUsize>,
    put_bytes: Arc<AtomicU64>,
}

impl SimulatedS3Backend {
    fn new(base_put_ms: u64, mbps: u64) -> Self {
        Self {
            inner: MemoryObjectBackend::new(),
            base_put_ms,
            mbps: mbps.max(1),
            puts: Arc::new(AtomicUsize::new(0)),
            put_bytes: Arc::new(AtomicU64::new(0)),
        }
    }

    fn reset_counters(&self) {
        self.puts.store(0, Ordering::Relaxed);
        self.put_bytes.store(0, Ordering::Relaxed);
    }

    fn simulate_put(&self, len: usize) {
        self.puts.fetch_add(1, Ordering::Relaxed);
        self.put_bytes.fetch_add(len as u64, Ordering::Relaxed);
        let transfer_us = (len as u64 * 1_000_000) / (self.mbps * 1_000_000);
        let total = Duration::from_millis(self.base_put_ms) + Duration::from_micros(transfer_us);
        if !total.is_zero() {
            std::thread::sleep(total);
        }
    }
}

impl WalObjectBackend for SimulatedS3Backend {
    fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<(), KoshaError> {
        self.simulate_put(body.len());
        self.inner.put_if_absent(key, body)
    }

    fn put(&self, key: &str, body: &[u8]) -> Result<(), KoshaError> {
        self.simulate_put(body.len());
        self.inner.put(key, body)
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, KoshaError> {
        self.inner.get(key)
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>, KoshaError> {
        self.inner.list(prefix)
    }

    fn delete(&self, keys: &[String]) -> Result<(), KoshaError> {
        self.inner.delete(keys)
    }
}

const VOCAB: [&str; 32] = [
    "agreement",
    "plaintiff",
    "defendant",
    "deposition",
    "exhibit",
    "contract",
    "indemnity",
    "breach",
    "damages",
    "settlement",
    "motion",
    "summary",
    "judgment",
    "witness",
    "testimony",
    "discovery",
    "privilege",
    "counsel",
    "affidavit",
    "subpoena",
    "jurisdiction",
    "statute",
    "liability",
    "clause",
    "amendment",
    "arbitration",
    "fiduciary",
    "negligence",
    "remedy",
    "warrant",
    "hearing",
    "transcript",
];

/// High-entropy realistic legal document batch with incompressible float32 unit
/// embeddings and varied natural-language prose.
fn make_batch(
    ns_idx: usize,
    batch_idx: usize,
    docs: usize,
    dim: usize,
    version: i64,
) -> Vec<Document> {
    (0..docs)
        .map(|d| {
            let mut state: u64 = ((ns_idx as u64 + 1) << 40)
                ^ ((batch_idx as u64 + 1) << 20)
                ^ (d as u64 + 0x9e37_79b9_7f4a_7c15);
            let mut next_u64 = || {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state
            };
            let mut body = String::with_capacity(1024);
            for _ in 0..110 {
                let w = VOCAB[(next_u64() as usize) % VOCAB.len()];
                body.push_str(w);
                body.push(' ');
            }
            let mut vec = Vec::with_capacity(dim);
            let mut norm_sq = 0.0f32;
            for _ in 0..dim {
                // Uniform in [-1, 1] with full float32 mantissa entropy.
                let bits = (next_u64() >> 40) as f32 / ((1u32 << 24) as f32);
                let v = bits * 2.0 - 1.0;
                norm_sq += v * v;
                vec.push(v);
            }
            let inv_norm = norm_sq.sqrt().max(1e-6).recip();
            for v in &mut vec {
                *v *= inv_norm;
            }
            Document {
                id: DocumentId(format!("ns{ns_idx}-b{batch_idx}-d{d}")),
                fields: vec![
                    Field::text("body", body),
                    Field::integer("version", version),
                    Field::keyword("matter", format!("matter-{ns_idx}")),
                    Field::vector("embedding", vec),
                ],
            }
        })
        .collect()
}

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let dir =
        std::env::temp_dir().join(format!("kosha-ingest-bench-{tag}-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn print_row(
    scenario: &str,
    total_rows: usize,
    elapsed: Duration,
    latencies: &mut [Duration],
    s3_puts: usize,
    s3_bytes: u64,
    extra: &str,
) {
    latencies.sort_unstable();
    let secs = elapsed.as_secs_f64().max(1e-9);
    let rows_s = total_rows as f64 / secs;
    let mb_s = (s3_bytes as f64 / 1e6) / secs;
    println!(
        "{scenario:<32} rows={total_rows:<6} rows/s={rows_s:>8.1} wal_MB={:<6.2} wal_MB/s={mb_s:>6.1} p50={:>7.1}ms p90={:>7.1}ms p99={:>7.1}ms puts={s3_puts:<4} {extra}",
        s3_bytes as f64 / 1e6,
        percentile(latencies, 0.50),
        percentile(latencies, 0.90),
        percentile(latencies, 0.99),
    );
}

struct MultiNsRunConfig<'a> {
    label: &'a str,
    global_lock: bool,
    columnar_lookup: bool,
    buffered_upserts: bool,
    compression: WalCompression,
    stripes: usize,
    flush_threshold: usize,
    wal_group_bytes: usize,
}

fn run_multi_ns_increment(
    cfg: &MultiNsRunConfig<'_>,
    put_ms: u64,
    mbps: u64,
    dim: usize,
    batch_docs: usize,
    batches: usize,
    measure_drain: Option<usize>,
) -> f64 {
    let workers = 12usize;
    let dir = temp_dir(cfg.label);
    let backend = SimulatedS3Backend::new(put_ms, mbps);
    let stores: Vec<Arc<dyn WalStore>> = (0..cfg.stripes)
        .map(|i| {
            let name = if cfg.stripes == 1 {
                format!("bench-{}", cfg.label)
            } else {
                format!("bench-{}-s{i}", cfg.label)
            };
            Arc::new(ObjectWalStore::new(Arc::new(backend.clone()), &name).unwrap())
                as Arc<dyn WalStore>
        })
        .collect();
    let wal_cfg = GroupCommitConfig {
        max_delay: Duration::from_millis(2),
        max_bytes: cfg.wal_group_bytes,
        compression: cfg.compression,
        ..GroupCommitConfig::default()
    };
    let indexer = Arc::new(
        Indexer::with_wal_stores_and_config(dir.clone(), stores.clone(), wal_cfg)
            .unwrap()
            .with_flush_threshold(cfg.flush_threshold)
            .with_buffered_upserts(cfg.buffered_upserts),
    );

    // Seed 1 flushed batch per namespace so 50% of conditional batches hit flushed segments.
    for w in 0..workers {
        let ns = NamespaceId(format!("tenant/ns-{w}"));
        let docs = make_batch(w, 0, batch_docs, dim, 1);
        indexer.index_documents(ns.clone(), docs).unwrap();
        indexer.flush_namespace(&ns).unwrap();
    }
    backend.reset_counters();

    let cond = WriteCondition {
        field: Some("version".into()),
        op: Some(ConditionOp::Lt),
        reference: Some("new".into()),
        not_exists: false,
    };

    let prebuilt: Vec<Vec<Vec<Document>>> = (0..workers)
        .map(|w| {
            (0..batches)
                .map(|b| {
                    if b % 2 == 0 {
                        make_batch(w, 0, batch_docs, dim, (b as i64) + 2)
                    } else {
                        make_batch(w, b + 1, batch_docs, dim, 1)
                    }
                })
                .collect()
        })
        .collect();

    let global_mu = Arc::new(Mutex::new(()));
    let per_ns_mu: Arc<Vec<Mutex<()>>> = Arc::new((0..workers).map(|_| Mutex::new(())).collect());
    let barrier = Arc::new(Barrier::new(workers));
    let latencies = Arc::new(Mutex::new(Vec::with_capacity(workers * batches)));
    let started = Instant::now();
    std::thread::scope(|s| {
        for (w, worker_batches) in prebuilt.into_iter().enumerate() {
            let indexer = Arc::clone(&indexer);
            let barrier = Arc::clone(&barrier);
            let latencies = Arc::clone(&latencies);
            let cond = cond.clone();
            let global_mu = Arc::clone(&global_mu);
            let per_ns_mu = Arc::clone(&per_ns_mu);
            let global_lock = cfg.global_lock;
            let columnar_lookup = cfg.columnar_lookup;
            s.spawn(move || {
                let ns = NamespaceId(format!("tenant/ns-{w}"));
                barrier.wait();
                let mut local = Vec::with_capacity(worker_batches.len());
                for docs in worker_batches {
                    let t0 = Instant::now();
                    let _g = if global_lock {
                        Some(global_mu.lock().unwrap())
                    } else {
                        None
                    };
                    let _n = if !global_lock {
                        Some(per_ns_mu[w].lock().unwrap())
                    } else {
                        None
                    };
                    let ids: Vec<DocumentId> = docs.iter().map(|d| d.id.clone()).collect();
                    let latest = if columnar_lookup {
                        indexer
                            .latest_fields_for(&ns, &ids, cond.field.as_deref())
                            .unwrap()
                    } else {
                        indexer.latest_fields(&ns, &ids).unwrap()
                    };
                    let kept: Vec<Document> = docs
                        .into_iter()
                        .filter(|d| cond.holds(latest.get(&d.id).map(Vec::as_slice), &d.fields))
                        .collect();
                    if !kept.is_empty() {
                        indexer.index_documents(ns.clone(), kept).unwrap();
                    }
                    local.push(t0.elapsed());
                }
                latencies.lock().unwrap().extend(local);
            });
        }
    });
    let elapsed = started.elapsed();
    let total_rows = workers * batches * batch_docs;
    let rows_s = total_rows as f64 / elapsed.as_secs_f64().max(1e-9);
    let mut lats = latencies.lock().unwrap().clone();
    print_row(
        cfg.label,
        total_rows,
        elapsed,
        &mut lats,
        backend.puts.load(Ordering::Relaxed),
        backend.put_bytes.load(Ordering::Relaxed),
        &format!("stripes={}", cfg.stripes),
    );

    if let Some(drain_workers) = measure_drain {
        let dir_idx = temp_dir(&format!("{}-drain", cfg.label));
        // Readers stop at the WAL frontier, which advances in the background.
        indexer.sync_wal_frontier().unwrap();
        let drain_start = Instant::now();
        if drain_workers == 1 && cfg.stripes == 1 {
            let reader = WalReader::open(Arc::clone(&stores[0])).unwrap().unwrap();
            let origin = reader.origin().to_owned();
            let pending = reader.discover_pending(&HashMap::new()).unwrap();
            let idx_pod = Indexer::new(dir_idx.clone()).with_flush_threshold(usize::MAX);
            for (ns, _) in &pending {
                let (_, records) = reader.read_namespace_tail(ns, 0).unwrap();
                idx_pod.index_wal_records(ns, &origin, &records).unwrap();
            }
            let drain_elapsed = drain_start.elapsed();
            println!(
                "  -> {:<27} rows={total_rows:<6} rows/s={:>8.1} drain_ms={:.1}ms pending_ns={} workers=1",
                "wal_drain_sequential",
                total_rows as f64 / drain_elapsed.as_secs_f64().max(1e-9),
                drain_elapsed.as_secs_f64() * 1000.0,
                pending.len(),
            );
        } else {
            let reader = StripedWalReader::open(&stores).unwrap();
            let pending = reader.discover_pending(&HashMap::new()).unwrap();
            let idx_pod = Arc::new(Indexer::new(dir_idx.clone()).with_flush_threshold(usize::MAX));
            let cursor = AtomicUsize::new(0);
            let actual_workers = drain_workers.min(pending.len()).max(1);
            std::thread::scope(|s| {
                for _ in 0..actual_workers {
                    let pending = &pending;
                    let reader = &reader;
                    let idx_pod = Arc::clone(&idx_pod);
                    let cursor = &cursor;
                    s.spawn(move || loop {
                        let i = cursor.fetch_add(1, Ordering::Relaxed);
                        let Some((ns, _)) = pending.get(i) else {
                            break;
                        };
                        let origin = reader.origin_for(ns).unwrap();
                        let (_, records) = reader.read_namespace_tail(ns, 0).unwrap();
                        idx_pod.index_wal_records(ns, origin, &records).unwrap();
                    });
                }
            });
            let drain_elapsed = drain_start.elapsed();
            println!(
                "  -> {:<27} rows={total_rows:<6} rows/s={:>8.1} drain_ms={:.1}ms pending_ns={} workers={actual_workers}",
                "wal_drain_parallel",
                total_rows as f64 / drain_elapsed.as_secs_f64().max(1e-9),
                drain_elapsed.as_secs_f64() * 1000.0,
                pending.len(),
            );
        }
        std::fs::remove_dir_all(dir_idx).ok();
    }

    std::fs::remove_dir_all(dir).ok();
    rows_s
}

/// Focused collision benchmark: 4 namespaces conditionally updating 100% existing flushed docs.
#[allow(clippy::too_many_arguments)]
fn bench_flushed_update_compare(
    label: &str,
    put_ms: u64,
    mbps: u64,
    dim: usize,
    batch_docs: usize,
    columnar_lookup: bool,
    buffered_upserts: bool,
    compression: WalCompression,
) {
    let workers = 4usize;
    let rounds = 4usize;
    let dir = temp_dir(label);
    let backend = SimulatedS3Backend::new(put_ms, mbps);
    let store: Arc<dyn WalStore> =
        Arc::new(ObjectWalStore::new(Arc::new(backend.clone()), label).unwrap());
    let wal_cfg = GroupCommitConfig {
        max_delay: Duration::from_millis(2),
        max_bytes: 16 * 1024 * 1024,
        compression,
        ..GroupCommitConfig::default()
    };
    let indexer = Arc::new(
        Indexer::with_wal_stores_and_config(dir.clone(), vec![store], wal_cfg)
            .unwrap()
            .with_flush_threshold(4_000)
            .with_buffered_upserts(buffered_upserts),
    );
    for w in 0..workers {
        let ns = NamespaceId(format!("tenant/ns-{w}"));
        for seg in 0..2 {
            let docs = make_batch(w, seg, batch_docs, dim, 1);
            indexer.index_documents(ns.clone(), docs).unwrap();
            indexer.flush_namespace(&ns).unwrap();
        }
    }
    backend.reset_counters();
    let cond = WriteCondition {
        field: Some("version".into()),
        op: Some(ConditionOp::Lt),
        reference: Some("new".into()),
        not_exists: false,
    };
    let barrier = Arc::new(Barrier::new(workers));
    let latencies = Arc::new(Mutex::new(Vec::with_capacity(workers * rounds)));
    let lookup_us = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    std::thread::scope(|s| {
        for w in 0..workers {
            let indexer = Arc::clone(&indexer);
            let barrier = Arc::clone(&barrier);
            let latencies = Arc::clone(&latencies);
            let lookup_us = Arc::clone(&lookup_us);
            let cond = cond.clone();
            s.spawn(move || {
                let ns = NamespaceId(format!("tenant/ns-{w}"));
                let batches: Vec<Vec<Document>> = (0..rounds)
                    .map(|r| make_batch(w, r % 2, batch_docs, dim, (r as i64) + 2))
                    .collect();
                barrier.wait();
                let mut local = Vec::with_capacity(rounds);
                for docs in batches {
                    let t0 = Instant::now();
                    let ids: Vec<DocumentId> = docs.iter().map(|d| d.id.clone()).collect();
                    let latest = if columnar_lookup {
                        indexer
                            .latest_fields_for(&ns, &ids, cond.field.as_deref())
                            .unwrap()
                    } else {
                        indexer.latest_fields(&ns, &ids).unwrap()
                    };
                    lookup_us.fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
                    let kept: Vec<Document> = docs
                        .into_iter()
                        .filter(|d| cond.holds(latest.get(&d.id).map(Vec::as_slice), &d.fields))
                        .collect();
                    indexer.index_documents(ns.clone(), kept).unwrap();
                    local.push(t0.elapsed());
                }
                latencies.lock().unwrap().extend(local);
            });
        }
    });
    let elapsed = started.elapsed();
    let total_segs: usize = (0..workers)
        .map(|w| {
            indexer
                .manifest_cloned(&NamespaceId(format!("tenant/ns-{w}")))
                .map_or(0, |m| m.segments.len())
        })
        .sum();
    let mut lats = latencies.lock().unwrap().clone();
    print_row(
        label,
        workers * rounds * batch_docs,
        elapsed,
        &mut lats,
        backend.puts.load(Ordering::Relaxed),
        backend.put_bytes.load(Ordering::Relaxed),
        &format!(
            "lookup_sum={:.1}ms segs={total_segs}",
            lookup_us.load(Ordering::Relaxed) as f64 / 1000.0
        ),
    );
    std::fs::remove_dir_all(dir).ok();
}

fn main() {
    let put_ms: u64 = env("KOSHA_BENCH_S3_PUT_MS", 25);
    let mbps: u64 = env("KOSHA_BENCH_S3_MBPS", 100);
    let dim: usize = env("KOSHA_BENCH_DIM", 512);
    let batch_docs: usize = env("KOSHA_BENCH_BATCH_DOCS", 200);
    let batches: usize = env("KOSHA_BENCH_BATCHES", 6);
    println!(
        "=== Kosha High-Throughput Ingest Incremental Benchmark (high-entropy unit vectors, put={put_ms}ms bw={mbps}MB/s dim={dim} batch={batch_docs}x{batches}) ==="
    );

    let base = run_multi_ns_increment(
        &MultiNsRunConfig {
            label: "0_baseline_global_uncomp",
            global_lock: true,
            columnar_lookup: false,
            buffered_upserts: false,
            compression: WalCompression::None,
            stripes: 1,
            flush_threshold: 1_000,
            wal_group_bytes: 4 * 1024 * 1024,
        },
        put_ms,
        mbps,
        dim,
        batch_docs,
        batches,
        None,
    );

    let inc1 = run_multi_ns_increment(
        &MultiNsRunConfig {
            label: "1_inc1_per_ns_lock_columnar",
            global_lock: false,
            columnar_lookup: true,
            buffered_upserts: false,
            compression: WalCompression::None,
            stripes: 1,
            flush_threshold: 1_000,
            wal_group_bytes: 4 * 1024 * 1024,
        },
        put_ms,
        mbps,
        dim,
        batch_docs,
        batches,
        None,
    );

    let inc2 = run_multi_ns_increment(
        &MultiNsRunConfig {
            label: "2_inc2_buffered_upserts",
            global_lock: false,
            columnar_lookup: true,
            buffered_upserts: true,
            compression: WalCompression::None,
            stripes: 1,
            flush_threshold: 2_000,
            wal_group_bytes: 16 * 1024 * 1024,
        },
        put_ms,
        mbps,
        dim,
        batch_docs,
        batches,
        None,
    );

    let inc3a = run_multi_ns_increment(
        &MultiNsRunConfig {
            label: "3_inc3a_zstd_async_1stripe",
            global_lock: false,
            columnar_lookup: true,
            buffered_upserts: true,
            compression: WalCompression::Zstd(1),
            stripes: 1,
            flush_threshold: usize::MAX,
            wal_group_bytes: 16 * 1024 * 1024,
        },
        put_ms,
        mbps,
        dim,
        batch_docs,
        batches,
        Some(1),
    );

    let inc3b = run_multi_ns_increment(
        &MultiNsRunConfig {
            label: "4_inc3b_zstd_async_8stripes",
            global_lock: false,
            columnar_lookup: true,
            buffered_upserts: true,
            compression: WalCompression::Zstd(1),
            stripes: 8,
            flush_threshold: usize::MAX,
            wal_group_bytes: 16 * 1024 * 1024,
        },
        put_ms,
        mbps,
        dim,
        batch_docs,
        batches,
        Some(8),
    );

    println!(
        "\nSummary speedup vs baseline ({base:.1} rows/s): Inc1={:.2}x | Inc2={:.2}x | Inc3a={:.2}x | Inc3b={:.2}x\n",
        inc1 / base,
        inc2 / base,
        inc3a / base,
        inc3b / base,
    );

    println!("--- 100% Flushed-ID Conditional Update Comparison ---");
    bench_flushed_update_compare(
        "6a_flushed_update_before",
        put_ms,
        mbps,
        dim,
        batch_docs,
        false,
        false,
        WalCompression::None,
    );
    bench_flushed_update_compare(
        "6b_flushed_update_after",
        put_ms,
        mbps,
        dim,
        batch_docs,
        true,
        true,
        WalCompression::Zstd(1),
    );
}
