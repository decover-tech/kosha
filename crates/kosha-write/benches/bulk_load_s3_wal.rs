//! Bulk load through the `Indexer` on a slow object-store WAL (#785).
//!
//!     cargo bench -p kosha-write --bench bulk_load_s3_wal
//!
//! Unlike `s3_wal_ack` (which drives a bare `WalWriter`), every write here
//! goes through `Indexer::index_documents`: the per-namespace write lock,
//! the WAL append, the buffer and the threshold flush. The WAL runs on the
//! in-memory object store with a simulated PUT cost of
//! `KOSHA_BENCH_S3_PUT_MS` (default 1000, the production p50 #785
//! reported) plus the body at `KOSHA_BENCH_S3_MBPS` (default 100 MB/s).
//!
//! Scenarios, `KOSHA_BENCH_WRITERS` (default 16) concurrent writers each:
//! - `1 ns`:  every writer on one namespace (a split backfill)
//! - `N ns`:  one namespace per writer
//!
//! Each writer sends `KOSHA_BENCH_WRITES` (default 4) batches of
//! `KOSHA_BENCH_BATCH_DOCS` (default 500) documents of ~200 B text plus a
//! `KOSHA_BENCH_DIM`-dimension vector (default 0: none). Flushes trigger at
//! `KOSHA_BENCH_FLUSH_THRESHOLD` documents (default 1000, the server's
//! `KOSHA_FLUSH_THRESHOLD` default) or `KOSHA_BENCH_FLUSH_BYTES` (default
//! 64 MiB, `KOSHA_FLUSH_BYTES`'s). `KOSHA_BENCH_STRIPES` (default 1) is
//! `KOSHA_WAL_STRIPES`; `KOSHA_WAL_GROUP_COMMIT_MS` applies as in the
//! server. Prints rows/s, p50/p99 acknowledgement latency, WAL PUTs and
//! segments written.
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use kosha_core::{Document, DocumentId, Field, NamespaceId};
use kosha_write::object_wal::{MemoryObjectBackend, ObjectWalStore};
use kosha_write::wal::{GroupCommitConfig, WalStore};
use kosha_write::Indexer;

fn env<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn batch(writer: usize, n: usize, docs: usize, dim: usize) -> Vec<Document> {
    (0..docs)
        .map(|d| {
            let mut fields = vec![Field::text(
                "body",
                format!("writer {writer} batch {n} doc {d} ") + &"lorem ipsum dolor ".repeat(10),
            )];
            if dim > 0 {
                fields.push(Field::vector(
                    "embedding",
                    (0..dim).map(|i| ((i + d + n) % 97) as f32 * 0.01).collect(),
                ));
            }
            Document {
                id: DocumentId(format!("w{writer}-{n}-{d}")),
                fields,
            }
        })
        .collect()
}

fn percentile(sorted: &[Duration], p: f64) -> f64 {
    let i = ((sorted.len() as f64 * p).ceil() as usize).clamp(1, sorted.len()) - 1;
    sorted[i].as_secs_f64() * 1e3
}

fn main() {
    let put_ms: u64 = env("KOSHA_BENCH_S3_PUT_MS", 1000);
    let mbps: u64 = env("KOSHA_BENCH_S3_MBPS", 100);
    let writers: usize = env("KOSHA_BENCH_WRITERS", 16);
    let writes: usize = env("KOSHA_BENCH_WRITES", 4);
    let docs: usize = env("KOSHA_BENCH_BATCH_DOCS", 500);
    let dim: usize = env("KOSHA_BENCH_DIM", 0);
    let threshold: usize = env("KOSHA_BENCH_FLUSH_THRESHOLD", 1000);
    let flush_bytes: u64 = env("KOSHA_BENCH_FLUSH_BYTES", kosha_write::DEFAULT_FLUSH_BYTES);
    let stripes: usize = env("KOSHA_BENCH_STRIPES", 1).max(1);
    println!(
        "simulated PUT: {put_ms} ms + body at {mbps} MB/s; {writers} writers x {writes} writes \
         x {docs} docs (dim {dim}); flush at {threshold} docs or {flush_bytes} B; \
         {stripes} WAL stripe(s)"
    );
    println!("scenario  rows   rows/s  p50_ms  p99_ms  puts  segments");
    for (label, namespaces) in [("1 ns", 1), ("N ns", writers)] {
        let dir = std::env::temp_dir().join(format!(
            "kosha-bulk-bench-{}",
            uuid::Uuid::new_v4().simple()
        ));
        let backend = MemoryObjectBackend::new();
        backend.set_put_latency(Duration::from_millis(put_ms), 1000 / mbps.max(1));
        let stores: Vec<Arc<dyn WalStore>> = (0..stripes)
            .map(|s| {
                let store = ObjectWalStore::new(Arc::new(backend.clone()), &format!("bench-s{s}"));
                Arc::new(store.unwrap()) as Arc<dyn WalStore>
            })
            .collect();
        let indexer = Arc::new(
            Indexer::with_wal_stores_and_config(dir.clone(), stores, GroupCommitConfig::from_env())
                .unwrap()
                .with_flush_threshold(threshold)
                .with_flush_bytes(flush_bytes),
        );
        let puts_before = backend.puts();
        let barrier = Arc::new(Barrier::new(writers + 1));
        let handles: Vec<_> = (0..writers)
            .map(|w| {
                let indexer = indexer.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let ns = NamespaceId(format!("bench-{}", w % namespaces));
                    let batches: Vec<_> = (0..writes).map(|n| batch(w, n, docs, dim)).collect();
                    barrier.wait();
                    batches
                        .into_iter()
                        .map(|b| {
                            let start = Instant::now();
                            indexer.index_documents(ns.clone(), b).unwrap();
                            start.elapsed()
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        barrier.wait();
        let start = Instant::now();
        let mut latencies: Vec<Duration> = handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        let wall = start.elapsed().as_secs_f64();
        latencies.sort();
        let rows = latencies.len() * docs;
        let segments: usize = indexer
            .namespaces()
            .iter()
            .filter_map(|ns| indexer.manifest(ns))
            .map(|m| m.segments.len())
            .sum();
        println!(
            "{label:<8} {rows:>5} {:>8.0} {:>7.0} {:>7.0} {:>5} {:>9}",
            rows as f64 / wall,
            percentile(&latencies, 0.50),
            percentile(&latencies, 0.99),
            backend.puts() - puts_before,
            segments,
        );
        drop(indexer);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
