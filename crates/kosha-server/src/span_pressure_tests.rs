//! Opt-in experiments use real writer threads, disk accounting and eviction.
//! No network, tenant documents or production access required.
use super::*;
use kosha_cache::{CacheOptions, CachePolicy};
use kosha_segment::span_cache::SpanIndex;

#[test]
fn full_queue_spends_one_budget_then_preserves_request_holds() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("ns/seg");
    fs::create_dir_all(&dir).unwrap();
    let writes = SpanWriteQueue::new(8, 64).with_vector_wait(100);
    assert_eq!(writes.vector_wait_budget(), Duration::from_millis(5));
    let mut remaining = Duration::from_millis(1);
    let file = "doc_vectors.bin";
    writes.persist_required(&dir, "ns/seg", file, 0, vec![0; 8]);
    let mut holds = Vec::new();
    for i in 1..=3 {
        holds.push(
            writes
                .persist_with(
                    &dir,
                    "ns/seg",
                    file,
                    i * 8,
                    vec![1; 8],
                    Some(&mut remaining),
                )
                .unwrap(),
        );
    }
    assert!(remaining.is_zero());
    assert_eq!(writes.to_json()["vector_waits"], 1);
    assert_eq!(writes.stats().held_bytes, 24);
    assert_eq!(SpanIndex::load(&dir, file).read(8, 16), Some(vec![1; 8]));
    drop(holds);
    assert_eq!(writes.stats().held_bytes, 0);
    assert!(SpanIndex::load(&dir, file).read(8, 16).is_none());
    writes.drain(&Cache::new(tmp.path().into()));
    assert_eq!(writes.stats().written, 1);
}

#[test]
fn a_completing_writer_releases_capacity_for_waiters() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("ns/seg");
    fs::create_dir_all(&dir).unwrap();
    let writes = SpanWriteQueue::new(8, 64).with_vector_wait(1);
    let file = "vector.idx";
    let cache = Cache::new(tmp.path().into());
    writes.persist_required(&dir, "ns/seg", file, 0, vec![1; 8]);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let started = Instant::now();
            while writes.waits.load(Ordering::Relaxed) == 0 {
                assert!(started.elapsed() < Duration::from_secs(5));
                std::thread::yield_now();
            }
            writes.drain(&cache);
        });
        // Allow slow CI to schedule the worker. The production cap is tested separately.
        let mut wait = Duration::from_secs(5);
        assert!(writes
            .persist_with(&dir, "ns/seg", file, 8, vec![2; 8], Some(&mut wait))
            .is_none());
    });
    writes.drain(&cache);
    assert_eq!(writes.stats().written, 2);
    assert_eq!(writes.stats().dropped, 0);
    assert_eq!(writes.to_json()["vector_admitted_after_wait_bytes"], 8);
    assert_eq!(cache.total_size(), 16);
}

#[test]
fn repeatedly_dropped_ranges_get_freed_capacity_before_fresh_writes() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("ns/seg");
    fs::create_dir_all(&dir).unwrap();
    let cache = Cache::new(tmp.path().into());
    let searcher = kosha_query::Searcher::new(tmp.path().join("query"));
    let writes = SpanWriteQueue::new(16, 128);
    writes.set_ledger(searcher.ledger_account());
    let file = "vector.idx";
    let fetch = |offset, len| writes.persist(&dir, "ns/seg", file, offset, vec![offset as u8; len]);
    assert!(fetch(0, 8).is_none());
    assert!(fetch(8, 8).is_none());
    // The same offset alone does not establish a repeat.
    let other = writes
        .persist(&dir, "ns/seg", "doc_vectors.bin", 16, vec![9; 4])
        .unwrap();
    let once = fetch(16, 4).unwrap();
    assert_eq!(writes.to_json()["repeat_drop_bytes"], 0);
    drop(once);
    for offset in [20, 24] {
        drop(fetch(offset, 4).unwrap());
    }
    let holds = [16, 20, 24].map(|offset| fetch(offset, 4).unwrap());
    assert_eq!(writes.to_json()["repeat_drop_bytes"], 12);
    assert_eq!(
        writes.to_json()["repeat_drop_bytes_by_file"]["vector.idx"],
        12
    );
    assert_eq!(writes.stats().held_bytes, 16);
    let complete = || writes.write(&cache, writes.pop_timeout(Duration::ZERO).unwrap());
    complete();
    assert_eq!(writes.to_json()["repeat_requeued_bytes"], 8);
    assert_eq!(writes.queued_bytes(), 16);
    assert_eq!(searcher.ledger_live_bytes(), 16);
    assert!(!SpanIndex::load(&dir, file).covers(16, 20));
    complete();
    assert_eq!(writes.queued_bytes(), 8, "alternate completion leaves room");
    assert!(fetch(28, 8).is_none());
    complete();
    assert_eq!(writes.to_json()["repeat_requeued_bytes"], 12);
    drop((holds, other));
    writes.drain(&cache);
    assert_eq!(searcher.ledger_live_bytes(), 0);
    assert_eq!(writes.stats().held_bytes, 0);
    assert_eq!(writes.queued_bytes(), 0);
    assert_eq!(writes.stats().inline, 0);
    assert_eq!(cache.total_size(), 36);
    let idx = SpanIndex::load(&dir, file);
    for offset in [16, 20, 24] {
        assert!(idx.covers(offset, offset + 4));
        assert_eq!(idx.read(offset, offset + 4), Some(vec![offset as u8; 4]));
    }
    assert!(!SpanIndex::load(&dir, "doc_vectors.bin").covers(16, 20));
}

#[test]
fn expired_repeat_holds_never_pin_payloads_or_claim_coverage() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("ns/seg");
    fs::create_dir_all(&dir).unwrap();
    let cache = Cache::new(tmp.path().into());
    let writes = SpanWriteQueue::new(8, 8);
    let file = "doc_store.bin";
    writes.persist_required(&dir, "ns/seg", file, 0, vec![1; 8]);
    for _ in 0..MAX_RETRIES + 2 {
        drop(writes.persist(&dir, "ns/seg", file, 8, vec![2; 8]).unwrap());
    }
    assert_eq!(writes.stats().held_bytes, 0);
    assert_eq!(writes.queue.lock().unwrap().retries.len(), MAX_RETRIES);
    writes.drain(&cache);
    assert_eq!(writes.stats().written, 1);
    assert_eq!(writes.to_json()["repeat_requeued_bytes"], 0);
    assert!(!SpanIndex::load(&dir, file).covers(8, 16));
}

#[test]
#[ignore = "local disk throughput comparison, writes up to 3 GiB"]
fn vector_pressure_writers() {
    use std::sync::atomic::AtomicBool;
    const MIB: u64 = 1 << 20;
    for (workers, wait_ms) in [(4, 0), (8, 0), (8, 5), (4, 5)] {
        let tmp = tempfile::tempdir().unwrap();
        let rel = "t/ns/seg";
        let dir = tmp.path().join(rel);
        fs::create_dir_all(&dir).unwrap();
        let writes =
            SpanWriteQueue::new(SPAN_WRITE_QUEUE_BYTES, SPAN_HELD_BYTES).with_vector_wait(wait_ms);
        let cache = Cache::new(tmp.path().into());
        let file = "doc_vectors.bin";
        // Start each run from identical saturation. Issue eight 32 MiB
        // dispatches, releasing request holds at the end of each window.
        for i in 0..512 {
            assert!(writes
                .persist(&dir, rel, file, i * MIB, vec![1; MIB as usize])
                .is_none());
        }
        let done = AtomicBool::new(false);
        let barrier = std::sync::Barrier::new(workers + 1);
        let (submit, drain) = std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| {
                    barrier.wait();
                    while !done.load(Ordering::Acquire) || writes.queued_bytes() > 0 {
                        if let Some(job) = writes.pop_timeout(Duration::from_millis(2)) {
                            writes.write(&cache, job);
                        }
                    }
                });
            }
            barrier.wait();
            let started = Instant::now();
            for batch in 0..8 {
                let mut wait = writes.vector_wait_budget();
                let mut holds = Vec::new();
                for i in 0..32 {
                    let start = (512 + batch * 32 + i) * MIB;
                    holds.extend(writes.persist_with(
                        &dir,
                        rel,
                        file,
                        start,
                        vec![2; MIB as usize],
                        Some(&mut wait),
                    ));
                }
            }
            let submit = started.elapsed();
            done.store(true, Ordering::Release);
            while writes.queued_bytes() > 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
            (submit, started.elapsed())
        });
        let stats = writes.stats();
        assert_eq!(stats.failed, 0);
        let index = SpanIndex::load(&dir, file);
        let refetch = (512..768)
            .filter(|i| !index.covers(i * MIB, (i + 1) * MIB))
            .count() as u64
            * MIB;
        assert_eq!(refetch, stats.dropped_bytes);
        assert_eq!(cache.total_size() + refetch, 768 * MIB);
        eprintln!("pressure writers={workers} budget_ms={wait_ms} submit_ms={} drain_ms={} refetch_mib={} stats={}", submit.as_millis(),drain.as_millis(),refetch/MIB,writes.to_json());
    }
}

#[test]
#[ignore = "scaled disk eviction comparison"]
fn vector_pressure_eviction() {
    use crate::cache_reads::{classify, QueryReads};
    const MIB: u64 = 1 << 20;
    for capacity in [64, 128] {
        for policy in [None, Some(CachePolicy::Sieve), Some(CachePolicy::S3Fifo)] {
            for signal in ["class", "sidecar", "individual"] {
                let tmp = tempfile::tempdir().unwrap();
                let cache = Cache::with_options(
                    tmp.path().into(),
                    CacheOptions {
                        max_bytes: Some(capacity * MIB),
                        policy,
                        classify: Some(classify),
                        ..Default::default()
                    },
                );
                // Sparse files exercise actual victim selection without measuring disk speed.
                let insert = |key: &str, size: u64| {
                    let path = tmp.path().join(key);
                    fs::create_dir_all(path.parent().unwrap()).unwrap();
                    fs::File::create(path).unwrap().set_len(size).unwrap();
                    cache.note_external_write(key);
                };
                let mut hot = Vec::new();
                let mut reads = QueryReads {
                    vectors: true,
                    ..Default::default()
                };
                for n in 0..16 {
                    let dir = format!("a/first/s{n}");
                    for file in [
                        "filters.bin",
                        "vector.offsets",
                        "doc_vectors.bin.spans/0-1048576",
                    ] {
                        let key = format!("{dir}/{file}");
                        insert(&key, MIB);
                        hot.push(key);
                    }
                    // An unused span of the same file and unused document offsets.
                    insert(
                        &format!("{dir}/doc_vectors.bin.spans/1048576-1572864"),
                        MIB / 2,
                    );
                    insert(&format!("{dir}/doc_store.offsets"), MIB / 4);
                    reads.segments.push(dir);
                }
                if signal == "sidecar" {
                    reads.exact_sidecars.clone_from(&reads.segments);
                }
                let lexical = "b/text/seg/postings-01.bin";
                insert(lexical, 4 * MIB);
                for _ in 0..3 {
                    if signal == "individual" {
                        // Oracle upper bound on read information. A get also
                        // touches legacy LRU, unlike the class hints.
                        for key in &hot {
                            assert!(cache.get(key).is_some());
                        }
                    } else {
                        cache.note_reads(cache.begin_read(), &reads.hints());
                    }
                    assert!(cache.get(lexical).is_some());
                }
                for i in 0..48 {
                    insert(&format!("a/second/s{i}/vector.idx"), MIB);
                    cache.evict_over_budget(128);
                }
                assert_eq!(cache.over_budget_bytes(), 0);
                let lost = |file: &str| {
                    hot.iter()
                        .filter(|k| k.contains(file) && !cache.contains(k))
                        .count()
                };
                let other = cache.contains(lexical);
                eprintln!("eviction capacity_mib={capacity} policy={policy:?} signal={signal} filters_mib={} offsets_mib={} sidecar_mib={} lexical_retained={other}", lost("filters."),lost("vector.offsets"),lost("doc_vectors."));
            }
        }
    }
}
