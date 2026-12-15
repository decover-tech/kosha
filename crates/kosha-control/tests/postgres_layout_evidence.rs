//! Opt-in database tests for the layout learner's store (G2/G3 phase C,
//! migration 022). Use a dedicated disposable database:
//! KOSHA_TEST_DATABASE_URL=... cargo test -p kosha-control --features postgres --test postgres_layout_evidence -- --ignored --test-threads=1
#![cfg(feature = "postgres")]
use std::time::{Duration, Instant};

use kosha_control::layout_evidence::{
    evidence_from_rows, rows_from_evidence, FilterStatRow, LayoutEvidenceStore,
    MemLayoutEvidenceStore, PgLayoutEvidenceStore, Throttle, KIND_FIELD,
};
use kosha_control::PgStore;
use kosha_core::layout_learner::{LearnerConfig, LearnerState, NamespaceEvidence};

fn url() -> String {
    std::env::var("KOSHA_TEST_DATABASE_URL").expect("set a dedicated test database URL")
}

fn store() -> PgLayoutEvidenceStore {
    // Applies migration 022; a second boot re-runs it as a no-op.
    drop(PgStore::new(&url()).unwrap());
    drop(PgStore::new(&url()).unwrap());
    PgLayoutEvidenceStore::new(&url()).unwrap()
}

fn fresh(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4())
}

fn cfg() -> LearnerConfig {
    LearnerConfig {
        day_ms: 1000,
        score_window_days: 4,
        min_evidence_days: 3,
        ..Default::default()
    }
}

fn workload(c: &LearnerConfig, days: std::ops::Range<i64>, fields: &[&str]) -> NamespaceEvidence {
    let mut ev = NamespaceEvidence::default();
    let f: Vec<String> = fields.iter().map(|s| s.to_string()).collect();
    for d in days {
        for q in 0..25 {
            ev.observe(d * 1000 + q, c, &f, 4, 3, 17);
        }
        ev.record_ingest(d * 1000 + 30, c, 1 << 20);
    }
    ev
}

/// Two query pods flush overlapping deltas; the indexer reads exactly the
/// sum the in-memory reference store holds, with first day and namespaces.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn postgres_evidence_is_additive_and_matches_the_reference_store() {
    let c = cfg();
    let pg = store();
    let reference = MemLayoutEvidenceStore::new();
    let ns = fresh("layout-ev");
    let pod_a = workload(&c, 0..5, &["a", "b"]);
    let pod_b = workload(&c, 2..6, &["a"]);
    for store in [&pg as &dyn LayoutEvidenceStore, &reference] {
        store.add(&rows_from_evidence(&ns, &pod_a)).unwrap();
        store.add(&rows_from_evidence(&ns, &pod_b)).unwrap();
    }
    let got = pg.read(&ns, 2).unwrap();
    let want = reference.read(&ns, 2).unwrap();
    assert_eq!(got, want);
    // Day 0 left the 4-day window of `pod_a` before it was flushed.
    assert_eq!(got.first_day, Some(1));
    let ev = evidence_from_rows(&got, &c);
    let mut sum = pod_a.clone();
    sum.merge(&c, &pod_b);
    assert_eq!(ev.totals(5999, &c), sum.totals(5999, &c));
    assert!(pg.namespaces(5, 100_000).unwrap().contains(&ns));
    assert!(!pg.namespaces(6, 100_000).unwrap().contains(&ns));
}

/// Crash safety of the flush: a flush spanning several statements that
/// fails in a later statement stores nothing (one transaction), so the
/// retry counts every delta exactly once.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn a_flush_failing_mid_way_stores_nothing() {
    let c = cfg();
    let pg = store().with_batch_rows(3);
    let ns = fresh("layout-crash");
    let good = rows_from_evidence(&ns, &workload(&c, 0..2, &["a", "b", "c"]));
    assert!(good.len() > 6, "spans several statements: {}", good.len());
    // A counter at i64::MAX: adding it again overflows BIGINT inside the
    // upsert. Its key (day 1) sorts after every day-0 row, so the failing
    // statement comes after statements that already ran.
    let poison = FilterStatRow {
        namespace: ns.clone(),
        day: 1,
        kind: KIND_FIELD,
        field: "zzz".into(),
        queries: u64::MAX,
        ..Default::default()
    };
    pg.add(std::slice::from_ref(&poison)).unwrap();
    pg.add(&good).unwrap();
    let before = pg.read(&ns, 0).unwrap();
    let mut again = good.clone();
    again.push(poison);
    assert!(pg.add(&again).is_err(), "overflow must fail the flush");
    assert_eq!(
        pg.read(&ns, 0).unwrap(),
        before,
        "nothing of the failed flush stored"
    );
    // The retry without the poison applies once.
    pg.add(&good).unwrap();
    let after = pg.read(&ns, 0).unwrap();
    let a = after
        .rows
        .iter()
        .find(|r| r.field == "a" && r.day == 0)
        .unwrap();
    let b = before
        .rows
        .iter()
        .find(|r| r.field == "a" && r.day == 0)
        .unwrap();
    assert_eq!(
        a.queries,
        2 * b.queries,
        "the retry counted once, the failure never"
    );
}

/// Learner state survives a "restart" (a new store instance) and old
/// evidence is pruned.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn learner_state_persists_and_retention_prunes() {
    let c = cfg();
    let ns = fresh("layout-state");
    let st = LearnerState {
        challenger: vec!["a".into()],
        streak: 1,
        applied_score: 77,
        last_eval_day: Some(4),
        last: None,
    };
    store()
        .save_state(&ns, &serde_json::to_string(&st).unwrap())
        .unwrap();
    let again = store();
    let back: LearnerState =
        serde_json::from_str(&again.load_state(&ns).unwrap().unwrap()).unwrap();
    assert_eq!(back, st);
    again
        .add(&rows_from_evidence(&ns, &workload(&c, 0..5, &["a"])))
        .unwrap();
    again.prune(3, Duration::from_secs(86_400)).unwrap();
    let read = again.read(&ns, 0).unwrap();
    assert!(read.rows.iter().all(|r| r.day >= 3));
    assert_eq!(read.first_day, Some(3));
}

/// The rewrite throttle is cluster-wide: two "indexers" (two store
/// instances) reserving concurrently from 8 threads never get more than
/// capacity + rate x elapsed, and a settled namespace waits its interval.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn the_rewrite_bucket_is_shared_by_every_indexer() {
    let pg_a = store();
    let pg_b = PgLayoutEvidenceStore::new(&url()).unwrap();
    // Fresh bucket for this test (the table holds one global row).
    reset_bucket();
    let t = Throttle {
        rate: 100_000.0,
        capacity: 200_000.0,
        interval: Duration::from_secs(3600),
    };
    let started = Instant::now();
    let total: u64 = std::thread::scope(|s| {
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let store: &PgLayoutEvidenceStore = if i % 2 == 0 { &pg_a } else { &pg_b };
                let t = &t;
                s.spawn(move || {
                    let mut got = 0u64;
                    let end = Instant::now() + Duration::from_millis(1500);
                    let mut n = 0;
                    while Instant::now() < end {
                        got += store
                            .reserve_rewrite(&format!("thr-{i}-{n}"), 30_000, t)
                            .unwrap();
                        n += 1;
                    }
                    got
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).sum()
    });
    let elapsed = started.elapsed().as_secs_f64();
    let bound = t.capacity + t.rate * elapsed;
    assert!(
        (total as f64) <= bound + 1.0,
        "granted {total} > capacity + rate x {elapsed:.2}s = {bound}"
    );
    assert!(
        total as f64 >= t.capacity,
        "the bucket was never drained: {total}"
    );
    // Interval: a namespace that rewrote gets nothing until it passes.
    let ns = fresh("thr-ns");
    pg_a.settle_rewrite(&ns, 10, 10, &t).unwrap();
    assert_eq!(pg_b.reserve_rewrite(&ns, 10, &t).unwrap(), 0);
    assert!(pg_b.rewrite_snapshot(&t).unwrap().recent.contains(&ns));
}

/// Delete the global bucket row so the test starts from a full bucket.
fn reset_bucket() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let pool = sqlx::PgPool::connect(&url()).await.unwrap();
        sqlx::query("DELETE FROM kosha.layout_rewrite_budget")
            .execute(&pool)
            .await
            .unwrap();
    });
}
