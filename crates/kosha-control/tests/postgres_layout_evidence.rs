//! Opt-in database tests for the layout learner's store (G2/G3 phase C,
//! migration 022). Use a dedicated disposable database:
//! KOSHA_TEST_DATABASE_URL=... cargo test -p kosha-control --features postgres --test postgres_layout_evidence -- --ignored --test-threads=1
#![cfg(feature = "postgres")]
use std::time::{Duration, Instant};

use kosha_control::layout_evidence::{
    evidence_from_rows, rows_from_evidence, FilterStatRow, LayoutEvidenceStore,
    MemLayoutEvidenceStore, PgLayoutEvidenceStore, Throttle, KIND_FIELD, KIND_PAIR,
    STORE_MAX_FIELDS_PER_DAY,
};
use kosha_control::PgStore;
use kosha_core::layout_learner::{
    LearnerConfig, LearnerState, NamespaceEvidence, MAX_FIELDS_PER_DAY, MAX_FIELD_NAME_BYTES,
};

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
    format!(
        "{prefix}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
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

fn field_row(ns: &str, day: i64, field: &str, wasted: u64) -> FilterStatRow {
    FilterStatRow {
        namespace: ns.to_string(),
        day,
        kind: KIND_FIELD,
        field: field.to_string(),
        queries: 1,
        wasted_opens: wasted,
        ..Default::default()
    }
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
        for pod in [&pod_a, &pod_b] {
            let out = store.add(&rows_from_evidence(&ns, pod));
            assert!(out.retry.is_empty() && out.dropped == 0, "{out:?}");
        }
    }
    let got = pg.read(&ns, 2).unwrap();
    let want = reference.read(&ns, 2).unwrap();
    assert_eq!(got, want);
    // Day 0 left the 4-day window of `pod_a` before it was flushed.
    assert_eq!(got.first_day, Some(1));
    assert!(
        got.rows.windows(2).all(|w| w[0].day >= w[1].day),
        "newest first"
    );
    let ev = evidence_from_rows(&got, &c);
    let mut sum = pod_a.clone();
    sum.merge(&c, &pod_b);
    assert_eq!(ev.totals(5999, &c), sum.totals(5999, &c));
    assert!(pg.namespaces(5, "", 100_000).unwrap().contains(&ns));
    assert!(!pg.namespaces(6, "", 100_000).unwrap().contains(&ns));
}

/// Review blocker: a row the database refuses (here a BIGINT overflow; an
/// over-long index key is refused the same way) is isolated and dropped;
/// every other row of the same flush is stored exactly once, and later
/// flushes go on working.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn a_row_the_database_refuses_is_dropped_alone() {
    let c = cfg();
    let pg = store().with_batch_rows(3, 9);
    let ns = fresh("layout-poison");
    let good = rows_from_evidence(&ns, &workload(&c, 0..2, &["a", "b", "c"]));
    assert!(good.len() > 9, "spans several transactions: {}", good.len());
    let poison = FilterStatRow {
        queries: u64::MAX,
        ..field_row(&ns, 1, "zzz", 0)
    };
    assert_eq!(pg.add(std::slice::from_ref(&poison)).stored, 1);
    let mut flush = good.clone();
    flush.push(poison);
    let out = pg.add(&flush);
    assert_eq!((out.stored, out.dropped), (good.len(), 1), "{out:?}");
    assert!(out.retry.is_empty());
    // The next flush is unaffected; every good row now counted twice.
    assert_eq!(pg.add(&good).stored, good.len());
    let read = pg.read(&ns, 0).unwrap();
    let a = read
        .rows
        .iter()
        .find(|r| r.field == "a" && r.day == 0)
        .unwrap();
    assert_eq!(a.queries, 2 * 25);
    // A name the learner would have hashed never reaches the database.
    let long = field_row(&ns, 1, &"x".repeat(5000), 1);
    let out = pg.add(&[long]);
    assert_eq!((out.stored, out.dropped), (0, 1));
    const { assert!(MAX_FIELD_NAME_BYTES < 5000) };
}

/// Review (a): ever-new field names over many flushes stay within the
/// store cap for the day; retention trims to the most wasted.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn a_day_is_capped_and_trimmed_in_postgres() {
    let pg = store();
    let ns = fresh("layout-cap");
    for flush in 0..20u64 {
        let rows: Vec<FilterStatRow> = (0..16u64)
            .map(|f| field_row(&ns, 7, &format!("f{flush}-{f}"), flush * 16 + f))
            .collect();
        pg.add(&rows);
    }
    let fields = || {
        pg.read(&ns, 0)
            .unwrap()
            .rows
            .into_iter()
            .filter(|r| r.kind == KIND_FIELD)
            .collect::<Vec<_>>()
    };
    assert_eq!(fields().len() as i64, STORE_MAX_FIELDS_PER_DAY);
    pg.prune(0, 7, Duration::from_secs(86_400)).unwrap();
    let kept = fields();
    assert_eq!(kept.len(), MAX_FIELDS_PER_DAY);
    assert_eq!(kept.iter().map(|r| r.wasted_opens).min(), Some(16));
}

/// Review (b): concurrent flushes whose row sets differ (so their
/// statement boundaries differ) over names whose collation order is not
/// their byte order never deadlock: every lock is taken in byte order.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn concurrent_flushes_never_deadlock() {
    // Several rows per statement: the order inside one is the database's.
    let pg_store = store().with_batch_rows(3, 1000);
    let ns = fresh("layout-lock");
    let names = ["B", "a", "C", "b", "Ä", "z", "Z", "_x", "aa", "A"];
    let errors: usize = std::thread::scope(|s| {
        let handles: Vec<_> = (0..6)
            .map(|t| {
                let (pg, ns) = (&pg_store, &ns);
                s.spawn(move || {
                    let mut errors = 0;
                    for round in 0..150usize {
                        let rows: Vec<FilterStatRow> = names
                            .iter()
                            .enumerate()
                            .filter(|(i, _)| (i + t + round) % 3 != 0)
                            .map(|(_, n)| FilterStatRow {
                                kind: KIND_PAIR,
                                ..field_row(ns, 1, n, 0)
                            })
                            .collect();
                        let out = pg.add(&rows);
                        if out.error.is_some() || !out.retry.is_empty() {
                            eprintln!("flush error: {:?}", out.error);
                            errors += 1;
                        }
                    }
                    errors
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).sum()
    });
    assert_eq!(errors, 0, "deadlocks between concurrent flushes");
}

/// Review (b), deterministic: one statement inserts (and so locks) its
/// rows in byte order, the order Rust splits flushes into statements, not
/// in the database's collation (en_US puts `a` before `Z`; bytes put `Z`
/// first). A test-only BEFORE INSERT trigger logs the order rows arrive in.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn one_statement_writes_its_rows_in_byte_order() {
    let pg = store();
    let ns = fresh("layout-order");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let pool = rt.block_on(sqlx::PgPool::connect(&url())).unwrap();
    for sql in [
        "CREATE TABLE IF NOT EXISTS public.layout_order_log \
             (seq BIGSERIAL PRIMARY KEY, ns TEXT, field TEXT)",
        "CREATE OR REPLACE FUNCTION public.layout_order_fn() RETURNS trigger AS $$ \
         BEGIN INSERT INTO public.layout_order_log (ns, field) VALUES (NEW.namespace, NEW.field); \
         RETURN NEW; END $$ LANGUAGE plpgsql",
        "CREATE OR REPLACE TRIGGER layout_order_trg BEFORE INSERT ON kosha.namespace_filter_stats \
         FOR EACH ROW WHEN (NEW.namespace LIKE 'layout-order-%') \
         EXECUTE FUNCTION public.layout_order_fn()",
    ] {
        rt.block_on(sqlx::query(sql).execute(&pool)).unwrap();
    }
    let names = ["a", "Z", "_x", "B", "b", "A", "Ä"];
    let rows: Vec<FilterStatRow> = names.iter().map(|n| field_row(&ns, 1, n, 0)).collect();
    assert_eq!(pg.add(&rows).stored, names.len());
    let order: Vec<String> = rt
        .block_on(
            sqlx::query_scalar(
                "SELECT field FROM public.layout_order_log WHERE ns = $1 ORDER BY seq",
            )
            .bind(&ns)
            .fetch_all(&pool),
        )
        .unwrap();
    let mut bytewise: Vec<String> = names.iter().map(|s| s.to_string()).collect();
    bytewise.sort();
    assert_eq!(order, bytewise);
}

/// Review (c): deleting a namespace removes its evidence and learner state,
/// and its shards'; a sibling with a longer name is untouched.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn forget_deletes_a_namespace_its_shards_and_its_state() {
    let c = cfg();
    let pg = store();
    let root = fresh("layout-forget");
    let sibling = format!("{root}x");
    for ns in [root.clone(), format!("{root}/_shard-0002"), sibling.clone()] {
        pg.add(&rows_from_evidence(&ns, &workload(&c, 0..2, &["a"])));
        pg.save_state(&ns, "{\"streak\":1}").unwrap();
    }
    assert!(pg.forget(&root).unwrap() > 0);
    assert!(pg.read(&root, 0).unwrap().rows.is_empty());
    assert!(pg
        .read(&format!("{root}/_shard-0002"), 0)
        .unwrap()
        .rows
        .is_empty());
    assert!(pg.load_state(&root).unwrap().is_none());
    assert!(!pg.read(&sibling, 0).unwrap().rows.is_empty());
    assert!(pg.load_state(&sibling).unwrap().is_some());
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
    again.add(&rows_from_evidence(&ns, &workload(&c, 0..5, &["a"])));
    again.prune(3, 3, Duration::from_secs(86_400)).unwrap();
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
                            .reserve_rewrite(&format!("thr-{i}-{n}"), 0, 30_000, t)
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
    assert_eq!(pg_b.reserve_rewrite(&ns, 0, 10, &t).unwrap(), 0);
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
