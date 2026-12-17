//! G2/G3 phase C: the learner across pod roles, with evidence, learner
//! state and the rewrite throttle in the control store.
//!
//! Every test drives compressed learner days on its own thread
//! (`layout_learner::TEST_CLOCK` / `TEST_CONFIG`), so nothing here touches
//! the process environment other tests share.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use kosha_control::layout_evidence::{LayoutEvidenceStore, MemLayoutEvidenceStore};
use kosha_core::layout_learner::{LearnerConfig, LearnerState, Outcome};
use kosha_core::{NamespaceId, SearchQuery};

use crate::layout_learner::{self, LayoutPod, TEST_CLOCK, TEST_CONFIG};
use crate::tests::test_dir;
use crate::{http_routes, role, tenant_namespace, AppState};

const DAY_MS: i64 = 1000;

fn cfg() -> &'static LearnerConfig {
    Box::leak(Box::new(LearnerConfig {
        day_ms: DAY_MS,
        score_window_days: 4,
        min_evidence_days: 2,
        min_filtered_queries: 20,
        consecutive: 2,
        dwell_days: 6,
        ..Default::default()
    }))
}

/// This thread's learner clock: learner day `base + d`, `ms` into it.
struct Clock {
    base: i64,
}

impl Clock {
    fn new() -> Self {
        TEST_CONFIG.with(|c| c.set(Some(cfg())));
        let real = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        Self {
            base: real / DAY_MS,
        }
    }

    fn at(&self, d: i64, ms: i64) {
        TEST_CLOCK.with(|c| c.set(Some((self.base + d) * DAY_MS + ms)));
    }
}

fn pod(store: Arc<dyn LayoutEvidenceStore>, role: role::Role) -> AppState {
    let mut state = AppState::new(test_dir());
    state.indexer.compaction_policy_mut().layout =
        kosha_write::layout_compaction::LayoutPolicy::on();
    state.layout = LayoutPod::new(store);
    state.role = role;
    state
}

fn ok(state: &AppState, line: &str, body: serde_json::Value) -> serde_json::Value {
    let resp = http_routes::route(
        &format!("{line} HTTP/1.1\r\n"),
        &HashMap::new(),
        &serde_json::to_vec(&body).unwrap(),
        "acme",
        state,
    );
    assert!(resp.starts_with("HTTP/1.1 200"), "{line}: {resp}");
    let body = resp.split("\r\n\r\n").nth(1).unwrap_or("null");
    serde_json::from_str(body).unwrap_or(serde_json::Value::Null)
}

/// Three flushed batches of documents with a `cust` keyword.
fn load(state: &AppState, name: &str) {
    for batch in 0..3 {
        let docs: Vec<serde_json::Value> = (0..40)
            .map(|i| {
                let id = batch * 40 + i;
                serde_json::json!({
                    "id": format!("d{id}"),
                    "fields": [
                        {"name": "body", "field_type": "Text", "value": format!("doc {id}")},
                        {"name": "cust", "field_type": "Keyword", "value": format!("c{}", id % 7)},
                    ]
                })
            })
            .collect();
        ok(
            state,
            &format!("POST /v1/namespaces/{name}/documents"),
            serde_json::json!({ "documents": docs }),
        );
        ok(
            state,
            &format!("POST /v1/namespaces/{name}/flush"),
            serde_json::json!({}),
        );
    }
}

fn cust_query() -> SearchQuery {
    serde_json::from_value(serde_json::json!({
        "query_text": "",
        "max_results": 10,
        "filter": {"term": {"cust": "c3"}},
    }))
    .unwrap()
}

/// One filtered search on `state` (a query pod) as the search path records
/// it: 5 segments opened, 4 of them matching nothing, 1 ms per open.
fn search(state: &AppState, ns: &NamespaceId) {
    let phases = kosha_query::SearchPhaseStats {
        open_cached: 5,
        open_total_ms: 5.0,
        segments_opened_no_filter_match: 4,
        ..Default::default()
    };
    layout_learner::observe(
        state,
        ns,
        &kosha_core::Manifest::default(),
        &cust_query(),
        &phases,
        17,
    );
}

fn learned_key(state: &AppState, ns: &NamespaceId) -> Option<Vec<String>> {
    state
        .indexer
        .manifest_cloned(ns)?
        .schema?
        .layout
        .filter(|l| !l.is_override())
        .map(|l| l.key_columns())
}

/// Query role learns, indexer role applies: the indexer never observes a
/// search itself; it sees the evidence only once the query pod flushed it,
/// and its hysteresis survives a restart (a fresh `LayoutPod`) because the
/// learner state lives in the store.
fn query_learns_indexer_applies(store: Arc<dyn LayoutEvidenceStore>, name: &str) {
    let clock = Clock::new();
    // A measured compaction cost (indexer side): 1e-6 ms per byte.
    layout_learner::record_compaction(1_000_000, std::time::Duration::from_millis(1));
    let query = pod(Arc::clone(&store), role::Role::Query);
    let mut indexer = pod(Arc::clone(&store), role::Role::Standalone);
    load(&indexer, name);
    let ns = NamespaceId(tenant_namespace("acme", name));

    // Day 0: the query pod serves 30 searches; nothing flushed yet.
    clock.at(0, 0);
    for _ in 0..30 {
        search(&query, &ns);
    }
    assert_eq!(
        indexer.layout.pending_namespaces(),
        0,
        "the indexer saw no search"
    );
    clock.at(0, 900);
    let e = layout_learner::evaluate_namespace(&indexer, &ns).expect("evaluated");
    assert_eq!(e.outcome, Outcome::NoEvidence);
    assert_eq!(
        e.filtered_queries, 0,
        "evidence must come from the store only"
    );
    assert!(layout_learner::flush(&query).unwrap() > 0);
    assert_eq!(query.layout.pending_namespaces(), 0);

    let mut outcomes = Vec::new();
    for d in 1..=3 {
        clock.at(d, 0);
        for _ in 0..30 {
            search(&query, &ns);
        }
        layout_learner::flush(&query).unwrap();
        clock.at(d, 900);
        if d == 3 {
            // Restart of the evaluating pod between the two confirmations:
            // the streak comes back from the store.
            let persisted: LearnerState =
                serde_json::from_str(&store.load_state(&ns.0).unwrap().unwrap()).unwrap();
            assert_eq!(persisted.streak, 1, "{persisted:?}");
            indexer.layout = LayoutPod::new(Arc::clone(&store));
            // Through the round the learner thread runs (namespace listing
            // from the store included).
            layout_learner::evaluate_all(&indexer);
            let st: LearnerState =
                serde_json::from_str(&store.load_state(&ns.0).unwrap().unwrap()).unwrap();
            outcomes.push(st.last.unwrap().outcome);
        } else {
            outcomes.push(
                layout_learner::evaluate_namespace(&indexer, &ns)
                    .unwrap()
                    .outcome,
            );
        }
        // Once per learner day: a second evaluation the same day is skipped.
        assert!(layout_learner::evaluate_namespace(&indexer, &ns).is_none());
    }
    assert_eq!(
        outcomes,
        [Outcome::NoEvidence, Outcome::Pending, Outcome::Apply],
        "day 1: one day of evidence; day 2: first confirmation; day 3: applied"
    );
    assert_eq!(learned_key(&indexer, &ns), Some(vec!["cust".to_string()]));
    let st: LearnerState =
        serde_json::from_str(&store.load_state(&ns.0).unwrap().unwrap()).unwrap();
    assert!(st.applied_score > 0, "applied score persisted: {st:?}");
    // The evidence the key was learned from is what the query pod sent.
    let ev = layout_learner::evidence(&indexer, &ns).unwrap();
    assert_eq!(
        ev.totals((clock.base + 3) * DAY_MS + 999, cfg())
            .filtered_queries,
        120
    );
}

#[test]
fn a_query_pod_learns_and_an_indexer_pod_applies() {
    query_learns_indexer_applies(Arc::new(MemLayoutEvidenceStore::new()), "lay2role");
}

/// The same two-role flow on the Postgres store (migration 022).
#[cfg(feature = "postgres")]
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn a_query_pod_learns_and_an_indexer_pod_applies_through_postgres() {
    let url = std::env::var("KOSHA_TEST_DATABASE_URL").expect("KOSHA_TEST_DATABASE_URL");
    drop(kosha_control::PgStore::new(&url).unwrap());
    let store = kosha_control::layout_evidence::PgLayoutEvidenceStore::new(&url).unwrap();
    // A name no earlier run used (the database keeps its rows).
    let name = format!(
        "lay2pg{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    query_learns_indexer_applies(Arc::new(store), &name);
}

/// Crash safety of the flush: a failed flush stores nothing and keeps the
/// deltas; the retry stores them exactly once; nothing is counted twice.
#[test]
fn a_failed_flush_keeps_its_deltas_and_the_retry_counts_them_once() {
    let clock = Clock::new();
    let store = Arc::new(MemLayoutEvidenceStore::new());
    let query = pod(store.clone(), role::Role::Query);
    let ns = NamespaceId("acme/flushcrash".into());
    clock.at(0, 0);
    for _ in 0..10 {
        search(&query, &ns);
    }
    store.fail_next_adds(1);
    assert!(layout_learner::flush(&query).is_err());
    assert!(store.all_rows().is_empty(), "a failed flush stores nothing");
    assert_eq!(query.layout.pending_namespaces(), 1, "deltas kept");
    // More searches while the store was down merge with the kept deltas.
    for _ in 0..5 {
        search(&query, &ns);
    }
    layout_learner::flush(&query).unwrap();
    assert_eq!(layout_learner::flush(&query).unwrap(), 0, "nothing left");
    let q: u64 = store
        .all_rows()
        .iter()
        .filter(|r| r.kind == kosha_control::layout_evidence::KIND_TOTAL)
        .map(|r| r.queries)
        .sum();
    assert_eq!(q, 15);
}

/// The rewrite throttle is shared by two indexer pods: what both reserve
/// never exceeds the bucket (capacity + refill), a pass returns what it did
/// not use when it ends, and a namespace that rewrote waits its interval on
/// every pod, including in the scheduler's cached scan.
#[test]
fn the_rewrite_throttle_is_shared_by_two_indexer_pods() {
    let store: Arc<dyn LayoutEvidenceStore> = Arc::new(MemLayoutEvidenceStore::new());
    let a = pod(Arc::clone(&store), role::Role::Indexer);
    let b = pod(Arc::clone(&store), role::Role::Indexer);
    let t = layout_learner::throttle(0);
    let cap = t.capacity as u64;
    let (n1, n2, n3) = (
        NamespaceId("acme/r1".into()),
        NamespaceId("acme/r2".into()),
        NamespaceId("acme/r3".into()),
    );
    let started = Instant::now();
    let mut r1 = layout_learner::reserve(&a, &n1, 0, cap * 3 / 4, 0);
    let r2 = layout_learner::reserve(&b, &n2, 0, cap * 3 / 4, 0);
    let bound = t.capacity + t.rate * started.elapsed().as_secs_f64();
    assert_eq!(r1.remaining(), cap * 3 / 4);
    assert!(
        (r1.remaining() + r2.remaining()) as f64 <= bound + 1.0,
        "{} + {} > {bound}",
        r1.remaining(),
        r2.remaining()
    );
    assert!(r2.remaining() < cap * 3 / 4, "pod b got pod a's bytes too");
    // Pod a rewrote a little and finished: the rest returns to the bucket.
    r1.used(1 << 20);
    drop(r1);
    drop(r2);
    let r3 = layout_learner::reserve(&b, &n3, 0, cap, 0);
    assert!(
        r3.remaining() >= cap - (1 << 20) - 1,
        "refunded: {}",
        r3.remaining()
    );
    drop(r3);
    // n1 rewrote: no reservation and no scan budget on either pod.
    assert_eq!(layout_learner::reserve(&b, &n1, 0, cap, 0).remaining(), 0);
    assert_eq!(layout_learner::rewrite_budget(&b, &n1, 0), 0);
    assert!(layout_learner::rewrite_budget(&a, &n2, 0) > 0);
}

/// A learned key on a sharded root reaches every shard: through the full
/// path (evidence recorded under the root, as a sharded search records it)
/// and, after a crash between the root and its shards, through the next
/// round's idempotent push.
#[test]
fn a_learned_key_on_a_sharded_root_reaches_every_shard() {
    let clock = Clock::new();
    layout_learner::record_compaction(1_000_000, std::time::Duration::from_millis(1));
    let store: Arc<dyn LayoutEvidenceStore> = Arc::new(MemLayoutEvidenceStore::new());
    let state = pod(Arc::clone(&store), role::Role::Standalone);
    for name in ["shroot", "shcrash"] {
        let created = ok(
            &state,
            &format!("POST /v1/namespaces/{name}/shards"),
            serde_json::json!({"shards": 4}),
        );
        assert_eq!(created["changed"], true);
        load(&state, name);
    }
    let shards_of = |name: &str| {
        kosha_core::sharding::shard_namespaces(&NamespaceId(tenant_namespace("acme", name)), 4)
    };

    // Full path: the root learns from its own (merged-view) evidence.
    let root = NamespaceId(tenant_namespace("acme", "shroot"));
    for d in 0..=3 {
        clock.at(d, 0);
        for _ in 0..30 {
            search(&state, &root);
        }
        layout_learner::flush(&state).unwrap();
        clock.at(d, 900);
        layout_learner::evaluate_namespace(&state, &root);
    }
    let cust = Some(vec!["cust".to_string()]);
    assert_eq!(learned_key(&state, &root), cust);
    for shard in shards_of("shroot") {
        assert_eq!(learned_key(&state, &shard), cust, "{}", shard.0);
        // Shards never evaluate on their own.
        assert!(layout_learner::evaluate_namespace(&state, &shard).is_none());
    }

    // Crash between root and shards: only the root holds the key.
    let crashed = NamespaceId(tenant_namespace("acme", "shcrash"));
    assert!(state
        .indexer
        .apply_learned_layout(&crashed, vec!["cust".into()], None)
        .unwrap());
    for shard in shards_of("shcrash") {
        assert_eq!(learned_key(&state, &shard), None);
    }
    assert_eq!(layout_learner::sync_shards(&state), 4);
    for shard in shards_of("shcrash") {
        assert_eq!(learned_key(&state, &shard), cust, "{}", shard.0);
    }
    assert_eq!(layout_learner::sync_shards(&state), 0, "idempotent");
}

/// Review blocker: a client sending an enormous field name cannot stop the
/// pod's flushes: the name is hashed when recorded, everything is stored,
/// and the next flush has nothing left over.
#[test]
fn an_enormous_field_name_does_not_stall_flushing() {
    let clock = Clock::new();
    let store = Arc::new(MemLayoutEvidenceStore::new());
    let query = pod(store.clone(), role::Role::Query);
    let ns = NamespaceId("acme/hugefield".into());
    clock.at(0, 0);
    let huge: SearchQuery = serde_json::from_value(serde_json::json!({
        "query_text": "",
        "max_results": 10,
        "filter": {"term": {"x".repeat(10_000): "v"}},
    }))
    .unwrap();
    let phases = kosha_query::SearchPhaseStats {
        open_cached: 2,
        segments_opened_no_filter_match: 1,
        ..Default::default()
    };
    for _ in 0..5 {
        layout_learner::observe(
            &query,
            &ns,
            &kosha_core::Manifest::default(),
            &huge,
            &phases,
            3,
        );
        search(&query, &ns);
    }
    assert!(layout_learner::flush(&query).unwrap() > 0);
    assert_eq!(query.layout.pending_namespaces(), 0, "nothing re-queued");
    assert!(store.all_rows().iter().all(|r| r.field.len() <= 300));
    assert_eq!(layout_learner::flush(&query).unwrap(), 0);
}

/// Review (c): deleting a namespace removes its evidence and learner
/// state, so the name recreated starts from nothing.
#[test]
fn deleting_a_namespace_forgets_its_evidence_and_streak() {
    let clock = Clock::new();
    let store: Arc<dyn LayoutEvidenceStore> = Arc::new(MemLayoutEvidenceStore::new());
    let state = pod(Arc::clone(&store), role::Role::Standalone);
    load(&state, "gone");
    let ns = NamespaceId(tenant_namespace("acme", "gone"));
    for d in 0..=2 {
        clock.at(d, 0);
        for _ in 0..30 {
            search(&state, &ns);
        }
        layout_learner::flush(&state).unwrap();
        clock.at(d, 900);
        layout_learner::evaluate_namespace(&state, &ns);
    }
    assert!(store.load_state(&ns.0).unwrap().is_some());
    // Unflushed deltas too.
    search(&state, &ns);
    let resp = http_routes::route(
        "DELETE /v1/namespaces/gone?confirm=gone HTTP/1.1\r\n",
        &HashMap::new(),
        b"",
        "acme",
        &state,
    );
    assert!(resp.starts_with("HTTP/1.1 20"), "{resp}");
    assert!(store.load_state(&ns.0).unwrap().is_none(), "streak gone");
    assert!(
        store.read(&ns.0, 0).unwrap().rows.is_empty(),
        "evidence gone"
    );
    assert_eq!(state.layout.pending_namespaces(), 0, "pending gone");
}

/// Review nit: rounds page through every namespace with evidence, so names
/// late in the order are not starved.
#[test]
fn evaluation_rounds_page_through_every_namespace() {
    let clock = Clock::new();
    let store = Arc::new(MemLayoutEvidenceStore::new());
    let state = pod(store.clone(), role::Role::Standalone);
    clock.at(0, 0);
    for i in 0..5 {
        search(&state, &NamespaceId(format!("acme/page{i}")));
    }
    layout_learner::flush(&state).unwrap();
    assert_eq!(
        store.namespaces(-1_000_000_000, "", 100).unwrap().len(),
        5,
        "listing source"
    );
    // A round over unknown namespaces evaluates none but must not stall.
    clock.at(0, 900);
    layout_learner::evaluate_all(&state);
    layout_learner::evaluate_all(&state);
}

/// Review nit: the measured compaction cost survives a restart (saved by
/// the round, loaded by a fresh pod's round).
#[test]
fn the_compaction_cost_is_persisted() {
    let clock = Clock::new();
    clock.at(0, 0);
    let store: Arc<dyn LayoutEvidenceStore> = Arc::new(MemLayoutEvidenceStore::new());
    let state = pod(Arc::clone(&store), role::Role::Standalone);
    layout_learner::record_compaction(1_000_000, std::time::Duration::from_millis(1));
    layout_learner::evaluate_all(&state);
    let saved = store.load_state("__kosha_layout_costs__").unwrap().unwrap();
    assert!(saved.contains("rewrite_ms_per_byte"), "{saved}");
}

/// Phase D: an indexer whose layout switch is scoped to `scope`
/// (`KOSHA_LAYOUT_COMPACTION_NAMESPACES`).
fn scoped_pod(store: Arc<dyn LayoutEvidenceStore>, role: role::Role, scope: &str) -> AppState {
    let mut state = pod(store, role);
    state.indexer.compaction_policy_mut().layout.scope =
        kosha_write::layout_compaction::LayoutScope::parse(scope);
    state
}

/// Phase D: with the switch on but scoped, a namespace outside the scope
/// and one with `layout.disabled` are left exactly as with the switch off:
/// no arrival field on flushes or merge outputs, no evidence observed, no
/// evaluation (no learner state written), no learned key, even when the
/// store holds plenty of evidence for them. The matching namespace learns
/// and applies its key in the same rounds.
#[test]
fn out_of_scope_and_disabled_namespaces_get_no_layout_and_no_learned_key() {
    let clock = Clock::new();
    layout_learner::record_compaction(1_000_000, std::time::Duration::from_millis(1));
    let store: Arc<dyn LayoutEvidenceStore> = Arc::new(MemLayoutEvidenceStore::new());
    // An unscoped query pod: the store gets evidence for every namespace.
    let query = pod(Arc::clone(&store), role::Role::Query);
    let mut indexer = scoped_pod(Arc::clone(&store), role::Role::Standalone, "acme/scin");
    let ns = |n: &str| NamespaceId(tenant_namespace("acme", n));
    let (inside, outside, off) = (ns("scin"), ns("scout"), ns("scinoff"));
    indexer
        .indexer
        .set_initial_schema(
            &off,
            kosha_core::NamespaceSchema {
                layout: Some(kosha_core::LayoutConfig {
                    disabled: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .unwrap();
    for n in ["scin", "scout", "scinoff"] {
        load(&indexer, n);
    }
    let arrivals = |state: &AppState, n: &NamespaceId| -> Vec<bool> {
        let m = state.indexer.manifest_cloned(n).unwrap();
        m.segments.iter().map(|e| e.arrival.is_some()).collect()
    };
    assert_eq!(arrivals(&indexer, &inside), [true; 3]);
    assert_eq!(arrivals(&indexer, &outside), [false; 3]);
    assert_eq!(arrivals(&indexer, &off), [false; 3]);

    // The indexer pod observes nothing for either (real manifests).
    for n in [&outside, &off] {
        let m = indexer.indexer.manifest_cloned(n).unwrap();
        layout_learner::observe(
            &indexer,
            n,
            &m,
            &cust_query(),
            &kosha_query::SearchPhaseStats::default(),
            1,
        );
    }
    assert_eq!(indexer.layout.pending_namespaces(), 0);

    for d in 0..=4 {
        clock.at(d, 0);
        for n in [&inside, &outside, &off] {
            for _ in 0..30 {
                search(&query, n);
            }
        }
        layout_learner::flush(&query).unwrap();
        clock.at(d, 900);
        layout_learner::evaluate_all(&indexer);
        // Not even a direct call evaluates them.
        assert!(layout_learner::evaluate_namespace(&indexer, &outside).is_none());
        assert!(layout_learner::evaluate_namespace(&indexer, &off).is_none());
    }
    assert_eq!(
        learned_key(&indexer, &inside),
        Some(vec!["cust".to_string()])
    );
    assert_eq!(learned_key(&indexer, &outside), None);
    let off_layout = indexer
        .indexer
        .manifest_cloned(&off)
        .unwrap()
        .schema
        .unwrap()
        .layout
        .unwrap();
    assert!(off_layout.disabled && off_layout.key.is_empty());
    assert!(store.load_state(&outside.0).unwrap().is_none());
    assert!(store.load_state(&off.0).unwrap().is_none());

    // A compaction pass: main's merge for the two (no arrival on the
    // output), the arrival field for the matching one.
    indexer.role = role::Role::Standalone;
    for n in [&inside, &outside, &off] {
        let mut opts =
            crate::compact_options(&indexer, kosha_write::CompactMode::Tiered, None, None);
        opts.policy.trigger_mergeable_segments = 2;
        opts.policy.min_mergeable_segments = 2;
        let outcome = crate::compaction_pass(&indexer, n, opts, "scope-test").unwrap();
        assert!(outcome.merged, "{}", n.0);
        let want = n == &inside;
        assert!(
            arrivals(&indexer, n).iter().all(|&a| a == want),
            "{}: {:?}",
            n.0,
            arrivals(&indexer, n)
        );
    }
}
