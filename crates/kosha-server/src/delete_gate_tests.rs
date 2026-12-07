//! Writes racing `DELETE /v1/namespaces/{ns}` on the namespace's own writer
//! (W1R8 T2). Child of `writer_lease_tests`. Covers the delete gate
//! (`delete_gate`), the shard sweep and the first-pass re-creation check of
//! `delete_namespace_recorded`, the incarnation check of
//! `discard_if_deleted_elsewhere`, and a namespace that can no longer publish.

use super::*;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;

/// Live document ids of `m`, read from the segment files on `state`'s disk.
fn ids_in(state: &AppState, id: &NamespaceId, m: &kosha_core::Manifest) -> Vec<String> {
    let mut out = Vec::new();
    for e in &m.segments {
        let dir = m.segment_dir(&state.data_dir, id, &e.segment_id);
        let Ok(reader) = kosha_segment::SegmentReader::open(dir) else {
            out.push(format!("<missing segment {}>", e.segment_id.0));
            continue;
        };
        let dead = m.tombstones.get(&e.segment_id);
        for r in reader.iter_doc_records() {
            let r = r.unwrap();
            if !dead.is_some_and(|d| d.contains(&r.doc_seq)) {
                out.push(r.doc_id.0);
            }
        }
    }
    out
}

fn body(response: &str) -> serde_json::Value {
    response
        .find("\r\n\r\n")
        .and_then(|at| serde_json::from_str(&response[at + 4..]).ok())
        .unwrap_or(serde_json::Value::Null)
}

/// Shard rows (`acme/docs/_shard-NNNN`) the control store holds.
fn shard_rows(shared: &Arc<Mutex<kosha_control::Controller>>) -> Vec<NamespaceId> {
    shared
        .lock()
        .unwrap()
        .list_namespaces()
        .iter()
        .filter(|id| id.0.starts_with("acme/docs/_shard-"))
        .cloned()
        .collect()
}

fn delete(state: &AppState) -> String {
    call(state, "DELETE /v1/namespaces/docs", serde_json::Value::Null)
}

fn ids(prefix: &str, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("{prefix}{i}")).collect()
}

fn refs(ids: &[String]) -> Vec<&str> {
    ids.iter().map(String::as_str).collect()
}

/// The object store of a delete's erase step: counts erasures and runs a
/// hook (once) inside the first one, i.e. while the DELETE is in flight.
struct EraseHook {
    hook: Mutex<Option<Hook>>,
    erased: AtomicUsize,
}

impl EraseHook {
    fn new(hook: Option<Hook>) -> Arc<Self> {
        Arc::new(Self {
            hook: Mutex::new(hook),
            erased: AtomicUsize::new(0),
        })
    }
}

impl namespace_deletion::RemotePrefixStore for EraseHook {
    fn delete_prefix(&self, _: &str) -> Result<usize, KoshaError> {
        self.erased.fetch_add(1, Ordering::SeqCst);
        if let Some(hook) = self.hook.lock().unwrap().take() {
            hook();
        }
        Ok(0)
    }
    fn count_prefix(&self, _: &str) -> Result<usize, KoshaError> {
        Ok(0)
    }
}

/// One write arrives while the DELETE erases the namespace's storage (after
/// it dropped the writer's state, before it answered). It is refused at
/// once with a retryable 503; the DELETE completes with the name gone and
/// no shard rows left; a write after it starts a new, empty incarnation.
fn a_write_during_the_delete_is_refused(shards: Option<u32>) {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (mut a, _) = state(&shared, role::Role::Ingest, true);
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<String>();
    let raced: Arc<Mutex<Option<String>>> = Arc::default();
    let raced_in = Arc::clone(&raced);
    a.remote_prefix_override = Some(EraseHook::new(Some(Box::new(move || {
        go_tx.send(()).unwrap();
        // A refused write answers at once. One that is let in waits for the
        // namespace's publication lock, which this DELETE holds: it does not
        // answer within the timeout, and the assertion below says so.
        *raced_in.lock().unwrap() = done_rx.recv_timeout(Duration::from_secs(5)).ok();
    }))));
    if let Some(n) = shards {
        let r = call(
            &a,
            "POST /v1/namespaces/docs/shards",
            serde_json::json!({ "shards": n }),
        );
        assert_eq!(status(&r), 200, "{r}");
    }
    assert_eq!(status(&write(&a, &refs(&ids("seed", 16)))), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert!(shards.is_none() || !shard_rows(&shared).is_empty());

    let deleted = std::thread::scope(|s| {
        let a = &a;
        s.spawn(move || {
            go_rx.recv().unwrap();
            let r = write(a, &refs(&ids("late", 8)));
            let _ = done_tx.send(r);
        });
        delete(a)
    });

    let raced = raced.lock().unwrap().clone();
    let raced = raced.expect("the write that met the DELETE was not answered at once");
    assert_eq!(status(&raced), 503, "{raced}");
    assert!(raced.contains("namespace_deleting"), "{raced}");
    assert!(raced.contains("\r\nretry-after: 1\r\n"), "{raced}");
    assert_eq!(status(&deleted), 200, "{deleted}");
    let answer = body(&deleted);
    assert_eq!(answer["storage_reclaimed"], true, "{deleted}");
    assert_eq!(answer["deletion"]["state"], "completed", "{deleted}");
    assert!(!shared.lock().unwrap().has_namespace(&ns()));
    assert_eq!(shard_rows(&shared), Vec::<NamespaceId>::new());
    assert_eq!(a.delete_gate.len(), 0, "no gate entry outlives the delete");

    // After the delete: a new incarnation, sharded again if asked to,
    // holding only what is written from now on.
    if let Some(n) = shards {
        let r = call(
            &a,
            "POST /v1/namespaces/docs/shards",
            serde_json::json!({ "shards": n }),
        );
        assert_eq!(status(&r), 200, "{r}");
    }
    assert_eq!(status(&write(&a, &["after"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    let q = call(
        &a,
        "POST /v1/namespaces/docs/search",
        serde_json::json!({ "query_text": "doc", "top_k": 100 }),
    );
    assert_eq!(status(&q), 200, "{q}");
    assert!(q.contains("after"), "{q}");
    assert!(!q.contains("seed") && !q.contains("late"), "{q}");
}

#[test]
fn a_write_during_a_delete_is_refused_and_the_name_stays_deleted() {
    a_write_during_the_delete_is_refused(None);
}

#[test]
fn a_write_during_a_sharded_delete_is_refused_and_leaves_no_shard_rows() {
    a_write_during_the_delete_is_refused(Some(4));
}

#[derive(Debug, Clone)]
struct Rec {
    thread: usize,
    seq: usize,
    start: Instant,
    end: Instant,
    response: String,
    ids: Vec<String>,
}

/// Four writers keep writing while a DELETE runs. Every write is answered
/// 200 or a `namespace_deleting` 503, and lands wholly before the delete
/// (deleted with it) or wholly after it (kept); the DELETE completes; no
/// shard row is left without its root; a second delete and a re-shard of
/// the name start clean. Returns how many writes the delete refused.
fn writes_race_a_delete(shards: Option<u32>, delay_ms: u64) -> usize {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, true);
    if let Some(n) = shards {
        let r = call(
            &a,
            "POST /v1/namespaces/docs/shards",
            serde_json::json!({ "shards": n }),
        );
        assert_eq!(status(&r), 200, "{r}");
    }
    assert_eq!(status(&write(&a, &refs(&ids("seed", 40)))), 200);
    assert_eq!(status(&flush(&a)), 200);

    let stop = AtomicBool::new(false);
    let recs = Mutex::new(Vec::<Rec>::new());
    let (d_start, d_end, deleted) = std::thread::scope(|s| {
        for thread in 0..4 {
            let (a, stop, recs) = (&a, &stop, &recs);
            s.spawn(move || {
                let mut seq = 0;
                while !stop.load(Ordering::SeqCst) {
                    let ids = ids(&format!("w{thread}-{seq}-"), 10);
                    let start = Instant::now();
                    let response = write(a, &refs(&ids));
                    let end = Instant::now();
                    recs.lock().unwrap().push(Rec {
                        thread,
                        seq,
                        start,
                        end,
                        response,
                        ids,
                    });
                    seq += 1;
                }
            });
        }
        std::thread::sleep(Duration::from_millis(delay_ms));
        let d_start = Instant::now();
        let deleted = delete(&a);
        let d_end = Instant::now();
        // The writers go on a little after the DELETE answered.
        std::thread::sleep(Duration::from_millis(30));
        stop.store(true, Ordering::SeqCst);
        (d_start, d_end, deleted)
    });
    assert_eq!(status(&deleted), 200, "{deleted}");
    let answer = body(&deleted);
    assert_eq!(answer["deletion"]["state"], "completed", "{deleted}");
    assert_eq!(answer["storage_reclaimed"], true, "{deleted}");
    assert_eq!(a.delete_gate.len(), 0);

    // Publish what the writer holds; nothing may fail (no segment of a new
    // incarnation was removed under it).
    let r = flush(&a);
    assert!([200, 404].contains(&status(&r)), "{r}");
    for shard in shard_rows(&shared) {
        if a.indexer.manifest_version(&shard).is_some() {
            a.indexer.flush_namespace(&shard).unwrap();
            a.publish_namespace(&shard).unwrap();
        }
    }

    // The name after the delete is a new, unsharded incarnation (or gone):
    // a shard row is an orphan.
    let root = shared.lock().unwrap().manifest(&ns()).cloned();
    if let Some(m) = &root {
        assert!(m.shards.is_none(), "the new incarnation is unsharded");
    }
    assert_eq!(
        shard_rows(&shared),
        Vec::<NamespaceId>::new(),
        "orphan shard rows"
    );
    let present: HashSet<String> = root
        .as_ref()
        .map(|m| ids_in(&a, &ns(), m))
        .unwrap_or_default()
        .into_iter()
        .collect();
    assert!(
        !present.iter().any(|id| id.starts_with("<missing")),
        "{present:?}"
    );

    let recs = recs.into_inner().unwrap();
    let refused = recs.iter().filter(|r| status(&r.response) == 503).count();
    let mut survivors_by_thread: HashMap<usize, Vec<(usize, bool)>> = HashMap::new();
    for r in &recs {
        match status(&r.response) {
            200 => {}
            503 => {
                assert!(r.response.contains("namespace_deleting"), "{}", r.response);
                assert!(
                    r.start < d_end && r.end > d_start,
                    "a write refused for a delete overlaps it"
                );
                continue;
            }
            other => panic!("write answered {other}: {}", r.response),
        }
        let n = r.ids.iter().filter(|id| present.contains(*id)).count();
        assert!(
            n == 0 || n == r.ids.len(),
            "write w{}-{} partly applied: {n}/{}",
            r.thread,
            r.seq,
            r.ids.len()
        );
        let survived = n == r.ids.len();
        if survived {
            assert!(
                r.end > d_start,
                "a write acknowledged before the delete survived it"
            );
        } else {
            assert!(
                r.start < d_end,
                "a write after the DELETE answered was lost"
            );
        }
        survivors_by_thread
            .entry(r.thread)
            .or_default()
            .push((r.seq, survived));
    }
    // Per writer: once a write survived the delete, every later one does.
    for (thread, mut writes) in survivors_by_thread {
        writes.sort_unstable();
        let first = writes.iter().position(|&(_, alive)| alive);
        if let Some(first) = first {
            assert!(
                writes[first..].iter().all(|&(_, alive)| alive),
                "writer {thread}: a write after a survivor was lost: {writes:?}"
            );
        }
    }

    if let Some(n) = shards {
        // A second delete, then the name sharded again: only what is
        // written now is in it, and it is searchable.
        let again = delete(&a);
        assert!([200, 404].contains(&status(&again)), "{again}");
        assert_eq!(shard_rows(&shared), Vec::<NamespaceId>::new());
        let r = call(
            &a,
            "POST /v1/namespaces/docs/shards",
            serde_json::json!({ "shards": n }),
        );
        assert_eq!(status(&r), 200, "{r}");
        assert_eq!(status(&write(&a, &["fresh1"])), 200);
        assert_eq!(status(&flush(&a)), 200);
        let q = call(
            &a,
            "POST /v1/namespaces/docs/search",
            serde_json::json!({ "query_text": "doc", "top_k": 100 }),
        );
        assert_eq!(status(&q), 200, "{q}");
        let mut docs = Vec::new();
        for shard in kosha_core::sharding::shard_namespaces(&ns(), n) {
            if let Some(m) = shared.lock().unwrap().manifest(&shard).cloned() {
                docs.extend(ids_in(&a, &shard, &m));
            }
        }
        assert_eq!(
            docs,
            ["fresh1"],
            "the re-sharded name holds only the new write"
        );
    }
    refused
}

fn race_iterations() -> u64 {
    std::env::var("DELETE_RACE_ITERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(6)
}

#[test]
fn writes_racing_a_delete_land_wholly_before_or_after_it() {
    let refused: usize = (0..race_iterations())
        .map(|i| writes_race_a_delete(None, 5 + (i % 10) * 3))
        .sum();
    assert!(
        refused > 0,
        "no write met a delete: the race was not exercised"
    );
}

#[test]
fn writes_racing_a_sharded_delete_leave_no_orphan_shards() {
    let refused: usize = (0..race_iterations())
        .map(|i| writes_race_a_delete(Some(4), 5 + (i % 10) * 3))
        .sum();
    assert!(
        refused > 0,
        "no write met a delete: the race was not exercised"
    );
}

/// Shard rows an earlier delete left behind (the root no longer lists
/// them, W1R8 T2) go with the next delete of the name, and a re-shard of it
/// afterwards works; before, it adopted their erased segments and every
/// search failed with 404 "segment not local".
#[test]
fn a_delete_removes_orphan_shard_rows_and_a_reshard_after_it_works() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, false);
    let r = call(
        &a,
        "POST /v1/namespaces/docs/shards",
        serde_json::json!({ "shards": 4 }),
    );
    assert_eq!(status(&r), 200, "{r}");
    assert_eq!(status(&write(&a, &refs(&ids("old", 40)))), 200);
    assert_eq!(status(&flush(&a)), 200);
    // An earlier delete that dropped only the root row: its shards remain.
    let root_version = shared.lock().unwrap().manifest(&ns()).unwrap().version;
    shared
        .lock()
        .unwrap()
        .delete_namespace(&ns(), root_version)
        .unwrap();
    let orphans = shard_rows(&shared);
    assert_eq!(orphans.len(), 4);
    // Another writer pod (no local state of the old name) re-creates it.
    let (b, _) = state(&shared, role::Role::Ingest, false);
    assert_eq!(status(&write(&b, &["new"])), 200);
    assert_eq!(status(&flush(&b)), 200);
    assert!(shared
        .lock()
        .unwrap()
        .manifest(&ns())
        .unwrap()
        .shards
        .is_none());

    let deleted = delete(&b);
    assert_eq!(status(&deleted), 200, "{deleted}");
    assert_eq!(
        shard_rows(&shared),
        Vec::<NamespaceId>::new(),
        "orphan shard rows survived the delete"
    );

    let r = call(
        &b,
        "POST /v1/namespaces/docs/shards",
        serde_json::json!({ "shards": 4 }),
    );
    assert_eq!(status(&r), 200, "{r}");
    assert_eq!(status(&write(&b, &["fresh1"])), 200);
    assert_eq!(status(&flush(&b)), 200);
    let q = call(
        &b,
        "POST /v1/namespaces/docs/search",
        serde_json::json!({ "query_text": "doc", "top_k": 100 }),
    );
    assert_eq!(status(&q), 200, "{q}");
    assert!(q.contains("fresh1") && !q.contains("old"), "{q}");
}

/// Another process re-creates the name after this DELETE dropped it and
/// before it erased the storage. The erase is skipped (it would delete the
/// new incarnation's objects) and the record stays pending, as a resume
/// does; the DELETE does not report "completed".
#[test]
fn a_name_recreated_during_the_delete_keeps_its_storage() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (mut a, store) = state(&shared, role::Role::Ingest, true);
    let erase = EraseHook::new(None);
    a.remote_prefix_override = Some(erase.clone());
    assert_eq!(status(&write(&a, &["a", "b"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    let elsewhere = Arc::clone(&shared);
    *store.on_versions.lock().unwrap() = Some(Box::new(move || {
        elsewhere.lock().unwrap().ensure_namespace(ns());
    }));

    let deleted = delete(&a);
    assert_eq!(status(&deleted), 200, "{deleted}");
    let answer = body(&deleted);
    assert_eq!(answer["storage_reclaimed"], false, "{deleted}");
    assert_eq!(answer["deletion"]["state"], "pending", "{deleted}");
    assert!(
        answer["deletion"]["last_error"]
            .as_str()
            .is_some_and(|e| e.contains("re-created")),
        "{deleted}"
    );
    assert_eq!(erase.erased.load(Ordering::SeqCst), 0, "storage was erased");
}

/// The copy this writer holds after its own delete is the new incarnation:
/// a registration that finds the rows created keeps it (W1R8 T2 discarded
/// writes acknowledged after the delete here). The copy of a name another
/// process deleted is the deleted incarnation, and goes.
#[test]
fn a_writers_post_delete_copy_is_not_discarded_as_the_deleted_one() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, true);
    assert_eq!(status(&write(&a, &refs(&ids("seed", 8)))), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(status(&delete(&a)), 200);
    assert_eq!(status(&write(&a, &["after"])), 200);
    assert!(a.indexer.published_version(&ns()).is_some_and(|v| v > 0));
    assert_eq!(a.indexer.pending_doc_count(&ns()), 1);
    {
        let lock = a.publication_lock(&ns());
        let _guard = lock.lock().unwrap();
        assert!(!a.discard_if_deleted_elsewhere(&ns()));
    }
    assert_eq!(
        a.indexer.pending_doc_count(&ns()),
        1,
        "the write acknowledged after the delete was discarded"
    );

    // Another process deletes the name and a registration there re-creates
    // it: this writer's copy is the deleted incarnation now.
    let held = a.indexer.published_version(&ns()).unwrap();
    let stored = shared.lock().unwrap().manifest(&ns()).map(|m| m.version);
    shared
        .lock()
        .unwrap()
        .delete_namespace(&ns(), stored.unwrap_or(held).max(held))
        .unwrap();
    shared.lock().unwrap().ensure_namespace(ns());
    {
        let lock = a.publication_lock(&ns());
        let _guard = lock.lock().unwrap();
        assert!(a.discard_if_deleted_elsewhere(&ns()));
    }
    assert_eq!(a.indexer.pending_doc_count(&ns()), 0);
}

/// A segment the manifest lists is gone from local disk before it was
/// uploaded: no publication can succeed. It is not retried (the idle timer
/// skips it, a publication fails at once), writes are refused, and a delete
/// of the namespace clears it.
#[cfg(feature = "s3")]
#[test]
fn a_segment_gone_from_local_disk_stops_the_namespaces_publications() {
    use crate::doc_store_fallback_tests::{temp_dir, FakeS3};
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, true);
    let s3 = FakeS3::start(temp_dir("delete-gate-unpublishable"));
    let a = s3.attach(a);
    assert_eq!(status(&write(&a, &["a", "b"])), 200);
    assert_eq!(status(&flush(&a)), 200);
    assert_eq!(status(&write(&a, &["c"])), 200);
    a.indexer.flush_namespace(&ns()).unwrap();
    let manifest = a.indexer.manifest_cloned(&ns()).unwrap();
    let last = manifest.segments.last().unwrap();
    std::fs::remove_dir_all(manifest.segment_dir(&a.data_dir, &ns(), &last.segment_id)).unwrap();

    let first = a.publish_namespace(&ns()).unwrap_err().to_string();
    assert!(first.contains("not on local disk"), "{first}");
    assert!(a.publication_lag.unpublishable_reason(&ns()).is_some());
    let again = a.publish_namespace(&ns()).unwrap_err().to_string();
    assert!(again.contains("cannot publish"), "not retried: {again}");
    let refused = write(&a, &["d"]);
    assert_eq!(status(&refused), 500, "{refused}");
    assert!(refused.contains("namespace_unpublishable"), "{refused}");
    let mut due = HashMap::new();
    let now = Instant::now();
    assert!(run_idle_flush_tick(&a, &mut due, Duration::ZERO, now).is_empty());
    assert!(run_idle_flush_tick(&a, &mut due, Duration::ZERO, now).is_empty());

    assert_eq!(status(&delete(&a)), 200);
    assert!(a.publication_lag.unpublishable_reason(&ns()).is_none());
    assert_eq!(status(&write(&a, &["e"])), 200);
    assert_eq!(status(&flush(&a)), 200);
}

/// A write already inside when the DELETE starts holds the delete off until
/// it answered: the DELETE takes none of the namespace's locks meanwhile,
/// and the write, ordered before the delete, goes with the namespace.
#[test]
fn a_delete_waits_for_a_write_already_inside() {
    let shared = Arc::new(Mutex::new(kosha_control::Controller::new()));
    let (a, _) = state(&shared, role::Role::Ingest, true);
    // The write creates the namespace, so it publishes before it answers:
    // holding the publication lock keeps it inside.
    let lock = a.publication_lock(&ns());
    let held = lock.lock().unwrap();
    let (written_tx, written_rx) = mpsc::channel::<String>();
    let (deleted_tx, deleted_rx) = mpsc::channel::<String>();
    std::thread::scope(|s| {
        let a = &a;
        s.spawn(move || written_tx.send(write(a, &["inflight"])).unwrap());
        let inside = Instant::now();
        while a.delete_gate.len() == 0 {
            assert!(
                inside.elapsed() < Duration::from_secs(5),
                "the write never entered"
            );
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(50));
        assert!(
            written_rx.try_recv().is_err(),
            "the write did not wait for the publication lock"
        );
        s.spawn(move || deleted_tx.send(delete(a)).unwrap());
        let closing = Instant::now();
        while !a.delete_gate.deleting(&ns()) {
            assert!(closing.elapsed() < Duration::from_secs(5));
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(100));
        assert!(deleted_rx.try_recv().is_err());
        assert!(
            a.branch_lock.try_lock().is_ok(),
            "the DELETE went on while a write was inside"
        );
        drop(held);
        let written = written_rx.recv().unwrap();
        assert_eq!(status(&written), 200, "{written}");
        let deleted = deleted_rx.recv().unwrap();
        assert_eq!(status(&deleted), 200, "{deleted}");
        assert_eq!(
            body(&deleted)["deletion"]["state"],
            "completed",
            "{deleted}"
        );
    });
    assert!(!shared.lock().unwrap().has_namespace(&ns()));
    assert_eq!(a.delete_gate.len(), 0);
}
