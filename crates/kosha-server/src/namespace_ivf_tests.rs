//! G4 step 1: the namespace vector index build endpoint and shadow reads,
//! end to end on a local (no object store) server state.

use std::sync::{Arc, Mutex};

use kosha_core::row_ids::set_namespace_ivf_enabled_for_tests;
use kosha_core::{Document, DocumentId, Field, FilterClause, KnnQuery, NamespaceId};

use crate::namespace_ivf::{handle_admin, run_build, run_shadow, shadow_job_for_tests};
use crate::tests::test_state;
use crate::*;
use kosha_segment::namespace_ivf::BuildParams;

/// Serializes the tests that flip the process-wide switch.
static SWITCH: Mutex<()> = Mutex::new(());

const DIM: usize = 16;

fn vector(i: u64) -> Vec<f32> {
    let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut next = || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        (x >> 11) as f32 / (1u64 << 53) as f32 - 0.5
    };
    let centre = (i % 24) as usize;
    (0..DIM)
        .map(|j| if (centre + j).is_multiple_of(4) { 1.0 } else { 0.0 } + 0.3 * next())
        .collect()
}

fn index(state: &AppState, ns: &NamespaceId, range: std::ops::Range<u64>) {
    let docs = range
        .map(|i| Document {
            id: DocumentId(format!("d{i}")),
            fields: vec![
                Field::vector("emb", vector(i)),
                Field::keyword("id", format!("d{i}")),
                Field::keyword("half", if i % 2 == 0 { "even" } else { "odd" }),
            ],
        })
        .collect();
    state.indexer.index_documents(ns.clone(), docs).unwrap();
    state.indexer.flush_namespace(ns).unwrap();
    state.publish_namespace(ns).unwrap();
}

fn knn_body(q: &[f32], filter: Option<serde_json::Value>) -> String {
    let mut knn = serde_json::json!({"field": "emb", "vector": q, "k": 10, "num_candidates": 20});
    if let Some(f) = filter {
        knn["filter"] = f;
    }
    serde_json::json!({"query_text": "", "knn": knn, "max_results": 10}).to_string()
}

/// `(doc_id, score)` of a 200 search response.
fn hits(response: &str) -> Vec<(String, f64)> {
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    response_body_json(response)["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| {
            (
                h["doc_id"].as_str().unwrap().to_string(),
                h["score"].as_f64().unwrap(),
            )
        })
        .collect()
}

fn shadow(
    state: &AppState,
    ns: &NamespaceId,
    q: &[f32],
    served: &[(String, f64)],
    filter: Option<FilterClause>,
) -> crate::namespace_ivf::ShadowOutcome {
    let manifest = Arc::new(state.hydrated_remote_manifest(ns).unwrap().unwrap());
    let knn = KnnQuery {
        field: "emb".into(),
        vector: q.to_vec(),
        k: 10,
        num_candidates: 20,
        filter,
        vectors: None,
        scoring: None,
        query_text: None,
        embedding_model: None,
        exact: false,
    };
    let job = shadow_job_for_tests(
        ns,
        manifest,
        knn,
        served.iter().map(|(id, _)| id.clone()).collect(),
    );
    run_shadow(state, &job).unwrap()
}

fn admin(state: &AppState, body: serde_json::Value) -> String {
    handle_admin(body.to_string().as_bytes(), "test", state)
}

#[test]
fn shadow_reads_find_the_served_neighbours_and_never_change_served_results() {
    let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
    set_namespace_ivf_enabled_for_tests(Some(true));
    let state = test_state();
    // Every direct shadow call below runs (no time-share spacing).
    state.ivf.set_config_for_tests(ShadowConfig {
        io_share: 1.0,
        ..ShadowConfig::default()
    });
    let ns = NamespaceId("test/ivfns".into());
    index(&state, &ns, 0..400);
    // Opting in after data exists: the existing segments get row ids at
    // the build (the builder's own CAS), later ones at their publish.
    let put = handle_put_schema_with_ns(
        "ivfns",
        "test",
        br#"{"vector_index": {"mode": "shadow"}}"#,
        &state,
    );
    assert!(put.starts_with("HTTP/1.1 200"), "{put}");
    index(&state, &ns, 400..800);
    index(&state, &ns, 800..1200);

    let queries: Vec<Vec<f32>> = (0..12).map(|i| vector(50_000 + i)).collect();
    let served_before: Vec<_> = queries
        .iter()
        .map(|q| {
            hits(&handle_search_post_with_ns(
                "ivfns",
                "test",
                knn_body(q, None).as_bytes(),
                &state,
            ))
        })
        .collect();

    // The endpoint only starts a background build; the build itself:
    let report = run_build(&state, &ns, "emb", &BuildParams::default());
    assert_eq!(report["state"], "done", "{report}");
    assert_eq!(report["docs"], 1200, "{report}");
    assert_eq!(report["threads"], 2, "{report}");
    let first_prefix = report["reference"]["prefix"].as_str().unwrap().to_string();
    let manifest = state.hydrated_remote_manifest(&ns).unwrap().unwrap();
    let reference = &manifest.vector_indexes["emb"];
    assert_eq!(reference.docs, 1200);
    assert_eq!(reference.covered_below, manifest.next_row_id);
    assert!(manifest.segments.iter().all(|e| e.row_ids.is_some()));

    // Served results with the index present and shadow on: identical.
    let (mut hit, mut total) = (0, 0);
    for (q, before) in queries.iter().zip(&served_before) {
        let after = hits(&handle_search_post_with_ns(
            "ivfns",
            "test",
            knn_body(q, None).as_bytes(),
            &state,
        ));
        assert_eq!(&after, before);
        let out = shadow(&state, &ns, q, &after, None);
        assert_eq!(out.ids.len(), 10);
        assert_eq!(out.served, 10);
        assert!(out.stats.entries_scanned > 0 && out.stats.rescored > 0);
        assert_eq!(out.uncovered_docs, 0);
        hit += out.hits;
        total += out.served;
    }
    assert!(
        hit as f64 / total as f64 >= 0.9,
        "shadow recall {hit}/{total}"
    );

    // The writer adopts the index reference on its next publish, and the
    // segment it publishes is uncovered.
    index(&state, &ns, 1200..1201);
    let manifest = state.hydrated_remote_manifest(&ns).unwrap().unwrap();
    assert!(
        manifest.vector_indexes.contains_key("emb"),
        "a writer publish dropped the index"
    );
    let out = shadow(&state, &ns, &queries[0], &served_before[0], None);
    assert_eq!(
        out.uncovered_docs, 1,
        "the one document published after the build"
    );

    // A filter: every shadow hit passes it, and the budget is widened.
    let even = FilterClause::Term {
        term: std::collections::HashMap::from([("half".to_string(), "even".to_string())]),
    };
    let filtered = hits(&handle_search_post_with_ns(
        "ivfns",
        "test",
        knn_body(
            &queries[0],
            Some(serde_json::json!({"term": {"half": "even"}})),
        )
        .as_bytes(),
        &state,
    ));
    let out = shadow(&state, &ns, &queries[0], &filtered, Some(even));
    assert!(
        out.ids
            .iter()
            .all(|id| id[1..].parse::<u64>().unwrap() % 2 == 0),
        "{:?}",
        out.ids
    );
    let s = out.selectivity.unwrap();
    assert!((0.45..0.55).contains(&s), "{s}");
    assert!((out.filter_scale - 1.0 / s).abs() < 1e-9);
    assert_eq!(out.stats.budget, (20.0 * out.filter_scale).ceil() as usize);

    // Deletes and compaction: row ids survive the merge, a deleted
    // document is never a shadow hit.
    let unfiltered = shadow(&state, &ns, &queries[0], &served_before[0], None);
    let gone = unfiltered.ids[0].clone();
    let filter: FilterClause =
        serde_json::from_value(serde_json::json!({"term": {"id": gone}})).unwrap();
    let m = state.indexer.manifest(&ns).unwrap();
    assert_eq!(state.indexer.delete_by_query(&ns, &m, &filter).unwrap(), 1);
    state.publish_namespace(&ns).unwrap();
    // Tombstoned, still in its segment: the index still holds it, the
    // shadow must drop it.
    let tombstoned = shadow(&state, &ns, &queries[0], &served_before[0], None);
    assert!(
        !tombstoned.ids.contains(&gone),
        "a tombstoned document was returned: {gone}"
    );
    assert!(tombstoned.dead >= 1, "{tombstoned:?}");
    assert!(state.indexer.compact_namespace(&ns).unwrap().merged);
    state.publish_namespace(&ns).unwrap();
    let merged = state.hydrated_remote_manifest(&ns).unwrap().unwrap();
    assert!(merged
        .segments
        .iter()
        .any(|e| e.row_ids.is_some_and(|s| s.f)));
    let served = hits(&handle_search_post_with_ns(
        "ivfns",
        "test",
        knn_body(&queries[0], None).as_bytes(),
        &state,
    ));
    let after = shadow(&state, &ns, &queries[0], &served, None);
    assert!(
        !after.ids.contains(&gone),
        "a deleted document came back: {gone}"
    );
    assert!(after.hits >= 8, "{after:?}");

    // Rebuilds: each publishes a new generation and collects all but the
    // new one and the one it replaced; a build over its disk limit fails
    // and publishes nothing.
    let gens_dir = state.data_dir.join("test/ivfns/ivf/emb");
    let second = run_build(&state, &ns, "emb", &BuildParams::default());
    let third = run_build(&state, &ns, "emb", &BuildParams::default());
    assert_eq!(third["state"], "done", "{third}");
    assert_eq!(third["generations_collected"], 1, "{third}");
    let mut left: Vec<String> = std::fs::read_dir(&gens_dir)
        .unwrap()
        .map(|e| {
            format!(
                "test/ivfns/ivf/emb/{}",
                e.unwrap().file_name().into_string().unwrap()
            )
        })
        .collect();
    left.sort();
    let mut want = vec![
        second["reference"]["prefix"].as_str().unwrap().to_string(),
        third["reference"]["prefix"].as_str().unwrap().to_string(),
    ];
    want.sort();
    assert_eq!(left, want);
    assert!(!left.contains(&first_prefix));
    let tiny = BuildParams {
        max_disk_bytes: 1024,
        ..BuildParams::default()
    };
    let refused = run_build(&state, &ns, "emb", &tiny);
    assert_eq!(refused["state"], "failed", "{refused}");
    assert!(
        refused["error"].as_str().unwrap().contains("local disk"),
        "{refused}"
    );
    let now = state.hydrated_remote_manifest(&ns).unwrap().unwrap();
    assert_eq!(
        now.vector_indexes["emb"].prefix,
        third["reference"]["prefix"].as_str().unwrap()
    );

    // Switch off: search answers as before and nothing is shadowed.
    set_namespace_ivf_enabled_for_tests(Some(false));
    let off = hits(&handle_search_post_with_ns(
        "ivfns",
        "test",
        knn_body(&queries[0], None).as_bytes(),
        &state,
    ));
    assert_eq!(off, served);
    let refused = admin(
        &state,
        serde_json::json!({"namespace": "ivfns", "field": "emb", "action": "build"}),
    );
    assert!(refused.starts_with("HTTP/1.1 400"), "{refused}");
    set_namespace_ivf_enabled_for_tests(None);
}

#[test]
fn a_build_needs_the_namespace_opt_in() {
    let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
    set_namespace_ivf_enabled_for_tests(Some(true));
    let state = test_state();
    let ns = NamespaceId("test/plain".into());
    index(&state, &ns, 0..50);
    let refused = run_build(&state, &ns, "emb", &BuildParams::default());
    assert_eq!(refused["state"], "failed", "{refused}");
    assert!(
        refused["error"].as_str().unwrap().contains("opt in"),
        "{refused}"
    );
    // The status records the failure; it is not left "running".
    let status = admin(
        &state,
        serde_json::json!({"namespace": "plain", "action": "status"}),
    );
    assert!(status.contains(r#""state":"failed""#), "{status}");
    let manifest = state.hydrated_remote_manifest(&ns).unwrap().unwrap();
    assert!(manifest.segments.iter().all(|e| e.row_ids.is_none()));
    assert!(manifest.vector_indexes.is_empty());
    let status = admin(
        &state,
        serde_json::json!({"namespace": "plain", "action": "status"}),
    );
    assert!(status.starts_with("HTTP/1.1 200"), "{status}");
    set_namespace_ivf_enabled_for_tests(None);
}

/// The `emulate_today` diagnostic: with a budget covering every posting it
/// is an exact search, so it must return the exact top k.
#[test]
fn emulate_today_with_every_posting_is_exact() {
    let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
    set_namespace_ivf_enabled_for_tests(Some(true));
    let state = test_state();
    let ns = NamespaceId("test/emu".into());
    index(&state, &ns, 0..300);
    index(&state, &ns, 300..600);
    let q = vector(77_000);
    let exact = {
        let mut body: serde_json::Value = serde_json::from_str(&knn_body(&q, None)).unwrap();
        body["knn"]["exact"] = true.into();
        hits(&handle_search_post_with_ns(
            "emu",
            "test",
            body.to_string().as_bytes(),
            &state,
        ))
    };
    let out = admin(
        &state,
        serde_json::json!({"namespace": "emu", "field": "emb", "action": "emulate_today",
                           "queries": [q], "budget": 1_000_000}),
    );
    assert!(out.starts_with("HTTP/1.1 200"), "{out}");
    let v = response_body_json(&out);
    let got: Vec<String> = serde_json::from_value(v["results"][0].clone()).unwrap();
    let want: Vec<String> = exact.into_iter().map(|(id, _)| id).collect();
    assert_eq!(got, want);
    assert_eq!(v["docs_scanned"][0], 600);
    // The default budget is today's rule and scans fewer documents.
    let auto = admin(
        &state,
        serde_json::json!({"namespace": "emu", "field": "emb", "action": "emulate_today",
                           "queries": [q], "num_candidates": 2}),
    );
    let v = response_body_json(&auto);
    assert!(v["docs_scanned"][0].as_u64().unwrap() < 600, "{v}");
    set_namespace_ivf_enabled_for_tests(None);
}

// ─── Shadow I/O bounds (fix/g4-shadow-io) ──────────────────────────────────

use crate::namespace_ivf::{ShadowConfig, ShadowDisk, SkipReason, TimeShare};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[test]
fn shadow_config_reads_the_environment_and_samples_evenly() {
    let d = ShadowConfig::default();
    assert_eq!(d.sample_rate, 1.0, "default: every qualifying search");
    assert_eq!(d.disk_bytes, 1 << 30, "the previous fixed cap");
    assert_eq!(
        d.query_fetch_bytes, 0,
        "default: the index's largest cell pair"
    );
    let env = |pairs: &'static [(&'static str, &'static str)]| {
        move |k: &str| {
            pairs
                .iter()
                .find(|(key, _)| *key == k)
                .map(|(_, v)| v.to_string())
        }
    };
    let c = ShadowConfig::from_lookup_for_tests(env(&[
        ("KOSHA_IVF_SHADOW_SAMPLE_RATE", "0.25"),
        ("KOSHA_IVF_SHADOW_QUERY_FETCH_BYTES", "1000"),
        ("KOSHA_IVF_SHADOW_IO_SHARE", "0.5"),
        ("KOSHA_IVF_SHADOW_DISK_BYTES", "5000"),
        ("KOSHA_IVF_SHADOW_THREADS", "3"),
    ]));
    assert_eq!(
        c,
        ShadowConfig {
            sample_rate: 0.25,
            query_fetch_bytes: 1000,
            io_share: 0.5,
            disk_bytes: 5000,
            threads: 3,
        }
    );
    // Invalid values keep the default.
    let bad = ShadowConfig::from_lookup_for_tests(env(&[
        ("KOSHA_IVF_SHADOW_SAMPLE_RATE", "1.5"),
        ("KOSHA_IVF_SHADOW_IO_SHARE", "-1"),
        ("KOSHA_IVF_SHADOW_THREADS", "0"),
        ("KOSHA_IVF_SHADOW_DISK_BYTES", "lots"),
    ]));
    assert_eq!(bad, d);
    // Exactly floor(n x rate) of the first n, spread evenly.
    for (rate, n, want) in [
        (0.25, 100u64, 25usize),
        (0.0, 50, 0),
        (1.0, 50, 50),
        (0.1, 1000, 100),
    ] {
        let c = ShadowConfig {
            sample_rate: rate,
            ..d
        };
        let picked: Vec<u64> = (0..n).filter(|i| c.sampled_for_tests(*i)).collect();
        assert_eq!(picked.len(), want, "rate {rate}");
        if want > 1 {
            let gaps: HashSet<u64> = picked.windows(2).map(|w| w[1] - w[0]).collect();
            assert_eq!(gaps.len(), 1, "evenly spread at {rate}: {gaps:?}");
        }
    }
}

/// The time share: work of `t` at share `s` blocks the next sample for
/// `t (1 - s) / s`, so over time the shadow works at most `s` of the wall
/// clock; work done while blocked queues behind (never forgiven).
#[test]
fn the_time_share_bounds_the_shadows_fraction_of_wall_time() {
    let t0 = Instant::now();
    let mut share = TimeShare::default();
    assert!(share.ready(0.05, t0), "the first sample runs");
    share.charge(0.05, Duration::from_millis(100), t0);
    // 100 ms of work at 5 % = 1.9 s of wait.
    assert!(!share.ready(0.05, t0 + Duration::from_millis(1899)));
    assert!(share.ready(0.05, t0 + Duration::from_millis(1900)));
    // Over a long run: 1000 samples of 10 ms each take >= 1000 x 10 / 0.05
    // ms of wall time.
    let mut s = TimeShare::default();
    let (mut now, mut worked, mut ran) = (t0, Duration::ZERO, 0);
    while ran < 1000 {
        if s.ready(0.05, now) {
            let spent = Duration::from_millis(10);
            now += spent;
            worked += spent;
            s.charge(0.05, spent, now);
            ran += 1;
        } else {
            now += Duration::from_millis(1);
        }
    }
    let frac = worked.as_secs_f64() / now.duration_since(t0).as_secs_f64();
    assert!(frac <= 0.0505, "worked {frac:.4} of wall time");
    // 0 never runs; 1 never waits.
    let mut off = TimeShare::default();
    assert!(!off.ready(0.0, t0));
    let mut full = TimeShare::default();
    full.charge(1.0, Duration::from_secs(10), t0);
    assert!(full.ready(1.0, t0));
    off.charge(0.0, Duration::from_secs(1), t0);
}

fn file(dir: &Path, name: &str, bytes: usize) -> PathBuf {
    let p = dir.join(name);
    std::fs::write(&p, vec![7u8; bytes]).unwrap();
    p
}

/// A probe holds its files pinned; even with the local files at twice the
/// cap, room is made only from unpinned files of evictable (superseded)
/// indexes, and when that is not enough nothing is deleted at all.
#[test]
fn a_shadow_at_twice_the_cap_never_deletes_pinned_or_current_files() {
    let dir = crate::tests::test_dir();
    std::fs::create_dir_all(&dir).unwrap();
    let mut disk = ShadowDisk::default();
    let cap = 300;
    // 600 bytes local = 2 x cap: four of an old (superseded) generation,
    // two of them pinned by an in-flight probe; two of the current one.
    let old: Vec<PathBuf> = (0..4)
        .map(|i| file(&dir, &format!("old{i}"), 100))
        .collect();
    let cur: Vec<PathBuf> = (0..2)
        .map(|i| file(&dir, &format!("cur{i}"), 100))
        .collect();
    for p in &old {
        disk.track(p, "ns/ivf/emb/g1", 100);
    }
    for p in &cur {
        disk.track(p, "ns/ivf/emb/g2", 100);
    }
    let in_flight = vec![old[0].clone(), old[1].clone()];
    disk.pin(&in_flight);
    let keep = |i: &str| i == "ns/ivf/emb/g2";
    let mut remove = |p: &Path| std::fs::remove_file(p).unwrap();
    // 600 + 100 needs 400 freed; only 200 (old2, old3) may go: refused,
    // and nothing deleted.
    assert!(!disk.make_room(100, cap, &keep, &mut remove));
    assert!(old.iter().chain(&cur).all(|p| p.is_file()));
    assert_eq!(disk.evicted, 0);
    // The probe ends: its files become evictable. Room is made oldest
    // first, never from the current index.
    disk.unpin(&in_flight);
    assert!(disk.make_room(100, cap, &keep, &mut remove));
    assert_eq!(disk.evicted, 400);
    assert!(old.iter().all(|p| !p.exists()));
    assert!(
        cur.iter().all(|p| p.is_file()),
        "a current index was evicted"
    );
    // The reservation counts until released; current files are never room.
    assert!(!disk.make_room(1, cap, &keep, &mut remove));
    disk.release(100);
    assert!(disk.make_room(1, cap, &keep, &mut remove));
    assert!(cur.iter().all(|p| p.is_file()));
    let _ = std::fs::remove_dir_all(&dir);
}

/// Builds an index of namespace `test/{name}` on `state` whose objects are
/// then only in "object storage" (`state.ivf.test_remote`, a directory);
/// the local copy removed. `(namespace, prefix, index bytes)`.
fn remote_index(state: &AppState, name: &str, docs: u64) -> (NamespaceId, PathBuf, u64) {
    let ns = NamespaceId(format!("test/{name}"));
    let put = handle_put_schema_with_ns(
        name,
        "test",
        br#"{"vector_index": {"mode": "shadow"}}"#,
        state,
    );
    assert!(put.starts_with("HTTP/1.1 200"), "{put}");
    index(state, &ns, 0..docs / 2);
    index(state, &ns, docs / 2..docs);
    let (prefix, bytes) = remote_build(state, &ns);
    (ns, prefix, bytes)
}

/// Build (several L1 cells: 200 docs each), move the output to the remote
/// directory, and publish once so the writer adopts the reference.
fn remote_build(state: &AppState, ns: &NamespaceId) -> (PathBuf, u64) {
    let params = BuildParams {
        cell_target: 200,
        ..BuildParams::default()
    };
    let report = run_build(state, ns, "emb", &params);
    assert_eq!(report["state"], "done", "{report}");
    assert!(report["cells"].as_u64().unwrap() >= 3, "{report}");
    let prefix = report["reference"]["prefix"].as_str().unwrap().to_string();
    let bytes = report["reference"]["bytes"].as_u64().unwrap();
    // The writer adopts the index reference at its next publish (the
    // served view's manifest); the one document it adds is uncovered.
    let next = state
        .hydrated_remote_manifest(ns)
        .unwrap()
        .unwrap()
        .next_row_id;
    index(state, ns, 100_000 + next..100_001 + next);
    let remote = state
        .ivf
        .test_remote
        .lock()
        .unwrap()
        .get_or_insert_with(crate::tests::test_dir)
        .clone();
    let local = state.data_dir.join(&prefix);
    std::fs::create_dir_all(remote.join(&prefix)).unwrap();
    for e in std::fs::read_dir(&local).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), remote.join(&prefix).join(e.file_name())).unwrap();
    }
    std::fs::remove_dir_all(&local).unwrap();
    (PathBuf::from(prefix), bytes)
}

fn remote_index_state(name: &str) -> (Arc<AppState>, NamespaceId, PathBuf, u64) {
    // Shared (self_ref wired), like the server: the shadow workers hold it.
    let state = AppState::new_shared(crate::tests::test_dir());
    let (ns, prefix, bytes) = remote_index(&state, name, 1200);
    (state, ns, prefix, bytes)
}

/// Bytes of index files local under `prefix`.
fn local_bytes(state: &AppState, prefix: &Path) -> u64 {
    std::fs::read_dir(state.data_dir.join(prefix))
        .map(|d| d.map(|e| e.unwrap().metadata().unwrap().len()).sum())
        .unwrap_or(0)
}

/// Direct-call tests: the served search must not also queue a background
/// shadow (sample rate 0), and samples are not spaced out (share 1).
fn direct(config: ShadowConfig) -> ShadowConfig {
    ShadowConfig {
        sample_rate: 0.0,
        ..config
    }
}

fn unpaced() -> ShadowConfig {
    direct(ShadowConfig {
        io_share: 1.0,
        ..ShadowConfig::default()
    })
}

fn try_shadow(
    state: &AppState,
    ns: &NamespaceId,
    q: &[f32],
    filter: Option<FilterClause>,
) -> crate::namespace_ivf::ShadowOutcome {
    let served = hits(&handle_search_post_with_ns(
        &ns.0["test/".len()..],
        "test",
        knn_body(q, filter.as_ref().map(|f| serde_json::to_value(f).unwrap())).as_bytes(),
        state,
    ));
    shadow(state, ns, q, &served, filter)
}

fn even() -> FilterClause {
    FilterClause::Term {
        term: std::collections::HashMap::from([("half".to_string(), "even".to_string())]),
    }
}

#[test]
fn shadow_fetches_are_budgeted_skipped_whole_and_converge_without_thrash() {
    let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
    set_namespace_ivf_enabled_for_tests(Some(true));
    let (state, ns, prefix, index_bytes) = remote_index_state("ivfio");
    let q = vector(60_000);

    // (a) An index larger than the disk cap is never shadowed: nothing
    // fetched, not even its top level.
    state.ivf.set_config_for_tests(ShadowConfig {
        disk_bytes: index_bytes - 1,
        ..unpaced()
    });
    let out = try_shadow(&state, &ns, &q, None);
    assert_eq!(out.skipped, Some(SkipReason::IndexTooLarge), "{out:?}");
    assert_eq!(local_bytes(&state, &prefix), 0);

    // (b) Share 0: never runs, nothing fetched.
    state.ivf.set_config_for_tests(ShadowConfig {
        io_share: 0.0,
        ..unpaced()
    });
    let out = try_shadow(&state, &ns, &q, None);
    assert_eq!(out.skipped, Some(SkipReason::Share), "{out:?}");
    assert_eq!(local_bytes(&state, &prefix), 0);

    // (c) Default share: one sample runs, the next is spaced out.
    state
        .ivf
        .set_config_for_tests(direct(ShadowConfig::default()));
    let first = try_shadow(&state, &ns, &q, None);
    let second = try_shadow(&state, &ns, &q, None);
    assert_ne!(first.skipped, Some(SkipReason::Share), "{first:?}");
    assert_eq!(second.skipped, Some(SkipReason::Share), "{second:?}");

    // (d) The default per-sample budget (one cell pair) is below what a
    // wide (filtered) probe needs: the probe is skipped whole (no entries
    // scanned), each skip warms at most one budget, the probe runs once its
    // files are local, and after that nothing is fetched again.
    state.ivf.set_config_for_tests(unpaced());
    let mut skipped = 0;
    let mut before = local_bytes(&state, &prefix);
    let ran = loop {
        let out = try_shadow(&state, &ns, &q, Some(even()));
        let now = local_bytes(&state, &prefix);
        before = now.max(before);
        if out.skipped.is_none() {
            break out;
        }
        assert_eq!(out.skipped, Some(SkipReason::QueryBudget), "{out:?}");
        assert_eq!(out.stats.entries_scanned, 0, "a skipped probe ran: {out:?}");
        assert!(out.warmed_bytes > 0, "no progress: {out:?}");
        skipped += 1;
        assert!(skipped <= 12, "never converged");
    };
    assert!(skipped >= 1, "the budget was meant to be too small");
    assert_eq!(ran.plan, "probe");
    assert!(ran.stats.entries_scanned > 0);
    assert!(ran.hits >= 7, "{ran:?}");
    let settled = local_bytes(&state, &prefix);
    assert!(settled <= index_bytes);
    for i in 0..10 {
        let out = try_shadow(&state, &ns, &vector(61_000 + i), Some(even()));
        assert!(out.skipped.is_none(), "{out:?}");
        assert_eq!(out.fetched_bytes, 0, "fetched again: thrash");
    }
    assert_eq!(local_bytes(&state, &prefix), settled);
    assert_eq!(state.ivf.disk.lock().unwrap().evicted, 0);
    set_namespace_ivf_enabled_for_tests(None);
}

/// B2: a cell file larger than the configured per-sample budget is still
/// fetched (the budget is never below the largest cell pair), and warming
/// passes over a file that does not fit what is left instead of stopping:
/// with a 1-byte configured budget the probe still converges.
#[test]
fn a_cell_larger_than_the_configured_budget_is_still_fetched() {
    let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
    set_namespace_ivf_enabled_for_tests(Some(true));
    let (state, ns, prefix, index_bytes) = remote_index_state("ivfbig");
    state.ivf.set_config_for_tests(ShadowConfig {
        query_fetch_bytes: 1,
        ..unpaced()
    });
    let q = vector(65_000);
    let mut runs = 0;
    for _ in 0..16 {
        let out = try_shadow(&state, &ns, &q, Some(even()));
        match out.skipped {
            None => {
                runs += 1;
                assert!(out.hits >= 7, "{out:?}");
                break;
            }
            Some(SkipReason::QueryBudget) => assert!(out.warmed_bytes > 0, "{out:?}"),
            other => panic!("{other:?}: {out:?}"),
        }
    }
    assert_eq!(
        runs, 1,
        "a cell above the configured budget was never fetched"
    );
    assert!(local_bytes(&state, &prefix) <= index_bytes);
    set_namespace_ivf_enabled_for_tests(None);
}

/// B1: five shadowed indexes, each under the disk cap, together over it,
/// queried round-robin: once the cap is full the ones that do not fit are
/// skipped (`disk`) — no index evicts another, so total fetched stays
/// bounded by the cap however many rounds run. A rebuild supersedes a
/// generation, and only its files are then evicted.
#[test]
fn shadowed_indexes_over_the_cap_never_evict_each_other() {
    let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
    set_namespace_ivf_enabled_for_tests(Some(true));
    let state = AppState::new_shared(crate::tests::test_dir());
    let indexes: Vec<(NamespaceId, PathBuf, u64)> = (0..5)
        .map(|i| remote_index(&state, &format!("rr{i}"), 600))
        .collect();
    let biggest = indexes.iter().map(|i| i.2).max().unwrap();
    let total: u64 = indexes.iter().map(|i| i.2).sum();
    // Room for about two and a half indexes.
    let cap = total / 2;
    assert!(biggest < cap && total > cap);
    state.ivf.set_config_for_tests(ShadowConfig {
        disk_bytes: cap,
        query_fetch_bytes: u64::MAX / 4,
        ..unpaced()
    });
    let local = |idx: &[(NamespaceId, PathBuf, u64)]| -> u64 {
        idx.iter().map(|(_, p, _)| local_bytes(&state, p)).sum()
    };
    let mut fetched_after_round = Vec::new();
    let mut disk_skips = 0;
    for round in 0..4 {
        let mut fetched = 0;
        for (i, (ns, _, _)) in indexes.iter().enumerate() {
            // Unfiltered: at this size the plan holds every cell (a
            // filter here would be small enough to score exactly).
            let out = try_shadow(&state, ns, &vector(70_000 + round * 10 + i as u64), None);
            // Fetched for the probe plus warmed after a skip: every byte
            // brought local.
            fetched += out.fetched_bytes + out.warmed_bytes;
            match out.skipped {
                None => assert_eq!(out.plan, "probe", "{out:?}"),
                Some(SkipReason::Disk) => disk_skips += 1,
                other => panic!("{other:?}: {out:?}"),
            }
        }
        fetched_after_round.push(fetched);
        assert!(local(&indexes) <= cap, "over the cap");
        assert_eq!(state.ivf.disk.lock().unwrap().evicted, 0, "round {round}");
    }
    assert!(disk_skips > 0, "the cap was meant to be too small");
    let total_fetched: u64 = fetched_after_round.iter().sum();
    assert!(
        total_fetched <= cap,
        "fetched {total_fetched} over 4 rounds > cap {cap}: re-fetching"
    );
    assert!(
        fetched_after_round[1..].iter().all(|&f| f == 0),
        "re-fetched after the first round: {fetched_after_round:?}"
    );

    // A rebuild of rr0 supersedes its first generation: loading the new
    // one makes only the old one's files evictable.
    let (ns0, old0, _) = &indexes[0];
    let old_bytes = local_bytes(&state, old0);
    assert!(old_bytes > 0);
    let before_rebuild: Vec<u64> = indexes[1..]
        .iter()
        .map(|(_, p, _)| local_bytes(&state, p))
        .collect();
    let (new0, _) = remote_build(&state, ns0);
    let out = try_shadow(&state, ns0, &vector(80_000), None);
    // The new generation fits only by evicting the old one.
    assert!(out.skipped.is_none(), "{out:?}");
    assert!(local_bytes(&state, &new0) > 0);
    let evicted = state.ivf.disk.lock().unwrap().evicted;
    assert!(
        evicted > 0 && evicted <= old_bytes,
        "{evicted} vs {old_bytes}"
    );
    // Every other index's local files are where they were.
    assert_eq!(
        indexes[1..]
            .iter()
            .map(|(_, p, _)| local_bytes(&state, p))
            .collect::<Vec<_>>(),
        before_rebuild
    );
    set_namespace_ivf_enabled_for_tests(None);
}

/// Files of an older generation pinned by an in-flight probe, at twice
/// the cap: a new probe that needs room is skipped (`disk`) and deletes
/// nothing; once unpinned they are evicted to make room.
#[test]
fn a_probe_needing_room_never_deletes_files_another_probe_reads() {
    let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
    set_namespace_ivf_enabled_for_tests(Some(true));
    let (state, ns, prefix, index_bytes) = remote_index_state("ivfpin");
    let cap = index_bytes + 1;
    state.ivf.set_config_for_tests(ShadowConfig {
        disk_bytes: cap,
        query_fetch_bytes: u64::MAX / 4,
        ..unpaced()
    });
    // An older generation (g1) of the same field, superseded once the
    // current one loads.
    let old_dir = state.data_dir.join("test/ivfpin/ivf/emb/g1");
    std::fs::create_dir_all(&old_dir).unwrap();
    let per = (cap / 2) as usize;
    let old: Vec<PathBuf> = (0..4)
        .map(|i| file(&old_dir, &format!("cell-{i:06}.bin"), per))
        .collect();
    {
        let mut disk = state.ivf.disk.lock().unwrap();
        for p in &old {
            disk.track(p, "test/ivfpin/ivf/emb/g1", per as u64);
        }
        disk.pin(&old);
    }
    let q = vector(62_000);
    let out = try_shadow(&state, &ns, &q, None);
    assert_eq!(out.skipped, Some(SkipReason::Disk), "{out:?}");
    assert!(old.iter().all(|p| p.is_file()), "a pinned file was deleted");
    // A disk-full skip fetches nothing (not even the top level).
    assert_eq!(local_bytes(&state, &prefix), 0);
    assert_eq!((out.fetched_bytes, out.warmed_bytes), (0, 0), "{out:?}");
    state.ivf.disk.lock().unwrap().unpin(&old);
    let out = try_shadow(&state, &ns, &q, None);
    assert!(out.skipped.is_none(), "{out:?}");
    assert!(out.hits >= 7, "{out:?}");
    assert!(old.iter().any(|p| !p.exists()), "room was not made");
    assert!(local_bytes(&state, &prefix) > 0);
    set_namespace_ivf_enabled_for_tests(None);
}

/// A filter matching fewer documents than the probe would read is scored
/// exactly from the local segment vectors: no cell file is fetched, and it
/// finds the served (exact-plan) hits; it is not counted in the probe
/// recall.
#[test]
fn a_selective_filter_is_scored_exactly_without_touching_the_index_cells() {
    let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
    set_namespace_ivf_enabled_for_tests(Some(true));
    let (state, ns, prefix, _) = remote_index_state("ivfexact");
    state.ivf.set_config_for_tests(unpaced());
    let q = vector(63_000);
    let few: FilterClause = serde_json::from_value(
        serde_json::json!({"terms": {"id": ["d3", "d17", "d250", "d777", "d1100"]}}),
    )
    .unwrap();
    let out = try_shadow(&state, &ns, &q, Some(few));
    assert_eq!(out.plan, "exact", "{out:?}");
    assert_eq!(out.exact_docs, 5);
    assert_eq!(out.stats.entries_scanned, 0);
    assert_eq!(out.ids.len(), 5);
    assert_eq!(out.hits, out.served, "{out:?}");
    let top = state
        .data_dir
        .join(&prefix)
        .join(kosha_segment::namespace_ivf::TOP_FILE);
    let local: Vec<_> = std::fs::read_dir(state.data_dir.join(&prefix))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(local, vec![top], "only the top level is local");
    set_namespace_ivf_enabled_for_tests(None);
}

/// Served search latency with the shadow on but every sample skipped
/// (share 0) is the latency with the shadow off: the request thread only
/// queues the job, and a skip does no I/O.
#[test]
fn served_latency_with_the_shadow_budget_exhausted_matches_shadow_off() {
    let _g = SWITCH.lock().unwrap_or_else(|e| e.into_inner());
    set_namespace_ivf_enabled_for_tests(Some(true));
    let (state, _ns, prefix, _) = remote_index_state("ivflat");
    state.ivf.set_config_for_tests(ShadowConfig {
        io_share: 0.0,
        ..ShadowConfig::default()
    });
    let body = |i: u64| knn_body(&vector(64_000 + i), None);
    let search = |i: u64| {
        let t = Instant::now();
        let r = handle_search_post_with_ns("ivflat", "test", body(i).as_bytes(), &state);
        assert!(r.starts_with("HTTP/1.1 200"), "{r}");
        t.elapsed()
    };
    set_namespace_ivf_enabled_for_tests(Some(false));
    for i in 0..5 {
        search(1000 + i); // warm the segments
    }
    // Distinct vectors throughout: a result-cache hit is never shadowed.
    let (mut on, mut off) = (Vec::new(), Vec::new());
    for i in 0..40u64 {
        set_namespace_ivf_enabled_for_tests(Some(true));
        on.push(search(2 * i));
        set_namespace_ivf_enabled_for_tests(Some(false));
        off.push(search(2 * i + 1));
    }
    on.sort();
    off.sort();
    let (on_p50, off_p50) = (on[20], off[20]);
    assert!(
        on_p50 <= off_p50 * 3 / 2 + Duration::from_millis(2),
        "shadow on (budget exhausted) p50 {on_p50:?} vs off {off_p50:?}"
    );
    // Every queued sample was skipped and nothing was fetched.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (queries, skips, _) = state.metrics.ivf_shadow_counts_for_tests();
        if queries[0] + queries[1] + queries[2] + queries[3] >= 40 || Instant::now() > deadline {
            assert_eq!(queries[0], 0, "a shadow ran: {queries:?}");
            assert_eq!(queries[1], 0, "shadow errors: {queries:?}");
            assert_eq!(queries[3], skips.iter().sum::<u64>());
            assert!(queries[3] + queries[2] >= 40, "{queries:?}");
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(local_bytes(&state, &prefix), 0);
    set_namespace_ivf_enabled_for_tests(None);
}
