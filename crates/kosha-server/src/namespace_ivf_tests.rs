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
