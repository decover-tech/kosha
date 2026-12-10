//! End-to-end tests for version-checked deletes, versioned tombstones, retry
//! `"unchanged"` status, compaction expiry, WAL durability, sharding, and
//! randomized shuffle/duplicate convergence (#948).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kosha_core::{DocumentId, NamespaceId, VersionedTombstone};

use crate::tests::{test_dir, SharedManifestStore};
use crate::{
    handle_compact_namespace, handle_delete_with_ns, http_routes, role, tenant_namespace, AppState,
    StateOptions,
};

fn new_control() -> SharedManifestStore {
    SharedManifestStore::new(Arc::new(Mutex::new(kosha_control::Controller::new())))
}

fn make_state(dir: PathBuf, control: &SharedManifestStore, grace: Option<Duration>) -> AppState {
    AppState::with_options(
        dir,
        StateOptions {
            role: Some(role::Role::Standalone),
            control_store: Some(Box::new(control.clone())),
            versioned_tombstone_grace: grace,
            ..Default::default()
        },
    )
}

fn call_v1(
    state: &AppState,
    tenant: &str,
    line: &str,
    body: serde_json::Value,
) -> (u16, serde_json::Value) {
    let raw = if body.is_null() {
        Vec::new()
    } else {
        serde_json::to_vec(&body).unwrap()
    };
    let resp = http_routes::route(
        &format!("{line} HTTP/1.1\r\n"),
        &HashMap::new(),
        &raw,
        tenant,
        state,
    );
    let status: u16 = resp.get(9..12).and_then(|c| c.parse().ok()).unwrap_or(0);
    let body_str = resp.split("\r\n\r\n").nth(1).unwrap_or("");
    let json = serde_json::from_str(body_str)
        .unwrap_or_else(|e| panic!("status={status} non-JSON body ({e}): {body_str}"));
    (status, json)
}

fn ok_v1(state: &AppState, line: &str, body: serde_json::Value) -> serde_json::Value {
    let (status, json) = call_v1(state, "acme", line, body);
    assert_eq!(status, 200, "expected 200 for {line}, got {status}: {json}");
    json
}

fn statuses(resp: &serde_json::Value) -> Vec<String> {
    resp["results"]
        .as_array()
        .unwrap_or_else(|| panic!("missing results array: {resp}"))
        .iter()
        .map(|r| r["status"].as_str().unwrap().to_string())
        .collect()
}

fn doc_json(id: &str, version: u64, title: &str, price: i64) -> serde_json::Value {
    serde_json::json!({
        "id": id,
        "fields": [
            {"name": "version", "field_type": "Integer", "value": version.to_string()},
            {"name": "title", "field_type": "Text", "value": title},
            {"name": "price", "field_type": "Integer", "value": price.to_string()},
        ]
    })
}

fn search_ids(state: &AppState, ns: &str, consistency: &str) -> Vec<String> {
    let resp = ok_v1(
        state,
        &format!("POST /v1/namespaces/{ns}/search"),
        serde_json::json!({
            "query_text": "",
            "filter": {"match_all": {}},
            "max_results": 500,
            "consistency": consistency,
        }),
    );
    let mut ids: Vec<String> = resp["results"]
        .as_array()
        .unwrap_or_else(|| panic!("bad search response: {resp}"))
        .iter()
        .map(|h| {
            h["doc_id"]
                .as_str()
                .or_else(|| h["id"].as_str())
                .unwrap_or_else(|| panic!("missing doc_id in hit: {h}"))
                .to_string()
        })
        .collect();
    ids.sort();
    ids
}

#[test]
fn out_of_order_delete_blocks_late_upsert_and_newer_upsert_clears_tombstone() {
    let dir = test_dir();
    let control = new_control();
    let state = make_state(dir, &control, None);
    let cond = serde_json::json!({"field": "version", "op": "lt", "ref": "new"});
    let scoped = NamespaceId(tenant_namespace("acme", "orders"));

    // 1. Delete arrives BEFORE any upsert on a brand-new namespace.
    let del = ok_v1(
        &state,
        "POST /v1/namespaces/orders/delete",
        serde_json::json!({
            "ids": ["a"],
            "versions": {"a": 7},
            "condition": cond,
        }),
    );
    assert_eq!(del["deleted"], 0);
    assert_eq!(statuses(&del), ["applied"]);

    // 2. Late stale upsert (v5) and equal-version upsert/replace (v7) are blocked.
    let late = ok_v1(
        &state,
        "POST /v1/namespaces/orders/documents",
        serde_json::json!({
            "documents": [doc_json("a", 5, "stale", 10), doc_json("a", 7, "eq", 10)],
            "condition": cond,
        }),
    );
    assert_eq!(late["indexed_count"], 0);
    assert_eq!(statuses(&late), ["skipped", "skipped"]);

    let late_replace = ok_v1(
        &state,
        "POST /v1/namespaces/orders/replace",
        serde_json::json!({
            "documents": [doc_json("a", 7, "eq", 10)],
            "condition": cond,
        }),
    );
    assert_eq!(late_replace["indexed_count"], 0);
    assert_eq!(statuses(&late_replace), ["skipped"]);
    assert!(search_ids(&state, "orders", "strong").is_empty());

    // 3. Newer upsert (v8) supersedes the tombstone and clears it on flush.
    let newer = ok_v1(
        &state,
        "POST /v1/namespaces/orders/documents",
        serde_json::json!({
            "documents": [doc_json("a", 8, "fresh", 20)],
            "condition": cond,
        }),
    );
    assert_eq!(newer["indexed_count"], 1);
    assert_eq!(statuses(&newer), ["applied"]);
    assert_eq!(search_ids(&state, "orders", "strong"), vec!["a"]);
    assert!(state
        .indexer
        .versioned_tombstones_for(&scoped, &[DocumentId("a".into())])
        .is_empty());

    ok_v1(
        &state,
        "POST /v1/namespaces/orders/flush",
        serde_json::json!({}),
    );
    assert_eq!(search_ids(&state, "orders", "eventual"), vec!["a"]);
    assert!(state
        .indexer
        .manifest_cloned(&scoped)
        .unwrap()
        .versioned_tombstones
        .is_empty());

    // 4. Stale delete (v7) against live v8 is skipped; newer delete (v9) removes it.
    let stale_del = ok_v1(
        &state,
        "POST /v1/namespaces/orders/delete",
        serde_json::json!({
            "items": [{"id": "a", "version": 7}],
            "condition": cond,
        }),
    );
    assert_eq!(stale_del["deleted"], 0);
    assert_eq!(statuses(&stale_del), ["skipped"]);
    assert_eq!(search_ids(&state, "orders", "strong"), vec!["a"]);

    let newer_del = ok_v1(
        &state,
        "POST /v1/namespaces/orders/delete",
        serde_json::json!({
            "items": [{"id": "a", "version": 9}],
            "condition": cond,
        }),
    );
    assert_eq!(newer_del["deleted"], 1);
    assert_eq!(statuses(&newer_del), ["applied"]);
    assert!(search_ids(&state, "orders", "strong").is_empty());
    assert!(search_ids(&state, "orders", "eventual").is_empty());
}

#[test]
fn retries_report_unchanged_for_upsert_replace_and_delete() {
    let dir = test_dir();
    let control = new_control();
    let state = make_state(dir, &control, None);
    let cond = serde_json::json!({"field": "version", "op": "lt", "ref": "new"});

    // Initial upsert -> applied.
    let r1 = ok_v1(
        &state,
        "POST /v1/namespaces/retry/documents",
        serde_json::json!({
            "documents": [doc_json("a", 5, "taco", 10)],
            "condition": cond,
        }),
    );
    assert_eq!(statuses(&r1), ["applied"]);
    assert_eq!(r1["indexed_count"], 1);

    // Retry with fields in a different order (buffered, then after flush) -> unchanged.
    for flush in [false, true] {
        if flush {
            ok_v1(
                &state,
                "POST /v1/namespaces/retry/flush",
                serde_json::json!({}),
            );
        }
        let reordered = serde_json::json!({
            "id": "a",
            "fields": [
                {"name": "price", "field_type": "Integer", "value": "10"},
                {"name": "title", "field_type": "Text", "value": "taco"},
                {"name": "version", "field_type": "Integer", "value": "5"},
            ]
        });
        let retry = ok_v1(
            &state,
            "POST /v1/namespaces/retry/documents",
            serde_json::json!({"documents": [reordered], "condition": cond}),
        );
        assert_eq!(statuses(&retry), ["unchanged"], "flush={flush}");
        assert_eq!(retry["indexed_count"], 0);

        // Same version, different payload -> skipped (not unchanged!).
        let conflict = ok_v1(
            &state,
            "POST /v1/namespaces/retry/documents",
            serde_json::json!({
                "documents": [doc_json("a", 5, "taco", 11)],
                "condition": cond,
            }),
        );
        assert_eq!(statuses(&conflict), ["skipped"], "flush={flush}");

        // Older version -> skipped.
        let stale = ok_v1(
            &state,
            "POST /v1/namespaces/retry/documents",
            serde_json::json!({
                "documents": [doc_json("a", 4, "taco", 10)],
                "condition": cond,
            }),
        );
        assert_eq!(statuses(&stale), ["skipped"], "flush={flush}");
    }

    // Partial replace at v6 -> applied; identical retry -> unchanged; conflicting -> skipped.
    let patch = serde_json::json!({
        "id": "a",
        "fields": [
            {"name": "version", "field_type": "Integer", "value": "6"},
            {"name": "price", "field_type": "Integer", "value": "12"},
        ]
    });
    let rep1 = ok_v1(
        &state,
        "POST /v1/namespaces/retry/replace",
        serde_json::json!({"documents": [patch], "condition": cond}),
    );
    assert_eq!(statuses(&rep1), ["applied"]);
    assert_eq!(rep1["indexed_count"], 1);

    let rep_retry = ok_v1(
        &state,
        "POST /v1/namespaces/retry/replace",
        serde_json::json!({"documents": [patch], "condition": cond}),
    );
    assert_eq!(statuses(&rep_retry), ["unchanged"]);
    assert_eq!(rep_retry["indexed_count"], 0);

    let rep_conflict = ok_v1(
        &state,
        "POST /v1/namespaces/retry/replace",
        serde_json::json!({
            "documents": [{
                "id": "a",
                "fields": [
                    {"name": "version", "field_type": "Integer", "value": "6"},
                    {"name": "price", "field_type": "Integer", "value": "99"},
                ]
            }],
            "condition": cond,
        }),
    );
    assert_eq!(statuses(&rep_conflict), ["skipped"]);

    // Version-checked delete at v7 -> applied; retry at v7 -> unchanged; stale v6 -> skipped; v8 -> applied.
    let del1 = ok_v1(
        &state,
        "POST /v1/namespaces/retry/delete",
        serde_json::json!({"ids": ["a"], "versions": {"a": 7}, "condition": cond}),
    );
    assert_eq!(del1["deleted"], 1);
    assert_eq!(statuses(&del1), ["applied"]);

    let del_retry = ok_v1(
        &state,
        "POST /v1/namespaces/retry/delete",
        serde_json::json!({"items": [{"id": "a", "version": "7"}], "condition": cond}),
    );
    assert_eq!(del_retry["deleted"], 0);
    assert_eq!(statuses(&del_retry), ["unchanged"]);

    let del_stale = ok_v1(
        &state,
        "POST /v1/namespaces/retry/delete",
        serde_json::json!({"items": [{"id": "a", "version": 6}], "condition": cond}),
    );
    assert_eq!(del_stale["deleted"], 0);
    assert_eq!(statuses(&del_stale), ["skipped"]);

    let del_newer = ok_v1(
        &state,
        "POST /v1/namespaces/retry/delete",
        serde_json::json!({"items": [{"id": "a", "version": 8}], "condition": cond}),
    );
    assert_eq!(del_newer["deleted"], 0);
    assert_eq!(statuses(&del_newer), ["applied"]);

    // Within-batch retries for upserts and deletes.
    let in_batch_upsert = ok_v1(
        &state,
        "POST /v1/namespaces/retry/documents",
        serde_json::json!({
            "documents": [
                doc_json("b", 1, "one", 1),
                doc_json("b", 1, "one", 1),
                doc_json("b", 1, "two", 1),
            ],
            "condition": cond,
        }),
    );
    assert_eq!(
        statuses(&in_batch_upsert),
        ["applied", "unchanged", "skipped"]
    );
    assert_eq!(in_batch_upsert["indexed_count"], 1);

    let in_batch_del = ok_v1(
        &state,
        "POST /v1/namespaces/retry/delete",
        serde_json::json!({
            "items": [
                {"id": "c", "version": 5},
                {"id": "c", "version": 5},
                {"id": "c", "version": 4},
                {"id": "c", "version": 6},
            ],
            "condition": cond,
        }),
    );
    assert_eq!(
        statuses(&in_batch_del),
        ["applied", "unchanged", "skipped", "applied"]
    );
}

#[test]
fn delete_request_shapes_operators_and_validation() {
    let dir = test_dir();
    let control = new_control();
    let state = make_state(dir, &control, None);

    // Seed two documents (one flushed, one buffered).
    ok_v1(
        &state,
        "POST /v1/namespaces/shapes/documents",
        serde_json::json!({"documents": [doc_json("d1", 10, "one", 1)]}),
    );
    ok_v1(
        &state,
        "POST /v1/namespaces/shapes/flush",
        serde_json::json!({}),
    );
    ok_v1(
        &state,
        "POST /v1/namespaces/shapes/documents",
        serde_json::json!({"documents": [doc_json("d2", 20, "two", 2)]}),
    );

    // `eq` operator on delete: mismatch skipped, match applied.
    let eq_cond = serde_json::json!({"field": "version", "op": "eq", "ref": "new"});
    let eq_res = ok_v1(
        &state,
        "POST /v1/namespaces/shapes/delete",
        serde_json::json!({
            "items": [{"id": "d1", "version": 9}, {"id": "d1", "version": 10}],
            "condition": eq_cond,
        }),
    );
    assert_eq!(eq_res["deleted"], 1);
    assert_eq!(statuses(&eq_res), ["skipped", "applied"]);

    // `lte` operator on delete: stored 20 <= 20 applies.
    let lte_res = ok_v1(
        &state,
        "POST /v1/namespaces/shapes/delete",
        serde_json::json!({
            "ids": ["d2"],
            "versions": {"d2": 20},
            "condition": {"field": "version", "op": "lte", "ref": "new"},
        }),
    );
    assert_eq!(lte_res["deleted"], 1);
    assert_eq!(statuses(&lte_res), ["applied"]);

    // Unconditional `ids` delete (no `results` key).
    ok_v1(
        &state,
        "POST /v1/namespaces/shapes/documents",
        serde_json::json!({"documents": [doc_json("u1", 1, "a", 1), doc_json("u2", 1, "b", 2)]}),
    );
    let uncond = ok_v1(
        &state,
        "POST /v1/namespaces/shapes/delete",
        serde_json::json!({"ids": ["u1", "u2"]}),
    );
    assert_eq!(uncond["deleted"], 2);
    assert!(uncond.get("results").is_none());

    // Custom version field name accepted in `items` both under `"version"` and under the field name.
    let custom_del = ok_v1(
        &state,
        "POST /v1/namespaces/shapes/delete",
        serde_json::json!({
            "items": [{"id": "c1", "seq": 42}],
            "condition": {"field": "seq", "op": "lt", "ref": "new"},
        }),
    );
    assert_eq!(statuses(&custom_del), ["applied"]);

    // Invalid payloads return 400.
    let invalid_bodies = [
        serde_json::json!({"ids": ["a"], "versions": {"a": 1}, "condition": {"not_exists": true}}),
        serde_json::json!({"filter": {"match_all": {}}, "ids": ["a"]}),
        serde_json::json!({"ids": ["a"], "items": [{"id": "a", "version": 1}], "condition": {"field": "version", "op": "lt", "ref": "new"}}),
        serde_json::json!({"ids": ["a"], "condition": {"field": "version", "op": "lt", "ref": "new"}}),
        serde_json::json!({"ids": ["a", "b"], "versions": {"a": 1}, "condition": {"field": "version", "op": "lt", "ref": "new"}}),
        serde_json::json!({"items": [{"id": "a", "version": 1}]}),
        serde_json::json!({"ids": []}),
        serde_json::json!({"items": [], "condition": {"field": "version", "op": "lt", "ref": "new"}}),
        serde_json::json!({}),
    ];
    for (idx, body) in invalid_bodies.into_iter().enumerate() {
        let (status, resp) = call_v1(&state, "acme", "POST /v1/namespaces/shapes/delete", body);
        assert_eq!(
            status, 400,
            "invalid case {idx} expected 400, got {status}: {resp}"
        );
    }
}

#[test]
fn versioned_tombstones_survive_wal_restart_and_compaction_until_grace_expires() {
    let dir = test_dir();
    let control = new_control();
    let ns = NamespaceId(tenant_namespace("acme", "durable"));
    let cond = serde_json::json!({"field": "version", "op": "lt", "ref": "new"});

    // Part A: WAL recovery before manifest publish.
    {
        let state = make_state(dir.clone(), &control, None);
        ok_v1(
            &state,
            "POST /v1/namespaces/durable/documents",
            serde_json::json!({"documents": [doc_json("a", 3, "live", 10), doc_json("keep", 1, "stay", 5)]}),
        );
        ok_v1(
            &state,
            "POST /v1/namespaces/durable/flush",
            serde_json::json!({}),
        );

        // Persist a versioned delete to the WAL directly WITHOUT publishing the manifest
        // (simulating a crash right after WAL fsync and before control-store CAS).
        let tomb = VersionedTombstone {
            field: "version".into(),
            version: "7".into(),
            deleted_at_ms: 1_700_000_000_000,
        };
        let out = state
            .indexer
            .delete_by_ids_measured(
                &ns,
                &[DocumentId("a".into())],
                vec![(DocumentId("a".into()), tomb)],
            )
            .unwrap();
        assert_eq!(out.documents, 1);
        // Drop `state` without calling `publish_namespace`!
    }

    // Reopen fresh process from the same data_dir + control store.
    {
        let recovered = make_state(dir.clone(), &control, None);
        // Recovered tombstone blocks a stale upsert immediately after restart.
        let stale = ok_v1(
            &recovered,
            "POST /v1/namespaces/durable/documents",
            serde_json::json!({
                "documents": [doc_json("a", 5, "zombie", 1)],
                "condition": cond,
            }),
        );
        assert_eq!(statuses(&stale), ["skipped"]);
        assert_eq!(search_ids(&recovered, "durable", "strong"), vec!["keep"]);

        // Flush commits the recovered delete and versioned tombstone to the manifest.
        ok_v1(
            &recovered,
            "POST /v1/namespaces/durable/flush",
            serde_json::json!({}),
        );
        assert_eq!(search_ids(&recovered, "durable", "eventual"), vec!["keep"]);

        // Add a second segment and compact within default 7d grace: tombstone is retained.
        ok_v1(
            &recovered,
            "POST /v1/namespaces/durable/documents",
            serde_json::json!({"documents": [doc_json("keep2", 1, "stay2", 6)]}),
        );
        ok_v1(
            &recovered,
            "POST /v1/namespaces/durable/flush",
            serde_json::json!({}),
        );
        // Use a fresh delete with current timestamp so it's inside the 7d grace window.
        let del_b = ok_v1(
            &recovered,
            "POST /v1/namespaces/durable/delete",
            serde_json::json!({"items": [{"id": "b", "version": 10}], "condition": cond}),
        );
        assert_eq!(statuses(&del_b), ["applied"]);

        let compact_resp = handle_compact_namespace(
            br#"{"namespace":"durable","mode":"full"}"#,
            "acme",
            &recovered,
        );
        assert!(compact_resp.starts_with("HTTP/1.1 200"), "{compact_resp}");

        // `b` (fresh, inside 7d grace) survived compaction and still blocks stale v5!
        let blocked_b = ok_v1(
            &recovered,
            "POST /v1/namespaces/durable/documents",
            serde_json::json!({"documents": [doc_json("b", 5, "zombie", 1)], "condition": cond}),
        );
        assert_eq!(statuses(&blocked_b), ["skipped"]);
        // `a` had a 2023 timestamp (> 7d old) so compaction already pruned `a`!
        let m = recovered.indexer.manifest_cloned(&ns).unwrap();
        assert!(!m.versioned_tombstones.contains_key("a"));
        assert!(m.versioned_tombstones.contains_key("b"));
    }

    // Part B: Reopen with grace = 0 (simulating expiry past grace window); compaction prunes `b`
    // even when only a single compacted segment exists.
    {
        let expired = make_state(dir, &control, Some(Duration::ZERO));
        assert!(
            expired.indexer.needs_compaction(&ns),
            "expired versioned tombstone should flag needs_compaction"
        );
        let compact_resp = handle_compact_namespace(
            br#"{"namespace":"durable","mode":"full"}"#,
            "acme",
            &expired,
        );
        assert!(compact_resp.starts_with("HTTP/1.1 200"), "{compact_resp}");

        let m = expired.indexer.manifest_cloned(&ns).unwrap();
        assert!(
            m.versioned_tombstones.is_empty(),
            "expired tombstones must be pruned: {:?}",
            m.versioned_tombstones
        );
        // After expiry + compaction, Kosha no longer remembers `b` v10, so v5 applies.
        let resurrected = ok_v1(
            &expired,
            "POST /v1/namespaces/durable/documents",
            serde_json::json!({"documents": [doc_json("b", 5, "after-expiry", 1)], "condition": cond}),
        );
        assert_eq!(statuses(&resurrected), ["applied"]);
    }
}

#[test]
fn sharded_namespace_versioned_deletes_and_out_of_order_empty_shard() {
    let dir = test_dir();
    let control = new_control();
    let state = make_state(dir, &control, None);
    let cond = serde_json::json!({"field": "version", "op": "lt", "ref": "new"});

    ok_v1(
        &state,
        "POST /v1/namespaces",
        serde_json::json!({"namespace": "sharded"}),
    );
    ok_v1(
        &state,
        "POST /v1/namespaces/sharded/shards",
        serde_json::json!({"shards": 4}),
    );

    // Send out-of-order deletes for 12 IDs spanning all 4 empty shards before any upsert!
    let ids: Vec<String> = (0..12).map(|i| format!("doc-{i:02}")).collect();
    let mut versions = serde_json::Map::new();
    for id in &ids {
        versions.insert(id.clone(), serde_json::json!(10));
    }
    let del = ok_v1(
        &state,
        "POST /v1/namespaces/sharded/delete",
        serde_json::json!({"ids": ids, "versions": versions, "condition": cond}),
    );
    assert_eq!(del["deleted"], 0);
    assert_eq!(statuses(&del), vec!["applied"; 12]);
    // Order preserved across shard fan-out.
    let returned_ids: Vec<String> = del["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_string())
        .collect();
    assert_eq!(returned_ids, ids);

    // Late upserts at v5 are all skipped on every shard.
    let stale_docs: Vec<serde_json::Value> =
        ids.iter().map(|id| doc_json(id, 5, "stale", 1)).collect();
    let stale_res = ok_v1(
        &state,
        "POST /v1/namespaces/sharded/documents",
        serde_json::json!({"documents": stale_docs, "condition": cond}),
    );
    assert_eq!(stale_res["indexed_count"], 0);
    assert_eq!(statuses(&stale_res), vec!["skipped"; 12]);

    // Newer upserts for even IDs (v11), stale for odd IDs (v9).
    let mixed_docs: Vec<serde_json::Value> = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            if i % 2 == 0 {
                doc_json(id, 11, "live", i as i64)
            } else {
                doc_json(id, 9, "stale", i as i64)
            }
        })
        .collect();
    let mixed_res = ok_v1(
        &state,
        "POST /v1/namespaces/sharded/documents",
        serde_json::json!({"documents": mixed_docs.clone(), "condition": cond}),
    );
    let expected_mixed: Vec<&str> = (0..12)
        .map(|i| if i % 2 == 0 { "applied" } else { "skipped" })
        .collect();
    assert_eq!(mixed_res["indexed_count"], 6);
    assert_eq!(statuses(&mixed_res), expected_mixed);

    // Retry the exact same mixed batch: even IDs return "unchanged", odd IDs "skipped".
    let retry_res = ok_v1(
        &state,
        "POST /v1/namespaces/sharded/documents",
        serde_json::json!({"documents": mixed_docs, "condition": cond}),
    );
    let expected_retry: Vec<&str> = (0..12)
        .map(|i| if i % 2 == 0 { "unchanged" } else { "skipped" })
        .collect();
    assert_eq!(retry_res["indexed_count"], 0);
    assert_eq!(statuses(&retry_res), expected_retry);

    // Retry the delete batch via `items` at v10: even IDs (live at v11) are skipped,
    // odd IDs (tombstoned at v10) are unchanged!
    let retry_items: Vec<serde_json::Value> = ids
        .iter()
        .map(|id| serde_json::json!({"id": id, "version": 10}))
        .collect();
    let retry_del = ok_v1(
        &state,
        "POST /v1/namespaces/sharded/delete",
        serde_json::json!({"items": retry_items, "condition": cond}),
    );
    let expected_del_retry: Vec<&str> = (0..12)
        .map(|i| if i % 2 == 0 { "skipped" } else { "unchanged" })
        .collect();
    assert_eq!(retry_del["deleted"], 0);
    assert_eq!(statuses(&retry_del), expected_del_retry);

    ok_v1(
        &state,
        "POST /v1/namespaces/sharded/flush",
        serde_json::json!({}),
    );
    let live = search_ids(&state, "sharded", "eventual");
    let expected_live: Vec<String> = (0..12)
        .filter(|i| i % 2 == 0)
        .map(|i| format!("doc-{i:02}"))
        .collect();
    assert_eq!(live, expected_live);
}

/// Simple deterministic PRNG so randomized convergence tests are 100% reproducible.
struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }
    fn shuffle<T>(&mut self, slice: &mut [T]) {
        for i in (1..slice.len()).rev() {
            let j = self.usize(i + 1);
            slice.swap(i, j);
        }
    }
}

#[derive(Clone, Debug)]
enum EventKind {
    Upsert { title: String, price: i64 },
    Replace { title: String, price: i64 },
    Delete { use_items: bool },
}

#[derive(Clone, Debug)]
struct Event {
    id: String,
    version: u64,
    kind: EventKind,
}

/// #948 Done-when property test: a randomized stream of upserts, replaces, and
/// version-checked deletes — shuffled, duplicated (at-least-once delivery), and
/// interleaved with flushes, compactions, and process restarts — converges on
/// the exact highest version of every document ID, deletes included.
#[test]
fn randomized_shuffle_and_duplicate_stream_converges_to_highest_version() {
    let cond = serde_json::json!({"field": "version", "op": "lt", "ref": "new"});

    for seed in 1..=8u64 {
        let mut rng = Rng(seed.wrapping_mul(0x517c_c1b7_2722_0a95));
        let dir = test_dir();
        let control = new_control();
        let mut state = make_state(dir.clone(), &control, None);
        let ns_name = format!("conv-{seed}");
        let scoped = NamespaceId(tenant_namespace("acme", &ns_name));

        let num_ids = 24usize;
        let mut events: Vec<Event> = Vec::new();
        // Oracle: highest version per id -> (version, Option<(title, price)>).
        let mut oracle: HashMap<String, (u64, Option<(String, i64)>)> = HashMap::new();

        for i in 0..num_ids {
            let id = format!("item-{i:02}");
            let versions = 3 + rng.usize(6); // 3..=8 versions per id
            let mut v = 0u64;
            for step in 0..versions {
                v += 1 + rng.usize(3) as u64;
                let roll = rng.usize(10);
                let kind = if roll < 4 {
                    let title = format!("title-{seed}-{i}-{v}");
                    let price = (v * 10 + i as u64) as i64;
                    oracle.insert(id.clone(), (v, Some((title.clone(), price))));
                    EventKind::Upsert { title, price }
                } else if roll < 7 {
                    let title = format!("rep-{seed}-{i}-{v}");
                    let price = (v * 100 + step as u64) as i64;
                    oracle.insert(id.clone(), (v, Some((title.clone(), price))));
                    EventKind::Replace { title, price }
                } else {
                    oracle.insert(id.clone(), (v, None));
                    EventKind::Delete {
                        use_items: rng.usize(2) == 0,
                    }
                };
                let ev = Event {
                    id: id.clone(),
                    version: v,
                    kind,
                };
                events.push(ev.clone());
                // Duplicate 50% of events (1 or 2 extra copies) to exercise retries & `"unchanged"`.
                let dupes = match rng.usize(4) {
                    0 => 2,
                    1 => 1,
                    _ => 0,
                };
                for _ in 0..dupes {
                    events.push(ev.clone());
                }
            }
        }

        rng.shuffle(&mut events);

        let docs_line = format!("POST /v1/namespaces/{ns_name}/documents");
        let rep_line = format!("POST /v1/namespaces/{ns_name}/replace");
        let del_line = format!("POST /v1/namespaces/{ns_name}/delete");
        let flush_line = format!("POST /v1/namespaces/{ns_name}/flush");

        let mut i = 0;
        let mut ops = 0usize;
        while i < events.len() {
            // Batch 1..=3 same-kind events together so both single and multi-item batches run.
            let batch_max = (i + 1 + rng.usize(3)).min(events.len());
            match &events[i].kind {
                EventKind::Upsert { .. } => {
                    let mut docs = Vec::new();
                    while i < batch_max {
                        if let EventKind::Upsert { title, price } = &events[i].kind {
                            docs.push(doc_json(&events[i].id, events[i].version, title, *price));
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    let resp = ok_v1(
                        &state,
                        &docs_line,
                        serde_json::json!({"documents": docs, "condition": cond}),
                    );
                    assert_eq!(resp["results"].as_array().unwrap().len(), docs.len());
                }
                EventKind::Replace { .. } => {
                    let mut docs = Vec::new();
                    while i < batch_max {
                        if let EventKind::Replace { title, price } = &events[i].kind {
                            docs.push(doc_json(&events[i].id, events[i].version, title, *price));
                            i += 1;
                        } else {
                            break;
                        }
                    }
                    let resp = ok_v1(
                        &state,
                        &rep_line,
                        serde_json::json!({"documents": docs, "condition": cond}),
                    );
                    assert_eq!(resp["results"].as_array().unwrap().len(), docs.len());
                }
                EventKind::Delete { use_items } => {
                    let use_items = *use_items;
                    if use_items {
                        let mut items = Vec::new();
                        while i < batch_max {
                            if matches!(events[i].kind, EventKind::Delete { .. }) {
                                items.push(serde_json::json!({
                                    "id": events[i].id,
                                    "version": events[i].version,
                                }));
                                i += 1;
                            } else {
                                break;
                            }
                        }
                        let resp = ok_v1(
                            &state,
                            &del_line,
                            serde_json::json!({"items": items, "condition": cond}),
                        );
                        assert_eq!(resp["results"].as_array().unwrap().len(), items.len());
                    } else {
                        let ev = &events[i];
                        let mut versions = serde_json::Map::new();
                        versions.insert(ev.id.clone(), serde_json::json!(ev.version));
                        let resp = ok_v1(
                            &state,
                            &del_line,
                            serde_json::json!({
                                "ids": [ev.id],
                                "versions": versions,
                                "condition": cond,
                            }),
                        );
                        assert_eq!(resp["results"].as_array().unwrap().len(), 1);
                        i += 1;
                    }
                }
            }

            ops += 1;
            // Randomly interleave flushes, compactions, and full WAL restarts.
            if ops.is_multiple_of(17) {
                ok_v1(&state, &flush_line, serde_json::json!({}));
            }
            if ops.is_multiple_of(37) {
                let body = serde_json::json!({"namespace": ns_name, "mode": "full"});
                let _ = handle_compact_namespace(
                    serde_json::to_vec(&body).unwrap().as_slice(),
                    "acme",
                    &state,
                );
            }
            if ops.is_multiple_of(53) {
                // Simulate a crash/restart: drop state WITHOUT flushing buffered writes first,
                // then reopen from the same data_dir + control store (replaying WAL!).
                drop(state);
                state = make_state(dir.clone(), &control, None);
            }
        }

        // Verify strong reads BEFORE final flush, then flush and verify eventual reads + storage.
        let mut expected_live_ids: Vec<String> = oracle
            .iter()
            .filter_map(|(id, (_, live))| live.as_ref().map(|_| id.clone()))
            .collect();
        expected_live_ids.sort();

        assert_eq!(
            search_ids(&state, &ns_name, "strong"),
            expected_live_ids,
            "seed={seed}: strong search mismatch before final flush"
        );

        ok_v1(&state, &flush_line, serde_json::json!({}));
        assert_eq!(
            search_ids(&state, &ns_name, "eventual"),
            expected_live_ids,
            "seed={seed}: eventual search mismatch after final flush"
        );

        let all_doc_ids: Vec<DocumentId> = (0..num_ids)
            .map(|i| DocumentId(format!("item-{i:02}")))
            .collect();
        let existing = state.indexer.existing_ids(&scoped, &all_doc_ids).unwrap();
        let fields_map = state.indexer.latest_fields(&scoped, &all_doc_ids).unwrap();
        let tombs = state
            .indexer
            .versioned_tombstones_for(&scoped, &all_doc_ids);

        for (id, (max_v, expected_live)) in &oracle {
            let doc_id = DocumentId(id.clone());
            match expected_live {
                Some((exp_title, exp_price)) => {
                    assert!(
                        existing.contains(&doc_id),
                        "seed={seed}: live doc {id} v{max_v} missing from existing_ids"
                    );
                    assert!(
                        !tombs.contains_key(&doc_id),
                        "seed={seed}: live doc {id} v{max_v} still has tombstone"
                    );
                    let fields = &fields_map[&doc_id];
                    let got_v = fields
                        .iter()
                        .find(|f| f.name == "version")
                        .unwrap()
                        .value
                        .as_str();
                    let got_t = fields
                        .iter()
                        .find(|f| f.name == "title")
                        .unwrap()
                        .value
                        .as_str();
                    let got_p = fields
                        .iter()
                        .find(|f| f.name == "price")
                        .unwrap()
                        .value
                        .as_str();
                    assert_eq!(
                        got_v,
                        max_v.to_string(),
                        "seed={seed}: {id} version mismatch"
                    );
                    assert_eq!(got_t, exp_title, "seed={seed}: {id} title mismatch");
                    assert_eq!(
                        got_p,
                        exp_price.to_string(),
                        "seed={seed}: {id} price mismatch"
                    );
                }
                None => {
                    assert!(
                        !existing.contains(&doc_id),
                        "seed={seed}: deleted doc {id} v{max_v} resurrected in existing_ids"
                    );
                    assert!(
                        !fields_map.contains_key(&doc_id),
                        "seed={seed}: deleted doc {id} v{max_v} still in latest_fields"
                    );
                    let tomb = tombs.get(&doc_id).unwrap_or_else(|| {
                        panic!("seed={seed}: deleted doc {id} v{max_v} missing versioned tombstone")
                    });
                    assert_eq!(tomb.version, max_v.to_string());

                    // Retrying the exact delete at max_v reports "unchanged"; stale upsert reports "skipped".
                    let retry_body = serde_json::json!({
                        "items": [{"id": id, "version": max_v}],
                        "condition": cond,
                    });
                    let retry_raw = handle_delete_with_ns(
                        &ns_name,
                        "acme",
                        serde_json::to_vec(&retry_body).unwrap().as_slice(),
                        &state,
                    );
                    let retry_json: serde_json::Value =
                        serde_json::from_str(retry_raw.split("\r\n\r\n").nth(1).unwrap()).unwrap();
                    assert_eq!(statuses(&retry_json), ["unchanged"]);

                    if *max_v > 0 {
                        let stale_up = ok_v1(
                            &state,
                            &docs_line,
                            serde_json::json!({
                                "documents": [doc_json(id, max_v - 1, "zombie", 0)],
                                "condition": cond,
                            }),
                        );
                        assert_eq!(statuses(&stale_up), ["skipped"]);
                    }
                }
            }
        }
    }
}

#[test]
fn versioned_tombstones_survive_online_shard_split_and_grow() {
    let dir = test_dir();
    let control = new_control();
    let state = make_state(dir, &control, None);
    let cond = serde_json::json!({"field": "version", "op": "lt", "ref": "new"});
    let scoped = NamespaceId(tenant_namespace("acme", "split-vt"));

    // Write 12 docs and conditionally delete half at version 10 while unsharded.
    let docs: Vec<serde_json::Value> = (0..12)
        .map(|i| doc_json(&format!("d-{i:02}"), 5, &format!("title-{i}"), i as i64))
        .collect();
    ok_v1(
        &state,
        "POST /v1/namespaces/split-vt/documents",
        serde_json::json!({"documents": docs, "condition": cond}),
    );
    let delete_items: Vec<serde_json::Value> = (0..6)
        .map(|i| serde_json::json!({"id": format!("d-{i:02}"), "version": 10}))
        .collect();
    let del = ok_v1(
        &state,
        "POST /v1/namespaces/split-vt/delete",
        serde_json::json!({"items": delete_items, "condition": cond}),
    );
    assert_eq!(del["deleted"], 6);
    ok_v1(
        &state,
        "POST /v1/namespaces/split-vt/flush",
        serde_json::json!({}),
    );

    // Split unsharded -> 2 shards, then grow 2 -> 4 shards.
    assert_eq!(
        crate::shard_split::split_nonempty_namespace(&state, &scoped, 2),
        Ok(true)
    );
    assert_eq!(
        crate::shard_split::grow_sharded_namespace(&state, &scoped, 4),
        Ok(true)
    );

    // Every deleted id must still reject a stale v8 upsert (tombstone partitioned to its shard),
    // report "unchanged" on a v10 delete retry, and allow resurrection at v11.
    let stale_docs: Vec<serde_json::Value> = (0..6)
        .map(|i| doc_json(&format!("d-{i:02}"), 8, "stale", 0))
        .collect();
    let stale_res = ok_v1(
        &state,
        "POST /v1/namespaces/split-vt/documents",
        serde_json::json!({"documents": stale_docs, "condition": cond}),
    );
    assert_eq!(statuses(&stale_res), vec!["skipped"; 6]);

    let retry_del = ok_v1(
        &state,
        "POST /v1/namespaces/split-vt/delete",
        serde_json::json!({"items": delete_items, "condition": cond}),
    );
    assert_eq!(statuses(&retry_del), vec!["unchanged"; 6]);

    let res_up = ok_v1(
        &state,
        "POST /v1/namespaces/split-vt/documents",
        serde_json::json!({"documents": [doc_json("d-00", 11, "reborn", 99)], "condition": cond}),
    );
    assert_eq!(statuses(&res_up), ["applied"]);
    let live = search_ids(&state, "split-vt", "strong");
    assert_eq!(
        live,
        vec!["d-00", "d-06", "d-07", "d-08", "d-09", "d-10", "d-11"]
    );
}
