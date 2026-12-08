//! OpenSearch-shaped `_delete_by_query`, `_update_by_query` and `_tasks`
//! (#722), with the semantics `KoshaClient` gave them: a delete runs as one
//! native filter delete; an update snapshots every match by an `_id`
//! cursor, then runs the script on the server (#719) in all-or-nothing
//! batches.
//!
//! `wait_for_completion=false` runs the update before answering and keeps
//! its result as a completed task on this pod, bounded to [`MAX_TASKS`].

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};
use std::time::Instant;

use kosha_opensearch::query::to_filter;
use kosha_opensearch::search::{translate_search, unscored};
use kosha_opensearch::Unsupported;
use serde_json::{json, Map, Value};

use crate::opensearch_routes::{native, refuse_url_query, search_with, OsError};
use crate::AppState;

type Done = Result<(u16, Value), OsError>;

/// Matches per search page and per native update batch.
const PAGE: usize = 1000;
/// Most finished tasks kept; the oldest is dropped past it.
const MAX_TASKS: usize = 1024;

struct Task {
    tenant: String,
    index: String,
    finished: Instant,
    status: Value,
}

static TASKS: LazyLock<Mutex<HashMap<String, Task>>> = LazyLock::new(Default::default);

/// Refuse body keys and URL parameters that would change what is deleted
/// or updated, rather than ignore them.
fn refuse_unread(
    op: &str,
    body: &Map<String, Value>,
    read: &[&str],
    params: &Map<String, Value>,
) -> Result<(), OsError> {
    refuse_url_query(params)?;
    if let Some(k) = body.keys().find(|k| !read.contains(&k.as_str())) {
        return Err(Unsupported::new(format!("{op} with '{k}'")).into());
    }
    match ["max_docs", "routing", "slices"]
        .into_iter()
        .find(|k| params.contains_key(*k))
    {
        Some(k) if !(k == "slices" && params[k] == json!(1)) => {
            Err(Unsupported::new(format!("the URL parameter '{k}'")).into())
        }
        _ => Ok(()),
    }
}

fn by_query_response(started: Instant, total: u64, counts: Value) -> Value {
    let mut out = json!({
        "took": started.elapsed().as_millis() as u64,
        "timed_out": false,
        "total": total,
        "batches": total.div_ceil(PAGE as u64),
        "deleted": 0,
        "version_conflicts": 0,
        "noops": 0,
        "retries": {"bulk": 0, "search": 0},
        "throttled_millis": 0,
        "requests_per_second": -1.0,
        "throttled_until_millis": 0,
        "failures": [],
    });
    for (k, v) in counts.as_object().into_iter().flatten() {
        out[k] = v.clone();
    }
    out
}

fn refresh_if_asked(index: &str, params: &Map<String, Value>, tenant: &str, state: &AppState) {
    if crate::opensearch_docs::wants_refresh(params) {
        let _ = crate::opensearch_docs::refresh(index, tenant, state);
    }
}

pub(crate) fn delete_by_query(
    index: &str,
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Done {
    let started = Instant::now();
    refuse_unread("delete_by_query", body, &["query", "conflicts"], params)?;
    let body = crate::opensearch_routes::rewrite_for_mapping(index, body, tenant, state)?;
    let query = body
        .get("query")
        .filter(|q| q.as_object().is_some_and(|o| !o.is_empty()))
        .ok_or_else(|| OsError::from(Unsupported::new("delete_by_query without a query")))?;
    // The whole query has to translate as a filter: leaving a clause out
    // would delete documents the caller meant to keep.
    let request = json!({"filter": to_filter(query)?}).to_string();
    let deleted = native(&crate::handle_delete_with_ns(
        index,
        tenant,
        request.as_bytes(),
        state,
    ))?["deleted"]
        .as_u64()
        .unwrap_or(0);
    refresh_if_asked(index, params, tenant, state);
    Ok((
        200,
        by_query_response(started, deleted, json!({"deleted": deleted})),
    ))
}

pub(crate) fn update_by_query(
    index: &str,
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Done {
    refuse_unread(
        "update_by_query",
        body,
        &["query", "script", "conflicts"],
        params,
    )?;
    if params.get("wait_for_completion") != Some(&json!(false)) {
        let response = execute_update(index, body, tenant, state)?;
        refresh_if_asked(index, params, tenant, state);
        return Ok((200, response));
    }
    let id = format!("kosha:{}", crate::opensearch_docs::new_id());
    let task = json!({"node": "kosha", "id": id, "action": "indices:data/write/update/byquery"});
    let status = match execute_update(index, body, tenant, state) {
        Ok(response) => json!({"completed": true, "task": task, "response": response}),
        Err(e) => json!({
            "completed": true,
            "task": task,
            "error": {"type": e.kind, "reason": e.reason},
        }),
    };
    refresh_if_asked(index, params, tenant, state);
    let mut tasks = TASKS.lock().unwrap_or_else(|e| e.into_inner());
    if tasks.len() >= MAX_TASKS {
        if let Some(oldest) = tasks
            .iter()
            .min_by_key(|(_, t)| t.finished)
            .map(|(k, _)| k.clone())
        {
            tasks.remove(&oldest);
        }
    }
    tasks.insert(
        id.clone(),
        Task {
            tenant: tenant.to_string(),
            index: index.to_string(),
            finished: Instant::now(),
            status,
        },
    );
    Ok((200, json!({"task": id})))
}

fn execute_update(
    index: &str,
    body: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    let started = Instant::now();
    let query = unscored(body.get("query").unwrap_or(&json!({"match_all": {}})))?;
    let probe = json!({"query": query, "sort": [{"_id": "asc"}]});
    let (shape, _) = translate_search(probe.as_object().expect("an object"), &Map::new())?;
    if shape.contains_key("rank_by") || shape.contains_key("knn") {
        return Err(Unsupported::new(
            "update_by_query with a query whose matches depend on its scores (min_score, knn)",
        )
        .into());
    }
    // Text over several fields is searched over their union, and a
    // wildcard over every text field: both match documents the query
    // would not, which an update would then write to.
    if shape.contains_key("wildcard") {
        return Err(Unsupported::new("update_by_query with a wildcard query").into());
    }
    if shape
        .get("fields")
        .and_then(Value::as_array)
        .is_some_and(|f| f.len() > 1)
    {
        return Err(
            Unsupported::new("update_by_query with text queries over several fields").into(),
        );
    }
    let script = match body.get("script") {
        None => return Err(Unsupported::new("update_by_query without a script").into()),
        Some(Value::String(source)) => json!({"source": source}),
        Some(spec) => spec.clone(),
    };

    // Snapshot every match before updating any document, paged by an
    // `_id` cursor at `strong` consistency.
    let mut ids: Vec<String> = Vec::new();
    let mut after: Option<Value> = None;
    loop {
        let mut page = json!({
            "query": query,
            "size": PAGE,
            "sort": [{"_id": "asc"}],
            "_source": false,
        });
        if let Some(a) = &after {
            page["search_after"] = a.clone();
        }
        let page = page.as_object().expect("an object");
        let result = search_with(index, page, &Map::new(), true, tenant, state)?;
        let hits = result["hits"]["hits"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        ids.extend(
            hits.iter()
                .filter_map(|h| h["_id"].as_str().map(String::from)),
        );
        match hits.last() {
            Some(last) if hits.len() == PAGE => {
                after = Some(
                    last.get("sort")
                        .cloned()
                        .unwrap_or_else(|| json!([last["_id"]])),
                );
            }
            _ => break,
        }
    }

    // Each batch is one all-or-nothing server write; an unsupported script
    // fails the first batch before anything is written. For a sharded
    // namespace (sharding v2 P1-2), partition matched ids by shard and run
    // per-shard update batches in parallel.
    let ns = kosha_core::NamespaceId(crate::tenant_namespace(tenant, index));
    let (mut updated, mut noops) = (0, 0);
    if let Some(shards) = state.indexer.shard_count(&ns) {
        let mut by_shard: std::collections::BTreeMap<u32, Vec<String>> = Default::default();
        for id in &ids {
            let shard = kosha_core::sharding::shard_for_document(id, shards);
            by_shard.entry(shard).or_default().push(id.clone());
        }
        // Refused as a whole before any shard updates a document.
        let shard_names: Vec<_> = by_shard
            .keys()
            .map(|s| kosha_core::sharding::shard_namespace(&ns, *s))
            .collect();
        let refusal =
            crate::sharded_write_backpressure(state, &shard_names, crate::WriteMode::PLAIN);
        if let Some(response) = refusal {
            native(&response)?;
        }
        let groups: Vec<Vec<String>> = by_shard.into_values().collect();
        let outcomes = crate::fan_out_shards(groups, |shard_ids| -> Result<(u64, u64), OsError> {
            let (mut u, mut n) = (0u64, 0u64);
            for chunk in shard_ids.chunks(PAGE) {
                let request = json!({"ids": chunk, "script": script}).to_string();
                let result = native(&crate::scripted_update::handle_update_with_ns(
                    index,
                    tenant,
                    request.as_bytes(),
                    state,
                ))?;
                let count = |k: &str| result[k].as_u64().unwrap_or(0);
                u += count("updated") + count("created");
                n += count("noop");
            }
            Ok((u, n))
        });
        for outcome in outcomes {
            let (u, n) = outcome?;
            updated += u;
            noops += n;
        }
    } else {
        for chunk in ids.chunks(PAGE) {
            let request = json!({"ids": chunk, "script": script}).to_string();
            let result = native(&crate::scripted_update::handle_update_with_ns(
                index,
                tenant,
                request.as_bytes(),
                state,
            ))?;
            let count = |k: &str| result[k].as_u64().unwrap_or(0);
            updated += count("updated") + count("created");
            noops += count("noop");
        }
    }
    Ok(by_query_response(
        started,
        ids.len() as u64,
        json!({"updated": updated, "noops": noops}),
    ))
}

/// `GET _tasks/{id}`: a task this pod ran for the same tenant.
pub(crate) fn get_task(id: &str, tenant: &str, state: &AppState) -> Done {
    let tasks = TASKS.lock().unwrap_or_else(|e| e.into_inner());
    match tasks.get(id).filter(|t| t.tenant == tenant) {
        Some(t)
            if crate::addressable_namespace(state, tenant, &t.index)
                && crate::authz::may_see_namespace(&t.index) =>
        {
            Ok((200, t.status.clone()))
        }
        _ => Err(OsError {
            status: 404,
            kind: "resource_not_found_exception",
            reason: format!("task [{id}] isn't running and hasn't stored its results"),
        }),
    }
}
