//! OpenSearch-shaped routes (#722): `/opensearch/{index}/_search`,
//! `_count` and `_msearch`, answered by translating the OpenSearch request
//! with `kosha_opensearch` and running it as the native `/v1` search. A
//! stock OpenSearch client reaches them with `url_prefix="opensearch"`.

use serde_json::{json, Map, Value};

use crate::AppState;
use crate::{handle_search_post_with_ns, response_body_json};
use kosha_opensearch::mapping::{mapping_rules, rewrite_fields};
use kosha_opensearch::search::{
    translate_search, Context, TopHits, TopHitsParentKind, TOP_HITS_FETCH_BUDGET,
};
use kosha_opensearch::{response::build_search_response, Unsupported};

/// Path prefix of the OpenSearch-shaped API. Root-level ES/OS paths (without
/// `/opensearch`) are also routed here so stock log shippers (Fluent Bit,
/// Vector, Logstash) and Grafana work out of the box (#705).
pub(crate) const PREFIX: &str = "/opensearch";

/// Top-level path segments owned by Kosha native/legacy/UI/ops routes that
/// must never be parsed as a root-level OpenSearch index name (#705).
const RESERVED_ROOT_SEGMENTS: &[&str] = &[
    "v1",
    "internal",
    "opensearch",
    "healthz",
    "readyz",
    "metrics",
    "status",
    "dashboard",
    "console",
    "openapi.json",
    "index",
    "exists",
    "replace",
    "search",
    "flush",
    "delete",
    "stats",
];

/// The routes this module serves, for `authz`'s dispatch tests.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const ROUTES: [(&str, &str); 58] = [
    ("GET", "/opensearch"),
    ("GET", "/opensearch/_cluster/health"),
    ("GET", "/opensearch/docs/_search"),
    ("POST", "/opensearch/docs/_search"),
    ("GET", "/opensearch/docs/_count"),
    ("POST", "/opensearch/docs/_count"),
    ("POST", "/opensearch/docs/_msearch"),
    ("GET", "/opensearch/docs/_msearch"),
    ("POST", "/opensearch/_msearch"),
    ("GET", "/opensearch/_msearch"),
    ("POST", "/opensearch/docs/_doc"),
    ("PUT", "/opensearch/docs/_doc/d1"),
    ("POST", "/opensearch/docs/_doc/d1"),
    ("GET", "/opensearch/docs/_doc/d1"),
    ("DELETE", "/opensearch/docs/_doc/d1"),
    ("PUT", "/opensearch/docs/_create/d1"),
    ("POST", "/opensearch/docs/_create/d1"),
    ("POST", "/opensearch/docs/_update/d1"),
    ("GET", "/opensearch/docs/_mget"),
    ("POST", "/opensearch/docs/_mget"),
    ("POST", "/opensearch/_mget"),
    ("POST", "/opensearch/docs/_bulk"),
    ("PUT", "/opensearch/docs/_bulk"),
    ("POST", "/opensearch/_bulk"),
    ("POST", "/opensearch/docs/_refresh"),
    ("GET", "/opensearch/docs/_refresh"),
    ("POST", "/opensearch/_refresh"),
    ("GET", "/opensearch/_refresh"),
    // Root-level shipper & ES/OS compat routes (#705).
    ("POST", "/_bulk"),
    ("PUT", "/_bulk"),
    ("POST", "/docs/_bulk"),
    ("POST", "/docs/_doc"),
    ("POST", "/docs/_refresh"),
    ("PUT", "/_index_template/logs"),
    ("GET", "/_index_template/logs"),
    ("HEAD", "/_index_template/logs"),
    ("DELETE", "/_index_template/logs"),
    // Grafana discovery & multi-search routes (#706).
    ("POST", "/_msearch"),
    ("GET", "/_msearch"),
    ("GET", "/_mapping"),
    ("GET", "/_mappings"),
    ("GET", "/docs/_mappings"),
    ("GET", "/_field_caps"),
    ("POST", "/_field_caps"),
    ("GET", "/docs/_field_caps"),
    ("GET", "/_cat/indices"),
    ("GET", "/_cat/indices/docs"),
    // Index patterns & aliases (#707).
    ("GET", "/_aliases"),
    ("POST", "/_aliases"),
    ("GET", "/docs/_alias"),
    ("PUT", "/docs/_alias/logs-current"),
    ("DELETE", "/docs/_alias/logs-current"),
    ("HEAD", "/_alias/logs-current"),
    ("POST", "/logs-*/_search"),
    ("POST", "/_all/_search"),
    ("GET", "/logs-*/_mapping"),
    ("GET", "/logs-*/_field_caps"),
    ("GET", "/_cat/indices/logs-*"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Info,
    Search,
    Count,
    Msearch,
    /// `PUT|POST {index}/_doc/{id}`, `POST {index}/_doc`.
    IndexDoc,
    /// `PUT|POST {index}/_create/{id}`.
    Create,
    GetDoc,
    DeleteDoc,
    Update,
    Mget,
    Bulk,
    Refresh,
    DocExists,
    CreateIndex,
    IndexExists,
    GetIndex,
    DeleteIndex,
    GetMapping,
    PutMapping,
    GetSettings,
    PutSettings,
    Flush,
    Close,
    Open,
    UpdateByQuery,
    DeleteByQuery,
    /// `GET /_tasks/{id}`.
    Task,
    /// `POST /_search/scroll`.
    Scroll,
    /// `DELETE /_search/scroll`.
    ClearScroll,
    /// `POST /{index}/_search/point_in_time`.
    CreatePit,
    /// `DELETE /_search/point_in_time[/_all]`.
    DeletePit,
    /// `GET /_cluster/health[/{index}]` and `/opensearch/_cluster/health[/{index}]` (#705).
    ClusterHealth,
    /// `PUT /_index_template/{name}`, `/_template/{name}`, `/_component_template/{name}` (#705).
    PutTemplate,
    /// `GET /_index_template[/{name}]`, `/_template[/{name}]`, `/_component_template[/{name}]`.
    GetTemplate,
    /// `HEAD /_index_template/{name}`, `/_template/{name}`, `/_component_template/{name}`.
    HeadTemplate,
    /// `DELETE /_index_template/{name}`, `/_template/{name}`, `/_component_template/{name}`.
    DeleteTemplate,
    /// `GET|POST /_field_caps` and `GET|POST /{index}/_field_caps` (#706).
    FieldCaps,
    /// `GET /_cat/indices[/{index}]` (#706).
    CatIndices,
    /// `GET /_aliases`, `GET /_alias/{alias}`, `GET /{index}/_alias[/{alias}]` (#707).
    GetAliases,
    /// `HEAD /_alias/{alias}`, `HEAD /{index}/_alias/{alias}` (#707).
    HeadAlias,
    /// `POST /_aliases` (#707).
    UpdateAliases,
    /// `PUT|POST /{index}/_alias/{alias}` (#707).
    PutAlias,
    /// `DELETE /{index}/_alias/{alias}` (#707).
    DeleteAlias,
}

impl Op {
    /// Whether the op changes documents (forwarded to the ingest pod).
    pub(crate) fn writes(self) -> bool {
        matches!(
            self,
            Op::IndexDoc
                | Op::Create
                | Op::DeleteDoc
                | Op::Update
                | Op::Bulk
                | Op::Refresh
                | Op::Flush
                | Op::UpdateByQuery
                | Op::DeleteByQuery
                | Op::PutTemplate
                | Op::DeleteTemplate
        ) || self.admin()
    }

    /// Index lifecycle and mapping changes, admin-scoped like
    /// `POST /v1/namespaces` and `DELETE /v1/namespaces/{ns}`.
    pub(crate) fn admin(self) -> bool {
        matches!(
            self,
            Op::CreateIndex
                | Op::DeleteIndex
                | Op::PutMapping
                | Op::PutSettings
                | Op::Close
                | Op::Open
                | Op::UpdateAliases
                | Op::PutAlias
                | Op::DeleteAlias
        )
    }
}

/// One concrete index name, not a pattern (`*`, `?`, `,` lists, `-`
/// exclusions) or a reserved `_` name.
pub(crate) fn valid_concrete_index(s: &str) -> bool {
    !s.is_empty() && !s.starts_with('_') && !s.contains(['*', '?', ',']) && !s.starts_with('-')
}

/// `(op, index)` of an OpenSearch-shaped request; `None` for any other.
/// `index` is empty for the cluster-level forms (`/_bulk`, `/_mget`, ...).
pub(crate) fn parse(method: &str, path: &str) -> Option<(Op, String)> {
    parse_full(method, path).map(|(op, index, _)| (op, index))
}

/// [`parse`], plus the document id (or template key) of the `_doc`,
/// `_create`, `_update`, and template forms.
///
/// Accepts both `/opensearch/...` and root-level `/...` paths (#705), while
/// never hijacking Kosha's reserved top-level segments (`/v1`, `/internal`,
/// `/healthz`, `/metrics`, `/dashboard`, `/console`, legacy `/index`, etc.).
pub(crate) fn parse_full(method: &str, path: &str) -> Option<(Op, String, Option<String>)> {
    let bare = path.split('?').next().unwrap_or(path);
    let (prefixed, rest) = if let Some(r) = bare.strip_prefix(PREFIX) {
        if r.is_empty() || r == "/" {
            return (method == "GET").then(|| (Op::Info, String::new(), None));
        }
        (true, r)
    } else {
        if bare.is_empty() || bare == "/" {
            // `GET /` is answered unauthenticated by `es_handshake`.
            return None;
        }
        (false, bare)
    };
    let parts: Vec<&str> = rest.strip_prefix('/')?.split('/').collect();
    // At root `/`, never intercept paths owned by Kosha native/legacy/UI routes.
    if !prefixed
        && parts
            .first()
            .is_some_and(|seg| RESERVED_ROOT_SEGMENTS.contains(seg))
    {
        return None;
    }
    if let ["_tasks", id] = parts.as_slice() {
        return (method == "GET" && !id.is_empty())
            .then(|| (Op::Task, String::new(), Some(crate::path_decode(id))));
    }
    let valid_read_expr = |s: &str| {
        let dec = crate::path_decode(s);
        !dec.is_empty()
            && !dec.contains('/')
            && !dec.contains("..")
            && (dec == "_all" || !dec.starts_with('_'))
    };
    let valid_concrete = valid_concrete_index;
    let root = |op| Some((op, String::new(), None));
    match (method, parts.as_slice()) {
        // Cluster health (#705): `/_cluster/health[/{index}]` and `/opensearch/_cluster/health[/{index}]`.
        ("GET", ["_cluster", "health"]) => return root(Op::ClusterHealth),
        ("GET", ["_cluster", "health", _index]) => return root(Op::ClusterHealth),
        // Index discovery (#706, #707): `/_cat/indices[/{index_pattern}]`.
        ("GET", ["_cat", "indices"]) => return root(Op::CatIndices),
        ("GET", ["_cat", "indices", index]) if valid_read_expr(index) => {
            return Some((Op::CatIndices, crate::path_decode(index), None));
        }
        // Namespace aliases (#707): `/_aliases`, `/_alias/{alias}`, `/{index}/_alias[/{alias}]`.
        ("GET", ["_aliases" | "_alias"]) => return root(Op::GetAliases),
        ("POST", ["_aliases"]) => return root(Op::UpdateAliases),
        ("GET", ["_alias" | "_aliases", alias]) if !alias.is_empty() => {
            return Some((
                Op::GetAliases,
                String::new(),
                Some(crate::path_decode(alias)),
            ));
        }
        ("HEAD", ["_alias" | "_aliases", alias]) if !alias.is_empty() => {
            return Some((
                Op::HeadAlias,
                String::new(),
                Some(crate::path_decode(alias)),
            ));
        }
        ("GET", [index, "_alias" | "_aliases"]) if valid_read_expr(index) => {
            return Some((Op::GetAliases, crate::path_decode(index), None));
        }
        ("GET", [index, "_alias" | "_aliases", alias])
            if valid_read_expr(index) && !alias.is_empty() =>
        {
            return Some((
                Op::GetAliases,
                crate::path_decode(index),
                Some(crate::path_decode(alias)),
            ));
        }
        ("HEAD", [index, "_alias" | "_aliases", alias])
            if valid_read_expr(index) && !alias.is_empty() =>
        {
            return Some((
                Op::HeadAlias,
                crate::path_decode(index),
                Some(crate::path_decode(alias)),
            ));
        }
        ("PUT" | "POST", [index, "_alias" | "_aliases", alias])
            if valid_read_expr(index) && !alias.is_empty() =>
        {
            return Some((
                Op::PutAlias,
                crate::path_decode(index),
                Some(crate::path_decode(alias)),
            ));
        }
        ("DELETE", [index, "_alias" | "_aliases", alias])
            if valid_read_expr(index) && !alias.is_empty() =>
        {
            return Some((
                Op::DeleteAlias,
                crate::path_decode(index),
                Some(crate::path_decode(alias)),
            ));
        }
        // Index / legacy / component template stubs (#705) for Logstash, Fluent Bit, Vector.
        (
            "PUT" | "POST",
            [kind @ ("_index_template" | "_template" | "_component_template"), name],
        ) if !name.is_empty() => {
            return Some((
                Op::PutTemplate,
                String::new(),
                Some(format!("{kind}/{}", crate::path_decode(name))),
            ));
        }
        ("GET", [kind @ ("_index_template" | "_template" | "_component_template")]) => {
            return Some((Op::GetTemplate, String::new(), Some((*kind).to_string())));
        }
        ("GET", [kind @ ("_index_template" | "_template" | "_component_template"), name])
            if !name.is_empty() =>
        {
            return Some((
                Op::GetTemplate,
                String::new(),
                Some(format!("{kind}/{}", crate::path_decode(name))),
            ));
        }
        ("HEAD", [kind @ ("_index_template" | "_template" | "_component_template"), name])
            if !name.is_empty() =>
        {
            return Some((
                Op::HeadTemplate,
                String::new(),
                Some(format!("{kind}/{}", crate::path_decode(name))),
            ));
        }
        ("DELETE", [kind @ ("_index_template" | "_template" | "_component_template"), name])
            if !name.is_empty() =>
        {
            return Some((
                Op::DeleteTemplate,
                String::new(),
                Some(format!("{kind}/{}", crate::path_decode(name))),
            ));
        }
        // A search in a point in time names no index.
        ("GET" | "POST", ["_search"]) => return root(Op::Search),
        ("GET" | "POST", ["_search", "scroll"]) => return root(Op::Scroll),
        ("DELETE", ["_search", "scroll"]) => return root(Op::ClearScroll),
        // No `/_search/scroll/{id}`: the id carries the query, and request
        // paths are logged.
        ("DELETE", ["_search", "point_in_time"]) => return root(Op::DeletePit),
        ("DELETE", ["_search", "point_in_time", "_all"]) => {
            return Some((Op::DeletePit, String::new(), Some("_all".into())))
        }
        ("POST", [index, "_search", "point_in_time"])
            if !index.is_empty() && !index.starts_with('_') && !index.contains(['*', ',']) =>
        {
            return Some((Op::CreatePit, crate::path_decode(index), None));
        }
        _ => {}
    }
    let (index, action, id) = match parts.as_slice() {
        [action] if action.starts_with('_') => ("", *action, None),
        [index] => (*index, "", None),
        [index, action] => (*index, *action, None),
        [index, action, id] if !id.is_empty() => (*index, *action, Some(*id)),
        _ => return None,
    };
    if index.is_empty() && parts.len() > 1 {
        return None;
    }
    let root = index.is_empty();
    let read_ok = root || valid_read_expr(index);
    let concrete_ok = !root && valid_concrete(index);
    let op = match (method, action, id.is_some()) {
        ("GET" | "POST", "_search", false) if !root && read_ok => Op::Search,
        ("GET" | "POST", "_count", false) if !root && read_ok => Op::Count,
        ("GET" | "POST", "_msearch", false) if read_ok => Op::Msearch,
        ("POST", "_doc", false) if concrete_ok => Op::IndexDoc,
        ("PUT" | "POST", "_doc", true) if concrete_ok => Op::IndexDoc,
        ("GET", "_doc", true) if concrete_ok => Op::GetDoc,
        ("DELETE", "_doc", true) if concrete_ok => Op::DeleteDoc,
        ("PUT" | "POST", "_create", true) if concrete_ok => Op::Create,
        ("POST", "_update", true) if concrete_ok => Op::Update,
        ("GET" | "POST", "_mget", false) if root || concrete_ok => Op::Mget,
        ("PUT" | "POST", "_bulk", false) if root || concrete_ok => Op::Bulk,
        ("GET" | "POST", "_refresh", false) if root || concrete_ok => Op::Refresh,
        ("HEAD", "_doc", true) if concrete_ok => Op::DocExists,
        ("PUT", "", false) if concrete_ok => Op::CreateIndex,
        ("HEAD", "", false) if concrete_ok => Op::IndexExists,
        ("GET", "", false) if concrete_ok => Op::GetIndex,
        ("DELETE", "", false) if concrete_ok => Op::DeleteIndex,
        ("GET", "_mapping" | "_mappings", false) if read_ok => Op::GetMapping,
        ("PUT" | "POST", "_mapping", false) if concrete_ok => Op::PutMapping,
        ("GET" | "POST", "_field_caps", false) if read_ok => Op::FieldCaps,
        ("GET", "_settings", false) if concrete_ok => Op::GetSettings,
        ("PUT", "_settings", false) if concrete_ok => Op::PutSettings,
        ("GET" | "POST", "_flush", false) if root || concrete_ok => Op::Flush,
        ("POST", "_close", false) if concrete_ok => Op::Close,
        ("POST", "_open", false) if concrete_ok => Op::Open,
        ("POST", "_update_by_query", false) if concrete_ok => Op::UpdateByQuery,
        ("POST", "_delete_by_query", false) if concrete_ok => Op::DeleteByQuery,
        _ => return None,
    };
    if root && id.is_some() {
        return None;
    }
    Some((op, crate::path_decode(index), id.map(crate::path_decode)))
}

/// Answer an OpenSearch-shaped request; `None` when it is not one.
pub(crate) fn route(
    request_line: &str,
    body: &[u8],
    tenant: &str,
    state: &AppState,
) -> Option<String> {
    let (method, path) = crate::parse_method_and_path(request_line)?;
    let (op, index, id) = parse_full(method, path)?;
    let params = query_params(path);
    let id = id.unwrap_or_default();
    let done = |r: Result<(u16, Value), OsError>| match r {
        Ok((status, v)) => respond(status, &v),
        Err(e) => error_response(&e),
    };
    use crate::opensearch_docs as docs;
    use crate::opensearch_indices as indices;
    use crate::opensearch_scroll as scroll;
    Some(match op {
        Op::Info => respond(200, &info()),
        Op::Search => match body_json(body) {
            Ok(b) => match scroll::search_request(&index, b, &params, tenant, state) {
                Ok(v) => respond(200, &v),
                Err(e) => error_response(&e),
            },
            Err(e) => error_response(&e),
        },
        Op::Count => {
            match body_json(body).and_then(|b| count(&index, &b, &params, tenant, state)) {
                Ok(v) => respond(200, &v),
                Err(e) => error_response(&e),
            }
        }
        Op::Msearch if msearch_query_count(body) > crate::MAX_MSEARCH_QUERIES => {
            error_response(&bad_request(format!(
                "_msearch takes at most {} searches",
                crate::MAX_MSEARCH_QUERIES
            )))
        }
        Op::Msearch => respond(200, &msearch(&index, body, tenant, state)),
        Op::IndexDoc | Op::Create | Op::DeleteDoc | Op::Update
            if unchecked_precondition(&params).is_some() =>
        {
            error_response(&bad_request(format!(
                "unsupported by Kosha: [{}]; Kosha keeps no sequence numbers or versions to \
                 check, so nothing was written",
                unchecked_precondition(&params).unwrap_or_default()
            )))
        }
        Op::IndexDoc | Op::Create => done(body_json(body).and_then(|b| {
            let create = op == Op::Create || params.get("op_type") == Some(&json!("create"));
            docs::index_doc(&index, &id, &b, create, &params, tenant, state)
        })),
        Op::GetDoc => done(docs::get_doc(&index, &id, &params, tenant, state)),
        Op::DeleteDoc => done(docs::delete_doc(&index, &id, &params, tenant, state)),
        Op::Update => done(
            body_json(body).and_then(|b| docs::update_doc(&index, &id, b, &params, tenant, state)),
        ),
        Op::Mget => {
            done(body_json(body).and_then(|b| docs::mget(&index, &b, &params, tenant, state)))
        }
        Op::Bulk => match docs::bulk_raw(&index, body, &params, tenant, state) {
            Ok((status, text)) => respond_raw(status, &text, "application/json"),
            Err(e) => error_response(&e),
        },
        Op::Refresh => done(docs::refresh(&index, tenant, state)),
        Op::Flush => done(docs::refresh(&index, tenant, state)),
        Op::DocExists => head(match docs::get_doc(&index, &id, &params, tenant, state) {
            Ok((status, _)) => status,
            Err(e) => e.status,
        }),
        Op::UpdateByQuery => done(body_json(body).and_then(|b| {
            crate::opensearch_byquery::update_by_query(&index, &b, &params, tenant, state)
        })),
        Op::DeleteByQuery => done(body_json(body).and_then(|b| {
            crate::opensearch_byquery::delete_by_query(&index, &b, &params, tenant, state)
        })),
        Op::Task => done(crate::opensearch_byquery::get_task(&id, tenant, state)),
        Op::Scroll => {
            done(body_json(body).and_then(|b| scroll::scroll(&b, &params, &id, tenant, state)))
        }
        Op::ClearScroll => {
            done(body_json(body).and_then(|b| scroll::clear_scroll(&b, &params, &id)))
        }
        Op::CreatePit => done(scroll::create_pit(&index, &params, tenant, state)),
        Op::DeletePit => done(body_json(body).and_then(|b| scroll::delete_pit(&b, id == "_all"))),
        Op::IndexExists => head(indices::exists(&index, tenant, state)),
        Op::CreateIndex => done(
            body_json(body).and_then(|b| indices::create(&index, &Value::Object(b), tenant, state)),
        ),
        Op::GetIndex => done(indices::get(&index, tenant, state)),
        Op::DeleteIndex => done(indices::delete(
            &index,
            &params,
            raw_param(path, "confirm").as_deref(),
            tenant,
            state,
        )),
        Op::GetMapping => done(indices::get_mapping(&index, tenant, state)),
        Op::PutMapping => done(indices::put_mapping(&index, tenant, state)),
        Op::GetSettings => done(indices::get_settings(&index, tenant, state)),
        Op::PutSettings => done(
            body_json(body)
                .and_then(|b| indices::put_settings(&index, &Value::Object(b), tenant, state)),
        ),
        Op::Close => done(indices::close(&index, tenant, state)),
        Op::Open => done(indices::open(&index, tenant, state)),
        Op::ClusterHealth => respond(200, &cluster_health_json(state)),
        Op::PutTemplate => {
            done(body_json(body).map(|b| put_template(tenant, &id, Value::Object(b))))
        }
        Op::GetTemplate => done(get_template(tenant, &id)),
        Op::HeadTemplate => head(if template_exists(tenant, &id) {
            200
        } else {
            404
        }),
        Op::DeleteTemplate => done(delete_template(tenant, &id)),
        Op::FieldCaps => done(
            body_json(body).and_then(|b| indices::field_caps(&index, &b, &params, tenant, state)),
        ),
        Op::CatIndices => match indices::cat_indices(&index, &params, tenant, state) {
            Ok((status, text, content_type)) => respond_raw(status, &text, content_type),
            Err(e) => error_response(&e),
        },
        Op::GetAliases => done(indices::get_aliases(&index, &id, tenant, state)),
        Op::HeadAlias => head(indices::head_alias(&index, &id, tenant, state)),
        Op::UpdateAliases => {
            done(body_json(body).and_then(|b| indices::update_aliases(&b, tenant, state)))
        }
        Op::PutAlias => done(indices::put_alias(&index, &id, tenant, state)),
        Op::DeleteAlias => done(indices::delete_alias(&index, &id, tenant, state)),
    })
}

fn template_store() -> &'static std::sync::Mutex<std::collections::HashMap<(String, String), Value>>
{
    static STORE: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<(String, String), Value>>,
    > = std::sync::OnceLock::new();
    STORE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn put_template(tenant: &str, key: &str, body: Value) -> (u16, Value) {
    template_store()
        .lock()
        .unwrap()
        .insert((tenant.to_string(), key.to_string()), body);
    (200, json!({"acknowledged": true}))
}

fn template_exists(tenant: &str, key: &str) -> bool {
    template_store()
        .lock()
        .unwrap()
        .contains_key(&(tenant.to_string(), key.to_string()))
}

fn get_template(tenant: &str, key: &str) -> Result<(u16, Value), OsError> {
    let store = template_store().lock().unwrap();
    if let Some((kind, name)) = key.split_once('/') {
        let Some(body) = store.get(&(tenant.to_string(), key.to_string())) else {
            return Err(OsError {
                status: 404,
                kind: "resource_not_found_exception",
                reason: format!("index template [{name}] not found"),
            });
        };
        let payload = match kind {
            "_index_template" => {
                json!({"index_templates": [{"name": name, "index_template": body}]})
            }
            "_component_template" => {
                json!({"component_templates": [{"name": name, "component_template": body}]})
            }
            _ => json!({name: body}),
        };
        return Ok((200, payload));
    }
    // List all templates of `key` kind for this tenant.
    let prefix = format!("{key}/");
    let matching: Vec<(&str, &Value)> = store
        .iter()
        .filter_map(|((t, k), v)| {
            if t == tenant {
                k.strip_prefix(&prefix).map(|name| (name, v))
            } else {
                None
            }
        })
        .collect();
    let payload = match key {
        "_index_template" => json!({
            "index_templates": matching
                .into_iter()
                .map(|(n, v)| json!({"name": n, "index_template": v}))
                .collect::<Vec<_>>()
        }),
        "_component_template" => json!({
            "component_templates": matching
                .into_iter()
                .map(|(n, v)| json!({"name": n, "component_template": v}))
                .collect::<Vec<_>>()
        }),
        _ => {
            let mut m = Map::new();
            for (n, v) in matching {
                m.insert(n.to_string(), v.clone());
            }
            Value::Object(m)
        }
    };
    Ok((200, payload))
}

fn delete_template(tenant: &str, key: &str) -> Result<(u16, Value), OsError> {
    let removed = template_store()
        .lock()
        .unwrap()
        .remove(&(tenant.to_string(), key.to_string()));
    if removed.is_none() {
        let name = key.split_once('/').map_or(key, |(_, n)| n);
        return Err(OsError {
            status: 404,
            kind: "resource_not_found_exception",
            reason: format!("index template [{name}] not found"),
        });
    }
    Ok((200, json!({"acknowledged": true})))
}

pub(crate) fn cluster_health_json(state: &AppState) -> Value {
    json!({
        "cluster_name": "kosha",
        "status": if state.is_ready() { "green" } else { "yellow" },
        "timed_out": false,
        "number_of_nodes": 1,
        "number_of_data_nodes": 1,
        "active_primary_shards": 0,
        "active_shards": 0,
        "relocating_shards": 0,
        "initializing_shards": 0,
        "unassigned_shards": 0,
    })
}

/// Elasticsearch/OpenSearch-shaped `429 Too Many Requests` response with
/// `es_rejected_execution_exception` and `Retry-After` so log shippers
/// (Fluent Bit, Vector, Logstash) back off and retry cleanly (#705).
pub(crate) fn es_rate_limit_response(reason: &str, retry_after_ms: u64) -> String {
    let err = OsError {
        status: 429,
        kind: "es_rejected_execution_exception",
        reason: reason.to_string(),
    };
    let text = error_json(&err).to_string();
    let retry_secs = retry_after_ms.div_ceil(1000).max(1);
    format!(
        "HTTP/1.1 429 Too Many Requests\r\ncontent-length: {}\r\ncontent-type: application/json\r\nretry-after: {retry_secs}\r\n\r\n{text}",
        text.len()
    )
}

/// An OpenSearch-shaped error: status, type and reason.
#[derive(Debug, Clone)]
pub(crate) struct OsError {
    pub(crate) status: u16,
    pub(crate) kind: &'static str,
    pub(crate) reason: String,
}

impl From<Unsupported> for OsError {
    fn from(e: Unsupported) -> Self {
        OsError {
            status: 400,
            kind: "illegal_argument_exception",
            reason: e.0,
        }
    }
}

pub(crate) fn bad_request(reason: impl Into<String>) -> OsError {
    OsError {
        status: 400,
        kind: "parsing_exception",
        reason: reason.into(),
    }
}

pub(crate) fn error_json(e: &OsError) -> Value {
    let cause = json!({"type": e.kind, "reason": e.reason});
    json!({"error": {"root_cause": [cause.clone()], "type": e.kind, "reason": e.reason}, "status": e.status})
}

fn error_response(e: &OsError) -> String {
    respond(e.status, &error_json(e))
}

/// A `HEAD` answer: the status, no body.
fn head(status: u16) -> String {
    let reason = if status == 200 { "OK" } else { "Not Found" };
    let status = if status == 200 { 200 } else { 404 };
    format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-length: 0\r\ncontent-type: application/json\r\n\r\n"
    )
}

fn respond(status: u16, body: &Value) -> String {
    respond_raw(status, &body.to_string(), "application/json")
}

fn respond_raw(status: u16, text: &str, content_type: &str) -> String {
    let reason = match status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        429 => "Too Many Requests",
        _ if status >= 500 => "Internal Server Error",
        _ => "Error",
    };
    format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-length: {}\r\ncontent-type: {content_type}\r\n\r\n{text}",
        text.len()
    )
}

/// An optimistic-concurrency parameter of a document write. Kosha keeps
/// no sequence numbers or versions, so the write is refused rather than
/// applied without its precondition.
fn unchecked_precondition(params: &Map<String, Value>) -> Option<&'static str> {
    ["if_seq_no", "if_primary_term", "version", "version_type"]
        .into_iter()
        .find(|k| params.contains_key(*k))
}

/// What `GET /` answers in OpenSearch; clients read `version.number`.
fn info() -> Value {
    json!({
        "name": "kosha",
        "cluster_name": "kosha",
        "version": {"distribution": "opensearch", "number": "2.11.0", "lucene_version": "9.7.0"},
        "tagline": "The OpenSearch Project: https://opensearch.org/",
    })
}

pub(crate) fn body_json(body: &[u8]) -> Result<Map<String, Value>, OsError> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(Map::new());
    }
    match serde_json::from_slice(body) {
        Ok(Value::Object(m)) => Ok(m),
        Ok(_) => Err(bad_request("request body must be a JSON object")),
        Err(e) => Err(bad_request(format!("invalid JSON body: {e}"))),
    }
}

/// URL query parameters, as the values OpenSearch's body would carry.
/// Query parameter `key` as sent, without [`query_params`]' typing (which
/// reads `007` as `7`).
fn raw_param(path: &str, key: &str) -> Option<String> {
    let (_, query) = path.split_once('?')?;
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        (crate::url_decode(k) == key).then(|| crate::url_decode(v))
    })
}

#[cfg(test)]
#[test]
fn raw_param_keeps_the_text_as_sent() {
    assert_eq!(
        raw_param("/opensearch/007?confirm=007", "confirm").as_deref(),
        Some("007")
    );
    assert_eq!(raw_param("/opensearch/7?x=1", "confirm"), None);
}

pub(crate) fn query_params(path: &str) -> Map<String, Value> {
    let mut out = Map::new();
    let Some((_, query)) = path.split_once('?') else {
        return out;
    };
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let v = crate::url_decode(v);
        let value = match v.as_str() {
            "true" => json!(true),
            "false" => json!(false),
            s => s
                .parse::<i64>()
                .map(Value::from)
                .unwrap_or_else(|_| json!(s)),
        };
        out.insert(crate::url_decode(k), value);
    }
    out
}

/// Run a native search; a namespace nothing was written to has no hits,
/// as an empty OpenSearch index.
fn native_search(
    index: &str,
    request: &Value,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    let response = handle_search_post_with_ns(index, tenant, request.to_string().as_bytes(), state);
    match native(&response) {
        // An index nothing has been written to yet has no documents.
        Err(e) if e.status == 404 => Ok(json!({"results": [], "total_hits": 0})),
        r => r,
    }
}

/// The JSON body of a native `/v1` response, or its error as an
/// OpenSearch error.
pub(crate) fn native(response: &str) -> Result<Value, OsError> {
    let status: u16 = response
        .get(9..12)
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    let body = response_body_json(response);
    if status == 200 {
        return Ok(body);
    }
    let reason = body
        .pointer("/error/message")
        .or_else(|| body.get("message"))
        .or_else(|| body.get("error"))
        .map(|v| {
            v.as_str()
                .map(String::from)
                .unwrap_or_else(|| v.to_string())
        })
        .unwrap_or_else(|| format!("request failed with status {status}"));
    let kind = match status {
        400 => "illegal_argument_exception",
        403 => "security_exception",
        404 => "index_not_found_exception",
        409 => "version_conflict_engine_exception",
        413 => "content_too_long_exception",
        429 => "es_rejected_execution_exception",
        _ => "exception",
    };
    Err(OsError {
        status,
        kind,
        reason,
    })
}

/// URL parameters that would change which documents match or their
/// order, which the translator does not read: refused, not ignored.
const UNREAD_URL_PARAMS: [&str; 10] = [
    "q",
    "df",
    "default_operator",
    "analyzer",
    "analyze_wildcard",
    "lenient",
    "sort",
    "terminate_after",
    "stored_fields",
    "docvalue_fields",
];

pub(crate) fn refuse_url_query(params: &Map<String, Value>) -> Result<(), OsError> {
    match UNREAD_URL_PARAMS.iter().find(|p| params.contains_key(**p)) {
        Some(p) => Err(Unsupported::new(format!("the URL parameter '{p}'")).into()),
        None => Ok(()),
    }
}

/// `body` with the index's mapping rules (keyword multi-fields,
/// `path_hierarchy` fields) applied, as `KoshaClient` applies them.
pub(crate) fn rewrite_for_mapping(
    index: &str,
    body: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<Map<String, Value>, OsError> {
    let ns = kosha_core::NamespaceId(crate::tenant_namespace(tenant, index));
    let schema = state
        .indexer
        .manifest_shared(&ns)
        .and_then(|m| m.schema.clone())
        .and_then(|s| serde_json::to_value(s).ok())
        .unwrap_or(Value::Null);
    let rules = mapping_rules(&schema);
    if rules.is_empty() {
        return Ok(body.clone());
    }
    match rewrite_fields(&Value::Object(body.clone()), &rules, None)? {
        Value::Object(m) => Ok(m),
        _ => unreachable!("an object rewrites to an object"),
    }
}

pub(crate) fn search(
    index: &str,
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    search_with(index, body, params, false, tenant, state)
}

/// [`search`]; `realtime` searches at `strong` consistency whatever the
/// server default, so acknowledged but unflushed documents are found, as
/// an OpenSearch document GET finds them.
///
/// Supports single concrete namespaces, aliases, and multi-namespace index
/// patterns (`logs-*`, `a,b`, `logs-*,-logs-debug`, `_all`, `*`, #707).
pub(crate) fn search_with(
    index: &str,
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    realtime: bool,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    if let Some(targets) = crate::opensearch_multi::resolve_pattern_or_alias(index, tenant, state) {
        if targets.len() == 1 {
            return search_single(&targets[0], body, params, realtime, tenant, state);
        }
        return crate::opensearch_multi::search_multi(
            &targets, body, params, realtime, tenant, state,
        );
    }
    search_single(index, body, params, realtime, tenant, state)
}

fn search_single(
    index: &str,
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    realtime: bool,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    let started = std::time::Instant::now();
    refuse_url_query(params)?;
    // A multi-field the mapping rewrites (`title.keyword` → `title`) is
    // still answered under the name the request used.
    let requested_collapse = body
        .get("collapse")
        .and_then(|c| c.get("field"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let rewritten = rewrite_for_mapping(index, body, tenant, state)?;
    let body = &rewritten;
    let (mut request, mut context) = translate_search(body, params)?;
    if realtime {
        request.insert("consistency".into(), json!("strong"));
    }
    if context.collapse_field.is_some() {
        context.collapse_field = requested_collapse;
    }
    if !context.top_hits.is_empty() && request.contains_key("knn") {
        // The buckets hold the search's k neighbours; a search per
        // bucket would find other neighbours inside it.
        return Err(Unsupported::new("top_hits with a knn query").into());
    }
    let result = native_search(index, &Value::Object(request.clone()), tenant, state)?;
    let mut response = build_search_response(index, &result, 0, &context);
    if !context.top_hits.is_empty() {
        let matching: Map<String, Value> = ["query", "post_filter", "min_score"]
            .iter()
            .filter_map(|k| body.get(*k).map(|v| (k.to_string(), v.clone())))
            .collect();
        run_top_hits(
            index,
            &request,
            &context.top_hits,
            &mut response,
            &matching,
            tenant,
            state,
        )?;
    }
    response["took"] = json!(started.elapsed().as_millis() as u64);
    Ok(response)
}

fn run_top_hits(
    index: &str,
    base: &Map<String, Value>,
    top_hits: &[TopHits],
    response: &mut Value,
    matching: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<(), OsError> {
    if !response.get("aggregations").is_some_and(Value::is_object) {
        response["aggregations"] = json!({});
    }
    for th in top_hits {
        match &th.parent {
            None => {
                let hits = one_top_hits(index, base, &th.spec, None, matching, tenant, state)?;
                response["aggregations"][&th.name] = hits;
            }
            Some(parent) => {
                let buckets: Vec<Value> = response["aggregations"][&parent.name]["buckets"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let from = th.spec.get("from").and_then(Value::as_i64).unwrap_or(0);
                let size = th.spec.get("size").and_then(Value::as_i64).unwrap_or(3);
                let docs = (buckets.len() as i64).saturating_mul(from.saturating_add(size));
                if docs > TOP_HITS_FETCH_BUDGET {
                    return Err(Unsupported::new(format!(
                        "top_hits '{}' under '{}': {docs} documents exceeds the fetch budget of {TOP_HITS_FETCH_BUDGET}",
                        th.name, parent.name
                    ))
                    .into());
                }
                let date_plan = match &parent.kind {
                    TopHitsParentKind::DateHistogram { spec } => {
                        serde_json::from_value::<kosha_core::histogram::AggDateHistogram>(
                            Value::Object(spec.clone()),
                        )
                        .ok()
                        .and_then(|dh| dh.plan().ok())
                    }
                    _ => None,
                };
                for (i, bucket) in buckets.iter().enumerate() {
                    let key = &bucket["key"];
                    let narrowed = match &parent.kind {
                        TopHitsParentKind::Terms => json!({"term": {parent.field.clone(): key}}),
                        TopHitsParentKind::Histogram { interval } => {
                            let Some(start) = key.as_f64() else {
                                continue;
                            };
                            json!({"range": {parent.field.clone(): {
                                "gte": start.to_string(),
                                "lt": (start + interval).to_string(),
                            }}})
                        }
                        TopHitsParentKind::DateHistogram { .. } => {
                            let Some(start_ms) = key.as_i64() else {
                                continue;
                            };
                            let next_ms = date_plan
                                .as_ref()
                                .and_then(|plan| {
                                    let idx = plan.bucket(start_ms)?;
                                    let stride = plan.index_stride() as i64;
                                    // Step until we find the next bucket key strictly after start_ms.
                                    (1..=4).find_map(|step| {
                                        let k = plan.key(idx + step * stride)?;
                                        (k > start_ms).then_some(k)
                                    })
                                })
                                .or_else(|| buckets.get(i + 1).and_then(|b| b["key"].as_i64()));
                            let start_str = kosha_core::datetime::format_epoch_millis(start_ms);
                            let mut range = Map::new();
                            range.insert("gte".into(), Value::String(start_str));
                            if let Some(end_ms) = next_ms {
                                range.insert(
                                    "lt".into(),
                                    Value::String(kosha_core::datetime::format_epoch_millis(
                                        end_ms,
                                    )),
                                );
                            }
                            json!({"range": {parent.field.clone(): Value::Object(range)}})
                        }
                    };
                    let hits = one_top_hits(
                        index,
                        base,
                        &th.spec,
                        Some(narrowed),
                        matching,
                        tenant,
                        state,
                    )?;
                    response["aggregations"][&parent.name]["buckets"][i][&th.name] = hits;
                }
            }
        }
    }
    Ok(())
}

/// One `top_hits` result: the search's query (narrowed to a bucket by
/// `term`) with the aggregation's size, sort and `_source`, planned with
/// the aggregation's sort.
fn one_top_hits(
    index: &str,
    base: &Map<String, Value>,
    spec: &Map<String, Value>,
    term: Option<Value>,
    matching: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    let mut page = spec.clone();
    page.entry("size").or_insert(json!(3));
    page.extend(matching.clone());
    let (shape, context): (Map<String, Value>, Context) = translate_search(&page, &Map::new())?;
    let mut sub: Map<String, Value> = base
        .iter()
        .filter(|(k, _)| matches!(k.as_str(), "consistency" | "no_cache"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    sub.extend(shape.into_iter().filter(|(k, _)| k != "aggs"));
    sub.insert("exact_total_hits".into(), json!(true));
    if let Some(term) = term {
        let filter = match sub.remove("filter") {
            Some(f) => json!({"bool": {"must": [f, term]}}),
            None => term,
        };
        sub.insert("filter".into(), filter);
    }
    let result = native_search(index, &Value::Object(sub), tenant, state)?;
    Ok(json!({"hits": build_search_response(index, &result, 0, &context)["hits"]}))
}

fn count(
    index: &str,
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    if let Some(targets) = crate::opensearch_multi::resolve_pattern_or_alias(index, tenant, state) {
        return crate::opensearch_multi::count_multi(&targets, body, params, tenant, state);
    }
    refuse_url_query(params)?;
    let rewritten = rewrite_for_mapping(index, body, tenant, state)?;
    let body = &rewritten;
    if let Some(extra) = body.keys().find(|k| *k != "query") {
        return Err(bad_request(format!("request does not support [{extra}]")));
    }
    let mut search_body = body.clone();
    search_body.insert("size".into(), json!(0));
    search_body.insert("track_total_hits".into(), json!(true));
    let (request, _) = translate_search(&search_body, &Map::new())?;
    let result = native_search(index, &Value::Object(request), tenant, state)?;
    Ok(json!({
        "count": result.get("total_hits").cloned().unwrap_or(json!(0)),
        "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
    }))
}

/// `_msearch`: NDJSON header / body pairs, answered in order; a failing
/// search is an error item, not a failed request.
///
/// Supports both index-scoped `/{index}/_msearch` and cluster-level
/// `/_msearch` (as Grafana sends, naming `"index"` per NDJSON header, #706).
fn msearch(index: &str, body: &[u8], tenant: &str, state: &AppState) -> Value {
    let started = std::time::Instant::now();
    let text = String::from_utf8_lossy(body);
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    let mut responses = Vec::new();
    for pair in lines.chunks(2) {
        let item = (|| -> Result<Value, OsError> {
            let mut header = body_json(pair[0].as_bytes())?;
            let search_body = body_json(pair.get(1).copied().unwrap_or("{}").as_bytes())?;
            let header_index = match header.remove("index") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s),
                Some(Value::Array(arr)) if !arr.is_empty() => {
                    let mut parts = Vec::with_capacity(arr.len());
                    for item in arr {
                        let Some(s) = item.as_str() else {
                            return Err(bad_request(format!(
                                "_msearch header index array must hold strings, got {item}"
                            )));
                        };
                        parts.push(s.to_string());
                    }
                    Some(parts.join(","))
                }
                Some(other) => {
                    return Err(bad_request(format!(
                        "_msearch header index must be a string, got {other}"
                    )))
                }
            };
            let target = if index.is_empty() {
                let Some(idx) = header_index else {
                    return Err(bad_request(
                        "_msearch requires an index in the header or URL",
                    ));
                };
                if crate::opensearch_multi::resolve_pattern_or_alias(&idx, tenant, state).is_none()
                {
                    crate::opensearch_docs::check_index(&idx, tenant, state)?;
                }
                idx
            } else {
                match header_index {
                    None => index.to_string(),
                    Some(i) if i == index => i,
                    Some(other) => {
                        return Err(bad_request(format!(
                            "_msearch on /{index} cannot search index \"{other}\""
                        )))
                    }
                }
            };
            // Drop benign ES/Grafana per-item header directives before passing
            // remaining params into `search()`.
            for ignored in [
                "ignore_unavailable",
                "allow_no_indices",
                "expand_wildcards",
                "search_type",
                "preference",
                "routing",
                "ccs_minimize_roundtrips",
                "max_concurrent_shard_requests",
                "rest_total_hits_as_int",
                "typed_keys",
            ] {
                header.remove(ignored);
            }
            let mut v = search(&target, &search_body, &header, tenant, state)?;
            v["status"] = json!(200);
            Ok(v)
        })();
        responses.push(item.unwrap_or_else(|e| error_json(&e)));
    }
    json!({"took": started.elapsed().as_millis() as u64, "responses": responses})
}

/// Search bodies an `_msearch` request carries, for tenant admission.
pub(crate) fn msearch_query_count(body: &[u8]) -> usize {
    String::from_utf8_lossy(body)
        .lines()
        .filter(|l| !l.trim().is_empty())
        .count()
        .div_ceil(2)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_routes() {
        assert_eq!(
            parse_full("POST", "/opensearch/docs/_update_by_query?refresh=true"),
            Some((Op::UpdateByQuery, "docs".into(), None))
        );
        assert_eq!(
            parse("POST", "/opensearch/docs/_delete_by_query"),
            Some((Op::DeleteByQuery, "docs".into()))
        );
        assert_eq!(
            parse_full("GET", "/opensearch/_tasks/kosha%3Aab"),
            Some((Op::Task, String::new(), Some("kosha:ab".into())))
        );
        assert_eq!(parse("DELETE", "/opensearch/_tasks/kosha:ab"), None);
        assert_eq!(
            parse("POST", "/opensearch/_search"),
            Some((Op::Search, String::new()))
        );
        assert_eq!(
            parse_full("POST", "/opensearch/_search/scroll?scroll=1m"),
            Some((Op::Scroll, String::new(), None))
        );
        assert_eq!(parse_full("DELETE", "/opensearch/_search/scroll/abc"), None);
        assert_eq!(
            parse(
                "POST",
                "/opensearch/docs/_search/point_in_time?keep_alive=1m"
            ),
            Some((Op::CreatePit, "docs".into()))
        );
        assert_eq!(
            parse_full("DELETE", "/opensearch/_search/point_in_time/_all"),
            Some((Op::DeletePit, String::new(), Some("_all".into())))
        );
        assert_eq!(
            parse("POST", "/opensearch/_all/_search/point_in_time"),
            None
        );
        assert_eq!(parse("POST", "/opensearch/_update_by_query"), None);
        assert_eq!(
            parse("POST", "/opensearch/docs/_search?size=3"),
            Some((Op::Search, "docs".into()))
        );
        assert_eq!(
            parse("GET", "/opensearch/docs/_count"),
            Some((Op::Count, "docs".into()))
        );
        assert_eq!(
            parse("POST", "/opensearch/docs/_msearch"),
            Some((Op::Msearch, "docs".into()))
        );
        assert_eq!(parse("GET", "/opensearch"), Some((Op::Info, String::new())));
        assert_eq!(
            parse("GET", "/opensearch/"),
            Some((Op::Info, String::new()))
        );
        assert_eq!(
            parse_full("PUT", "/opensearch/docs/_doc/a%2Fb?refresh=true"),
            Some((Op::IndexDoc, "docs".into(), Some("a/b".into())))
        );
        assert_eq!(
            parse_full("POST", "/opensearch/docs/_doc"),
            Some((Op::IndexDoc, "docs".into(), None))
        );
        assert_eq!(
            parse("GET", "/opensearch/docs/_doc/1"),
            Some((Op::GetDoc, "docs".into()))
        );
        assert_eq!(
            parse("POST", "/opensearch/_bulk"),
            Some((Op::Bulk, String::new()))
        );
        assert_eq!(
            parse("POST", "/opensearch/_mget"),
            Some((Op::Mget, String::new()))
        );
        assert_eq!(parse("POST", "/opensearch/_update/1"), None);
        assert_eq!(parse("GET", "/opensearch/docs/_doc"), None);
        assert_eq!(parse("POST", "/opensearch/docs/_update"), None);
        assert_eq!(parse("POST", "/opensearch/docs/_doc/1/x"), None);
        assert_eq!(parse("DELETE", "/opensearch/docs/_search"), None);
        // Index patterns & `_all` are allowed for read/metadata ops (#707), never writes.
        assert_eq!(
            parse("POST", "/opensearch/a*/_search"),
            Some((Op::Search, "a*".into()))
        );
        assert_eq!(
            parse("POST", "/opensearch/_all/_search"),
            Some((Op::Search, "_all".into()))
        );
        assert_eq!(parse("POST", "/opensearch/a*/_doc"), None);
        assert_eq!(parse("DELETE", "/opensearch/a*"), None);
        assert_eq!(parse("POST", "/opensearch/a*/_bulk"), None);
        assert_eq!(parse("POST", "/opensearchx/docs/_search"), None);
        assert_eq!(parse("POST", "/v1/namespaces/docs/search"), None);
    }

    #[test]
    fn query_params_are_typed() {
        let p = query_params("/opensearch/d/_search?size=5&track_total_hits=true&_source=a%2Cb");
        assert_eq!(p["size"], json!(5));
        assert_eq!(p["track_total_hits"], json!(true));
        assert_eq!(p["_source"], json!("a,b"));
    }

    #[test]
    fn basic_auth_password_is_the_key() {
        use base64::Engine;
        let encode = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
        let headers =
            |v: String| std::collections::HashMap::from([("authorization".to_string(), v)]);
        let key = crate::basic_password(&headers(format!("Basic {}", encode("kosha:sk-1"))));
        assert_eq!(key.as_deref(), Some("sk-1"));
        assert_eq!(
            crate::basic_password(&headers(format!("Basic {}", encode("kosha:")))),
            None
        );
        assert_eq!(crate::basic_password(&headers("Basic !!".into())), None);
        assert_eq!(crate::basic_password(&headers("Bearer sk-1".into())), None);
    }

    #[test]
    fn msearch_counts_pairs() {
        assert_eq!(msearch_query_count(b"{}\n{\"query\":{}}\n{}\n{}\n"), 2);
        assert_eq!(msearch_query_count(b"{}\n"), 1);
    }

    #[test]
    fn refusals_are_opensearch_errors() {
        let e: OsError = Unsupported::new("x").into();
        let body = error_json(&e);
        assert_eq!(body["status"], json!(400));
        assert_eq!(body["error"]["type"], json!("illegal_argument_exception"));
        assert!(body["error"]["root_cause"][0]["reason"]
            .as_str()
            .unwrap()
            .contains("unsupported by Kosha"));
    }

    #[test]
    fn root_level_shipper_routes_and_reserved_segments() {
        // Root-level ES/OS routes work without `/opensearch` prefix (#705).
        assert_eq!(parse("POST", "/_bulk"), Some((Op::Bulk, String::new())));
        assert_eq!(parse("PUT", "/_bulk"), Some((Op::Bulk, String::new())));
        assert_eq!(
            parse("POST", "/logs-2026/_bulk"),
            Some((Op::Bulk, "logs-2026".into()))
        );
        assert_eq!(
            parse("POST", "/logs-2026/_doc"),
            Some((Op::IndexDoc, "logs-2026".into()))
        );
        assert_eq!(
            parse("GET", "/opensearch/_cluster/health"),
            Some((Op::ClusterHealth, String::new()))
        );
        assert_eq!(
            parse("GET", "/_cluster/health/logs-2026"),
            Some((Op::ClusterHealth, String::new()))
        );
        assert_eq!(
            parse_full("PUT", "/_index_template/fluentbit"),
            Some((
                Op::PutTemplate,
                String::new(),
                Some("_index_template/fluentbit".into())
            ))
        );
        assert_eq!(
            parse_full("HEAD", "/_template/logstash"),
            Some((
                Op::HeadTemplate,
                String::new(),
                Some("_template/logstash".into())
            ))
        );

        // Kosha native/legacy/ops segments at root `/` are never hijacked.
        assert_eq!(parse("GET", "/"), None);
        assert_eq!(parse("GET", "/healthz"), None);
        assert_eq!(parse("GET", "/readyz"), None);
        assert_eq!(parse("GET", "/metrics"), None);
        assert_eq!(parse("GET", "/dashboard"), None);
        assert_eq!(parse("GET", "/console"), None);
        assert_eq!(parse("POST", "/index"), None);
        assert_eq!(parse("POST", "/search"), None);
        assert_eq!(parse("GET", "/stats"), None);
        assert_eq!(parse("POST", "/v1/namespaces/docs/search"), None);
        assert_eq!(parse("GET", "/internal/namespaces/docs/unindexed"), None);
    }

    #[test]
    fn shipper_apikey_auth_and_es_429_shape() {
        use base64::Engine;
        let encode = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
        let mk = |v: &str| std::collections::HashMap::from([("authorization".into(), v.into())]);

        // Raw ApiKey, base64(id:secret) ApiKey, and case-insensitive Bearer/Basic.
        assert_eq!(
            crate::extract_auth_candidates(Some("ApiKey sk-raw"), &mk("ApiKey sk-raw")),
            vec!["sk-raw"]
        );
        let b64 = encode("key-id-1:sk-secret-42");
        let hdr = format!("apikey {b64}");
        assert_eq!(
            crate::extract_auth_candidates(Some(&hdr), &mk(&hdr)),
            vec![b64, "sk-secret-42".to_string()]
        );
        assert_eq!(
            crate::extract_auth_candidates(Some("bearer sk-lower"), &mk("bearer sk-lower")),
            vec!["sk-lower"]
        );
        let basic_hdr = format!("basic {}", encode("u:sk-basic"));
        assert_eq!(
            crate::extract_auth_candidates(Some(&basic_hdr), &mk(&basic_hdr)),
            vec!["sk-basic"]
        );

        // ES-shaped 429 carries es_rejected_execution_exception and retry-after.
        let r429 = es_rate_limit_response("write rate exceeded", 1500);
        assert!(r429.starts_with("HTTP/1.1 429 Too Many Requests"));
        assert!(r429.contains("retry-after: 2"));
        let body = crate::response_body_json(&r429);
        assert_eq!(body["status"], json!(429));
        assert_eq!(
            body["error"]["type"],
            json!("es_rejected_execution_exception")
        );
        assert_eq!(
            body["error"]["root_cause"][0]["type"],
            json!("es_rejected_execution_exception")
        );
    }

    #[test]
    fn shipper_bulk_tolerates_fluentbit_and_logstash_meta_keys() {
        let state = crate::tests::test_state();
        // Fluent Bit sends `_type: "_doc"` and `require_alias`; Logstash sends `op_type: "create"`.
        let ndjson = concat!(
            "{\"index\":{\"_index\":\"shipper-logs\",\"_type\":\"_doc\",\"require_alias\":false}}\n",
            "{\"@timestamp\":\"2026-12-01T00:00:00Z\",\"service\":\"web\",\"message\":\"hello from fluent-bit\"}\n",
            "{\"index\":{\"_index\":\"shipper-logs\",\"_id\":\"ev-1\",\"op_type\":\"create\"}}\n",
            "{\"@timestamp\":\"2026-12-01T00:00:01Z\",\"service\":\"api\",\"message\":\"hello from vector\"}\n",
        );
        let resp = route("POST /_bulk HTTP/1.1", ndjson.as_bytes(), "dev", &state).unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");
        let body = crate::response_body_json(&resp);
        assert_eq!(body["errors"], json!(false), "{body}");
        assert_eq!(body["items"].as_array().unwrap().len(), 2);
        assert_eq!(body["items"][0]["index"]["status"], json!(201));
        assert_eq!(body["items"][1]["create"]["status"], json!(201));

        // Template lifecycle: PUT -> HEAD 200 -> GET 200 -> DELETE 200 -> HEAD 404.
        let put = route(
            "PUT /_index_template/logs-tpl HTTP/1.1",
            br#"{"index_patterns":["logs-*"]}"#,
            "dev",
            &state,
        )
        .unwrap();
        assert!(put.starts_with("HTTP/1.1 200 OK"));
        assert!(route(
            "HEAD /_index_template/logs-tpl HTTP/1.1",
            b"",
            "dev",
            &state
        )
        .unwrap()
        .starts_with("HTTP/1.1 200 OK"));
        let get = route("GET /_index_template/logs-tpl HTTP/1.1", b"", "dev", &state).unwrap();
        assert!(get.starts_with("HTTP/1.1 200 OK"));
        assert_eq!(
            crate::response_body_json(&get)["index_templates"][0]["name"],
            json!("logs-tpl")
        );
        assert!(route(
            "DELETE /_index_template/logs-tpl HTTP/1.1",
            b"",
            "dev",
            &state
        )
        .unwrap()
        .starts_with("HTTP/1.1 200 OK"));
        assert!(route(
            "HEAD /_index_template/logs-tpl HTTP/1.1",
            b"",
            "dev",
            &state
        )
        .unwrap()
        .starts_with("HTTP/1.1 404 Not Found"));
    }

    #[test]
    fn bulk_direct_path_handles_sharded_append_only_and_create_conflicts() {
        let state = crate::tests::test_state();
        let create_ns = crate::handle_create_namespace(
            br#"{"namespace":"sharded-logs","schema":{"dynamic_mapping":"log","fields":{"@timestamp":{"type":"FIELD_TYPE_DATE"},"status":{"type":"FIELD_TYPE_INTEGER"},"request":{"type":"FIELD_TYPE_TEXT"}}}}"#,
            "dev",
            &state,
        );
        assert!(
            create_ns.starts_with("HTTP/1.1 200") || create_ns.starts_with("HTTP/1.1 201"),
            "{create_ns}"
        );
        let shard_resp =
            crate::handle_put_shards_with_ns("sharded-logs", "dev", br#"{"shards":4}"#, &state);
        assert!(
            shard_resp.starts_with("HTTP/1.1 200") || shard_resp.starts_with("HTTP/1.1 201"),
            "{shard_resp}"
        );

        // 1. Auto-generated IDs -> append_only fast path across 4 shards, preserving root schema.
        let mut auto_ndjson = String::new();
        for i in 0..20 {
            auto_ndjson.push_str("{\"index\":{\"_index\":\"sharded-logs\"}}\n");
            auto_ndjson.push_str(&format!(
                "{{\"@timestamp\":\"2026-12-01T00:00:{i:02}Z\",\"status\":200,\"request\":\"GET /item/{i} HTTP/1.1\"}}\n"
            ));
        }
        let resp = route(
            "POST /_bulk HTTP/1.1",
            auto_ndjson.as_bytes(),
            "dev",
            &state,
        )
        .unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");
        let body = crate::response_body_json(&resp);
        assert_eq!(body["errors"], json!(false), "{body}");
        assert_eq!(body["items"].as_array().unwrap().len(), 20);

        // 2. Explicit create then duplicate create returns 409 conflict.
        let create_ndjson = concat!(
            "{\"create\":{\"_index\":\"sharded-logs\",\"_id\":\"dup-1\"}}\n",
            "{\"@timestamp\":\"2026-12-01T00:01:00Z\",\"status\":404,\"request\":\"GET /dup HTTP/1.1\"}\n",
        );
        let first = route(
            "POST /_bulk HTTP/1.1",
            create_ndjson.as_bytes(),
            "dev",
            &state,
        )
        .unwrap();
        assert_eq!(
            crate::response_body_json(&first)["items"][0]["create"]["status"],
            json!(201)
        );
        let second = route(
            "POST /_bulk HTTP/1.1",
            create_ndjson.as_bytes(),
            "dev",
            &state,
        )
        .unwrap();
        let second_body = crate::response_body_json(&second);
        assert_eq!(second_body["errors"], json!(true), "{second_body}");
        assert_eq!(second_body["items"][0]["create"]["status"], json!(409));

        // 3. Flush sharded namespace and verify all 21 docs & range/term query work.
        let flush = crate::handle_flush_with_ns("sharded-logs", "dev", b"{}", &state);
        assert!(flush.starts_with("HTTP/1.1 200"), "{flush}");
        let search = route(
            "POST /sharded-logs/_search HTTP/1.1",
            br#"{"size":0,"query":{"bool":{"filter":[{"term":{"status":200}},{"range":{"@timestamp":{"gte":"2026-12-01T00:00:00Z","lte":"2026-12-01T00:00:19Z"}}}]}}}"#,
            "dev",
            &state,
        )
        .unwrap();
        assert!(search.starts_with("HTTP/1.1 200 OK"), "{search}");
        assert_eq!(
            crate::response_body_json(&search)["hits"]["total"]["value"],
            json!(20)
        );
    }

    #[test]
    fn grafana_discovery_msearch_lucene_and_nested_aggs_end_to_end() {
        let state = crate::tests::test_state();
        // Ingest realistic schemaless logs into `app-logs` and a second index `secret-logs`.
        let ndjson = concat!(
            "{\"index\":{\"_index\":\"app-logs\",\"_id\":\"1\"}}\n",
            "{\"@timestamp\":\"2026-12-01T10:00:10.000Z\",\"service\":\"api\",\"level\":\"error\",\"status\":500,\"latency_ms\":400,\"message\":\"db connection timeout\",\"trace_id\":\"t1\"}\n",
            "{\"index\":{\"_index\":\"app-logs\",\"_id\":\"2\"}}\n",
            "{\"@timestamp\":\"2026-12-01T10:00:40.000Z\",\"service\":\"api\",\"level\":\"error\",\"status\":503,\"latency_ms\":600,\"message\":\"upstream unavailable\",\"trace_id\":\"t2\"}\n",
            "{\"index\":{\"_index\":\"app-logs\",\"_id\":\"3\"}}\n",
            "{\"@timestamp\":\"2026-12-01T10:00:50.000Z\",\"service\":\"web\",\"level\":\"info\",\"status\":200,\"latency_ms\":20,\"message\":\"ok request\"}\n",
            "{\"index\":{\"_index\":\"app-logs\",\"_id\":\"4\"}}\n",
            "{\"@timestamp\":\"2026-12-01T10:01:15.000Z\",\"service\":\"web\",\"level\":\"warn\",\"status\":429,\"latency_ms\":100,\"message\":\"rate limited\",\"trace_id\":\"t3\"}\n",
            "{\"index\":{\"_index\":\"app-logs\",\"_id\":\"5\"}}\n",
            "{\"@timestamp\":\"2026-12-01T10:01:45.000Z\",\"service\":\"api\",\"level\":\"info\",\"status\":200,\"latency_ms\":30,\"message\":\"ok health\"}\n",
            "{\"index\":{\"_index\":\"secret-logs\",\"_id\":\"s1\"}}\n",
            "{\"@timestamp\":\"2026-12-01T10:00:10.000Z\",\"service\":\"vault\",\"level\":\"info\",\"status\":200,\"message\":\"classified\"}\n",
        );
        let bulk = route(
            "POST /_bulk?refresh=true HTTP/1.1",
            ndjson.as_bytes(),
            "dev",
            &state,
        )
        .unwrap();
        assert!(bulk.starts_with("HTTP/1.1 200 OK"), "{bulk}");
        assert_eq!(crate::response_body_json(&bulk)["errors"], json!(false));

        // 1. Inferred `_mapping` & `_mappings` expose `@timestamp` as `date` even without explicit schema.
        let mapping_resp = route("GET /app-logs/_mapping HTTP/1.1", b"", "dev", &state).unwrap();
        assert!(
            mapping_resp.starts_with("HTTP/1.1 200 OK"),
            "{mapping_resp}"
        );
        let props = &crate::response_body_json(&mapping_resp)["app-logs"]["mappings"]["properties"];
        assert_eq!(props["@timestamp"]["type"], json!("date"), "{props}");
        assert_eq!(props["status"]["type"], json!("double"), "{props}");
        assert_eq!(props["latency_ms"]["type"], json!("double"), "{props}");
        assert!(props.get("service").is_some(), "{props}");

        // 2. `_field_caps` filters by glob pattern and reports searchable/aggregatable flags.
        let caps_resp = route(
            "GET /app-logs/_field_caps?fields=@timestamp,lat*,service HTTP/1.1",
            b"",
            "dev",
            &state,
        )
        .unwrap();
        assert!(caps_resp.starts_with("HTTP/1.1 200 OK"), "{caps_resp}");
        let caps = crate::response_body_json(&caps_resp);
        assert_eq!(caps["indices"], json!(["app-logs"]));
        assert_eq!(
            caps["fields"]["@timestamp"]["date"]["aggregatable"],
            json!(true)
        );
        assert_eq!(
            caps["fields"]["latency_ms"]["double"]["aggregatable"],
            json!(true)
        );
        assert!(caps["fields"].get("status").is_none());

        // 3. `_cat/indices` returns JSON array and aligned plain text.
        let cat_json = route("GET /_cat/indices?format=json HTTP/1.1", b"", "dev", &state).unwrap();
        assert!(cat_json.starts_with("HTTP/1.1 200 OK"), "{cat_json}");
        let rows = crate::response_body_json(&cat_json);
        let arr = rows.as_array().unwrap();
        let app_row = arr.iter().find(|r| r["index"] == "app-logs").unwrap();
        assert_eq!(app_row["docs.count"], json!("5"));
        let cat_text = route("GET /_cat/indices?v HTTP/1.1", b"", "dev", &state).unwrap();
        assert!(cat_text.contains("content-type: text/plain"), "{cat_text}");
        assert!(cat_text.contains("app-logs"), "{cat_text}");

        // 4. Grafana cluster-level `POST /_msearch` combining:
        //    - Panel 1: Logs panel (`epoch_millis` range + Lucene `query_string` + `adjust_pure_negative` + `docvalue_fields`)
        //    - Panel 2: Logs Volume (`date_histogram` with legacy `interval: "1m"` -> nested `terms` on `level` -> nested `avg` on `latency_ms`)
        //    - Panel 3: Metrics (`stats`, `extended_stats`, `cardinality`, `filters`, `terms` with `missing`/`min_doc_count`/`order`, `date_histogram` -> `top_hits`)
        let t_start = kosha_core::datetime::parse_epoch_millis("2026-12-01T10:00:00.000Z").unwrap();
        let t_end = kosha_core::datetime::parse_epoch_millis("2026-12-01T10:02:00.000Z").unwrap();
        let q1 = json!({
            "size": 10,
            "query": {
                "bool": {
                    "adjust_pure_negative": true,
                    "filter": [
                        {"range": {"@timestamp": {"gte": t_start, "lte": t_end, "format": "epoch_millis"}}},
                        {"query_string": {"analyze_wildcard": true, "query": "level:error AND status:[500 TO 599]"}}
                    ]
                }
            },
            "docvalue_fields": [{"field": "@timestamp", "format": "date_time"}],
            "sort": [{"@timestamp": {"order": "desc"}}]
        });
        let q2 = json!({
            "size": 0,
            "query": {
                "bool": {
                    "filter": [
                        {"range": {"@timestamp": {"gte": t_start, "lte": t_end, "format": "epoch_millis"}}},
                        {"query_string": {"analyze_wildcard": true, "query": "*"}}
                    ]
                }
            },
            "aggs": {
                "logs_volume": {
                    // Real Grafana sends `format: epoch_millis` on every
                    // date_histogram; it used to be a 400.
                    "date_histogram": {"field": "@timestamp", "interval": "1m", "min_doc_count": 1, "format": "epoch_millis"},
                    "aggs": {
                        "by_level": {
                            "terms": {"field": "level", "size": 10},
                            "aggs": {
                                "avg_lat": {"avg": {"field": "latency_ms"}}
                            }
                        },
                        "sample": {
                            "top_hits": {"size": 1, "sort": [{"latency_ms": {"order": "desc"}}]}
                        }
                    }
                }
            }
        });
        let q3 = json!({
            "size": 0,
            "aggs": {
                "lat_stats": {"stats": {"field": "latency_ms"}},
                "lat_ext": {"extended_stats": {"field": "latency_ms", "sigma": 2.0}},
                "uniq_svc": {"cardinality": {"field": "service"}},
                "by_sev": {
                    "filters": {
                        "other_bucket": true,
                        "other_bucket_key": "other",
                        "filters": {
                            "errors": {"query_string": {"query": "level:error"}},
                            "slow": {"range": {"latency_ms": {"gte": 100}}}
                        }
                    }
                },
                "by_svc": {
                    "terms": {
                        "field": "service",
                        "size": 10,
                        "min_doc_count": 2,
                        "order": {"avg_lat": "desc"}
                    },
                    "aggs": {
                        "avg_lat": {"avg": {"field": "latency_ms"}}
                    }
                },
                "traces": {
                    "terms": {"field": "trace_id", "missing": "no-trace", "size": 10}
                }
            }
        });
        // Panel 4: what people type in Grafana's search bar, a field clause
        // next to a bare word (used to fail: `contains_tokens` with field "").
        let q4 = json!({
            "size": 10,
            "query": {"bool": {"filter": [
                {"range": {"@timestamp": {"gte": t_start, "lte": t_end, "format": "epoch_millis"}}},
                {"query_string": {"analyze_wildcard": true, "query": "service:api AND timeout"}}
            ]}}
        });
        let msearch_body = format!(
            "{{\"index\":\"app-logs\",\"ignore_unavailable\":true,\"search_type\":\"query_then_fetch\"}}\n{q1}\n\
             {{\"index\":\"app-logs\"}}\n{q2}\n\
             {{\"index\":\"app-logs\"}}\n{q3}\n\
             {{\"index\":\"app-logs\"}}\n{q4}\n"
        );
        let ms_resp = route(
            "POST /_msearch HTTP/1.1",
            msearch_body.as_bytes(),
            "dev",
            &state,
        )
        .unwrap();
        assert!(ms_resp.starts_with("HTTP/1.1 200 OK"), "{ms_resp}");
        let ms = crate::response_body_json(&ms_resp);
        let responses = ms["responses"].as_array().unwrap();
        assert_eq!(responses.len(), 4, "{ms}");

        // Panel 1 assertions: only the two 5xx error logs match, newest first.
        assert_eq!(responses[0]["status"], json!(200), "{}", responses[0]);
        let hits = responses[0]["hits"]["hits"].as_array().unwrap();
        assert_eq!(hits.len(), 2, "{}", responses[0]);
        assert_eq!(hits[0]["_id"], json!("2"));
        assert_eq!(hits[1]["_id"], json!("1"));

        // Panel 4 assertions: `service:api AND timeout` -> only doc 1
        // ("db connection timeout").
        assert_eq!(responses[3]["status"], json!(200), "{}", responses[3]);
        let hits4 = responses[3]["hits"]["hits"].as_array().unwrap();
        assert_eq!(hits4.len(), 1, "{}", responses[3]);
        assert_eq!(hits4[0]["_id"], json!("1"));

        // Panel 2 assertions: 2 one-minute buckets, nested `by_level` + `avg_lat`, plus `top_hits` sample.
        assert_eq!(responses[1]["status"], json!(200), "{}", responses[1]);
        let vol_buckets = responses[1]["aggregations"]["logs_volume"]["buckets"]
            .as_array()
            .unwrap();
        assert_eq!(vol_buckets.len(), 2, "{}", responses[1]);
        assert_eq!(vol_buckets[0]["doc_count"], json!(3));
        // `format: epoch_millis`: key_as_string is the key in milliseconds.
        for b in vol_buckets {
            assert_eq!(
                b["key_as_string"],
                json!(b["key"].as_i64().unwrap().to_string()),
                "{b}"
            );
        }
        assert_eq!(vol_buckets[1]["doc_count"], json!(2));
        let min0_levels = vol_buckets[0]["by_level"]["buckets"].as_array().unwrap();
        let err_bucket = min0_levels.iter().find(|b| b["key"] == "error").unwrap();
        assert_eq!(err_bucket["doc_count"], json!(2));
        assert_eq!(err_bucket["avg_lat"]["value"], json!(500.0));
        // `top_hits` under `date_histogram` picked doc 2 (latency 600) in minute 0 and doc 4 (latency 100) in minute 1.
        assert_eq!(
            vol_buckets[0]["sample"]["hits"]["hits"][0]["_id"],
            json!("2"),
            "{}",
            vol_buckets[0]
        );
        assert_eq!(
            vol_buckets[1]["sample"]["hits"]["hits"][0]["_id"],
            json!("4"),
            "{}",
            vol_buckets[1]
        );

        // Panel 3 assertions: stats, extended_stats, cardinality, filters, terms(order/min_doc_count/missing).
        assert_eq!(responses[2]["status"], json!(200), "{}", responses[2]);
        let aggs = &responses[2]["aggregations"];
        assert_eq!(aggs["lat_stats"]["count"], json!(5));
        assert_eq!(aggs["lat_stats"]["min"], json!(20.0));
        assert_eq!(aggs["lat_stats"]["max"], json!(600.0));
        assert_eq!(aggs["lat_stats"]["sum"], json!(1150.0));
        assert_eq!(aggs["lat_stats"]["avg"], json!(230.0));
        assert_eq!(aggs["lat_ext"]["count"], json!(5));
        assert!(aggs["lat_ext"]["std_deviation"].as_f64().unwrap() > 200.0);
        assert!(aggs["lat_ext"]["std_deviation_bounds"]["upper"].is_number());
        assert_eq!(aggs["uniq_svc"]["value"], json!(2));
        assert_eq!(aggs["by_sev"]["buckets"]["errors"]["doc_count"], json!(2));
        assert_eq!(aggs["by_sev"]["buckets"]["slow"]["doc_count"], json!(3));
        assert_eq!(aggs["by_sev"]["buckets"]["other"]["doc_count"], json!(2));
        // `by_svc` ordered by `avg_lat desc`: api (avg 343.33) before web (avg 60).
        let svc_buckets = aggs["by_svc"]["buckets"].as_array().unwrap();
        assert_eq!(svc_buckets[0]["key"], json!("api"));
        assert_eq!(svc_buckets[1]["key"], json!("web"));
        // `traces` fills missing `trace_id` (docs 3 & 5) into `"no-trace"` bucket.
        let trace_buckets = aggs["traces"]["buckets"].as_array().unwrap();
        let missing_bucket = trace_buckets
            .iter()
            .find(|b| b["key"] == "no-trace")
            .unwrap();
        assert_eq!(missing_bucket["doc_count"], json!(2));

        // 5. Namespace-restricted key cannot access `secret-logs` through `/_msearch`, `/_mapping`, `/_field_caps`, or `/_cat/indices`.
        let restricted = crate::auth::Principal {
            tenant: "dev".into(),
            scopes: kosha_control::Scopes::of(&[kosha_control::Scope::Read]),
            namespaces: Some(vec!["app-logs".into()].into()),
            expires_at: None,
            key_id: Some("k-grafana".into()),
            mandatory_filter: None,
            mandatory_filter_json: None,
            excluded_fields: None,
        };
        crate::authz::with_principal(Some(restricted), || {
            let m = crate::response_body_json(
                &route("GET /_mapping HTTP/1.1", b"", "dev", &state).unwrap(),
            );
            assert!(m.get("app-logs").is_some());
            assert!(m.get("secret-logs").is_none());

            let c = crate::response_body_json(
                &route("GET /_cat/indices?format=json HTTP/1.1", b"", "dev", &state).unwrap(),
            );
            assert_eq!(c.as_array().unwrap().len(), 1);
            assert_eq!(c[0]["index"], json!("app-logs"));

            let fc = crate::response_body_json(
                &route("GET /_field_caps?fields=* HTTP/1.1", b"", "dev", &state).unwrap(),
            );
            assert_eq!(fc["indices"], json!(["app-logs"]));

            let forbidden = crate::response_body_json(
                &route(
                    "POST /_msearch HTTP/1.1",
                    b"{\"index\":\"secret-logs\"}\n{}\n",
                    "dev",
                    &state,
                )
                .unwrap(),
            );
            assert_eq!(forbidden["responses"][0]["status"], json!(403));
        });
    }

    #[test]
    fn index_pattern_search_aliases_pruning_and_tenant_isolation() {
        let state = crate::tests::test_state();
        // Ingest across three namespaces in tenant `dev`.
        let dev_bulk = concat!(
            "{\"index\":{\"_index\":\"logs-2026-01\",\"_id\":\"j1\"}}\n",
            "{\"@timestamp\":\"2026-01-15T10:00:00.000Z\",\"service\":\"api\",\"env\":\"jan\",\"latency_ms\":100,\"message\":\"jan ok\"}\n",
            "{\"index\":{\"_index\":\"logs-2026-01\",\"_id\":\"j2\"}}\n",
            "{\"@timestamp\":\"2026-01-20T10:00:00.000Z\",\"service\":\"web\",\"env\":\"jan\",\"latency_ms\":200,\"message\":\"jan slow\"}\n",
            "{\"index\":{\"_index\":\"logs-2026-02\",\"_id\":\"f1\"}}\n",
            "{\"@timestamp\":\"2026-02-10T10:00:00.000Z\",\"service\":\"api\",\"env\":\"feb\",\"latency_ms\":300,\"message\":\"feb ok\"}\n",
            "{\"index\":{\"_index\":\"logs-2026-02\",\"_id\":\"f2\"}}\n",
            "{\"@timestamp\":\"2026-02-15T10:00:00.000Z\",\"service\":\"worker\",\"env\":\"feb\",\"latency_ms\":400,\"message\":\"feb err\"}\n",
            "{\"index\":{\"_index\":\"logs-debug\",\"_id\":\"d1\"}}\n",
            "{\"@timestamp\":\"2026-02-16T10:00:00.000Z\",\"service\":\"debug\",\"env\":\"dbg\",\"latency_ms\":50,\"message\":\"debug noise\"}\n",
        );
        let b1 = route(
            "POST /_bulk?refresh=true HTTP/1.1",
            dev_bulk.as_bytes(),
            "dev",
            &state,
        )
        .unwrap();
        assert!(b1.starts_with("HTTP/1.1 200 OK"), "{b1}");

        // Ingest into a SECOND tenant `other` with overlapping index name `logs-2026-01`.
        let other_bulk = concat!(
            "{\"index\":{\"_index\":\"logs-2026-01\",\"_id\":\"foreign-1\"}}\n",
            "{\"@timestamp\":\"2026-02-20T10:00:00.000Z\",\"service\":\"secret\",\"env\":\"other\",\"latency_ms\":9999,\"message\":\"foreign tenant secret\"}\n",
        );
        let b2 = route(
            "POST /_bulk?refresh=true HTTP/1.1",
            other_bulk.as_bytes(),
            "other",
            &state,
        )
        .unwrap();
        assert!(b2.starts_with("HTTP/1.1 200 OK"), "{b2}");

        // 1. Glob + exclusion (`logs-*,-logs-debug`), global sort, pagination, `_index` tagging,
        //    and lossless cross-namespace aggregation merging (stats, percentiles, cardinality, terms).
        let search_body = json!({
            "from": 1,
            "size": 2,
            "sort": [{"@timestamp": {"order": "desc"}}],
            "aggs": {
                "lat_stats": {"stats": {"field": "latency_ms"}},
                "lat_pct": {"percentiles": {"field": "latency_ms", "percents": [50.0, 99.0]}},
                "uniq_svc": {"cardinality": {"field": "service"}},
                "by_svc": {"terms": {"field": "service", "size": 10}}
            }
        });
        let resp = route(
            "POST /logs-*,-logs-debug/_search HTTP/1.1",
            search_body.to_string().as_bytes(),
            "dev",
            &state,
        )
        .unwrap();
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");
        let body = crate::response_body_json(&resp);
        assert_eq!(body["hits"]["total"]["value"], json!(4), "{body}");
        // Global order desc: f2 (Feb 15), f1 (Feb 10), j2 (Jan 20), j1 (Jan 15) -> from=1, size=2 => [f1, j2].
        let hits = body["hits"]["hits"].as_array().unwrap();
        assert_eq!(hits.len(), 2, "{body}");
        assert_eq!(hits[0]["_id"], json!("f1"));
        assert_eq!(hits[0]["_index"], json!("logs-2026-02"));
        assert_eq!(hits[1]["_id"], json!("j2"));
        assert_eq!(hits[1]["_index"], json!("logs-2026-01"));
        // Merged stats over {100, 200, 300, 400}: count=4, sum=1000, avg=250.
        assert_eq!(body["aggregations"]["lat_stats"]["count"], json!(4));
        assert_eq!(body["aggregations"]["lat_stats"]["sum"], json!(1000.0));
        assert_eq!(body["aggregations"]["lat_stats"]["avg"], json!(250.0));
        assert!(body["aggregations"]["lat_pct"]["values"]["50.0"].is_number());
        // Cardinality across namespaces: {api, web, worker} = 3 (`api` appears in both Jan & Feb, counted once!).
        assert_eq!(body["aggregations"]["uniq_svc"]["value"], json!(3));
        let svc_buckets = body["aggregations"]["by_svc"]["buckets"]
            .as_array()
            .unwrap();
        let api_bucket = svc_buckets.iter().find(|b| b["key"] == "api").unwrap();
        assert_eq!(api_bucket["doc_count"], json!(2));

        // 2. Whole-namespace pruning: filtering `env: "feb"` skips `logs-2026-01` & `logs-debug` via footer blooms.
        let pruned_resp = route(
            "POST /logs-*/_search HTTP/1.1",
            json!({"query": {"term": {"env": "feb"}}})
                .to_string()
                .as_bytes(),
            "dev",
            &state,
        )
        .unwrap();
        let pruned = crate::response_body_json(&pruned_resp);
        assert_eq!(pruned["hits"]["total"]["value"], json!(2), "{pruned}");
        assert!(
            pruned["_shards"]["skipped"].as_u64().unwrap() >= 2,
            "expected non-matching namespaces to be pruned: {pruned}"
        );

        // 3. `_count`, `_mapping`, `_field_caps`, `_cat/indices`, `_msearch` with patterns, and empty pattern 200.
        let cnt = crate::response_body_json(
            &route(
                "POST /logs-*,-logs-debug/_count HTTP/1.1",
                b"{}",
                "dev",
                &state,
            )
            .unwrap(),
        );
        assert_eq!(cnt["count"], json!(4));
        let empty_pat = route("POST /no-such-*/_search HTTP/1.1", b"{}", "dev", &state).unwrap();
        assert!(empty_pat.starts_with("HTTP/1.1 200 OK"), "{empty_pat}");
        assert_eq!(
            crate::response_body_json(&empty_pat)["hits"]["total"]["value"],
            json!(0)
        );
        let pat_map = crate::response_body_json(
            &route("GET /logs-2026-*/_mapping HTTP/1.1", b"", "dev", &state).unwrap(),
        );
        assert!(pat_map.get("logs-2026-01").is_some());
        assert!(pat_map.get("logs-2026-02").is_some());
        assert!(pat_map.get("logs-debug").is_none());
        let ms = crate::response_body_json(
            &route(
                "POST /_msearch HTTP/1.1",
                b"{\"index\":\"logs-*,-logs-debug\"}\n{\"size\":0}\n{\"index\":[\"logs-2026-01\",\"logs-debug\"]}\n{\"size\":0}\n",
                "dev",
                &state,
            )
            .unwrap(),
        );
        assert_eq!(ms["responses"][0]["hits"]["total"]["value"], json!(4));
        assert_eq!(ms["responses"][1]["hits"]["total"]["value"], json!(3));

        // 4. Namespace Aliases lifecycle: POST /_aliases, GET /_aliases, HEAD, search via alias, atomic swap, DELETE.
        let add_alias = route(
            "POST /_aliases HTTP/1.1",
            json!({
                "actions": [
                    {"add": {"index": "logs-2026-01", "alias": "logs-prod"}},
                    {"add": {"index": "logs-2026-02", "alias": "logs-prod"}}
                ]
            })
            .to_string()
            .as_bytes(),
            "dev",
            &state,
        )
        .unwrap();
        assert!(add_alias.starts_with("HTTP/1.1 200 OK"), "{add_alias}");
        assert!(route("HEAD /_alias/logs-prod HTTP/1.1", b"", "dev", &state)
            .unwrap()
            .starts_with("HTTP/1.1 200 OK"));
        assert!(
            route("HEAD /_alias/nonexistent HTTP/1.1", b"", "dev", &state)
                .unwrap()
                .starts_with("HTTP/1.1 404 Not Found")
        );
        let via_alias = crate::response_body_json(
            &route("POST /logs-prod/_search HTTP/1.1", b"{}", "dev", &state).unwrap(),
        );
        assert_eq!(via_alias["hits"]["total"]["value"], json!(4));
        // Atomic swap: move `logs-prod` off `logs-2026-01` onto `logs-debug`.
        let swap = route(
            "POST /_aliases HTTP/1.1",
            json!({
                "actions": [
                    {"remove": {"index": "logs-2026-01", "alias": "logs-prod"}},
                    {"add": {"index": "logs-debug", "alias": "logs-prod"}}
                ]
            })
            .to_string()
            .as_bytes(),
            "dev",
            &state,
        )
        .unwrap();
        assert!(swap.starts_with("HTTP/1.1 200 OK"), "{swap}");
        let after_swap = crate::response_body_json(
            &route("POST /logs-prod/_search HTTP/1.1", b"{}", "dev", &state).unwrap(),
        );
        assert_eq!(after_swap["hits"]["total"]["value"], json!(3));
        // Delete alias from `logs-debug`.
        let del = route(
            "DELETE /logs-debug/_alias/logs-prod HTTP/1.1",
            b"",
            "dev",
            &state,
        )
        .unwrap();
        assert!(del.starts_with("HTTP/1.1 200 OK"), "{del}");
        let aliases_get = crate::response_body_json(
            &route("GET /_alias/logs-prod HTTP/1.1", b"", "dev", &state).unwrap(),
        );
        assert!(aliases_get.get("logs-2026-02").is_some());
        assert!(aliases_get.get("logs-debug").is_none());

        // 5. Tenant & Restricted-Key Isolation (#234-style):
        //    - Tenant `dev` searching `_all` or `*` NEVER sees `other/logs-2026-01`.
        let all_dev = crate::response_body_json(
            &route("POST /_all/_search HTTP/1.1", b"{}", "dev", &state).unwrap(),
        );
        assert_eq!(all_dev["hits"]["total"]["value"], json!(5));
        assert!(all_dev["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .all(|h| h["_id"] != "foreign-1"));
        // Re-add `logs-2026-01` to `logs-prod` so `logs-prod` spans {logs-2026-01, logs-2026-02}.
        assert!(route(
            "PUT /logs-2026-01/_alias/logs-prod HTTP/1.1",
            b"",
            "dev",
            &state,
        )
        .unwrap()
        .starts_with("HTTP/1.1 200 OK"));
        // Restricted key allowed ONLY `logs-2026-01`: searching `logs-*`, `_all`, AND alias `logs-prod`
        // sees ONLY `logs-2026-01` (2 docs) and NEVER sees `logs-2026-02` or `logs-debug`!
        let restricted = crate::auth::Principal {
            tenant: "dev".into(),
            scopes: kosha_control::Scopes::of(&[
                kosha_control::Scope::Read,
                kosha_control::Scope::Admin,
            ]),
            namespaces: Some(vec!["logs-2026-01".into()].into()),
            expires_at: None,
            key_id: Some("k-jan-only".into()),
            mandatory_filter: None,
            mandatory_filter_json: None,
            excluded_fields: None,
        };
        crate::authz::with_principal(Some(restricted), || {
            for path in [
                "POST /logs-*/_search HTTP/1.1",
                "POST /_all/_search HTTP/1.1",
                "POST /logs-prod/_search HTTP/1.1",
            ] {
                let r = crate::response_body_json(&route(path, b"{}", "dev", &state).unwrap());
                assert_eq!(r["hits"]["total"]["value"], json!(2), "{path}: {r}");
                for hit in r["hits"]["hits"].as_array().unwrap() {
                    assert_eq!(hit["_index"], json!("logs-2026-01"), "{path}: {hit}");
                }
            }
            // Restricted admin key cannot attach an alias to forbidden namespace `logs-2026-02`.
            let denied = route(
                "POST /_aliases HTTP/1.1",
                json!({"actions": [{"add": {"index": "logs-2026-02", "alias": "sneaky"}}]})
                    .to_string()
                    .as_bytes(),
                "dev",
                &state,
            )
            .unwrap();
            assert!(denied.starts_with("HTTP/1.1 403 Forbidden"), "{denied}");
        });
    }
}
