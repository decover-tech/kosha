//! OpenSearch-shaped routes (#722): `/opensearch/{index}/_search`,
//! `_count` and `_msearch`, answered by translating the OpenSearch request
//! with `kosha_opensearch` and running it as the native `/v1` search. A
//! stock OpenSearch client reaches them with `url_prefix="opensearch"`.

use serde_json::{json, Map, Value};

use crate::AppState;
use crate::{handle_search_post_with_ns, response_body_json};
use kosha_opensearch::mapping::{mapping_rules, rewrite_fields};
use kosha_opensearch::search::{translate_search, Context, TopHits};
use kosha_opensearch::{response::build_search_response, Unsupported};

/// Path prefix of the OpenSearch-shaped API.
pub(crate) const PREFIX: &str = "/opensearch";

/// The routes this module serves, for `authz`'s dispatch tests.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const ROUTES: [(&str, &str); 25] = [
    ("GET", "/opensearch"),
    ("GET", "/opensearch/docs/_search"),
    ("POST", "/opensearch/docs/_search"),
    ("GET", "/opensearch/docs/_count"),
    ("POST", "/opensearch/docs/_count"),
    ("POST", "/opensearch/docs/_msearch"),
    ("GET", "/opensearch/docs/_msearch"),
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
    /// `POST /_search/scroll[/{id}]`.
    Scroll,
    /// `DELETE /_search/scroll[/{id}]`.
    ClearScroll,
    /// `POST /{index}/_search/point_in_time`.
    CreatePit,
    /// `DELETE /_search/point_in_time[/_all]`.
    DeletePit,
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
        )
    }
}

/// `(op, index)` of an OpenSearch-shaped request; `None` for any other.
/// `index` is empty for the cluster-level forms (`/_bulk`, `/_mget`, ...).
pub(crate) fn parse(method: &str, path: &str) -> Option<(Op, String)> {
    parse_full(method, path).map(|(op, index, _)| (op, index))
}

/// [`parse`], plus the document id of the `_doc`, `_create` and `_update`
/// forms.
pub(crate) fn parse_full(method: &str, path: &str) -> Option<(Op, String, Option<String>)> {
    let bare = path.split('?').next().unwrap_or(path);
    let rest = bare.strip_prefix(PREFIX)?;
    if rest.is_empty() || rest == "/" {
        return (method == "GET").then(|| (Op::Info, String::new(), None));
    }
    let parts: Vec<&str> = rest.strip_prefix('/')?.split('/').collect();
    if let ["_tasks", id] = parts.as_slice() {
        return (method == "GET" && !id.is_empty())
            .then(|| (Op::Task, String::new(), Some(crate::path_decode(id))));
    }
    let root = |op| Some((op, String::new(), None));
    match (method, parts.as_slice()) {
        // A search in a point in time names no index.
        ("GET" | "POST", ["_search"]) => return root(Op::Search),
        ("GET" | "POST", ["_search", "scroll"]) => return root(Op::Scroll),
        ("DELETE", ["_search", "scroll"]) => return root(Op::ClearScroll),
        ("GET" | "POST" | "DELETE", ["_search", "scroll", id]) if !id.is_empty() => {
            let op = if method == "DELETE" {
                Op::ClearScroll
            } else {
                Op::Scroll
            };
            return Some((op, String::new(), Some(crate::path_decode(id))));
        }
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
    if index.starts_with('_') || index.contains(['*', ',']) || (index.is_empty() && parts.len() > 1)
    {
        return None;
    }
    let root = index.is_empty();
    let op = match (method, action, id.is_some()) {
        ("GET" | "POST", "_search", false) if !root => Op::Search,
        ("GET" | "POST", "_count", false) if !root => Op::Count,
        ("GET" | "POST", "_msearch", false) if !root => Op::Msearch,
        ("POST", "_doc", false) if !root => Op::IndexDoc,
        ("PUT" | "POST", "_doc", true) => Op::IndexDoc,
        ("GET", "_doc", true) => Op::GetDoc,
        ("DELETE", "_doc", true) => Op::DeleteDoc,
        ("PUT" | "POST", "_create", true) => Op::Create,
        ("POST", "_update", true) => Op::Update,
        ("GET" | "POST", "_mget", false) => Op::Mget,
        ("PUT" | "POST", "_bulk", false) => Op::Bulk,
        ("GET" | "POST", "_refresh", false) => Op::Refresh,
        ("HEAD", "_doc", true) => Op::DocExists,
        ("PUT", "", false) if !root => Op::CreateIndex,
        ("HEAD", "", false) if !root => Op::IndexExists,
        ("GET", "", false) if !root => Op::GetIndex,
        ("DELETE", "", false) if !root => Op::DeleteIndex,
        ("GET", "_mapping", false) if !root => Op::GetMapping,
        ("PUT" | "POST", "_mapping", false) if !root => Op::PutMapping,
        ("GET", "_settings", false) if !root => Op::GetSettings,
        ("PUT", "_settings", false) if !root => Op::PutSettings,
        ("GET" | "POST", "_flush", false) => Op::Flush,
        ("POST", "_close", false) if !root => Op::Close,
        ("POST", "_open", false) if !root => Op::Open,
        ("POST", "_update_by_query", false) if !root => Op::UpdateByQuery,
        ("POST", "_delete_by_query", false) if !root => Op::DeleteByQuery,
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
        Op::Bulk => done(docs::bulk(&index, body, &params, tenant, state)),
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
    })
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
    let text = body.to_string();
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
        "HTTP/1.1 {status} {reason}\r\ncontent-length: {}\r\ncontent-type: application/json\r\n\r\n{text}",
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
        429 => "rejected_execution_exception",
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
pub(crate) fn search_with(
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
            Some((parent, field)) => {
                let keys: Vec<Value> = response["aggregations"][parent]["buckets"]
                    .as_array()
                    .map(|b| b.iter().map(|b| b["key"].clone()).collect())
                    .unwrap_or_default();
                for (i, key) in keys.into_iter().enumerate() {
                    let term = json!({"term": {field.clone(): key}});
                    let hits =
                        one_top_hits(index, base, &th.spec, Some(term), matching, tenant, state)?;
                    response["aggregations"][parent]["buckets"][i][&th.name] = hits;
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
fn msearch(index: &str, body: &[u8], tenant: &str, state: &AppState) -> Value {
    let started = std::time::Instant::now();
    let text = String::from_utf8_lossy(body);
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    let mut responses = Vec::new();
    for pair in lines.chunks(2) {
        let item = (|| -> Result<Value, OsError> {
            let header = body_json(pair[0].as_bytes())?;
            let search_body = body_json(pair.get(1).copied().unwrap_or("{}").as_bytes())?;
            let target = match header.get("index") {
                None => index.to_string(),
                Some(Value::String(i)) if i == index => i.clone(),
                Some(other) => {
                    return Err(bad_request(format!(
                        "_msearch on /{index} cannot search index {other}"
                    )))
                }
            };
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
        assert_eq!(
            parse_full("DELETE", "/opensearch/_search/scroll/abc"),
            Some((Op::ClearScroll, String::new(), Some("abc".into())))
        );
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
        assert_eq!(parse("POST", "/opensearch/a*/_search"), None);
        assert_eq!(parse("POST", "/opensearch/_all/_search"), None);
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
}
