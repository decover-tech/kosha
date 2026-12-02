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
pub(crate) const ROUTES: [(&str, &str); 7] = [
    ("GET", "/opensearch"),
    ("GET", "/opensearch/docs/_search"),
    ("POST", "/opensearch/docs/_search"),
    ("GET", "/opensearch/docs/_count"),
    ("POST", "/opensearch/docs/_count"),
    ("POST", "/opensearch/docs/_msearch"),
    ("GET", "/opensearch/docs/_msearch"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Info,
    Search,
    Count,
    Msearch,
}

/// `(op, index)` of an OpenSearch-shaped request; `None` for any other.
pub(crate) fn parse(method: &str, path: &str) -> Option<(Op, String)> {
    let bare = path.split('?').next().unwrap_or(path);
    let rest = bare.strip_prefix(PREFIX)?;
    if rest.is_empty() || rest == "/" {
        return (method == "GET").then(|| (Op::Info, String::new()));
    }
    let (index, action) = rest.strip_prefix('/')?.split_once('/')?;
    if index.is_empty() || index.starts_with('_') || index.contains(['*', ',']) {
        return None;
    }
    let op = match (method, action) {
        ("GET" | "POST", "_search") => Op::Search,
        ("GET" | "POST", "_count") => Op::Count,
        ("GET" | "POST", "_msearch") => Op::Msearch,
        _ => return None,
    };
    Some((op, crate::path_decode(index)))
}

/// Answer an OpenSearch-shaped request; `None` when it is not one.
pub(crate) fn route(
    request_line: &str,
    body: &[u8],
    tenant: &str,
    state: &AppState,
) -> Option<String> {
    let (method, path) = crate::parse_method_and_path(request_line)?;
    let (op, index) = parse(method, path)?;
    let params = query_params(path);
    Some(match op {
        Op::Info => respond(200, &info()),
        Op::Search => match body_json(body) {
            Ok(b) => match search(&index, &b, &params, tenant, state) {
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
    })
}

/// An OpenSearch-shaped error: status, type and reason.
#[derive(Debug, Clone)]
pub(crate) struct OsError {
    status: u16,
    kind: &'static str,
    reason: String,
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

fn bad_request(reason: impl Into<String>) -> OsError {
    OsError {
        status: 400,
        kind: "parsing_exception",
        reason: reason.into(),
    }
}

fn error_json(e: &OsError) -> Value {
    let cause = json!({"type": e.kind, "reason": e.reason});
    json!({"error": {"root_cause": [cause.clone()], "type": e.kind, "reason": e.reason}, "status": e.status})
}

fn error_response(e: &OsError) -> String {
    respond(e.status, &error_json(e))
}

fn respond(status: u16, body: &Value) -> String {
    let text = body.to_string();
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        429 => "Too Many Requests",
        _ if status >= 500 => "Internal Server Error",
        _ => "Error",
    };
    format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-length: {}\r\ncontent-type: application/json\r\n\r\n{text}",
        text.len()
    )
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

fn body_json(body: &[u8]) -> Result<Map<String, Value>, OsError> {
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
fn query_params(path: &str) -> Map<String, Value> {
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
    let status: u16 = response
        .get(9..12)
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    let body = response_body_json(&response);
    if status == 200 {
        return Ok(body);
    }
    if status == 404 {
        return Ok(json!({"results": [], "total_hits": 0}));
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
        .unwrap_or_else(|| format!("search failed with status {status}"));
    let kind = match status {
        400 => "illegal_argument_exception",
        403 => "security_exception",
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

fn refuse_url_query(params: &Map<String, Value>) -> Result<(), OsError> {
    match UNREAD_URL_PARAMS.iter().find(|p| params.contains_key(**p)) {
        Some(p) => Err(Unsupported::new(format!("the URL parameter '{p}'")).into()),
        None => Ok(()),
    }
}

/// `body` with the index's mapping rules (keyword multi-fields,
/// `path_hierarchy` fields) applied, as `KoshaClient` applies them.
fn rewrite_for_mapping(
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
    let (request, mut context) = translate_search(body, params)?;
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
