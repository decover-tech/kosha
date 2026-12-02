//! OpenSearch-shaped scroll and point in time (#722).
//!
//! A scroll or PIT id carries its own cursor (index, request, last sort
//! values, keep-alive and expiry), so any pod answers it until it expires,
//! with nothing held server-side. Kosha has no snapshot to pin: each page
//! searches the live index, so writes made during a scroll show up in its
//! later pages, and clearing an id cannot revoke copies already handed out.
//! Pages are walked with `search_after` on the request's sort plus an `_id`
//! tiebreak, so no hit is skipped or repeated while the index is unchanged.

use std::time::{SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use base64::Engine;
use kosha_opensearch::search::extract_sort;
use kosha_opensearch::Unsupported;
use serde_json::{json, Map, Value};

use crate::opensearch_docs::check_index;
use crate::opensearch_routes::{search, OsError};
use crate::AppState;

type Done = Result<(u16, Value), OsError>;

/// OpenSearch's default `search.max_keep_alive`.
const MAX_KEEP_ALIVE_MS: u64 = 24 * 60 * 60 * 1000;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn illegal(reason: impl Into<String>) -> OsError {
    OsError {
        status: 400,
        kind: "illegal_argument_exception",
        reason: reason.into(),
    }
}

/// An OpenSearch time value (`30s`, `1m`, `1h`, `1d`, `500ms`, or bare
/// milliseconds) in milliseconds, at most a day.
pub(crate) fn keep_alive_ms(value: &Value) -> Result<u64, OsError> {
    let text = match value {
        Value::String(s) => s.trim().to_string(),
        Value::Number(n) => n.to_string(),
        _ => return Err(illegal(format!("failed to parse keep alive {value}"))),
    };
    let bad = || illegal(format!("failed to parse keep alive [{text}]"));
    let split = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (n, unit) = text.split_at(split);
    let n: u64 = n.parse().map_err(|_| bad())?;
    let unit_ms = match unit {
        "" | "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return Err(bad()),
    };
    let ms = n.checked_mul(unit_ms).ok_or_else(bad)?;
    if ms > MAX_KEEP_ALIVE_MS {
        return Err(illegal(format!(
            "Keep alive for request ({text}) is too large. It must be less than (1d)."
        )));
    }
    Ok(ms)
}

/// What a scroll or PIT id carries.
#[derive(Debug, PartialEq)]
struct Cursor {
    index: String,
    /// The search to repeat, `search_after` included (scroll only).
    body: Map<String, Value>,
    keep_alive_ms: u64,
    expires_ms: u64,
    /// Whether the caller asked for a sort, so hits show their `sort`.
    sorted: bool,
}

const SCROLL: &str = "scroll";
const PIT: &str = "pit";

impl Cursor {
    fn encode(&self, kind: &str) -> String {
        let v = json!({
            "v": 1,
            "k": kind,
            "i": self.index,
            "b": self.body,
            "t": self.keep_alive_ms,
            "e": self.expires_ms,
            "s": self.sorted,
        });
        B64.encode(v.to_string())
    }

    /// The cursor in `id`, refused when it is not a `kind` id or expired.
    fn decode(id: &str, kind: &str) -> Result<Self, OsError> {
        let v: Value = B64
            .decode(id.trim())
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .filter(|v: &Value| v["v"] == 1 && v["k"] == kind)
            .ok_or_else(|| illegal(format!("Cannot parse {kind} id")))?;
        let cursor = Cursor {
            index: v["i"].as_str().unwrap_or_default().to_string(),
            body: v["b"].as_object().cloned().unwrap_or_default(),
            keep_alive_ms: v["t"].as_u64().unwrap_or(0),
            expires_ms: v["e"].as_u64().unwrap_or(0),
            sorted: v["s"].as_bool().unwrap_or(false),
        };
        if cursor.expires_ms < now_ms() {
            return Err(OsError {
                status: 404,
                kind: "search_context_missing_exception",
                reason: format!("No search context found for id [{id}]"),
            });
        }
        Ok(cursor)
    }

    fn renewed(mut self, keep_alive: Option<&Value>) -> Result<Self, OsError> {
        if let Some(v) = keep_alive {
            self.keep_alive_ms = keep_alive_ms(v)?;
        }
        self.expires_ms = now_ms() + self.keep_alive_ms;
        Ok(self)
    }
}

/// `body`'s sort with an `_id` tiebreak (`[_score desc, _id asc]` when it
/// has none), and whether the caller gave a sort.
fn with_tiebreak(body: &mut Map<String, Value>) -> Result<bool, OsError> {
    let mut sort = extract_sort(body)?;
    let sorted = !sort.is_empty();
    if !sorted {
        sort.push(json!({"_score": {"order": "desc"}}));
    }
    if !sort
        .iter()
        .any(|s| s.as_object().is_some_and(|m| m.contains_key("_id")))
    {
        sort.push(json!({"_id": {"order": "asc"}}));
    }
    body.insert("sort".into(), json!(sort));
    Ok(sorted)
}

/// `POST /{index}/_search`, `POST /_search`: a plain search, the first
/// page of a scroll (`?scroll=`) or a search in a point in time (`pit`).
pub(crate) fn search_request(
    index: &str,
    body: Map<String, Value>,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    if body.contains_key("pit") {
        return pit_search(index, body, params, tenant, state);
    }
    if index.is_empty() {
        return Err(Unsupported::new("a search of every index").into());
    }
    match params.get("scroll") {
        Some(keep_alive) => open_scroll(index, body, params, keep_alive, tenant, state),
        None => search(index, &body, params, tenant, state),
    }
}

fn open_scroll(
    index: &str,
    mut body: Map<String, Value>,
    params: &Map<String, Value>,
    keep_alive: &Value,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    let keep_alive_ms = keep_alive_ms(keep_alive)?;
    for key in ["search_after", "collapse", "rerank", "min_score"] {
        if body.get(key).is_some_and(|v| !v.is_null()) {
            return Err(illegal(format!(
                "[{key}] cannot be used in a scroll context"
            )));
        }
    }
    let from = body.get("from").or_else(|| params.get("from"));
    if from.and_then(Value::as_u64).is_some_and(|f| f > 0) {
        return Err(illegal("using [from] is not allowed in a scroll context"));
    }
    let mut params = params.clone();
    params.remove("scroll");
    let sorted = with_tiebreak(&mut body)?;
    let response = search(index, &body, &params, tenant, state)?;
    // Aggregations come with the first page only.
    body.remove("aggs");
    body.remove("aggregations");
    for key in ["size", "track_total_hits", "_source"] {
        if let Some(v) = params.get(key).filter(|_| !body.contains_key(key)) {
            body.insert(key.into(), v.clone());
        }
    }
    let cursor = Cursor {
        index: index.to_string(),
        body,
        keep_alive_ms,
        expires_ms: now_ms() + keep_alive_ms,
        sorted,
    };
    Ok(scroll_page(cursor, response))
}

/// `response` with its `_scroll_id`, the cursor moved past its last hit.
fn scroll_page(mut cursor: Cursor, mut response: Value) -> Value {
    if let Some(hits) = response["hits"]["hits"].as_array_mut() {
        if let Some(after) = hits.last().and_then(|h| h.get("sort")) {
            cursor.body.insert("search_after".into(), after.clone());
        }
        if !cursor.sorted {
            for hit in hits.iter_mut().filter_map(Value::as_object_mut) {
                hit.remove("sort");
            }
        }
    }
    response["_scroll_id"] = json!(cursor.encode(SCROLL));
    response
}

/// The ids a scroll or PIT request names: in the body, the URL parameter
/// or the path, one or many.
fn ids(
    body: &Map<String, Value>,
    key: &str,
    params: &Map<String, Value>,
    path_id: &str,
) -> Vec<String> {
    let from_value = |v: &Value| -> Vec<String> {
        match v {
            Value::String(s) => s.split(',').map(String::from).collect(),
            Value::Array(a) => a
                .iter()
                .filter_map(Value::as_str)
                .map(String::from)
                .collect(),
            _ => Vec::new(),
        }
    };
    let mut out = body.get(key).map(from_value).unwrap_or_default();
    out.extend(params.get(key).map(from_value).unwrap_or_default());
    if !path_id.is_empty() {
        out.extend(path_id.split(',').map(String::from));
    }
    out.retain(|s| !s.trim().is_empty());
    out
}

/// `POST /_search/scroll`: the next page.
pub(crate) fn scroll(
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    path_id: &str,
    tenant: &str,
    state: &AppState,
) -> Done {
    let ids = ids(body, "scroll_id", params, path_id);
    let [id] = ids.as_slice() else {
        return Err(illegal("Validation Failed: 1: scrollId is missing;"));
    };
    let keep_alive = body.get("scroll").or_else(|| params.get("scroll"));
    let cursor = Cursor::decode(id, SCROLL)?.renewed(keep_alive)?;
    check_index(&cursor.index, tenant, state)?;
    let response = search(&cursor.index, &cursor.body, &Map::new(), tenant, state)?;
    Ok((200, scroll_page(cursor, response)))
}

/// `DELETE /_search/scroll`: nothing is held, so this only counts the
/// live ids it was given.
pub(crate) fn clear_scroll(
    body: &Map<String, Value>,
    params: &Map<String, Value>,
    path_id: &str,
) -> Done {
    let ids = ids(body, "scroll_id", params, path_id);
    let freed = ids
        .iter()
        .filter(|id| *id != "_all" && Cursor::decode(id, SCROLL).is_ok())
        .count();
    Ok((200, json!({"succeeded": true, "num_freed": freed})))
}

/// `POST /{index}/_search/point_in_time?keep_alive=`.
pub(crate) fn create_pit(
    index: &str,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Done {
    check_index(index, tenant, state)?;
    let keep_alive = params
        .get("keep_alive")
        .ok_or_else(|| illegal("Validation Failed: 1: keep alive not specified;"))?;
    let keep_alive_ms = keep_alive_ms(keep_alive)?;
    if crate::opensearch_indices::exists(index, tenant, state) == 404 {
        return Err(OsError {
            status: 404,
            kind: "index_not_found_exception",
            reason: format!("no such index [{index}]"),
        });
    }
    let now = now_ms();
    let cursor = Cursor {
        index: index.to_string(),
        body: Map::new(),
        keep_alive_ms,
        expires_ms: now + keep_alive_ms,
        sorted: false,
    };
    Ok((
        200,
        json!({
            "pit_id": cursor.encode(PIT),
            "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
            "creation_time": now,
        }),
    ))
}

fn pit_search(
    index: &str,
    mut body: Map<String, Value>,
    params: &Map<String, Value>,
    tenant: &str,
    state: &AppState,
) -> Result<Value, OsError> {
    if !index.is_empty() {
        return Err(illegal(
            "[indices] cannot be used with point in time. Do not specify any index with point in time.",
        ));
    }
    if params.contains_key("scroll") {
        return Err(illegal(
            "using [point in time] is not allowed in a scroll context",
        ));
    }
    if body.get("min_score").is_some_and(|v| !v.is_null()) {
        // A page whose hits all fall below it would end the walk early.
        return Err(illegal("[min_score] cannot be used with point in time"));
    }
    let pit = body.remove("pit").unwrap_or_default();
    let id = pit["id"]
        .as_str()
        .ok_or_else(|| illegal("Validation Failed: 1: [pit] requires an [id];"))?;
    let cursor = Cursor::decode(id, PIT)?.renewed(pit.get("keep_alive"))?;
    check_index(&cursor.index, tenant, state)?;
    // A sorted PIT search pages with `search_after`, so ties need a
    // tiebreak; OpenSearch adds `_shard_doc`, this adds `_id`.
    if body.contains_key("sort") {
        with_tiebreak(&mut body)?;
    }
    let mut response = search(&cursor.index, &body, params, tenant, state)?;
    response["pit_id"] = json!(cursor.encode(PIT));
    Ok(response)
}

/// `DELETE /_search/point_in_time[/_all]`: nothing is held to free.
pub(crate) fn delete_pit(body: &Map<String, Value>, all: bool) -> Done {
    if all {
        return Ok((200, json!({"pits": []})));
    }
    let pits: Vec<Value> = ids(body, "pit_id", &Map::new(), "")
        .into_iter()
        .map(|id| {
            let live = Cursor::decode(&id, PIT).is_ok();
            json!({"pit_id": id, "successful": live})
        })
        .collect();
    Ok((200, json!({ "pits": pits })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keep_alive_parses_time_values() {
        assert_eq!(keep_alive_ms(&json!("1m")).unwrap(), 60_000);
        assert_eq!(keep_alive_ms(&json!("30s")).unwrap(), 30_000);
        assert_eq!(keep_alive_ms(&json!(500)).unwrap(), 500);
        assert_eq!(keep_alive_ms(&json!("1d")).unwrap(), MAX_KEEP_ALIVE_MS);
        assert!(keep_alive_ms(&json!("2d")).is_err());
        assert!(keep_alive_ms(&json!("1y")).is_err());
        assert!(keep_alive_ms(&json!("m")).is_err());
    }

    #[test]
    fn a_cursor_round_trips_until_it_expires() {
        let cursor = Cursor {
            index: "docs".into(),
            body: json!({"size": 2, "search_after": [1.5, "a"]})
                .as_object()
                .cloned()
                .unwrap(),
            keep_alive_ms: 60_000,
            expires_ms: now_ms() + 60_000,
            sorted: true,
        };
        let id = cursor.encode(SCROLL);
        assert_eq!(Cursor::decode(&id, SCROLL).unwrap(), cursor);
        assert_eq!(Cursor::decode(&id, PIT).unwrap_err().status, 400);
        assert_eq!(Cursor::decode("not-an-id", SCROLL).unwrap_err().status, 400);
        let expired = Cursor {
            expires_ms: now_ms() - 1,
            ..cursor
        };
        let err = Cursor::decode(&expired.encode(SCROLL), SCROLL).unwrap_err();
        assert_eq!(
            (err.status, err.kind),
            (404, "search_context_missing_exception")
        );
    }

    #[test]
    fn scroll_sorts_get_an_id_tiebreak() {
        let mut body = Map::new();
        assert!(!with_tiebreak(&mut body).unwrap());
        assert_eq!(
            body["sort"],
            json!([{"_score": {"order": "desc"}}, {"_id": {"order": "asc"}}])
        );
        let mut body = json!({"sort": ["_doc"]}).as_object().cloned().unwrap();
        assert!(with_tiebreak(&mut body).unwrap());
        assert_eq!(body["sort"], json!([{"_id": {"order": "asc"}}]));
    }
}
