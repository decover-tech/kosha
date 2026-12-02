//! Cursor-based (`search_after`) pagination over search hits (`clients/SDK.md`).

use std::collections::VecDeque;

use serde_json::{json, Value};

use crate::client::CallOptions;
use crate::errors::{KoshaError, Result};
use crate::native::NativeNamespace;
use crate::types::{Hit, SearchRequest, MODE_HYBRID, MODE_SEMANTIC};

/// Default page size when neither `page_size` nor `req.max_results` sets one.
pub const DEFAULT_PAGE_SIZE: usize = 500;

/// Async paginator yielding wire [`Hit`] values via `search_after`.
pub struct NativeSearchPaginator {
    ns: NativeNamespace,
    body: SearchRequest,
    keys: Vec<String>,
    descending: Vec<bool>,
    page_size: usize,
    call_opts: Option<CallOptions>,
    cursor: Option<Vec<String>>,
    buffer: VecDeque<Hit>,
    done: bool,
    init_err: Option<KoshaError>,
}

impl NativeSearchPaginator {
    pub(crate) fn new(
        ns: NativeNamespace,
        req: SearchRequest,
        page_size: usize,
        call_opts: Option<CallOptions>,
    ) -> Self {
        let effective_page_size = if page_size > 0 {
            page_size
        } else if let Some(max_r) = req.max_results {
            if max_r > 0 {
                max_r as usize
            } else {
                DEFAULT_PAGE_SIZE
            }
        } else {
            DEFAULT_PAGE_SIZE
        };

        match paged_request(req, effective_page_size) {
            Ok((body, keys, descending)) => Self {
                ns,
                body,
                keys,
                descending,
                page_size: effective_page_size,
                call_opts,
                cursor: None,
                buffer: VecDeque::new(),
                done: false,
                init_err: None,
            },
            Err(err) => Self {
                ns,
                body: SearchRequest::default(),
                keys: Vec::new(),
                descending: Vec::new(),
                page_size: effective_page_size,
                call_opts,
                cursor: None,
                buffer: VecDeque::new(),
                done: true,
                init_err: Some(err),
            },
        }
    }

    /// Returns the next matching wire hit, or `None` when pagination finishes.
    pub async fn next_hit(&mut self) -> Option<Result<Hit>> {
        if let Some(err) = self.init_err.take() {
            return Some(Err(err));
        }
        if let Some(hit) = self.buffer.pop_front() {
            return Some(Ok(hit));
        }
        if self.done {
            return None;
        }

        if let Some(ref c) = self.cursor {
            self.body.search_after = Some(c.clone());
        }
        let page = match self.ns.search(&self.body, self.call_opts.as_ref()).await {
            Ok(p) => p,
            Err(err) => {
                self.done = true;
                return Some(Err(err));
            }
        };

        let hits = page.results.unwrap_or_default();
        if hits.is_empty() {
            self.done = true;
            return None;
        }

        let short_page = hits.len() < self.page_size;
        if !short_page {
            let last = hits.last().expect("non-empty hits");
            let next_cursor = cursor_for(last, &self.keys, &self.descending);
            if self.cursor.as_ref() == Some(&next_cursor) {
                self.done = true;
                return Some(Err(KoshaError::config(
                    "search_all: the cursor did not advance (is a sort field stored and returned?)",
                )));
            }
            self.cursor = Some(next_cursor);
        } else {
            self.done = true;
        }

        self.buffer.extend(hits);
        self.buffer.pop_front().map(Ok)
    }

    /// Collects all remaining hits into a `Vec`.
    pub async fn collect_all(mut self) -> Result<Vec<Hit>> {
        let mut out = Vec::new();
        while let Some(item) = self.next_hit().await {
            out.push(item?);
        }
        Ok(out)
    }
}

impl NativeNamespace {
    /// Pages through every matching hit using `search_after`.
    pub fn search_all(
        &self,
        req: SearchRequest,
        page_size: usize,
        call_opts: Option<CallOptions>,
    ) -> NativeSearchPaginator {
        NativeSearchPaginator::new(self.clone(), req, page_size, call_opts)
    }
}

fn sort_key(entry: &Value) -> Result<String> {
    let Some(obj) = entry.as_object() else {
        return Err(KoshaError::config(format!(
            "search_all: a sort entry must be an object, got {entry}"
        )));
    };
    if obj.len() != 1 {
        return Err(KoshaError::config(format!(
            "search_all: a sort entry must name exactly one field, got {entry}"
        )));
    }
    Ok(obj.keys().next().cloned().unwrap_or_default())
}

fn is_descending(entry: &Value, key: &str) -> bool {
    entry
        .as_object()
        .and_then(|o| o.get(key))
        .and_then(|v| v.as_object())
        .and_then(|spec| spec.get("order"))
        .and_then(|v| v.as_str())
        == Some("desc")
}

pub(crate) fn paged_request(
    req: SearchRequest,
    page_size: usize,
) -> Result<(SearchRequest, Vec<String>, Vec<bool>)> {
    if req.from.is_some() {
        return Err(KoshaError::config(
            "search_all pages with search_after; do not set from",
        ));
    }
    if req.search_after.is_some() {
        return Err(KoshaError::config("search_all sets search_after itself"));
    }
    if req.rerank.is_some() {
        return Err(KoshaError::config(
            "search_all cannot page a reranked search",
        ));
    }
    if req.knn.is_some()
        || req.rank.is_some()
        || matches!(req.mode.as_deref(), Some(MODE_SEMANTIC | MODE_HYBRID))
    {
        return Err(KoshaError::config(
            "search_all cannot page a kNN or hybrid search",
        ));
    }
    if page_size < 1 {
        return Err(KoshaError::config("page size must be positive"));
    }

    let mut sort = req.sort.clone().unwrap_or_default();
    let mut keys = Vec::with_capacity(sort.len() + 1);
    let mut descending = Vec::with_capacity(sort.len() + 1);

    for entry in &sort {
        let k = sort_key(entry)?;
        descending.push(is_descending(entry, &k));
        keys.push(k);
    }

    if keys.last().map(String::as_str) != Some("_id") {
        sort.push(json!({ "_id": { "order": "asc" } }));
        keys.push("_id".to_string());
        descending.push(false);
    }

    let mut body = req;
    body.sort = Some(sort);
    body.max_results = Some(page_size as i64);

    if let Some(mut include) = body.source_includes.clone() {
        for k in &keys {
            if k != "_id" && k != "_score" && !include.iter().any(|x| x == k) {
                include.push(k.clone());
            }
        }
        body.source_includes = Some(include);
    }
    if let Some(exclude) = body.source_excludes.clone() {
        let filtered: Vec<String> = exclude
            .into_iter()
            .filter(|f| !keys.iter().any(|k| k == f))
            .collect();
        body.source_excludes = Some(filtered);
    }

    Ok((body, keys, descending))
}

/// Extracts the element the server sorts a stored field value by: a JSON list
/// sorts by its smallest element ascending and largest descending, empty list
/// as `""`. Mirrors the server's `list_elements`.
pub(crate) fn sort_value_of(value: &str, descending: bool) -> String {
    let trimmed = value.trim();
    if !value.starts_with('[') || !trimmed.ends_with(']') {
        return value.to_string();
    }
    let Ok(Value::Array(items)) = serde_json::from_str::<Value>(trimmed) else {
        return value.to_string();
    };
    let mut elements = Vec::with_capacity(items.len());
    for e in items {
        match e {
            Value::String(s) => elements.push(s),
            Value::Number(n) => elements.push(n.to_string()),
            Value::Bool(b) => elements.push(b.to_string()),
            _ => {}
        }
    }
    if elements.is_empty() {
        return String::new();
    }
    if descending {
        elements.into_iter().max().unwrap_or_default()
    } else {
        elements.into_iter().min().unwrap_or_default()
    }
}

pub(crate) fn cursor_for(hit: &Hit, keys: &[String], descending: &[bool]) -> Vec<String> {
    let mut out = Vec::with_capacity(keys.len());
    for (i, k) in keys.iter().enumerate() {
        match k.as_str() {
            "_id" => out.push(hit.doc_id.clone().unwrap_or_default()),
            "_score" => {
                let s = hit.score.unwrap_or(0.0);
                out.push(s.to_string());
            }
            _ => {
                let mut found = String::new();
                if let Some(ref fields) = hit.fields {
                    for f in fields {
                        if f.name == *k {
                            let desc = descending.get(i).copied().unwrap_or(false);
                            found = sort_value_of(&f.value, desc);
                            break;
                        }
                    }
                }
                out.push(found);
            }
        }
    }
    out
}
