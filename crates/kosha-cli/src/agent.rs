//! Agent-retrieval CLI helpers (`read`, `glob`, `ls`, `count`, `branch`).
//!
//! Pure request builders and output formatters so the CLI exposes the same
//! filesystem-shaped primitives as `kosha_client.AgentTools` and `kosha-mcp`
//! (#584, #585).

use std::collections::BTreeMap;

use serde_json::{json, Value};

use crate::client::{Client, RequestError};

/// Normalize a directory prefix for `kosha ls`:
/// `""` or `"/"` -> `"/"`, `"contracts/2024"` -> `"/contracts/2024/"`.
pub fn normalize_ls_prefix(raw: &str) -> String {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        format!("/{trimmed}/")
    }
}

/// Build the request body for `POST /v1/namespaces/{ns}/read`.
#[allow(clippy::too_many_arguments)]
pub fn build_read_body(
    id: Option<&str>,
    path: Option<&str>,
    path_field: &str,
    field: &str,
    start_line: Option<usize>,
    end_line: Option<usize>,
    page: Option<usize>,
    byte_start: Option<usize>,
    byte_end: Option<usize>,
    max_bytes: Option<usize>,
) -> Result<Value, String> {
    if id.is_some() == path.is_some() {
        return Err("set exactly one of --id and --path".into());
    }
    let has_lines = start_line.is_some() || end_line.is_some();
    let has_bytes = byte_start.is_some() || byte_end.is_some();
    if usize::from(has_lines) + usize::from(page.is_some()) + usize::from(has_bytes) > 1 {
        return Err("set at most one of line range, --page, and byte range".into());
    }

    let mut body = json!({ "field": field });
    if let Some(doc_id) = id {
        body["id"] = json!(doc_id);
    } else if let Some(p) = path {
        body["path"] = json!(p);
        body["path_field"] = json!(path_field);
    }

    if has_lines {
        let mut range = json!({ "start": start_line.unwrap_or(1) });
        if let Some(end) = end_line {
            range["end"] = json!(end);
        }
        body["lines"] = range;
    } else if let Some(p) = page {
        body["page"] = json!(p);
    } else if has_bytes {
        let mut range = json!({ "start": byte_start.unwrap_or(0) });
        if let Some(end) = byte_end {
            range["end"] = json!(end);
        }
        body["bytes"] = range;
    }

    if let Some(limit) = max_bytes {
        body["max_bytes"] = json!(limit);
    }
    Ok(body)
}

/// Build the request body for `kosha glob`.
pub fn build_glob_body(
    pattern: &str,
    path_field: &str,
    case_insensitive: bool,
    max_results: usize,
    search_after: Option<&[String]>,
) -> Value {
    let mut clause = json!({ "value": pattern });
    if case_insensitive {
        clause["case_insensitive"] = json!(true);
    }
    let mut body = json!({
        "query_text": "",
        "max_results": max_results,
        "filter": { "glob": { path_field: clause } },
        "sort": [
            { path_field: { "order": "asc" } },
            { "_id": { "order": "asc" } }
        ],
        "include_fields": [path_field],
    });
    if let Some(cursor) = search_after {
        if !cursor.is_empty() {
            body["search_after"] = json!(cursor);
        }
    }
    body
}

/// Build the request body for `kosha count`.
pub fn build_count_body(query: &str, filter: Option<Value>) -> Value {
    let mut body = json!({
        "query_text": query,
        "max_results": 0,
        "exact_total_hits": true,
    });
    if let Some(f) = filter {
        body["filter"] = f;
    } else if query.trim().is_empty() {
        body["filter"] = json!({ "match_all": {} });
    }
    body
}

/// Extract the string value of `field_name` from a hit's `fields` array.
pub fn hit_field<'a>(hit: &'a Value, field_name: &str) -> Option<&'a str> {
    hit.get("fields")
        .and_then(Value::as_array)?
        .iter()
        .find(|f| f.get("name").and_then(Value::as_str) == Some(field_name))
        .and_then(|f| f.get("value").and_then(Value::as_str))
}

/// Aggregate `(doc_id, path)` pairs into immediate directory children under `dir_prefix`.
pub fn aggregate_ls_entries(
    dir_prefix: &str,
    items: &[(String, String)],
    limit: usize,
    scanned: usize,
    truncated_scan: bool,
) -> Value {
    let mut dirs: BTreeMap<String, usize> = BTreeMap::new();
    let mut files: Vec<(String, String, String)> = Vec::new();

    for (id, path) in items {
        let Some(rest) = path.strip_prefix(dir_prefix) else {
            continue;
        };
        if rest.is_empty() {
            continue;
        }
        if let Some((child, _)) = rest.split_once('/') {
            *dirs.entry(child.to_string()).or_insert(0) += 1;
        } else {
            files.push((rest.to_string(), path.clone(), id.clone()));
        }
    }
    files.sort();

    let mut entries: Vec<Value> = Vec::with_capacity(dirs.len() + files.len());
    for (name, count) in dirs {
        entries.push(json!({
            "kind": "dir",
            "name": name,
            "path": format!("{dir_prefix}{name}/"),
            "count": count,
        }));
    }
    for (name, path, id) in files {
        entries.push(json!({
            "kind": "file",
            "name": name,
            "path": path,
            "id": id,
        }));
    }

    let total_entries = entries.len();
    let truncated = truncated_scan || total_entries > limit;
    entries.truncate(limit);

    json!({
        "prefix": dir_prefix,
        "entries": entries,
        "total_entries": total_entries,
        "scanned": scanned,
        "truncated": truncated,
    })
}

/// Execute `kosha ls` by paging through `prefix` matches sorted by `path_field`.
pub fn run_ls(
    client: &Client,
    namespace: &str,
    prefix: &str,
    path_field: &str,
    filter: Option<Value>,
    limit: usize,
    max_scan: usize,
) -> Result<Value, RequestError> {
    let dir_prefix = normalize_ls_prefix(prefix);
    let prefix_clause = json!({ "prefix": { path_field: dir_prefix } });
    let effective_filter = match filter {
        Some(extra) => json!({ "bool": { "must": [prefix_clause, extra] } }),
        None => prefix_clause,
    };

    let page_cap = 100usize;
    let scan_budget = max_scan.max(1);
    let mut scanned = 0usize;
    let mut truncated_scan = false;
    let mut cursor: Option<Vec<String>> = None;
    let mut collected: Vec<(String, String)> = Vec::new();

    while scanned < scan_budget {
        let page_size = page_cap.min(scan_budget - scanned);
        let mut body = json!({
            "query_text": "",
            "max_results": page_size,
            "filter": effective_filter,
            "sort": [
                { path_field: { "order": "asc" } },
                { "_id": { "order": "asc" } }
            ],
            "include_fields": [path_field],
        });
        if let Some(ref c) = cursor {
            body["search_after"] = json!(c);
        }

        let res = client.search_body(namespace, body)?;
        let results = res
            .get("results")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        if results.is_empty() {
            break;
        }
        let page_len = results.len();
        let mut last_path = String::new();
        let mut last_id = String::new();
        for hit in &results {
            scanned += 1;
            let id = hit
                .get("doc_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let path = hit_field(hit, path_field).unwrap_or("").to_string();
            last_path = path.clone();
            last_id = id.clone();
            if !path.is_empty() {
                collected.push((id, path));
            }
        }
        if page_len < page_size {
            break;
        }
        if scanned >= scan_budget {
            truncated_scan = true;
            break;
        }
        cursor = Some(vec![last_path, last_id]);
    }

    Ok(aggregate_ls_entries(
        &dir_prefix,
        &collected,
        limit.max(1),
        scanned,
        truncated_scan,
    ))
}

pub fn human_read(value: &Value) {
    if let Some(text) = value.get("text").and_then(Value::as_str) {
        print!("{text}");
        if !text.ends_with('\n') {
            println!();
        }
    }
    if value.get("truncated").and_then(Value::as_bool) == Some(true) {
        if let Some(byte_end) = value.get("byte_end").and_then(Value::as_u64) {
            eprintln!("(truncated; continue with --byte-start {byte_end})");
        } else {
            eprintln!("(truncated)");
        }
    }
}

pub fn human_glob(value: &Value, path_field: &str) {
    let results = value
        .get("results")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    for hit in results {
        let id = hit.get("doc_id").and_then(Value::as_str).unwrap_or("");
        if let Some(path) = hit_field(hit, path_field) {
            println!("{path}\t{id}");
        } else {
            println!("{id}");
        }
    }
}

pub fn human_ls(value: &Value) {
    let entries = value
        .get("entries")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    for entry in entries {
        let kind = entry.get("kind").and_then(Value::as_str).unwrap_or("file");
        let name = entry.get("name").and_then(Value::as_str).unwrap_or("");
        if kind == "dir" {
            let count = entry.get("count").and_then(Value::as_u64).unwrap_or(0);
            println!("{name}/\t({count} docs)");
        } else {
            let id = entry.get("id").and_then(Value::as_str).unwrap_or("");
            println!("{name}\t{id}");
        }
    }
    if value.get("truncated").and_then(Value::as_bool) == Some(true) {
        eprintln!("(truncated)");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_ls_prefix_handles_root_and_slashes() {
        assert_eq!(normalize_ls_prefix(""), "/");
        assert_eq!(normalize_ls_prefix("/"), "/");
        assert_eq!(normalize_ls_prefix("contracts"), "/contracts/");
        assert_eq!(normalize_ls_prefix("/contracts/2024/"), "/contracts/2024/");
    }

    #[test]
    fn aggregate_ls_entries_groups_dirs_and_sorts_files() {
        let items = vec![
            ("d1".into(), "/contracts/2024/msa.pdf".into()),
            ("d2".into(), "/contracts/2024/nda.pdf".into()),
            ("d3".into(), "/contracts/2025/sow.pdf".into()),
            ("d4".into(), "/contracts/readme.md".into()),
            ("d5".into(), "/other/file.txt".into()),
        ];
        let out = aggregate_ls_entries("/contracts/", &items, 100, 5, false);
        assert_eq!(out["prefix"], "/contracts/");
        assert_eq!(out["truncated"], false);
        assert_eq!(out["total_entries"], 3);
        let entries = out["entries"].as_array().unwrap();
        assert_eq!(entries[0]["kind"], "dir");
        assert_eq!(entries[0]["name"], "2024");
        assert_eq!(entries[0]["count"], 2);
        assert_eq!(entries[1]["kind"], "dir");
        assert_eq!(entries[1]["name"], "2025");
        assert_eq!(entries[1]["count"], 1);
        assert_eq!(entries[2]["kind"], "file");
        assert_eq!(entries[2]["name"], "readme.md");
        assert_eq!(entries[2]["id"], "d4");
    }

    #[test]
    fn build_read_body_validates_exclusivity() {
        assert!(
            build_read_body(None, None, "path", "body", None, None, None, None, None, None)
                .is_err()
        );
        assert!(build_read_body(
            Some("d1"),
            Some("/a"),
            "path",
            "body",
            None,
            None,
            None,
            None,
            None,
            None
        )
        .is_err());
        assert!(build_read_body(
            Some("d1"),
            None,
            "path",
            "body",
            Some(1),
            None,
            Some(2),
            None,
            None,
            None
        )
        .is_err());

        let body = build_read_body(
            None,
            Some("/a.pdf"),
            "path",
            "body",
            None,
            None,
            Some(3),
            None,
            None,
            Some(4096),
        )
        .unwrap();
        assert_eq!(body["path"], "/a.pdf");
        assert_eq!(body["page"], 3);
        assert_eq!(body["max_bytes"], 4096);
    }

    #[test]
    fn build_glob_and_count_bodies() {
        let g = build_glob_body("/contracts/**/*.pdf", "path", true, 25, None);
        assert_eq!(g["filter"]["glob"]["path"]["value"], "/contracts/**/*.pdf");
        assert_eq!(g["filter"]["glob"]["path"]["case_insensitive"], true);
        assert_eq!(g["max_results"], 25);

        let c = build_count_body("", None);
        assert_eq!(c["max_results"], 0);
        assert_eq!(c["exact_total_hits"], true);
        assert_eq!(c["filter"], json!({ "match_all": {} }));
    }
}
