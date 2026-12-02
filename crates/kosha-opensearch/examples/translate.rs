//! Reads one OpenSearch search body per line on stdin and prints its
//! translation (`{"kosha": ...}` or `{"error": ...}`) per line, to diff the
//! port against the Python client.

use std::io::BufRead;

use serde_json::{json, Map, Value};

fn main() {
    for line in std::io::stdin().lock().lines() {
        let body: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let out = match kosha_opensearch::search::translate_search(
            &kosha_opensearch_obj(&body),
            &Map::new(),
        ) {
            Ok((k, _)) => json!({"kosha": k}),
            Err(e) => json!({"error": e.0}),
        };
        println!("{out}");
    }
}

fn kosha_opensearch_obj(v: &Value) -> Map<String, Value> {
    v.as_object().cloned().unwrap_or_default()
}
