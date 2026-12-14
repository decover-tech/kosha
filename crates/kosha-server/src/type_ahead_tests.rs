//! End-to-end HTTP integration tests for type-ahead (#945):
//! - `match_bool_prefix` (exact, multi-word, fuzzy, `max_expansions` cap +
//!   `prefix_expansions_truncated`, strong-consistency unindexed tail)
//! - `match_phrase` with `last_as_prefix: true`
//! - Index-time-only `edge_ngram` schema filter (query side strips it)
//! - `POST /v1/namespaces/{ns}/complete` (weighted, unweighted `doc_count`,
//!   filtered, strong-consistency tail, store-only rejection)
//! - OpenSearch `/opensearch/{idx}` routes (`edge_ngram` analyzer mapping,
//!   `match_bool_prefix`, `match_phrase_prefix`, `multi_match` `bool_prefix` /
//!   `phrase_prefix`, `kosha.prefix_expansions_truncated` diagnostic).

use std::collections::HashMap;

use serde_json::{json, Value};

use crate::*;

fn status_of(response: &str) -> u16 {
    response
        .get(9..12)
        .and_then(|code| code.parse().ok())
        .unwrap_or(0)
}

fn body_of(response: &str) -> Value {
    response
        .split_once("\r\n\r\n")
        .and_then(|(_, body)| serde_json::from_str(body).ok())
        .unwrap_or(Value::Null)
}

fn call_json(state: &AppState, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let headers = HashMap::new();
    let payload = body.map(|v| v.to_string()).unwrap_or_default();
    let raw = route(
        &format!("{method} {path} HTTP/1.1\r\n"),
        &headers,
        payload.as_bytes(),
        "typeahead-tenant",
        state,
    );
    (status_of(&raw), body_of(&raw))
}

#[test]
fn http_type_ahead_search_complete_and_tail_work_end_to_end() {
    let state = AppState::new(tests::test_dir());

    // 1. Configure schema with an index-time edge_ngram field and a store-only field.
    let (st, body) = call_json(
        &state,
        "POST",
        "/v1/namespaces/menu/schema",
        Some(json!({
            "fields": {
                "title": {"analyzer": ["standard@2"]},
                "title_edge": {"analyzer": ["standard@2", "edge_ngram:1:12"]},
                "secret_note": {"indexed": false}
            },
            "default_analyzer": ["standard@2"]
        })),
    );
    assert_eq!(st, 200, "schema: {body}");

    // 2. Index and flush initial catalog documents.
    let docs = json!({
        "documents": [
            {"id": "d1", "fields": [
                {"name": "title", "field_type": "Text", "value": "spicy tonkotsu ramen"},
                {"name": "title_edge", "field_type": "Text", "value": "spicy tonkotsu ramen"},
                {"name": "suggest", "field_type": "Keyword", "value": "Spicy Ramen"},
                {"name": "category", "field_type": "Keyword", "value": "japanese"},
                {"name": "popularity", "field_type": "Float", "value": "95.0"},
                {"name": "secret_note", "field_type": "Keyword", "value": "hidden"}
            ]},
            {"id": "d2", "fields": [
                {"name": "title", "field_type": "Text", "value": "spicy radish ravioli"},
                {"name": "title_edge", "field_type": "Text", "value": "spicy radish ravioli"},
                {"name": "suggest", "field_type": "Keyword", "value": "Spicy Ravioli"},
                {"name": "category", "field_type": "Keyword", "value": "italian"},
                {"name": "popularity", "field_type": "Float", "value": "40.0"}
            ]},
            {"id": "d3", "fields": [
                {"name": "title", "field_type": "Text", "value": "spicy ragu risotto"},
                {"name": "title_edge", "field_type": "Text", "value": "spicy ragu risotto"},
                {"name": "suggest", "field_type": "Keyword", "value": "Spicy Risotto"},
                {"name": "category", "field_type": "Keyword", "value": "italian"},
                {"name": "popularity", "field_type": "Float", "value": "75.0"}
            ]},
            {"id": "d4", "fields": [
                {"name": "title", "field_type": "Text", "value": "ramen bar special"},
                {"name": "title_edge", "field_type": "Text", "value": "ramen bar special"},
                {"name": "suggest", "field_type": "Keyword", "value": "Spicy Ramen"},
                {"name": "category", "field_type": "Keyword", "value": "japanese"},
                {"name": "popularity", "field_type": "Float", "value": "20.0"}
            ]}
        ]
    });
    let (st, body) = call_json(&state, "POST", "/v1/namespaces/menu/documents", Some(docs));
    assert_eq!(st, 200, "index: {body}");
    let (st, body) = call_json(&state, "POST", "/v1/namespaces/menu/flush", Some(json!({})));
    assert_eq!(st, 200, "flush: {body}");

    // 3. Index one unindexed (tail) document without flushing to verify strong consistency.
    let tail_doc = json!({
        "documents": [
            {"id": "d5", "fields": [
                {"name": "title", "field_type": "Text", "value": "spicy rainbow roll"},
                {"name": "title_edge", "field_type": "Text", "value": "spicy rainbow roll"},
                {"name": "suggest", "field_type": "Keyword", "value": "Spicy Rainbow Roll"},
                {"name": "category", "field_type": "Keyword", "value": "japanese"},
                {"name": "popularity", "field_type": "Float", "value": "120.0"}
            ]}
        ]
    });
    let (st, body) = call_json(
        &state,
        "POST",
        "/v1/namespaces/menu/documents",
        Some(tail_doc),
    );
    assert_eq!(st, 200, "tail index: {body}");

    // 4. match_bool_prefix with strong consistency sees flushed AND tail docs.
    let (st, res) = call_json(
        &state,
        "POST",
        "/v1/namespaces/menu/search",
        Some(json!({
            "query_text": "",
            "match_bool_prefix": {"field": "title", "query": "spicy ra", "operator": "and"},
            "max_results": 10
        })),
    );
    assert_eq!(st, 200, "match_bool_prefix: {res}");
    let ids: Vec<&str> = res["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["doc_id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&"d1"), "d1 missing: {ids:?}");
    assert!(ids.contains(&"d2"), "d2 missing: {ids:?}");
    assert!(ids.contains(&"d3"), "d3 missing: {ids:?}");
    assert!(ids.contains(&"d5"), "unindexed tail d5 missing: {ids:?}");
    assert!(
        !ids.contains(&"d4"),
        "d4 shouldn't match 'spicy ra': {ids:?}"
    );
    assert_eq!(res["prefix_expansions_truncated"], json!(false));

    // 5. Expansion cap surfaces prefix_expansions_truncated: true.
    let (st, res) = call_json(
        &state,
        "POST",
        "/v1/namespaces/menu/search",
        Some(json!({
            "query_text": "",
            "match_bool_prefix": {
                "field": "title",
                "query": "ra",
                "max_expansions": 1
            },
            "consistency": "eventual",
            "max_results": 10
        })),
    );
    assert_eq!(st, 200, "capped: {res}");
    assert_eq!(res["prefix_expansions_truncated"], json!(true));

    // 6. Fuzzy match_bool_prefix recovers a typo in the last token.
    let (st, res) = call_json(
        &state,
        "POST",
        "/v1/namespaces/menu/search",
        Some(json!({
            "query_text": "",
            "match_bool_prefix": {
                "field": "title",
                "query": "spicy rmen",
                "operator": "and",
                "fuzziness": 1,
                "prefix_length": 1
            },
            "max_results": 10
        })),
    );
    assert_eq!(st, 200, "fuzzy prefix: {res}");
    assert_eq!(res["results"][0]["doc_id"], json!("d1"));

    // 7. Index-time edge_ngram field: query side strips edge_ngram so "ram" hits
    // "ramen" directly without matching unrelated "r..." words like "risotto".
    let (st, res) = call_json(
        &state,
        "POST",
        "/v1/namespaces/menu/search",
        Some(json!({
            "query_text": "spicy ram",
            "fields": ["title_edge"],
            "operator": "and",
            "max_results": 10
        })),
    );
    assert_eq!(st, 200, "edge_ngram query_text: {res}");
    let edge_ids: Vec<&str> = res["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["doc_id"].as_str().unwrap())
        .collect();
    assert_eq!(edge_ids, vec!["d1"]);

    // 8. match_phrase with last_as_prefix: true respects word order.
    let (st, res) = call_json(
        &state,
        "POST",
        "/v1/namespaces/menu/search",
        Some(json!({
            "query_text": "",
            "match_phrase": {
                "field": "title",
                "phrase": "spicy tonk",
                "last_as_prefix": true
            },
            "max_results": 10
        })),
    );
    assert_eq!(st, 200, "match_phrase_prefix: {res}");
    assert_eq!(res["results"].as_array().unwrap().len(), 1);
    assert_eq!(res["results"][0]["doc_id"], json!("d1"));

    // 9. POST /v1/namespaces/{ns}/complete (strong consistency includes tail d5).
    let (st, res) = call_json(
        &state,
        "POST",
        "/v1/namespaces/menu/complete",
        Some(json!({
            "field": "suggest",
            "prefix": "spicy r",
            "size": 10,
            "weight_field": "popularity"
        })),
    );
    assert_eq!(st, 200, "complete weighted: {res}");
    let values: Vec<&str> = res["completions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["value"].as_str().unwrap())
        .collect();
    // Weighted by max(popularity): Rainbow Roll (120) > Ramen (95) > Risotto (75) > Ravioli (40).
    assert_eq!(
        values,
        vec![
            "Spicy Rainbow Roll",
            "Spicy Ramen",
            "Spicy Risotto",
            "Spicy Ravioli"
        ]
    );
    assert_eq!(res["completions"][1]["doc_count"], json!(2));

    // Filtered /complete restricts by category.
    let (st, res) = call_json(
        &state,
        "POST",
        "/v1/namespaces/menu/complete",
        Some(json!({
            "field": "suggest",
            "prefix": "spicy",
            "size": 10,
            "filter": {"term": {"category": "italian"}},
            "weight_field": "popularity"
        })),
    );
    assert_eq!(st, 200, "complete filtered: {res}");
    let values: Vec<&str> = res["completions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["value"].as_str().unwrap())
        .collect();
    assert_eq!(values, vec!["Spicy Risotto", "Spicy Ravioli"]);

    // Store-only field in /complete is rejected with 400.
    let (st, body) = call_json(
        &state,
        "POST",
        "/v1/namespaces/menu/complete",
        Some(json!({"field": "secret_note", "prefix": "hid"})),
    );
    assert_eq!(st, 400, "store-only complete should 400: {body}");
}

#[test]
fn opensearch_http_type_ahead_and_edge_ngram_mapping_work() {
    let state = AppState::new(tests::test_dir());

    // Create OpenSearch index with an edge_ngram analyzer in settings/mappings.
    let (st, body) = call_json(
        &state,
        "PUT",
        "/opensearch/dishes",
        Some(json!({
            "settings": {
                "analysis": {
                    "filter": {
                        "dish_edge": {
                            "type": "edge_ngram",
                            "min_gram": 1,
                            "max_gram": 12
                        }
                    },
                    "analyzer": {
                        "autocomplete": {
                            "type": "custom",
                            "tokenizer": "standard",
                            "filter": ["lowercase", "asciifolding", "dish_edge"]
                        }
                    }
                }
            },
            "mappings": {
                "properties": {
                    "name": {"type": "text", "analyzer": "autocomplete"},
                    "desc": {"type": "text"}
                }
            }
        })),
    );
    assert_eq!(st, 200, "create index: {body}");

    for (id, name, desc) in [
        ("1", "Café Crème Brûlée", "french custard dessert"),
        (
            "2",
            "Spicy Tonkotsu Ramen",
            "rich roasted pork broth noodles",
        ),
        ("3", "Spicy Radish Salad", "crisp appetizer"),
    ] {
        let (st, body) = call_json(
            &state,
            "PUT",
            &format!("/opensearch/dishes/_doc/{id}"),
            Some(json!({"name": name, "desc": desc})),
        );
        assert!(st == 200 || st == 201, "index {id}: {body}");
    }
    let (st, body) = call_json(&state, "POST", "/opensearch/dishes/_refresh", None);
    assert_eq!(st, 200, "refresh: {body}");

    // Plain match against edge_ngram + asciifolding field matches "caf" -> "Café".
    let (st, body) = call_json(
        &state,
        "POST",
        "/opensearch/dishes/_search",
        Some(json!({"query": {"match": {"name": "caf"}}})),
    );
    assert_eq!(st, 200, "edge_ngram search: {body}");
    let hits = body["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 1, "{body}");
    assert_eq!(hits[0]["_id"], json!("1"));

    // match_bool_prefix with max_expansions=1 reports kosha.prefix_expansions_truncated.
    let (st, body) = call_json(
        &state,
        "POST",
        "/opensearch/dishes/_search",
        Some(json!({
            "query": {
                "match_bool_prefix": {
                    "desc": {"query": "r", "max_expansions": 1}
                }
            }
        })),
    );
    assert_eq!(st, 200, "match_bool_prefix os: {body}");
    assert_eq!(body["kosha"]["prefix_expansions_truncated"], json!(true));

    // match_phrase_prefix over /opensearch.
    let (st, body) = call_json(
        &state,
        "POST",
        "/opensearch/dishes/_search",
        Some(json!({
            "query": {
                "match_phrase_prefix": {
                    "desc": {"query": "rich ro"}
                }
            }
        })),
    );
    assert_eq!(st, 200, "match_phrase_prefix os: {body}");
    let hits = body["hits"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 1, "{body}");
    assert_eq!(hits[0]["_id"], json!("2"));

    // multi_match type: bool_prefix over /opensearch.
    let (st, body) = call_json(
        &state,
        "POST",
        "/opensearch/dishes/_search",
        Some(json!({
            "query": {
                "multi_match": {
                    "query": "spicy r",
                    "type": "bool_prefix",
                    "fields": ["name^2", "desc"],
                    "operator": "and"
                }
            }
        })),
    );
    assert_eq!(st, 200, "multi_match bool_prefix os: {body}");
    let ids: Vec<&str> = body["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["_id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&"2"), "{ids:?}");
    assert!(ids.contains(&"3"), "{ids:?}");
    assert!(!ids.contains(&"1"), "{ids:?}");
}
