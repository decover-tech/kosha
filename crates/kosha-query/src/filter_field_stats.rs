//! Per-namespace, per-field filter statistics (G3 learned keys, phase A).
//!
//! The evidence a learned clustering key is chosen from (design §6.1):
//! for each field that appears in a prunable filter position of a search,
//! how many searches used it, how many segments those searches opened, how
//! many of the opened segments turned out to hold no document passing the
//! filter ("wasted opens"), and how many documents matched out of how many
//! were in the manifest.
//!
//! In memory only, per query pod; persistence and the proposal rule come
//! with phase B. Bounded: at most [`MAX_NAMESPACES`] namespaces (least
//! recently recorded evicted first) and [`MAX_FIELDS_PER_NAMESPACE`] fields
//! each (further fields are counted in `fields_dropped`, not stored).
//!
//! Attribution (v1, stated so nobody reads more into it): a segment whose
//! whole filter matched nothing is counted as wasted for **every** field
//! the filter constrains, because the per-clause sets are not kept apart.
//! Only the main lexical/filter scoring path reports wasted opens; kNN-only
//! segment visits count as opened, not as wasted.

use std::collections::HashMap;
use std::sync::Mutex;

use kosha_core::{FilterClause, SearchQuery};

/// Namespaces tracked per pod. Each costs one map entry plus at most
/// [`MAX_FIELDS_PER_NAMESPACE`] × ~100 B, so the worst case is about
/// 10,000 × 64 × 100 B ≈ 64 MB, the bound the design states (§6.1).
pub const MAX_NAMESPACES: usize = 10_000;
/// Fields tracked per namespace (design §6.1).
pub const MAX_FIELDS_PER_NAMESPACE: usize = 64;

/// Counters of one field in one namespace.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct FieldFilterCounters {
    /// Searches whose filter constrains this field in a prunable position.
    pub queries: u64,
    /// Segments those searches opened.
    pub segments_opened: u64,
    /// Opened segments where the filter matched no live document.
    pub wasted_opens: u64,
    /// Segments those searches ruled out before opening (manifest or
    /// footer), for the ratio of what pruning already saves.
    pub segments_pruned: u64,
    /// Documents those searches matched (`total_hits`).
    pub docs_matched: u64,
    /// Documents in the manifests those searches ran on.
    pub docs_total: u64,
}

#[derive(Default)]
struct NamespaceEntry {
    last_tick: u64,
    fields: HashMap<String, FieldFilterCounters>,
    fields_dropped: u64,
}

#[derive(Default)]
struct Registry {
    tick: u64,
    namespaces: HashMap<String, NamespaceEntry>,
}

static REGISTRY: Mutex<Option<Registry>> = Mutex::new(None);

/// What one search contributes.
#[derive(Debug, Clone, Copy, Default)]
pub struct SearchFilterOutcome {
    pub segments_opened: u64,
    pub wasted_opens: u64,
    pub segments_pruned: u64,
    pub docs_matched: u64,
    pub docs_total: u64,
}

/// The fields `query` filters on in prunable positions: the top-level
/// filter (and `knn.filter` of a pure kNN query) and, recursively, the
/// `must` children of a `bool`. `should`, `must_not` and pattern clauses
/// are left out (v1, design §6.1). Sorted, deduplicated.
pub fn prunable_filter_fields(query: &SearchQuery) -> Vec<String> {
    fn walk(clause: &FilterClause, out: &mut Vec<String>) {
        match clause {
            FilterClause::Term { term } => out.extend(term.keys().cloned()),
            FilterClause::Terms { terms } => out.extend(terms.keys().cloned()),
            FilterClause::Range { range } => out.extend(range.keys().cloned()),
            FilterClause::Bool { bool: b } => b.must.iter().for_each(|c| walk(c, out)),
            _ => {}
        }
    }
    let mut out = Vec::new();
    if let Some(filter) = &query.filter {
        walk(filter, &mut out);
    }
    if query.is_pure_knn() {
        if let Some(filter) = query.knn.as_ref().and_then(|k| k.filter.as_ref()) {
            walk(filter, &mut out);
        }
    }
    for field in &mut out {
        *field = kosha_core::base_field_name(field).to_string();
    }
    out.sort();
    out.dedup();
    out
}

/// Add one search's outcome to every field it filtered on. A search with
/// no prunable filter records nothing.
pub fn record(namespace: &str, query: &SearchQuery, outcome: SearchFilterOutcome) {
    let fields = prunable_filter_fields(query);
    if fields.is_empty() {
        return;
    }
    let mut guard = REGISTRY.lock().unwrap();
    let registry = guard.get_or_insert_with(Registry::default);
    registry.tick += 1;
    let tick = registry.tick;
    if !registry.namespaces.contains_key(namespace) && registry.namespaces.len() >= MAX_NAMESPACES {
        // O(namespaces) only when a new namespace arrives at the cap.
        if let Some(oldest) = registry
            .namespaces
            .iter()
            .min_by_key(|(_, e)| e.last_tick)
            .map(|(k, _)| k.clone())
        {
            registry.namespaces.remove(&oldest);
        }
    }
    let entry = registry
        .namespaces
        .entry(namespace.to_string())
        .or_default();
    entry.last_tick = tick;
    for field in fields {
        let full = entry.fields.len() >= MAX_FIELDS_PER_NAMESPACE;
        let counters = match entry.fields.get_mut(&field) {
            Some(c) => c,
            None if full => {
                entry.fields_dropped += 1;
                continue;
            }
            None => entry.fields.entry(field).or_default(),
        };
        counters.queries += 1;
        counters.segments_opened += outcome.segments_opened;
        counters.wasted_opens += outcome.wasted_opens;
        counters.segments_pruned += outcome.segments_pruned;
        counters.docs_matched += outcome.docs_matched;
        counters.docs_total += outcome.docs_total;
    }
}

/// The counters of `namespace`, by field, and how many field observations
/// were dropped at the per-namespace cap.
pub fn snapshot(namespace: &str) -> (Vec<(String, FieldFilterCounters)>, u64) {
    let guard = REGISTRY.lock().unwrap();
    let Some(entry) = guard.as_ref().and_then(|r| r.namespaces.get(namespace)) else {
        return (Vec::new(), 0);
    };
    let mut fields: Vec<_> = entry.fields.iter().map(|(k, v)| (k.clone(), *v)).collect();
    fields.sort_by(|a, b| a.0.cmp(&b.0));
    (fields, entry.fields_dropped)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn q(json: serde_json::Value) -> SearchQuery {
        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn prunable_fields_are_top_level_and_must_only() {
        let query = q(serde_json::json!({
            "query_text": "", "filter": {"bool": {
                "must": [{"term": {"a.keyword": "x"}}, {"bool": {"must": [{"range": {"b": {"gte": "1"}}}]}}],
                "should": [{"term": {"c": "x"}}], "minimum_should_match": 1,
                "must_not": [{"term": {"d": "x"}}]}}}));
        assert_eq!(prunable_filter_fields(&query), ["a", "b"]);
        assert!(prunable_filter_fields(&q(serde_json::json!({"query_text": "x"}))).is_empty());
    }

    #[test]
    fn record_accumulates_and_is_bounded() {
        let ns = format!("ffs-{}", std::process::id());
        let query = q(serde_json::json!({"query_text": "", "filter": {"terms": {"m": ["1"]}}}));
        let outcome = SearchFilterOutcome {
            segments_opened: 5,
            wasted_opens: 4,
            segments_pruned: 3,
            docs_matched: 10,
            docs_total: 1000,
        };
        record(&ns, &query, outcome);
        record(&ns, &query, outcome);
        let (fields, dropped) = snapshot(&ns);
        assert_eq!(dropped, 0);
        assert_eq!(
            fields,
            [(
                "m".to_string(),
                FieldFilterCounters {
                    queries: 2,
                    segments_opened: 10,
                    wasted_opens: 8,
                    segments_pruned: 6,
                    docs_matched: 20,
                    docs_total: 2000,
                }
            )]
        );
        for i in 0..MAX_FIELDS_PER_NAMESPACE + 3 {
            let query = q(
                serde_json::json!({"query_text": "", "filter": {"term": {format!("f{i}"): "1"}}}),
            );
            record(&ns, &query, outcome);
        }
        let (fields, dropped) = snapshot(&ns);
        assert_eq!(fields.len(), MAX_FIELDS_PER_NAMESPACE);
        assert_eq!(dropped, 4);
    }
}
