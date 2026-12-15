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
//! with phase B. Bounded and self-refreshing:
//! - at most [`MAX_NAMESPACES`] namespaces, in [`SHARDS`] independently
//!   locked shards; a new namespace in a full shard evicts the least
//!   recently recorded of a small sample ([`EVICTION_SAMPLE`]), so no
//!   insert scans the whole map under a lock;
//! - at most [`MAX_FIELDS_PER_NAMESPACE`] fields each; a new field in a
//!   full namespace replaces the one with the fewest queries (counted in
//!   `fields_dropped`), so early fields cannot hold slots forever;
//! - every [`DECAY_EVERY`] records of a namespace all its counters halve
//!   (fields reaching zero queries are removed), so the evidence follows
//!   the current workload;
//! - a field name longer than [`MAX_FIELD_NAME_BYTES`] is stored as
//!   `#` + a 64-bit FNV-1a hash of it.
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
/// [`MAX_FIELDS_PER_NAMESPACE`] × ~(80 B + name ≤ [`MAX_FIELD_NAME_BYTES`]),
/// so the worst case is about 10,000 × 64 × 200 B ≈ 128 MB and the typical
/// one (a few short field names per namespace) well under 1 MB.
pub const MAX_NAMESPACES: usize = 10_000;
/// Fields tracked per namespace (design §6.1).
pub const MAX_FIELDS_PER_NAMESPACE: usize = 64;
/// Independently locked shards of the registry.
pub const SHARDS: usize = 16;
/// Entries sampled to pick a namespace to evict from a full shard.
pub const EVICTION_SAMPLE: usize = 8;
/// Records of one namespace between two halvings of its counters.
pub const DECAY_EVERY: u64 = 4096;
/// Longest field name stored verbatim.
pub const MAX_FIELD_NAME_BYTES: usize = 128;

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

impl FieldFilterCounters {
    fn halve(&mut self) {
        for v in [
            &mut self.queries,
            &mut self.segments_opened,
            &mut self.wasted_opens,
            &mut self.segments_pruned,
            &mut self.docs_matched,
            &mut self.docs_total,
        ] {
            *v /= 2;
        }
    }
}

#[derive(Default)]
struct NamespaceEntry {
    last_tick: u64,
    records: u64,
    fields: HashMap<String, FieldFilterCounters>,
    fields_dropped: u64,
}

#[derive(Default)]
struct Shard {
    tick: u64,
    namespaces: HashMap<String, NamespaceEntry>,
}

static REGISTRY: [Mutex<Option<Shard>>; SHARDS] = [const { Mutex::new(None) }; SHARDS];

fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn shard_of(namespace: &str) -> &'static Mutex<Option<Shard>> {
    &REGISTRY[(fnv1a(namespace.as_bytes()) % SHARDS as u64) as usize]
}

fn stored_name(field: String) -> String {
    if field.len() > MAX_FIELD_NAME_BYTES {
        format!("#{:016x}", fnv1a(field.as_bytes()))
    } else {
        field
    }
}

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
    let mut guard = shard_of(namespace).lock().unwrap();
    let shard = guard.get_or_insert_with(Shard::default);
    shard.tick += 1;
    let tick = shard.tick;
    if !shard.namespaces.contains_key(namespace)
        && shard.namespaces.len() >= MAX_NAMESPACES / SHARDS
    {
        // Approximate LRU: the oldest of a small sample (HashMap order is
        // effectively random), O(EVICTION_SAMPLE) under the shard lock.
        if let Some(oldest) = shard
            .namespaces
            .iter()
            .take(EVICTION_SAMPLE)
            .min_by_key(|(_, e)| e.last_tick)
            .map(|(k, _)| k.clone())
        {
            shard.namespaces.remove(&oldest);
        }
    }
    let entry = shard.namespaces.entry(namespace.to_string()).or_default();
    entry.last_tick = tick;
    entry.records += 1;
    if entry.records.is_multiple_of(DECAY_EVERY) {
        entry
            .fields
            .values_mut()
            .for_each(FieldFilterCounters::halve);
        entry.fields.retain(|_, c| c.queries > 0);
    }
    for field in fields {
        let field = stored_name(field);
        if !entry.fields.contains_key(&field) && entry.fields.len() >= MAX_FIELDS_PER_NAMESPACE {
            // Space-saving: the field with the fewest queries gives way.
            if let Some(coldest) = entry
                .fields
                .iter()
                .min_by_key(|(_, c)| c.queries)
                .map(|(k, _)| k.clone())
            {
                entry.fields.remove(&coldest);
                entry.fields_dropped += 1;
            }
        }
        let counters = entry.fields.entry(field).or_default();
        counters.queries += 1;
        counters.segments_opened += outcome.segments_opened;
        counters.wasted_opens += outcome.wasted_opens;
        counters.segments_pruned += outcome.segments_pruned;
        counters.docs_matched += outcome.docs_matched;
        counters.docs_total += outcome.docs_total;
    }
}

/// The counters of `namespace`, by field, and how many fields were evicted
/// at the per-namespace cap.
pub fn snapshot(namespace: &str) -> (Vec<(String, FieldFilterCounters)>, u64) {
    let guard = shard_of(namespace).lock().unwrap();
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
        // A full namespace admits new fields by evicting the coldest; the
        // hot field stays.
        for i in 0..MAX_FIELDS_PER_NAMESPACE + 3 {
            let query = q(
                serde_json::json!({"query_text": "", "filter": {"term": {format!("f{i}"): "1"}}}),
            );
            record(&ns, &query, outcome);
        }
        let (fields, dropped) = snapshot(&ns);
        assert_eq!(fields.len(), MAX_FIELDS_PER_NAMESPACE);
        assert_eq!(dropped, 4);
        assert!(fields.iter().any(|(f, c)| f == "m" && c.queries == 2));
        assert!(
            fields.iter().any(|(f, _)| f == "f66"),
            "newest field admitted"
        );
        // Long names are hashed.
        let long = "x".repeat(MAX_FIELD_NAME_BYTES + 1);
        let other = format!("{ns}-long");
        record(
            &other,
            &q(serde_json::json!({"query_text": "", "filter": {"term": {long: "1"}}})),
            outcome,
        );
        let (fields, _) = snapshot(&other);
        assert_eq!(fields.len(), 1);
        assert!(fields[0].0.starts_with('#') && fields[0].0.len() == 17);
    }

    #[test]
    fn counters_decay() {
        let ns = format!("ffs-decay-{}", std::process::id());
        let query = q(serde_json::json!({"query_text": "", "filter": {"term": {"m": "1"}}}));
        let outcome = SearchFilterOutcome {
            segments_opened: 2,
            ..Default::default()
        };
        for _ in 0..DECAY_EVERY - 1 {
            record(&ns, &query, outcome);
        }
        assert_eq!(snapshot(&ns).0[0].1.queries, DECAY_EVERY - 1);
        record(&ns, &query, outcome);
        // Halved, then this record added.
        assert_eq!(snapshot(&ns).0[0].1.queries, (DECAY_EVERY - 1) / 2 + 1);
    }
}
