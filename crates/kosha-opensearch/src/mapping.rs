//! Mapping-driven rewrites (#721), as the Python client's
//! `IndexOps._mapping_rules` / `_rewrite_fields` apply them: a keyword
//! multi-field (`x.keyword`) is searched as its parent `x`, and `term` /
//! `terms` on a `path_hierarchy` field match the path's tokens.

use std::collections::{BTreeSet, HashMap, HashSet};

use serde_json::{json, Map, Value};

use crate::util::{repr, Res, Unsupported};

/// What searches on one index must rewrite.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MappingRules {
    /// Each keyword multi-field to its parent.
    pub aliases: HashMap<String, String>,
    /// The `path_hierarchy` fields.
    pub paths: HashSet<String>,
}

impl MappingRules {
    pub fn is_empty(&self) -> bool {
        self.aliases.is_empty() && self.paths.is_empty()
    }
}

const FIELD_NAME_KEYS: [&str; 4] = ["field", "fields", "default_field", "sort"];
const FIELD_KEYED_KINDS: [&str; 11] = [
    "term",
    "terms",
    "range",
    "prefix",
    "wildcard",
    "fuzzy",
    "regexp",
    "match",
    "match_phrase",
    "match_phrase_prefix",
    "match_bool_prefix",
];

/// Whether a stored `FieldSchema` is a keyword field.
fn is_keyword(field: &Map<String, Value>) -> bool {
    let raw = field.get("type").or_else(|| field.get("field_type"));
    let name = match raw {
        Some(Value::Number(n)) => match n.as_i64() {
            Some(2) => "KEYWORD".to_string(),
            _ => return false,
        },
        Some(Value::String(s)) => s.trim().to_uppercase(),
        _ => return false,
    };
    name.strip_prefix("FIELD_TYPE_").unwrap_or(&name) == "KEYWORD"
}

/// The rules for a namespace schema (`{"fields": {...}}`).
pub fn mapping_rules(schema: &Value) -> MappingRules {
    let mut rules = MappingRules::default();
    let Some(fields) = schema.get("fields").and_then(Value::as_object) else {
        return rules;
    };
    for (name, field) in fields {
        let Some(field) = field.as_object() else {
            continue;
        };
        if let Some((base, _)) = name.rsplit_once('.') {
            if fields.contains_key(base) && is_keyword(field) {
                rules.aliases.insert(name.clone(), base.to_string());
            }
        }
        let analyzer = field
            .get("analyzer")
            .and_then(Value::as_array)
            .and_then(|a| a.first());
        if analyzer.and_then(Value::as_str) == Some("path_hierarchy") {
            rules.paths.insert(name.clone());
        }
    }
    rules
}

/// `node` with the rules applied; `key` is the key `node` sits under.
pub fn rewrite_fields(node: &Value, rules: &MappingRules, key: Option<&str>) -> Res<Value> {
    let alias = |f: &str| {
        rules
            .aliases
            .get(f)
            .cloned()
            .unwrap_or_else(|| f.to_string())
    };
    match node {
        Value::Array(items) => items
            .iter()
            .map(|n| rewrite_fields(n, rules, key))
            .collect::<Res<Vec<_>>>()
            .map(Value::Array),
        Value::String(s) if key.is_some_and(|k| FIELD_NAME_KEYS.contains(&k)) => {
            Ok(Value::String(alias(s)))
        }
        Value::Object(map) => {
            if map.len() == 1 && !matches!(key, Some("aggs" | "aggregations" | "knn")) {
                let (kind, spec) = map.iter().next().expect("one entry");
                if let (true, Some(spec)) =
                    (matches!(kind.as_str(), "term" | "terms"), spec.as_object())
                {
                    if let Some(rewritten) = path_terms(kind, spec, rules)? {
                        return Ok(rewritten);
                    }
                }
                let agg = matches!(kind.as_str(), "terms" | "range")
                    && spec.get("field").is_some_and(Value::is_string);
                if FIELD_KEYED_KINDS.contains(&kind.as_str()) && !agg {
                    if let Some(spec) = spec.as_object() {
                        let renamed: Map<String, Value> =
                            spec.iter().map(|(f, v)| (alias(f), v.clone())).collect();
                        return Ok(json!({ kind: renamed }));
                    }
                }
            }
            let mut out = Map::new();
            for (k, v) in map {
                out.insert(alias(k), rewrite_fields(v, rules, Some(k))?);
            }
            Ok(Value::Object(out))
        }
        other => Ok(other.clone()),
    }
}

/// `term` / `terms` on a `path_hierarchy` field: a path matches as all of
/// its own prefixes, so each value is a token match.
fn path_terms(kind: &str, spec: &Map<String, Value>, rules: &MappingRules) -> Res<Option<Value>> {
    let Some(field) = spec.keys().find(|f| rules.paths.contains(*f)) else {
        return Ok(None);
    };
    let extra: BTreeSet<&String> = spec
        .keys()
        .filter(|k| *k != field && !matches!(k.as_str(), "boost" | "_name"))
        .collect();
    if !extra.is_empty() {
        let names: Vec<Value> = std::iter::once(field)
            .chain(extra)
            .map(|s| json!(s))
            .collect();
        return Err(Unsupported::new(format!(
            "{kind} on several fields {}",
            repr(&Value::Array(names))
        )));
    }
    let mut value = spec[field].clone();
    if let Value::Object(m) = &value {
        value = m.get("value").cloned().unwrap_or(Value::Null);
    }
    let values = match (kind, value) {
        ("terms", Value::Array(v)) => v,
        ("terms", _) => {
            return Err(Unsupported::new(format!(
                "terms on {} without a list",
                repr(&json!(field))
            )))
        }
        (_, v) => vec![v],
    };
    if values.is_empty() {
        return Ok(Some(json!({"bool": {"must_not": [{"match_all": {}}]}})));
    }
    let should: Vec<Value> = values
        .into_iter()
        .map(|v| json!({"term": {field.clone(): {"value": v, "_kosha_tokens": true}}}))
        .collect();
    Ok(Some(if kind == "term" {
        should[0].clone()
    } else {
        json!({"bool": {"should": should}})
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rules() -> MappingRules {
        mapping_rules(&json!({"fields": {
            "title": {"field_type": "Text"},
            "title.keyword": {"field_type": "Keyword"},
            "path": {"field_type": "Text", "analyzer": ["path_hierarchy"]},
        }}))
    }

    #[test]
    fn keyword_multi_fields_search_their_parent() {
        let body = json!({"query": {"term": {"title.keyword": "a"}}, "sort": ["title.keyword"],
            "aggs": {"t": {"terms": {"field": "title.keyword"}}}});
        assert_eq!(
            rewrite_fields(&body, &rules(), None).unwrap(),
            json!({"query": {"term": {"title": "a"}}, "sort": ["title"],
                "aggs": {"t": {"terms": {"field": "title"}}}})
        );
    }

    #[test]
    fn path_hierarchy_terms_match_tokens() {
        let r = rules();
        assert_eq!(
            rewrite_fields(&json!({"term": {"path": "/a"}}), &r, None).unwrap(),
            json!({"term": {"path": {"value": "/a", "_kosha_tokens": true}}})
        );
        assert_eq!(
            rewrite_fields(&json!({"terms": {"path": []}}), &r, None).unwrap(),
            json!({"bool": {"must_not": [{"match_all": {}}]}})
        );
        assert!(rewrite_fields(&json!({"terms": {"path": "/a"}}), &r, None).is_err());
        assert!(mapping_rules(&json!({})).is_empty());
    }
}
