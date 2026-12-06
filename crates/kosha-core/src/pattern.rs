//! Tenant-scoped index-pattern and alias expression resolver (#707).
//!
//! Resolves OpenSearch/Elasticsearch index expressions such as `logs-*`,
//! `logs-2026-01,logs-2026-02`, `logs-*,-logs-debug`, `_all`, `*`, and alias
//! names against a caller's **already tenant-scoped and authz-filtered**
//! namespace list.
//!
//! Cross-tenant tokens (`other/*`, `../secret`, anything containing `/`) are
//! strictly rejected so an expression can never match or enumerate a foreign
//! tenant's namespaces or internal shard namespaces (`{ns}/_shard-XXXX`).

use std::collections::{BTreeMap, BTreeSet};

/// Whether `expr` is a multi-index / wildcard / exclusion / `_all` expression
/// rather than a single concrete index name.
pub fn is_pattern_expr(expr: &str) -> bool {
    expr == "_all"
        || expr.contains('*')
        || expr.contains('?')
        || expr.contains(',')
        || expr.starts_with('-')
}

/// Linear-time wildcard matcher (`*` matches 0+ chars, `?` matches 1 char).
/// Guaranteed O(|pattern| * |text|) worst-case with zero recursion or regex
/// backtracking risk.
pub fn glob_matches(pattern: &str, text: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_p, mut star_t) = (None::<usize>, 0usize);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_p = Some(pi);
            pi += 1;
            star_t = ti;
        } else if let Some(sp) = star_p {
            pi = sp + 1;
            star_t += 1;
            ti = star_t;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Rejects path traversal, tenant-prefix escapes, and internal shard paths.
fn is_safe_token(token: &str) -> bool {
    !token.is_empty() && !token.contains('/') && !token.contains('\\') && !token.contains("..")
}

/// Resolve an Elasticsearch/OpenSearch index expression (`logs-*`, `a,b`,
/// `logs-*,-logs-debug`, `_all`, alias name) to sorted, deduplicated
/// tenant-relative namespace names that exist in `visible_namespaces`.
///
/// `visible_namespaces` MUST already be scoped to the caller's tenant and
/// filtered through `authz::may_see_namespace`. Any alias target not present
/// in `visible_namespaces` is silently omitted so an alias can never grant
/// access beyond a key's namespace allow-list.
pub fn resolve_index_expression(
    expr: &str,
    visible_namespaces: &[String],
    aliases: &BTreeMap<String, Vec<String>>,
) -> Vec<String> {
    let visible_set: BTreeSet<&str> = visible_namespaces.iter().map(String::as_str).collect();
    let mut matched: BTreeSet<String> = BTreeSet::new();

    for raw in expr.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some(neg) = raw.strip_prefix('-') {
            if !is_safe_token(neg) {
                continue;
            }
            if neg == "_all" || neg == "*" {
                matched.clear();
                continue;
            }
            let mut to_remove: BTreeSet<String> = matched
                .iter()
                .filter(|ns| glob_matches(neg, ns))
                .cloned()
                .collect();
            for (alias_name, targets) in aliases {
                if glob_matches(neg, alias_name) {
                    for t in targets {
                        to_remove.insert(t.clone());
                    }
                }
            }
            for r in to_remove {
                matched.remove(&r);
            }
            continue;
        }

        if !is_safe_token(raw) {
            continue;
        }
        if raw == "_all" || raw == "*" {
            for ns in visible_namespaces {
                matched.insert(ns.clone());
            }
            continue;
        }

        for ns in visible_namespaces {
            if glob_matches(raw, ns) {
                matched.insert(ns.clone());
            }
        }
        for (alias_name, targets) in aliases {
            if glob_matches(raw, alias_name) {
                for t in targets {
                    if visible_set.contains(t.as_str()) {
                        matched.insert(t.clone());
                    }
                }
            }
        }
    }

    matched.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|x| (*x).to_string()).collect()
    }

    #[test]
    fn glob_lists_exclusions_and_all() {
        let vis = s(&["logs-2026-01", "logs-2026-02", "logs-debug", "metrics-1"]);
        let aliases = BTreeMap::new();

        assert_eq!(resolve_index_expression("*", &vis, &aliases), vis);
        assert_eq!(resolve_index_expression("_all", &vis, &aliases), vis);
        assert_eq!(
            resolve_index_expression("logs-*", &vis, &aliases),
            s(&["logs-2026-01", "logs-2026-02", "logs-debug"])
        );
        assert_eq!(
            resolve_index_expression("logs-*,-logs-debug", &vis, &aliases),
            s(&["logs-2026-01", "logs-2026-02"])
        );
        assert_eq!(
            resolve_index_expression("logs-2026-01,metrics-?", &vis, &aliases),
            s(&["logs-2026-01", "metrics-1"])
        );
    }

    #[test]
    fn aliases_expand_within_visible_namespaces_only() {
        let vis = s(&["logs-2026-01", "logs-2026-02"]);
        let aliases = BTreeMap::from([
            (
                "logs-all".to_string(),
                s(&["logs-2026-01", "logs-2026-02", "secret-logs"]),
            ),
            ("logs-old".to_string(), s(&["logs-2026-01"])),
        ]);

        // `secret-logs` is not in `vis`, so alias expansion never leaks it.
        assert_eq!(
            resolve_index_expression("logs-all", &vis, &aliases),
            s(&["logs-2026-01", "logs-2026-02"])
        );
        // Exclusion by alias name removes its target namespaces.
        assert_eq!(
            resolve_index_expression("logs-all,-logs-old", &vis, &aliases),
            s(&["logs-2026-02"])
        );
    }

    #[test]
    fn rejects_cross_tenant_and_traversal_tokens() {
        let vis = s(&["logs-a", "logs-b"]);
        let aliases = BTreeMap::new();
        assert!(resolve_index_expression("other/*", &vis, &aliases).is_empty());
        assert!(resolve_index_expression("../other", &vis, &aliases).is_empty());
        assert!(resolve_index_expression("logs-a/_shard-0000", &vis, &aliases).is_empty());
    }
}
