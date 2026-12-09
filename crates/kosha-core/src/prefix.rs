//! Scored search-as-you-type / prefix term matching (issue #945).
//!
//! A [`MatchBoolPrefixQuery`] analyzes its `query` text per segment (using the
//! field's query-time analyzer), scores every leading token as an exact BM25
//! term, and expands the last token as a prefix against the segment's sorted
//! term dictionary (optionally allowing fuzziness on that last token).
//!
//! Prefix expansion is strictly bounded per segment (`max_expansions`, default
//! [`DEFAULT_PREFIX_MAX_EXPANSIONS`], max [`MAX_PREFIX_MAX_EXPANSIONS`]) and
//! reports whether any matching terms were dropped (`truncated`), so the
//! server can surface `prefix_expansions_truncated` in the response.

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use serde::{Deserialize, Serialize};

use crate::fields::{self, FieldBoost, ALL_FIELD};
use crate::fuzzy::{ExpandParams, Fuzziness, SortedTerms, MAX_FUZZY_EDITS};
use crate::QueryOperator;

/// Default `max_expansions` for prefix queries (matches OpenSearch / fuzzy).
pub const DEFAULT_PREFIX_MAX_EXPANSIONS: usize = 50;
/// Upper bound on `max_expansions` for prefix queries.
pub const MAX_PREFIX_MAX_EXPANSIONS: usize = 1024;
/// Maximum dictionary entries inspected in one segment while ranking prefix
/// candidates by posting size. Keeps even 1-character prefixes sub-millisecond
/// in the dictionary while preferring high-frequency terms over alphabetical
/// noise when truncated.
pub const PREFIX_RANK_SCAN_LIMIT: usize = 16_384;
/// Default number of distinct completions returned by `POST /complete` (#945).
pub const DEFAULT_COMPLETE_SIZE: usize = 10;
/// Maximum number of distinct completions returned by `POST /complete` (#945).
pub const MAX_COMPLETE_SIZE: usize = 100;
/// Maximum distinct matching values scanned per segment by `POST /complete`.
pub const MAX_COMPLETE_SCAN_TERMS: usize = 10_000;

fn default_complete_size() -> usize {
    DEFAULT_COMPLETE_SIZE
}

fn default_true() -> bool {
    true
}

/// How document weights for the same distinct completion value combine (#945).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompleteWeightAgg {
    #[default]
    Max,
    Sum,
}

/// Request body for `POST /v1/namespaces/{namespace}/complete` (#945):
/// top-N distinct values of `field` starting with `prefix`, ranked by an
/// optional numeric `weight_field` (or by matching document count).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompleteRequest {
    /// Keyword or short Text field whose distinct values are completed.
    pub field: String,
    /// Prefix to match against the field's values (`""` matches all values).
    pub prefix: String,
    /// Optional numeric (`Integer` / `Float`) field supplying each document's
    /// weight. When omitted, values rank by live matching `doc_count`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight_field: Option<String>,
    /// How weights of multiple matching documents with the same value combine
    /// (`"max"` default, or `"sum"`). Only used when `weight_field` is set.
    #[serde(default)]
    pub weight_agg: CompleteWeightAgg,
    /// Maximum number of distinct completions to return (default 10, max 100).
    #[serde(default = "default_complete_size")]
    pub size: usize,
    /// Match `prefix` case-insensitively (default `true`).
    #[serde(default = "default_true")]
    pub case_insensitive: bool,
    /// Optional filter restricting which documents contribute completions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<crate::FilterClause>,
}

impl CompleteRequest {
    pub fn validate(&self) -> Result<(), String> {
        let field = self.field.trim();
        if field.is_empty() || field == "_id" || field == "_score" || field.contains('\0') {
            return Err(format!(
                "complete.field must name a filterable string field, not {:?}",
                self.field
            ));
        }
        if let Some(ref wf) = self.weight_field {
            let wf_trim = wf.trim();
            if wf_trim.is_empty()
                || wf_trim == "_id"
                || wf_trim == "_score"
                || wf_trim.contains('\0')
            {
                return Err(format!(
                    "complete.weight_field must name a numeric field, not {:?}",
                    wf
                ));
            }
        }
        if self.size == 0 || self.size > MAX_COMPLETE_SIZE {
            return Err(format!(
                "complete.size must be between 1 and {MAX_COMPLETE_SIZE}, got {}",
                self.size
            ));
        }
        Ok(())
    }
}

/// One distinct suggestion returned by `POST /complete` (#945).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompletionItem {
    pub value: String,
    pub weight: f64,
    pub doc_count: u64,
}

/// Response body of `POST /v1/namespaces/{namespace}/complete` (#945).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CompleteResponse {
    pub completions: Vec<CompletionItem>,
    /// True when at least one segment had more distinct matching values than
    /// the per-segment scan cap.
    pub truncated: bool,
    /// Acknowledged-but-unindexed documents scanned under strong consistency.
    #[serde(default)]
    pub exhaustive_search_count: u64,
}

fn default_max_expansions() -> usize {
    DEFAULT_PREFIX_MAX_EXPANSIONS
}

fn default_transpositions() -> bool {
    true
}

/// The `match_bool_prefix` clause of a search request (#945).
///
/// ```json
/// "match_bool_prefix": {
///   "field": "name",
///   "query": "chicken ko",
///   "operator": "and",
///   "fuzziness": "auto",
///   "max_expansions": 50
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatchBoolPrefixQuery {
    /// The `Text` field to match in (`""`, `_all` or `*` = combined index).
    /// Supports an optional boost (`"name^2"`). Ignored when `fields` is non-empty.
    #[serde(default)]
    pub field: String,
    /// Restrict to several `Text` fields, each optionally boosted
    /// (`["name^2", "description"]`). Overrides `field` when non-empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<String>,
    /// The text to match. Leading tokens score with BM25; the last token is
    /// expanded as a prefix.
    pub query: String,
    /// How leading tokens and the prefix token combine (`"and"` or `"or"`).
    /// `None` inherits the request's `operator` (or namespace default / `"and"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<QueryOperator>,
    /// Optional typo tolerance applied to the last (prefix) token (`0`, `1`,
    /// `2`, `"auto"` or `"auto:low,high"`). `None` requires an exact prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fuzziness: Option<Fuzziness>,
    /// Leading characters of the prefix token that must match exactly when
    /// `fuzziness` is set (default `0`).
    #[serde(default)]
    pub prefix_length: usize,
    /// Count swapping two adjacent characters as one edit when `fuzziness` is
    /// set (default `true`).
    #[serde(default = "default_transpositions")]
    pub transpositions: bool,
    /// Most dictionary terms the last token expands to per segment
    /// (default 50, max 1024). Exact match and higher-frequency terms are
    /// preferred when capped.
    #[serde(default = "default_max_expansions")]
    pub max_expansions: usize,
}

impl MatchBoolPrefixQuery {
    pub fn validate(&self) -> Result<(), String> {
        if self.query.trim().is_empty() {
            return Err("match_bool_prefix.query must not be empty".into());
        }
        if self.max_expansions == 0 || self.max_expansions > MAX_PREFIX_MAX_EXPANSIONS {
            return Err(format!(
                "match_bool_prefix.max_expansions must be between 1 and {MAX_PREFIX_MAX_EXPANSIONS}, got {}",
                self.max_expansions
            ));
        }
        if !self.fields.is_empty() {
            let normalized: Vec<String> = self
                .fields
                .iter()
                .map(|f| normalize_all_field_spec(f))
                .collect();
            fields::parse_field_boosts(&normalized)?;
        } else {
            let trimmed = self.field.trim();
            if !trimmed.is_empty() && trimmed != "*" && trimmed != ALL_FIELD {
                let normalized = normalize_all_field_spec(trimmed);
                fields::parse_field_boosts(std::slice::from_ref(&normalized))?;
            }
        }
        Ok(())
    }

    /// Parsed per-field boosts when the clause names specific fields (or
    /// explicit boosts), or `None` when it searches the combined index with
    /// default weight 1.0.
    pub fn field_boosts(&self) -> Option<Vec<FieldBoost>> {
        if !self.fields.is_empty() {
            let normalized: Vec<String> = self
                .fields
                .iter()
                .map(|f| normalize_all_field_spec(f))
                .collect();
            let parsed = fields::parse_field_boosts(&normalized).ok()?;
            if parsed.len() == 1 && parsed[0].is_all() && parsed[0].boost == 1.0 {
                return None;
            }
            return Some(parsed);
        }
        let trimmed = self.field.trim();
        if trimmed.is_empty() || trimmed == "*" || trimmed == ALL_FIELD {
            return None;
        }
        let normalized = normalize_all_field_spec(trimmed);
        let parsed = fields::parse_field_boosts(std::slice::from_ref(&normalized)).ok()?;
        if parsed.len() == 1 && parsed[0].is_all() && parsed[0].boost == 1.0 {
            return None;
        }
        Some(parsed)
    }

    /// Expansion parameters for the last (prefix) token.
    pub fn params_for(&self, token: &str) -> ExpandParams {
        let max_edits = match self.fuzziness {
            Some(f) => f.max_edits(token.chars().count()),
            None => 0,
        };
        ExpandParams {
            max_edits,
            prefix_length: self.prefix_length,
            transpositions: self.transpositions,
            max_expansions: self.max_expansions,
        }
    }
}

fn normalize_all_field_spec(spec: &str) -> String {
    let trimmed = spec.trim();
    if let Some(rest) = trimmed.strip_prefix("*^") {
        format!("{ALL_FIELD}^{rest}")
    } else if trimmed == "*" {
        ALL_FIELD.to_string()
    } else {
        trimmed.to_string()
    }
}

/// One dictionary key matched by prefix or fuzzy-prefix expansion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrefixExpansion {
    pub key: String,
    pub edits: u8,
    pub exact: bool,
}

/// Result of expanding a prefix token against one segment's dictionary.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PrefixExpandResult {
    pub expansions: Vec<PrefixExpansion>,
    /// True when more dictionary terms matched than `max_expansions` (or the
    /// per-segment ranking scan cap was reached).
    pub truncated: bool,
}

/// Ranking entry kept in a bounded heap while scanning matching prefix terms.
///
/// Priority (best first):
/// 1. fewest `edits` (`0` before `1` before `2`)
/// 2. `exact == true` before strict prefixes
/// 3. largest `weight` (`postings_len`, proxy for document frequency)
/// 4. shortest / lexicographically earliest `key`
///
/// `Ord` is inverted relative to priority so a `BinaryHeap<WorstFirst>` pops
/// the worst retained candidate when full.
#[derive(Debug, Clone, Eq, PartialEq)]
struct WorstFirst {
    edits: u8,
    not_exact: bool,
    weight: u32,
    key: String,
}

impl Ord for WorstFirst {
    fn cmp(&self, other: &Self) -> Ordering {
        // Larger `WorstFirst` = WORSE candidate = popped first by max-heap.
        self.edits
            .cmp(&other.edits)
            .then_with(|| self.not_exact.cmp(&other.not_exact))
            .then_with(|| other.weight.cmp(&self.weight))
            .then_with(|| self.key.cmp(&other.key))
    }
}

impl PartialOrd for WorstFirst {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Bounded candidate selector shared by blocked and sorted prefix expanders.
pub struct PrefixTopK {
    limit: usize,
    heap: BinaryHeap<WorstFirst>,
    truncated: bool,
}

impl PrefixTopK {
    pub fn new(limit: usize) -> Self {
        let limit = limit.max(1);
        Self {
            limit,
            heap: BinaryHeap::with_capacity(limit.min(MAX_PREFIX_MAX_EXPANSIONS) + 1),
            truncated: false,
        }
    }

    pub fn push(&mut self, key: String, edits: u8, exact: bool, weight: u32) {
        let item = WorstFirst {
            edits,
            not_exact: !exact,
            weight,
            key,
        };
        if self.heap.len() < self.limit {
            self.heap.push(item);
        } else {
            self.truncated = true;
            if let Some(worst) = self.heap.peek() {
                if item < *worst {
                    self.heap.pop();
                    self.heap.push(item);
                }
            }
        }
    }

    pub fn mark_truncated(&mut self) {
        self.truncated = true;
    }

    pub fn finish(self) -> PrefixExpandResult {
        let mut items: Vec<WorstFirst> = self.heap.into_vec();
        items.sort_unstable_by(|a, b| {
            a.edits
                .cmp(&b.edits)
                .then_with(|| a.not_exact.cmp(&b.not_exact))
                .then_with(|| Reverse(a.weight).cmp(&Reverse(b.weight)))
                .then_with(|| a.key.cmp(&b.key))
        });
        PrefixExpandResult {
            expansions: items
                .into_iter()
                .map(|item| PrefixExpansion {
                    key: item.key,
                    edits: item.edits,
                    exact: !item.not_exact,
                })
                .collect(),
            truncated: self.truncated,
        }
    }
}

fn partition_point<T: SortedTerms + ?Sized>(
    dict: &T,
    mut lo: usize,
    mut hi: usize,
    pred: impl Fn(&str) -> bool,
) -> usize {
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if pred(dict.term(mid)) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Exact prefix expansion over a sorted term table (`SortedTerms`), preferring
/// the exact term first, then the highest-weight (`postings_len`) terms.
pub fn expand_prefix_sorted<T: SortedTerms + ?Sized>(
    dict: &T,
    key_prefix: &str,
    max_expansions: usize,
    weight_at: impl Fn(usize) -> u32,
) -> PrefixExpandResult {
    if key_prefix.is_empty() {
        return PrefixExpandResult::default();
    }
    let n = dict.term_count();
    let mut lo = partition_point(dict, 0, n, |t| t < key_prefix);
    if !key_prefix.starts_with('\0') {
        lo = lo.max(partition_point(dict, 0, n, |t| t.starts_with('\0')));
    }
    let mut top = PrefixTopK::new(max_expansions);
    let mut scanned = 0usize;
    let mut i = lo;
    while i < n {
        let term = dict.term(i);
        if !term.starts_with(key_prefix) {
            break;
        }
        if scanned >= PREFIX_RANK_SCAN_LIMIT {
            top.mark_truncated();
            break;
        }
        top.push(term.to_string(), 0, term == key_prefix, weight_at(i));
        scanned += 1;
        i += 1;
    }
    top.finish()
}

/// Expand `token` under `key_prefix` as an exact or fuzzy prefix against a
/// sorted term table.
///
/// A dictionary term `t` matches with edit distance `d <= max_edits` when some
/// prefix `t[..p]` is within `d` OSA/Levenshtein edits of `token` (requiring
/// `d < token.chars().count().min(p)` for non-exact matches so short tokens
/// cannot match unrelated terms by replacing every character).
pub fn expand_fuzzy_prefix<T: SortedTerms + ?Sized>(
    dict: &T,
    key_prefix: &str,
    token: &str,
    params: &ExpandParams,
    weight_at: impl Fn(usize) -> u32,
) -> PrefixExpandResult {
    let q: Vec<char> = token.chars().collect();
    if q.is_empty() {
        return PrefixExpandResult::default();
    }
    let k = params.max_edits.min(MAX_FUZZY_EDITS);
    if k == 0 {
        let mut full = String::with_capacity(key_prefix.len() + token.len());
        full.push_str(key_prefix);
        full.push_str(token);
        return expand_prefix_sorted(dict, &full, params.max_expansions, weight_at);
    }

    let plen = params.prefix_length.min(q.len());
    let mut search_prefix = String::with_capacity(key_prefix.len() + token.len());
    search_prefix.push_str(key_prefix);
    search_prefix.extend(&q[..plen]);
    let exact_key = format!("{key_prefix}{token}");
    let qs = &q[plen..];
    let m = qs.len();

    let n = dict.term_count();
    let mut lo = partition_point(dict, 0, n, |t| t < search_prefix.as_str());
    if key_prefix.is_empty() {
        lo = lo.max(partition_point(dict, 0, n, |t| t.starts_with('\0')));
    }
    let hi = partition_point(dict, lo, n, |t| t.starts_with(search_prefix.as_str()));

    let cap = k.saturating_add(1);
    let mut rows: Vec<Vec<u8>> = vec![(0..=m).map(|j| (j as u8).min(cap)).collect()];
    // `best_d[depth]` = best valid prefix edit distance seen at depths 0..=depth.
    let init_best = if m == 0 { 0 } else { cap };
    let mut best_d: Vec<u8> = vec![init_best];
    let mut path: Vec<char> = Vec::new();
    let mut top = PrefixTopK::new(params.max_expansions);

    // Always evaluate exact prefix matches first so they are guaranteed to be
    // seen even if the fuzzy walk hits the scan cap on an earlier subtree.
    let exact_lo = partition_point(dict, lo, hi, |t| t < exact_key.as_str());
    let mut exact_hi = exact_lo;
    let mut exact_scanned = 0usize;
    while exact_hi < hi {
        let term = dict.term(exact_hi);
        if !term.starts_with(exact_key.as_str()) {
            break;
        }
        if exact_scanned >= PREFIX_RANK_SCAN_LIMIT {
            top.mark_truncated();
            break;
        }
        top.push(term.to_string(), 0, term == exact_key, weight_at(exact_hi));
        exact_scanned += 1;
        exact_hi += 1;
    }
    // Skip any remaining exact-prefix terms in the fuzzy walk below.
    let exact_range_end =
        partition_point(dict, exact_hi, hi, |t| t.starts_with(exact_key.as_str()));

    let mut fuzzy_scanned = 0usize;
    let mut i = lo;
    while i < hi {
        if i == exact_lo && exact_lo < exact_range_end {
            i = exact_range_end;
            continue;
        }
        let term = dict.term(i);
        let suffix = &term[search_prefix.len()..];

        let mut common = 0usize;
        let mut chars = suffix.chars();
        let mut pending: Option<char> = None;
        for &p in &path {
            match chars.next() {
                Some(c) if c == p => common += 1,
                other => {
                    pending = other;
                    break;
                }
            }
        }
        path.truncate(common);
        rows.truncate(common + 1);
        best_d.truncate(common + 1);

        let mut dead = false;
        let mut frozen = false;
        let rest = pending.into_iter().chain(chars);
        for c in rest {
            let depth = path.len();
            let prev = &rows[depth];
            let mut row = vec![0u8; m + 1];
            row[0] = ((depth + 1) as u8).min(cap);
            let mut row_min = row[0];
            for j in 1..=m {
                let cost = u8::from(qs[j - 1] != c);
                let mut v = (prev[j] + 1).min(row[j - 1] + 1).min(prev[j - 1] + cost);
                if params.transpositions
                    && depth >= 1
                    && j >= 2
                    && qs[j - 1] == path[depth - 1]
                    && qs[j - 2] == c
                {
                    v = v.min(rows[depth - 1][j - 2] + 1);
                }
                row[j] = v.min(cap);
                row_min = row_min.min(row[j]);
            }
            path.push(c);
            let new_depth = depth + 1;
            let d_here = row[m];
            let prefix_chars = plen + new_depth;
            let valid_here =
                d_here <= k && (d_here == 0 || (d_here as usize) < q.len().min(prefix_chars));
            let cur_best = best_d[depth].min(if valid_here { d_here } else { cap });
            rows.push(row);
            best_d.push(cur_best);

            if row_min > k {
                if cur_best > k {
                    dead = true;
                } else {
                    // Already matched an earlier prefix along `path`, and no
                    // deeper character can lower the edit distance further.
                    frozen = true;
                }
                break;
            }
        }

        if dead {
            let mut dead_prefix = search_prefix.clone();
            dead_prefix.extend(path.iter());
            i = partition_point(dict, i + 1, hi, |t| t.starts_with(dead_prefix.as_str()));
            continue;
        }

        let matched_d = *best_d.last().unwrap();
        if matched_d <= k {
            if frozen {
                // Harvest all terms sharing this frozen prefix at `matched_d`,
                // bounded by the scan budget.
                let mut matched_prefix = search_prefix.clone();
                matched_prefix.extend(path.iter());
                let sub_hi =
                    partition_point(dict, i, hi, |t| t.starts_with(matched_prefix.as_str()));
                for j in i..sub_hi {
                    if j >= exact_lo && j < exact_range_end {
                        continue;
                    }
                    if fuzzy_scanned >= PREFIX_RANK_SCAN_LIMIT {
                        top.mark_truncated();
                        break;
                    }
                    let t = dict.term(j);
                    top.push(t.to_string(), matched_d, t == exact_key, weight_at(j));
                    fuzzy_scanned += 1;
                }
                if fuzzy_scanned >= PREFIX_RANK_SCAN_LIMIT && sub_hi > i {
                    // Any remaining terms past the scan cap mark truncation.
                    top.mark_truncated();
                }
                i = sub_hi;
                continue;
            } else {
                if fuzzy_scanned >= PREFIX_RANK_SCAN_LIMIT {
                    top.mark_truncated();
                    break;
                }
                top.push(term.to_string(), matched_d, term == exact_key, weight_at(i));
                fuzzy_scanned += 1;
            }
        }
        i += 1;
    }

    top.finish()
}

/// Reference OSA/Levenshtein fuzzy-prefix distance between `query` and `term`:
/// the minimum valid edit distance between `query` and any prefix of `term`.
#[cfg(test)]
pub fn prefix_edit_distance(
    query: &str,
    term: &str,
    max_edits: u8,
    prefix_length: usize,
    transpositions: bool,
) -> Option<u8> {
    let q: Vec<char> = query.chars().collect();
    let t: Vec<char> = term.chars().collect();
    let pl = prefix_length.min(q.len());
    if t.len() < pl || t[..pl] != q[..pl] {
        return None;
    }
    let qs: String = q[pl..].iter().collect();
    let mut best: Option<u8> = None;
    let start_len = if qs.is_empty() { pl } else { pl + 1 };
    for end in start_len..=t.len() {
        let ts: String = t[pl..end].iter().collect();
        let d = crate::fuzzy::edit_distance(&qs, &ts, transpositions);
        if d <= max_edits as usize && (d == 0 || d < q.len().min(end)) {
            let d = d as u8;
            best = Some(best.map_or(d, |cur| cur.min(d)));
        }
    }
    best
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sorted(mut terms: Vec<&str>) -> Vec<&str> {
        terms.sort_unstable();
        terms.dedup();
        terms
    }

    #[test]
    fn match_bool_prefix_validates_and_parses_fields() {
        let q: MatchBoolPrefixQuery =
            serde_json::from_str(r#"{"field": "name^2", "query": "chicken ko"}"#).unwrap();
        assert!(q.validate().is_ok());
        assert_eq!(q.max_expansions, DEFAULT_PREFIX_MAX_EXPANSIONS);
        assert_eq!(
            q.field_boosts().unwrap(),
            vec![FieldBoost {
                field: "name".into(),
                boost: 2.0
            }]
        );

        let all: MatchBoolPrefixQuery =
            serde_json::from_str(r#"{"field": "*", "query": "ko"}"#).unwrap();
        assert!(all.validate().is_ok());
        assert_eq!(all.field_boosts(), None);

        let bad_empty: MatchBoolPrefixQuery = serde_json::from_str(r#"{"query": "   "}"#).unwrap();
        assert!(bad_empty.validate().is_err());

        let bad_cap: MatchBoolPrefixQuery =
            serde_json::from_str(r#"{"query": "ko", "max_expansions": 0}"#).unwrap();
        assert!(bad_cap.validate().is_err());

        let bad_cap2: MatchBoolPrefixQuery =
            serde_json::from_str(r#"{"query": "ko", "max_expansions": 2000}"#).unwrap();
        assert!(bad_cap2.validate().is_err());
    }

    #[test]
    fn exact_prefix_prefers_exact_then_highest_weight_and_reports_truncation() {
        let dict = sorted(vec!["ko", "koala", "korma", "kottu", "kotturoti", "roti"]);
        let weights = |i: usize| match dict[i] {
            "ko" => 1,
            "koala" => 5,
            "korma" => 80,
            "kottu" => 200,
            "kotturoti" => 40,
            _ => 10,
        };
        let capped = expand_prefix_sorted(&dict, "ko", 3, weights);
        assert!(capped.truncated);
        assert_eq!(
            capped
                .expansions
                .iter()
                .map(|e| (e.key.as_str(), e.exact))
                .collect::<Vec<_>>(),
            vec![("ko", true), ("kottu", false), ("korma", false)]
        );

        let full = expand_prefix_sorted(&dict, "ko", 10, weights);
        assert!(!full.truncated);
        assert_eq!(full.expansions.len(), 5);
    }

    #[test]
    fn fuzzy_prefix_matches_typos_and_prioritizes_exact_prefixes() {
        let dict = sorted(vec![
            "chicken",
            "korma",
            "kot",
            "kottu",
            "kotturoti",
            "kotu",
            "mottu",
            "zebra",
        ]);
        let params = ExpandParams {
            max_edits: 1,
            prefix_length: 0,
            transpositions: true,
            max_expansions: 50,
        };
        let res = expand_fuzzy_prefix(&dict, "", "kott", &params, |_| 10);
        assert!(!res.truncated);
        let keys: Vec<(&str, u8)> = res
            .expansions
            .iter()
            .map(|e| (e.key.as_str(), e.edits))
            .collect();
        // Exact prefixes ("kottu", "kotturoti") come first with 0 edits;
        // 1-edit prefix matches ("kot", "kotu", "mottu") follow.
        assert_eq!(
            keys,
            vec![
                ("kottu", 0),
                ("kotturoti", 0),
                ("kot", 1),
                ("kotu", 1),
                ("mottu", 1),
            ]
        );
    }

    #[test]
    fn fuzzy_prefix_walk_matches_brute_force_oracle() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let letters = ['a', 'b', 'c', 'd', 'é'];
        let owned: Vec<String> = (0..1500)
            .map(|_| {
                let len = 1 + (next() % 8) as usize;
                (0..len)
                    .map(|_| letters[(next() % letters.len() as u64) as usize])
                    .collect()
            })
            .collect();
        let dict = sorted(owned.iter().map(String::as_str).collect());
        for token in ["abc", "dacb", "ééa", "a", "bbbb", "cadé"] {
            for edits in 0..=2u8 {
                for prefix_length in [0usize, 1, 2] {
                    for transpositions in [true, false] {
                        let params = ExpandParams {
                            max_edits: edits,
                            prefix_length,
                            transpositions,
                            max_expansions: usize::MAX / 2,
                        };
                        let got = expand_fuzzy_prefix(&dict, "", token, &params, |_| 1);
                        let mut want: Vec<(&str, u8, bool)> = dict
                            .iter()
                            .filter_map(|t| {
                                prefix_edit_distance(token, t, edits, prefix_length, transpositions)
                                    .map(|d| (*t, d, *t == token))
                            })
                            .collect();
                        want.sort_by(|a, b| {
                            a.1.cmp(&b.1)
                                .then_with(|| (!a.2).cmp(&!b.2))
                                .then_with(|| a.0.cmp(b.0))
                        });
                        let got_tuples: Vec<(&str, u8, bool)> = got
                            .expansions
                            .iter()
                            .map(|e| (e.key.as_str(), e.edits, e.exact))
                            .collect();
                        assert_eq!(
                            got_tuples, want,
                            "token={token} edits={edits} prefix_length={prefix_length} transpositions={transpositions}"
                        );
                    }
                }
            }
        }
    }
}
