//! The `spans` filter clause (#716): positional span queries over a
//! `Text` field's postings, OpenSearch's `span_*` / `intervals` queries.
//!
//! A query first resolves to the postings of its leaves (a `prefix` /
//! `wildcard` expands against this segment's dictionary), then to the
//! documents that could match (a `near` needs every clause, an `or` any),
//! and only for those documents to their spans: half-open position runs
//! `[start, end)`, one position per term. `near` walks its clauses' spans
//! the way Lucene's `NearSpansOrdered` / `NearSpansUnordered` do, so the
//! matches (and the spans a nested query sees) are Lucene's.

use std::collections::BTreeMap;

use kosha_core::{
    DocSet, KoshaError, SpanMultiTerm, SpanQuery, SpansFilter, DEFAULT_SPAN_EXPANSIONS,
};

use crate::{PostingsRef, SegmentReader};

type Span = (u32, u32);
type DocSpans = BTreeMap<u32, Vec<Span>>;

enum Node<'a> {
    /// Any of these terms' occurrences.
    Terms(Vec<PostingsRef<'a>>),
    Near {
        clauses: Vec<Node<'a>>,
        slop: Option<u32>,
        in_order: bool,
    },
    Or(Vec<Node<'a>>),
    Not {
        include: Box<Node<'a>>,
        exclude: Box<Node<'a>>,
        pre: i32,
        post: i32,
    },
    First {
        inner: Box<Node<'a>>,
        end: u32,
    },
}

impl SegmentReader {
    pub(crate) fn spans_filter(&self, clause: &SpansFilter) -> Result<DocSet, KoshaError> {
        let doc_count = self.doc_count();
        let node = self.span_node(&clause.field, &clause.query)?;
        let candidates = node.docs(doc_count);
        let mut set = DocSet::empty(doc_count);
        if candidates.is_empty() {
            return Ok(set);
        }
        for doc in node.spans(&candidates).into_keys() {
            set.insert(doc);
        }
        Ok(set)
    }

    fn span_node(&self, field: &str, query: &SpanQuery) -> Result<Node<'_>, KoshaError> {
        Ok(match query {
            SpanQuery::Term(token) => Node::Terms(self.span_term(field, token)?),
            SpanQuery::Match(m) => {
                let tokens = self.clause_tokens(field, &[], Some(&m.text));
                let mut clauses = Vec::with_capacity(tokens.len());
                for (token, _) in &tokens {
                    clauses.push(Node::Terms(self.span_term(field, token)?));
                }
                match clauses.len() {
                    0 => Node::Terms(Vec::new()),
                    1 => clauses.pop().expect("one clause"),
                    _ => Node::Near {
                        clauses,
                        slop: self.span_slop(m.slop),
                        in_order: m.ordered,
                    },
                }
            }
            SpanQuery::Prefix(m) => {
                let value = self.span_value(field, m);
                Node::Terms(self.span_expand(field, &value, None, m.max_expansions)?)
            }
            SpanQuery::Wildcard(m) => {
                let value = self.span_value(field, m);
                let literal = wildcard_literal_prefix(&value);
                Node::Terms(self.span_expand(field, &literal, Some(&value), m.max_expansions)?)
            }
            SpanQuery::Near(n) => Node::Near {
                clauses: n
                    .clauses
                    .iter()
                    .map(|c| self.span_node(field, c))
                    .collect::<Result<_, _>>()?,
                slop: self.span_slop(n.slop),
                in_order: n.in_order,
            },
            SpanQuery::Or(clauses) => Node::Or(
                clauses
                    .iter()
                    .map(|c| self.span_node(field, c))
                    .collect::<Result<_, _>>()?,
            ),
            SpanQuery::Not(n) => Node::Not {
                include: Box::new(self.span_node(field, &n.include)?),
                exclude: Box::new(self.span_node(field, &n.exclude)?),
                pre: n.pre,
                post: n.post,
            },
            SpanQuery::First(f) => Node::First {
                inner: Box::new(self.span_node(field, &f.query)?),
                end: f.end,
            },
        })
    }

    /// `slop` clamped below the gap between two `Text` values, so that a
    /// span never joins two values (or fields) of a document, whatever
    /// the slop.
    fn span_slop(&self, slop: Option<u32>) -> Option<u32> {
        let Some(index) = self.field_index() else {
            return slop;
        };
        let max = index.position_gap.saturating_sub(1);
        Some(slop.map_or(max, |s| s.min(max)))
    }

    fn span_value(&self, field: &str, m: &SpanMultiTerm) -> String {
        if m.normalize && self.field_analyzer(field).lowercases() {
            m.value.to_lowercase()
        } else {
            m.value.clone()
        }
    }

    fn span_term(&self, field: &str, token: &str) -> Result<Vec<PostingsRef<'_>>, KoshaError> {
        let Some(key) = self.token_key(field, token) else {
            return Ok(Vec::new());
        };
        Ok(self.read_postings(&key)?.into_iter().collect())
    }

    /// The postings of every indexed term in `field` starting with
    /// `prefix` (and matching the wildcard `pattern`, if any).
    fn span_expand(
        &self,
        field: &str,
        prefix: &str,
        pattern: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<PostingsRef<'_>>, KoshaError> {
        let Some(key_prefix) = self.token_key(field, prefix) else {
            return Ok(Vec::new());
        };
        let strip = key_prefix.len() - prefix.len();
        let limit = limit.unwrap_or(DEFAULT_SPAN_EXPANSIONS);
        let keys = self.keys_with_prefix_matching(&key_prefix, limit, |k| {
            // The combined index: per-field keys start with NUL.
            (strip != 0 || !k.starts_with('\0'))
                && pattern.is_none_or(|p| wildcard_matches(p, &k[strip..]))
        });
        let Some(keys) = keys else {
            let (kind, value) = match pattern {
                Some(p) => ("wildcard", p),
                None => ("prefix", prefix),
            };
            return Err(KoshaError::InvalidQuery(format!(
                "`spans` {kind} {value:?} matches more than {limit} terms in one segment; \
                 narrow it or raise `max_expansions`"
            )));
        };
        let mut out = Vec::with_capacity(keys.len());
        for key in &keys {
            if let Some(postings) = self.read_postings(key)? {
                out.push(postings);
            }
        }
        Ok(out)
    }
}

impl Node<'_> {
    /// The documents that can match: those with every `near` clause and
    /// any `or` clause.
    fn docs(&self, doc_count: u32) -> DocSet {
        match self {
            Node::Terms(lists) => {
                let mut set = DocSet::empty(doc_count);
                for p in lists.iter().flat_map(|l| l.iter()) {
                    if p.doc_id < doc_count {
                        set.insert(p.doc_id);
                    }
                }
                set
            }
            Node::Near { clauses, .. } => {
                let mut set = DocSet::full(doc_count);
                for clause in clauses {
                    set.intersect_with(&clause.docs(doc_count));
                    if set.is_empty() {
                        break;
                    }
                }
                set
            }
            Node::Or(clauses) => {
                let mut set = DocSet::empty(doc_count);
                for clause in clauses {
                    set.union_with(&clause.docs(doc_count));
                }
                set
            }
            Node::Not { include, .. } => include.docs(doc_count),
            Node::First { inner, .. } => inner.docs(doc_count),
        }
    }

    /// Each candidate document's spans, sorted by start then end, for the
    /// documents that have any.
    fn spans(&self, candidates: &DocSet) -> DocSpans {
        let mut out = DocSpans::new();
        match self {
            Node::Terms(lists) => {
                for p in lists.iter().flat_map(|l| l.iter()) {
                    if p.doc_id < candidates.universe() && candidates.contains(p.doc_id) {
                        out.entry(p.doc_id)
                            .or_default()
                            .extend(p.positions.iter().map(|&x| (x, x.saturating_add(1))));
                    }
                }
                if lists.len() > 1 {
                    out.values_mut().for_each(sort_dedup);
                }
            }
            Node::Or(clauses) => {
                for clause in clauses {
                    for (doc, spans) in clause.spans(candidates) {
                        out.entry(doc).or_default().extend(spans);
                    }
                }
                out.values_mut().for_each(sort_dedup);
            }
            Node::Near {
                clauses,
                slop,
                in_order,
            } => {
                let mut per_clause: Vec<DocSpans> = Vec::with_capacity(clauses.len());
                for clause in clauses {
                    let spans = clause.spans(candidates);
                    if spans.is_empty() {
                        return out;
                    }
                    per_clause.push(spans);
                }
                let (first, rest) = per_clause.split_first().expect("near has clauses");
                'docs: for (&doc, spans) in first {
                    let mut lists: Vec<&[Span]> = Vec::with_capacity(per_clause.len());
                    lists.push(spans);
                    for other in rest {
                        match other.get(&doc) {
                            Some(s) => lists.push(s),
                            None => continue 'docs,
                        }
                    }
                    let matched = if *in_order {
                        near_ordered(&lists, *slop)
                    } else {
                        near_unordered(&lists, *slop)
                    };
                    if !matched.is_empty() {
                        out.insert(doc, matched);
                    }
                }
            }
            Node::Not {
                include,
                exclude,
                pre,
                post,
            } => {
                let excluded = exclude.spans(candidates);
                for (doc, mut spans) in include.spans(candidates) {
                    if let Some(ex) = excluded.get(&doc) {
                        spans.retain(|&(start, end)| {
                            let lo = i64::from(start) - i64::from(*pre);
                            let hi = i64::from(end) + i64::from(*post);
                            !ex.iter()
                                .any(|&(s, e)| i64::from(s) < hi && i64::from(e) > lo)
                        });
                    }
                    if !spans.is_empty() {
                        out.insert(doc, spans);
                    }
                }
            }
            Node::First { inner, end } => {
                for (doc, mut spans) in inner.spans(candidates) {
                    spans.retain(|&(_, e)| e <= *end);
                    if !spans.is_empty() {
                        out.insert(doc, spans);
                    }
                }
            }
        }
        out
    }
}

fn sort_dedup(spans: &mut Vec<Span>) {
    spans.sort_unstable();
    spans.dedup();
}

/// Lucene's `NearSpansOrdered`: for each span of the first clause, every
/// later clause takes its next span starting at or after the previous
/// one's end (positions only move forward), and the gaps between them
/// sum to at most `slop`.
fn near_ordered(lists: &[&[Span]], slop: Option<u32>) -> Vec<Span> {
    let mut idx = vec![0usize; lists.len()];
    let mut out = Vec::new();
    'first: for &(start, end) in lists[0] {
        let mut prev_end = end;
        let mut gaps: u64 = 0;
        for i in 1..lists.len() {
            while idx[i] < lists[i].len() && lists[i][idx[i]].0 < prev_end {
                idx[i] += 1;
            }
            let Some(&(s, e)) = lists[i].get(idx[i]) else {
                break 'first;
            };
            gaps += u64::from(s - prev_end);
            prev_end = e;
        }
        if slop.is_none_or(|slop| gaps <= u64::from(slop)) {
            out.push((start, prev_end));
        }
    }
    sort_dedup(&mut out);
    out
}

/// Lucene's `NearSpansUnordered`: one current span per clause, a match
/// when the window from the smallest start to the largest end holds at
/// most `slop` positions besides the spans' own; then the clause with the
/// smallest span advances. Spans may overlap.
fn near_unordered(lists: &[&[Span]], slop: Option<u32>) -> Vec<Span> {
    let mut idx = vec![0usize; lists.len()];
    let mut out = Vec::new();
    loop {
        let mut min = 0;
        let mut max_end = 0u32;
        let mut total: i64 = 0;
        for (i, list) in lists.iter().enumerate() {
            let (s, e) = list[idx[i]];
            total += i64::from(e - s);
            max_end = max_end.max(e);
            if (s, e) < lists[min][idx[min]] {
                min = i;
            }
        }
        let min_start = lists[min][idx[min]].0;
        let width = i64::from(max_end - min_start);
        if slop.is_none_or(|slop| width - total <= i64::from(slop)) {
            out.push((min_start, max_end));
        }
        idx[min] += 1;
        if idx[min] == lists[min].len() {
            break;
        }
    }
    sort_dedup(&mut out);
    out
}

/// The literal text before a wildcard pattern's first `*` / `?`.
fn wildcard_literal_prefix(pattern: &str) -> String {
    let mut out = String::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '*' | '?' => break,
            '\\' => match chars.next() {
                Some(next) => out.push(next),
                None => out.push('\\'),
            },
            c => out.push(c),
        }
    }
    out
}

#[derive(Clone, Copy, PartialEq)]
enum Tok {
    Lit(char),
    One,
    Any,
}

/// Whether `text` matches a wildcard `pattern`: `*` any run of
/// characters, `?` one character, `\` escapes the next.
fn wildcard_matches(pattern: &str, text: &str) -> bool {
    let mut toks = Vec::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        toks.push(match c {
            '*' => Tok::Any,
            '?' => Tok::One,
            '\\' => Tok::Lit(chars.next().unwrap_or('\\')),
            c => Tok::Lit(c),
        });
    }
    let text: Vec<char> = text.chars().collect();
    let (mut t, mut p) = (0usize, 0usize);
    let mut star: Option<(usize, usize)> = None;
    while t < text.len() {
        match toks.get(p) {
            Some(Tok::Lit(c)) if *c == text[t] => {
                t += 1;
                p += 1;
            }
            Some(Tok::One) => {
                t += 1;
                p += 1;
            }
            Some(Tok::Any) => {
                star = Some((p, t));
                p += 1;
            }
            _ => match star {
                Some((sp, st)) => {
                    p = sp + 1;
                    t = st + 1;
                    star = Some((sp, st + 1));
                }
                None => return false,
            },
        }
    }
    toks[p..].iter().all(|t| *t == Tok::Any)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcards() {
        assert!(wildcard_matches("qu*k", "quick"));
        assert!(wildcard_matches("qu?ck", "quick"));
        assert!(!wildcard_matches("qu?k", "quick"));
        assert!(wildcard_matches("*", ""));
        assert!(wildcard_matches("a\\*b", "a*b"));
        assert!(!wildcard_matches("a\\*b", "axb"));
        assert!(wildcard_matches("*ab*cd", "xxabyycd"));
        assert_eq!(wildcard_literal_prefix("con\\*tr*act"), "con*tr");
    }

    #[test]
    fn ordered_near_is_lucene_greedy() {
        let a = [(0, 1), (5, 6)];
        let b = [(2, 3), (7, 8)];
        assert_eq!(near_ordered(&[&a, &b], Some(1)), vec![(0, 3), (5, 8)]);
        assert_eq!(near_ordered(&[&a, &b], Some(0)), Vec::<Span>::new());
        // Reversed order never matches in order.
        assert_eq!(near_ordered(&[&b, &a], Some(10)), vec![(2, 6)]);
        assert_eq!(near_ordered(&[&a, &a], Some(4)), vec![(0, 6)]);
    }

    #[test]
    fn unordered_near_allows_either_order() {
        let a = [(5, 6)];
        let b = [(2, 3)];
        assert_eq!(near_unordered(&[&a, &b], Some(2)), vec![(2, 6)]);
        assert_eq!(near_unordered(&[&a, &b], Some(1)), Vec::<Span>::new());
        assert_eq!(near_unordered(&[&a, &b], None), vec![(2, 6)]);
    }
}
