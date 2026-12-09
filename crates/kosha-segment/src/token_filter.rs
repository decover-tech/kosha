//! Token filter clauses: `contains_tokens` and `contains_token_sequence`.
//!
//! Every other filter clause is answered from the filter columns (or a
//! legacy `filters.bin`). These two test a `Text` field's indexed tokens,
//! so they are answered from the segment's postings instead: a field's own
//! postings under [`kosha_core::fields::field_term_key`] on a segment with
//! per-field indexes (#249), the combined index of every `Text` field on
//! an older segment or when the clause names `_all`.
//!
//! [`SegmentReader::evaluate_filter`] routes a clause holding either of
//! them here. A `bool` is combined with exactly the rules of
//! [`crate::filter_eval`] (`must` narrows, `must_not` subtracts, `should`
//! needs `max(1, minimum_should_match)` of its clauses), and every clause
//! without a token clause inside it goes back to the column evaluator, so
//! a mixed filter answers each part from where it lives.
//!
//! Tokens are matched as indexed terms, without analysis: the caller sends
//! them the way the field's analyzer wrote them.

use std::collections::{HashMap, HashSet};

use kosha_core::{
    is_all_field, token_filter_key, AnalyzerSpec, BoolFilter, ContainsTokenSequenceFilter,
    ContainsTokensFilter, DocSet, FilterClause, KoshaError, TokenMatchMode,
};

use crate::{PostingsRef, SegmentReader};

/// Most dictionary terms one `last_as_prefix` token may expand to in one
/// segment. Past it the clause is refused rather than reading thousands
/// of postings lists for a one- or two-letter prefix.
pub const MAX_PREFIX_EXPANSIONS: usize = 50_000;

impl SegmentReader {
    /// The documents of this segment that pass `clause`, which holds a
    /// token clause somewhere (see [`FilterClause::has_token_clause`]).
    pub(crate) fn evaluate_token_filter(
        &self,
        clause: &FilterClause,
    ) -> Result<DocSet, KoshaError> {
        match clause {
            FilterClause::ContainsTokens { contains_tokens } => {
                self.contains_tokens(contains_tokens)
            }
            FilterClause::ContainsTokenSequence {
                contains_token_sequence,
            } => self.contains_token_sequence(contains_token_sequence),
            FilterClause::Spans { spans } => self.spans_filter(spans),
            FilterClause::Ids { ids } => Ok(self.ids_filter(ids)),
            FilterClause::Bool { bool: b } if clause.has_token_clause() => self.token_bool(b),
            other => self.evaluate_plain_filter(other),
        }
    }

    /// The documents whose id is one of `ids.values`.
    fn ids_filter(&self, ids: &kosha_core::IdsFilter) -> DocSet {
        let wanted: std::collections::HashSet<&str> =
            ids.values.iter().map(String::as_str).collect();
        let mut set = DocSet::empty(self.doc_count());
        for seq in 0..self.doc_count() {
            if self
                .doc_meta(seq)
                .is_some_and(|meta| wanted.contains(meta.doc_id))
            {
                set.insert(seq);
            }
        }
        set
    }

    fn token_bool(&self, b: &BoolFilter) -> Result<DocSet, KoshaError> {
        let doc_count = self.doc_count();
        let mut set = DocSet::full(doc_count);
        for clause in &b.must {
            set.intersect_with(&self.evaluate_token_filter(clause)?);
            if set.is_empty() {
                return Ok(set);
            }
        }
        for clause in &b.must_not {
            set.subtract(&self.evaluate_token_filter(clause)?);
        }
        if !b.should.is_empty() {
            let need = b.minimum_should_match.max(1);
            if need == 1 {
                let mut any = DocSet::empty(doc_count);
                for clause in &b.should {
                    any.union_with(&self.evaluate_token_filter(clause)?);
                }
                set.intersect_with(&any);
            } else {
                let mut matched = vec![0u32; doc_count as usize];
                for clause in &b.should {
                    for doc_seq in self.evaluate_token_filter(clause)?.iter() {
                        matched[doc_seq as usize] += 1;
                    }
                }
                let mut enough = DocSet::empty(doc_count);
                for (doc_seq, count) in matched.into_iter().enumerate() {
                    if count as usize >= need {
                        enough.insert(doc_seq as u32);
                    }
                }
                set.intersect_with(&enough);
            }
        }
        Ok(set)
    }

    /// The inverted-index key of `token` in `field` on this segment, or
    /// `None` when the segment has per-field indexes and no token in
    /// `field` at all (so nothing can match).
    pub(crate) fn token_key(&self, field: &str, token: &str) -> Option<String> {
        if is_all_field(field) {
            return Some(token.to_string());
        }
        match self.field_index() {
            Some(index) => index
                .fields
                .contains_key(field)
                .then(|| token_filter_key(field, token)),
            // Before #249 every `Text` field shares one index.
            None => Some(token.to_string()),
        }
    }

    fn docs_of(&self, key: &str) -> Result<DocSet, KoshaError> {
        let mut set = DocSet::empty(self.doc_count());
        if let Some(postings) = self.read_postings(key)? {
            insert_postings(&mut set, self.doc_count(), &postings);
        }
        Ok(set)
    }

    /// Every dictionary key starting with `key_prefix`, in order.
    pub(crate) fn keys_with_prefix(&self, key_prefix: &str) -> Result<Vec<String>, KoshaError> {
        if let crate::InvertedAccess::Split(split) = self.inverted_loaded()? {
            if let crate::SplitToc::Blocked(toc) = &split.toc {
                return match toc.keys_with_prefix_bounded(
                    key_prefix,
                    MAX_PREFIX_EXPANSIONS,
                    |_| true,
                )? {
                    Some(keys) => Ok(keys),
                    None => Err(KoshaError::InvalidQuery(format!(
                        "`contains_tokens` prefix {:?} matches more than {MAX_PREFIX_EXPANSIONS} \
                         terms in one segment; use a longer prefix",
                        kosha_core::fields::bloom_term(key_prefix)
                    ))),
                };
            }
        }
        use kosha_core::fuzzy::SortedTerms;
        let dict = self.term_dictionary();
        let start = partition_point(&dict, 0, dict.term_count(), |t| t < key_prefix);
        let mut keys = Vec::new();
        for i in start..dict.term_count() {
            let term = dict.term(i);
            if !term.starts_with(key_prefix) {
                break;
            }
            if keys.len() == MAX_PREFIX_EXPANSIONS {
                return Err(KoshaError::InvalidQuery(format!(
                    "`contains_tokens` prefix {:?} matches more than {MAX_PREFIX_EXPANSIONS} \
                     terms in one segment; use a longer prefix",
                    kosha_core::fields::bloom_term(key_prefix)
                )));
            }
            keys.push(term.to_string());
        }
        Ok(keys)
    }

    /// The dictionary keys starting with `key_prefix` that `keep` accepts;
    /// `None` once more than `limit` are accepted. Unlike
    /// [`Self::keys_with_prefix`] the cap counts matches, not candidates.
    pub(crate) fn keys_with_prefix_matching(
        &self,
        key_prefix: &str,
        limit: usize,
        mut keep: impl FnMut(&str) -> bool,
    ) -> Option<Vec<String>> {
        if let Ok(crate::InvertedAccess::Split(split)) = self.inverted_loaded() {
            if let crate::SplitToc::Blocked(toc) = &split.toc {
                return match toc.keys_with_prefix_bounded(key_prefix, limit, keep) {
                    Ok(res) => res,
                    Err(_) => {
                        split.note_blob_read_failure();
                        Some(Vec::new())
                    }
                };
            }
        }
        use kosha_core::fuzzy::SortedTerms;
        let dict = self.term_dictionary();
        let start = partition_point(&dict, 0, dict.term_count(), |t| t < key_prefix);
        let mut keys = Vec::new();
        for i in start..dict.term_count() {
            let term = dict.term(i);
            if !term.starts_with(key_prefix) {
                break;
            }
            if keep(term) {
                if keys.len() == limit {
                    return None;
                }
                keys.push(term.to_string());
            }
        }
        Some(keys)
    }

    fn docs_with_prefix(&self, key_prefix: &str) -> Result<DocSet, KoshaError> {
        let mut set = DocSet::empty(self.doc_count());
        let keys = self.keys_with_prefix(key_prefix)?;
        for (_, postings) in self.read_postings_for_terms(&keys)? {
            insert_postings(&mut set, self.doc_count(), &postings);
        }
        Ok(set)
    }

    /// `field`'s analysis chain in this segment.
    pub(crate) fn field_analyzer(&self, field: &str) -> crate::analysis::Analyzer {
        let legacy = AnalyzerSpec::legacy();
        let spec = match self.footer().analysis.as_ref() {
            None => &legacy,
            Some(a) if is_all_field(field) => &a.default,
            Some(a) => a.fields.get(field).unwrap_or(&a.default),
        };
        crate::analysis::Analyzer::new(&spec.for_query())
    }

    /// A clause's tokens with their positions relative to the first: the
    /// literal `tokens` at 0, 1, 2, ..., or `text` run through the field's
    /// analyzer (a dropped stopword leaves a gap).
    pub(crate) fn clause_tokens(
        &self,
        field: &str,
        tokens: &[String],
        text: Option<&str>,
    ) -> Vec<(String, u32)> {
        match text {
            Some(text) => {
                let analyzed = self.field_analyzer(field).analyze_with_positions(text);
                let base = analyzed.first().map_or(0, |(_, p)| *p);
                analyzed
                    .into_iter()
                    .map(|(t, p)| (t, p.saturating_sub(base)))
                    .collect()
            }
            None => tokens
                .iter()
                .enumerate()
                .map(|(i, t)| (t.clone(), i as u32))
                .collect(),
        }
    }

    fn contains_tokens(&self, clause: &ContainsTokensFilter) -> Result<DocSet, KoshaError> {
        let doc_count = self.doc_count();
        let mut tokens: Vec<String> = self
            .clause_tokens(&clause.field, &clause.tokens, clause.text.as_deref())
            .into_iter()
            .map(|(t, _)| t)
            .collect();
        if clause.text.is_some() {
            let mut seen = HashSet::new();
            tokens.retain(|t| seen.insert(t.clone()));
        }
        if tokens.is_empty() {
            return Ok(DocSet::empty(doc_count));
        }
        let need = match clause.mode {
            TokenMatchMode::All => tokens.len(),
            TokenMatchMode::Any => clause.minimum_should_match.unwrap_or(1).max(1),
        };
        if need > tokens.len() {
            return Ok(DocSet::empty(doc_count));
        }
        let all = need == tokens.len();
        let mut counts = (need > 1 && !all).then(|| vec![0u32; doc_count as usize]);
        let last = tokens.len() - 1;
        let mut out: Option<DocSet> = None;
        for (i, token) in tokens.iter().enumerate() {
            let docs = match self.token_key(&clause.field, token) {
                None => DocSet::empty(doc_count),
                Some(key) if clause.last_as_prefix && i == last => self.docs_with_prefix(&key)?,
                Some(key) => self.docs_of(&key)?,
            };
            if let Some(counts) = counts.as_mut() {
                for doc in docs.iter() {
                    counts[doc as usize] += 1;
                }
                continue;
            }
            match &mut out {
                None => out = Some(docs),
                Some(acc) if all => acc.intersect_with(&docs),
                Some(acc) => acc.union_with(&docs),
            }
            if all && out.as_ref().is_some_and(DocSet::is_empty) {
                break;
            }
        }
        if let Some(counts) = counts {
            let mut set = DocSet::empty(doc_count);
            for (doc, count) in counts.into_iter().enumerate() {
                if count as usize >= need {
                    set.insert(doc as u32);
                }
            }
            return Ok(set);
        }
        Ok(out.unwrap_or_else(|| DocSet::empty(doc_count)))
    }

    fn contains_token_sequence(
        &self,
        clause: &ContainsTokenSequenceFilter,
    ) -> Result<DocSet, KoshaError> {
        let doc_count = self.doc_count();
        let tokens = self.clause_tokens(&clause.field, &clause.tokens, clause.text.as_deref());
        if tokens.is_empty() {
            return Ok(DocSet::empty(doc_count));
        }
        // One token is a sequence wherever it occurs: no positions needed.
        if let [(token, _)] = tokens.as_slice() {
            return match self.token_key(&clause.field, token) {
                Some(key) => self.docs_of(&key),
                None => Ok(DocSet::empty(doc_count)),
            };
        }
        let mut lists: Vec<PostingsRef<'_>> = Vec::with_capacity(tokens.len());
        for (token, _) in &tokens {
            let Some(key) = self.token_key(&clause.field, token) else {
                return Ok(DocSet::empty(doc_count));
            };
            match self.read_postings(&key)? {
                Some(postings) => lists.push(postings),
                None => return Ok(DocSet::empty(doc_count)),
            }
        }
        let offsets: Vec<u32> = tokens[1..].iter().map(|(_, p)| *p).collect();
        // Positions of each later token, by document.
        let later: Vec<HashMap<u32, &[u32]>> = lists[1..]
            .iter()
            .map(|postings| {
                postings
                    .iter()
                    .map(|p| (p.doc_id, p.positions.as_slice()))
                    .collect()
            })
            .collect();
        let mut set = DocSet::empty(doc_count);
        'docs: for first in lists[0].iter() {
            if first.doc_id >= doc_count {
                continue;
            }
            let mut rest = Vec::with_capacity(later.len());
            for positions in &later {
                match positions.get(&first.doc_id) {
                    Some(p) => rest.push(*p),
                    None => continue 'docs,
                }
            }
            if first
                .positions
                .iter()
                .any(|&start| sequence_at(start, &rest, &offsets, clause.slop))
            {
                set.insert(first.doc_id);
            }
        }
        Ok(set)
    }
}

/// Whether the later tokens of a sequence starting at `start` sit at
/// `start + offsets[i]`, give or take `slop` positions summed over the
/// tokens (each at its nearest occurrence not taken by `start` or an
/// earlier token, so a repeated query token needs a repeated occurrence).
fn sequence_at(start: u32, rest: &[&[u32]], offsets: &[u32], slop: u32) -> bool {
    if slop == 0 {
        return rest.iter().zip(offsets).all(|(positions, &offset)| {
            start
                .checked_add(offset)
                .is_some_and(|want| positions.contains(&want))
        });
    }
    // A token's slots must take distinct occurrences, and different tokens
    // never share one, so each token is matched on its own. For one token
    // the cheapest assignment keeps slot order (a 1-D matching).
    let mut cost: u64 = 0;
    let mut done = vec![false; rest.len()];
    for i in 0..rest.len() {
        if done[i] {
            continue;
        }
        let mut wants = Vec::new();
        for j in i..rest.len() {
            if !done[j] && (std::ptr::eq(rest[j], rest[i]) || rest[j] == rest[i]) {
                done[j] = true;
                wants.push(i64::from(start) + i64::from(offsets[j]));
            }
        }
        let (lo, hi) = (
            wants[0] - i64::from(slop),
            wants[wants.len() - 1] + i64::from(slop),
        );
        let mut positions: Vec<i64> = rest[i]
            .iter()
            .filter(|&&p| p != start)
            .map(|&p| i64::from(p))
            .filter(|p| (lo..=hi).contains(p))
            .collect();
        positions.sort_unstable();
        let Some(c) = ordered_match_cost(&wants, &positions) else {
            return false;
        };
        cost = cost.saturating_add(c);
        if cost > u64::from(slop) {
            return false;
        }
    }
    true
}

/// The least total displacement matching each of `wants` (ascending) to a
/// distinct one of `positions` (ascending), in order; `None` when there
/// are fewer positions than wants.
fn ordered_match_cost(wants: &[i64], positions: &[i64]) -> Option<u64> {
    let m = positions.len();
    if m < wants.len() {
        return None;
    }
    let mut prev = vec![0u64; m + 1];
    for (i, &w) in wants.iter().enumerate() {
        let mut cur = vec![u64::MAX; m + 1];
        for j in (i + 1)..=m {
            let take = prev[j - 1].saturating_add((positions[j - 1] - w).unsigned_abs());
            cur[j] = cur[j - 1].min(take);
        }
        prev = cur;
    }
    Some(prev[m])
}

fn insert_postings(set: &mut DocSet, len: u32, postings: &[kosha_core::Posting]) {
    for p in postings {
        if p.doc_id < len {
            set.insert(p.doc_id);
        }
    }
}

/// First index in `lo..hi` at which `pred` turns false.
fn partition_point(
    dict: &impl kosha_core::fuzzy::SortedTerms,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SegmentWriter;
    use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};
    use serde_json::json;
    use std::path::PathBuf;

    const VOCAB: [&str; 8] = [
        "alpha", "beta", "gamma", "delta", "alps", "alpine", "be", "zeta",
    ];
    const FIELDS: [&str; 2] = ["body", "title"];

    /// Every document: per field, its values, each a token list.
    type Doc = Vec<(String, Vec<Vec<String>>)>;

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-token-filter-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    /// A deterministic corpus (xorshift): 0-2 values per field, 0-6 tokens
    /// each, plus a keyword `matter` for mixing with column filters.
    fn corpus(n: usize) -> Vec<(Doc, String)> {
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = move |m: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % m
        };
        (0..n)
            .map(|_| {
                let doc = FIELDS
                    .iter()
                    .map(|&field| {
                        let values = (0..next(3))
                            .map(|_| {
                                (0..next(7))
                                    .map(|_| VOCAB[next(VOCAB.len() as u64) as usize].to_string())
                                    .collect()
                            })
                            .collect();
                        (field.to_string(), values)
                    })
                    .collect();
                (doc, format!("m{}", next(3)))
            })
            .collect()
    }

    fn build(name: &str, docs: &[(Doc, String)], field_index: bool) -> SegmentReader {
        let dir = temp_dir(name);
        let mut w =
            SegmentWriter::new(SegmentId("s".into()), dir.clone()).with_field_index(field_index);
        for (i, (doc, matter)) in docs.iter().enumerate() {
            let mut fields = vec![Field::keyword("matter", matter.clone())];
            for (field, values) in doc {
                for value in values {
                    if !value.is_empty() {
                        fields.push(Field::text(field, value.join(" ")));
                    }
                }
            }
            w.add_document(DocumentId(format!("d{i:04}")), fields);
        }
        w.finalize(Bm25Params::default()).unwrap();
        SegmentReader::open(dir).unwrap()
    }

    /// The values a clause on `field` sees: the field's own, or every
    /// field's when it reads the combined index.
    fn values<'a>(doc: &'a Doc, field: &str, combined: bool) -> Vec<&'a Vec<String>> {
        doc.iter()
            .filter(|(f, _)| combined || f == field)
            .flat_map(|(_, vs)| vs.iter())
            .collect()
    }

    fn reference_tokens(doc: &Doc, c: &ContainsTokensFilter, combined: bool) -> bool {
        let vals = values(doc, &c.field, combined);
        let last = c.tokens.len() - 1;
        let has = |i: usize, want: &str| {
            vals.iter().any(|v| {
                v.iter().any(|t| {
                    if c.last_as_prefix && i == last {
                        t.starts_with(want)
                    } else {
                        t == want
                    }
                })
            })
        };
        let mut hits = c.tokens.iter().enumerate().map(|(i, t)| has(i, t));
        match c.mode {
            TokenMatchMode::All => hits.all(|h| h),
            TokenMatchMode::Any => hits.any(|h| h),
        }
    }

    /// With per-field indexes, values are a position gap apart, so a
    /// sequence must sit inside one value. Before them (`gapless`) every
    /// value's positions restart at 0, so a sequence may also be stitched
    /// from tokens of different values at consecutive positions — the
    /// same as `match_phrase` on such a segment.
    fn reference_sequence(
        doc: &Doc,
        c: &ContainsTokenSequenceFilter,
        combined: bool,
        gapless: bool,
    ) -> bool {
        let vals = values(doc, &c.field, combined);
        if !gapless {
            return vals
                .iter()
                .any(|v| v.windows(c.tokens.len()).any(|w| w == c.tokens.as_slice()));
        }
        let at =
            |pos: usize, token: &str| vals.iter().any(|v| v.get(pos).is_some_and(|t| t == token));
        let longest = vals.iter().map(|v| v.len()).max().unwrap_or(0);
        (0..longest).any(|start| c.tokens.iter().enumerate().all(|(i, t)| at(start + i, t)))
    }

    fn clause(v: serde_json::Value) -> FilterClause {
        serde_json::from_value(v).unwrap()
    }

    fn got(reader: &SegmentReader, c: &FilterClause) -> Vec<u32> {
        reader.evaluate_filter(c).unwrap().iter().collect()
    }

    fn token_clauses() -> Vec<serde_json::Value> {
        let mut out = Vec::new();
        for field in ["body", "title", "_all", "missing"] {
            for tokens in [
                vec!["alpha"],
                vec!["alpha", "beta"],
                vec!["beta", "alpha"],
                vec!["gamma", "gamma"],
                vec!["al"],
                vec!["delta", "be"],
                vec!["nope"],
                vec!["alpha", "beta", "gamma"],
            ] {
                for mode in ["all", "any"] {
                    for prefix in [false, true] {
                        out.push(json!({"contains_tokens": {
                            "field": field, "tokens": tokens, "mode": mode, "last_as_prefix": prefix
                        }}));
                    }
                }
                out.push(json!({"contains_token_sequence": {"field": field, "tokens": tokens}}));
            }
        }
        out
    }

    fn check_against_reference(field_index: bool) {
        let docs = corpus(600);
        let reader = build(&format!("diff-{field_index}"), &docs, field_index);
        for raw in token_clauses() {
            let c = clause(raw.clone());
            let want: Vec<u32> = docs
                .iter()
                .enumerate()
                .filter(|(_, (doc, _))| match &c {
                    FilterClause::ContainsTokens { contains_tokens: t } => {
                        let combined = !field_index || is_all_field(&t.field);
                        reference_tokens(doc, t, combined)
                    }
                    FilterClause::ContainsTokenSequence {
                        contains_token_sequence: t,
                    } => {
                        let combined = !field_index || is_all_field(&t.field);
                        reference_sequence(doc, t, combined, !field_index)
                    }
                    _ => unreachable!(),
                })
                .map(|(i, _)| i as u32)
                .collect();
            assert_eq!(got(&reader, &c), want, "field_index={field_index} {raw}");
        }
    }

    #[test]
    fn matches_a_brute_force_reference_with_per_field_indexes() {
        check_against_reference(true);
    }

    #[test]
    fn falls_back_to_the_combined_index_on_old_segments() {
        check_against_reference(false);
    }

    #[test]
    fn combines_with_column_filters_inside_bool() {
        let docs = corpus(400);
        let reader = build("bool", &docs, true);
        let alpha = |doc: &Doc| {
            values(doc, "body", false)
                .iter()
                .any(|v| v.contains(&"alpha".to_string()))
        };
        let seq = |doc: &Doc| {
            values(doc, "title", false)
                .iter()
                .any(|v| v.windows(2).any(|w| w == ["beta", "gamma"]))
        };
        type Expect = Box<dyn Fn(&Doc, &str) -> bool>;
        let cases: Vec<(serde_json::Value, Expect)> = vec![
            (
                json!({"bool": {"must": [
                    {"term": {"matter": "m1"}},
                    {"contains_tokens": {"field": "body", "tokens": ["alpha"]}}
                ]}}),
                Box::new(move |d, m| m == "m1" && alpha(d)),
            ),
            (
                json!({"bool": {"must": [{"term": {"matter": "m2"}}], "must_not": [
                    {"contains_tokens": {"field": "body", "tokens": ["alpha"]}}
                ]}}),
                Box::new(move |d, m| m == "m2" && !alpha(d)),
            ),
            (
                json!({"bool": {"should": [
                    {"contains_tokens": {"field": "body", "tokens": ["alpha"]}},
                    {"contains_token_sequence": {"field": "title", "tokens": ["beta", "gamma"]}},
                    {"term": {"matter": "m0"}}
                ], "minimum_should_match": 2}}),
                Box::new(move |d, m| {
                    [alpha(d), seq(d), m == "m0"].iter().filter(|b| **b).count() >= 2
                }),
            ),
            (
                json!({"bool": {"must": [{"bool": {"should": [
                    {"contains_token_sequence": {"field": "title", "tokens": ["beta", "gamma"]}},
                    {"term": {"matter": "m0"}}
                ]}}], "must_not": [{"term": {"matter": "m1"}}]}}),
                Box::new(move |d, m| (seq(d) || m == "m0") && m != "m1"),
            ),
        ];
        for (raw, want) in cases {
            let expected: Vec<u32> = docs
                .iter()
                .enumerate()
                .filter(|(_, (d, m))| want(d, m))
                .map(|(i, _)| i as u32)
                .collect();
            assert!(!expected.is_empty(), "degenerate case {raw}");
            assert_eq!(got(&reader, &clause(raw.clone())), expected, "{raw}");
        }
    }

    #[test]
    fn a_sequence_never_spans_two_values() {
        let dir = temp_dir("gap");
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.clone()).with_field_index(true);
        w.add_document(
            DocumentId("a".into()),
            vec![Field::text("body", "new"), Field::text("body", "york city")],
        );
        w.add_document(
            DocumentId("b".into()),
            vec![Field::text("body", "in new york")],
        );
        w.add_document(
            DocumentId("c".into()),
            vec![Field::text("title", "new"), Field::text("body", "york")],
        );
        w.finalize(Bm25Params::default()).unwrap();
        let reader = SegmentReader::open(dir).unwrap();
        let seq = |field: &str| {
            clause(json!({"contains_token_sequence": {"field": field, "tokens": ["new", "york"]}}))
        };
        assert_eq!(got(&reader, &seq("body")), vec![1]);
        assert_eq!(got(&reader, &seq("_all")), vec![1]);
        let all = clause(json!({"contains_tokens": {"field": "body", "tokens": ["new", "york"]}}));
        assert_eq!(got(&reader, &all), vec![0, 1]);
    }

    #[test]
    fn spans_near_or_multi_not_first() {
        let dir = temp_dir("spans");
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.clone()).with_field_index(true);
        for (id, text) in [
            ("a", "the quick brown fox jumps"),
            ("b", "fox the quick"),
            ("c", "quick red dog and a brown fox"),
            ("d", "quickly brown"),
        ] {
            w.add_document(DocumentId(id.into()), vec![Field::text("body", text)]);
        }
        w.add_document(
            DocumentId("e".into()),
            vec![Field::text("body", "quick"), Field::text("body", "fox")],
        );
        w.finalize(Bm25Params::default()).unwrap();
        let reader = SegmentReader::open(dir).unwrap();
        let spans = |q: serde_json::Value| {
            got(
                &reader,
                &clause(json!({"spans": {"field": "body", "query": q}})),
            )
        };
        let near = |slop: u32, in_order: bool| {
            json!({"near": {"clauses": [{"term": "quick"}, {"term": "fox"}],
                            "slop": slop, "in_order": in_order}})
        };
        assert_eq!(spans(near(1, true)), vec![0]);
        assert_eq!(spans(near(1, false)), vec![0, 1]);
        assert_eq!(spans(near(4, true)), vec![0]);
        assert_eq!(spans(near(5, true)), vec![0, 2]);
        // Never across two values.
        assert_eq!(spans(near(10, false)), vec![0, 1, 2]);
        assert_eq!(spans(near(u32::MAX, false)), vec![0, 1, 2]);
        assert_eq!(
            spans(json!({"near": {"clauses": [{"term": "quick"}, {"term": "fox"}]}})),
            vec![0, 1, 2]
        );
        assert_eq!(
            spans(
                json!({"near": {"clauses": [{"prefix": {"value": "quick"}}, {"term": "brown"}],
                                  "slop": 0, "in_order": true}})
            ),
            vec![0, 3]
        );
        assert_eq!(
            spans(
                json!({"near": {"clauses": [{"wildcard": {"value": "q*y"}}, {"term": "brown"}],
                                  "slop": 0, "in_order": true}})
            ),
            vec![3]
        );
        let upper =
            |normalize: bool| spans(json!({"wildcard": {"value": "Q*Y", "normalize": normalize}}));
        assert_eq!(upper(true), vec![3]);
        assert!(upper(false).is_empty());
        assert_eq!(
            spans(json!({"or": [{"term": "dog"}, {"term": "jumps"}]})),
            vec![0, 2]
        );
        // Nested: (quick near brown) near fox.
        assert_eq!(
            spans(json!({"near": {"clauses": [
                {"near": {"clauses": [{"term": "quick"}, {"term": "brown"}], "slop": 0, "in_order": true}},
                {"term": "fox"}], "slop": 0, "in_order": true}})),
            vec![0]
        );
        assert_eq!(
            spans(
                json!({"not": {"include": {"term": "quick"}, "exclude": {"term": "the"}, "pre": 1}})
            ),
            vec![2, 4]
        );
        // A negative `pre` lets the exclusion overlap the include's start.
        assert_eq!(
            spans(
                json!({"not": {"include": {"term": "quick"}, "exclude": {"term": "the"}, "pre": -1}})
            ),
            vec![0, 1, 2, 4]
        );
        assert_eq!(
            spans(json!({"first": {"query": {"term": "fox"}, "end": 1}})),
            vec![1]
        );
        assert_eq!(
            spans(json!({"match": {"text": "Quick FOX", "ordered": true, "slop": 1}})),
            vec![0]
        );
        let limit = reader.evaluate_filter(&clause(json!({"spans": {"field": "body",
            "query": {"prefix": {"value": "q", "max_expansions": 1}}}})));
        assert!(limit.unwrap_err().to_string().contains("max_expansions"));
        for bad in [
            json!({"spans": {"field": "body", "query": {"near": {"clauses": []}}}}),
            json!({"spans": {"field": "", "query": {"term": "a"}}}),
            json!({"spans": {"field": "body", "query": {"term": ""}}}),
            json!({"spans": {"field": "body", "query": {"span_near": {}}}}),
        ] {
            assert!(serde_json::from_value::<FilterClause>(bad).is_err());
        }
    }

    #[test]
    fn a_selective_wildcard_works_on_a_large_vocabulary() {
        let dir = temp_dir("span-vocab");
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.clone()).with_field_index(true);
        let words: Vec<String> = (0..MAX_PREFIX_EXPANSIONS + 10)
            .map(|i| format!("w{i}"))
            .collect();
        w.add_document(
            DocumentId("a".into()),
            vec![Field::text("body", words.join(" "))],
        );
        w.add_document(DocumentId("b".into()), vec![Field::text("body", "zebra")]);
        w.finalize(Bm25Params::default()).unwrap();
        let reader = SegmentReader::open(dir).unwrap();
        let wildcard = |value: &str| {
            clause(json!({"spans": {"field": "body", "query": {"wildcard": {"value": value}}}}))
        };
        assert_eq!(got(&reader, &wildcard("*bra")), vec![1]);
        assert_eq!(got(&reader, &wildcard("*12345")), vec![0]);
        let wide = reader.evaluate_filter(&wildcard("*1*")).unwrap_err();
        assert!(wide.to_string().contains("max_expansions"));
    }

    #[test]
    fn sloppy_phrase_needs_an_occurrence_per_repeated_token() {
        let dir = temp_dir("repeat");
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.clone()).with_field_index(true);
        w.add_document(DocumentId("a".into()), vec![Field::text("body", "go go")]);
        w.add_document(
            DocumentId("b".into()),
            vec![Field::text("body", "go go go")],
        );
        w.finalize(Bm25Params::default()).unwrap();
        let reader = SegmentReader::open(dir).unwrap();
        let phrase = clause(json!({"contains_token_sequence": {
            "field": "body", "text": "go go go", "slop": 1
        }}));
        assert_eq!(got(&reader, &phrase), vec![1]);
    }

    #[test]
    fn sloppy_phrase_with_more_repeats_than_the_text_returns_quickly() {
        let dir = temp_dir("repeat-many");
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.clone()).with_field_index(true);
        w.add_document(
            DocumentId("a".into()),
            vec![Field::text("body", ["go"; 14].join(" "))],
        );
        w.add_document(
            DocumentId("b".into()),
            vec![Field::text("body", "go x go y go")],
        );
        w.finalize(Bm25Params::default()).unwrap();
        let reader = SegmentReader::open(dir).unwrap();
        let text = ["go"; 15].join(" ");
        let many = clause(json!({"contains_token_sequence": {
            "field": "body", "text": text, "slop": 100
        }}));
        let t = std::time::Instant::now();
        assert!(got(&reader, &many).is_empty());
        assert!(t.elapsed() < std::time::Duration::from_secs(1));
        let three = clause(json!({"contains_token_sequence": {
            "field": "body", "text": "go go go", "slop": 3
        }}));
        assert_eq!(got(&reader, &three), vec![0, 1]);
    }

    #[test]
    fn analyzed_text_minimum_should_match_and_slop() {
        let dir = temp_dir("text");
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.clone()).with_field_index(true);
        w.add_document(
            DocumentId("a".into()),
            vec![Field::text("body", "Breach of the Contract")],
        );
        w.add_document(
            DocumentId("b".into()),
            vec![Field::text("body", "contract breach")],
        );
        w.add_document(
            DocumentId("c".into()),
            vec![Field::text("body", "breach notice for a contract")],
        );
        w.finalize(Bm25Params::default()).unwrap();
        let reader = SegmentReader::open(dir).unwrap();
        let any = |text: &str, msm: usize| {
            clause(json!({"contains_tokens": {
                "field": "body", "text": text, "mode": "any", "minimum_should_match": msm
            }}))
        };
        assert_eq!(got(&reader, &any("BREACH", 1)), vec![0, 1, 2]);
        assert_eq!(got(&reader, &any("breach notice contract", 3)), vec![2]);
        assert_eq!(
            got(&reader, &any("breach notice contract", 2)),
            vec![0, 1, 2]
        );
        assert_eq!(got(&reader, &any("of the", 1)), vec![0]);
        let phrase = |text: &str, slop: u32| {
            clause(json!({"contains_token_sequence": {
                "field": "body", "text": text, "slop": slop
            }}))
        };
        assert_eq!(got(&reader, &phrase("breach of the contract", 0)), vec![0]);
        assert_eq!(
            got(&reader, &phrase("breach contract", 0)),
            Vec::<u32>::new()
        );
        assert_eq!(
            got(&reader, &phrase("breach contract", 1)),
            Vec::<u32>::new()
        );
        // Two places forward, or swapped (Lucene's slop 2 for a reversal).
        assert_eq!(got(&reader, &phrase("breach contract", 2)), vec![0, 1]);
        assert_eq!(got(&reader, &phrase("breach contract", 3)), vec![0, 1, 2]);
        assert_eq!(got(&reader, &phrase("contract breach", 0)), vec![1]);
        let both = json!({"contains_tokens": {"field": "body", "tokens": ["a"], "text": "a"}});
        assert!(serde_json::from_value::<FilterClause>(both).is_err());
    }

    #[test]
    fn tokens_are_matched_as_indexed_terms() {
        let dir = temp_dir("raw");
        let mut w = SegmentWriter::new(SegmentId("s".into()), dir.clone()).with_field_index(true);
        w.add_document(DocumentId("a".into()), vec![Field::text("body", "Breach")]);
        w.finalize(Bm25Params::default()).unwrap();
        let reader = SegmentReader::open(dir).unwrap();
        let tokens = |t: &str| clause(json!({"contains_tokens": {"field": "body", "tokens": [t]}}));
        // The standard analyzer lower-cased it on the way in.
        assert_eq!(got(&reader, &tokens("breach")), vec![0]);
        assert!(got(&reader, &tokens("Breach")).is_empty());
    }

    #[test]
    fn rejects_malformed_clauses() {
        for raw in [
            json!({"contains_tokens": {"field": "body", "tokens": []}}),
            json!({"contains_tokens": {"field": "", "tokens": ["a"]}}),
            json!({"contains_tokens": {"field": "body", "tokens": [""]}}),
            json!({"contains_tokens": {"field": "body", "tokens": ["a"], "mode": "most"}}),
            json!({"contains_tokens": {"field": "body", "tokens": ["a"], "slop": 1}}),
            json!({"contains_token_sequence": {"field": "body", "tokens": []}}),
            json!({"contains_token_sequence": {"field": "body", "tokens": ["a"], "last_as_prefix": true}}),
        ] {
            assert!(
                serde_json::from_value::<FilterClause>(raw.clone()).is_err(),
                "{raw}"
            );
        }
    }

    #[test]
    fn a_bare_filter_store_refuses_token_clauses() {
        let c = clause(json!({"contains_tokens": {"field": "body", "tokens": ["a"]}}));
        let store = kosha_core::FilterStore::default();
        assert!(kosha_core::check_filter(&c, &store).is_err());
    }

    #[test]
    fn reports_the_terms_to_hydrate() {
        let c = clause(json!({"bool": {"must": [
            {"term": {"matter": "m1"}},
            {"contains_tokens": {"field": "body", "tokens": ["alpha"]}},
            {"contains_token_sequence": {"field": "_all", "tokens": ["new", "york"]}}
        ]}}));
        let mut terms = c.token_filter_terms().unwrap();
        terms.sort();
        assert_eq!(
            terms,
            vec![
                kosha_core::fields::field_term_key("body", "alpha"),
                "alpha".to_string(),
                "new".to_string(),
                "york".to_string(),
            ]
        );
        let prefix = clause(json!({"contains_tokens": {
            "field": "body", "tokens": ["al"], "last_as_prefix": true
        }}));
        assert_eq!(prefix.token_filter_terms(), None);
    }
}
