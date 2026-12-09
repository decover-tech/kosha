//! Tenant-scoped user-defined synonym sets (#947), parsed from Solr format and
//! expanded at query time with support for both single-word and multi-word
//! equivalences and explicit one-way rules.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Maximum number of synonym sets one tenant may store (#947).
pub const MAX_SYNONYM_SETS_PER_TENANT: usize = 10_000;

/// Maximum number of effective (non-blank, non-comment) rules in one synonym set.
pub const MAX_SYNONYM_RULES_PER_SET: usize = 5_000;

/// Maximum number of expanded alternatives produced for a single matched token
/// or multi-word phrase.
pub const MAX_SYNONYM_EXPANSIONS_PER_TOKEN: usize = 32;

/// Maximum number of tokens in a single synonym phrase (both input and output).
pub const MAX_SYNONYM_PHRASE_TOKENS: usize = 6;

/// Maximum byte length of a synonym set name.
pub const MAX_SYNONYM_SET_NAME_BYTES: usize = 120;

/// Maximum byte length of a single raw Solr rule line.
pub const MAX_SYNONYM_RULE_BYTES: usize = 1024;

/// Default page size for `GET /v1/synonyms`.
pub const DEFAULT_SYNONYM_LIST_LIMIT: usize = 100;

/// Maximum page size for `GET /v1/synonyms`.
pub const MAX_SYNONYM_LIST_LIMIT: usize = 1_000;

/// Validate a synonym set name: non-empty, <= 120 bytes, ASCII alphanumeric
/// plus `-`, `_`, `.`, and not starting with `.`.
pub fn validate_synonym_set_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("synonym set name must not be empty".into());
    }
    if name.len() > MAX_SYNONYM_SET_NAME_BYTES {
        return Err(format!(
            "synonym set name exceeds {MAX_SYNONYM_SET_NAME_BYTES} bytes"
        ));
    }
    if name.starts_with('.') {
        return Err(format!(
            "invalid synonym set name {name:?}: must not start with '.'"
        ));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(format!(
            "invalid synonym set name {name:?}: use ASCII letters, digits, '-', '_' or '.'"
        ));
    }
    Ok(())
}

/// A tenant-scoped synonym set persisted in the control store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SynonymSet {
    pub name: String,
    pub rules: Vec<String>,
    pub rule_count: usize,
    pub revision: String,
    pub updated_at_ms: i64,
}

/// Metadata summary returned by `GET /v1/synonyms`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SynonymSetSummary {
    pub name: String,
    pub rule_count: usize,
    pub revision: String,
    pub updated_at_ms: i64,
}

impl From<&SynonymSet> for SynonymSetSummary {
    fn from(s: &SynonymSet) -> Self {
        Self {
            name: s.name.clone(),
            rule_count: s.rule_count,
            revision: s.revision.clone(),
            updated_at_ms: s.updated_at_ms,
        }
    }
}

/// Parsed Solr synonym rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SynonymRule {
    /// Bidirectional equivalent group (`a, b, c`): every phrase expands to
    /// every phrase in the group (including itself).
    Equivalent(Vec<String>),
    /// Explicit one-way mapping (`a, b => c, d`): each input phrase expands to
    /// the output phrases (replacing the input unless repeated on the RHS).
    Explicit {
        inputs: Vec<String>,
        outputs: Vec<String>,
    },
}

/// Canonical SHA-256 revision tag for a set of raw rules.
pub fn synonym_set_revision(rules: &[String]) -> String {
    let mut hasher = Sha256::new();
    for rule in rules {
        hasher.update((rule.len() as u64).to_le_bytes());
        hasher.update(rule.as_bytes());
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(7 + 64);
    hex.push_str("sha256:");
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

/// Split `s` on unescaped `sep` (supporting `\` escape before `,`, `=`, `\`).
fn split_unescaped_commas(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut chars = s.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            if let Some(next) = chars.next() {
                cur.push(next);
            } else {
                cur.push('\\');
            }
        } else if ch == ',' {
            out.push(std::mem::take(&mut cur));
        } else {
            cur.push(ch);
        }
    }
    out.push(cur);
    out
}

/// Split on the first unescaped `=>`, returning `Err` if more than one
/// unescaped `=>` appears.
fn split_arrow(line: &str) -> Result<Option<(String, String)>, String> {
    let bytes = line.as_bytes();
    let mut i = 0;
    let mut arrow_at: Option<usize> = None;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            i += 2;
            continue;
        }
        if i + 1 < bytes.len() && bytes[i] == b'=' && bytes[i + 1] == b'>' {
            if arrow_at.is_some() {
                return Err("contains more than one '=>'".into());
            }
            arrow_at = Some(i);
            i += 2;
            continue;
        }
        i += 1;
    }
    Ok(arrow_at.map(|pos| (line[..pos].to_string(), line[pos + 2..].to_string())))
}

fn parse_phrase_list(raw: &str, side_label: &str) -> Result<Vec<String>, String> {
    let mut phrases = Vec::new();
    for piece in split_unescaped_commas(raw) {
        let trimmed = piece.trim();
        if trimmed.is_empty() {
            return Err(format!("empty term in {side_label}"));
        }
        let word_count = trimmed.split_whitespace().count();
        if word_count > MAX_SYNONYM_PHRASE_TOKENS {
            return Err(format!(
                "phrase {trimmed:?} exceeds max {MAX_SYNONYM_PHRASE_TOKENS} tokens"
            ));
        }
        phrases.push(trimmed.to_string());
    }
    if phrases.is_empty() {
        return Err(format!("empty {side_label}"));
    }
    Ok(phrases)
}

/// Parse and validate Solr-format synonym rules.
///
/// Blank lines and `#` comments are skipped. Each effective rule is either:
/// - Equivalent group: `"a, b, c"` (at least 2 phrases), or
/// - Explicit one-way: `"a, b => c, d"` (at least 1 input and 1 output phrase).
///
/// Multi-word phrases up to [`MAX_SYNONYM_PHRASE_TOKENS`] tokens are accepted.
pub fn parse_solr_rules(raw_rules: &[String]) -> Result<Vec<SynonymRule>, String> {
    let mut parsed = Vec::new();
    for (idx, raw) in raw_rules.iter().enumerate() {
        let line_no = idx + 1;
        if raw.len() > MAX_SYNONYM_RULE_BYTES {
            return Err(format!(
                "rule {line_no}: exceeds maximum length of {MAX_SYNONYM_RULE_BYTES} bytes"
            ));
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if parsed.len() >= MAX_SYNONYM_RULES_PER_SET {
            return Err(format!(
                "synonym set exceeds maximum of {MAX_SYNONYM_RULES_PER_SET} rules"
            ));
        }
        let rule = match split_arrow(trimmed).map_err(|e| format!("rule {line_no}: {e}"))? {
            Some((lhs, rhs)) => {
                let inputs = parse_phrase_list(&lhs, "left-hand side of '=>'")
                    .map_err(|e| format!("rule {line_no}: {e}"))?;
                let outputs = parse_phrase_list(&rhs, "right-hand side of '=>'")
                    .map_err(|e| format!("rule {line_no}: {e}"))?;
                if outputs.len() > MAX_SYNONYM_EXPANSIONS_PER_TOKEN {
                    return Err(format!(
                        "rule {line_no}: expands to {} terms, exceeding max {MAX_SYNONYM_EXPANSIONS_PER_TOKEN}",
                        outputs.len()
                    ));
                }
                SynonymRule::Explicit { inputs, outputs }
            }
            None => {
                let terms = parse_phrase_list(trimmed, "synonym group")
                    .map_err(|e| format!("rule {line_no}: {e}"))?;
                if terms.len() < 2 {
                    return Err(format!(
                        "rule {line_no}: equivalent group must list at least two comma-separated terms (or use '=>')"
                    ));
                }
                if terms.len() > MAX_SYNONYM_EXPANSIONS_PER_TOKEN {
                    return Err(format!(
                        "rule {line_no}: group has {} terms, exceeding max {MAX_SYNONYM_EXPANSIONS_PER_TOKEN}",
                        terms.len()
                    ));
                }
                SynonymRule::Equivalent(terms)
            }
        };
        parsed.push(rule);
    }
    Ok(parsed)
}

/// Normalize raw rule lines for storage (drop blank/comment lines, trim edges)
/// and validate them via [`parse_solr_rules`]. Returns `(normalized_rules, parsed_count)`.
pub fn validate_and_normalize_rules(raw_rules: &[String]) -> Result<(Vec<String>, usize), String> {
    let parsed = parse_solr_rules(raw_rules)?;
    let normalized: Vec<String> = raw_rules
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty() && !s.starts_with('#'))
        .map(str::to_string)
        .collect();
    debug_assert_eq!(normalized.len(), parsed.len());
    Ok((normalized, parsed.len()))
}

/// One alternative inside a query-time [`SynonymSlot`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SynonymAlt {
    /// A single indexed term.
    Single(String),
    /// A consecutive multi-word phrase (length >= 2) matched at slop 0.
    Phrase(Vec<String>),
}

impl SynonymAlt {
    pub fn from_tokens(mut tokens: Vec<String>) -> Option<Self> {
        match tokens.len() {
            0 => None,
            1 => Some(Self::Single(tokens.pop().unwrap())),
            _ => Some(Self::Phrase(tokens)),
        }
    }

    pub fn is_phrase(&self) -> bool {
        matches!(self, Self::Phrase(_))
    }

    pub fn token_len(&self) -> usize {
        match self {
            Self::Single(_) => 1,
            Self::Phrase(ts) => ts.len(),
        }
    }

    pub fn as_slice(&self) -> &[String] {
        match self {
            Self::Single(t) => std::slice::from_ref(t),
            Self::Phrase(ts) => ts.as_slice(),
        }
    }
}

/// One logical query slot after query-time synonym expansion.
///
/// Under `AND`, a document must satisfy every slot (matching at least one
/// alternative per slot); under `OR`, any slot may match. All alternatives in
/// a slot share one blended DF (`min(N, sum(df_i))`) and combine TF into one
/// BM25 term evaluation so synonyms never outscore a direct match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SynonymSlot {
    /// Position of the first consumed query token.
    pub position: u32,
    /// Number of original query token positions consumed by this slot (>= 1).
    pub span_len: u32,
    /// Expanded alternatives (non-empty, deduplicated, capped at
    /// [`MAX_SYNONYM_EXPANSIONS_PER_TOKEN`]).
    pub alternatives: Vec<SynonymAlt>,
}

impl SynonymSlot {
    pub fn single(term: String, position: u32) -> Self {
        Self {
            position,
            span_len: 1,
            alternatives: vec![SynonymAlt::Single(term)],
        }
    }

    /// True when this slot actually carries synonym expansion (more than one
    /// alternative or a multi-word phrase alternative).
    pub fn has_expansion(&self) -> bool {
        self.alternatives.len() > 1 || self.alternatives.iter().any(SynonymAlt::is_phrase)
    }

    /// All distinct constituent terms referenced by any alternative in this slot.
    pub fn constituent_terms(&self) -> impl Iterator<Item = &str> {
        self.alternatives
            .iter()
            .flat_map(|alt| alt.as_slice().iter().map(String::as_str))
    }
}

/// Tenant synonym sets resolved for a query (`set_name -> SynonymSet`).
pub type ResolvedSynonyms = BTreeMap<String, Arc<SynonymSet>>;

/// Deterministic revision fingerprint of the synonym sets referenced by a
/// query, folded into `ResultCache` keys so a synonym update invalidates
/// cached search results immediately.
pub fn synonyms_revision_fingerprint(synonyms: &ResolvedSynonyms) -> String {
    if synonyms.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    for (name, set) in synonyms {
        out.push('|');
        out.push_str(name);
        out.push('=');
        out.push_str(&set.revision);
    }
    out
}

/// Compiled synonym lookup table for a specific `(pre_analyzer, post_analyzer)`
/// position in an analyzer chain.
#[derive(Debug, Clone, Default)]
pub struct SynonymLookup {
    /// Input token sequence (analyzed by pre-filters) -> expanded alternatives
    /// (already passed through post-filters, deduplicated, capped at 32).
    entries: HashMap<Vec<String>, Vec<SynonymAlt>>,
    /// Sorted single-token keys (analyzed by pre-filters) for prefix & fuzzy
    /// matching against the synonym dictionary.
    single_keys: Vec<String>,
    /// Longest input token sequence length across all rules (`0` if empty).
    max_input_len: usize,
}

impl SynonymLookup {
    /// Compile parsed Solr rules using `pre_analyze` (filters before
    /// `synonym:<set>`) and `post_analyze` (filters after `synonym:<set>`).
    pub fn compile<Pre, Post>(rules: &[SynonymRule], pre_analyze: Pre, post_analyze: Post) -> Self
    where
        Pre: Fn(&str) -> Vec<String>,
        Post: Fn(&str) -> Option<String>,
    {
        let mut raw_map: HashMap<Vec<String>, Vec<SynonymAlt>> = HashMap::new();
        let mut max_input_len = 0usize;

        let apply_post = |pre_tokens: &[String]| -> Option<SynonymAlt> {
            let mut out = Vec::with_capacity(pre_tokens.len());
            for t in pre_tokens {
                if let Some(kept) = post_analyze(t) {
                    out.push(kept);
                }
            }
            if out.len() > MAX_SYNONYM_PHRASE_TOKENS {
                out.truncate(MAX_SYNONYM_PHRASE_TOKENS);
            }
            SynonymAlt::from_tokens(out)
        };

        let mut push_alt = |key: Vec<String>, alt: SynonymAlt| {
            if key.is_empty() || key.len() > MAX_SYNONYM_PHRASE_TOKENS {
                return;
            }
            max_input_len = max_input_len.max(key.len());
            let list = raw_map.entry(key).or_default();
            if list.len() < MAX_SYNONYM_EXPANSIONS_PER_TOKEN && !list.contains(&alt) {
                list.push(alt);
            }
        };

        for rule in rules {
            match rule {
                SynonymRule::Equivalent(phrases) => {
                    let pre_phrases: Vec<Vec<String>> = phrases
                        .iter()
                        .map(|p| pre_analyze(p))
                        .filter(|ts| !ts.is_empty() && ts.len() <= MAX_SYNONYM_PHRASE_TOKENS)
                        .collect();
                    let post_alts: Vec<Option<SynonymAlt>> =
                        pre_phrases.iter().map(|ts| apply_post(ts)).collect();
                    for (i, key) in pre_phrases.iter().enumerate() {
                        // Put the input's own post-analyzed form first so cap
                        // truncation never drops the direct term.
                        if let Some(own) = &post_alts[i] {
                            push_alt(key.clone(), own.clone());
                        }
                        for (j, alt) in post_alts.iter().enumerate() {
                            if i != j {
                                if let Some(alt) = alt {
                                    push_alt(key.clone(), alt.clone());
                                }
                            }
                        }
                    }
                }
                SynonymRule::Explicit { inputs, outputs } => {
                    let out_alts: Vec<SynonymAlt> = outputs
                        .iter()
                        .map(|p| pre_analyze(p))
                        .filter(|ts| !ts.is_empty() && ts.len() <= MAX_SYNONYM_PHRASE_TOKENS)
                        .filter_map(|ts| apply_post(&ts))
                        .collect();
                    if out_alts.is_empty() {
                        continue;
                    }
                    for inp in inputs {
                        let key = pre_analyze(inp);
                        if key.is_empty() || key.len() > MAX_SYNONYM_PHRASE_TOKENS {
                            continue;
                        }
                        for alt in &out_alts {
                            push_alt(key.clone(), alt.clone());
                        }
                    }
                }
            }
        }

        let mut single_keys: Vec<String> = raw_map
            .keys()
            .filter(|k| k.len() == 1)
            .map(|k| k[0].clone())
            .collect();
        single_keys.sort();
        single_keys.dedup();

        Self {
            entries: raw_map,
            single_keys,
            max_input_len,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Longest-match greedy expansion over positioned pre-analyzed query tokens.
    /// Multi-word inputs match only across consecutive token positions
    /// (`pos[i + k] == pos[i] + k`), preserving stopword gaps. Unmatched tokens
    /// pass through `post_analyze`.
    pub fn expand_positioned<Post>(
        &self,
        tokens: &[(String, u32)],
        post_analyze: Post,
    ) -> Vec<SynonymSlot>
    where
        Post: Fn(&str) -> Option<String>,
    {
        let mut slots = Vec::with_capacity(tokens.len());
        let mut i = 0;
        let mut key_buf: Vec<String> = Vec::with_capacity(self.max_input_len.max(1));

        while i < tokens.len() {
            let start_pos = tokens[i].1;
            let mut matched = None;
            if self.max_input_len > 0 {
                // Find the longest consecutive-position run starting at `i`,
                // bounded by `max_input_len`.
                let mut max_span = 1usize;
                while max_span < self.max_input_len
                    && i + max_span < tokens.len()
                    && tokens[i + max_span].1 == start_pos + max_span as u32
                {
                    max_span += 1;
                }
                for span in (1..=max_span).rev() {
                    key_buf.clear();
                    for (t, _) in &tokens[i..i + span] {
                        key_buf.push(t.clone());
                    }
                    if let Some(alts) = self.entries.get(&key_buf) {
                        matched = Some((span, alts));
                        break;
                    }
                }
            }

            if let Some((span, alts)) = matched {
                slots.push(SynonymSlot {
                    position: start_pos,
                    span_len: span as u32,
                    alternatives: alts.clone(),
                });
                i += span;
            } else {
                if let Some(post_tok) = post_analyze(&tokens[i].0) {
                    slots.push(SynonymSlot::single(post_tok, start_pos));
                }
                i += 1;
            }
        }
        slots
    }

    /// Single-token synonym targets for `pre_token` (used by `fuzzy` queries).
    /// Also includes `post_analyze(pre_token)` when no explicit rule replaces it.
    pub fn single_token_expansions(&self, pre_token: &str) -> Vec<String> {
        let key = vec![pre_token.to_string()];
        let Some(alts) = self.entries.get(&key) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for alt in alts {
            if let SynonymAlt::Single(t) = alt {
                if !out.contains(t) {
                    out.push(t.clone());
                }
            }
        }
        out
    }

    /// Single-token synonym targets for any single-word synonym key starting
    /// with `pre_prefix` (for type-ahead prefix queries, e.g., `"colo"` ->
    /// key `"color"` -> `"colour"`).
    pub fn prefix_expansions(&self, pre_prefix: &str, max_terms: usize) -> Vec<String> {
        if pre_prefix.is_empty() || self.single_keys.is_empty() || max_terms == 0 {
            return Vec::new();
        }
        let start = self
            .single_keys
            .partition_point(|k| k.as_str() < pre_prefix);
        let mut out = BTreeSet::new();
        for key in &self.single_keys[start..] {
            if !key.starts_with(pre_prefix) {
                break;
            }
            if let Some(alts) = self.entries.get(&vec![key.clone()]) {
                for alt in alts {
                    if let SynonymAlt::Single(t) = alt {
                        out.insert(t.clone());
                        if out.len() >= max_terms {
                            return out.into_iter().collect();
                        }
                    }
                }
            }
        }
        out.into_iter().collect()
    }

    /// Single-token synonym targets whose key is within fuzzy edit distance of
    /// `pre_token`, so a typo in a synonym term (e.g., `"kotthu"` near
    /// `"koththu"`) still expands to its equivalents (`"kottu"`).
    pub fn fuzzy_key_expansions(
        &self,
        pre_token: &str,
        max_edits: u8,
        transpositions: bool,
        prefix_length: usize,
        max_terms: usize,
    ) -> Vec<(String, u8)> {
        if self.single_keys.is_empty() || max_terms == 0 {
            return Vec::new();
        }
        let keys: Vec<&str> = self.single_keys.iter().map(String::as_str).collect();
        let params = crate::fuzzy::ExpandParams {
            max_edits,
            transpositions,
            prefix_length,
            max_expansions: max_terms,
        };
        let mut stats = crate::fuzzy::ExpandStats::default();
        let matched = crate::fuzzy::expand(&keys, "", pre_token, &params, &mut stats);
        let mut out: BTreeMap<String, u8> = BTreeMap::new();
        for hit in matched {
            if let Some(alts) = self.entries.get(&vec![hit.key]) {
                for alt in alts {
                    if let SynonymAlt::Single(t) = alt {
                        out.entry(t.clone())
                            .and_modify(|e| *e = (*e).min(hit.edits))
                            .or_insert(hit.edits);
                        if out.len() >= max_terms {
                            return out.into_iter().collect();
                        }
                    }
                }
            }
        }
        out.into_iter().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_set_names() {
        assert!(validate_synonym_set_name("dishes").is_ok());
        assert!(validate_synonym_set_name("dishes_v2-lk.1").is_ok());
        assert!(validate_synonym_set_name("").is_err());
        assert!(validate_synonym_set_name(".hidden").is_err());
        assert!(validate_synonym_set_name("a/b").is_err());
        assert!(validate_synonym_set_name("has space").is_err());
        assert!(validate_synonym_set_name(&"a".repeat(121)).is_err());
    }

    #[test]
    fn parses_solr_equivalent_explicit_and_multiword_rules() {
        let raw = vec![
            "# comment".into(),
            "   ".into(),
            "color, colour".into(),
            "kottu roti, koththu, kothu".into(),
            "roti, rotti => flatbread, roti".into(),
        ];
        let rules = parse_solr_rules(&raw).unwrap();
        assert_eq!(
            rules,
            vec![
                SynonymRule::Equivalent(vec!["color".into(), "colour".into()]),
                SynonymRule::Equivalent(vec![
                    "kottu roti".into(),
                    "koththu".into(),
                    "kothu".into()
                ]),
                SynonymRule::Explicit {
                    inputs: vec!["roti".into(), "rotti".into()],
                    outputs: vec!["flatbread".into(), "roti".into()],
                },
            ]
        );
    }

    #[test]
    fn rejects_malformed_solr_rules() {
        assert!(parse_solr_rules(&["lonely".into()]).is_err());
        assert!(parse_solr_rules(&["a, ".into()]).is_err());
        assert!(parse_solr_rules(&["a => ".into()]).is_err());
        assert!(parse_solr_rules(&[" => b".into()]).is_err());
        assert!(parse_solr_rules(&["a => b => c".into()]).is_err());
        assert!(parse_solr_rules(&["one two three four five six seven, short".into()]).is_err());
    }

    #[test]
    fn longest_match_multiword_expansion_and_gaps() {
        let rules = parse_solr_rules(&[
            "string hoppers, idiyappam".into(),
            "kottu roti, koththu".into(),
            "color, colour".into(),
            "rotti => roti".into(),
        ])
        .unwrap();
        let pre = |s: &str| {
            s.split_whitespace()
                .map(|w| w.to_ascii_lowercase())
                .collect::<Vec<_>>()
        };
        let post = |s: &str| Some(s.to_string());
        let lookup = SynonymLookup::compile(&rules, pre, post);

        // Multi-word input collapses to one slot with both phrase and single-word alts.
        let tokens = vec![
            ("spicy".into(), 0),
            ("string".into(), 1),
            ("hoppers".into(), 2),
        ];
        let slots = lookup.expand_positioned(&tokens, post);
        assert_eq!(slots.len(), 2);
        assert_eq!(slots[0], SynonymSlot::single("spicy".into(), 0));
        assert_eq!(slots[1].position, 1);
        assert_eq!(slots[1].span_len, 2);
        assert_eq!(
            slots[1].alternatives,
            vec![
                SynonymAlt::Phrase(vec!["string".into(), "hoppers".into()]),
                SynonymAlt::Single("idiyappam".into()),
            ]
        );

        // Stopword gap between "string" (pos 0) and "hoppers" (pos 2) prevents false multi-word match.
        let gapped = vec![("string".into(), 0), ("hoppers".into(), 2)];
        let gapped_slots = lookup.expand_positioned(&gapped, post);
        assert_eq!(gapped_slots.len(), 2);
        assert!(!gapped_slots[0].has_expansion());

        // Single-word input expands to multi-word phrase alternative.
        let single_in = vec![("idiyappam".into(), 0)];
        let single_slots = lookup.expand_positioned(&single_in, post);
        assert_eq!(single_slots.len(), 1);
        assert_eq!(
            single_slots[0].alternatives,
            vec![
                SynonymAlt::Single("idiyappam".into()),
                SynonymAlt::Phrase(vec!["string".into(), "hoppers".into()]),
            ]
        );

        // One-way explicit rule replaces input with output.
        let explicit_in = vec![("rotti".into(), 0)];
        let explicit_slots = lookup.expand_positioned(&explicit_in, post);
        assert_eq!(
            explicit_slots[0].alternatives,
            vec![SynonymAlt::Single("roti".into())]
        );

        // Prefix expansion on synonym keys ("colo" -> "color" -> ["color", "colour"]).
        let pref = lookup.prefix_expansions("colo", 10);
        assert!(pref.contains(&"color".to_string()));
        assert!(pref.contains(&"colour".to_string()));

        // Fuzzy key expansion ("colr" -> 1 edit from "color" -> expands "colour").
        let fz = lookup.fuzzy_key_expansions("colr", 1, true, 0, 10);
        assert!(fz.iter().any(|(t, edits)| t == "colour" && *edits == 1));
    }
}
