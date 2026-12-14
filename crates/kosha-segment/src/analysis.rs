//! Analyzer implementations (issues #220, #221). The serializable
//! descriptions they are built from live in [`kosha_core::analysis`].
//!
//! One function, [`Analyzer::analyze_with_positions`], produces both the
//! terms and their positions, so the indexing path and the query path (and
//! phrase matching, which depends on positions) can never disagree about
//! what a token is.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

use kosha_core::{
    AnalyzerSpec, KoshaError, ResolvedSynonyms, SynonymLookup, SynonymSlot, TokenFilterSpec,
    TokenizerKind,
};
use unicode_segmentation::UnicodeSegmentation;

/// One analyzed token with its token position and byte span in the source text
/// (`offset_from..offset_to` are valid UTF-8 char boundaries).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnalyzedToken {
    pub text: String,
    pub position: u32,
    pub offset_from: usize,
    pub offset_to: usize,
}

/// A built analysis chain.
pub struct Analyzer {
    spec: AnalyzerSpec,
    filters: Vec<Filter>,
    /// True when any filter can emit more than one token per input token
    /// (e.g. `edge_ngram`, #945). Non-expanding chains stay on the zero-extra-
    /// allocation `filter` fast path.
    has_expanding: bool,
}

enum Filter {
    Lowercase,
    Stop(HashSet<String>),
    Stem(Stemmer),
    AsciiFolding,
    MaxLength(usize),
    EdgeNgram {
        min_gram: usize,
        max_gram: usize,
        preserve_original: bool,
    },
}

enum Stemmer {
    Snowball(rust_stemmers::Stemmer),
    Sinhala,
}

impl Stemmer {
    fn for_language(language: &str) -> Self {
        if language == "sinhala" {
            Self::Sinhala
        } else {
            Self::Snowball(rust_stemmers::Stemmer::create(stem_algorithm(language)))
        }
    }

    fn stem<'a>(&self, token: &'a str) -> Cow<'a, str> {
        match self {
            Self::Snowball(stemmer) => stemmer.stem(token),
            Self::Sinhala => stem_sinhala(token),
        }
    }
}

impl std::fmt::Debug for Analyzer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Analyzer")
            .field("spec", &self.spec)
            .finish()
    }
}

/// The Snowball algorithm a footer's `Stem { language }` names. A name this
/// binary does not know came from a newer one; English is still the best
/// available reading of it (and was the only stemmer before G14).
fn stem_algorithm(language: &str) -> rust_stemmers::Algorithm {
    use rust_stemmers::Algorithm as A;
    match language {
        "arabic" => A::Arabic,
        "danish" => A::Danish,
        "dutch" => A::Dutch,
        "finnish" => A::Finnish,
        "french" => A::French,
        "german" => A::German,
        "greek" => A::Greek,
        "hungarian" => A::Hungarian,
        "italian" => A::Italian,
        "norwegian" => A::Norwegian,
        "portuguese" => A::Portuguese,
        "romanian" => A::Romanian,
        "russian" => A::Russian,
        "spanish" => A::Spanish,
        "swedish" => A::Swedish,
        "tamil" => A::Tamil,
        "turkish" => A::Turkish,
        _ => A::English,
    }
}

impl Analyzer {
    /// Build an analyzer from `spec`, failing loudly if its tokenizer requires
    /// a compile-time Cargo feature (such as `cjk`) not enabled in this binary.
    pub fn try_new(spec: &AnalyzerSpec) -> Result<Self, KoshaError> {
        spec.check_supported()?;
        Ok(Self::new(spec))
    }

    pub fn new(spec: &AnalyzerSpec) -> Self {
        let filters: Vec<Filter> = spec
            .filters
            .iter()
            .filter_map(|filter| match filter {
                TokenFilterSpec::Lowercase => Some(Filter::Lowercase),
                TokenFilterSpec::AsciiFolding => Some(Filter::AsciiFolding),
                TokenFilterSpec::Stop { words } => {
                    Some(Filter::Stop(words.iter().cloned().collect()))
                }
                TokenFilterSpec::Stem { language } => {
                    Some(Filter::Stem(Stemmer::for_language(language)))
                }
                TokenFilterSpec::Length { max } => Some(Filter::MaxLength(*max as usize)),
                TokenFilterSpec::EdgeNgram {
                    min_gram,
                    max_gram,
                    preserve_original,
                } => Some(Filter::EdgeNgram {
                    min_gram: *min_gram as usize,
                    max_gram: *max_gram as usize,
                    preserve_original: *preserve_original,
                }),
                // Query-time-only filter (#947): never expands during indexing;
                // query analysis uses `analyze_query_slots` with live synonym sets.
                TokenFilterSpec::Synonym { .. } => None,
            })
            .collect();
        let has_expanding = filters
            .iter()
            .any(|f| matches!(f, Filter::EdgeNgram { .. }));
        Self {
            spec: spec.clone(),
            filters,
            has_expanding,
        }
    }

    pub fn spec(&self) -> &AnalyzerSpec {
        &self.spec
    }

    /// True when the chain contains a 1-to-many filter (such as `edge_ngram`).
    pub fn has_expanding_filters(&self) -> bool {
        self.has_expanding
    }

    /// Tokens with their positions. Positions count tokenizer output, so
    /// a token a `stop` filter drops leaves a gap — a phrase query
    /// analyzed by the same chain carries the same gap and still matches.
    pub fn analyze_with_positions(&self, text: &str) -> Vec<(String, u32)> {
        if text.is_empty() {
            return Vec::new();
        }
        if self.spec.is_legacy() {
            // Byte-for-byte the pre-#220 tokenizer.
            return legacy_tokenize_with_positions(text);
        }
        let mut out = Vec::new();
        let mut emit = |token: &str, position: u32| {
            if self.has_expanding {
                self.filter_into(token, position, &mut out);
            } else if let Some(token) = self.filter(token) {
                out.push((token, position));
            }
        };
        match self.spec.tokenizer {
            TokenizerKind::Standard if self.spec.version >= 2 => {
                for (position, word) in unicode_words(text).enumerate() {
                    emit(word, position as u32);
                }
            }
            TokenizerKind::Standard => {
                for (word, position) in legacy_words(text) {
                    emit(word, position);
                }
            }
            TokenizerKind::Whitespace => {
                for (position, word) in text.split_whitespace().enumerate() {
                    emit(word, position as u32);
                }
            }
            TokenizerKind::Keyword => {
                if !text.is_empty() {
                    emit(text, 0);
                }
            }
            TokenizerKind::PathHierarchy => {
                for (i, _) in text.match_indices('/').filter(|&(i, _)| i > 0) {
                    emit(&text[..i], 0);
                }
                if !text.is_empty() {
                    emit(text, 0);
                }
            }
            TokenizerKind::Cjk => {
                for (position, token) in cjk_tokens(text).iter().enumerate() {
                    emit(token, position as u32);
                }
            }
            TokenizerKind::Chinese | TokenizerKind::Japanese | TokenizerKind::Korean => {
                for (position, (token, _, _)) in
                    lindera_tokens_with_offsets(self.spec.tokenizer, text)
                        .into_iter()
                        .enumerate()
                {
                    emit(&token, position as u32);
                }
            }
        }
        out
    }

    /// Tokens with both token positions and monotonic byte offsets
    /// (`offset_from..offset_to`) into `text` (#814).
    pub fn analyze_with_offsets(&self, text: &str) -> Vec<AnalyzedToken> {
        if text.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        let base = text.as_ptr() as usize;
        let mut expanded: Vec<(String, u32)> = Vec::new();
        let mut emit = |token: &str, position: u32, offset_from: usize, offset_to: usize| {
            if self.has_expanding {
                expanded.clear();
                self.filter_into(token, position, &mut expanded);
                for (t, pos) in expanded.drain(..) {
                    out.push(AnalyzedToken {
                        text: t,
                        position: pos,
                        offset_from,
                        offset_to,
                    });
                }
            } else if let Some(t) = self.filter(token) {
                out.push(AnalyzedToken {
                    text: t,
                    position,
                    offset_from,
                    offset_to,
                });
            }
        };
        match self.spec.tokenizer {
            TokenizerKind::Standard if self.spec.version >= 2 => {
                for (position, word) in unicode_words(text).enumerate() {
                    let start = word.as_ptr() as usize - base;
                    emit(word, position as u32, start, start + word.len());
                }
            }
            TokenizerKind::Standard => {
                for (word, position) in legacy_words(text) {
                    let start = word.as_ptr() as usize - base;
                    emit(word, position, start, start + word.len());
                }
            }
            TokenizerKind::Whitespace => {
                for (position, word) in text.split_whitespace().enumerate() {
                    let start = word.as_ptr() as usize - base;
                    emit(word, position as u32, start, start + word.len());
                }
            }
            TokenizerKind::Keyword => {
                if !text.is_empty() {
                    emit(text, 0, 0, text.len());
                }
            }
            TokenizerKind::PathHierarchy => {
                for (i, _) in text.match_indices('/').filter(|&(i, _)| i > 0) {
                    emit(&text[..i], 0, 0, i);
                }
                if !text.is_empty() {
                    emit(text, 0, 0, text.len());
                }
            }
            TokenizerKind::Cjk => {
                for (position, (token, start, end)) in
                    cjk_tokens_with_offsets(text).into_iter().enumerate()
                {
                    emit(&token, position as u32, start, end);
                }
            }
            TokenizerKind::Chinese | TokenizerKind::Japanese | TokenizerKind::Korean => {
                for (position, (token, start, end)) in
                    lindera_tokens_with_offsets(self.spec.tokenizer, text)
                        .into_iter()
                        .enumerate()
                {
                    emit(&token, position as u32, start, end);
                }
            }
        }
        out
    }

    /// Whether the chain lower-cases its tokens.
    pub fn lowercases(&self) -> bool {
        self.filters.iter().any(|f| matches!(f, Filter::Lowercase))
    }

    pub fn analyze(&self, text: &str) -> Vec<String> {
        self.analyze_with_positions(text)
            .into_iter()
            .map(|(token, _)| token)
            .collect()
    }

    /// Analyze query text into [`SynonymSlot`]s, expanding any
    /// `synonym:<set>` filters in `self.spec` against `synonyms` at their
    /// declared position in the filter chain (#947).
    ///
    /// Chains without a synonym filter take the zero-overhead
    /// [`Self::analyze_with_positions`] path.
    pub fn analyze_query_slots(&self, text: &str, synonyms: &ResolvedSynonyms) -> Vec<SynonymSlot> {
        let Some((pre_analyzer, post_analyzer, lookup)) =
            compile_chain_synonyms(&self.spec, synonyms)
        else {
            return self
                .analyze_with_positions(text)
                .into_iter()
                .map(|(term, pos)| SynonymSlot::single(term, pos))
                .collect();
        };
        let base_tokens = pre_analyzer.analyze_with_positions(text);
        lookup.expand_positioned(&base_tokens, |tok| post_analyzer.filter(tok))
    }

    /// Single-token synonym expansions whose synonym key starts with the
    /// pre-analyzed form of `prefix_text` (for type-ahead prefix queries,
    /// #947 + #945).
    pub fn synonym_prefix_expansions(
        &self,
        prefix_text: &str,
        synonyms: &ResolvedSynonyms,
        max_terms: usize,
    ) -> Vec<String> {
        let Some((pre_analyzer, _post_analyzer, lookup)) =
            compile_chain_synonyms(&self.spec, synonyms)
        else {
            return Vec::new();
        };
        let tokens = pre_analyzer.analyze(prefix_text);
        let Some(last) = tokens.last() else {
            return Vec::new();
        };
        lookup.prefix_expansions(last, max_terms)
    }

    /// Analyze a prefix query (`match_bool_prefix` or `match_phrase` with
    /// `last_as_prefix: true`, #947 + #945): leading tokens (before the final
    /// prefix token) expand through any `synonym:<set>` filter into
    /// [`SynonymSlot`]s, while the final token returns both its post-filtered
    /// prefix string/position and any single-token synonym expansions whose key
    /// starts with the final pre-analyzed token.
    pub fn analyze_prefix_query_with_synonyms(
        &self,
        text: &str,
        synonyms: &ResolvedSynonyms,
        max_prefix_synonyms: usize,
    ) -> (Vec<SynonymSlot>, Option<(String, u32)>, Vec<String>) {
        let Some((pre_analyzer, post_analyzer, lookup)) =
            compile_chain_synonyms(&self.spec, synonyms)
        else {
            let mut positioned = self.analyze_with_positions(text);
            let last = positioned.pop();
            let leading = positioned
                .into_iter()
                .map(|(t, p)| SynonymSlot::single(t, p))
                .collect();
            return (leading, last, Vec::new());
        };
        let base_tokens = pre_analyzer.analyze_with_positions(text);
        if base_tokens.is_empty() {
            return (Vec::new(), None, Vec::new());
        }
        let split = base_tokens.len() - 1;
        let leading_slots =
            lookup.expand_positioned(&base_tokens[..split], |tok| post_analyzer.filter(tok));
        let (last_raw, last_pos) = &base_tokens[split];
        let last_term = post_analyzer
            .filter(last_raw)
            .unwrap_or_else(|| last_raw.clone());
        let prefix_syns = lookup.prefix_expansions(last_raw, max_prefix_synonyms);
        (leading_slots, Some((last_term, *last_pos)), prefix_syns)
    }

    /// Analyze a `fuzzy` query (#947) returning `(tokens, per_token_synonyms)`
    /// where `per_token_synonyms[i]` contains `(expanded_term, edits)` pairs
    /// from any `synonym:<set>` filter in `self.spec` (`edits == 0` for exact
    /// synonym hits, `1..=max_edits` for fuzzy-matched synonym keys).
    pub fn analyze_fuzzy_query_with_synonyms<F>(
        &self,
        text: &str,
        synonyms: &ResolvedSynonyms,
        params_for: F,
        max_terms: usize,
    ) -> (Vec<String>, Vec<Vec<(String, u8)>>)
    where
        F: Fn(&str) -> (u8, bool, usize),
    {
        let Some((pre_analyzer, post_analyzer, lookup)) =
            compile_chain_synonyms(&self.spec, synonyms)
        else {
            return (self.analyze(text), Vec::new());
        };
        let pre_tokens = pre_analyzer.analyze(text);
        let mut tokens = Vec::with_capacity(pre_tokens.len());
        let mut syn_per_token = Vec::with_capacity(pre_tokens.len());
        let mut any_syn = false;
        for pre in pre_tokens {
            let Some(post) = post_analyzer.filter(&pre) else {
                continue;
            };
            let (max_edits, transpositions, prefix_length) = params_for(&pre);
            let mut exps: Vec<(String, u8)> = lookup
                .single_token_expansions(&pre)
                .into_iter()
                .map(|t| (t, 0u8))
                .collect();
            if max_edits > 0 && exps.len() < max_terms {
                let remaining = max_terms.saturating_sub(exps.len());
                for (term, edits) in lookup.fuzzy_key_expansions(
                    &pre,
                    max_edits,
                    transpositions,
                    prefix_length,
                    remaining,
                ) {
                    if let Some(existing) = exps.iter_mut().find(|(t, _)| *t == term) {
                        existing.1 = existing.1.min(edits);
                    } else {
                        exps.push((term, edits));
                    }
                }
            }
            if !exps.is_empty() {
                any_syn = true;
            }
            tokens.push(post);
            syn_per_token.push(exps);
        }
        if !any_syn {
            syn_per_token.clear();
        }
        (tokens, syn_per_token)
    }

    /// Single-token synonym expansions for a `fuzzy` query token (#947):
    /// returns `(expanded_term, edits)` pairs for exact synonym hits (0 edits)
    /// and synonym keys within `max_edits` of the pre-analyzed query token.
    pub fn synonym_fuzzy_expansions(
        &self,
        token_text: &str,
        synonyms: &ResolvedSynonyms,
        max_edits: u8,
        transpositions: bool,
        prefix_length: usize,
        max_terms: usize,
    ) -> Vec<(String, u8)> {
        let Some((pre_analyzer, _post_analyzer, lookup)) =
            compile_chain_synonyms(&self.spec, synonyms)
        else {
            return Vec::new();
        };
        let tokens = pre_analyzer.analyze(token_text);
        let Some(first) = tokens.first() else {
            return Vec::new();
        };
        let mut out: Vec<(String, u8)> = lookup
            .single_token_expansions(first)
            .into_iter()
            .map(|t| (t, 0u8))
            .collect();
        if max_edits > 0 && out.len() < max_terms {
            let remaining = max_terms.saturating_sub(out.len());
            for (term, edits) in lookup.fuzzy_key_expansions(
                first,
                max_edits,
                transpositions,
                prefix_length,
                remaining,
            ) {
                if let Some(existing) = out.iter_mut().find(|(t, _)| *t == term) {
                    existing.1 = existing.1.min(edits);
                } else {
                    out.push((term, edits));
                }
            }
        }
        out
    }

    fn filter(&self, token: &str) -> Option<String> {
        // Borrowed until a filter actually changes the token: most tokens
        // are already lowercase and are not stemmed to something else.
        let mut token = Cow::Borrowed(token);
        for filter in &self.filters {
            match filter {
                Filter::Lowercase => {
                    let unchanged = if token.is_ascii() {
                        !token.bytes().any(|b| b.is_ascii_uppercase())
                    } else {
                        false
                    };
                    if !unchanged {
                        token = Cow::Owned(token.to_lowercase());
                    }
                }
                Filter::Stop(words) => {
                    if words.contains(token.as_ref()) {
                        return None;
                    }
                }
                Filter::Stem(stemmer) => {
                    if let Cow::Owned(stemmed) = stemmer.stem(&token) {
                        token = Cow::Owned(stemmed);
                    }
                }
                Filter::AsciiFolding => {
                    if !token.is_ascii() {
                        token = Cow::Owned(ascii_fold(&token));
                    }
                }
                Filter::MaxLength(max) => {
                    if token.len() > *max && token.chars().count() > *max {
                        return None;
                    }
                }
                Filter::EdgeNgram { .. } => {
                    unreachable!("expanding filters route through filter_into")
                }
            }
            if token.is_empty() {
                return None;
            }
        }
        Some(token.into_owned())
    }

    /// 1-to-many filter path for chains that contain an expanding filter such
    /// as `edge_ngram` (#945). Every token expanded from one input token keeps
    /// that input token's `position`, so phrase offsets remain intact.
    fn filter_into(&self, token: &str, position: u32, out: &mut Vec<(String, u32)>) {
        let mut current: Vec<Cow<'_, str>> = vec![Cow::Borrowed(token)];
        let mut next: Vec<Cow<'_, str>> = Vec::new();
        for filter in &self.filters {
            next.clear();
            for item in current.drain(..) {
                match filter {
                    Filter::Lowercase => {
                        let unchanged =
                            item.is_ascii() && !item.bytes().any(|b| b.is_ascii_uppercase());
                        let lowered = if unchanged {
                            item
                        } else {
                            Cow::Owned(item.to_lowercase())
                        };
                        if !lowered.is_empty() {
                            next.push(lowered);
                        }
                    }
                    Filter::Stop(words) => {
                        if !words.contains(item.as_ref()) && !item.is_empty() {
                            next.push(item);
                        }
                    }
                    Filter::Stem(stemmer) => {
                        let stemmed = match stemmer.stem(&item) {
                            Cow::Owned(s) => Cow::Owned(s),
                            Cow::Borrowed(_) => item,
                        };
                        if !stemmed.is_empty() {
                            next.push(stemmed);
                        }
                    }
                    Filter::AsciiFolding => {
                        let folded = if item.is_ascii() {
                            item
                        } else {
                            Cow::Owned(ascii_fold(&item))
                        };
                        if !folded.is_empty() {
                            next.push(folded);
                        }
                    }
                    Filter::MaxLength(max) => {
                        if !(item.len() > *max && item.chars().count() > *max) && !item.is_empty() {
                            next.push(item);
                        }
                    }
                    Filter::EdgeNgram {
                        min_gram,
                        max_gram,
                        preserve_original,
                    } => {
                        let s = item.as_ref();
                        let mut char_ends: Vec<usize> = Vec::new();
                        for (idx, ch) in s.char_indices() {
                            char_ends.push(idx + ch.len_utf8());
                        }
                        let char_len = char_ends.len();
                        let lo = (*min_gram).max(1);
                        let hi = (*max_gram).min(char_len);
                        if lo <= hi {
                            for end in &char_ends[lo - 1..hi] {
                                next.push(Cow::Owned(s[..*end].to_string()));
                            }
                        }
                        if *preserve_original && char_len > 0 && (char_len < lo || char_len > hi) {
                            next.push(Cow::Owned(s.to_string()));
                        }
                    }
                }
            }
            std::mem::swap(&mut current, &mut next);
            if current.is_empty() {
                return;
            }
        }
        for item in current {
            if !item.is_empty() {
                out.push((item.into_owned(), position));
            }
        }
    }
}

/// Cache key for compiled query-time [`SynonymLookup`] tables: uniquely
/// determined by the referenced sets' revisions and the surrounding pre/post
/// analyzer chains.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CompiledSynonymKey {
    revisions: Vec<(String, String)>,
    pre_spec: AnalyzerSpec,
    post_spec: AnalyzerSpec,
}

const MAX_COMPILED_SYNONYM_CACHE: usize = 512;

fn compiled_synonym_cache() -> &'static Mutex<HashMap<CompiledSynonymKey, Arc<SynonymLookup>>> {
    static CACHE: OnceLock<Mutex<HashMap<CompiledSynonymKey, Arc<SynonymLookup>>>> =
        OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Resolve and cache the `(pre_analyzer, post_analyzer, lookup)` triple for an
/// [`AnalyzerSpec`] containing one or more `synonym:<set>` filters. Returns
/// `None` if `spec` references no synonym filter or none of its referenced
/// sets are present in `synonyms`.
fn compile_chain_synonyms(
    spec: &AnalyzerSpec,
    synonyms: &ResolvedSynonyms,
) -> Option<(Analyzer, Analyzer, Arc<SynonymLookup>)> {
    if synonyms.is_empty() {
        return None;
    }
    let first_syn_idx = spec
        .filters
        .iter()
        .position(|f| matches!(f, TokenFilterSpec::Synonym { .. }))?;
    let mut active_sets = Vec::new();
    let mut revisions = Vec::new();
    for f in &spec.filters {
        if let TokenFilterSpec::Synonym { set } = f {
            if let Some(found) = synonyms.get(set) {
                if found.rule_count > 0 {
                    active_sets.push(found);
                    revisions.push((set.clone(), found.revision.clone()));
                }
            }
        }
    }
    if active_sets.is_empty() {
        return None;
    }
    let pre_spec = AnalyzerSpec {
        tokenizer: spec.tokenizer,
        version: spec.version,
        filters: spec.filters[..first_syn_idx]
            .iter()
            .filter(|f| {
                !matches!(
                    f,
                    TokenFilterSpec::EdgeNgram { .. } | TokenFilterSpec::Synonym { .. }
                )
            })
            .cloned()
            .collect(),
    };
    let post_spec = AnalyzerSpec {
        tokenizer: TokenizerKind::Keyword,
        version: 0,
        filters: spec.filters[first_syn_idx + 1..]
            .iter()
            .filter(|f| {
                !matches!(
                    f,
                    TokenFilterSpec::EdgeNgram { .. } | TokenFilterSpec::Synonym { .. }
                )
            })
            .cloned()
            .collect(),
    };
    let pre_analyzer = Analyzer::new(&pre_spec);
    let post_analyzer = Analyzer::new(&post_spec);
    let key = CompiledSynonymKey {
        revisions,
        pre_spec,
        post_spec,
    };
    if let Ok(cache) = compiled_synonym_cache().lock() {
        if let Some(hit) = cache.get(&key) {
            return Some((pre_analyzer, post_analyzer, Arc::clone(hit)));
        }
    }
    let mut parsed_rules = Vec::new();
    for set in active_sets {
        if let Ok(rules) = kosha_core::synonyms::parse_solr_rules(&set.rules) {
            parsed_rules.extend(rules);
        }
    }
    let lookup = Arc::new(SynonymLookup::compile(
        &parsed_rules,
        |phrase| pre_analyzer.analyze(phrase),
        |tok| post_analyzer.filter(tok),
    ));
    if let Ok(mut cache) = compiled_synonym_cache().lock() {
        if cache.len() >= MAX_COMPILED_SYNONYM_CACHE {
            cache.clear();
        }
        cache.insert(key, Arc::clone(&lookup));
    }
    Some((pre_analyzer, post_analyzer, lookup))
}

#[inline]
fn is_sinhala_char(c: char) -> bool {
    matches!(c, '\u{0D80}'..='\u{0DFF}')
}

/// Count Sinhala base letters (independent vowels + consonants, excluding
/// dependent vowel signs, halant/al-lakuna, anusvara/visarga, and ZWJ).
fn sinhala_base_letters(s: &str) -> usize {
    s.chars()
        .filter(|c| matches!(c, '\u{0D85}'..='\u{0DC6}'))
        .count()
}

/// Productive Sinhala nominal and verbal suffixes ordered longest-first (#946).
///
/// Every suffix starts on a Sinhala consonant boundary, and stripping requires
/// at least 2 remaining Sinhala base letters and never splits a conjunct
/// cluster (trailing halant `්` or ZWJ `U+200D`).
const SINHALA_SUFFIXES: &[&str] = &[
    // Honorific plural + cases
    "වරුන්ගෙන්",
    "වරුන්ගේ",
    "වරුන්ට",
    "වරුන්",
    "වරු",
    // Animate indefinite + cases
    "යෙකුගෙන්",
    "යෙකුගේ",
    "යෙකුට",
    "යෙකු",
    "යෙක්",
    // Animate plural + cases
    "යන්ගෙන්",
    "යන්ගේ",
    "යන්ට",
    "යින්ගෙන්",
    "යින්ගේ",
    "යින්ට",
    "යන්",
    "යින්",
    "යෝ",
    // Animate singular definite + cases
    "යාගෙන්",
    "යාගේ",
    "යාට",
    "යා",
    // Inanimate plural + cases
    "වලින්",
    "වලදී",
    "වලට",
    "වල",
    "වල්",
    // Inanimate y-glide singular/indefinite + cases
    "යේදී",
    "යකින්",
    "යකට",
    "යෙන්",
    "යක්",
    "යක",
    "යට",
    "යේ",
    // Inanimate v-glide (after vowel) + cases
    "වකින්",
    "වකට",
    "වෙන්",
    "වක්",
    "වක",
    "වට",
    "වේ",
    "වන්",
    // General animate case endings
    "න්ගෙන්",
    "න්ගේ",
    "න්ට",
    "ගෙන්",
    "ගේ",
    // Productive verbal endings
    "න්නේ",
    "න්නට",
    "න්න",
    "නවා",
    "මින්",
    // Short productive nominal endings
    "කින්",
    "කට",
    "ක්",
    "ය",
    "ට",
];

/// Light, conservative Sinhala suffix stemmer (#946).
///
/// Non-Sinhala tokens pass through untouched. Sinhala tokens are normalized to
/// NFC before suffix matching so precomposed and decomposed vowel signs stem
/// identically.
pub(crate) fn stem_sinhala<'a>(token: &'a str) -> Cow<'a, str> {
    if !token.chars().any(is_sinhala_char) {
        return Cow::Borrowed(token);
    }
    use unicode_normalization::UnicodeNormalization;
    let normalized: Cow<'a, str> = if unicode_normalization::is_nfc(token) {
        Cow::Borrowed(token)
    } else {
        Cow::Owned(token.nfc().collect())
    };
    let s = normalized.as_ref();
    for suffix in SINHALA_SUFFIXES {
        if let Some(stem) = s.strip_suffix(suffix) {
            if !stem.ends_with('\u{0DCA}')
                && !stem.ends_with('\u{200D}')
                && sinhala_base_letters(stem) >= 2
            {
                return Cow::Owned(stem.to_owned());
            }
        }
    }
    // Definite `-ව` after long `-ා` (e.g. `ලංකාව` → `ලංකා`, `සේවාව` → `සේවා`,
    // `භාෂාව` → `භාෂා`), leaving short/non-`ා` stems like `මව` and `නව` intact.
    if let Some(stem) = s.strip_suffix('ව') {
        if stem.ends_with('\u{0DCF}') && sinhala_base_letters(stem) >= 2 {
            return Cow::Owned(stem.to_owned());
        }
    }
    normalized
}

/// `asciifolding`: letters that don't decompose to ASCII get an explicit
/// mapping; everything else is NFKD-decomposed with its combining marks
/// dropped, kept only when that leaves ASCII (so Greek, Cyrillic and CJK
/// letters are unchanged, as in Lucene).
pub(crate) fn ascii_fold(token: &str) -> String {
    use unicode_normalization::char::{decompose_compatible, is_combining_mark};
    let mut out = String::with_capacity(token.len());
    for c in token.chars() {
        if c.is_ascii() {
            out.push(c);
            continue;
        }
        // A decomposed accent on a Latin letter (`e` + U+0301) folds like
        // its precomposed form (`é`); marks on other scripts (Devanagari
        // vowel signs) are part of the word and stay.
        if is_combining_mark(c) && out.chars().last().is_some_and(|p| p.is_ascii_alphabetic()) {
            continue;
        }
        let mapped = match c {
            'ß' => "ss",
            'ẞ' => "SS",
            'æ' | 'ǽ' | 'ǣ' => "ae",
            'Æ' | 'Ǽ' | 'Ǣ' => "AE",
            'œ' => "oe",
            'Œ' => "OE",
            'ø' | 'ǿ' => "o",
            'Ø' | 'Ǿ' => "O",
            'đ' | 'ð' => "d",
            'Đ' | 'Ð' => "D",
            'ł' => "l",
            'Ł' => "L",
            'þ' => "th",
            'Þ' => "TH",
            'ı' => "i",
            'ħ' => "h",
            'Ħ' => "H",
            'ŧ' => "t",
            'Ŧ' => "T",
            'ŋ' => "n",
            'Ŋ' => "N",
            'ĸ' => "q",
            '\u{2018}' | '\u{2019}' | '\u{201A}' | '\u{2032}' => "'",
            '\u{201C}' | '\u{201D}' | '\u{201E}' | '\u{2033}' => "\"",
            '\u{2010}'..='\u{2015}' => "-",
            _ => "",
        };
        if !mapped.is_empty() {
            out.push_str(mapped);
            continue;
        }
        let mut base = String::new();
        decompose_compatible(c, |d| {
            if !is_combining_mark(d) {
                base.push(d);
            }
        });
        if !base.is_empty() && base.is_ascii() {
            out.push_str(&base);
        } else {
            out.push(c);
        }
    }
    out
}

/// Legacy (`standard@1`) words: whitespace split, ASCII punctuation
/// trimmed from the edges; a word that trims to nothing takes no position.
fn legacy_words(text: &str) -> impl Iterator<Item = (&str, u32)> {
    text.split_whitespace()
        .scan(0u32, |pos, word| {
            let w = word.trim_matches(|c: char| c.is_ascii_punctuation());
            if w.is_empty() {
                Some(None)
            } else {
                let p = *pos;
                *pos += 1;
                Some(Some((w, p)))
            }
        })
        .flatten()
}

pub(crate) fn legacy_tokenize_with_positions(text: &str) -> Vec<(String, u32)> {
    legacy_words(text)
        .map(|(w, p)| (w.to_lowercase(), p))
        .collect()
}

/// `standard@2` words: UAX #29 word boundaries (`unicode_words`, which
/// drops punctuation and whitespace segments), then each word split once
/// more at a `.` or `:` between two non-digits. UAX #29 deliberately
/// keeps `naïve.café` and `foo:bar` as one word (those are its MidNumLet
/// and MidLetter classes, meant for abbreviations and Swedish); text
/// scraped from HTML, CSV and mail bodies is far more often missing a
/// space there (#221). Decimal numbers (`3.14`, `v1.2`) stay whole.
///
/// Whitespace is always a UAX #29 word boundary, so the text is cut there
/// first and each all-ASCII chunk — nearly all of them in most corpora —
/// is segmented by [`ascii_words`], a direct implementation of the UAX #29
/// rules restricted to ASCII; only chunks with non-ASCII characters pay
/// for the full Unicode tables. `ascii_matches_unicode_segmentation`
/// checks the two agree.
fn unicode_words(text: &str) -> impl Iterator<Item = &str> {
    text.split_ascii_whitespace()
        .flat_map(|chunk| {
            if chunk.is_ascii() {
                ChunkWords::Ascii(ascii_words(chunk))
            } else {
                ChunkWords::Unicode(chunk.unicode_words())
            }
        })
        .flat_map(split_interior_separators)
}

/// One whitespace-free chunk's words, without boxing per chunk.
enum ChunkWords<A, U> {
    Ascii(A),
    Unicode(U),
}

impl<'a, A, U> Iterator for ChunkWords<A, U>
where
    A: Iterator<Item = &'a str>,
    U: Iterator<Item = &'a str>,
{
    type Item = &'a str;

    fn next(&mut self) -> Option<&'a str> {
        match self {
            ChunkWords::Ascii(words) => words.next(),
            ChunkWords::Unicode(words) => words.next(),
        }
    }
}

/// The reference implementation [`unicode_words`] must agree with.
/// Han, Hiragana, Katakana and Hangul: the scripts `cjk` bigrams.
fn is_cjk(c: char) -> bool {
    matches!(c as u32,
        0x1100..=0x11FF       // Hangul Jamo
        | 0x3005..=0x3007     // 々 〆 〇
        | 0x3040..=0x30FF     // Hiragana, Katakana
        | 0x3130..=0x318F     // Hangul compatibility Jamo
        | 0x31F0..=0x31FF     // Katakana phonetic extensions
        | 0x3400..=0x4DBF     // CJK extension A
        | 0x4E00..=0x9FFF     // CJK unified ideographs
        | 0xAC00..=0xD7AF     // Hangul syllables
        | 0xF900..=0xFAFF     // CJK compatibility ideographs
        | 0xFF66..=0xFF9F     // Halfwidth Katakana
        | 0x20000..=0x3134F) // CJK extensions B-G
}

/// The `cjk` tokenizer: UAX #29 words, except that each run of adjacent
/// CJK words becomes overlapping character bigrams (a one-character run
/// stays a unigram).
fn cjk_tokens(text: &str) -> Vec<String> {
    cjk_tokens_with_offsets(text)
        .into_iter()
        .map(|(t, _, _)| t)
        .collect()
}

fn cjk_tokens_with_offsets(text: &str) -> Vec<(String, usize, usize)> {
    fn flush(run: &mut Vec<(char, usize, usize)>, out: &mut Vec<(String, usize, usize)>) {
        match run.len() {
            0 => {}
            1 => out.push((run[0].0.to_string(), run[0].1, run[0].2)),
            _ => {
                for w in run.windows(2) {
                    let mut s = String::with_capacity(w[0].0.len_utf8() + w[1].0.len_utf8());
                    s.push(w[0].0);
                    s.push(w[1].0);
                    out.push((s, w[0].1, w[1].2));
                }
            }
        }
        run.clear();
    }
    let mut out = Vec::new();
    let mut run: Vec<(char, usize, usize)> = Vec::new();
    let mut run_end = 0;
    let base = text.as_ptr() as usize;
    // `standard@2` words, each cut further where it switches between CJK
    // and other characters (`서울2026` is `서울` then `2026`).
    for word in unicode_words(text) {
        let word_start = word.as_ptr() as usize - base;
        let mut at = word_start;
        let mut rest = word;
        while let Some(first) = rest.chars().next() {
            let cjk = is_cjk(first);
            let len = rest
                .char_indices()
                .find(|&(_, c)| is_cjk(c) != cjk)
                .map_or(rest.len(), |(i, _)| i);
            let (piece, tail) = rest.split_at(len);
            if cjk {
                if at != run_end {
                    flush(&mut run, &mut out);
                }
                for (ci, ch) in piece.char_indices() {
                    run.push((ch, at + ci, at + ci + ch.len_utf8()));
                }
                run_end = at + len;
            } else {
                flush(&mut run, &mut out);
                // A UAX #29 mid-word mark (`서울’Jazz`) is left at a CJK
                // cut; the word's own edges (`_status`) are kept.
                let mark = |c: char| !c.is_alphanumeric();
                let mut piece = piece;
                if at != word_start {
                    piece = piece.trim_start_matches(mark);
                }
                if !tail.is_empty() {
                    piece = piece.trim_end_matches(mark);
                }
                if !piece.is_empty() {
                    let p_start = piece.as_ptr() as usize - base;
                    out.push((piece.to_string(), p_start, p_start + piece.len()));
                }
            }
            at += len;
            rest = tail;
        }
    }
    flush(&mut run, &mut out);
    out
}

#[cfg(feature = "cjk")]
fn lindera_segmenter(kind: TokenizerKind) -> &'static lindera::segmenter::Segmenter {
    use lindera::dictionary::load_dictionary;
    use lindera::mode::Mode;
    use lindera::segmenter::Segmenter;

    fn load(uri: &str) -> Segmenter {
        let dict = load_dictionary(uri)
            .unwrap_or_else(|e| panic!("failed to load embedded Lindera dictionary {uri}: {e}"));
        Segmenter::new(Mode::Normal, dict, None)
    }

    match kind {
        TokenizerKind::Chinese => {
            static ZH: OnceLock<Segmenter> = OnceLock::new();
            ZH.get_or_init(|| load("embedded://cc-cedict"))
        }
        TokenizerKind::Japanese => {
            static JA: OnceLock<Segmenter> = OnceLock::new();
            JA.get_or_init(|| load("embedded://ipadic"))
        }
        TokenizerKind::Korean => {
            static KO: OnceLock<Segmenter> = OnceLock::new();
            KO.get_or_init(|| load("embedded://ko-dic"))
        }
        other => unreachable!("non-Lindera tokenizer {other:?}"),
    }
}

/// Dictionary-backed CJK tokenization via Lindera (`cc-cedict` / `ipadic` /
/// `ko-dic`, #814). Contiguous CJK spans go through Lindera; non-CJK spans
/// (Latin, Cyrillic, numbers, etc.) go through `standard@2` so mixed CJK +
/// Latin text keeps Latin tokens unchanged and preserves monotonic offsets.
#[cfg(feature = "cjk")]
fn lindera_tokens_with_offsets(kind: TokenizerKind, text: &str) -> Vec<(String, usize, usize)> {
    let segmenter = lindera_segmenter(kind);
    let mut out = Vec::new();
    let mut at = 0usize;
    let mut rest = text;
    while let Some(first) = rest.chars().next() {
        let cjk = is_cjk(first);
        let len = rest
            .char_indices()
            .find(|&(_, c)| is_cjk(c) != cjk)
            .map_or(rest.len(), |(i, _)| i);
        let (span, tail) = rest.split_at(len);
        if cjk {
            match segmenter.segment(Cow::Borrowed(span)) {
                Ok(tokens) => {
                    for tok in tokens {
                        let surface = tok.surface.as_ref();
                        if surface.trim().is_empty()
                            || !surface.chars().any(|c| c.is_alphanumeric() || is_cjk(c))
                        {
                            continue;
                        }
                        let start = at + tok.byte_start;
                        let end = at + tok.byte_end;
                        debug_assert!(end <= text.len() && start < end);
                        out.push((surface.to_string(), start, end));
                    }
                }
                Err(e) => {
                    // Embedded dictionaries never fail on valid UTF-8; fall back
                    // defensively by emitting the whole span rather than dropping data.
                    eprintln!("WARN: lindera segment failed for {:?}: {e}", kind.as_str());
                    out.push((span.to_string(), at, at + span.len()));
                }
            }
        } else {
            let span_base = span.as_ptr() as usize;
            for word in unicode_words(span) {
                let start = at + (word.as_ptr() as usize - span_base);
                out.push((word.to_string(), start, start + word.len()));
            }
        }
        at += len;
        rest = tail;
    }
    out
}

#[cfg(not(feature = "cjk"))]
fn lindera_tokens_with_offsets(kind: TokenizerKind, _text: &str) -> Vec<(String, usize, usize)> {
    panic!(
        "tokenizer {:?} requires the `cjk` cargo feature, which is not enabled in this build",
        kind.as_str()
    );
}

#[cfg(test)]
fn unicode_words_reference(text: &str) -> impl Iterator<Item = &str> {
    text.unicode_words().flat_map(split_interior_separators)
}

/// UAX #29 `unicode_words` for ASCII text without whitespace. Letters,
/// digits and `_` always join (WB5, WB8–WB10, WB13a/b). Between two
/// letters, `'` `.` `:` join (WB6/WB7: MidLetter, MidNumLet, Single_Quote);
/// between two digits, `'` `.` `,` `;` join (WB11/WB12: MidNum, MidNumLet,
/// Single_Quote). Everything else is a boundary, and a segment is a word
/// only if it holds a letter or digit.
fn ascii_words(chunk: &str) -> impl Iterator<Item = &str> {
    let bytes = chunk.as_bytes();
    let is_word = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let mut i = 0;
    std::iter::from_fn(move || {
        while i < bytes.len() {
            if !is_word(bytes[i]) {
                i += 1;
                continue;
            }
            let start = i;
            i += 1;
            loop {
                if i < bytes.len() && is_word(bytes[i]) {
                    i += 1;
                    continue;
                }
                if i + 1 < bytes.len() {
                    let (prev, mid, next) = (bytes[i - 1], bytes[i], bytes[i + 1]);
                    let letters = prev.is_ascii_alphabetic() && next.is_ascii_alphabetic();
                    let digits = prev.is_ascii_digit() && next.is_ascii_digit();
                    if (letters && matches!(mid, b'\'' | b'.' | b':'))
                        || (digits && matches!(mid, b'\'' | b'.' | b',' | b';'))
                    {
                        i += 2;
                        continue;
                    }
                }
                break;
            }
            let word = &chunk[start..i];
            if word.bytes().any(|b| b.is_ascii_alphanumeric()) {
                return Some(word);
            }
        }
        None
    })
}

fn is_interior_separator(c: char) -> bool {
    matches!(c, '.' | ':' | '\u{FF0E}' | '\u{FE13}' | '\u{2024}')
}

fn split_interior_separators(word: &str) -> InteriorSplit<'_> {
    InteriorSplit {
        rest: word,
        // Nearly every word has no separator: skip the char walk.
        plain: !word.contains(is_interior_separator),
    }
}

/// Iterator over the pieces of one UAX #29 word; see [`unicode_words`].
struct InteriorSplit<'a> {
    rest: &'a str,
    plain: bool,
}

impl<'a> Iterator for InteriorSplit<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<&'a str> {
        if self.plain {
            self.plain = false;
            let word = std::mem::take(&mut self.rest);
            return (!word.is_empty()).then_some(word);
        }
        while !self.rest.is_empty() {
            let word = self.rest;
            let mut prev: Option<char> = None;
            let mut cut: Option<(usize, usize)> = None;
            let mut chars = word.char_indices().peekable();
            while let Some((i, c)) = chars.next() {
                if is_interior_separator(c) {
                    let next = chars.peek().map(|&(_, n)| n);
                    let numeric =
                        prev.is_some_and(char::is_numeric) && next.is_some_and(char::is_numeric);
                    if !numeric {
                        cut = Some((i, i + c.len_utf8()));
                        break;
                    }
                }
                prev = Some(c);
            }
            match cut {
                Some((end, resume)) => {
                    self.rest = &word[resume..];
                    if end > 0 {
                        return Some(&word[..end]);
                    }
                }
                None => {
                    self.rest = "";
                    return Some(word);
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(names: &[&str]) -> AnalyzerSpec {
        let names: Vec<String> = names.iter().map(|s| s.to_string()).collect();
        AnalyzerSpec::resolve(&names, None).unwrap()
    }

    fn tokens(names: &[&str], text: &str) -> Vec<String> {
        Analyzer::new(&spec(names)).analyze(text)
    }

    #[test]
    fn asciifolding_drops_decomposed_accents() {
        assert_eq!(ascii_fold("cafe\u{301}"), "cafe");
        assert_eq!(ascii_fold("Mu\u{308}ller"), "Muller");
        assert_eq!(ascii_fold("\u{3b1}\u{301}"), "\u{3b1}\u{301}");
        assert_eq!(ascii_fold("o\u{301}\u{323}"), "o");
        // Devanagari vowel signs are combining marks but not accents.
        assert_ne!(ascii_fold("दिन"), ascii_fold("दीन"));
        assert_eq!(ascii_fold("दिन"), "दिन");
    }

    #[test]
    fn asciifolding_folds_to_ascii() {
        let chain = ["standard@2", "lowercase", "asciifolding"];
        assert_eq!(
            tokens(
                &chain,
                "Café Müller naïve Ångström Straße Æon ﬁle Øresund Łódź"
            ),
            ["cafe", "muller", "naive", "angstrom", "strasse", "aeon", "file", "oresund", "lodz"]
        );
        // Plain ASCII and letters with no ASCII form are unchanged.
        assert_eq!(tokens(&chain, "plain words"), ["plain", "words"]);
        assert_eq!(
            tokens(&chain, "ελληνικά 東京 москва"),
            ["ελληνικά", "東", "京", "москва"]
        );
        assert_eq!(ascii_fold("ＡＢＣ"), "ABC");
        // Positions are the tokenizer's, so phrases still line up.
        let positions = Analyzer::new(&spec(&chain)).analyze_with_positions("le café noir");
        assert_eq!(
            positions,
            [("le".into(), 0), ("cafe".into(), 1), ("noir".into(), 2)]
        );
        // Index-time and query-time analysis agree.
        assert_eq!(tokens(&chain, "CAFÉ"), tokens(&chain, "cafe"));
        // Without the filter, accents are kept (existing chains unchanged).
        assert_eq!(tokens(&["standard@2"], "café"), ["café"]);
    }

    /// The #221 table.
    #[test]
    fn unicode_standard_tokenizer_table() {
        let cases: &[(&str, &[&str])] = &[
            ("hello,world", &["hello", "world"]),
            ("foo(bar)", &["foo", "bar"]),
            ("state-of-the-art", &["state", "of", "the", "art"]),
            ("naïve.café", &["naïve", "café"]),
            ("日本語テキスト", &["日", "本", "語", "テキスト"]),
            // Unicode punctuation the legacy predicate ignored.
            ("«quoted»—dash。end、x", &["quoted", "dash", "end", "x"]),
            ("pi is 3.14, v1.2", &["pi", "is", "3.14", "v1.2"]),
            ("don't stop", &["don't", "stop"]),
            ("foo:bar", &["foo", "bar"]),
        ];
        for (input, expected) in cases {
            assert_eq!(tokens(&["standard@2"], input), *expected, "input {input:?}");
        }
        // And what the legacy tokenizer does with the same rows.
        assert_eq!(tokens(&["standard"], "hello,world"), ["hello,world"]);
        assert_eq!(tokens(&["standard"], "foo(bar)"), ["foo(bar"]);
        assert_eq!(tokens(&["standard"], "naïve.café"), ["naïve.café"]);
    }

    #[test]
    fn cjk_bigrams_runs_and_keeps_other_scripts_as_words() {
        assert_eq!(
            tokens(&["cjk"], "東京都に住んでいる"),
            ["東京", "京都", "都に", "に住", "住ん", "んで", "でい", "いる"]
        );
        assert_eq!(
            tokens(&["cjk"], "Kosha 検索エンジン v2!"),
            ["kosha", "検索", "索エ", "エン", "ンジ", "ジン", "v2"]
        );
        assert_eq!(tokens(&["cjk"], "猫 and 犬"), ["猫", "and", "犬"]);
        assert_eq!(
            tokens(&["cjk"], "안녕하세요"),
            ["안녕", "녕하", "하세", "세요"]
        );
        assert_eq!(tokens(&["cjk"], "我爱北京"), ["我爱", "爱北", "北京"]);
        assert!(tokens(&["cjk"], "").is_empty());
        assert_eq!(tokens(&["cjk"], "서울2026"), ["서울", "2026"]);
        assert_eq!(
            tokens(&["cjk"], "naïve.café 東京"),
            ["naïve", "café", "東京"]
        );
        assert_eq!(tokens(&["cjk"], "時々"), ["時々"]);
        assert_eq!(tokens(&["cjk"], "서울’Jazz"), ["서울", "jazz"]);
        assert_eq!(tokens(&["cjk"], "_status status"), ["_status", "status"]);
        let analyzer = Analyzer::new(&spec(&["cjk"]));
        let doc = analyzer.analyze_with_positions("私は東京都に住む");
        assert!(doc.windows(2).all(|w| w[1].1 == w[0].1 + 1), "{doc:?}");
        // A phrase is its bigrams at consecutive positions.
        let phrase = analyzer.analyze("東京都");
        assert_eq!(phrase, ["東京", "京都"]);
        let at = doc.iter().position(|(t, _)| t == "東京").unwrap();
        assert_eq!(doc[at + 1].0, "京都");
        // No single-character term, so one character does not match a word.
        assert!(!doc.iter().any(|(t, _)| t == "京"));
    }

    #[test]
    fn ascii_matches_unicode_segmentation() {
        // Deterministic xorshift fuzz over the characters UAX #29 treats
        // specially in ASCII, plus a few non-ASCII ones.
        let alphabet: Vec<char> = "aZ09_ '.:,;-()!?/\"\t\nxé日\u{301}—".chars().collect();
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..50_000 {
            let len = (next() % 16) as usize;
            let text: String = (0..len)
                .map(|_| alphabet[(next() % alphabet.len() as u64) as usize])
                .collect();
            assert_eq!(
                unicode_words(&text).collect::<Vec<_>>(),
                unicode_words_reference(&text).collect::<Vec<_>>(),
                "{text:?}"
            );
        }
        for text in [
            "don't 'tis rock'n'roll 1,000.5 1;2 10:30 a.1 a'1 __init__ _ v1.2.3 e.g. U.S.A.",
            "foo_bar-baz x__y 3.14.15 1'000 a:b:c ab..cd 1..2",
        ] {
            assert_eq!(
                unicode_words(text).collect::<Vec<_>>(),
                unicode_words_reference(text).collect::<Vec<_>>(),
                "{text:?}"
            );
        }
    }

    #[test]
    fn unicode_lowercasing_is_sane() {
        // Turkish dotted capital I lowercases to `i` + combining dot
        // (locale-independent Unicode lowercase), German ß is kept.
        assert_eq!(tokens(&["standard@2"], "İstanbul"), ["i\u{307}stanbul"]);
        assert_eq!(
            tokens(&["standard@2"], "Straße STRASSE"),
            ["straße", "strasse"]
        );
        assert_eq!(tokens(&["standard@2"], "ÉCOLE"), ["école"]);
    }

    #[test]
    fn positions_stay_in_lockstep_with_tokens() {
        for names in [
            &["standard"][..],
            &["standard@2"],
            &["standard@2", "stop", "stem"],
            &["whitespace"],
            &["keyword"],
        ] {
            let analyzer = Analyzer::new(&spec(names));
            for text in [
                "The quick, brown fox",
                "hello,world foo(bar) 日本語",
                "  ",
                "",
            ] {
                let with_positions = analyzer.analyze_with_positions(text);
                let plain = analyzer.analyze(text);
                assert_eq!(
                    with_positions
                        .iter()
                        .map(|(t, _)| t.clone())
                        .collect::<Vec<_>>(),
                    plain
                );
                assert!(with_positions.windows(2).all(|w| w[0].1 < w[1].1));
            }
        }
    }

    #[test]
    fn stop_filter_leaves_position_gaps() {
        let analyzer = Analyzer::new(&spec(&["standard", "stop"]));
        assert_eq!(
            analyzer.analyze_with_positions("State of the Art"),
            vec![("state".to_string(), 0), ("art".to_string(), 3)]
        );
    }

    #[test]
    fn language_stemmers_and_stopwords() {
        assert_eq!(
            tokens(
                &["standard@2", "lowercase", "stem_french"],
                "Chanteuses chanteuse"
            ),
            ["chanteux", "chanteux"]
        );
        // `german`: stopwords `die`, `und`, `das` dropped, both forms stemmed alike.
        let german = tokens(&["german"], "Die Häuser und das Haus");
        assert_eq!(german.len(), 2, "{german:?}");
        assert_eq!(german[0], german[1]);
        let spanish = tokens(&["spanish"], "los niños niño");
        assert_eq!(spanish.len(), 2, "{spanish:?}");
        assert_eq!(spanish[0], spanish[1]);
        assert_eq!(tokens(&["standard@2", "stop_french"], "le chat"), ["chat"]);
        // Every supported language resolves and builds with both stopwords and stemmer.
        for language in kosha_core::analysis::STEM_LANGUAGES {
            Analyzer::new(&spec(&[language]));
            Analyzer::new(&spec(&["standard@2", &format!("stem_{language}")]));
            Analyzer::new(&spec(&["standard@2", &format!("stop_{language}")]));
            let sw = kosha_core::analysis::stopwords_for(language)
                .unwrap_or_else(|| panic!("missing built-in stopwords for {language}"));
            assert!(!sw.is_empty(), "empty built-in stopwords for {language}");
        }
        assert!(AnalyzerSpec::resolve(&["standard".into(), "stop_klingon".into()], None).is_err());
        assert!(AnalyzerSpec::resolve(&["standard".into(), "stem_klingon".into()], None).is_err());
        assert!(AnalyzerSpec::resolve(&["klingon".into()], None).is_err());
        // `str::to_lowercase` turns a word-final `Σ` into `ς`; the list holds both.
        assert_eq!(tokens(&["greek"], "ΤΗΣ σπίτια").len(), 1);
        // A footer naming a language this build lacks stems as English.
        let fallback = rust_stemmers::Stemmer::create(stem_algorithm("klingon"));
        assert_eq!(fallback.stem("running"), "run");
        // A custom list replaces any built-in stopword list.
        let custom = ["உணவு".to_string()];
        let tamil_custom =
            Analyzer::new(&AnalyzerSpec::resolve(&["tamil".into()], Some(&custom)).unwrap());
        assert!(tamil_custom.analyze("மற்றும்").len() == 1);
        let own = ["chat".to_string()];
        let french = Analyzer::new(&AnalyzerSpec::resolve(&["french".into()], Some(&own)).unwrap());
        assert_eq!(french.analyze("le chat"), ["le"]);
    }

    #[test]
    fn sinhala_analyzer_stopwords_and_light_stemmer() {
        // `standard@2` keeps Sinhala combining vowel signs and ZWJ conjuncts whole.
        assert_eq!(
            tokens(&["standard@2"], "ශ්‍රී ලංකාවේ ආහාර සහ කොත්තු"),
            ["ශ්‍රී", "ලංකාවේ", "ආහාර", "සහ", "කොත්තු"]
        );

        // `stop_sinhala` drops common Sinhala function words while leaving content words.
        assert_eq!(
            tokens(
                &["standard@2", "lowercase", "stop_sinhala"],
                "මෙම ආපනශාලාව තුළ හොඳ කොත්තු සහ බිරියානි ඇත"
            ),
            ["ආපනශාලාව", "හොඳ", "කොත්තු", "බිරියානි"]
        );

        // Light suffix stemmer collapses inflected nominal & verbal forms to shared stems.
        let city_forms = [
            "නගර",
            "නගරය",
            "නගරයේ",
            "නගරයේදී",
            "නගරයට",
            "නගරයෙන්",
            "නගරයක්",
            "නගරවල",
            "නගරවලට",
            "නගරවලින්",
        ];
        for form in city_forms {
            assert_eq!(
                tokens(&["standard@2", "stem_sinhala"], form),
                ["නගර"],
                "unexpected stem for {form}"
            );
        }
        for form in ["සේවා", "සේවාව", "සේවාවේ", "සේවාවට", "සේවාවෙන්", "සේවාවක්", "සේවාවන්"]
        {
            assert_eq!(
                tokens(&["standard@2", "stem_sinhala"], form),
                ["සේවා"],
                "unexpected stem for {form}"
            );
        }
        for form in ["වෛද්‍ය", "වෛද්‍යවරු", "වෛද්‍යවරුන්", "වෛද්‍යවරුන්ට", "වෛද්‍යවරුන්ගේ"]
        {
            assert_eq!(
                tokens(&["standard@2", "stem_sinhala"], form),
                ["වෛද්‍ය"],
                "conjunct must not be split for {form}"
            );
        }
        for form in ["පාරිභෝගික", "පාරිභෝගිකයා", "පාරිභෝගිකයන්", "පාරිභෝගිකයින්", "පාරිභෝගිකයෙක්"]
        {
            assert_eq!(
                tokens(&["standard@2", "stem_sinhala"], form),
                ["පාරිභෝගික"],
                "unexpected stem for {form}"
            );
        }
        for form in ["පිසිනවා", "පිසින්නේ", "පිසින්න"] {
            assert_eq!(
                tokens(&["standard@2", "stem_sinhala"], form),
                ["පිසි"],
                "unexpected verb stem for {form}"
            );
        }

        // Short roots, common food words, and loanwords are not over-stemmed.
        for intact in [
            "රට",
            "කෑම",
            "බීම",
            "බත්",
            "පාන්",
            "චිකන්",
            "කොත්තු",
            "බිරියානි",
            "රොටී",
            "හොඳ",
            "අලුත්",
        ] {
            assert_eq!(
                tokens(&["standard@2", "stem_sinhala"], intact),
                [intact],
                "must not over-stem {intact}"
            );
        }

        // Decomposed (NFD-style) Sinhala vowel signs normalize and stem identically to NFC.
        let decomposed = "නගරය\u{0DD9}\u{0DCA}"; // නගරයේ with decomposed ෙ + ්
        assert_eq!(tokens(&["standard@2", "stem_sinhala"], decomposed), ["නගර"]);

        // Full `sinhala` analyzer combines `standard@2`, `lowercase`, `stop_sinhala`, `stem_sinhala`,
        // and leaves embedded English/numeric tokens intact.
        assert_eq!(
            tokens(&["sinhala"], "කොළඹ නගරයේ ආහාරය සහ Chicken 2026"),
            ["කොළඹ", "නගර", "ආහාර", "chicken", "2026"]
        );
    }

    #[test]
    fn tamil_analyzer_stopwords_and_stemmer() {
        // `stop_tamil` removes high-frequency Tamil function words.
        assert_eq!(
            tokens(
                &["standard@2", "lowercase", "stop_tamil"],
                "இந்த உணவகம் மற்றும் சுவையான உணவு உள்ளது"
            ),
            ["உணவகம்", "சுவையான", "உணவு"]
        );

        // Full `tamil` analyzer drops stopwords and stems inflected Tamil nouns.
        let a = tokens(&["tamil"], "உணவுகள் மற்றும் கடைகள்");
        let b = tokens(&["tamil"], "உணவு கடை");
        assert_eq!(a.len(), 2, "{a:?}");
        assert_eq!(a, b);
    }

    #[test]
    fn mixed_script_recommended_analyzer_preserves_indic_and_folds_latin() {
        // Recommended setup for mixed-script / romanized fields (#946):
        // `standard@2`, `lowercase`, `asciifolding` without a language stemmer.
        assert_eq!(
            tokens(
                &["standard@2", "lowercase", "asciifolding"],
                "Café Kōttu කොත්තු கொத்து 100%"
            ),
            ["cafe", "kottu", "කොත්තු", "கொத்து", "100"]
        );
    }

    #[test]
    fn builtin_stopword_lists_are_clean_and_deduplicated() {
        use std::collections::HashSet;
        for lang in kosha_core::analysis::STEM_LANGUAGES {
            let list = kosha_core::analysis::stopwords_for(lang).unwrap();
            let mut seen = HashSet::with_capacity(list.len());
            for &word in list {
                assert!(!word.is_empty(), "{lang}: empty stopword");
                assert_eq!(word, word.trim(), "{lang}: untrimmed stopword {word:?}");
                assert!(seen.insert(word), "{lang}: duplicate stopword {word:?}");
            }
        }
    }

    #[test]
    fn stemming_and_keyword_and_whitespace() {
        assert_eq!(
            tokens(&["standard", "stem"], "Running runs"),
            ["run", "run"]
        );
        assert_eq!(tokens(&["keyword"], "ABC-123 Rev B"), ["ABC-123 Rev B"]);
        assert_eq!(tokens(&["lowercase"], "ABC-123 Rev B"), ["abc-123 rev b"]);
        assert_eq!(tokens(&["whitespace"], "ABC-123, Rev"), ["ABC-123,", "Rev"]);
        assert!(tokens(&["keyword"], "").is_empty());
    }

    #[test]
    fn legacy_chain_matches_the_old_free_functions() {
        let analyzer = Analyzer::new(&AnalyzerSpec::legacy());
        for text in ["Hello, World!", "... a -- b", "naïve.café x(y)", ""] {
            assert_eq!(
                analyzer.analyze_with_positions(text),
                crate::tokenize_with_positions(text)
            );
        }
    }

    #[test]
    fn path_hierarchy_emits_every_prefix() {
        let spec = kosha_core::analysis::AnalyzerSpec::resolve(
            &["path_hierarchy".to_string(), "lowercase".to_string()],
            None,
        )
        .unwrap();
        let a = Analyzer::new(&spec);
        assert_eq!(a.analyze("/A/b/c"), ["/a", "/a/b", "/a/b/c"]);
        assert_eq!(a.analyze("a/b"), ["a", "a/b"]);
        assert!(a.analyze("").is_empty());
    }
}

#[cfg(test)]
mod max_token_length_tests {
    use super::*;

    fn analyze(names: &[&str], text: &str) -> Vec<(String, u32)> {
        let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
        Analyzer::new(&AnalyzerSpec::resolve(&names, None).unwrap()).analyze_with_positions(text)
    }

    #[test]
    fn drops_long_tokens_and_keeps_their_position() {
        assert_eq!(
            analyze(&["standard@2", "max_token_length:5"], "short toolong end"),
            [("short".to_string(), 0), ("end".to_string(), 2)]
        );
    }

    #[test]
    fn counts_characters_not_bytes() {
        assert_eq!(
            analyze(&["standard@2", "max_token_length:4"], "café naïve"),
            [("café".to_string(), 0)]
        );
    }

    #[test]
    fn rejects_bad_lengths() {
        for name in [
            "max_token_length:0",
            "max_token_length:70000",
            "max_token_length:x",
        ] {
            let names = vec!["standard@2".to_string(), name.to_string()];
            let err = AnalyzerSpec::resolve(&names, None).unwrap_err();
            assert!(err.contains("max_token_length"), "{err}");
        }
    }

    #[test]
    fn footer_round_trips() {
        let names = vec!["standard@2".to_string(), "max_token_length:255".to_string()];
        let spec = AnalyzerSpec::resolve(&names, None).unwrap();
        let json = serde_json::to_string(&spec).unwrap();
        assert!(json.contains(r#"{"type":"length","max":255}"#), "{json}");
        assert_eq!(serde_json::from_str::<AnalyzerSpec>(&json).unwrap(), spec);
    }
}

#[cfg(test)]
mod edge_ngram_tests {
    use super::*;

    fn analyze(names: &[&str], text: &str) -> Vec<(String, u32)> {
        let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
        Analyzer::new(&AnalyzerSpec::resolve(&names, None).unwrap()).analyze_with_positions(text)
    }

    #[test]
    fn emits_prefixes_at_same_position_and_strips_on_query() {
        let names = vec![
            "standard@2".to_string(),
            "lowercase".to_string(),
            "edge_ngram:2:5".to_string(),
        ];
        let spec = AnalyzerSpec::resolve(&names, None).unwrap();
        let index_analyzer = Analyzer::new(&spec);
        assert!(index_analyzer.has_expanding_filters());
        assert_eq!(
            index_analyzer.analyze_with_positions("Chicken Kottu"),
            vec![
                ("ch".into(), 0),
                ("chi".into(), 0),
                ("chic".into(), 0),
                ("chick".into(), 0),
                ("ko".into(), 1),
                ("kot".into(), 1),
                ("kott".into(), 1),
                ("kottu".into(), 1),
            ]
        );
        // Query-time form strips edge_ngram so queries stay exact lookups.
        let query_analyzer = Analyzer::new(&spec.for_query());
        assert!(!query_analyzer.has_expanding_filters());
        assert_eq!(
            query_analyzer.analyze_with_positions("chicken ko"),
            vec![("chicken".into(), 0), ("ko".into(), 1)]
        );
    }

    #[test]
    fn handles_unicode_char_boundaries_and_preserve_original() {
        // Multi-byte accented & South Asian scripts split on char boundaries.
        assert_eq!(
            analyze(&["standard@2", "edge_ngram:1:3"], "café කොත්තු"),
            vec![
                ("c".into(), 0),
                ("ca".into(), 0),
                ("caf".into(), 0),
                ("ක".into(), 1),
                ("කො".into(), 1),
                ("කොත".into(), 1),
            ]
        );
        // preserve_original emits tokens shorter than min_gram or longer than max_gram.
        assert_eq!(
            analyze(
                &["standard@2", "edge_ngram:2:4:preserve_original"],
                "a kottu"
            ),
            vec![
                ("a".into(), 0),
                ("ko".into(), 1),
                ("kot".into(), 1),
                ("kott".into(), 1),
                ("kottu".into(), 1),
            ]
        );
        // Without preserve_original, tokens shorter than min_gram are dropped.
        assert_eq!(
            analyze(&["standard@2", "edge_ngram:2:4"], "a kottu"),
            vec![("ko".into(), 1), ("kot".into(), 1), ("kott".into(), 1)]
        );
    }

    #[test]
    fn composes_with_asciifolding_and_stops() {
        assert_eq!(
            analyze(
                &["standard@2", "asciifolding", "stop", "edge_ngram:2:4"],
                "the Café"
            ),
            vec![("ca".into(), 1), ("caf".into(), 1), ("cafe".into(), 1)]
        );
    }

    #[test]
    fn synonyms_apply_pre_and_post_filters_and_skip_index_time() {
        let spec = AnalyzerSpec::resolve(
            &[
                "standard@2".into(),
                "lowercase".into(),
                "asciifolding".into(),
                "synonym:dishes".into(),
                "stem_english".into(),
            ],
            None,
        )
        .unwrap();
        // Index-time form drops `synonym:dishes` completely.
        let index_spec = spec.for_index();
        assert!(!index_spec.has_query_only_filters());
        assert_eq!(
            Analyzer::new(&index_spec).analyze("Café running"),
            vec!["cafe", "run"]
        );

        let mut resolved = ResolvedSynonyms::new();
        resolved.insert(
            "dishes".into(),
            Arc::new(kosha_core::SynonymSet {
                name: "dishes".into(),
                rules: vec![
                    "Café, Coffee Shop".into(),
                    "running, jogging".into(),
                    "kottu roti, koththu".into(),
                ],
                rule_count: 3,
                revision: "sha256:test1".into(),
                updated_at_ms: 0,
            }),
        );
        let analyzer = Analyzer::new(&spec);
        let slots = analyzer.analyze_query_slots("café jogging", &resolved);
        assert_eq!(slots.len(), 2);
        // "café" folds via asciifolding (pre) -> matches "Café, Coffee Shop" ->
        // expands to Single("cafe") and Phrase(["coffe", "shop"]) after stem_english (post).
        assert_eq!(
            slots[0].alternatives,
            vec![
                kosha_core::SynonymAlt::Single("cafe".into()),
                kosha_core::SynonymAlt::Phrase(vec!["coffe".into(), "shop".into()]),
            ]
        );
        // "jogging" matches "running, jogging" (pre) -> stems both outputs to "jog", "run" (post).
        assert_eq!(
            slots[1].alternatives,
            vec![
                kosha_core::SynonymAlt::Single("jog".into()),
                kosha_core::SynonymAlt::Single("run".into()),
            ]
        );
    }

    #[cfg(feature = "cjk")]
    #[test]
    fn lindera_cjk_golden_tokenization_mixed_latin_and_monotonic_offsets() {
        let resolve = |n: &str| AnalyzerSpec::resolve(&[n.to_string()], None).unwrap();
        // Golden Japanese sentence from #814:
        // 東京都に住んでいる → 東京 / 都 / に / 住ん / で / いる
        let ja = Analyzer::try_new(&resolve("japanese")).unwrap();
        let ja_toks = ja.analyze("東京都に住んでいる");
        assert_eq!(ja_toks, ["東京", "都", "に", "住ん", "で", "いる"]);

        // Golden Chinese sentence (cc-cedict): multi-char words segmented.
        let zh = Analyzer::try_new(&resolve("chinese")).unwrap();
        let zh_text = "北京市是中国首都";
        let zh_toks = zh.analyze(zh_text);
        assert!(
            zh_toks.iter().any(|t| t.chars().count() >= 2),
            "expected multi-char Chinese tokens from cc-cedict, got {zh_toks:?}"
        );
        assert!(
            zh_toks.contains(&"中国".to_string()) || zh_toks.contains(&"北京".to_string()),
            "expected dictionary words in {zh_toks:?}"
        );

        // Golden Korean sentence (ko-dic): multi-char words segmented from particles.
        let ko = Analyzer::try_new(&resolve("korean")).unwrap();
        let ko_text = "서울특별시에 살고 있습니다";
        let ko_toks = ko.analyze(ko_text);
        assert!(
            ko_toks.iter().any(|t| t == "서울" || t == "서울특별시"),
            "expected Korean morphological tokens from ko-dic, got {ko_toks:?}"
        );

        // Mixed CJK + Latin text: Latin tokens match `standard@2` verbatim.
        let std2 = Analyzer::new(&resolve("standard@2"));
        let latin_only = "Hello Rust_2026 Tokyo-City 3.14";
        let want_latin = std2.analyze(latin_only);
        for lang in ["chinese", "japanese", "korean"] {
            let a = Analyzer::try_new(&resolve(lang)).unwrap();
            assert_eq!(a.analyze(latin_only), want_latin, "{lang} altered Latin");
            let mixed = "東京都に住んでいる Hello Rust_2026 東京都!";
            let mixed_toks = a.analyze_with_offsets(mixed);
            assert!(
                mixed_toks.iter().any(|t| t.text == "hello")
                    && mixed_toks.iter().any(|t| t.text == "rust_2026"),
                "{lang} mixed tokens: {mixed_toks:?}"
            );
            // Offsets and positions are strictly monotonic and slice valid UTF-8.
            let mut prev_pos = None;
            let mut prev_start = 0usize;
            for tok in &mixed_toks {
                assert!(tok.offset_from < tok.offset_to && tok.offset_to <= mixed.len());
                assert!(mixed.is_char_boundary(tok.offset_from));
                assert!(mixed.is_char_boundary(tok.offset_to));
                assert!(
                    tok.offset_from >= prev_start,
                    "{lang}: non-monotonic offset_from in {mixed_toks:?}"
                );
                if let Some(p) = prev_pos {
                    assert!(
                        tok.position > p,
                        "{lang}: non-monotonic position in {mixed_toks:?}"
                    );
                }
                prev_start = tok.offset_from;
                prev_pos = Some(tok.position);
            }
            // analyze_with_positions agrees 1:1 with analyze_with_offsets.
            let pos_only: Vec<(String, u32)> = mixed_toks
                .iter()
                .map(|t| (t.text.clone(), t.position))
                .collect();
            assert_eq!(a.analyze_with_positions(mixed), pos_only);
        }
    }

    #[cfg(not(feature = "cjk"))]
    #[test]
    fn lindera_cjk_try_new_fails_loudly_without_feature() {
        for kind in [
            TokenizerKind::Chinese,
            TokenizerKind::Japanese,
            TokenizerKind::Korean,
        ] {
            let spec = AnalyzerSpec {
                tokenizer: kind,
                version: 0,
                filters: vec![TokenFilterSpec::Lowercase],
            };
            let err = Analyzer::try_new(&spec).unwrap_err();
            assert!(
                matches!(err, KoshaError::UnsupportedFeature(ref m) if m.contains("cjk") && m.contains(kind.as_str())),
                "{err:?}"
            );
        }
    }
}
