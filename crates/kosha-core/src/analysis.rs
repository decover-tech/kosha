//! Analyzer configuration: the namespace schema's `analyzer` setting
//! (issue #220) and the per-segment record of how a segment's text was
//! analyzed (issues #220, #221).
//!
//! The implementations live in `kosha_segment::analysis`; this module holds
//! only the serializable descriptions, because the segment [`Footer`]
//! records them and every crate reads footers.
//!
//! **Why a segment records its analysis.** The inverted index holds
//! whatever terms the analyzer produced when the segment was written. A
//! query only matches if its text is analyzed the same way, so a change
//! to an analyzer — a new tokenizer version, a stemmer, a schema edit —
//! would silently make older segments return zero hits for the affected
//! terms. Instead each segment records the exact chains it used
//! ([`SegmentAnalysis`]), and the query is analyzed *per segment* with that
//! segment's chains. Old segments keep answering with the analysis they
//! were written with until compaction rewrites them under the current
//! schema.
//!
//! [`Footer`]: crate::Footer

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Built-in English stopword list (Lucene's `EnglishAnalyzer` default set).
///
/// Resolved specs copy the list into the footer instead of referring to
/// it by name, so changing this list later can never change what an
/// existing segment means.
pub const ENGLISH_STOPWORDS: &[&str] = &[
    "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is", "it",
    "no", "not", "of", "on", "or", "such", "that", "the", "their", "then", "there", "these",
    "they", "this", "to", "was", "will", "with",
];

/// Languages the `stem_<language>` / `stop_<language>` filters (and the
/// `<language>` analyzer shorthand) accept: the 18 Snowball stemmer languages
/// `rust-stemmers` ships plus Sinhala's light suffix stemmer (#804, #946).
pub const STEM_LANGUAGES: &[&str] = &[
    "arabic",
    "danish",
    "dutch",
    "english",
    "finnish",
    "french",
    "german",
    "greek",
    "hungarian",
    "italian",
    "norwegian",
    "portuguese",
    "romanian",
    "russian",
    "sinhala",
    "spanish",
    "swedish",
    "tamil",
    "turkish",
];

/// The built-in stopword list for `language`, or `None` for an unknown name.
pub fn stopwords_for(language: &str) -> Option<&'static [&'static str]> {
    use crate::stopwords as sw;
    Some(match language {
        "english" => ENGLISH_STOPWORDS,
        "arabic" => sw::ARABIC,
        "danish" => sw::DANISH,
        "dutch" => sw::DUTCH,
        "finnish" => sw::FINNISH,
        "french" => sw::FRENCH,
        "german" => sw::GERMAN,
        "greek" => sw::GREEK,
        "hungarian" => sw::HUNGARIAN,
        "italian" => sw::ITALIAN,
        "norwegian" => sw::NORWEGIAN,
        "portuguese" => sw::PORTUGUESE,
        "romanian" => sw::ROMANIAN,
        "russian" => sw::RUSSIAN,
        "sinhala" => sw::SINHALA,
        "spanish" => sw::SPANISH,
        "swedish" => sw::SWEDISH,
        "tamil" => sw::TAMIL,
        "turkish" => sw::TURKISH,
        _ => return None,
    })
}

fn stop_filter(language: &str, custom: Option<&[String]>) -> TokenFilterSpec {
    TokenFilterSpec::Stop {
        words: match custom {
            Some(words) => words.to_vec(),
            None => stopwords_for(language)
                .unwrap_or_default()
                .iter()
                .map(|w| w.to_string())
                .collect(),
        },
    }
}

fn stem_language(name: &str) -> Option<&'static str> {
    STEM_LANGUAGES.iter().copied().find(|l| *l == name)
}

/// The legacy `standard` tokenizer: split on whitespace, trim ASCII
/// punctuation from each word's edges. Every segment written before
/// analyzers were versioned used it.
pub const STANDARD_TOKENIZER_V1: u32 = 1;
/// Unicode `standard` tokenizer: UAX #29 word boundaries (issue #221).
pub const STANDARD_TOKENIZER_V2: u32 = 2;
/// What a bare `standard` (or no analyzer at all) resolves to. Kept at the
/// legacy version so default segments stay byte-identical and an older
/// binary reading them sees exactly what it wrote; the Unicode tokenizer
/// is opt-in via `standard@2`. See README "Analyzers".
pub const DEFAULT_STANDARD_TOKENIZER_VERSION: u32 = STANDARD_TOKENIZER_V1;

/// How text is split into tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TokenizerKind {
    /// Word tokenizer; behavior depends on [`AnalyzerSpec::version`].
    Standard,
    /// Split on Unicode whitespace only; tokens keep their punctuation.
    Whitespace,
    /// The whole value is one token, untouched.
    Keyword,
    /// Every `/`-delimited prefix of the value, all at position 0
    /// (`/a/b/c` → `/a`, `/a/b`, `/a/b/c`): Lucene's `path_hierarchy`.
    #[serde(rename = "path_hierarchy")]
    PathHierarchy,
    /// UAX #29 words, with each run of Han, Hiragana, Katakana or Hangul
    /// split into overlapping bigrams (a lone character is a unigram), like
    /// Lucene's `CJKBigramFilter` (#814). Dictionary-free, so it needs no
    /// per-language data.
    Cjk,
    /// Chinese dictionary morphological tokenizer (Lindera `cc-cedict`, #814).
    /// Requires the `cjk` Cargo feature at runtime; deserializes unconditionally
    /// so footers stay readable by non-CJK operations and fail loudly on queries
    /// that need it.
    Chinese,
    /// Japanese dictionary morphological tokenizer (Lindera `ipadic`, #814).
    Japanese,
    /// Korean dictionary morphological tokenizer (Lindera `ko-dic`, #814).
    Korean,
}

impl TokenizerKind {
    /// Canonical lowercase name as recorded in segment footers and schemas.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Whitespace => "whitespace",
            Self::Keyword => "keyword",
            Self::PathHierarchy => "path_hierarchy",
            Self::Cjk => "cjk",
            Self::Chinese => "chinese",
            Self::Japanese => "japanese",
            Self::Korean => "korean",
        }
    }

    /// Embedded Lindera dictionary backing this tokenizer, if any (#814).
    pub fn dictionary_name(self) -> Option<&'static str> {
        match self {
            Self::Chinese => Some("cc-cedict"),
            Self::Japanese => Some("ipadic"),
            Self::Korean => Some("ko-dic"),
            _ => None,
        }
    }

    /// True when this tokenizer requires the `cjk` Cargo feature.
    pub fn requires_cjk_feature(self) -> bool {
        matches!(self, Self::Chinese | Self::Japanese | Self::Korean)
    }

    /// True when this binary has the implementation compiled in.
    pub fn is_compiled_in(self) -> bool {
        !self.requires_cjk_feature() || cfg!(feature = "cjk")
    }

    /// Fails loudly with [`crate::KoshaError::UnsupportedFeature`] when this
    /// binary was built without the Cargo feature needed by `self`.
    pub fn check_supported(self) -> Result<(), crate::KoshaError> {
        if self.is_compiled_in() {
            Ok(())
        } else {
            let dict = self.dictionary_name().unwrap_or("unknown");
            Err(crate::KoshaError::UnsupportedFeature(format!(
                "tokenizer {:?} (dictionary {:?}) requires the `cjk` cargo feature, \
                 which is not enabled in this build",
                self.as_str(),
                dict
            )))
        }
    }
}

/// Default minimum gram length for bare `edge_ngram` (#945).
pub const DEFAULT_EDGE_NGRAM_MIN: u32 = 1;
/// Default maximum gram length for bare `edge_ngram` (#945).
pub const DEFAULT_EDGE_NGRAM_MAX: u32 = 20;
/// Largest `max_gram` accepted for `edge_ngram` (#945).
pub const MAX_EDGE_NGRAM_MAX: u32 = 64;

/// One token filter, applied in order after the tokenizer.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum TokenFilterSpec {
    /// Unicode lowercase (`str::to_lowercase`).
    Lowercase,
    /// Drop these tokens. A dropped token still consumes a position, so
    /// a phrase query keeps the gap (Lucene's position-increment
    /// semantics) and a phrase spanning a removed stopword still matches.
    Stop { words: Vec<String> },
    /// Snowball stemmer (`rust-stemmers`), one of [`STEM_LANGUAGES`].
    Stem { language: String },
    /// Fold letters with diacritics and ligatures to their ASCII form
    /// (`café` to `cafe`, `straße` to `strasse`), like Lucene's
    /// `ASCIIFoldingFilter`. Characters with no ASCII form are kept.
    AsciiFolding,
    /// Drop tokens longer than `max` characters (#820), like Lucene's
    /// `max_token_length`. A dropped token still consumes a position.
    Length { max: u32 },
    /// Emit prefix edge n-grams of `min_gram..=max_gram` characters at the
    /// same token position, **at index time only** (#945). Query-time
    /// analysis drops this filter ([`AnalyzerSpec::for_query`]) so the
    /// query keeps its normal analyzer.
    #[serde(rename = "edge_ngram")]
    EdgeNgram {
        min_gram: u32,
        max_gram: u32,
        #[serde(default, skip_serializing_if = "is_false")]
        preserve_original: bool,
    },
    /// Expand query terms using a tenant-scoped synonym set, **at query time
    /// only** (#947). Index-time analysis drops this filter
    /// ([`AnalyzerSpec::for_index`]) so segment footers stay self-describing
    /// and synonym updates apply to searches immediately without reindexing.
    #[serde(rename = "synonym")]
    Synonym { set: String },
}

/// A fully resolved analysis chain: everything needed to reproduce a
/// segment's terms, with nothing looked up by name at query time.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct AnalyzerSpec {
    pub tokenizer: TokenizerKind,
    /// Tokenizer version. Only meaningful for [`TokenizerKind::Standard`]
    /// (`1` legacy, `2` UAX #29); `0` for the others.
    #[serde(default)]
    pub version: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filters: Vec<TokenFilterSpec>,
}

impl AnalyzerSpec {
    /// The chain every pre-#220 segment was written with.
    pub fn legacy() -> Self {
        Self::standard(STANDARD_TOKENIZER_V1)
    }

    fn standard(version: u32) -> Self {
        Self {
            tokenizer: TokenizerKind::Standard,
            version,
            filters: vec![TokenFilterSpec::Lowercase],
        }
    }

    pub fn is_legacy(&self) -> bool {
        // Field by field rather than `== Self::legacy()`: no allocation, and
        // it runs per segment on the query hot path.
        self.tokenizer == TokenizerKind::Standard
            && self.version == STANDARD_TOKENIZER_V1
            && self.filters == [TokenFilterSpec::Lowercase]
    }

    /// Fails loudly if this chain's tokenizer requires a Cargo feature (such as
    /// `cjk`) that is not compiled into this binary.
    pub fn check_supported(&self) -> Result<(), crate::KoshaError> {
        self.tokenizer.check_supported()
    }

    /// Whether this chain contains any index-time-only filter (such as
    /// `edge_ngram`, #945) that must be omitted when analyzing queries.
    pub fn has_index_only_filters(&self) -> bool {
        self.filters
            .iter()
            .any(|f| matches!(f, TokenFilterSpec::EdgeNgram { .. }))
    }

    /// Whether this chain contains any query-time-only filter (such as
    /// `synonym:<set>`, #947) that must be omitted when indexing segments.
    pub fn has_query_only_filters(&self) -> bool {
        self.filters
            .iter()
            .any(|f| matches!(f, TokenFilterSpec::Synonym { .. }))
    }

    /// The index-time form of this chain: strips query-time-only filters
    /// (`synonym:<set>`, #947) so segment footers stay self-describing and
    /// readable by older binaries.
    pub fn for_index(&self) -> Self {
        if !self.has_query_only_filters() {
            return self.clone();
        }
        Self {
            tokenizer: self.tokenizer,
            version: self.version,
            filters: self
                .filters
                .iter()
                .filter(|f| !matches!(f, TokenFilterSpec::Synonym { .. }))
                .cloned()
                .collect(),
        }
    }

    /// Names of tenant synonym sets referenced by this chain, in order.
    pub fn referenced_synonym_sets(&self) -> Vec<&str> {
        self.filters
            .iter()
            .filter_map(|f| match f {
                TokenFilterSpec::Synonym { set } => Some(set.as_str()),
                _ => None,
            })
            .collect()
    }

    /// The query-time form of this chain: strips index-time-only filters
    /// (`edge_ngram`, #945) while keeping the tokenizer and all other filters
    /// intact.
    pub fn for_query(&self) -> Self {
        if !self.has_index_only_filters() {
            return self.clone();
        }
        Self {
            tokenizer: self.tokenizer,
            version: self.version,
            filters: self
                .filters
                .iter()
                .filter(|f| !matches!(f, TokenFilterSpec::EdgeNgram { .. }))
                .cloned()
                .collect(),
        }
    }

    /// Resolve a schema `analyzer` list: the first name picks the analyzer
    /// (`standard`, `standard@1`, `standard@2`, `keyword`, `lowercase`,
    /// `whitespace`, `cjk`, or a language from [`STEM_LANGUAGES`]: `standard@2`,
    /// `lowercase`, that language's stopwords and stemmer), every later
    /// name appends a filter (`lowercase`, `asciifolding`, `stop`, `stem`,
    /// `stop_<language>`, `stem_<language>`). An empty list is `standard`.
    /// `stopwords`, when given, replaces the built-in list for `stop`.
    pub fn resolve(names: &[String], stopwords: Option<&[String]>) -> Result<Self, String> {
        // Proto `repeated` fields cannot be absent, only empty.
        let stopwords = stopwords.filter(|words| !words.is_empty());
        let mut names = names.iter().map(|n| n.trim());
        let mut spec = match names.next() {
            None | Some("standard") => Self::standard(DEFAULT_STANDARD_TOKENIZER_VERSION),
            Some("standard@1") => Self::standard(STANDARD_TOKENIZER_V1),
            Some("standard@2") => Self::standard(STANDARD_TOKENIZER_V2),
            Some("keyword") => Self {
                tokenizer: TokenizerKind::Keyword,
                version: 0,
                filters: Vec::new(),
            },
            // Whole value, lowercased: case-insensitive exact match.
            Some("lowercase") => Self {
                tokenizer: TokenizerKind::Keyword,
                version: 0,
                filters: vec![TokenFilterSpec::Lowercase],
            },
            Some("path_hierarchy") => Self {
                tokenizer: TokenizerKind::PathHierarchy,
                version: 0,
                filters: Vec::new(),
            },
            // CJK bigrams, other scripts as `standard@2` words; lowercased.
            Some("cjk") => Self {
                tokenizer: TokenizerKind::Cjk,
                version: 0,
                filters: vec![TokenFilterSpec::Lowercase],
            },
            // Lindera dictionary tokenizers (#814): `chinese` (cc-cedict),
            // `japanese` (ipadic), `korean` (ko-dic). Also accepts explicit
            // `<lang>:<dict>` for validation, rejecting unknown dictionaries
            // with a clear 400.
            Some(name)
                if matches!(name, "chinese" | "japanese" | "korean")
                    || name.starts_with("chinese:")
                    || name.starts_with("japanese:")
                    || name.starts_with("korean:")
                    || name.starts_with("cjk:") =>
            {
                let (kind, expected_dict) = match name.split_once(':') {
                    None => match name {
                        "chinese" => (TokenizerKind::Chinese, "cc-cedict"),
                        "japanese" => (TokenizerKind::Japanese, "ipadic"),
                        "korean" => (TokenizerKind::Korean, "ko-dic"),
                        _ => unreachable!(),
                    },
                    Some((lang, dict)) => {
                        let (kind, expected) = match lang {
                            "chinese" => (TokenizerKind::Chinese, "cc-cedict"),
                            "japanese" => (TokenizerKind::Japanese, "ipadic"),
                            "korean" => (TokenizerKind::Korean, "ko-dic"),
                            _ => {
                                return Err(format!(
                                    "unknown CJK dictionary {name:?}; expected chinese (cc-cedict), \
                                     japanese (ipadic), or korean (ko-dic)"
                                ));
                            }
                        };
                        if dict != expected {
                            return Err(format!(
                                "unknown dictionary {dict:?} for analyzer {lang:?}; expected {expected:?}"
                            ));
                        }
                        (kind, expected)
                    }
                };
                if !kind.is_compiled_in() {
                    return Err(format!(
                        "analyzer {:?} (dictionary {:?}) requires the `cjk` cargo feature, \
                         which is not enabled in this build",
                        kind.as_str(),
                        expected_dict
                    ));
                }
                Self {
                    tokenizer: kind,
                    version: 0,
                    filters: vec![TokenFilterSpec::Lowercase],
                }
            }
            // Whitespace split, case and punctuation preserved.
            Some("whitespace") => Self {
                tokenizer: TokenizerKind::Whitespace,
                version: 0,
                filters: Vec::new(),
            },
            // Elasticsearch's language analyzers: Unicode words, lowercase,
            // the language's stopwords (where one ships), its stemmer.
            Some(name) if stem_language(name).is_some() => {
                let mut spec = Self::standard(STANDARD_TOKENIZER_V2);
                if stopwords.is_some() || stopwords_for(name).is_some() {
                    spec.filters.push(stop_filter(name, stopwords));
                }
                spec.filters.push(TokenFilterSpec::Stem {
                    language: name.into(),
                });
                spec
            }
            Some(other) => {
                return Err(format!(
                    "unknown analyzer {other:?}; expected one of standard, standard@1, \
                     standard@2, keyword, lowercase, whitespace, path_hierarchy, cjk, \
                     chinese, japanese, korean, or a language ({})",
                    STEM_LANGUAGES.join(", ")
                ))
            }
        };
        for name in names {
            let filter = match name {
                "lowercase" => TokenFilterSpec::Lowercase,
                "asciifolding" => TokenFilterSpec::AsciiFolding,
                "stop" => stop_filter("english", stopwords),
                "stem" => TokenFilterSpec::Stem {
                    language: "english".into(),
                },
                other => match other.split_once('_') {
                    Some(("stem", language)) if stem_language(language).is_some() => {
                        TokenFilterSpec::Stem {
                            language: language.into(),
                        }
                    }
                    Some(("stop", language))
                        if stem_language(language).is_some()
                            && (stopwords.is_some() || stopwords_for(language).is_some()) =>
                    {
                        stop_filter(language, stopwords)
                    }
                    _ => match other.strip_prefix("max_token_length:") {
                        Some(n) => match n.trim().parse::<u32>() {
                            Ok(max @ 1..=65535) => TokenFilterSpec::Length { max },
                            _ => {
                                return Err(format!(
                                    "{other:?}: max_token_length must be an integer from 1 to 65535"
                                ))
                            }
                        },
                        None => match parse_edge_ngram_filter(other) {
                            Some(Ok(spec)) => spec,
                            Some(Err(err)) => return Err(err),
                            None => match parse_synonym_filter(other) {
                                Some(Ok(spec)) => spec,
                                Some(Err(err)) => return Err(err),
                                None => {
                                    return Err(format!(
                                        "unknown token filter {other:?}; expected lowercase, asciifolding, stop, stem, \
                                         stem_<language>, stop_<language>, max_token_length:N, \
                                         edge_ngram[:MIN:MAX[:preserve_original]] or synonym:<set> \
                                         (languages: {})",
                                        STEM_LANGUAGES.join(", ")
                                    ))
                                }
                            },
                        },
                    },
                },
            };
            spec.filters.push(filter);
        }
        if stopwords.is_some()
            && !spec
                .filters
                .iter()
                .any(|f| matches!(f, TokenFilterSpec::Stop { .. }))
        {
            return Err("`stopwords` given without a `stop` filter in `analyzer`".into());
        }
        Ok(spec)
    }
}

/// Parse `"synonym:<set_name>"` (#947). Returns `None` if `raw` does not
/// start with `"synonym:"`.
fn parse_synonym_filter(raw: &str) -> Option<Result<TokenFilterSpec, String>> {
    let set = raw.strip_prefix("synonym:")?.trim();
    match crate::synonyms::validate_synonym_set_name(set) {
        Ok(()) => Some(Ok(TokenFilterSpec::Synonym {
            set: set.to_string(),
        })),
        Err(err) => Some(Err(format!("{raw:?}: {err}"))),
    }
}

/// Parse `"edge_ngram"`, `"edge_ngram:MIN:MAX"`, or
/// `"edge_ngram:MIN:MAX:preserve_original"` (#945). Returns `None` if `raw`
/// does not name an edge n-gram filter.
fn parse_edge_ngram_filter(raw: &str) -> Option<Result<TokenFilterSpec, String>> {
    if raw == "edge_ngram" {
        return Some(Ok(TokenFilterSpec::EdgeNgram {
            min_gram: DEFAULT_EDGE_NGRAM_MIN,
            max_gram: DEFAULT_EDGE_NGRAM_MAX,
            preserve_original: false,
        }));
    }
    let rest = raw.strip_prefix("edge_ngram:")?;
    let parts: Vec<&str> = rest.split(':').map(str::trim).collect();
    if !(2..=3).contains(&parts.len()) {
        return Some(Err(format!(
            "{raw:?}: expected edge_ngram:MIN:MAX or edge_ngram:MIN:MAX:preserve_original"
        )));
    }
    let min_gram = match parts[0].parse::<u32>() {
        Ok(v) if v >= 1 => v,
        _ => {
            return Some(Err(format!(
                "{raw:?}: edge_ngram min_gram must be an integer >= 1"
            )))
        }
    };
    let max_gram = match parts[1].parse::<u32>() {
        Ok(v) if v >= min_gram && v <= MAX_EDGE_NGRAM_MAX => v,
        _ => {
            return Some(Err(format!(
                "{raw:?}: edge_ngram max_gram must be an integer from {min_gram} to {MAX_EDGE_NGRAM_MAX}"
            )))
        }
    };
    let preserve_original = match parts.get(2).copied() {
        None => false,
        Some("preserve_original" | "true") => true,
        Some("false") => false,
        Some(other) => {
            return Some(Err(format!(
                "{raw:?}: unknown edge_ngram option {other:?}; expected preserve_original"
            )))
        }
    };
    Some(Ok(TokenFilterSpec::EdgeNgram {
        min_gram,
        max_gram,
        preserve_original,
    }))
}

/// Dynamic field typing mode for schemaless JSON ingestion (#704),
/// primarily used by the OpenSearch document and `_bulk` endpoints.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DynamicMappingMode {
    /// Legacy default: JSON strings map to `Text`, numbers to `Float`.
    #[default]
    Default,
    /// Log-optimized dynamic mapping (#704): ISO-8601 date strings map to
    /// `Date`, short strings (`<= 256` chars) map to `Keyword` (avoiding
    /// inverted-index postings bloat on dynamic labels/tags), longer strings
    /// map to `Text`, and whole integers map to `Integer`. Explicit schema
    /// field types always override dynamic inference.
    Log,
    /// Log multi-field mode (#704): ISO-8601 date strings map to `Date`,
    /// whole integers map to `Integer`, and strings map to `Text` (searchable
    /// full-text while still filterable/aggregatable via `.keyword` /
    /// `text_filter_ignore_above`).
    LogTextAndKeyword,
}

/// Default field name tracked for per-segment timestamp bounds (#702),
/// time-window compaction (#709), and whole-segment retention (#708).
pub const DEFAULT_TIME_FIELD: &str = "@timestamp";

fn default_true() -> bool {
    true
}

fn default_max_windows_per_flush() -> usize {
    8
}

/// Time-window partitioning & compaction configuration for log/time-series
/// namespaces (#709). Keeps each segment's time span within a single bucket so
/// pre-hydration range pruning (#702) and whole-segment retention (#708) stay
/// effective even with out-of-order late events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimePartitionConfig {
    /// Timestamp field (defaults to `NamespaceSchema::time_field` or `@timestamp`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    /// Window width in seconds (e.g. `3600` for 1h, `86400` for 1d). Minimum 60s.
    pub window_secs: u64,
    /// Sort documents chronologically within flushed and compacted segments.
    #[serde(default = "default_true")]
    pub sort_within_segment: bool,
    /// Split flush batches across window boundaries so late events do not widen
    /// fresh segments' time bounds.
    #[serde(default = "default_true")]
    pub split_late_events: bool,
    /// Maximum distinct window buckets emitted by a single flush pass (default 8).
    /// Prevents segment sprawl on backfills spanning many historical windows.
    #[serde(default = "default_max_windows_per_flush")]
    pub max_windows_per_flush: usize,
}

impl TimePartitionConfig {
    /// Window duration in milliseconds.
    pub fn window_ms(&self) -> i64 {
        (self.window_secs.max(1) as i64).saturating_mul(1000)
    }

    /// Bucket index containing `epoch_ms`.
    pub fn bucket_of(&self, epoch_ms: i64) -> i64 {
        epoch_ms.div_euclid(self.window_ms())
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.window_secs < 60 {
            return Err(format!(
                "time_partition.window_secs must be >= 60, got {}",
                self.window_secs
            ));
        }
        if self.max_windows_per_flush == 0 {
            return Err("time_partition.max_windows_per_flush must be >= 1".into());
        }
        Ok(())
    }
}

/// Most clustering-key columns a [`LayoutConfig`] may declare. Bounds the
/// per-segment manifest growth (`ManifestEntry::key_bounds`): each declared
/// column adds at most a few columns of two <= 64 B bounds per segment.
pub const MAX_LAYOUT_KEY_COLUMNS: usize = 4;

/// Clustering key of a namespace (G2/G3 phase A).
///
/// The layout is a **system property**: Kosha chooses the key from its own
/// query and data statistics (`source: learned`, set through
/// [`NamespaceSchema::with_learned_layout`]) and a client or operator
/// setting is only an override — pin a key (`source: declared`, the default
/// for a `layout` a client sends) or turn the layout off (`disabled: true`).
/// No client has to declare anything; a namespace without `layout` keeps
/// today's behaviour exactly until the system (phase B) applies a key.
///
/// The general form of #709's `time_partition`, whose key is the time
/// field and whose per-segment bounds are `ManifestEntry::time_bounds`
/// (unchanged, so `time_partition` namespaces behave exactly as before).
///
/// Phase A records, for every segment flushed or compacted while a key is
/// set, the min/max of each key column in its manifest entry
/// (`ManifestEntry::key_bounds`) so the planner can rule a segment out
/// before it fetches or opens its footer. It does not change which rows
/// go into which segment nor which segments merge (that is phase B), so
/// pruning only helps as far as segments are already clustered on the key.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LayoutConfig {
    /// Filter columns, 1..=[`MAX_LAYOUT_KEY_COLUMNS`] (empty only with
    /// `disabled`). `x.keyword` and `x.raw` name the same key as `x`.
    #[serde(default)]
    pub key: Vec<String>,
    /// Who chose `key`, and on what evidence (provenance only).
    #[serde(default)]
    pub source: KeySource,
    /// Operator override: no key bounds are recorded and the system must
    /// not learn or apply a key for this namespace.
    #[serde(default, skip_serializing_if = "is_false")]
    pub disabled: bool,
    /// G2 phase B: how rows are ordered by the key. `None` = derived
    /// ([`crate::layout::KeyCurve::derived`]: one column sorts by value,
    /// 2..=4 by Z-order).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub curve: Option<crate::layout::KeyCurve>,
    /// Layout epoch: bumped whenever the sort key changes (key, curve or
    /// quantiles). Segments tagged with another epoch are re-sorted by the
    /// background rewrite.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub epoch: u32,
    /// Per-column quantile bounds for Z-order, sampled from the data at
    /// the epoch's first rewrite (`None` until then).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantiles: Option<Vec<crate::layout::KeyQuantiles>>,
    /// Override of the levelled size ratio T (normally derived from the
    /// scratch disk and the segment cap).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_ratio: Option<u32>,
}

fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}

/// Provenance of a [`LayoutConfig`] key.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum KeySource {
    /// Set by a client or operator: an override the system never replaces.
    #[default]
    Declared,
    /// Chosen by Kosha from its filter statistics. Replaced by a later
    /// learned key or by any override.
    Learned {
        /// When the key was applied (epoch ms).
        applied_at_ms: i64,
        /// Short reference to the evidence (e.g. counters snapshot id).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        evidence: Option<String>,
    },
}

impl LayoutConfig {
    /// The declared key columns by [`crate::base_field_name`], deduplicated
    /// in declaration order: the names whose columns (and their `.keyword`
    /// / `.raw` variants) get per-segment bounds.
    pub fn key_columns(&self) -> Vec<String> {
        if self.disabled {
            return Vec::new();
        }
        let mut out: Vec<String> = Vec::with_capacity(self.key.len());
        for name in &self.key {
            let base = crate::base_field_name(name.trim());
            if !out.iter().any(|k| k == base) {
                out.push(base.to_string());
            }
        }
        out
    }

    /// Whether this is an operator/client override the system must keep.
    pub fn is_override(&self) -> bool {
        self.disabled || self.source == KeySource::Declared
    }

    fn validate(&self, schema: &NamespaceSchema) -> Result<(), String> {
        if self.disabled {
            return Ok(());
        }
        if self.key.is_empty() {
            return Err("layout.key must name at least one field".into());
        }
        if self.key.len() > MAX_LAYOUT_KEY_COLUMNS {
            return Err(format!(
                "layout.key holds at most {MAX_LAYOUT_KEY_COLUMNS} fields, got {}",
                self.key.len()
            ));
        }
        for name in &self.key {
            let trimmed = name.trim();
            if trimmed.is_empty() {
                return Err("layout.key holds an empty field name".into());
            }
            let base = crate::base_field_name(trimmed);
            // `a.keyword.raw` would resolve through `a.keyword`, whose own
            // base is `a`: the bounds could not describe the column a
            // filter on it resolves to, so refuse it outright.
            if crate::base_field_name(base) != base {
                return Err(format!(
                    "layout.key field {name:?}: at most one .keyword/.raw suffix"
                ));
            }
            for candidate in [trimmed, base] {
                if schema.store_only(candidate) {
                    return Err(format!(
                        "layout.key field {name:?} is store-only (indexed: false)"
                    ));
                }
                let declared = schema
                    .fields
                    .get(candidate)
                    .and_then(|f| f.field_type.as_ref())
                    .and_then(|t| t.as_str())
                    .map(|t| t.to_ascii_lowercase());
                if let Some(t) = declared {
                    if matches!(
                        t.as_str(),
                        "vector" | "sparse_vector" | "geo_point" | "geopoint"
                    ) {
                        return Err(format!(
                            "layout.key field {name:?} has type {t:?}; only filterable \
                             scalar fields can be a clustering key"
                        ));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Whole-segment retention policy (ILM equivalent, #708).
///
/// Segments whose `max(field)` is older than `now - max_age` are dropped from
/// the manifest in one atomic CAS publish (zero tombstones, zero compaction
/// rewrites); segments straddling the cutoff are filtered at query time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionPolicy {
    /// Timestamp field (defaults to `NamespaceSchema::effective_time_field()`
    /// / `@timestamp` when omitted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    /// Maximum retained age in seconds. JSON accepts duration strings like
    /// `"30d"`, `"24h"`, `"90m"`, `"3600s"`, `"1w"`, or a positive integer
    /// number of seconds.
    #[serde(
        deserialize_with = "deserialize_retention_max_age",
        serialize_with = "serialize_retention_max_age"
    )]
    pub max_age: u64,
}

impl RetentionPolicy {
    pub fn effective_field<'a>(&'a self, fallback: &'a str) -> &'a str {
        self.field
            .as_deref()
            .filter(|f| !f.is_empty())
            .unwrap_or(fallback)
    }

    /// Epoch-millisecond cutoff: documents strictly older than this instant
    /// are expired (`ts_ms < cutoff_ms`).
    pub fn cutoff_epoch_ms(&self, now_ms: i64) -> i64 {
        now_ms.saturating_sub((self.max_age as i64).saturating_mul(1000))
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.max_age < 60 {
            return Err(format!(
                "retention.max_age must be >= 60s, got {}s",
                self.max_age
            ));
        }
        Ok(())
    }
}

/// Parse a retention duration such as `"30d"`, `"24h"`, `"90m"`, `"3600s"`,
/// `"2w"`, or a bare integer number of seconds.
pub fn parse_retention_duration_secs(raw: &str) -> Result<u64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("retention max_age must not be empty".into());
    }
    if let Ok(secs) = s.parse::<u64>() {
        return Ok(secs);
    }
    let (num_str, mult) = if let Some(n) = s.strip_suffix('w') {
        (n, 7 * 86_400u64)
    } else if let Some(n) = s.strip_suffix('d') {
        (n, 86_400u64)
    } else if let Some(n) = s.strip_suffix('h') {
        (n, 3_600u64)
    } else if let Some(n) = s.strip_suffix('m') {
        (n, 60u64)
    } else if let Some(n) = s.strip_suffix('s') {
        (n, 1u64)
    } else {
        return Err(format!(
            "invalid retention max_age {raw:?}: expected integer seconds or suffix s/m/h/d/w"
        ));
    };
    let n: u64 = num_str
        .trim()
        .parse()
        .map_err(|_| format!("invalid retention max_age {raw:?}"))?;
    n.checked_mul(mult)
        .ok_or_else(|| format!("retention max_age {raw:?} overflows u64"))
}

fn deserialize_retention_max_age<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let val = serde_json::Value::deserialize(deserializer)?;
    match val {
        serde_json::Value::Number(n) => n.as_u64().ok_or_else(|| {
            serde::de::Error::custom("retention max_age must be a positive integer")
        }),
        serde_json::Value::String(s) => {
            parse_retention_duration_secs(&s).map_err(serde::de::Error::custom)
        }
        _ => Err(serde::de::Error::custom(
            "retention max_age must be a duration string (e.g. \"30d\") or integer seconds",
        )),
    }
}

fn serialize_retention_max_age<S>(secs: &u64, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    if *secs > 0 && secs.is_multiple_of(86_400) {
        serializer.serialize_str(&format!("{}d", secs / 86_400))
    } else if *secs > 0 && secs.is_multiple_of(3_600) {
        serializer.serialize_str(&format!("{}h", secs / 3_600))
    } else if *secs > 0 && secs.is_multiple_of(60) {
        serializer.serialize_str(&format!("{}m", secs / 60))
    } else {
        serializer.serialize_str(&format!("{secs}s"))
    }
}

/// Proto `NamespaceSchema`. Kosha is otherwise schemaless (clients send
/// typed fields with every document), so only the analysis and embedding
/// settings and `indexed: false` (a store-only field, #727) are honored;
/// the other members are accepted and stored.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct NamespaceSchema {
    #[serde(default)]
    pub fields: BTreeMap<String, FieldSchema>,
    /// Kosha extension: the analyzer for `Text` fields the schema does not
    /// list. Clients map every JSON string to `Text`, so this is how a
    /// whole namespace opts into e.g. `["standard@2", "stop", "stem"]`
    /// without naming each field. Empty = `standard`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub default_analyzer: Vec<String>,
    /// Stopword override for `default_analyzer`'s `stop` filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_stopwords: Option<Vec<String>>,
    /// Optional query-time default analyzer overriding `default_analyzer` at
    /// search time (#947). When empty, queries use each segment's recorded
    /// chain (layered with any query-only filters such as `synonym:<set>`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub default_search_analyzer: Vec<String>,
    /// Stopword override for `default_search_analyzer`'s `stop` filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_search_stopwords: Option<Vec<String>>,
    /// Kosha extension: how `query_text` terms combine when a search names
    /// no `operator`. `None` keeps strict AND; `Some(Or)` makes the
    /// namespace match-any for natural-language questions (BM25 still
    /// ranks documents matching more terms higher).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_operator: Option<crate::QueryOperator>,
    /// Set on schemas written by a server that honours `indexed: false`
    /// (#727). Schemas stored earlier carry `indexed: false` as the proto
    /// default on every field that left it out, and those fields were
    /// indexed regardless, so without this marker `indexed` is ignored.
    #[serde(default, skip_serializing_if = "is_false")]
    pub honours_indexed: bool,
    /// Namespace pinning (G31, #808): dedicated query replicas that keep
    /// the namespace fully warm. `None` = served by the shared pool.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pinning: Option<Pinning>,
    /// Kosha extension (#823): refuse writes and deletes with 403 while
    /// reads keep working, e.g. to freeze a namespace during a migration.
    #[serde(default, skip_serializing_if = "is_false")]
    pub read_only: bool,
    /// Locked vector field dimensions (sharding v2 P1-5): maps field name to
    /// its established flat vector dimension so concurrent first writes across
    /// distinct shards cannot disagree on dimensions.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub vector_dims: BTreeMap<String, u32>,
    /// Dynamic field typing mode for schemaless JSON writes (#704).
    /// `None` preserves [`DynamicMappingMode::Default`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dynamic_mapping: Option<DynamicMappingMode>,
    /// Maximum number of distinct field names allowed in this namespace (#704),
    /// analogous to OpenSearch's `index.mapping.total_fields.limit`.
    /// `None` defers to the server default (`KOSHA_DEFAULT_TOTAL_FIELDS_LIMIT`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_fields_limit: Option<u32>,
    /// Designated timestamp field for manifest-level segment time-range
    /// pruning (#702). Defaults to `@timestamp` when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_field: Option<String>,
    /// Time-window segment partitioning & compaction policy (#709).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_partition: Option<TimePartitionConfig>,
    /// Declared segment layout (G2/G3 phase A). `None` keeps today's
    /// behaviour exactly: no per-segment key bounds are recorded and no
    /// manifest entry changes. See [`LayoutConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layout: Option<LayoutConfig>,
    /// Whole-segment retention policy (ILM equivalent, #708).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention: Option<RetentionPolicy>,
    /// Namespace-wide vector embedding defaults (e.g. `distance_metric`, #815).
    /// Fixed at namespace creation; changing it on an existing namespace is a 400.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding: Option<NamespaceEmbeddingSpec>,
    /// Kosha extension (G4 step 1): opt this namespace into stable row ids
    /// and a namespace-wide vector index (`{"mode": "shadow"}`). Has no
    /// effect unless the server runs with `KOSHA_NAMESPACE_IVF=1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector_index: Option<crate::row_ids::VectorIndexSetting>,
}

/// Vector distance metric configured per namespace or per vector field (#815).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DistanceMetric {
    #[default]
    Cosine,
    EuclideanSquared,
    DotProduct,
}

impl DistanceMetric {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "cosine" => Some(Self::Cosine),
            "euclidean_squared" => Some(Self::EuclideanSquared),
            "dot_product" => Some(Self::DotProduct),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cosine => "cosine",
            Self::EuclideanSquared => "euclidean_squared",
            Self::DotProduct => "dot_product",
        }
    }

    pub fn is_cosine(&self) -> bool {
        *self == Self::Cosine
    }
}

/// Namespace-level vector embedding configuration (`schema.embedding`, #815).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct NamespaceEmbeddingSpec {
    /// Vector distance metric (`cosine`, `euclidean_squared`, or `dot_product`).
    /// Omission defaults to `cosine`. Fixed at namespace creation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distance_metric: Option<String>,
}

impl NamespaceEmbeddingSpec {
    pub fn validate(&self) -> Result<(), String> {
        if let Some(metric) = self.distance_metric.as_deref() {
            if DistanceMetric::parse(metric).is_none() {
                return Err(
                    "embedding.distance_metric must be cosine, euclidean_squared, or dot_product"
                        .into(),
                );
            }
        }
        Ok(())
    }

    pub fn distance_metric(&self) -> DistanceMetric {
        self.distance_metric
            .as_deref()
            .and_then(DistanceMetric::parse)
            .unwrap_or(DistanceMetric::Cosine)
    }
}

/// Most pinned replicas one namespace may reserve.
pub const MAX_PINNED_REPLICAS: u32 = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pinning {
    pub replicas: u32,
}

fn is_false(b: &bool) -> bool {
    !*b
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FieldSchema {
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub field_type: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub indexed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stored: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub analyzer: Vec<String>,
    /// Kosha extension: replaces the built-in English list for this
    /// field's `stop` filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopwords: Option<Vec<String>>,
    /// Optional query-time analyzer overriding `analyzer` at search time
    /// (#947). Applies immediately to searches across existing segments
    /// without reindexing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub search_analyzer: Vec<String>,
    /// Stopword override for `search_analyzer`'s `stop` filter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub search_stopwords: Option<Vec<String>>,
    /// Kosha extension (#209): the server embeds text sent for this
    /// `Vector` field (and `knn.query_text` against it) with this model.
    /// Absent = the client supplies vectors, as always.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding: Option<EmbeddingSpec>,
}

/// Largest `embedding.dims` a schema may declare.
pub const MAX_EMBEDDING_DIMS: u32 = 4096;

/// A vector field's server-side embedding model (#209) and/or distance metric (#815).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct EmbeddingSpec {
    /// Model id, as the embedding provider names it. Recorded in each
    /// segment's footer so vectors of two models are never compared.
    /// May be omitted when only specifying `distance_metric` for client-supplied vectors.
    #[serde(default)]
    pub model: String,
    /// Dimension of the model's vectors (0 when `model` is omitted).
    #[serde(default)]
    pub dims: u32,
    /// The vector distance metric (`cosine`, `euclidean_squared`, or `dot_product`).
    /// Omission inherits the namespace default (`cosine` unless set on `schema.embedding`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distance_metric: Option<String>,
    /// Which configured provider serves the model (`mock`, `http`, `onnx`).
    /// Omit for the default HTTP/mock provider; ONNX must be explicit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
}

impl EmbeddingSpec {
    /// Whether this spec configures server-side embedding (as opposed to a
    /// client-supplied vector field declaring only `distance_metric`).
    pub fn has_model(&self) -> bool {
        !self.model.trim().is_empty()
    }

    /// Parsed distance metric override, if declared on this field.
    pub fn parsed_distance_metric(&self) -> Option<DistanceMetric> {
        self.distance_metric
            .as_deref()
            .and_then(DistanceMetric::parse)
    }

    /// Shape checks: valid `distance_metric` if set; if a server embedding
    /// model is declared (or neither model nor metric is given), non-empty
    /// `model` and `dims` in `1..=4096`.
    pub fn validate(&self) -> Result<(), String> {
        if let Some(metric) = self.distance_metric.as_deref() {
            if DistanceMetric::parse(metric).is_none() {
                return Err(
                    "embedding.distance_metric must be cosine, euclidean_squared, or dot_product"
                        .into(),
                );
            }
        }
        let metric_only = self.model.trim().is_empty()
            && self.dims == 0
            && self.provider.is_none()
            && self.distance_metric.is_some();
        if metric_only {
            return Ok(());
        }
        if self.model.trim().is_empty() {
            return Err("embedding.model must not be empty".into());
        }
        if self.dims == 0 || self.dims > MAX_EMBEDDING_DIMS {
            return Err(format!(
                "embedding.dims must be in 1..={MAX_EMBEDDING_DIMS}, got {}",
                self.dims
            ));
        }
        Ok(())
    }

    /// Whether vectors of `self` and `other` live in the same space.
    pub fn same_space(&self, other: &EmbeddingSpec) -> bool {
        self.model == other.model && self.dims == other.dims
    }
}

impl NamespaceSchema {
    /// Designated timestamp field name for per-segment time bounds (#702) and
    /// time-window partitioning (#709).
    pub fn effective_time_field(&self) -> &str {
        self.time_partition
            .as_ref()
            .and_then(|tp| tp.field.as_deref())
            .filter(|f| !f.is_empty())
            .or_else(|| {
                self.retention
                    .as_ref()
                    .and_then(|r| r.field.as_deref())
                    .filter(|f| !f.is_empty())
            })
            .or_else(|| self.time_field.as_deref().filter(|f| !f.is_empty()))
            .unwrap_or(DEFAULT_TIME_FIELD)
    }

    /// Declared clustering-key columns ([`LayoutConfig::key_columns`]);
    /// empty when the namespace declares no layout (today's behaviour).
    /// `time_partition`'s key, the time field, is tracked separately in
    /// `ManifestEntry::time_bounds` as before.
    pub fn layout_key_columns(&self) -> Vec<String> {
        self.layout
            .as_ref()
            .map(LayoutConfig::key_columns)
            .unwrap_or_default()
    }

    /// This schema with `key` applied as the system-chosen (learned)
    /// layout, through the same `layout` member an override uses, with its
    /// provenance. `Ok(None)` when an override (a declared key or
    /// `disabled`) is in place: the system never replaces one. `Err` when
    /// the key is not a valid clustering key for this schema.
    pub fn with_learned_layout(
        &self,
        key: Vec<String>,
        applied_at_ms: i64,
        evidence: Option<String>,
    ) -> Result<Option<NamespaceSchema>, String> {
        if self.layout.as_ref().is_some_and(LayoutConfig::is_override) {
            return Ok(None);
        }
        // A new key (or curve) is a new sort order: bump the epoch past
        // the current one so its segments are re-sorted; the same key again
        // keeps the epoch and the quantiles already sampled for it.
        let current = self.layout.as_ref();
        let same_key = current.is_some_and(|l| {
            !l.disabled
                && l.key_columns()
                    == LayoutConfig {
                        key: key.clone(),
                        ..Default::default()
                    }
                    .key_columns()
        });
        let layout = LayoutConfig {
            key,
            source: KeySource::Learned {
                applied_at_ms,
                evidence,
            },
            disabled: false,
            curve: None,
            epoch: match current {
                Some(l) if same_key => l.epoch,
                Some(l) => l.epoch.saturating_add(1),
                None => 0,
            },
            quantiles: current
                .filter(|_| same_key)
                .and_then(|l| l.quantiles.clone()),
            size_ratio: current.and_then(|l| l.size_ratio),
        };
        layout.validate(self)?;
        Ok(Some(NamespaceSchema {
            layout: Some(layout),
            ..self.clone()
        }))
    }

    /// Whether going from `before` to `after` is a *system* layout change:
    /// a learned key applied, or the epoch / quantiles of the same key
    /// advanced by a rewrite. Anything else (a pin, `disabled`, a curve or
    /// ratio set) is a user change.
    pub fn is_system_layout_change(
        before: Option<&LayoutConfig>,
        after: Option<&LayoutConfig>,
    ) -> bool {
        match (before, after) {
            (_, Some(a)) if matches!(a.source, KeySource::Learned { .. }) && !a.disabled => {
                // Learned over nothing, over learned, or the same key's
                // epoch/quantiles moving on.
                before.is_none_or(|b| !b.is_override() || (b.key == a.key && b.source == a.source))
            }
            (Some(b), Some(a)) => {
                b.key == a.key
                    && b.source == a.source
                    && b.disabled == a.disabled
                    && b.curve == a.curve
                    && b.size_ratio == a.size_ratio
            }
            _ => false,
        }
    }

    /// The schema a rebase keeps when this writer's schema went from `base`
    /// to `local` while the remote's went from `base` to `remote`.
    ///
    /// Everything but `layout`: the local change wins when there is one
    /// (the newer admin action on this writer, as before), else the remote.
    /// `layout`: a user change (either side) beats a system change (a
    /// learned key or a rewrite's epoch/quantiles); two system changes keep
    /// the remote's; one change wins over none. A merged layout that does
    /// not validate against the merged fields is dropped for the other
    /// side's, so the result always resolves.
    pub fn merge_on_rebase(
        base: Option<&NamespaceSchema>,
        local: Option<&NamespaceSchema>,
        remote: Option<&NamespaceSchema>,
    ) -> Option<NamespaceSchema> {
        let rest = |s: Option<&NamespaceSchema>| {
            s.map(|s| NamespaceSchema {
                layout: None,
                ..s.clone()
            })
        };
        let layout = |s: Option<&NamespaceSchema>| s.and_then(|s| s.layout.clone());
        let (b_rest, l_rest, r_rest) = (rest(base), rest(local), rest(remote));
        let (b_lay, l_lay, r_lay) = (layout(base), layout(local), layout(remote));
        let merged_rest = if l_rest != b_rest { l_rest } else { r_rest };
        let local_changed = l_lay != b_lay;
        let remote_changed = r_lay != b_lay;
        let local_system = Self::is_system_layout_change(b_lay.as_ref(), l_lay.as_ref());
        let remote_system = Self::is_system_layout_change(b_lay.as_ref(), r_lay.as_ref());
        let (first, second) = match (local_changed, remote_changed) {
            (true, false) => (l_lay, r_lay),
            (false, _) => (r_lay, l_lay),
            (true, true) if local_system && !remote_system => (r_lay, l_lay),
            (true, true) if !local_system && remote_system => (l_lay, r_lay),
            (true, true) if local_system => (r_lay, l_lay),
            (true, true) => (l_lay, r_lay),
        };
        let mut merged = merged_rest?;
        for candidate in [first, second, None] {
            merged.layout = candidate;
            if merged
                .layout
                .as_ref()
                .is_none_or(|l| l.validate(&merged).is_ok())
            {
                break;
            }
        }
        Some(merged)
    }

    /// `incoming` as it should be stored over `self`: a schema sent without
    /// `layout` keeps whatever layout is in place (learned, declared or
    /// disabled). Clients that know nothing of layouts (e.g. the Decover
    /// backend, which never sends one) therefore never erase an operator's
    /// pin or `disabled`, nor what Kosha learned. Only an explicit `layout`
    /// in `incoming` changes it.
    pub fn keep_layout(&self, mut incoming: NamespaceSchema) -> NamespaceSchema {
        if incoming.layout.is_none() {
            incoming.layout = self.layout.clone();
        }
        incoming
    }

    /// The fields that declare a server-side embedding model. Empty for every
    /// schema that does not opt in.
    pub fn embedded_fields(&self) -> impl Iterator<Item = (&String, &EmbeddingSpec)> {
        self.fields.iter().filter_map(|(name, field)| {
            field
                .embedding
                .as_ref()
                .filter(|spec| spec.has_model())
                .map(|spec| (name, spec))
        })
    }

    /// The server-side embedding model declared for `field`, if any.
    pub fn embedding_for(&self, field: &str) -> Option<&EmbeddingSpec> {
        self.fields
            .get(field)?
            .embedding
            .as_ref()
            .filter(|spec| spec.has_model())
    }

    /// Namespace-wide default distance metric (`cosine` unless set on
    /// `schema.embedding.distance_metric`, #815).
    pub fn default_distance_metric(&self) -> DistanceMetric {
        self.embedding.as_ref().map_or(
            DistanceMetric::Cosine,
            NamespaceEmbeddingSpec::distance_metric,
        )
    }

    /// Effective distance metric for `field`: per-field override if declared,
    /// otherwise [`Self::default_distance_metric`].
    pub fn distance_metric_for(&self, field: &str) -> DistanceMetric {
        self.fields
            .get(field)
            .and_then(|f| f.embedding.as_ref())
            .and_then(EmbeddingSpec::parsed_distance_metric)
            .unwrap_or_else(|| self.default_distance_metric())
    }

    /// Why moving an existing namespace from `self` to `next` would change a
    /// fixed `distance_metric` (#815), if it would. Distance metric is fixed at
    /// namespace creation; any change is rejected as a 400 (never online and
    /// never a 409 reindex refusal).
    pub fn distance_metric_conflict(&self, next: &NamespaceSchema) -> Option<String> {
        let old_default = self.default_distance_metric();
        let new_default = next.default_distance_metric();
        if old_default != new_default {
            return Some(format!(
                "embedding.distance_metric is fixed at namespace creation and cannot be changed from {} to {}",
                old_default.as_str(),
                new_default.as_str()
            ));
        }
        let field_names: std::collections::BTreeSet<&String> =
            self.fields.keys().chain(next.fields.keys()).collect();
        for name in field_names {
            let old_metric = self.distance_metric_for(name);
            let new_metric = next.distance_metric_for(name);
            if old_metric != new_metric {
                return Some(format!(
                    "field {name:?}: embedding.distance_metric is fixed at namespace creation and cannot be changed from {} to {}",
                    old_metric.as_str(),
                    new_metric.as_str()
                ));
            }
        }
        None
    }

    /// Locked vector dimension for `field`, from `vector_dims` or `embedding.dims`.
    pub fn vector_dim_for(&self, field: &str) -> Option<u32> {
        self.vector_dims
            .get(field)
            .copied()
            .or_else(|| self.embedding_for(field).map(|spec| spec.dims))
    }

    /// Check namespace-level `embedding` and every field's `embedding` (#209, #815).
    pub fn validate_embeddings(&self) -> Result<(), String> {
        if let Some(ref embedding) = self.embedding {
            embedding.validate()?;
        }
        for (name, field) in &self.fields {
            if let Some(ref spec) = field.embedding {
                spec.validate()
                    .map_err(|e| format!("field {name:?}: {e}"))?;
            }
        }
        Ok(())
    }

    /// Resolve every analyzer name now, so a bad schema is rejected when
    /// it is set rather than when a segment is written.
    /// Whether `name` is a store-only field (`indexed: false` on a schema
    /// that [honours it](Self::honours_indexed)).
    pub fn store_only(&self, name: &str) -> bool {
        self.honours_indexed
            && self
                .fields
                .get(name)
                .is_some_and(|f| f.indexed == Some(false))
    }

    pub fn resolve(&self) -> Result<AnalysisConfig, String> {
        self.validate_embeddings()?;
        if self.total_fields_limit == Some(0) {
            return Err("total_fields_limit must be at least 1".into());
        }
        if let Some(ref tp) = self.time_partition {
            tp.validate()?;
        }
        if let Some(ref layout) = self.layout {
            layout.validate(self)?;
        }
        if let Some(ref retention) = self.retention {
            retention.validate()?;
        }
        let default_full =
            AnalyzerSpec::resolve(&self.default_analyzer, self.default_stopwords.as_deref())
                .map_err(|e| format!("default_analyzer: {e}"))?;
        let default = default_full.for_index();
        let search_default = if !self.default_search_analyzer.is_empty()
            || self.default_search_stopwords.is_some()
        {
            Some(
                AnalyzerSpec::resolve(
                    &self.default_search_analyzer,
                    self.default_search_stopwords.as_deref(),
                )
                .map_err(|e| format!("default_search_analyzer: {e}"))?
                .for_query(),
            )
        } else if default_full.has_query_only_filters() {
            Some(default_full.for_query())
        } else {
            None
        };
        let mut fields = BTreeMap::new();
        let mut search_fields = BTreeMap::new();
        for (name, field) in &self.fields {
            let index_full = if !field.analyzer.is_empty() || field.stopwords.is_some() {
                let spec = AnalyzerSpec::resolve(&field.analyzer, field.stopwords.as_deref())
                    .map_err(|e| format!("field {name:?}: {e}"))?;
                fields.insert(name.clone(), spec.for_index());
                Some(spec)
            } else {
                None
            };
            if !field.search_analyzer.is_empty() || field.search_stopwords.is_some() {
                let spec = AnalyzerSpec::resolve(
                    &field.search_analyzer,
                    field.search_stopwords.as_deref(),
                )
                .map_err(|e| format!("field {name:?} search_analyzer: {e}"))?
                .for_query();
                search_fields.insert(name.clone(), spec);
            } else if let Some(spec) = index_full {
                if spec.has_query_only_filters() {
                    search_fields.insert(name.clone(), spec.for_query());
                }
            }
        }
        let embedding_models = self
            .embedded_fields()
            .map(|(name, spec)| (name.clone(), spec.model.clone()))
            .collect();
        let default_distance_metric = self.default_distance_metric();
        let distance_metrics = self
            .fields
            .iter()
            .filter_map(|(name, field)| {
                field
                    .embedding
                    .as_ref()
                    .and_then(EmbeddingSpec::parsed_distance_metric)
                    .map(|m| (name.clone(), m))
            })
            .collect();
        let unindexed = self
            .fields
            .iter()
            .filter(|(name, _)| self.store_only(name))
            .map(|(name, _)| name.clone())
            .collect();
        Ok(AnalysisConfig {
            default,
            fields,
            search_default,
            search_fields,
            embedding_models,
            default_distance_metric,
            distance_metrics,
            unindexed,
        })
    }

    /// All distinct tenant synonym set names referenced anywhere in this
    /// schema (`default_analyzer`, `default_search_analyzer`, and per-field
    /// `analyzer` / `search_analyzer`).
    pub fn referenced_synonym_sets(&self) -> std::collections::BTreeSet<String> {
        let mut out = std::collections::BTreeSet::new();
        let mut scan = |names: &[String]| {
            for raw in names {
                if let Some(set) = raw.trim().strip_prefix("synonym:") {
                    let set = set.trim();
                    if !set.is_empty() {
                        out.insert(set.to_string());
                    }
                }
            }
        };
        scan(&self.default_analyzer);
        scan(&self.default_search_analyzer);
        for field in self.fields.values() {
            scan(&field.analyzer);
            scan(&field.search_analyzer);
        }
        out
    }
}

/// A namespace's resolved analysis settings, handed to the segment writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnalysisConfig {
    /// Index-time chain for `Text` fields not in `fields` (query-only filters
    /// stripped so segment footers stay self-describing).
    pub default: AnalyzerSpec,
    /// Per-field index-time chains.
    pub fields: BTreeMap<String, AnalyzerSpec>,
    /// Optional query-time default chain override (from
    /// `default_search_analyzer`, or `default_analyzer` when it includes a
    /// query-only filter such as `synonym:<set>`).
    pub search_default: Option<AnalyzerSpec>,
    /// Optional per-field query-time chain overrides (from `search_analyzer`,
    /// or `analyzer` when it includes a query-only filter such as
    /// `synonym:<set>`).
    pub search_fields: BTreeMap<String, AnalyzerSpec>,
    /// Vector fields the schema embeds server-side, with their model id
    /// (#209). The segment writer records the model in each such column's
    /// [`crate::VectorFieldMeta::embedding_model`].
    pub embedding_models: BTreeMap<String, String>,
    /// Namespace-wide default vector distance metric (#815).
    pub default_distance_metric: DistanceMetric,
    /// Per-field vector distance metric overrides (#815).
    pub distance_metrics: BTreeMap<String, DistanceMetric>,
    /// Store-only fields (`indexed: false`, #727): kept in the doc store,
    /// with no postings, filter column, bloom entry or vector index.
    pub unindexed: std::collections::BTreeSet<String>,
}

/// Whether `name` is store-only given the store-only fields `unindexed`:
/// one of them, its `x.keyword` / `x.raw` view, or a dotted path inside a
/// store-only nested container (#206).
pub fn is_store_only_path(unindexed: &std::collections::BTreeSet<String>, name: &str) -> bool {
    if unindexed.is_empty() {
        return false;
    }
    let base = crate::base_field_name(name);
    unindexed.contains(name)
        || unindexed.contains(base)
        || base
            .match_indices('.')
            .any(|(at, _)| unindexed.contains(&base[..at]))
}

impl Default for AnalysisConfig {
    fn default() -> Self {
        Self {
            default: AnalyzerSpec::legacy(),
            fields: BTreeMap::new(),
            search_default: None,
            search_fields: BTreeMap::new(),
            embedding_models: BTreeMap::new(),
            default_distance_metric: DistanceMetric::Cosine,
            distance_metrics: BTreeMap::new(),
            unindexed: Default::default(),
        }
    }
}

impl AnalysisConfig {
    /// Effective vector distance metric for `field` (#815).
    pub fn distance_metric_for(&self, field: &str) -> DistanceMetric {
        self.distance_metrics
            .get(field)
            .copied()
            .unwrap_or(self.default_distance_metric)
    }

    /// Whether values of `name` are indexed. A `x.keyword` / `x.raw` view
    /// of a store-only `x` is store-only too.
    pub fn is_indexed(&self, name: &str) -> bool {
        !is_store_only_path(&self.unindexed, name)
    }

    /// The index-time chain for a `Text` field called `name`.
    pub fn spec_for(&self, name: &str) -> &AnalyzerSpec {
        self.fields.get(name).unwrap_or(&self.default)
    }

    /// Whether this namespace configures any query-time override (`search_analyzer`,
    /// `default_search_analyzer`, or a `synonym:<set>` filter).
    pub fn has_search_overrides(&self) -> bool {
        self.search_default.is_some() || !self.search_fields.is_empty()
    }

    /// The query-time override for `field`, if the schema configures one
    /// (`search_fields[field]` else `search_default`).
    pub fn search_spec_for(&self, field: &str) -> Option<&AnalyzerSpec> {
        self.search_fields
            .get(field)
            .or(self.search_default.as_ref())
    }
}

/// How one segment's text was analyzed, recorded in its footer
/// (`Footer::analysis`). Absent from the footer (`None`) means every
/// `Text` value went through [`AnalyzerSpec::legacy`] — true of every
/// segment written before #220 and of every segment written since with the
/// default settings, which is what keeps those segments byte-identical.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SegmentAnalysis {
    /// Chain for `Text` fields that `fields` does not list.
    pub default: AnalyzerSpec,
    /// `Text` fields this segment indexed with a chain other than
    /// `default`. Only fields that actually occur are listed.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, AnalyzerSpec>,
    /// Whether any `Text` value in this segment went through `default`.
    #[serde(default)]
    pub default_used: bool,
}

impl SegmentAnalysis {
    /// The distinct chains whose terms this segment's inverted index may
    /// hold — the chains a query has to be analyzed with to search it.
    /// Never empty: a segment with no text falls back to `default`.
    pub fn chains(&self) -> Vec<&AnalyzerSpec> {
        let mut chains: Vec<&AnalyzerSpec> = Vec::new();
        if self.default_used || self.fields.is_empty() {
            chains.push(&self.default);
        }
        for spec in self.fields.values() {
            if !chains.contains(&spec) {
                chains.push(spec);
            }
        }
        chains
    }

    /// Look up the chain recorded for `field` (falling back to `default`).
    pub fn spec_for(&self, field: &str) -> &AnalyzerSpec {
        self.fields.get(field).unwrap_or(&self.default)
    }

    /// Verify that every analyzer needed for `fields` (`None` = every active
    /// chain recorded in this segment) is compiled into this binary (#814).
    pub fn check_supported(&self, fields: Option<&[&str]>) -> Result<(), crate::KoshaError> {
        match fields {
            None => {
                for chain in self.chains() {
                    chain.check_supported()?;
                }
            }
            Some(field_list) => {
                for field in field_list {
                    if *field == "_all" || *field == "*" {
                        for chain in self.chains() {
                            chain.check_supported()?;
                        }
                    } else {
                        self.spec_for(field).check_supported()?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// The chains to analyze a query with for a segment whose footer holds
/// `analysis` (`None` = legacy). Index-time-only filters (`edge_ngram`) are
/// stripped and the resulting query-time chains are deduplicated.
pub fn segment_query_chains(analysis: Option<&SegmentAnalysis>) -> Vec<AnalyzerSpec> {
    match analysis {
        None => vec![AnalyzerSpec::legacy()],
        Some(analysis) => {
            let mut out = Vec::new();
            for spec in analysis.chains() {
                let query_spec = spec.for_query();
                if !out.contains(&query_spec) {
                    out.push(query_spec);
                }
            }
            out
        }
    }
}

#[cfg(test)]
mod tests {
    /// G2 phase B: a rebase keeps user schema and layout changes over the
    /// system's (learned key, rewrite epoch/quantiles), on either side.
    #[test]
    fn merge_on_rebase_prefers_user_changes_over_system_layout_changes() {
        let learned = |key: &str, epoch: u32| LayoutConfig {
            key: vec![key.into()],
            source: KeySource::Learned {
                applied_at_ms: 1,
                evidence: None,
            },
            epoch,
            ..Default::default()
        };
        let declared = |key: &str| LayoutConfig {
            key: vec![key.into()],
            ..Default::default()
        };
        let with = |layout: Option<LayoutConfig>, analyzer: &str| NamespaceSchema {
            layout,
            default_analyzer: vec![analyzer.into()],
            ..Default::default()
        };
        let merge = |b: &NamespaceSchema, l: &NamespaceSchema, r: &NamespaceSchema| {
            NamespaceSchema::merge_on_rebase(Some(b), Some(l), Some(r)).unwrap()
        };
        let base = with(None, "standard");
        // Local learned key + remote user analyzer change: both kept.
        let got = merge(
            &base,
            &with(Some(learned("a", 0)), "standard"),
            &with(None, "simple"),
        );
        assert_eq!(got, with(Some(learned("a", 0)), "simple"));
        // Remote user disables while local learned: disabled wins.
        let disabled = LayoutConfig {
            disabled: true,
            ..Default::default()
        };
        let got = merge(
            &base,
            &with(Some(learned("a", 0)), "standard"),
            &with(Some(disabled.clone()), "standard"),
        );
        assert_eq!(got.layout, Some(disabled));
        // Local rewrite bumps the epoch of a declared key; remote user pins
        // another key: the pin wins.
        let base_d = with(Some(declared("a")), "standard");
        let bumped = LayoutConfig {
            epoch: 1,
            ..declared("a")
        };
        assert!(NamespaceSchema::is_system_layout_change(
            Some(&declared("a")),
            Some(&bumped)
        ));
        let got = merge(
            &base_d,
            &with(Some(bumped.clone()), "standard"),
            &with(Some(declared("b")), "standard"),
        );
        assert_eq!(got.layout, Some(declared("b")));
        // Both system changes: the remote's.
        let got = merge(
            &base,
            &with(Some(learned("a", 0)), "standard"),
            &with(Some(learned("b", 0)), "standard"),
        );
        assert_eq!(got.layout, Some(learned("b", 0)));
        // Local user analyzer change + remote learned key: both kept.
        let got = merge(
            &base,
            &with(None, "simple"),
            &with(Some(learned("b", 0)), "standard"),
        );
        assert_eq!(got, with(Some(learned("b", 0)), "simple"));
        // A merged layout that no longer validates is dropped.
        let mut store_only = with(None, "standard");
        store_only.honours_indexed = true;
        store_only.fields.insert(
            "a".into(),
            serde_json::from_value(serde_json::json!({"indexed": false})).unwrap(),
        );
        let got = merge(&base, &with(Some(learned("a", 0)), "standard"), &store_only);
        assert_eq!(got.layout, None);
        // Only one side changed: unchanged behaviour.
        let got = merge(&base_d, &base_d, &with(Some(bumped.clone()), "standard"));
        assert_eq!(got.layout, Some(bumped));
    }

    #[test]
    fn paths_inside_a_store_only_container_are_store_only() {
        let config = AnalysisConfig {
            unindexed: ["metadata".to_string()].into(),
            ..AnalysisConfig::default()
        };
        assert!(!config.is_indexed("metadata"));
        assert!(!config.is_indexed("metadata.key"));
        assert!(!config.is_indexed("metadata.a.b.keyword"));
        assert!(config.is_indexed("metadatax.key"));
        assert!(config.is_indexed("body"));
    }

    use super::*;

    fn names(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn no_analyzer_and_standard_resolve_to_legacy() {
        assert!(AnalyzerSpec::resolve(&[], None).unwrap().is_legacy());
        assert!(AnalyzerSpec::resolve(&names(&["standard"]), None)
            .unwrap()
            .is_legacy());
        assert!(AnalyzerSpec::resolve(&names(&["standard@1"]), None)
            .unwrap()
            .is_legacy());
        assert!(!AnalyzerSpec::resolve(&names(&["standard@2"]), None)
            .unwrap()
            .is_legacy());
    }

    #[test]
    fn filters_resolve_in_order_and_unknown_names_are_rejected() {
        let spec = AnalyzerSpec::resolve(&names(&["standard", "stop", "stem"]), None).unwrap();
        assert_eq!(spec.filters.len(), 3);
        assert!(
            matches!(spec.filters[1], TokenFilterSpec::Stop { ref words } if words.len() == ENGLISH_STOPWORDS.len())
        );
        assert!(AnalyzerSpec::resolve(&names(&["snowflake"]), None).is_err());
        assert!(AnalyzerSpec::resolve(&names(&["standard", "soundex"]), None).is_err());
        let custom = names(&["foo"]);
        let spec = AnalyzerSpec::resolve(&names(&["whitespace", "stop"]), Some(custom.as_slice()))
            .unwrap();
        assert_eq!(
            spec.filters,
            vec![TokenFilterSpec::Stop {
                words: vec!["foo".into()]
            }]
        );
        assert!(AnalyzerSpec::resolve(&names(&["standard"]), Some(custom.as_slice())).is_err());
    }

    #[test]
    fn schema_json_matches_proto_shape() {
        let schema: NamespaceSchema = serde_json::from_str(
            r#"{"fields": {"title": {"type": "FIELD_TYPE_TEXT", "indexed": true,
                "analyzer": ["standard", "stem"]}, "sku": {"analyzer": ["keyword"]},
                "body": {"type": "FIELD_TYPE_TEXT"}}}"#,
        )
        .unwrap();
        let config = schema.resolve().unwrap();
        assert!(config.default.is_legacy());
        assert_eq!(config.fields.len(), 2, "body has no analyzer: default");
        assert_eq!(config.spec_for("sku").tokenizer, TokenizerKind::Keyword);
        assert!(config.spec_for("body").is_legacy());
    }

    #[test]
    fn embedding_spec_parses_validates_and_stays_optional() {
        let schema: NamespaceSchema = serde_json::from_str(
            r#"{"fields": {"emb": {"type": "FIELD_TYPE_VECTOR",
                "embedding": {"model": "mock-1", "dims": 8, "provider": "mock"}},
                "title": {"analyzer": ["standard"]}}}"#,
        )
        .unwrap();
        let config = schema.resolve().unwrap();
        assert_eq!(config.embedding_models.get("emb").unwrap(), "mock-1");
        assert_eq!(schema.embedding_for("emb").unwrap().dims, 8);
        assert!(schema.embedding_for("title").is_none());
        // Fields without one serialize exactly as before.
        let title = serde_json::to_string(&schema.fields["title"]).unwrap();
        assert!(!title.contains("embedding"), "{title}");
        for bad in [
            r#"{"model": "", "dims": 8}"#,
            r#"{"model": "m", "dims": 0}"#,
            r#"{"model": "m", "dims": 4097}"#,
        ] {
            let json = format!(r#"{{"fields": {{"emb": {{"embedding": {bad}}}}}}}"#);
            let schema: NamespaceSchema = serde_json::from_str(&json).unwrap();
            assert!(schema.resolve().is_err(), "{bad}");
        }
    }

    #[test]
    fn asciifolding_resolves_and_round_trips() {
        let names: Vec<String> = ["standard@2", "lowercase", "asciifolding", "stop"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let spec = AnalyzerSpec::resolve(&names, None).unwrap();
        assert!(spec.filters.contains(&TokenFilterSpec::AsciiFolding));
        let json = serde_json::to_string(&spec).unwrap();
        assert!(json.contains(r#"{"type":"asciifolding"}"#), "{json}");
        assert_eq!(serde_json::from_str::<AnalyzerSpec>(&json).unwrap(), spec);
        let err = AnalyzerSpec::resolve(&["standard".into(), "ascii".into()], None).unwrap_err();
        assert!(err.contains("asciifolding"), "{err}");
    }

    #[test]
    fn footer_analysis_chains_dedupe_and_never_empty() {
        let stem = AnalyzerSpec::resolve(&names(&["standard", "stem"]), None).unwrap();
        let analysis = SegmentAnalysis {
            default: AnalyzerSpec::legacy(),
            fields: BTreeMap::from([("a".into(), stem.clone()), ("b".into(), stem.clone())]),
            default_used: false,
        };
        assert_eq!(analysis.chains(), vec![&stem]);
        let empty = SegmentAnalysis {
            default: stem.clone(),
            fields: BTreeMap::new(),
            default_used: false,
        };
        assert_eq!(empty.chains(), vec![&stem]);
        assert_eq!(segment_query_chains(None), vec![AnalyzerSpec::legacy()]);
    }

    #[test]
    fn edge_ngram_resolves_round_trips_and_strips_for_query() {
        let bare = AnalyzerSpec::resolve(&names(&["standard@2", "edge_ngram"]), None).unwrap();
        assert_eq!(
            bare.filters.last(),
            Some(&TokenFilterSpec::EdgeNgram {
                min_gram: DEFAULT_EDGE_NGRAM_MIN,
                max_gram: DEFAULT_EDGE_NGRAM_MAX,
                preserve_original: false,
            })
        );
        assert!(bare.has_index_only_filters());
        let query_form = bare.for_query();
        assert!(!query_form.has_index_only_filters());
        assert_eq!(
            query_form,
            AnalyzerSpec::resolve(&names(&["standard@2"]), None).unwrap()
        );

        let custom = AnalyzerSpec::resolve(
            &names(&["standard@2", "asciifolding", "edge_ngram:2:12"]),
            None,
        )
        .unwrap();
        let json = serde_json::to_string(&custom).unwrap();
        assert!(json.contains(r#""type":"edge_ngram""#), "{json}");
        assert!(json.contains(r#""min_gram":2"#), "{json}");
        assert!(json.contains(r#""max_gram":12"#), "{json}");
        assert!(!json.contains("preserve_original"), "{json}");
        assert_eq!(serde_json::from_str::<AnalyzerSpec>(&json).unwrap(), custom);

        let preserved = AnalyzerSpec::resolve(
            &names(&["standard@2", "edge_ngram:2:8:preserve_original"]),
            None,
        )
        .unwrap();
        assert_eq!(
            preserved.filters.last(),
            Some(&TokenFilterSpec::EdgeNgram {
                min_gram: 2,
                max_gram: 8,
                preserve_original: true,
            })
        );

        for bad in [
            "edge_ngram:0:5",
            "edge_ngram:5:2",
            "edge_ngram:1:65",
            "edge_ngram:2",
            "edge_ngram:2:5:wat",
        ] {
            assert!(
                AnalyzerSpec::resolve(&names(&["standard@2", bad]), None).is_err(),
                "{bad} should be rejected"
            );
        }

        // segment_query_chains deduplicates chains that differ only by edge_ngram.
        let base = AnalyzerSpec::resolve(&names(&["standard@2"]), None).unwrap();
        let analysis = SegmentAnalysis {
            default: base.clone(),
            fields: BTreeMap::from([("name".into(), bare)]),
            default_used: true,
        };
        assert_eq!(segment_query_chains(Some(&analysis)), vec![base]);
    }

    #[test]
    fn cjk_dictionary_tokenizers_round_trip_footer_and_gate_on_feature() {
        for (name, kind, dict) in [
            ("chinese", TokenizerKind::Chinese, "cc-cedict"),
            ("japanese", TokenizerKind::Japanese, "ipadic"),
            ("korean", TokenizerKind::Korean, "ko-dic"),
        ] {
            let spec = AnalyzerSpec {
                tokenizer: kind,
                version: 0,
                filters: vec![TokenFilterSpec::Lowercase],
            };
            let json = serde_json::to_string(&spec).unwrap();
            assert!(
                json.contains(&format!("\"tokenizer\":\"{name}\"")),
                "{json}"
            );
            let back: AnalyzerSpec = serde_json::from_str(&json).unwrap();
            assert_eq!(back, spec);
            assert_eq!(kind.dictionary_name(), Some(dict));
            assert!(kind.requires_cjk_feature());

            if cfg!(feature = "cjk") {
                assert_eq!(AnalyzerSpec::resolve(&names(&[name]), None).unwrap(), spec);
                assert_eq!(
                    AnalyzerSpec::resolve(&names(&[&format!("{name}:{dict}")]), None).unwrap(),
                    spec
                );
                assert!(spec.check_supported().is_ok());
            } else {
                let err = AnalyzerSpec::resolve(&names(&[name]), None).unwrap_err();
                assert!(err.contains("cjk") && err.contains(dict), "{err}");
                let err = spec.check_supported().unwrap_err();
                assert!(
                    matches!(err, crate::KoshaError::UnsupportedFeature(ref m) if m.contains("cjk") && m.contains(name)),
                    "{err:?}"
                );
            }
        }
        // Unknown dictionaries always fail clearly regardless of feature flags.
        for bad in [
            "japanese:unidic",
            "chinese:jieba",
            "korean:unknown",
            "cjk:foo",
        ] {
            let err = AnalyzerSpec::resolve(&names(&[bad]), None).unwrap_err();
            assert!(err.contains("unknown"), "{bad}: {err}");
        }
    }
}
