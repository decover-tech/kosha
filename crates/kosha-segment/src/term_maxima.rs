//! Per-segment term maxima (G5b): a small sidecar, written when the segment
//! is built, from which a query node can compute the segment's BM25 score
//! ceiling for a query **without opening the segment**.
//!
//! What it stores is scorer-independent, so it stays a valid upper bound
//! whatever BM25 statistics (segment or namespace), `k1`/`b` or deletes a
//! later query uses:
//!
//! - for the `head` terms (the combined-index terms with the highest
//!   document frequency, up to a build-time limit): the exact posting count
//!   (`df`) and the Pareto frontier of the term's skip-table block summaries
//!   `(max_tf, min_field_length)` — byte for byte the frontier the query
//!   side builds after opening the segment (`TermCeiling::of` in
//!   kosha-query, which calls [`pareto_frontier`] too);
//! - for every other combined term (the `tail`): one shared bound — the
//!   Pareto frontier of every tail term's blocks and the smallest tail
//!   `df`. A tail term may be absent from the segment; the bound then
//!   merely overstates it.
//!
//! BM25 grows with `tf`, shrinks with field length and with `df`, for every
//! valid `k1`/`b`, so `max over the frontier of score(tf, df, fl)` bounds
//! every document of the segment for the term. Deleting documents only
//! removes postings, so the stored maxima stay upper bounds.
//!
//! Per-field keys (`\0field\0term`, #249) are not summarised: no WAND path
//! scores them, so [`TermMaxima::lookup`] answers [`TermBound::Unknown`].
//!
//! File layout (`term_maxima.bin`, little endian, `var` = LEB128 u32):
//!
//! ```text
//! magic u32 "KTMX" | version u32 = 1
//! segment_id: var len, bytes
//! tail_terms var | tail_min_df var | tail pairs: var n, n × (var tf, var fl)
//! head: var n, n × (var term_len, term bytes, var df, var m, m × (var tf, var fl))
//!       sorted by term bytes, no duplicates
//! crc32 u32 of every byte before it
//! ```

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::path::Path;

use kosha_core::KoshaError;

use super::{put_var_u32, take_var_u32};

/// File name of the sidecar inside the segment directory.
pub const TERM_MAXIMA_FILE: &str = "term_maxima.bin";

const MAGIC: u32 = u32::from_le_bytes(*b"KTMX");
const VERSION: u32 = 1;

/// Head terms written when `KOSHA_SEGMENT_TERM_MAXIMA=1`.
pub const DEFAULT_HEAD_TERMS: usize = 1024;
/// Largest head size `KOSHA_SEGMENT_TERM_MAXIMA=<n>` accepts.
pub const MAX_HEAD_TERMS: usize = 65_536;
/// A longer term goes to the tail instead of the head (keeps the file small;
/// a term that long is never a high-`df` one in practice).
const MAX_HEAD_TERM_BYTES: usize = 128;
/// The tail frontier is re-reduced once it holds this many pairs.
const TAIL_REDUCE_AT: usize = 256;

/// `KOSHA_SEGMENT_TERM_MAXIMA`: `Some(head terms)` when segment builds
/// should write [`TERM_MAXIMA_FILE`]; unset, empty, `0` or `false` = off
/// (the default). `1`/`true` = [`DEFAULT_HEAD_TERMS`]; any other number is
/// the head size, clamped to `1..=`[`MAX_HEAD_TERMS`]. Read per writer.
pub fn head_terms_from_env() -> Option<usize> {
    parse_head_terms(std::env::var("KOSHA_SEGMENT_TERM_MAXIMA").ok().as_deref())
}

fn parse_head_terms(value: Option<&str>) -> Option<usize> {
    let value = value?.trim().to_ascii_lowercase();
    match value.as_str() {
        "" | "0" | "false" | "off" => None,
        "1" | "true" | "on" => Some(DEFAULT_HEAD_TERMS),
        other => match other.parse::<usize>() {
            Ok(n) => Some(n.clamp(1, MAX_HEAD_TERMS)),
            Err(_) => {
                eprintln!("WARN: KOSHA_SEGMENT_TERM_MAXIMA={other} not 0|1|<n> — not writing");
                None
            }
        },
    }
}

/// The Pareto frontier of `(max_tf, min_field_length)` pairs: highest `tf`
/// first, and a pair is kept only if its length is strictly shorter than
/// every pair kept before it. Every dropped pair has a no-larger `tf` and a
/// no-smaller length than a kept one, so no BM25 scorer rates it higher.
/// Sorts `pairs` in place.
pub fn pareto_frontier(pairs: &mut [(u32, u32)]) -> Vec<(u32, u32)> {
    pairs.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    let mut kept: Vec<(u32, u32)> = Vec::new();
    for &(tf, fl) in pairs.iter() {
        if kept.last().is_none_or(|&(_, kept_fl)| fl < kept_fl) {
            kept.push((tf, fl));
        }
    }
    kept
}

/// A head candidate, ordered so the heap's minimum is the one to evict:
/// lowest `df`, and among equal `df` the greatest term (deterministic).
#[derive(PartialEq, Eq)]
struct HeadTerm {
    df: u32,
    term: Box<str>,
    pairs: Box<[(u32, u32)]>,
}

impl Ord for HeadTerm {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.df
            .cmp(&other.df)
            .then_with(|| other.term.cmp(&self.term))
    }
}

impl PartialOrd for HeadTerm {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Builds the sidecar while `write_inverted_index` streams terms. Memory:
/// at most `head_limit` terms with their frontiers (a frontier has at most
/// one pair per distinct `max_tf`, typically a handful), plus the tail
/// frontier (≤ [`TAIL_REDUCE_AT`] pairs).
pub(crate) struct TermMaximaBuilder {
    head_limit: usize,
    head: BinaryHeap<Reverse<HeadTerm>>,
    tail_terms: u32,
    tail_min_df: u32,
    tail_pairs: Vec<(u32, u32)>,
}

impl TermMaximaBuilder {
    pub(crate) fn new(head_limit: usize) -> Self {
        Self {
            head_limit: head_limit.min(MAX_HEAD_TERMS),
            head: BinaryHeap::new(),
            tail_terms: 0,
            tail_min_df: u32::MAX,
            tail_pairs: Vec::new(),
        }
    }

    /// One finished term: its posting count and its blocks' stored
    /// `(max_tf, min_field_length)` summaries (`blocks` is consumed as
    /// scratch). Per-field keys are ignored.
    pub(crate) fn add_term(&mut self, term: &str, df: u32, blocks: &mut [(u32, u32)]) {
        if kosha_core::fields::is_field_key(term) || df == 0 {
            return;
        }
        let pairs = pareto_frontier(blocks);
        if self.head_limit == 0 || term.len() > MAX_HEAD_TERM_BYTES {
            self.add_tail(df, &pairs);
            return;
        }
        self.head.push(Reverse(HeadTerm {
            df,
            term: term.into(),
            pairs: pairs.into_boxed_slice(),
        }));
        if self.head.len() > self.head_limit {
            let Reverse(evicted) = self.head.pop().expect("heap is non-empty");
            self.add_tail(evicted.df, &evicted.pairs);
        }
    }

    fn add_tail(&mut self, df: u32, pairs: &[(u32, u32)]) {
        self.tail_terms = self.tail_terms.saturating_add(1);
        self.tail_min_df = self.tail_min_df.min(df);
        self.tail_pairs.extend_from_slice(pairs);
        if self.tail_pairs.len() >= TAIL_REDUCE_AT {
            self.tail_pairs = pareto_frontier(&mut self.tail_pairs);
        }
    }

    /// Whether any term was summarised (a segment with no combined terms
    /// writes no sidecar).
    pub(crate) fn is_empty(&self) -> bool {
        self.head.is_empty() && self.tail_terms == 0
    }

    pub(crate) fn encode(mut self, segment_id: &str) -> Vec<u8> {
        let tail = pareto_frontier(&mut self.tail_pairs);
        let mut head: Vec<HeadTerm> = self.head.into_iter().map(|Reverse(t)| t).collect();
        head.sort_unstable_by(|a, b| a.term.as_bytes().cmp(b.term.as_bytes()));
        let mut out = Vec::with_capacity(64 + head.len() * 24);
        out.extend_from_slice(&MAGIC.to_le_bytes());
        out.extend_from_slice(&VERSION.to_le_bytes());
        put_bytes(&mut out, segment_id.as_bytes());
        put_var_u32(&mut out, self.tail_terms);
        put_var_u32(
            &mut out,
            if self.tail_terms == 0 {
                0
            } else {
                self.tail_min_df
            },
        );
        put_pairs(&mut out, &tail);
        put_var_u32(&mut out, head.len() as u32);
        for entry in &head {
            put_bytes(&mut out, entry.term.as_bytes());
            put_var_u32(&mut out, entry.df);
            put_pairs(&mut out, &entry.pairs);
        }
        let crc = crc32fast::hash(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_var_u32(out, bytes.len() as u32);
    out.extend_from_slice(bytes);
}

fn put_pairs(out: &mut Vec<u8>, pairs: &[(u32, u32)]) {
    put_var_u32(out, pairs.len() as u32);
    for &(tf, fl) in pairs {
        put_var_u32(out, tf);
        put_var_u32(out, fl);
    }
}

/// What a summary says about one term's contribution to a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TermBound<'a> {
    /// The term is not in the segment's combined index.
    Absent,
    /// A head term: its exact posting count and block-summary frontier.
    Exact { df: u32, pairs: &'a [(u32, u32)] },
    /// A term that may be in the tail: a `df` no larger than its real one
    /// (if present) and a frontier dominating its blocks.
    AtMost {
        min_df: u32,
        pairs: &'a [(u32, u32)],
    },
    /// Not summarised (a per-field key).
    Unknown,
}

#[derive(Debug, Clone, Copy)]
struct HeadEntry {
    term_off: u32,
    term_len: u32,
    df: u32,
    pairs_off: u32,
    pairs_len: u32,
}

/// A parsed [`TERM_MAXIMA_FILE`]: compact (one term pool, one pair pool).
#[derive(Debug)]
pub struct TermMaxima {
    segment_id: Box<str>,
    tail_terms: u32,
    tail_min_df: u32,
    tail: Box<[(u32, u32)]>,
    terms: Box<[u8]>,
    pairs: Box<[(u32, u32)]>,
    head: Box<[HeadEntry]>,
}

fn corrupt(what: &str) -> KoshaError {
    KoshaError::CorruptSegment(format!("{TERM_MAXIMA_FILE}: {what}"))
}

fn take_pairs(buf: &mut &[u8], into: &mut Vec<(u32, u32)>) -> Result<usize, KoshaError> {
    let n = take_var_u32(buf).ok_or_else(|| corrupt("pair count"))? as usize;
    // Every pair is at least two bytes: refuse counts the input cannot hold
    // before reserving for them.
    if n > buf.len() / 2 {
        return Err(corrupt("pair count past end"));
    }
    into.reserve(n);
    for _ in 0..n {
        let tf = take_var_u32(buf).ok_or_else(|| corrupt("pair tf"))?;
        let fl = take_var_u32(buf).ok_or_else(|| corrupt("pair fl"))?;
        into.push((tf, fl));
    }
    Ok(n)
}

impl TermMaxima {
    /// Parse and verify (magic, version, CRC, structure). Any defect is an
    /// error; the caller then computes ceilings by opening the segment.
    pub fn parse(bytes: &[u8]) -> Result<Self, KoshaError> {
        let Some((body, crc)) = bytes.split_last_chunk::<4>() else {
            return Err(corrupt("truncated"));
        };
        if crc32fast::hash(body) != u32::from_le_bytes(*crc) {
            return Err(corrupt("checksum mismatch"));
        }
        let mut buf = body;
        let magic = super::take_u32(&mut buf).ok_or_else(|| corrupt("header"))?;
        let version = super::take_u32(&mut buf).ok_or_else(|| corrupt("header"))?;
        if magic != MAGIC {
            return Err(corrupt("bad magic"));
        }
        if version != VERSION {
            return Err(corrupt(&format!("unsupported version {version}")));
        }
        let segment_id = take_str(&mut buf)?;
        let tail_terms = take_var_u32(&mut buf).ok_or_else(|| corrupt("tail count"))?;
        let tail_min_df = take_var_u32(&mut buf).ok_or_else(|| corrupt("tail df"))?;
        let mut tail = Vec::new();
        take_pairs(&mut buf, &mut tail)?;
        let n = take_var_u32(&mut buf).ok_or_else(|| corrupt("head count"))? as usize;
        // A head entry is at least four bytes.
        if n > buf.len() / 4 {
            return Err(corrupt("head count past end"));
        }
        let mut terms: Vec<u8> = Vec::new();
        let mut pairs: Vec<(u32, u32)> = Vec::new();
        let mut head: Vec<HeadEntry> = Vec::with_capacity(n);
        for _ in 0..n {
            let len = take_var_u32(&mut buf).ok_or_else(|| corrupt("term length"))? as usize;
            if len > buf.len() {
                return Err(corrupt("term past end"));
            }
            let (term, rest) = buf.split_at(len);
            buf = rest;
            std::str::from_utf8(term).map_err(|_| corrupt("term not UTF-8"))?;
            if let Some(prev) = head.last() {
                let prev = &terms[prev.term_off as usize..(prev.term_off + prev.term_len) as usize];
                if prev >= term {
                    return Err(corrupt("head terms not sorted"));
                }
            }
            let term_off = terms.len() as u32;
            terms.extend_from_slice(term);
            let df = take_var_u32(&mut buf).ok_or_else(|| corrupt("df"))?;
            let pairs_off = pairs.len() as u32;
            let pairs_len = take_pairs(&mut buf, &mut pairs)? as u32;
            head.push(HeadEntry {
                term_off,
                term_len: len as u32,
                df,
                pairs_off,
                pairs_len,
            });
        }
        if !buf.is_empty() {
            return Err(corrupt("trailing bytes"));
        }
        Ok(Self {
            segment_id: segment_id.into(),
            tail_terms,
            tail_min_df,
            tail: tail.into_boxed_slice(),
            terms: terms.into_boxed_slice(),
            pairs: pairs.into_boxed_slice(),
            head: head.into_boxed_slice(),
        })
    }

    /// Read `segment_dir/term_maxima.bin`: `Ok(None)` when the segment has
    /// none (written without the setting, or before it existed).
    pub fn read(segment_dir: &Path) -> Result<Option<Self>, KoshaError> {
        match std::fs::read(segment_dir.join(TERM_MAXIMA_FILE)) {
            Ok(bytes) => Self::parse(&bytes).map(Some),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// The segment id the sidecar was written for.
    pub fn segment_id(&self) -> &str {
        &self.segment_id
    }

    /// Head terms stored.
    pub fn head_len(&self) -> usize {
        self.head.len()
    }

    /// Combined terms covered only by the shared tail bound.
    pub fn tail_terms(&self) -> u32 {
        self.tail_terms
    }

    /// Approximate heap bytes held (for cache accounting).
    pub fn heap_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.segment_id.len()
            + self.terms.len()
            + std::mem::size_of_val(&*self.tail)
            + std::mem::size_of_val(&*self.pairs)
            + std::mem::size_of_val(&*self.head)
    }

    fn head_term(&self, entry: &HeadEntry) -> &[u8] {
        &self.terms[entry.term_off as usize..(entry.term_off + entry.term_len) as usize]
    }

    /// What the summary knows about combined-index `term`.
    pub fn lookup(&self, term: &str) -> TermBound<'_> {
        if kosha_core::fields::is_field_key(term) {
            return TermBound::Unknown;
        }
        if let Ok(i) = self
            .head
            .binary_search_by(|entry| self.head_term(entry).cmp(term.as_bytes()))
        {
            let entry = self.head[i];
            return TermBound::Exact {
                df: entry.df,
                pairs: &self.pairs
                    [entry.pairs_off as usize..(entry.pairs_off + entry.pairs_len) as usize],
            };
        }
        if self.tail_terms == 0 {
            // Every combined term of the segment is in the head.
            return TermBound::Absent;
        }
        TermBound::AtMost {
            min_df: self.tail_min_df,
            pairs: &self.tail,
        }
    }
}

fn take_str<'a>(buf: &mut &'a [u8]) -> Result<&'a str, KoshaError> {
    let len = take_var_u32(buf).ok_or_else(|| corrupt("string length"))? as usize;
    if len > buf.len() {
        return Err(corrupt("string past end"));
    }
    let (bytes, rest) = buf.split_at(len);
    *buf = rest;
    std::str::from_utf8(bytes).map_err(|_| corrupt("string not UTF-8"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frontier_keeps_only_undominated_pairs() {
        let mut pairs = vec![(1, 10), (3, 50), (2, 5), (3, 40), (1, 4), (2, 60)];
        assert_eq!(pareto_frontier(&mut pairs), vec![(3, 40), (2, 5), (1, 4)]);
        assert!(pareto_frontier(&mut []).is_empty());
    }

    #[test]
    fn env_values() {
        assert_eq!(parse_head_terms(None), None);
        assert_eq!(parse_head_terms(Some("")), None);
        assert_eq!(parse_head_terms(Some("0")), None);
        assert_eq!(parse_head_terms(Some("false")), None);
        assert_eq!(parse_head_terms(Some("1")), Some(DEFAULT_HEAD_TERMS));
        assert_eq!(parse_head_terms(Some("true")), Some(DEFAULT_HEAD_TERMS));
        assert_eq!(parse_head_terms(Some("64")), Some(64));
        assert_eq!(parse_head_terms(Some("9999999")), Some(MAX_HEAD_TERMS));
        assert_eq!(parse_head_terms(Some("lots")), None);
    }

    /// `(term, df, block summaries)`.
    type TermInput<'a> = (&'a str, u32, Vec<(u32, u32)>);

    fn build(head: usize, terms: &[TermInput<'_>]) -> TermMaxima {
        let mut b = TermMaximaBuilder::new(head);
        let mut sorted: Vec<_> = terms.to_vec();
        sorted.sort_by(|a, b| a.0.cmp(b.0));
        for (term, df, mut blocks) in sorted {
            b.add_term(term, df, &mut blocks);
        }
        TermMaxima::parse(&b.encode("seg-1")).unwrap()
    }

    #[test]
    fn round_trip_head_tail_and_absence() {
        let m = build(
            2,
            &[
                ("common", 900, vec![(3, 20), (5, 90), (2, 10)]),
                ("mid", 300, vec![(7, 15)]),
                ("rare", 2, vec![(9, 3)]),
                ("rarer", 1, vec![(1, 1)]),
                ("\0title\0common", 50, vec![(99, 1)]),
            ],
        );
        assert_eq!(m.segment_id(), "seg-1");
        assert_eq!(m.head_len(), 2);
        assert_eq!(m.tail_terms(), 2);
        assert_eq!(
            m.lookup("common"),
            TermBound::Exact {
                df: 900,
                pairs: &[(5, 90), (3, 20), (2, 10)]
            }
        );
        assert_eq!(
            m.lookup("mid"),
            TermBound::Exact {
                df: 300,
                pairs: &[(7, 15)]
            }
        );
        // Tail: smallest df, frontier over both tail terms.
        let tail = TermBound::AtMost {
            min_df: 1,
            pairs: &[(9, 3), (1, 1)],
        };
        assert_eq!(m.lookup("rare"), tail);
        assert_eq!(m.lookup("never-written"), tail);
        assert_eq!(m.lookup("\0title\0common"), TermBound::Unknown);

        // Everything fits in the head: a term not in it is absent.
        let all = build(8, &[("a", 1, vec![(1, 2)]), ("b", 2, vec![(2, 2)])]);
        assert_eq!(all.tail_terms(), 0);
        assert_eq!(all.lookup("c"), TermBound::Absent);
        assert!(matches!(all.lookup("a"), TermBound::Exact { df: 1, .. }));
    }

    #[test]
    fn head_ties_are_deterministic() {
        let terms: Vec<TermInput<'_>> = ["d", "a", "c", "b"]
            .iter()
            .map(|t| (*t, 5, vec![(1, 1)]))
            .collect();
        let m = build(2, &terms);
        // Equal df: the smallest terms stay in the head.
        assert!(matches!(m.lookup("a"), TermBound::Exact { .. }));
        assert!(matches!(m.lookup("b"), TermBound::Exact { .. }));
        assert!(matches!(m.lookup("c"), TermBound::AtMost { .. }));
    }

    #[test]
    fn corrupt_files_are_refused() {
        let mut b = TermMaximaBuilder::new(4);
        b.add_term("alpha", 3, &mut [(2, 7)]);
        let good = b.encode("s");
        assert!(TermMaxima::parse(&good).is_ok());
        for cut in 0..good.len() {
            assert!(TermMaxima::parse(&good[..cut]).is_err(), "cut at {cut}");
        }
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] ^= 0x40;
            assert!(TermMaxima::parse(&bad).is_err(), "flip at {i}");
        }
    }
}
