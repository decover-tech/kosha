//! G3 phase B step 3: learned clustering keys with hysteresis.
//!
//! Pure decision logic; the server feeds it observations and costs and
//! applies what it decides (`Indexer::apply_learned_layout`).
//!
//! **Evidence.** Per namespace, day buckets of filtered searches: for each
//! field filtered on in a prunable position, the searches, the segments
//! opened and the *wasted* opens (opened, matched nothing); and how often
//! two fields appear in one search. Only the last `score_window_days`
//! buckets are kept, at most [`MAX_FIELDS_PER_DAY`] fields and
//! [`MAX_PAIRS_PER_DAY`] pairs each, so a namespace costs at most
//! ~31 x (16 x 40 B + 32 x 56 B) ~ 75 KB.
//!
//! **Score.** A field's score is its wasted opens in the window: an upper
//! bound on what clustering by it saves, and zero for a field that matches
//! in every segment (no clustering helps it).
//!
//! **Rule** (design §6.2, all must hold to apply):
//! 1. no override (a declared key or `disabled` is never replaced);
//! 2. evidence: >= `min_evidence_days` since the first observation and
//!    >= `min_filtered_queries` filtered searches in the window;
//! 3. candidate = top field; Z-order of the top two when the second scores
//!    at least half the first and they co-occur in >= `cooccur` of the
//!    searches touching either;
//! 4. margin: the candidate's score >= `margin` x the incumbent's (the
//!    incumbent's score is the higher of now and when it was applied, so
//!    a key that made its own wasted opens vanish is not judged by that),
//!    in `consecutive` evaluations in a row with the same candidate;
//! 5. dwell: no change within `dwell_days` of the last one;
//! 6. debt: no change while the previous epoch's rewrite is unfinished;
//! 7. payback: net opens saved per day (the candidate's wasted opens minus
//!    what other, well-pruned filters would lose to the re-sort) x measured
//!    ms per open x `payback_days` must reach namespace bytes x rewrite
//!    write amplification x measured ms per rewritten byte. Unmeasured
//!    costs mean no change (fail safe). The *recurring* cost counts too
//!    (phase C): a namespace without a key compacts by arrival (write
//!    amplification [`ARRIVAL_WA`], measured); a key makes every ingested
//!    byte pay the levelled WA. The extra bytes per day x ms per byte is
//!    subtracted from the daily saving before the payback test, so a
//!    write-heavy namespace never gets a net-harmful key.
//!
//! **Arrival-correlated access** (phase C): a search that sorts by a field
//! (top-k by time, typically) is recorded under the pseudo-field
//! `sort:<field>` with its opens and `k` as its matches. It never becomes a
//! candidate (no wasted opens), but the regression estimate charges a key
//! that would scatter it, exactly like a well-pruned filter.
//!
//! **Persistence** (phase C): query pods flush these buckets to the control
//! store as daily deltas; the evaluating pod rebuilds them from there
//! (`kosha_control::layout_evidence`). [`LearnerState`] (streak, applied
//! score) is persisted as JSON next to them, so a restart or another
//! indexer keeps the hysteresis.

use std::collections::{BTreeMap, VecDeque};

use serde::{Deserialize, Serialize};

use crate::{KeySource, LayoutConfig};

/// Fields kept per day bucket (the learner only needs the top two).
pub const MAX_FIELDS_PER_DAY: usize = 16;
/// Field pairs kept per day bucket.
pub const MAX_PAIRS_PER_DAY: usize = 32;
/// Fields of one search that pairs are counted among (a search filtering
/// on more is rare; its first four by name still count).
pub const MAX_PAIR_FIELDS_PER_SEARCH: usize = 4;
/// Prefix of the pseudo-field a sorted search is recorded under.
pub const SORT_PREFIX: &str = "sort:";
/// Write amplification of arrival-neighbour merges (no key), MEASURED by
/// the phase B selector simulation (`layout_compaction::wa_sim`: 2.00).
pub const ARRIVAL_WA: f64 = 2.0;

/// Longest field name recorded verbatim; longer ones are recorded as
/// `#<fnv1a-64 hex>` (as `kosha_query::filter_field_stats` does), so every
/// stored key stays far below Postgres' btree row limit whatever a client
/// sends. A hashed name still counts for the regression estimate but is
/// never a candidate key (it names no field).
pub const MAX_FIELD_NAME_BYTES: usize = 128;

fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325u64, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// The name a field is recorded under (see [`MAX_FIELD_NAME_BYTES`]).
pub fn stored_name(field: &str) -> String {
    if field.len() > MAX_FIELD_NAME_BYTES || field.contains('\0') {
        format!("#{:016x}", fnv1a(field.as_bytes()))
    } else {
        field.to_string()
    }
}

/// Whether `field` is a hashed stand-in for an over-long name.
pub fn is_hashed_name(field: &str) -> bool {
    field.len() == 17 && field.starts_with('#')
}

/// The field a (pseudo-)field name stands for: `sort:ts` -> `ts`.
pub fn base_name(field: &str) -> &str {
    field.strip_prefix(SORT_PREFIX).unwrap_or(field)
}

/// Time windows and thresholds. Defaults are design §6.2's; every window
/// is in "days" of `day_ms`, so tests compress them.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LearnerConfig {
    pub day_ms: i64,
    pub score_window_days: u32,
    pub min_evidence_days: u32,
    pub min_filtered_queries: u64,
    pub margin: f64,
    pub consecutive: u32,
    pub payback_days: u32,
    pub dwell_days: u32,
    pub cooccur: f64,
    pub eval_every_days: u32,
}

impl Default for LearnerConfig {
    fn default() -> Self {
        Self {
            day_ms: 86_400_000,
            score_window_days: 14,
            min_evidence_days: 7,
            min_filtered_queries: 1_000,
            margin: 2.0,
            consecutive: 2,
            payback_days: 30,
            dwell_days: 30,
            cooccur: 0.30,
            eval_every_days: 1,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FieldDay {
    pub queries: u64,
    pub opened: u64,
    pub wasted: u64,
    /// Documents those searches matched (`total_hits`; `k` for `sort:`).
    pub matched: u64,
    /// Documents the namespace held at each of those searches (summed):
    /// `matched / total` is the selectivity, for reporting.
    #[serde(default)]
    pub total: u64,
}

impl FieldDay {
    fn add(&mut self, o: &FieldDay) {
        self.queries += o.queries;
        self.opened += o.opened;
        self.wasted += o.wasted;
        self.matched += o.matched;
        self.total += o.total;
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DayBucket {
    pub day: i64,
    pub filtered_queries: u64,
    pub fields: BTreeMap<String, FieldDay>,
    pub pairs: BTreeMap<String, u64>,
    pub dropped: u64,
    /// Segments opened by the recorded searches and the wall ms their
    /// opens took (`open_total_ms`, not scoring): the measured cost of
    /// one open, per namespace.
    #[serde(default)]
    pub opened: u64,
    #[serde(default)]
    pub open_ms: f64,
    /// Freshly flushed bytes that entered compaction this day (indexer
    /// side): the ingest rate the recurring write amplification is priced
    /// on.
    #[serde(default)]
    pub ingest_bytes: u64,
}

impl DayBucket {
    /// Add `c` to `field`, within [`MAX_FIELDS_PER_DAY`].
    pub fn add_field(&mut self, field: &str, c: &FieldDay) {
        let full = self.fields.len() >= MAX_FIELDS_PER_DAY;
        match self.fields.get_mut(field) {
            Some(e) => e.add(c),
            None if full => self.dropped += 1,
            None => {
                self.fields.insert(field.to_string(), c.clone());
            }
        }
    }

    /// Add `n` co-occurrences to pair key `key`, within [`MAX_PAIRS_PER_DAY`].
    pub fn add_pair(&mut self, key: &str, n: u64) {
        let full = self.pairs.len() >= MAX_PAIRS_PER_DAY;
        match self.pairs.get_mut(key) {
            Some(c) => *c += n,
            None if full => self.dropped += 1,
            None => {
                self.pairs.insert(key.to_string(), n);
            }
        }
    }

    /// Add every counter of `o` (same day) to this bucket.
    pub fn merge(&mut self, o: &DayBucket) {
        self.filtered_queries += o.filtered_queries;
        self.dropped += o.dropped;
        self.opened += o.opened;
        self.open_ms += o.open_ms;
        self.ingest_bytes += o.ingest_bytes;
        for (f, c) in &o.fields {
            self.add_field(f, c);
        }
        for (k, n) in &o.pairs {
            self.add_pair(k, *n);
        }
    }
}

/// One search, as the learner records it.
#[derive(Debug, Clone, Default)]
pub struct SearchObservation<'a> {
    /// Fields filtered on in prunable positions (base names).
    pub fields: &'a [String],
    /// Fields the search sorted by (base names), recorded as `sort:<f>`.
    pub sort_fields: &'a [String],
    pub opened: u64,
    pub wasted: u64,
    pub matched: u64,
    /// Documents in the namespace (`docs_total`).
    pub total: u64,
    /// The page size `k` (what a sorted search needs found).
    pub k: u64,
    /// Wall ms of this search's segment opens.
    pub open_ms: f64,
}

/// The pair key of fields `a` and `b` (order-free).
pub fn pair_key(a: &str, b: &str) -> String {
    if a <= b {
        format!("{a}\u{1f}{b}")
    } else {
        format!("{b}\u{1f}{a}")
    }
}

/// The day buckets of one namespace.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct NamespaceEvidence {
    pub first_day: Option<i64>,
    pub days: VecDeque<DayBucket>,
}

impl NamespaceEvidence {
    /// One filtered search: the fields it filtered on (base names,
    /// prunable positions), the segments it opened and how many of them
    /// matched nothing.
    pub fn observe(
        &mut self,
        now_ms: i64,
        cfg: &LearnerConfig,
        fields: &[String],
        opened: u64,
        wasted: u64,
        matched: u64,
    ) {
        self.observe_search(
            now_ms,
            cfg,
            &SearchObservation {
                fields,
                opened,
                wasted,
                matched,
                ..Default::default()
            },
        );
    }

    /// The bucket of `now_ms`'s day, created (and the window trimmed) when
    /// it is new.
    fn bucket(&mut self, now_ms: i64, cfg: &LearnerConfig) -> Option<&mut DayBucket> {
        let day = now_ms.div_euclid(cfg.day_ms.max(1));
        self.bucket_of_day(day, cfg)
    }

    /// The bucket of `day`; `None` when `day` is already outside the kept
    /// window (older than the newest bucket by `keep` days).
    fn bucket_of_day(&mut self, day: i64, cfg: &LearnerConfig) -> Option<&mut DayBucket> {
        let keep = cfg.score_window_days.max(cfg.min_evidence_days).max(1) as i64;
        let newest = self.days.back().map_or(day, |b| b.day.max(day));
        if day <= newest - keep {
            return None;
        }
        self.first_day = Some(self.first_day.map_or(day, |f| f.min(day)));
        while self.days.front().is_some_and(|b| b.day <= newest - keep) {
            self.days.pop_front();
        }
        let at = self.days.partition_point(|b| b.day < day);
        if self.days.get(at).is_none_or(|b| b.day != day) {
            self.days.insert(
                at,
                DayBucket {
                    day,
                    ..Default::default()
                },
            );
        }
        Some(&mut self.days[at])
    }

    /// One search (filtered and/or sorted). A search with neither records
    /// nothing.
    pub fn observe_search(&mut self, now_ms: i64, cfg: &LearnerConfig, s: &SearchObservation) {
        if s.fields.is_empty() && s.sort_fields.is_empty() {
            return;
        }
        let fields: Vec<String> = s.fields.iter().map(|f| stored_name(f)).collect();
        let sorts: Vec<String> = s.sort_fields.iter().map(|f| stored_name(f)).collect();
        let Some(bucket) = self.bucket(now_ms, cfg) else {
            return;
        };
        bucket.opened += s.opened;
        bucket.open_ms += s.open_ms.max(0.0);
        if !s.fields.is_empty() {
            bucket.filtered_queries += 1;
        }
        for f in &fields {
            bucket.add_field(
                f,
                &FieldDay {
                    queries: 1,
                    opened: s.opened,
                    wasted: s.wasted,
                    matched: s.matched,
                    total: s.total,
                },
            );
        }
        for f in &sorts {
            bucket.add_field(
                &format!("{SORT_PREFIX}{f}"),
                &FieldDay {
                    queries: 1,
                    opened: s.opened,
                    wasted: 0,
                    matched: s.k.min(s.matched),
                    total: s.total,
                },
            );
        }
        let n = fields.len().min(MAX_PAIR_FIELDS_PER_SEARCH);
        for i in 0..n {
            for j in i + 1..n {
                bucket.add_pair(&pair_key(&fields[i], &fields[j]), 1);
            }
        }
    }

    /// `bytes` freshly flushed bytes entered compaction now.
    pub fn record_ingest(&mut self, now_ms: i64, cfg: &LearnerConfig, bytes: u64) {
        if bytes > 0 {
            if let Some(b) = self.bucket(now_ms, cfg) {
                b.ingest_bytes += bytes;
            }
        }
    }

    /// Add a whole day bucket (from the store, or deltas being put back).
    pub fn add_bucket(&mut self, cfg: &LearnerConfig, b: &DayBucket) {
        if let Some(own) = self.bucket_of_day(b.day, cfg) {
            own.merge(b);
        }
    }

    /// Add every bucket of `other`.
    pub fn merge(&mut self, cfg: &LearnerConfig, other: &NamespaceEvidence) {
        for b in &other.days {
            self.add_bucket(cfg, b);
        }
        if let Some(f) = other.first_day {
            self.first_day = Some(self.first_day.map_or(f, |s| s.min(f)));
        }
    }

    fn window(&self, now_ms: i64, cfg: &LearnerConfig) -> impl Iterator<Item = &DayBucket> {
        let day = now_ms.div_euclid(cfg.day_ms.max(1));
        let from = day - cfg.score_window_days.max(1) as i64;
        self.days.iter().filter(move |b| b.day > from)
    }

    /// Window totals: filtered searches, per-field counters, pair counts.
    pub fn totals(&self, now_ms: i64, cfg: &LearnerConfig) -> WindowTotals {
        let mut t = WindowTotals::default();
        for b in self.window(now_ms, cfg) {
            t.filtered_queries += b.filtered_queries;
            t.opened += b.opened;
            t.open_ms += b.open_ms;
            t.ingest_bytes += b.ingest_bytes;
            for (f, c) in &b.fields {
                t.fields.entry(f.clone()).or_default().add(c);
            }
            for (k, n) in &b.pairs {
                *t.pairs.entry(k.clone()).or_default() += n;
            }
        }
        t
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct WindowTotals {
    pub filtered_queries: u64,
    pub fields: BTreeMap<String, FieldDay>,
    pub pairs: BTreeMap<String, u64>,
    /// Opens of the recorded searches and their wall ms.
    pub opened: u64,
    pub open_ms: f64,
    /// Freshly flushed bytes that entered compaction in the window.
    pub ingest_bytes: u64,
}

impl WindowTotals {
    /// Measured wall ms of one segment open in the window, if any opened.
    pub fn ms_per_open(&self) -> Option<f64> {
        (self.opened > 0 && self.open_ms > 0.0).then(|| self.open_ms / self.opened as f64)
    }

    fn score(&self, key: &[String]) -> u64 {
        key.iter()
            .map(|f| self.fields.get(f).map_or(0, |c| c.wasted))
            .max()
            .unwrap_or(0)
    }
}

/// Measured costs the payback rule prices a change with.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Costs {
    /// Wall ms one opened segment costs a search: a fallback, used only
    /// when the evidence window measured no open
    /// ([`WindowTotals::ms_per_open`] wins).
    pub open_ms: Option<f64>,
    /// Compaction wall ms per byte written (EWMA, indexer side).
    pub rewrite_ms_per_byte: Option<f64>,
    /// Live bytes of the namespace.
    pub namespace_bytes: u64,
    /// Write amplification of re-sorting it (bytes written per byte).
    pub rewrite_wa: f64,
    /// Bytes still waiting for the current epoch's rewrite.
    pub legacy_bytes: u64,
    /// Live segments of the namespace (for the regression estimate).
    pub segments: u64,
}

/// Expected segments a filter matching `matches` documents opens when those
/// documents are spread at random over `segments` (what re-sorting by an
/// unrelated key does to a filter whose matches arrival kept together):
/// `n (1 - (1 - 1/n)^m)`, balls into bins.
pub fn random_placement_opens(segments: u64, matches: f64) -> f64 {
    if segments == 0 || matches <= 0.0 {
        return 0.0;
    }
    let n = segments as f64;
    n * (1.0 - (1.0 - 1.0 / n).powf(matches))
}

/// Opens in the window that re-sorting by `key` is expected to *add* to the
/// other fields: for each, searches x (random-placement opens of its mean
/// match count - its mean opens today), when positive. A field that arrival
/// (or the current key) keeps together is what this protects.
fn regression_opens(totals: &WindowTotals, key: &[String], segments: u64) -> f64 {
    totals
        .fields
        .iter()
        .filter(|(f, _)| !key.iter().any(|k| k == base_name(f)))
        .map(|(_, c)| {
            if c.queries == 0 {
                return 0.0;
            }
            let q = c.queries as f64;
            let after = random_placement_opens(segments, c.matched as f64 / q);
            (after - c.opened as f64 / q).max(0.0) * q
        })
        .sum()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// A declared key or `disabled` is in place: never replaced.
    Override,
    NotDue,
    NoEvidence,
    /// The best candidate is the current key.
    Keep,
    /// Below the margin over the incumbent.
    NoMargin,
    /// Above the margin, waiting for consecutive confirmations.
    Pending,
    Dwell,
    Debt,
    /// A cost is not measured yet.
    NoCost,
    NoPayback,
    Apply,
}

/// One evaluation, for the explain endpoint and logs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Evaluation {
    pub at_ms: i64,
    pub outcome: Outcome,
    pub candidate: Vec<String>,
    pub candidate_score: u64,
    pub incumbent: Vec<String>,
    pub incumbent_score: u64,
    pub filtered_queries: u64,
    pub evidence_days: i64,
    pub streak: u32,
    /// Opens per day the candidate would save (upper bound).
    /// Net opens per day the candidate would save (its wasted opens minus
    /// `regression_opens_per_day`).
    pub predicted_opens_saved_per_day: f64,
    /// Opens per day other filters are expected to lose to the re-sort.
    pub regression_opens_per_day: f64,
    pub predicted_saving_ms_per_day: Option<f64>,
    pub rewrite_cost_ms: Option<f64>,
    /// Freshly flushed bytes per day entering compaction (window mean).
    #[serde(default)]
    pub ingest_bytes_per_day: f64,
    /// Extra compaction ms per day the key costs for ever: ingest x
    /// (levelled WA - [`ARRIVAL_WA`]) x ms per byte (0 when a key is
    /// already in place: its WA is paid today).
    #[serde(default)]
    pub recurring_cost_ms_per_day: Option<f64>,
}

/// Per-namespace learner memory between evaluations (persisted as JSON by
/// the server, so every field is `serde(default)`-tolerant).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct LearnerState {
    pub last_eval_day: Option<i64>,
    pub challenger: Vec<String>,
    pub streak: u32,
    /// The incumbent's score when it was applied (see rule 4).
    pub applied_score: u64,
    pub last: Option<Evaluation>,
}

/// Evaluate `ns` once. The caller applies `candidate` when the outcome is
/// [`Outcome::Apply`] and then calls [`LearnerState::applied`].
pub fn evaluate(
    state: &mut LearnerState,
    evidence: &NamespaceEvidence,
    layout: Option<&LayoutConfig>,
    costs: &Costs,
    now_ms: i64,
    cfg: &LearnerConfig,
) -> Evaluation {
    let day = now_ms.div_euclid(cfg.day_ms.max(1));
    let totals = evidence.totals(now_ms, cfg);
    let incumbent: Vec<String> = layout
        .filter(|l| !l.disabled)
        .map(LayoutConfig::key_columns)
        .unwrap_or_default();
    let mut eval = Evaluation {
        at_ms: now_ms,
        outcome: Outcome::NoEvidence,
        candidate: Vec::new(),
        candidate_score: 0,
        incumbent_score: totals.score(&incumbent).max(state.applied_score),
        incumbent,
        filtered_queries: totals.filtered_queries,
        evidence_days: evidence.first_day.map_or(0, |f| day - f),
        streak: state.streak,
        predicted_opens_saved_per_day: 0.0,
        regression_opens_per_day: 0.0,
        predicted_saving_ms_per_day: None,
        rewrite_cost_ms: None,
        ingest_bytes_per_day: 0.0,
        recurring_cost_ms_per_day: None,
    };
    let done = |state: &mut LearnerState, eval: Evaluation| {
        state.last = Some(eval.clone());
        eval
    };
    if layout.is_some_and(LayoutConfig::is_override) {
        eval.outcome = Outcome::Override;
        return done(state, eval);
    }
    if state
        .last_eval_day
        .is_some_and(|d| day - d < cfg.eval_every_days.max(1) as i64)
    {
        eval.outcome = Outcome::NotDue;
        return eval;
    }
    state.last_eval_day = Some(day);

    // Candidate.
    let mut ranked: Vec<(&String, &FieldDay)> = totals
        .fields
        .iter()
        .filter(|(f, c)| c.wasted > 0 && !is_hashed_name(f))
        .collect();
    ranked.sort_by(|a, b| b.1.wasted.cmp(&a.1.wasted).then(a.0.cmp(b.0)));
    if let Some((a, ca)) = ranked.first() {
        let mut key = vec![(*a).clone()];
        if let Some((b, cb)) = ranked.get(1) {
            let both = totals.pairs.get(&pair_key(a, b)).copied().unwrap_or(0);
            let either = ca.queries + cb.queries - both.min(ca.queries + cb.queries);
            if cb.wasted * 2 >= ca.wasted
                && either > 0
                && both as f64 >= cfg.cooccur * either as f64
            {
                key.push((*b).clone());
                key.sort();
            }
        }
        eval.candidate_score = totals.score(&key);
        eval.candidate = key;
    }
    let window_days = cfg.score_window_days.max(1) as f64;
    // Saved: the candidate's wasted opens. Lost: what other, currently
    // well-pruned filters would open after the re-sort.
    eval.regression_opens_per_day =
        regression_opens(&totals, &eval.candidate, costs.segments) / window_days;
    eval.predicted_opens_saved_per_day =
        eval.candidate_score as f64 / window_days - eval.regression_opens_per_day;

    if eval.evidence_days < cfg.min_evidence_days as i64
        || totals.filtered_queries < cfg.min_filtered_queries
        || eval.candidate.is_empty()
    {
        eval.outcome = Outcome::NoEvidence;
        state.streak = 0;
        return done(state, eval);
    }
    if eval.candidate == eval.incumbent {
        eval.outcome = Outcome::Keep;
        state.streak = 0;
        state.challenger.clear();
        return done(state, eval);
    }
    if (eval.candidate_score as f64) < cfg.margin * eval.incumbent_score as f64 {
        eval.outcome = Outcome::NoMargin;
        state.streak = 0;
        return done(state, eval);
    }
    if state.challenger == eval.candidate {
        state.streak += 1;
    } else {
        state.challenger = eval.candidate.clone();
        state.streak = 1;
    }
    eval.streak = state.streak;
    if state.streak < cfg.consecutive.max(1) {
        eval.outcome = Outcome::Pending;
        return done(state, eval);
    }
    if let Some(KeySource::Learned { applied_at_ms, .. }) = layout.map(|l| &l.source) {
        if now_ms - applied_at_ms < cfg.dwell_days as i64 * cfg.day_ms {
            eval.outcome = Outcome::Dwell;
            return done(state, eval);
        }
    }
    if !eval.incumbent.is_empty() && costs.legacy_bytes > 0 {
        eval.outcome = Outcome::Debt;
        return done(state, eval);
    }
    eval.ingest_bytes_per_day = totals.ingest_bytes as f64 / window_days;
    let (Some(open_ms), Some(ms_per_byte)) = (
        totals.ms_per_open().or(costs.open_ms),
        costs.rewrite_ms_per_byte,
    ) else {
        eval.outcome = Outcome::NoCost;
        return done(state, eval);
    };
    let saving = eval.predicted_opens_saved_per_day * open_ms;
    let cost = costs.namespace_bytes as f64 * costs.rewrite_wa.max(1.0) * ms_per_byte;
    // Recurring: with no key today every ingested byte pays ARRIVAL_WA;
    // under the key it pays the levelled WA, for ever.
    let extra_wa = if eval.incumbent.is_empty() {
        (costs.rewrite_wa - ARRIVAL_WA).max(0.0)
    } else {
        0.0
    };
    let recurring = eval.ingest_bytes_per_day * extra_wa * ms_per_byte;
    eval.predicted_saving_ms_per_day = Some(saving);
    eval.rewrite_cost_ms = Some(cost);
    eval.recurring_cost_ms_per_day = Some(recurring);
    let net = saving - recurring;
    if net <= 0.0 || net * (cfg.payback_days as f64) < cost {
        eval.outcome = Outcome::NoPayback;
        return done(state, eval);
    }
    eval.outcome = Outcome::Apply;
    done(state, eval)
}

impl LearnerState {
    /// Record that the evaluation's candidate was applied.
    pub fn applied(&mut self, eval: &Evaluation) {
        self.applied_score = eval.candidate_score;
        self.streak = 0;
        self.challenger.clear();
    }
}

/// Write amplification of re-sorting a namespace of `bytes` into levels of
/// ratio `t` and segment size `s` (design §4.3: 1 + 1 for L0->L1, then
/// ~(T+1)/2 per deeper level; the selector simulation measured within 5 %
/// of it, see `layout_compaction::wa_sim`).
pub fn levelled_rewrite_wa(bytes: u64, s: u64, t: u32) -> f64 {
    let t = t.max(2) as f64;
    let mut levels = 0u32;
    let mut cap = s.max(1) as f64 * t;
    while cap < bytes as f64 && levels < 16 {
        cap *= t;
        levels += 1;
    }
    2.0 + levels as f64 * (t + 1.0) / 2.0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> LearnerConfig {
        LearnerConfig {
            day_ms: 1000,
            score_window_days: 4,
            min_evidence_days: 3,
            min_filtered_queries: 50,
            dwell_days: 6,
            ..Default::default()
        }
    }

    fn costs() -> Costs {
        Costs {
            open_ms: Some(1.0),
            rewrite_ms_per_byte: Some(0.000_001),
            namespace_bytes: 1_000_000,
            rewrite_wa: 5.0,
            legacy_bytes: 0,
            segments: 20,
        }
    }

    fn learned(key: &[&str], at: i64) -> LayoutConfig {
        LayoutConfig {
            key: key.iter().map(|s| s.to_string()).collect(),
            source: KeySource::Learned {
                applied_at_ms: at,
                evidence: None,
            },
            ..Default::default()
        }
    }

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    /// Drive `days` of 40 searches/day on `fields` (each wasting 10 opens)
    /// with one evaluation per day; return the applied keys in order.
    fn drive(
        ev: &mut NamespaceEvidence,
        st: &mut LearnerState,
        layout: &mut Option<LayoutConfig>,
        start_day: i64,
        days: i64,
        fields: &[&str],
        c: &LearnerConfig,
    ) -> Vec<Vec<String>> {
        let mut applied = Vec::new();
        for d in start_day..start_day + days {
            for q in 0..40 {
                let t = d * c.day_ms + q;
                ev.observe(t, c, &s(fields), 12, 10, 50);
            }
            let now = d * c.day_ms + 999;
            let e = evaluate(st, ev, layout.as_ref(), &costs(), now, c);
            if e.outcome == Outcome::Apply {
                *layout = Some(learned(
                    &e.candidate.iter().map(String::as_str).collect::<Vec<_>>(),
                    now,
                ));
                st.applied(&e);
                applied.push(e.candidate.clone());
            }
        }
        applied
    }

    #[test]
    fn applies_after_evidence_margin_and_confirmations() {
        let c = cfg();
        let (mut ev, mut st, mut layout) = Default::default();
        let applied = drive(&mut ev, &mut st, &mut layout, 0, 3, &["a"], &c);
        assert!(applied.is_empty(), "under 3 days / 50 queries of evidence");
        let applied = drive(&mut ev, &mut st, &mut layout, 3, 3, &["a"], &c);
        assert_eq!(applied, [s(&["a"])]);
        // Same workload: keep.
        let applied = drive(&mut ev, &mut st, &mut layout, 6, 5, &["a"], &c);
        assert!(applied.is_empty());
        assert_eq!(st.last.as_ref().unwrap().outcome, Outcome::Keep);
    }

    #[test]
    fn co_occurring_fields_make_a_z_order_key() {
        let c = cfg();
        let (mut ev, mut st, mut layout) = Default::default();
        let applied = drive(&mut ev, &mut st, &mut layout, 0, 8, &["b", "a"], &c);
        assert_eq!(applied, [s(&["a", "b"])]);
    }

    /// Workloads alternating every 3 compressed days never flip the key
    /// back and forth: dwell + margin + two confirmations allow at most one
    /// change per dwell period, and alternation this fast causes none
    /// after the first.
    #[test]
    fn alternating_workloads_do_not_flip_flop() {
        let c = cfg();
        let (mut ev, mut st, mut layout) = Default::default();
        let mut changes = Vec::new();
        for phase in 0..12 {
            let f: &[&str] = if phase % 2 == 0 { &["a"] } else { &["b"] };
            changes.extend(drive(&mut ev, &mut st, &mut layout, phase * 3, 3, f, &c));
        }
        assert!(
            changes.len() <= 1 + 36 / c.dwell_days as usize,
            "{changes:?}"
        );
        assert!(!changes.is_empty(), "never learned anything: vacuous");
        assert!(changes.len() <= 2, "flip-flop: {changes:?}");
    }

    #[test]
    fn overrides_unmeasured_costs_debt_and_payback_block() {
        let c = cfg();
        let mut ev = NamespaceEvidence::default();
        for d in 0..8 {
            for q in 0..40 {
                ev.observe(d * 1000 + q, &c, &s(&["a"]), 12, 10, 50);
            }
        }
        let now = 7 * 1000 + 999;
        let declared = LayoutConfig {
            key: s(&["z"]),
            ..Default::default()
        };
        let mut st = LearnerState::default();
        assert_eq!(
            evaluate(&mut st, &ev, Some(&declared), &costs(), now, &c).outcome,
            Outcome::Override
        );
        let run = |costs: &Costs, layout: Option<&LayoutConfig>| {
            let mut st = LearnerState {
                challenger: s(&["a"]),
                streak: 5,
                ..Default::default()
            };
            evaluate(&mut st, &ev, layout, costs, now, &c).outcome
        };
        assert_eq!(run(&costs(), None), Outcome::Apply);
        let unmeasured = Costs {
            open_ms: None,
            ..costs()
        };
        assert_eq!(run(&unmeasured, None), Outcome::NoCost);
        let pricey = Costs {
            rewrite_ms_per_byte: Some(1.0),
            ..costs()
        };
        assert_eq!(run(&pricey, None), Outcome::NoPayback);
        let old = learned(&["b"], -1_000_000);
        let debt = Costs {
            legacy_bytes: 1,
            ..costs()
        };
        assert_eq!(run(&debt, Some(&old)), Outcome::Debt);
        let recent = learned(&["b"], now - 1000);
        assert_eq!(run(&costs(), Some(&recent)), Outcome::Dwell);
    }

    /// Clustering by `a` would scatter `seq`, which today opens one segment
    /// per search for 30 matches: across 20 segments it would open ~15, so
    /// the net saving is negative and nothing is applied, however much `a`
    /// wastes.
    #[test]
    fn a_key_that_would_scatter_a_well_pruned_filter_is_not_applied() {
        let c = cfg();
        let mut ev = NamespaceEvidence::default();
        for d in 0..8 {
            for q in 0..40 {
                ev.observe(d * 1000 + q, &c, &s(&["a"]), 12, 10, 50);
                ev.observe(d * 1000 + q, &c, &s(&["seq"]), 1, 0, 30);
                ev.observe(d * 1000 + q, &c, &s(&["seq"]), 1, 0, 30);
            }
        }
        let mut st = LearnerState {
            challenger: s(&["a"]),
            streak: 5,
            ..Default::default()
        };
        let e = evaluate(&mut st, &ev, None, &costs(), 7 * 1000 + 999, &c);
        assert_eq!(e.candidate, s(&["a"]));
        assert!(e.regression_opens_per_day > 0.0);
        assert_eq!(e.outcome, Outcome::NoPayback, "{e:?}");
        assert!((random_placement_opens(20, 30.0) - 15.7).abs() < 0.1);
    }

    #[test]
    fn evidence_is_bounded() {
        let c = cfg();
        let mut ev = NamespaceEvidence::default();
        for d in 0..50 {
            for f in 0..40 {
                ev.observe(
                    d * 1000,
                    &c,
                    &s(&[&format!("f{f}"), &format!("g{f}"), "x", "y"]),
                    1,
                    1,
                    1,
                );
            }
        }
        assert!(ev.days.len() <= 4);
        for b in &ev.days {
            assert!(b.fields.len() <= MAX_FIELDS_PER_DAY);
            assert!(b.pairs.len() <= MAX_PAIRS_PER_DAY);
        }
    }

    /// Phase C (review c): a key whose re-sort pays back once can still be
    /// net-harmful when the namespace ingests a lot: every new byte then
    /// pays the levelled WA instead of arrival's 2.0, for ever.
    #[test]
    fn a_write_heavy_namespace_does_not_get_a_net_harmful_key() {
        let c = cfg();
        let mut ev = NamespaceEvidence::default();
        for d in 0..8 {
            for q in 0..40 {
                ev.observe(d * 1000 + q, &c, &s(&["a"]), 12, 10, 50);
            }
        }
        let run = |ev: &NamespaceEvidence| {
            let mut st = LearnerState {
                challenger: s(&["a"]),
                streak: 5,
                ..Default::default()
            };
            evaluate(&mut st, ev, None, &costs(), 7 * 1000 + 999, &c)
        };
        let quiet = run(&ev);
        assert_eq!(quiet.outcome, Outcome::Apply, "{quiet:?}");
        assert_eq!(quiet.recurring_cost_ms_per_day, Some(0.0));
        // 400 opens/day saved x 1 ms = 400 ms/day. 200 MB/day ingested x
        // (5.0 - 2.0) x 1e-6 ms/B = 600 ms/day extra compaction: net < 0.
        let mut heavy = ev.clone();
        for d in 4..8 {
            heavy.record_ingest(d * 1000 + 500, &c, 200_000_000);
        }
        let e = run(&heavy);
        assert!(
            (e.ingest_bytes_per_day - 200_000_000.0).abs() < 1.0,
            "{e:?}"
        );
        assert!((e.recurring_cost_ms_per_day.unwrap() - 600.0).abs() < 0.01);
        assert_eq!(e.outcome, Outcome::NoPayback, "{e:?}");
    }

    /// Phase C (review d): top-k searches sorted by `ts` that open one
    /// segment today are scattered by a key on `a` (`k` = 30 over 20
    /// segments opens ~15): the regression blocks the key; a key on `ts`
    /// itself is not charged.
    #[test]
    fn a_key_that_would_scatter_sorted_top_k_searches_is_not_applied() {
        let c = cfg();
        let mut ev = NamespaceEvidence::default();
        let ts = s(&["ts"]);
        for d in 0..8 {
            for q in 0..40 {
                ev.observe(d * 1000 + q, &c, &s(&["a"]), 12, 10, 50);
                for _ in 0..2 {
                    ev.observe_search(
                        d * 1000 + q,
                        &c,
                        &SearchObservation {
                            sort_fields: &ts,
                            opened: 1,
                            matched: 10_000,
                            k: 30,
                            ..Default::default()
                        },
                    );
                }
            }
        }
        let t = ev.totals(7 * 1000 + 999, &c);
        assert_eq!(
            t.fields["sort:ts"].matched,
            4 * 80 * 30,
            "k, not total hits"
        );
        assert_eq!(
            t.filtered_queries,
            4 * 40,
            "sorted-only searches are not filtered"
        );
        let mut st = LearnerState {
            challenger: s(&["a"]),
            streak: 5,
            ..Default::default()
        };
        let e = evaluate(&mut st, &ev, None, &costs(), 7 * 1000 + 999, &c);
        assert_eq!(e.candidate, s(&["a"]), "sort: never a candidate");
        assert!(e.regression_opens_per_day > 0.0);
        assert_eq!(e.outcome, Outcome::NoPayback, "{e:?}");
        // `sort:ts` is not charged to a key on `ts` itself.
        assert_eq!(regression_opens(&t, &s(&["a", "ts"]), 20), 0.0);
    }

    /// Opens are priced by the open wall time the window measured, not by
    /// scoring time or the fallback.
    #[test]
    fn ms_per_open_comes_from_the_evidence() {
        let c = cfg();
        let mut ev = NamespaceEvidence::default();
        let f = s(&["a"]);
        ev.observe_search(
            10,
            &c,
            &SearchObservation {
                fields: &f,
                opened: 4,
                open_ms: 2.0,
                ..Default::default()
            },
        );
        assert_eq!(ev.totals(999, &c).ms_per_open(), Some(0.5));
        assert_eq!(
            NamespaceEvidence::default().totals(999, &c).ms_per_open(),
            None
        );
    }

    /// Deltas merged bucket by bucket equal the same searches observed in
    /// one place (the flush / re-merge path), and old days are dropped.
    #[test]
    fn merging_deltas_equals_observing_in_one_place() {
        let c = cfg();
        let (mut one, mut a, mut b) =
            <(NamespaceEvidence, NamespaceEvidence, NamespaceEvidence)>::default();
        for d in 0..6 {
            for q in 0..10i64 {
                let f = if q % 3 == 0 {
                    s(&["x", "y"])
                } else {
                    s(&["y"])
                };
                one.observe(d * 1000 + q, &c, &f, 3, 1, 7);
                if q % 2 == 0 { &mut a } else { &mut b }.observe(d * 1000 + q, &c, &f, 3, 1, 7);
            }
        }
        let mut merged = NamespaceEvidence::default();
        merged.merge(&c, &a);
        merged.merge(&c, &b);
        assert_eq!(merged.days, one.days);
        assert_eq!(merged.totals(5999, &c), one.totals(5999, &c));
        // A day already outside the window is not resurrected.
        let mut stale = NamespaceEvidence::default();
        stale.observe(0, &c, &s(&["y"]), 1, 1, 1);
        merged.merge(&c, &stale);
        assert_eq!(merged.days, one.days);
    }

    /// Review blocker: any client field name is recorded within bounds
    /// (pairs and `sort:` too), and a hashed stand-in is never a key.
    #[test]
    fn over_long_field_names_are_hashed_and_never_candidates() {
        let c = cfg();
        let long = "x".repeat(5000);
        let mut ev = NamespaceEvidence::default();
        for d in 0..8 {
            for q in 0..40 {
                let f = vec![long.clone(), "nul\0name".to_string()];
                let sorts = vec![long.clone()];
                ev.observe_search(
                    d * 1000 + q,
                    &c,
                    &SearchObservation {
                        fields: &f,
                        sort_fields: &sorts,
                        opened: 12,
                        wasted: 10,
                        matched: 5,
                        k: 10,
                        ..Default::default()
                    },
                );
            }
        }
        let t = ev.totals(7999, &c);
        let longest = t
            .fields
            .keys()
            .chain(t.pairs.keys())
            .map(String::len)
            .max()
            .unwrap();
        assert!(
            longest <= 2 * MAX_FIELD_NAME_BYTES + 1 + SORT_PREFIX.len(),
            "{longest}"
        );
        assert!(t.fields.keys().all(|k| !k.contains('\0')));
        assert_eq!(t.fields.len(), 3, "{:?}", t.fields.keys());
        let mut st = LearnerState::default();
        let e = evaluate(&mut st, &ev, None, &costs(), 7999, &c);
        assert!(e.candidate.is_empty(), "{e:?}");
        assert_eq!(e.outcome, Outcome::NoEvidence);
    }

    #[test]
    fn learner_state_round_trips_as_json() {
        let c = cfg();
        let (mut ev, mut st, mut layout) = Default::default();
        drive(&mut ev, &mut st, &mut layout, 0, 5, &["a"], &c);
        assert!(st.last.is_some());
        let json = serde_json::to_string(&st).unwrap();
        let back: LearnerState = serde_json::from_str(&json).unwrap();
        assert_eq!(back, st);
        // Unknown/missing fields are tolerated (older or newer writers).
        let partial: LearnerState = serde_json::from_str(r#"{"streak":1,"x":2}"#).unwrap();
        assert_eq!(partial.streak, 1);
    }

    #[test]
    fn rewrite_wa_follows_the_model() {
        // 800 segments of S at T=10: 3 levels beyond L1 -> 2 + 2 x 5.5.
        let wa = levelled_rewrite_wa(800, 1, 10);
        assert!((wa - 13.0).abs() < 0.01, "{wa}");
        assert_eq!(levelled_rewrite_wa(1, 1, 4), 2.0);
    }
}
