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
//!    costs mean no change (fail safe).

use std::collections::{BTreeMap, VecDeque};

use serde::Serialize;

use crate::{KeySource, LayoutConfig};

/// Fields kept per day bucket (the learner only needs the top two).
pub const MAX_FIELDS_PER_DAY: usize = 16;
/// Field pairs kept per day bucket.
pub const MAX_PAIRS_PER_DAY: usize = 32;
/// Fields of one search that pairs are counted among (a search filtering
/// on more is rare; its first four by name still count).
pub const MAX_PAIR_FIELDS_PER_SEARCH: usize = 4;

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

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct FieldDay {
    pub queries: u64,
    pub opened: u64,
    pub wasted: u64,
    /// Documents those searches matched (`total_hits`).
    pub matched: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct DayBucket {
    pub day: i64,
    pub filtered_queries: u64,
    pub fields: BTreeMap<String, FieldDay>,
    pub pairs: BTreeMap<String, u64>,
    pub dropped: u64,
}

fn pair_key(a: &str, b: &str) -> String {
    if a <= b {
        format!("{a}\u{1f}{b}")
    } else {
        format!("{b}\u{1f}{a}")
    }
}

/// The day buckets of one namespace.
#[derive(Debug, Clone, Default, Serialize)]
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
        if fields.is_empty() {
            return;
        }
        let day = now_ms.div_euclid(cfg.day_ms.max(1));
        self.first_day.get_or_insert(day);
        if self.days.back().is_none_or(|b| b.day != day) {
            self.days.push_back(DayBucket {
                day,
                ..Default::default()
            });
        }
        let keep = cfg.score_window_days.max(cfg.min_evidence_days).max(1) as i64;
        while self.days.front().is_some_and(|b| b.day <= day - keep) {
            self.days.pop_front();
        }
        let bucket = self.days.back_mut().expect("pushed");
        bucket.filtered_queries += 1;
        for f in fields {
            let full = bucket.fields.len() >= MAX_FIELDS_PER_DAY;
            match bucket.fields.get_mut(f) {
                Some(c) => {
                    c.queries += 1;
                    c.opened += opened;
                    c.wasted += wasted;
                    c.matched += matched;
                }
                None if full => bucket.dropped += 1,
                None => {
                    bucket.fields.insert(
                        f.clone(),
                        FieldDay {
                            queries: 1,
                            opened,
                            wasted,
                            matched,
                        },
                    );
                }
            }
        }
        let n = fields.len().min(MAX_PAIR_FIELDS_PER_SEARCH);
        for i in 0..n {
            for j in i + 1..n {
                let k = pair_key(&fields[i], &fields[j]);
                let full = bucket.pairs.len() >= MAX_PAIRS_PER_DAY;
                match bucket.pairs.get_mut(&k) {
                    Some(c) => *c += 1,
                    None if full => bucket.dropped += 1,
                    None => {
                        bucket.pairs.insert(k, 1);
                    }
                }
            }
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
            for (f, c) in &b.fields {
                let e = t.fields.entry(f.clone()).or_default();
                e.queries += c.queries;
                e.opened += c.opened;
                e.wasted += c.wasted;
                e.matched += c.matched;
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
}

impl WindowTotals {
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
    /// Wall ms one opened segment costs a search (EWMA, query side).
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
        .filter(|(f, _)| !key.contains(f))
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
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
#[derive(Debug, Clone, PartialEq, Serialize)]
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
}

/// Per-namespace learner memory between evaluations.
#[derive(Debug, Clone, Default, Serialize)]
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
    let mut ranked: Vec<(&String, &FieldDay)> =
        totals.fields.iter().filter(|(_, c)| c.wasted > 0).collect();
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
    let (Some(open_ms), Some(ms_per_byte)) = (costs.open_ms, costs.rewrite_ms_per_byte) else {
        eval.outcome = Outcome::NoCost;
        return done(state, eval);
    };
    let saving = eval.predicted_opens_saved_per_day * open_ms;
    let cost = costs.namespace_bytes as f64 * costs.rewrite_wa.max(1.0) * ms_per_byte;
    eval.predicted_saving_ms_per_day = Some(saving);
    eval.rewrite_cost_ms = Some(cost);
    if saving <= 0.0 || saving * (cfg.payback_days as f64) < cost {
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

    #[test]
    fn rewrite_wa_follows_the_model() {
        // 800 segments of S at T=10: 3 levels beyond L1 -> 2 + 2 x 5.5.
        let wa = levelled_rewrite_wa(800, 1, 10);
        assert!((wa - 13.0).abs() < 0.01, "{wa}");
        assert_eq!(levelled_rewrite_wa(1, 1, 4), 2.0);
    }
}
