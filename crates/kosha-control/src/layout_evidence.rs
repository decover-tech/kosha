//! G2/G3 phase C: the layout learner's shared state in the control store.
//!
//! In production query pods serve the searches the learner learns from and
//! indexer pods run the compaction that applies its keys, so the evidence
//! cannot stay in the memory of the pod that saw it. Three things live here
//! (migration `022_layout_learner.sql`):
//!
//! - **Evidence** (`kosha.namespace_filter_stats`, design §6.1): one row per
//!   `(namespace, day, kind, field)` with additive counters. Query pods
//!   flush their per-day deltas every few minutes with an additive upsert
//!   ([`LayoutEvidenceStore::add`]); the evaluating pod rebuilds
//!   [`NamespaceEvidence`] from the window ([`evidence_from_rows`]). `day`
//!   is the learner day index (`unix ms / day length`), so a test can
//!   compress days. Rows older than the retention are pruned in bounded
//!   batches.
//! - **Learner state** (`kosha.layout_namespace_state.learner_state`): the
//!   per-namespace [`LearnerState`](kosha_core::layout_learner::LearnerState)
//!   as JSON (streak, challenger, applied score, last evaluation), so a
//!   restart or another indexer keeps the hysteresis.
//! - **Rewrite throttle** (`kosha.layout_rewrite_budget` and
//!   `layout_namespace_state.last_rewrite_at`): one cluster-wide token
//!   bucket and a per-namespace interval. A pass *reserves* bytes before it
//!   plans ([`LayoutEvidenceStore::reserve_rewrite`], atomic under the
//!   bucket's row lock) and settles after it
//!   ([`LayoutEvidenceStore::settle_rewrite`]: refund of what it did not
//!   use, interval stamp when it rewrote), so HPA-scaled indexers share one
//!   rate instead of multiplying it.
//!
//! **Bounds** (review of af1f51a8): names longer than [`MAX_NAMESPACE_BYTES`] /
//! [`MAX_FIELD_BYTES`] or holding a NUL never reach the database (the
//! learner already hashes field names over 128 B); new field / pair rows of
//! one `(namespace, day)` are only inserted below [`STORE_MAX_FIELDS_PER_DAY`]
//! / [`STORE_MAX_PAIRS_PER_DAY`], and retention trims each recent day back to
//! the most-wasted [`MAX_FIELDS_PER_DAY`] / most-frequent
//! [`MAX_PAIRS_PER_DAY`]; a flush is a series of bounded transactions
//! ([`DEFAULT_TX_ROWS`]), and a row the database refuses is isolated and
//! dropped instead of failing the flush.
//!
//! Without Postgres (single-node dev, tests) [`MemLayoutEvidenceStore`]
//! implements the same contract in process.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use kosha_core::layout_learner::{
    DayBucket, FieldDay, LearnerConfig, NamespaceEvidence, MAX_FIELDS_PER_DAY, MAX_PAIRS_PER_DAY,
};

/// `kind` of a row: the namespace's per-day totals (`queries` = filtered
/// searches, `opens`/`open_ms` = opens of every recorded search).
pub const KIND_TOTAL: i16 = 0;
/// A field (or `sort:` pseudo-field) of the day.
pub const KIND_FIELD: i16 = 1;
/// A co-occurring field pair (`field` = the pair key, `queries` = count).
pub const KIND_PAIR: i16 = 2;
/// Freshly flushed bytes that entered compaction (`bytes`).
pub const KIND_INGEST: i16 = 3;

/// Longest namespace / field name a row may carry: with the PK's other
/// columns far below Postgres' ~2.7 KB btree entry limit.
pub const MAX_NAMESPACE_BYTES: usize = 1024;
pub const MAX_FIELD_BYTES: usize = 512;
/// New field / pair rows one `(namespace, day)` accepts in the store
/// (headroom over the learner's per-day caps so a strong late field can
/// still enter; retention trims back to the caps).
pub const STORE_MAX_FIELDS_PER_DAY: i64 = 2 * MAX_FIELDS_PER_DAY as i64;
pub const STORE_MAX_PAIRS_PER_DAY: i64 = 2 * MAX_PAIRS_PER_DAY as i64;
/// Rows one read returns at most, newest days first.
pub const MAX_READ_ROWS: usize = 20_000;
/// Rows per `INSERT ... unnest` statement of a flush.
pub const DEFAULT_BATCH_ROWS: usize = 500;
/// Rows per flush transaction: a backlog is written as several bounded
/// transactions, each atomic, rather than one that can outgrow its timeout.
pub const DEFAULT_TX_ROWS: usize = 5_000;
/// Rows deleted per retention statement, and statements per prune call.
const PRUNE_BATCH_ROWS: i64 = 5_000;
const PRUNE_MAX_BATCHES: usize = 20;

/// One row of `kosha.namespace_filter_stats`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FilterStatRow {
    pub namespace: String,
    pub day: i64,
    pub kind: i16,
    pub field: String,
    pub queries: u64,
    pub opens: u64,
    pub wasted_opens: u64,
    pub docs_matched: u64,
    pub docs_total: u64,
    pub open_ms: f64,
    pub bytes: u64,
}

type Key = (String, i64, i16, String);
/// A row's key with its trim rank (wasted opens, queries).
type Ranked = (Key, u64, u64);

impl FilterStatRow {
    fn key(&self) -> Key {
        (
            self.namespace.clone(),
            self.day,
            self.kind,
            self.field.clone(),
        )
    }

    fn add(&mut self, o: &FilterStatRow) {
        self.queries = self.queries.saturating_add(o.queries);
        self.opens = self.opens.saturating_add(o.opens);
        self.wasted_opens = self.wasted_opens.saturating_add(o.wasted_opens);
        self.docs_matched = self.docs_matched.saturating_add(o.docs_matched);
        self.docs_total = self.docs_total.saturating_add(o.docs_total);
        self.open_ms += o.open_ms;
        self.bytes = self.bytes.saturating_add(o.bytes);
    }

    /// Whether the row can be stored at all (bounded, NUL-free names).
    pub fn storable(&self) -> bool {
        self.namespace.len() <= MAX_NAMESPACE_BYTES
            && self.field.len() <= MAX_FIELD_BYTES
            && !self.namespace.contains('\0')
            && !self.field.contains('\0')
    }
}

/// Rows of one namespace's window, and the first day it ever has a row.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct EvidenceRead {
    pub rows: Vec<FilterStatRow>,
    pub first_day: Option<i64>,
}

/// What one [`LayoutEvidenceStore::add`] did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AddOutcome {
    /// Rows whose counters are now in the store.
    pub stored: usize,
    /// Rows not written because the store failed transiently (timeout,
    /// connection): the caller keeps them for the next flush.
    pub retry: Vec<FilterStatRow>,
    /// Rows the store can never take (unstorable names, a value the
    /// database refuses): dropped, never retried.
    pub dropped: usize,
    /// The transient error, when `retry` is not empty.
    pub error: Option<String>,
}

/// The cluster-wide rewrite throttle's parameters (the same on every pod:
/// from the environment).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Throttle {
    /// Bytes per second, cluster-wide.
    pub rate: f64,
    /// Bucket capacity in bytes.
    pub capacity: f64,
    /// At most one rewrite job per namespace per this interval.
    pub interval: Duration,
}

/// What a pod caches to decide "could a rewrite run" without a round trip
/// per namespace per scheduler tick.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RewriteSnapshot {
    pub tokens: f64,
    /// Namespaces that rewrote within the interval.
    pub recent: Vec<String>,
}

/// The learner's shared store (see the module documentation).
pub trait LayoutEvidenceStore: Send + Sync {
    /// `"postgres"` or `"memory"`.
    fn kind(&self) -> &'static str;
    /// Add every row's counters to the stored row of its key (inserted when
    /// absent and the day's cap allows). Written in bounded transactions,
    /// each atomic; see [`AddOutcome`] for what was not written.
    fn add(&self, rows: &[FilterStatRow]) -> AddOutcome;
    /// `namespace`'s rows with `day >= from_day`, newest days first (at
    /// most [`MAX_READ_ROWS`]), and its first day.
    fn read(&self, namespace: &str, from_day: i64) -> Result<EvidenceRead, String>;
    /// Namespaces with evidence at `day >= from_day` whose name sorts
    /// (bytewise) after `after`, in that order, at most `limit`: a caller
    /// pages through all of them across rounds.
    fn namespaces(&self, from_day: i64, after: &str, limit: usize) -> Result<Vec<String>, String>;
    /// Delete evidence older than `before_day` (bounded per call), trim
    /// days `>= trim_from_day` to the per-day caps (keeping the most
    /// wasted fields / most frequent pairs), and drop learner states
    /// untouched for `state_idle`. Rows deleted.
    fn prune(
        &self,
        before_day: i64,
        trim_from_day: i64,
        state_idle: Duration,
    ) -> Result<u64, String>;
    /// Delete every row and state of `namespace` and of every namespace
    /// under `namespace/` (shards, a tenant's namespaces): a deleted
    /// namespace's name, recreated, starts with no evidence or streak.
    fn forget(&self, namespace: &str) -> Result<u64, String>;
    /// The persisted learner state JSON of `namespace`.
    fn load_state(&self, namespace: &str) -> Result<Option<String>, String>;
    fn save_state(&self, namespace: &str, json: &str) -> Result<(), String>;
    /// Reserve rewrite bytes for `namespace` from the cluster-wide bucket:
    /// 0 when `namespace` rewrote within the interval or the bucket is
    /// empty or in debt; otherwise `min(want_max, tokens)` but at least
    /// `want_min` (the namespace's smallest job), which may leave the
    /// bucket in debt that later refills repay. So a namespace whose
    /// smallest job is larger than what others usually leave is not
    /// starved, and the long-run rate is unchanged.
    fn reserve_rewrite(
        &self,
        namespace: &str,
        want_min: u64,
        want_max: u64,
        t: &Throttle,
    ) -> Result<u64, String>;
    /// Settle a reservation: refund `granted - used`; stamp the namespace's
    /// interval when `used > 0`.
    fn settle_rewrite(
        &self,
        namespace: &str,
        granted: u64,
        used: u64,
        t: &Throttle,
    ) -> Result<(), String>;
    /// The bucket now (refilled, not taken) and the namespaces inside their
    /// interval.
    fn rewrite_snapshot(&self, t: &Throttle) -> Result<RewriteSnapshot, String>;
}

/// The grant of a reservation from `avail` tokens (see
/// [`LayoutEvidenceStore::reserve_rewrite`]) and the tokens left.
fn grant(avail: f64, want_min: u64, want_max: u64, t: &Throttle) -> (u64, f64) {
    if avail <= 0.0 || want_max == 0 {
        return (0, avail);
    }
    let min = want_min.min(want_max) as f64;
    let g = (want_max as f64).min(avail).max(min).floor();
    (g as u64, (avail - g).max(-t.capacity))
}

/// The deltas of `evidence` as rows of `namespace` (unstorable rows are
/// left out: they could never be written).
pub fn rows_from_evidence(namespace: &str, evidence: &NamespaceEvidence) -> Vec<FilterStatRow> {
    let row = |b: &DayBucket, kind: i16, field: &str| FilterStatRow {
        namespace: namespace.to_string(),
        day: b.day,
        kind,
        field: field.to_string(),
        ..Default::default()
    };
    let mut out = Vec::new();
    for b in &evidence.days {
        if b.filtered_queries > 0 || b.opened > 0 {
            out.push(FilterStatRow {
                queries: b.filtered_queries,
                opens: b.opened,
                open_ms: b.open_ms,
                ..row(b, KIND_TOTAL, "")
            });
        }
        for (f, c) in &b.fields {
            out.push(FilterStatRow {
                queries: c.queries,
                opens: c.opened,
                wasted_opens: c.wasted,
                docs_matched: c.matched,
                docs_total: c.total,
                ..row(b, KIND_FIELD, f)
            });
        }
        for (k, n) in &b.pairs {
            out.push(FilterStatRow {
                queries: *n,
                ..row(b, KIND_PAIR, k)
            });
        }
        if b.ingest_bytes > 0 {
            out.push(FilterStatRow {
                bytes: b.ingest_bytes,
                ..row(b, KIND_INGEST, "")
            });
        }
    }
    out.retain(FilterStatRow::storable);
    out
}

/// Rebuild the evidence of one namespace from its rows. Per day, fields
/// and pairs beyond the per-day caps keep the most significant (most
/// wasted opens, then most searches): several pods' unions may exceed what
/// one pod keeps.
pub fn evidence_from_rows(read: &EvidenceRead, cfg: &LearnerConfig) -> NamespaceEvidence {
    let mut days: BTreeMap<i64, Vec<&FilterStatRow>> = BTreeMap::new();
    for r in &read.rows {
        days.entry(r.day).or_default().push(r);
    }
    let mut ev = NamespaceEvidence::default();
    for (day, mut rows) in days {
        rows.sort_by(|a, b| {
            (
                a.kind,
                std::cmp::Reverse(a.wasted_opens),
                std::cmp::Reverse(a.queries),
            )
                .cmp(&(
                    b.kind,
                    std::cmp::Reverse(b.wasted_opens),
                    std::cmp::Reverse(b.queries),
                ))
                .then_with(|| a.field.cmp(&b.field))
        });
        let mut b = DayBucket {
            day,
            ..Default::default()
        };
        for r in rows {
            match r.kind {
                KIND_TOTAL => {
                    b.filtered_queries += r.queries;
                    b.opened += r.opens;
                    b.open_ms += r.open_ms;
                }
                KIND_FIELD => b.add_field(
                    &r.field,
                    &FieldDay {
                        queries: r.queries,
                        opened: r.opens,
                        wasted: r.wasted_opens,
                        matched: r.docs_matched,
                        total: r.docs_total,
                    },
                ),
                KIND_PAIR => b.add_pair(&r.field, r.queries),
                KIND_INGEST => b.ingest_bytes += r.bytes,
                _ => {}
            }
        }
        ev.add_bucket(cfg, &b);
    }
    if let Some(first) = read.first_day {
        ev.first_day = Some(ev.first_day.map_or(first, |f| f.min(first)));
    }
    ev
}

/// Group rows by namespace (deltas to put back into a pending map).
pub fn rows_by_namespace(rows: Vec<FilterStatRow>) -> BTreeMap<String, Vec<FilterStatRow>> {
    let mut out: BTreeMap<String, Vec<FilterStatRow>> = BTreeMap::new();
    for r in rows {
        out.entry(r.namespace.clone()).or_default().push(r);
    }
    out
}

/// Sum rows with the same key, drop unstorable ones and order the rest by
/// key bytewise: one upsert statement cannot touch a row twice, and every
/// pod locks rows in the same order (the SQL orders `COLLATE "C"`, the
/// same bytewise order), so concurrent flushes never deadlock. Returns the
/// rows and how many were unstorable.
pub fn coalesce(rows: &[FilterStatRow]) -> (Vec<FilterStatRow>, usize) {
    let mut by_key: BTreeMap<Key, FilterStatRow> = BTreeMap::new();
    let mut dropped = 0;
    for r in rows {
        if !r.storable() {
            dropped += 1;
            continue;
        }
        by_key
            .entry(r.key())
            .and_modify(|e| e.add(r))
            .or_insert_with(|| r.clone());
    }
    (by_key.into_values().collect(), dropped)
}

fn under(namespace: &str, prefix: &str) -> bool {
    namespace == prefix
        || (namespace.len() > prefix.len()
            && namespace.starts_with(prefix)
            && namespace.as_bytes()[prefix.len()] == b'/')
}

/// Refill arithmetic shared by both stores: tokens after `elapsed`.
fn refilled(tokens: f64, elapsed: Duration, t: &Throttle) -> f64 {
    (tokens + t.rate * elapsed.as_secs_f64()).min(t.capacity)
}

#[derive(Default)]
struct NsState {
    learner: Option<String>,
    last_rewrite: Option<Instant>,
    updated: Option<Instant>,
}

#[derive(Default)]
struct MemInner {
    rows: BTreeMap<Key, FilterStatRow>,
    states: HashMap<String, NsState>,
    /// (tokens, refilled at)
    budget: Option<(f64, Instant)>,
}

impl MemInner {
    fn day_count(&self, ns: &str, day: i64, kind: i16) -> i64 {
        let from = (ns.to_string(), day, kind, String::new());
        self.rows
            .range(from..)
            .take_while(|(k, _)| k.0 == ns && k.1 == day && k.2 == kind)
            .count() as i64
    }
}

/// In-process store: single-node dev and tests. Shared by every pod built
/// on the same instance.
#[derive(Default)]
pub struct MemLayoutEvidenceStore {
    inner: Mutex<MemInner>,
    fail_adds: AtomicUsize,
}

impl MemLayoutEvidenceStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Tests: the next `n` [`LayoutEvidenceStore::add`] calls fail
    /// transiently (store nothing, every row back as `retry`), like a
    /// Postgres outage or a crash mid-transaction.
    pub fn fail_next_adds(&self, n: usize) {
        self.fail_adds.store(n, Ordering::SeqCst);
    }

    /// Tests: every stored row.
    pub fn all_rows(&self) -> Vec<FilterStatRow> {
        self.inner.lock().unwrap().rows.values().cloned().collect()
    }

    fn take_failure(&self) -> bool {
        let mut n = self.fail_adds.load(Ordering::SeqCst);
        while n > 0 {
            match self
                .fail_adds
                .compare_exchange(n, n - 1, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return true,
                Err(now) => n = now,
            }
        }
        false
    }
}

impl LayoutEvidenceStore for MemLayoutEvidenceStore {
    fn kind(&self) -> &'static str {
        "memory"
    }

    fn add(&self, rows: &[FilterStatRow]) -> AddOutcome {
        let (rows, dropped) = coalesce(rows);
        if self.take_failure() {
            return AddOutcome {
                retry: rows,
                dropped,
                error: Some("injected failure".into()),
                ..Default::default()
            };
        }
        let mut inner = self.inner.lock().unwrap();
        let mut out = AddOutcome {
            dropped,
            ..Default::default()
        };
        for r in rows {
            let key = r.key();
            if let Some(e) = inner.rows.get_mut(&key) {
                e.add(&r);
                out.stored += 1;
                continue;
            }
            let cap = match r.kind {
                KIND_FIELD => STORE_MAX_FIELDS_PER_DAY,
                KIND_PAIR => STORE_MAX_PAIRS_PER_DAY,
                _ => i64::MAX,
            };
            if inner.day_count(&r.namespace, r.day, r.kind) >= cap {
                out.dropped += 1;
                continue;
            }
            inner.rows.insert(key, r);
            out.stored += 1;
        }
        out
    }

    fn read(&self, namespace: &str, from_day: i64) -> Result<EvidenceRead, String> {
        let inner = self.inner.lock().unwrap();
        let range = (namespace.to_string(), i64::MIN, i16::MIN, String::new())
            ..(namespace.to_string(), i64::MAX, i16::MAX, String::new());
        let mut first_day = None;
        let mut rows: Vec<FilterStatRow> = Vec::new();
        for (k, r) in inner.rows.range(range) {
            first_day = Some(first_day.map_or(k.1, |f: i64| f.min(k.1)));
            if k.1 >= from_day {
                rows.push(r.clone());
            }
        }
        rows.sort_by(|a, b| {
            (
                std::cmp::Reverse(a.day),
                a.kind,
                std::cmp::Reverse(a.wasted_opens),
            )
                .cmp(&(
                    std::cmp::Reverse(b.day),
                    b.kind,
                    std::cmp::Reverse(b.wasted_opens),
                ))
        });
        rows.truncate(MAX_READ_ROWS);
        Ok(EvidenceRead { rows, first_day })
    }

    fn namespaces(&self, from_day: i64, after: &str, limit: usize) -> Result<Vec<String>, String> {
        let inner = self.inner.lock().unwrap();
        let mut out: Vec<String> = inner
            .rows
            .keys()
            .filter(|k| k.2 == KIND_TOTAL && k.1 >= from_day && k.0.as_str() > after)
            .map(|k| k.0.clone())
            .collect();
        out.dedup();
        out.truncate(limit);
        Ok(out)
    }

    fn prune(
        &self,
        before_day: i64,
        trim_from_day: i64,
        state_idle: Duration,
    ) -> Result<u64, String> {
        let mut inner = self.inner.lock().unwrap();
        let before = inner.rows.len();
        inner.rows.retain(|k, _| k.1 >= before_day);
        // Trim recent days to the caps, keeping the strongest.
        let mut groups: BTreeMap<(String, i64, i16), Vec<Ranked>> = BTreeMap::new();
        for (k, r) in inner.rows.iter() {
            if k.1 >= trim_from_day && (k.2 == KIND_FIELD || k.2 == KIND_PAIR) {
                groups.entry((k.0.clone(), k.1, k.2)).or_default().push((
                    k.clone(),
                    r.wasted_opens,
                    r.queries,
                ));
            }
        }
        for ((_, _, kind), mut members) in groups {
            let cap = if kind == KIND_FIELD {
                MAX_FIELDS_PER_DAY
            } else {
                MAX_PAIRS_PER_DAY
            };
            members.sort_by(|a, b| (b.1, b.2).cmp(&(a.1, a.2)).then_with(|| a.0.cmp(&b.0)));
            for (k, _, _) in members.into_iter().skip(cap) {
                inner.rows.remove(&k);
            }
        }
        let now = Instant::now();
        inner
            .states
            .retain(|_, s| s.updated.is_none_or(|u| now.duration_since(u) < state_idle));
        Ok((before - inner.rows.len()) as u64)
    }

    fn forget(&self, namespace: &str) -> Result<u64, String> {
        let mut inner = self.inner.lock().unwrap();
        let before = inner.rows.len();
        inner.rows.retain(|k, _| !under(&k.0, namespace));
        inner.states.retain(|k, _| !under(k, namespace));
        Ok((before - inner.rows.len()) as u64)
    }

    fn load_state(&self, namespace: &str) -> Result<Option<String>, String> {
        let inner = self.inner.lock().unwrap();
        Ok(inner.states.get(namespace).and_then(|s| s.learner.clone()))
    }

    fn save_state(&self, namespace: &str, json: &str) -> Result<(), String> {
        let mut inner = self.inner.lock().unwrap();
        let s = inner.states.entry(namespace.to_string()).or_default();
        s.learner = Some(json.to_string());
        s.updated = Some(Instant::now());
        Ok(())
    }

    fn reserve_rewrite(
        &self,
        namespace: &str,
        want_min: u64,
        want_max: u64,
        t: &Throttle,
    ) -> Result<u64, String> {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        if inner
            .states
            .get(namespace)
            .and_then(|s| s.last_rewrite)
            .is_some_and(|at| now.duration_since(at) < t.interval)
        {
            return Ok(0);
        }
        let (tokens, at) = inner.budget.unwrap_or((t.capacity, now));
        let avail = refilled(tokens, now.saturating_duration_since(at), t);
        let (g, left) = grant(avail, want_min, want_max, t);
        inner.budget = Some((left, now.max(at)));
        Ok(g)
    }

    fn settle_rewrite(
        &self,
        namespace: &str,
        granted: u64,
        used: u64,
        t: &Throttle,
    ) -> Result<(), String> {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        let refund = granted.saturating_sub(used) as f64;
        if refund > 0.0 {
            if let Some((tokens, _)) = inner.budget.as_mut() {
                *tokens = (*tokens + refund).min(t.capacity);
            }
        }
        if used > 0 {
            let s = inner.states.entry(namespace.to_string()).or_default();
            s.last_rewrite = Some(now);
            s.updated = Some(now);
        }
        Ok(())
    }

    fn rewrite_snapshot(&self, t: &Throttle) -> Result<RewriteSnapshot, String> {
        let now = Instant::now();
        let inner = self.inner.lock().unwrap();
        let tokens = inner.budget.map_or(t.capacity, |(tokens, at)| {
            refilled(tokens, now.saturating_duration_since(at), t)
        });
        let mut recent: Vec<String> = inner
            .states
            .iter()
            .filter(|(_, s)| {
                s.last_rewrite
                    .is_some_and(|at| now.duration_since(at) < t.interval)
            })
            .map(|(k, _)| k.clone())
            .collect();
        recent.sort();
        Ok(RewriteSnapshot { tokens, recent })
    }
}

#[cfg(feature = "postgres")]
pub use pg::PgLayoutEvidenceStore;

#[cfg(feature = "postgres")]
mod pg {
    use std::sync::Arc;
    use std::time::Duration;

    use super::{
        coalesce, grant, AddOutcome, EvidenceRead, FilterStatRow, LayoutEvidenceStore,
        RewriteSnapshot, Throttle, DEFAULT_BATCH_ROWS, DEFAULT_TX_ROWS, KIND_FIELD, KIND_PAIR,
        KIND_TOTAL, MAX_FIELDS_PER_DAY, MAX_PAIRS_PER_DAY, MAX_READ_ROWS, PRUNE_BATCH_ROWS,
        PRUNE_MAX_BATCHES, STORE_MAX_FIELDS_PER_DAY, STORE_MAX_PAIRS_PER_DAY,
    };

    /// One flush transaction and one read give up after these; a
    /// transaction that times out rolls back and its rows are retried.
    const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
    const READ_TIMEOUT: Duration = Duration::from_secs(5);

    fn i(v: u64) -> i64 {
        i64::try_from(v).unwrap_or(i64::MAX)
    }

    fn u(v: i64) -> u64 {
        u64::try_from(v).unwrap_or(0)
    }

    /// A failure the same rows would hit again (bad data, a limit, a
    /// constraint) as opposed to a transient one (timeout, connection,
    /// resources, serialization, deadlock).
    fn is_permanent(e: &sqlx::Error) -> bool {
        let Some(db) = e.as_database_error() else {
            return false;
        };
        let code = db.code().map(|c| c.to_string()).unwrap_or_default();
        // 08 connection, 40 rollback (deadlock / serialization), 53
        // resources, 57 operator intervention, 58 system: transient.
        !["08", "40", "53", "57", "58"]
            .iter()
            .any(|class| code.starts_with(class))
    }

    enum TxError {
        Permanent(String),
        Transient(String),
    }

    /// The learner's tables (migration 022) on the process's shared pool
    /// (`pg_pool`, general budget), like the billing ledger: a store of its
    /// own, not `PgStore`, so a flush never holds `AppState::controller`'s
    /// mutex.
    pub struct PgLayoutEvidenceStore {
        pg: Arc<crate::pg_pool::PgPools>,
        batch_rows: usize,
        tx_rows: usize,
    }

    impl PgLayoutEvidenceStore {
        /// Assumes the tables exist: `PgStore::new` applies migration 022.
        pub fn new(database_url: &str) -> Result<Self, String> {
            Ok(Self {
                pg: crate::pg_pool::shared(database_url)?,
                batch_rows: DEFAULT_BATCH_ROWS,
                tx_rows: DEFAULT_TX_ROWS,
            })
        }

        /// Rows per upsert statement and per transaction (tests use small
        /// ones to span several of each).
        pub fn with_batch_rows(mut self, statement: usize, transaction: usize) -> Self {
            self.batch_rows = statement.max(1);
            self.tx_rows = transaction.max(self.batch_rows);
            self
        }

        fn run<T>(
            &self,
            timeout: Duration,
            what: &str,
            f: impl std::future::Future<Output = Result<T, sqlx::Error>>,
        ) -> Result<T, String> {
            // The timer is built inside the runtime (it needs its reactor).
            match self
                .pg
                .rt
                .block_on(async { tokio::time::timeout(timeout, f).await })
            {
                Ok(Ok(v)) => Ok(v),
                Ok(Err(e)) => Err(format!("{what}: {e}")),
                Err(_) => Err(format!("{what}: timed out after {timeout:?}")),
            }
        }

        /// One transaction of `rows` (already coalesced and ordered).
        fn write_tx(&self, rows: &[FilterStatRow]) -> Result<(), TxError> {
            let batch = self.batch_rows;
            let result = self.pg.rt.block_on(async {
                tokio::time::timeout(WRITE_TIMEOUT, async {
                    let mut tx = self.pg.pool.begin().await?;
                    for chunk in rows.chunks(batch) {
                        upsert(chunk).execute(&mut *tx).await?;
                    }
                    tx.commit().await
                })
                .await
            });
            match result {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) if is_permanent(&e) => {
                    Err(TxError::Permanent(format!("layout evidence flush: {e}")))
                }
                Ok(Err(e)) => Err(TxError::Transient(format!("layout evidence flush: {e}"))),
                Err(_) => Err(TxError::Transient(format!(
                    "layout evidence flush: timed out after {WRITE_TIMEOUT:?}"
                ))),
            }
        }

        /// Write `rows`; on a permanent failure split them until the
        /// refused rows are alone, and drop those. On a transient failure
        /// every row of `rows` not stored yet goes to `out.retry` and the
        /// error is returned (the caller stops).
        fn write_isolating(
            &self,
            rows: &[FilterStatRow],
            out: &mut AddOutcome,
        ) -> Result<(), String> {
            match self.write_tx(rows) {
                Ok(()) => {
                    out.stored += rows.len();
                    Ok(())
                }
                Err(TxError::Transient(e)) => {
                    out.retry.extend_from_slice(rows);
                    Err(e)
                }
                Err(TxError::Permanent(e)) if rows.len() == 1 => {
                    eprintln!("WARN: layout evidence: dropped a row the database refuses ({e})");
                    out.dropped += 1;
                    Ok(())
                }
                Err(TxError::Permanent(_)) => {
                    let (a, b) = rows.split_at(rows.len() / 2);
                    if let Err(e) = self.write_isolating(a, out) {
                        out.retry.extend_from_slice(b);
                        return Err(e);
                    }
                    self.write_isolating(b, out)
                }
            }
        }
    }

    const UPSERT: &str = "INSERT INTO kosha.namespace_filter_stats AS s \
         (namespace, day, kind, field, queries, opens, wasted_opens, docs_matched, \
          docs_total, open_ms, bytes, updated_at) \
         SELECT n, d, k, f, q, o, w, m, t, ms, b, now() \
         FROM unnest($1::text[], $2::int8[], $3::int2[], $4::text[], $5::int8[], $6::int8[], \
                     $7::int8[], $8::int8[], $9::int8[], $10::float8[], $11::int8[]) \
              AS u(n, d, k, f, q, o, w, m, t, ms, b) \
         WHERE u.k NOT IN ($14, $15) \
            OR EXISTS (SELECT 1 FROM kosha.namespace_filter_stats e \
                       WHERE e.namespace = u.n AND e.day = u.d AND e.kind = u.k AND e.field = u.f) \
            OR (SELECT count(*) FROM kosha.namespace_filter_stats e \
                WHERE e.namespace = u.n AND e.day = u.d AND e.kind = u.k) \
               < CASE WHEN u.k = $14 THEN $12 ELSE $13 END \
         ORDER BY n COLLATE \"C\", d, k, f COLLATE \"C\" \
         ON CONFLICT (namespace, day, kind, field) DO UPDATE SET \
             queries = s.queries + EXCLUDED.queries, \
             opens = s.opens + EXCLUDED.opens, \
             wasted_opens = s.wasted_opens + EXCLUDED.wasted_opens, \
             docs_matched = s.docs_matched + EXCLUDED.docs_matched, \
             docs_total = s.docs_total + EXCLUDED.docs_total, \
             open_ms = s.open_ms + EXCLUDED.open_ms, \
             bytes = s.bytes + EXCLUDED.bytes, \
             updated_at = now()";

    fn upsert(
        chunk: &[FilterStatRow],
    ) -> sqlx::query::Query<'static, sqlx::Postgres, sqlx::postgres::PgArguments> {
        sqlx::query(UPSERT)
            .bind(
                chunk
                    .iter()
                    .map(|r| r.namespace.clone())
                    .collect::<Vec<_>>(),
            )
            .bind(chunk.iter().map(|r| r.day).collect::<Vec<_>>())
            .bind(chunk.iter().map(|r| r.kind).collect::<Vec<_>>())
            .bind(chunk.iter().map(|r| r.field.clone()).collect::<Vec<_>>())
            .bind(chunk.iter().map(|r| i(r.queries)).collect::<Vec<_>>())
            .bind(chunk.iter().map(|r| i(r.opens)).collect::<Vec<_>>())
            .bind(chunk.iter().map(|r| i(r.wasted_opens)).collect::<Vec<_>>())
            .bind(chunk.iter().map(|r| i(r.docs_matched)).collect::<Vec<_>>())
            .bind(chunk.iter().map(|r| i(r.docs_total)).collect::<Vec<_>>())
            .bind(chunk.iter().map(|r| r.open_ms).collect::<Vec<_>>())
            .bind(chunk.iter().map(|r| i(r.bytes)).collect::<Vec<_>>())
            .bind(STORE_MAX_FIELDS_PER_DAY)
            .bind(STORE_MAX_PAIRS_PER_DAY)
            .bind(KIND_FIELD)
            .bind(KIND_PAIR)
    }

    type Row = (String, i64, i16, String, i64, i64, i64, i64, i64, f64, i64);

    impl LayoutEvidenceStore for PgLayoutEvidenceStore {
        fn kind(&self) -> &'static str {
            "postgres"
        }

        fn add(&self, rows: &[FilterStatRow]) -> AddOutcome {
            let (rows, dropped) = coalesce(rows);
            let mut out = AddOutcome {
                dropped,
                ..Default::default()
            };
            let chunks: Vec<&[FilterStatRow]> = rows.chunks(self.tx_rows).collect();
            for (n, tx) in chunks.iter().enumerate() {
                if let Err(e) = self.write_isolating(tx, &mut out) {
                    for later in &chunks[n + 1..] {
                        out.retry.extend_from_slice(later);
                    }
                    out.error = Some(e);
                    break;
                }
            }
            out
        }

        fn read(&self, namespace: &str, from_day: i64) -> Result<EvidenceRead, String> {
            self.run(READ_TIMEOUT, "layout evidence read", async {
                let rows: Vec<Row> = sqlx::query_as(
                    "SELECT namespace, day, kind, field, queries, opens, wasted_opens, \
                            docs_matched, docs_total, open_ms, bytes \
                     FROM kosha.namespace_filter_stats \
                     WHERE namespace = $1 AND day >= $2 \
                     ORDER BY day DESC, kind, wasted_opens DESC, queries DESC LIMIT $3",
                )
                .bind(namespace)
                .bind(from_day)
                .bind(MAX_READ_ROWS as i64)
                .fetch_all(&self.pg.pool)
                .await?;
                let first_day: Option<i64> = sqlx::query_scalar(
                    "SELECT min(day) FROM kosha.namespace_filter_stats WHERE namespace = $1",
                )
                .bind(namespace)
                .fetch_one(&self.pg.pool)
                .await?;
                Ok(EvidenceRead {
                    rows: rows
                        .into_iter()
                        .map(|(n, d, k, f, q, o, w, m, t, ms, b)| FilterStatRow {
                            namespace: n,
                            day: d,
                            kind: k,
                            field: f,
                            queries: u(q),
                            opens: u(o),
                            wasted_opens: u(w),
                            docs_matched: u(m),
                            docs_total: u(t),
                            open_ms: ms,
                            bytes: u(b),
                        })
                        .collect(),
                    first_day,
                })
            })
        }

        fn namespaces(
            &self,
            from_day: i64,
            after: &str,
            limit: usize,
        ) -> Result<Vec<String>, String> {
            self.run(READ_TIMEOUT, "layout evidence namespaces", async {
                sqlx::query_scalar(
                    "SELECT DISTINCT namespace COLLATE \"C\" AS namespace \
                     FROM kosha.namespace_filter_stats \
                     WHERE kind = $1 AND day >= $2 AND namespace COLLATE \"C\" > $3 \
                     ORDER BY 1 LIMIT $4",
                )
                .bind(KIND_TOTAL)
                .bind(from_day)
                .bind(after)
                .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                .fetch_all(&self.pg.pool)
                .await
            })
        }

        fn prune(
            &self,
            before_day: i64,
            trim_from_day: i64,
            state_idle: Duration,
        ) -> Result<u64, String> {
            let mut deleted = 0u64;
            for _ in 0..PRUNE_MAX_BATCHES {
                let n = self.run(WRITE_TIMEOUT, "layout evidence retention", async {
                    Ok(sqlx::query(
                        "DELETE FROM kosha.namespace_filter_stats WHERE ctid = ANY(ARRAY( \
                             SELECT ctid FROM kosha.namespace_filter_stats \
                             WHERE kind IN (0, 1, 2, 3) AND day < $1 LIMIT $2))",
                    )
                    .bind(before_day)
                    .bind(PRUNE_BATCH_ROWS)
                    .execute(&self.pg.pool)
                    .await?
                    .rows_affected())
                })?;
                deleted += n;
                if n < PRUNE_BATCH_ROWS as u64 {
                    break;
                }
            }
            // Recent days back to the per-day caps, strongest kept.
            deleted += self.run(WRITE_TIMEOUT, "layout evidence trim", async {
                Ok(sqlx::query(
                    "DELETE FROM kosha.namespace_filter_stats WHERE ctid IN ( \
                         SELECT ctid FROM ( \
                             SELECT ctid, kind, row_number() OVER ( \
                                 PARTITION BY namespace, day, kind \
                                 ORDER BY wasted_opens DESC, queries DESC, field COLLATE \"C\" \
                             ) AS rn \
                             FROM kosha.namespace_filter_stats \
                             WHERE kind IN ($2, $3) AND day >= $1 \
                         ) ranked \
                         WHERE (kind = $2 AND rn > $4) OR (kind = $3 AND rn > $5))",
                )
                .bind(trim_from_day)
                .bind(KIND_FIELD)
                .bind(KIND_PAIR)
                .bind(MAX_FIELDS_PER_DAY as i64)
                .bind(MAX_PAIRS_PER_DAY as i64)
                .execute(&self.pg.pool)
                .await?
                .rows_affected())
            })?;
            self.run(WRITE_TIMEOUT, "layout state retention", async {
                sqlx::query(
                    "DELETE FROM kosha.layout_namespace_state \
                     WHERE updated_at < now() - make_interval(secs => $1)",
                )
                .bind(state_idle.as_secs_f64())
                .execute(&self.pg.pool)
                .await
            })?;
            Ok(deleted)
        }

        fn forget(&self, namespace: &str) -> Result<u64, String> {
            self.run(WRITE_TIMEOUT, "layout evidence forget", async {
                let mut tx = self.pg.pool.begin().await?;
                let n = sqlx::query(
                    "DELETE FROM kosha.namespace_filter_stats \
                     WHERE namespace = $1 OR left(namespace, length($1) + 1) = $1 || '/'",
                )
                .bind(namespace)
                .execute(&mut *tx)
                .await?
                .rows_affected();
                sqlx::query(
                    "DELETE FROM kosha.layout_namespace_state \
                     WHERE namespace = $1 OR left(namespace, length($1) + 1) = $1 || '/'",
                )
                .bind(namespace)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(n)
            })
        }

        fn load_state(&self, namespace: &str) -> Result<Option<String>, String> {
            self.run(READ_TIMEOUT, "layout learner state read", async {
                let row: Option<(Option<String>,)> = sqlx::query_as(
                    "SELECT learner_state FROM kosha.layout_namespace_state WHERE namespace = $1",
                )
                .bind(namespace)
                .fetch_optional(&self.pg.pool)
                .await?;
                Ok(row.and_then(|(s,)| s))
            })
        }

        fn save_state(&self, namespace: &str, json: &str) -> Result<(), String> {
            self.run(WRITE_TIMEOUT, "layout learner state write", async {
                sqlx::query(
                    "INSERT INTO kosha.layout_namespace_state (namespace, learner_state, updated_at) \
                     VALUES ($1, $2, now()) \
                     ON CONFLICT (namespace) DO UPDATE SET \
                         learner_state = EXCLUDED.learner_state, updated_at = now()",
                )
                .bind(namespace)
                .bind(json)
                .execute(&self.pg.pool)
                .await
                .map(|_| ())
            })
        }

        fn reserve_rewrite(
            &self,
            namespace: &str,
            want_min: u64,
            want_max: u64,
            t: &Throttle,
        ) -> Result<u64, String> {
            self.run(WRITE_TIMEOUT, "layout rewrite reserve", async {
                let mut tx = self.pg.pool.begin().await?;
                let recent: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM kosha.layout_namespace_state \
                     WHERE namespace = $1 AND last_rewrite_at > now() - make_interval(secs => $2))",
                )
                .bind(namespace)
                .bind(t.interval.as_secs_f64())
                .fetch_one(&mut *tx)
                .await?;
                if recent {
                    tx.commit().await?;
                    return Ok(0);
                }
                sqlx::query(
                    "INSERT INTO kosha.layout_rewrite_budget (scope, tokens, refilled_at) \
                     VALUES ('global', $1, now()) ON CONFLICT (scope) DO NOTHING",
                )
                .bind(t.capacity)
                .execute(&mut *tx)
                .await?;
                // The row lock serializes every pod's reservation.
                let avail: f64 = sqlx::query_scalar(
                    "SELECT LEAST($1, tokens + $2 * GREATEST(0, \
                         EXTRACT(EPOCH FROM (now() - refilled_at)))::float8)::float8 \
                     FROM kosha.layout_rewrite_budget WHERE scope = 'global' FOR UPDATE",
                )
                .bind(t.capacity)
                .bind(t.rate)
                .fetch_one(&mut *tx)
                .await?;
                let (g, left) = grant(avail, want_min, want_max, t);
                sqlx::query(
                    "UPDATE kosha.layout_rewrite_budget \
                     SET tokens = $1, refilled_at = GREATEST(refilled_at, now()) \
                     WHERE scope = 'global'",
                )
                .bind(left)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(g)
            })
        }

        fn settle_rewrite(
            &self,
            namespace: &str,
            granted: u64,
            used: u64,
            t: &Throttle,
        ) -> Result<(), String> {
            let refund = granted.saturating_sub(used) as f64;
            self.run(WRITE_TIMEOUT, "layout rewrite settle", async {
                if refund > 0.0 {
                    sqlx::query(
                        "UPDATE kosha.layout_rewrite_budget \
                         SET tokens = LEAST($1, tokens + $2) WHERE scope = 'global'",
                    )
                    .bind(t.capacity)
                    .bind(refund)
                    .execute(&self.pg.pool)
                    .await?;
                }
                if used > 0 {
                    sqlx::query(
                        "INSERT INTO kosha.layout_namespace_state \
                             (namespace, last_rewrite_at, updated_at) VALUES ($1, now(), now()) \
                         ON CONFLICT (namespace) DO UPDATE SET \
                             last_rewrite_at = now(), updated_at = now()",
                    )
                    .bind(namespace)
                    .execute(&self.pg.pool)
                    .await?;
                }
                Ok(())
            })
        }

        fn rewrite_snapshot(&self, t: &Throttle) -> Result<RewriteSnapshot, String> {
            self.run(READ_TIMEOUT, "layout rewrite snapshot", async {
                let tokens: Option<f64> = sqlx::query_scalar(
                    "SELECT LEAST($1, tokens + $2 * GREATEST(0, \
                         EXTRACT(EPOCH FROM (now() - refilled_at)))::float8)::float8 \
                     FROM kosha.layout_rewrite_budget WHERE scope = 'global'",
                )
                .bind(t.capacity)
                .bind(t.rate)
                .fetch_optional(&self.pg.pool)
                .await?;
                let recent: Vec<String> = sqlx::query_scalar(
                    "SELECT namespace COLLATE \"C\" AS namespace FROM kosha.layout_namespace_state \
                     WHERE last_rewrite_at > now() - make_interval(secs => $1) \
                     ORDER BY 1 LIMIT 10000",
                )
                .bind(t.interval.as_secs_f64())
                .fetch_all(&self.pg.pool)
                .await?;
                Ok(RewriteSnapshot {
                    tokens: tokens.unwrap_or(t.capacity),
                    recent,
                })
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kosha_core::layout_learner::SearchObservation;

    fn cfg() -> LearnerConfig {
        LearnerConfig {
            day_ms: 1000,
            score_window_days: 4,
            min_evidence_days: 3,
            ..Default::default()
        }
    }

    fn sample(c: &LearnerConfig) -> NamespaceEvidence {
        let mut ev = NamespaceEvidence::default();
        let (a, ab, ts) = (
            vec!["a".to_string()],
            vec!["a".to_string(), "b".to_string()],
            vec!["ts".to_string()],
        );
        for d in 0..3i64 {
            for q in 0..5i64 {
                let fields = if q % 2 == 0 { &a } else { &ab };
                ev.observe_search(
                    d * 1000 + q,
                    c,
                    &SearchObservation {
                        fields,
                        sort_fields: if q == 4 { &ts } else { &[] },
                        opened: 3,
                        wasted: 1,
                        matched: 9,
                        total: 100,
                        k: 10,
                        open_ms: 1.5,
                    },
                );
            }
            ev.record_ingest(d * 1000 + 7, c, 4096);
        }
        ev
    }

    fn throttle(rate: f64, capacity: f64) -> Throttle {
        Throttle {
            rate,
            capacity,
            interval: Duration::from_secs(3600),
        }
    }

    #[test]
    fn rows_round_trip_to_the_same_evidence() {
        let c = cfg();
        let ev = sample(&c);
        let rows = rows_from_evidence("ns", &ev);
        assert!(rows.iter().any(|r| r.kind == KIND_PAIR));
        assert!(rows
            .iter()
            .any(|r| r.kind == KIND_INGEST && r.bytes == 4096));
        let back = evidence_from_rows(
            &EvidenceRead {
                rows,
                first_day: Some(0),
            },
            &c,
        );
        assert_eq!(back.days, ev.days);
        assert_eq!(back.first_day, ev.first_day);
    }

    #[test]
    fn additive_upserts_from_two_pods_sum() {
        let c = cfg();
        let store = MemLayoutEvidenceStore::new();
        let ev = sample(&c);
        let rows = rows_from_evidence("ns", &ev);
        assert_eq!(store.add(&rows).stored, rows.len());
        store.add(&rows);
        let mut twice = ev.clone();
        twice.merge(&c, &ev);
        let read = store.read("ns", 0).unwrap();
        assert_eq!(read.first_day, Some(0));
        assert_eq!(
            evidence_from_rows(&read, &c).totals(2999, &c),
            twice.totals(2999, &c)
        );
        assert_eq!(store.namespaces(0, "", 10).unwrap(), vec!["ns".to_string()]);
        assert!(store.namespaces(3, "", 10).unwrap().is_empty());
    }

    /// Review blocker: rows a database could not index are never sent; a
    /// transient failure hands every row back.
    #[test]
    fn unstorable_rows_are_dropped_and_a_failed_add_returns_every_row() {
        let c = cfg();
        let store = MemLayoutEvidenceStore::new();
        let mut rows = rows_from_evidence("ns", &sample(&c));
        let good = rows.len();
        for field in ["bad\0name".to_string(), "y".repeat(MAX_FIELD_BYTES + 1)] {
            rows.push(FilterStatRow {
                namespace: "ns".into(),
                kind: KIND_FIELD,
                field,
                queries: 1,
                ..Default::default()
            });
        }
        store.fail_next_adds(1);
        let failed = store.add(&rows);
        assert_eq!(
            (failed.stored, failed.retry.len(), failed.dropped),
            (0, good, 2)
        );
        assert!(failed.error.is_some());
        assert!(store.all_rows().is_empty());
        let ok = store.add(&rows);
        assert_eq!((ok.stored, ok.dropped), (good, 2));
        assert!(store.all_rows().iter().all(FilterStatRow::storable));
    }

    /// Review (a): many flushes of ever-new field names cannot grow one
    /// day past the store caps, retention trims to the strongest, and a
    /// read returns the newest days first when it has to cut.
    #[test]
    fn a_day_is_capped_in_the_store_and_trimmed_to_the_strongest() {
        let store = MemLayoutEvidenceStore::new();
        for flush in 0..40u64 {
            let rows: Vec<FilterStatRow> = (0..16u64)
                .map(|f| FilterStatRow {
                    namespace: "ns".into(),
                    day: 5,
                    kind: KIND_FIELD,
                    field: format!("f{flush}-{f}"),
                    queries: 1,
                    wasted_opens: flush * 16 + f,
                    ..Default::default()
                })
                .collect();
            store.add(&rows);
        }
        let fields = |s: &MemLayoutEvidenceStore| {
            s.all_rows()
                .into_iter()
                .filter(|r| r.kind == KIND_FIELD)
                .collect::<Vec<_>>()
        };
        assert_eq!(fields(&store).len() as i64, STORE_MAX_FIELDS_PER_DAY);
        store.prune(0, 5, Duration::from_secs(3600)).unwrap();
        let kept = fields(&store);
        assert_eq!(kept.len(), MAX_FIELDS_PER_DAY);
        let min_kept = kept.iter().map(|r| r.wasted_opens).min().unwrap();
        assert_eq!(min_kept, 16, "the 16 most wasted of the 32 admitted");
        // A strong field arriving after the trim gets in.
        store.add(&[FilterStatRow {
            namespace: "ns".into(),
            day: 5,
            kind: KIND_FIELD,
            field: "late".into(),
            wasted_opens: 1_000_000,
            ..Default::default()
        }]);
        assert!(fields(&store).iter().any(|r| r.field == "late"));
        let read = store.read("ns", 0).unwrap();
        assert!(read.rows.windows(2).all(|w| w[0].day >= w[1].day));
    }

    /// Review (c): a deleted namespace (and its shards / a tenant's
    /// namespaces) leaves no evidence or learner state behind.
    #[test]
    fn forget_removes_a_namespace_and_everything_under_it() {
        let c = cfg();
        let store = MemLayoutEvidenceStore::new();
        for ns in ["t/a", "t/a/_shard-0001", "t/ab", "u/a"] {
            store.add(&rows_from_evidence(ns, &sample(&c)));
            store.save_state(ns, "{}").unwrap();
        }
        assert!(store.forget("t/a").unwrap() > 0);
        assert_eq!(store.namespaces(0, "", 10).unwrap(), vec!["t/ab", "u/a"]);
        assert!(store.load_state("t/a").unwrap().is_none());
        assert!(store.load_state("t/a/_shard-0001").unwrap().is_none());
        assert!(store.load_state("t/ab").unwrap().is_some());
        store.forget("t").unwrap();
        assert_eq!(store.namespaces(0, "", 10).unwrap(), vec!["u/a"]);
    }

    #[test]
    fn namespaces_page_through_every_name() {
        let c = cfg();
        let store = MemLayoutEvidenceStore::new();
        for i in 0..7 {
            store.add(&rows_from_evidence(&format!("n{i}"), &sample(&c)));
        }
        let mut seen = Vec::new();
        let mut after = String::new();
        loop {
            let page = store.namespaces(0, &after, 3).unwrap();
            if page.is_empty() {
                break;
            }
            after = page.last().unwrap().clone();
            seen.extend(page);
        }
        assert_eq!(seen.len(), 7);
    }

    #[test]
    fn retention_drops_old_days_and_keeps_first_day_honest() {
        let c = cfg();
        let store = MemLayoutEvidenceStore::new();
        store.add(&rows_from_evidence("ns", &sample(&c)));
        assert!(store.prune(2, 2, Duration::from_secs(3600)).unwrap() > 0);
        let read = store.read("ns", 0).unwrap();
        assert!(read.rows.iter().all(|r| r.day >= 2));
        assert_eq!(read.first_day, Some(2));
    }

    #[test]
    fn the_rewrite_bucket_is_shared_and_refunds() {
        let store = MemLayoutEvidenceStore::new();
        let t = throttle(0.0, 1000.0);
        // Two "indexers" reserve from one bucket: never more than its capacity.
        assert_eq!(store.reserve_rewrite("a", 0, 700, &t).unwrap(), 700);
        assert_eq!(store.reserve_rewrite("b", 0, 700, &t).unwrap(), 300);
        assert_eq!(store.reserve_rewrite("c", 0, 700, &t).unwrap(), 0);
        // `a` used 200 of 700: 500 back; `a` is now inside its interval.
        store.settle_rewrite("a", 700, 200, &t).unwrap();
        assert_eq!(
            store.rewrite_snapshot(&t).unwrap().recent,
            vec!["a".to_string()]
        );
        assert_eq!(store.reserve_rewrite("a", 0, 100, &t).unwrap(), 0);
        assert_eq!(store.reserve_rewrite("c", 0, 700, &t).unwrap(), 500);
    }

    /// Review nit: a namespace whose smallest job exceeds what others
    /// leave in the bucket still gets it (the bucket goes into debt), and
    /// nobody gets anything until refills repay the debt.
    #[test]
    fn a_large_job_is_not_starved_and_debt_is_repaid() {
        let store = MemLayoutEvidenceStore::new();
        let t = throttle(0.0, 1000.0);
        assert_eq!(store.reserve_rewrite("small", 0, 900, &t).unwrap(), 900);
        // 100 left, smallest job 600: granted, bucket at -500.
        assert_eq!(store.reserve_rewrite("big", 600, 800, &t).unwrap(), 600);
        assert_eq!(store.reserve_rewrite("small2", 0, 10, &t).unwrap(), 0);
        assert!(store.rewrite_snapshot(&t).unwrap().tokens < 0.0);
        // Refunds repay first.
        store.settle_rewrite("small", 900, 0, &t).unwrap();
        assert_eq!(store.reserve_rewrite("small2", 0, 1000, &t).unwrap(), 400);
    }
}
