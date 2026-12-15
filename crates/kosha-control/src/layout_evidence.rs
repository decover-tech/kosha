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
//!   ([`LayoutEvidenceStore::add`]: one transaction, bounded statements);
//!   the evaluating pod rebuilds [`NamespaceEvidence`] from the window
//!   ([`evidence_from_rows`]). `day` is the learner day index
//!   (`unix ms / day length`), so a test can compress days. Rows older than
//!   the retention are pruned in bounded batches.
//! - **Learner state** (`kosha.layout_namespace_state.learner_state`): the
//!   per-namespace [`LearnerState`](kosha_core::layout_learner::LearnerState)
//!   as JSON (streak, challenger, applied score, last evaluation), so a
//!   restart or another indexer keeps the hysteresis.
//! - **Rewrite throttle** (`kosha.layout_rewrite_budget` and
//!   `layout_namespace_state.last_rewrite_at`): one cluster-wide token
//!   bucket and a per-namespace interval. A pass *reserves* bytes before it
//!   plans ([`LayoutEvidenceStore::reserve_rewrite`], atomic under the
//!   bucket's row lock) and settles after it ([`LayoutEvidenceStore::settle_rewrite`]:
//!   refund of what it did not use, interval stamp when it rewrote), so
//!   HPA-scaled indexers share one rate instead of multiplying it.
//!
//! Without Postgres (single-node dev, tests) [`MemLayoutEvidenceStore`]
//! implements the same contract in process.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use kosha_core::layout_learner::{DayBucket, FieldDay, LearnerConfig, NamespaceEvidence};

/// `kind` of a row: the namespace's per-day totals (`queries` = filtered
/// searches, `opens`/`open_ms` = opens of every recorded search).
pub const KIND_TOTAL: i16 = 0;
/// A field (or `sort:` pseudo-field) of the day.
pub const KIND_FIELD: i16 = 1;
/// A co-occurring field pair (`field` = the pair key, `queries` = count).
pub const KIND_PAIR: i16 = 2;
/// Freshly flushed bytes that entered compaction (`bytes`).
pub const KIND_INGEST: i16 = 3;

/// Rows one read returns at most: 31 days x 4 kinds' worth of a busy
/// namespace (49 rows/day per writer) several times over.
pub const MAX_READ_ROWS: usize = 20_000;
/// Rows per `INSERT ... unnest` statement of a flush.
pub const DEFAULT_BATCH_ROWS: usize = 500;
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

impl FilterStatRow {
    fn key(&self) -> (String, i64, i16, String) {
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
}

/// Rows of one namespace's window, and the first day it ever has a row.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct EvidenceRead {
    pub rows: Vec<FilterStatRow>,
    pub first_day: Option<i64>,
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
    /// absent). All or nothing: on `Err` nothing of `rows` is stored.
    fn add(&self, rows: &[FilterStatRow]) -> Result<(), String>;
    /// `namespace`'s rows with `day >= from_day` (at most
    /// [`MAX_READ_ROWS`]) and its first day.
    fn read(&self, namespace: &str, from_day: i64) -> Result<EvidenceRead, String>;
    /// Namespaces with evidence at `day >= from_day`, by name, at most `limit`.
    fn namespaces(&self, from_day: i64, limit: usize) -> Result<Vec<String>, String>;
    /// Delete evidence older than `before_day` (bounded per call) and
    /// learner states untouched for `state_idle`. Rows deleted.
    fn prune(&self, before_day: i64, state_idle: Duration) -> Result<u64, String>;
    /// The persisted learner state JSON of `namespace`.
    fn load_state(&self, namespace: &str) -> Result<Option<String>, String>;
    fn save_state(&self, namespace: &str, json: &str) -> Result<(), String>;
    /// Reserve up to `want` rewrite bytes for `namespace` from the
    /// cluster-wide bucket: 0 when `namespace` rewrote within the interval.
    fn reserve_rewrite(&self, namespace: &str, want: u64, t: &Throttle) -> Result<u64, String>;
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

fn sane(s: &str) -> bool {
    // Postgres TEXT cannot hold NUL; such a row would fail every flush.
    !s.contains('\0')
}

/// The deltas of `evidence` as rows of `namespace` (rows with a NUL in a
/// name are dropped: they could never be stored).
pub fn rows_from_evidence(namespace: &str, evidence: &NamespaceEvidence) -> Vec<FilterStatRow> {
    if !sane(namespace) {
        return Vec::new();
    }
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
        for (f, c) in b.fields.iter().filter(|(f, _)| sane(f)) {
            out.push(FilterStatRow {
                queries: c.queries,
                opens: c.opened,
                wasted_opens: c.wasted,
                docs_matched: c.matched,
                docs_total: c.total,
                ..row(b, KIND_FIELD, f)
            });
        }
        for (k, n) in b.pairs.iter().filter(|(k, _)| sane(k)) {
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

/// Sum rows with the same key and order them by key: one upsert statement
/// cannot touch a row twice, and every pod locks rows in the same order
/// (no deadlock between concurrent flushes).
pub fn coalesce(rows: &[FilterStatRow]) -> Vec<FilterStatRow> {
    let mut by_key: BTreeMap<(String, i64, i16, String), FilterStatRow> = BTreeMap::new();
    for r in rows.iter().filter(|r| sane(&r.namespace) && sane(&r.field)) {
        by_key
            .entry(r.key())
            .and_modify(|e| e.add(r))
            .or_insert_with(|| r.clone());
    }
    by_key.into_values().collect()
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
    rows: BTreeMap<(String, i64, i16, String), FilterStatRow>,
    states: HashMap<String, NsState>,
    /// (tokens, refilled at)
    budget: Option<(f64, Instant)>,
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

    /// Tests: the next `n` [`LayoutEvidenceStore::add`] calls fail (and
    /// store nothing), like a Postgres outage or a crash mid-transaction.
    pub fn fail_next_adds(&self, n: usize) {
        self.fail_adds.store(n, Ordering::SeqCst);
    }

    /// Tests: every stored row.
    pub fn all_rows(&self) -> Vec<FilterStatRow> {
        self.inner.lock().unwrap().rows.values().cloned().collect()
    }
}

impl LayoutEvidenceStore for MemLayoutEvidenceStore {
    fn kind(&self) -> &'static str {
        "memory"
    }

    fn add(&self, rows: &[FilterStatRow]) -> Result<(), String> {
        let mut n = self.fail_adds.load(Ordering::SeqCst);
        while n > 0 {
            match self
                .fail_adds
                .compare_exchange(n, n - 1, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return Err("injected failure".into()),
                Err(now) => n = now,
            }
        }
        let rows = coalesce(rows);
        let mut inner = self.inner.lock().unwrap();
        for r in rows {
            inner
                .rows
                .entry(r.key())
                .and_modify(|e| e.add(&r))
                .or_insert(r);
        }
        Ok(())
    }

    fn read(&self, namespace: &str, from_day: i64) -> Result<EvidenceRead, String> {
        let inner = self.inner.lock().unwrap();
        let range = (namespace.to_string(), i64::MIN, i16::MIN, String::new())
            ..(namespace.to_string(), i64::MAX, i16::MAX, String::new());
        let mut first_day = None;
        let mut rows = Vec::new();
        for (k, r) in inner.rows.range(range) {
            first_day = Some(first_day.map_or(k.1, |f: i64| f.min(k.1)));
            if k.1 >= from_day && rows.len() < MAX_READ_ROWS {
                rows.push(r.clone());
            }
        }
        Ok(EvidenceRead { rows, first_day })
    }

    fn namespaces(&self, from_day: i64, limit: usize) -> Result<Vec<String>, String> {
        let inner = self.inner.lock().unwrap();
        let mut out: Vec<String> = inner
            .rows
            .keys()
            .filter(|k| k.2 == KIND_TOTAL && k.1 >= from_day)
            .map(|k| k.0.clone())
            .collect();
        out.dedup();
        out.truncate(limit);
        Ok(out)
    }

    fn prune(&self, before_day: i64, state_idle: Duration) -> Result<u64, String> {
        let mut inner = self.inner.lock().unwrap();
        let before = inner.rows.len();
        inner.rows.retain(|k, _| k.1 >= before_day);
        let now = Instant::now();
        inner
            .states
            .retain(|_, s| s.updated.is_none_or(|u| now.duration_since(u) < state_idle));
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

    fn reserve_rewrite(&self, namespace: &str, want: u64, t: &Throttle) -> Result<u64, String> {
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
        let avail = refilled(tokens, now.saturating_duration_since(at), t).max(0.0);
        let grant = (want as f64).min(avail).floor();
        inner.budget = Some((avail - grant, now.max(at)));
        Ok(grant as u64)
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
        coalesce, EvidenceRead, FilterStatRow, LayoutEvidenceStore, RewriteSnapshot, Throttle,
        DEFAULT_BATCH_ROWS, KIND_TOTAL, MAX_READ_ROWS, PRUNE_BATCH_ROWS, PRUNE_MAX_BATCHES,
    };

    /// A flush (one transaction) and a read give up after these; a flush
    /// that times out rolls back and is retried by the caller.
    const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
    const READ_TIMEOUT: Duration = Duration::from_secs(5);

    fn i(v: u64) -> i64 {
        i64::try_from(v).unwrap_or(i64::MAX)
    }

    fn u(v: i64) -> u64 {
        u64::try_from(v).unwrap_or(0)
    }

    /// The learner's tables (migration 022) on the process's shared pool
    /// (`pg_pool`, general budget), like the billing ledger: a store of its
    /// own, not `PgStore`, so a flush never holds `AppState::controller`'s
    /// mutex.
    pub struct PgLayoutEvidenceStore {
        pg: Arc<crate::pg_pool::PgPools>,
        batch_rows: usize,
    }

    impl PgLayoutEvidenceStore {
        /// Assumes the tables exist: `PgStore::new` applies migration 022.
        pub fn new(database_url: &str) -> Result<Self, String> {
            Ok(Self {
                pg: crate::pg_pool::shared(database_url)?,
                batch_rows: DEFAULT_BATCH_ROWS,
            })
        }

        /// Rows per upsert statement (tests use a small one to span
        /// several statements in one flush).
        pub fn with_batch_rows(mut self, n: usize) -> Self {
            self.batch_rows = n.max(1);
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
    }

    const UPSERT: &str = "INSERT INTO kosha.namespace_filter_stats AS s \
         (namespace, day, kind, field, queries, opens, wasted_opens, docs_matched, \
          docs_total, open_ms, bytes, updated_at) \
         SELECT n, d, k, f, q, o, w, m, t, ms, b, now() \
         FROM unnest($1::text[], $2::int8[], $3::int2[], $4::text[], $5::int8[], $6::int8[], \
                     $7::int8[], $8::int8[], $9::int8[], $10::float8[], $11::int8[]) \
              AS u(n, d, k, f, q, o, w, m, t, ms, b) \
         ORDER BY n, d, k, f \
         ON CONFLICT (namespace, day, kind, field) DO UPDATE SET \
             queries = s.queries + EXCLUDED.queries, \
             opens = s.opens + EXCLUDED.opens, \
             wasted_opens = s.wasted_opens + EXCLUDED.wasted_opens, \
             docs_matched = s.docs_matched + EXCLUDED.docs_matched, \
             docs_total = s.docs_total + EXCLUDED.docs_total, \
             open_ms = s.open_ms + EXCLUDED.open_ms, \
             bytes = s.bytes + EXCLUDED.bytes, \
             updated_at = now()";

    type Row = (String, i64, i16, String, i64, i64, i64, i64, i64, f64, i64);

    impl LayoutEvidenceStore for PgLayoutEvidenceStore {
        fn kind(&self) -> &'static str {
            "postgres"
        }

        fn add(&self, rows: &[FilterStatRow]) -> Result<(), String> {
            let rows = coalesce(rows);
            if rows.is_empty() {
                return Ok(());
            }
            let batch = self.batch_rows;
            self.run(WRITE_TIMEOUT, "layout evidence flush", async {
                let mut tx = self.pg.pool.begin().await?;
                for chunk in rows.chunks(batch) {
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
                        .execute(&mut *tx)
                        .await?;
                }
                tx.commit().await
            })
        }

        fn read(&self, namespace: &str, from_day: i64) -> Result<EvidenceRead, String> {
            self.run(READ_TIMEOUT, "layout evidence read", async {
                let rows: Vec<Row> = sqlx::query_as(
                    "SELECT namespace, day, kind, field, queries, opens, wasted_opens, \
                            docs_matched, docs_total, open_ms, bytes \
                     FROM kosha.namespace_filter_stats \
                     WHERE namespace = $1 AND day >= $2 \
                     ORDER BY day, kind, field LIMIT $3",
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

        fn namespaces(&self, from_day: i64, limit: usize) -> Result<Vec<String>, String> {
            self.run(READ_TIMEOUT, "layout evidence namespaces", async {
                sqlx::query_scalar(
                    "SELECT DISTINCT namespace FROM kosha.namespace_filter_stats \
                     WHERE kind = $1 AND day >= $2 ORDER BY namespace LIMIT $3",
                )
                .bind(KIND_TOTAL)
                .bind(from_day)
                .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                .fetch_all(&self.pg.pool)
                .await
            })
        }

        fn prune(&self, before_day: i64, state_idle: Duration) -> Result<u64, String> {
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

        fn reserve_rewrite(&self, namespace: &str, want: u64, t: &Throttle) -> Result<u64, String> {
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
                let avail = avail.max(0.0);
                let grant = (want as f64).min(avail).floor();
                sqlx::query(
                    "UPDATE kosha.layout_rewrite_budget \
                     SET tokens = $1, refilled_at = GREATEST(refilled_at, now()) \
                     WHERE scope = 'global'",
                )
                .bind(avail - grant)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(grant as u64)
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
                    "SELECT namespace FROM kosha.layout_namespace_state \
                     WHERE last_rewrite_at > now() - make_interval(secs => $1) \
                     ORDER BY namespace LIMIT 10000",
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
        store.add(&rows_from_evidence("ns", &ev)).unwrap();
        store.add(&rows_from_evidence("ns", &ev)).unwrap();
        let mut twice = ev.clone();
        twice.merge(&c, &ev);
        let read = store.read("ns", 0).unwrap();
        assert_eq!(read.first_day, Some(0));
        assert_eq!(
            evidence_from_rows(&read, &c).totals(2999, &c),
            twice.totals(2999, &c)
        );
        assert_eq!(store.namespaces(0, 10).unwrap(), vec!["ns".to_string()]);
        assert_eq!(store.namespaces(3, 10).unwrap(), Vec::<String>::new());
    }

    #[test]
    fn a_failed_add_stores_nothing_and_names_with_nul_are_dropped() {
        let c = cfg();
        let store = MemLayoutEvidenceStore::new();
        let mut rows = rows_from_evidence("ns", &sample(&c));
        rows.push(FilterStatRow {
            namespace: "ns".into(),
            kind: KIND_FIELD,
            field: "bad\0name".into(),
            queries: 1,
            ..Default::default()
        });
        store.fail_next_adds(1);
        assert!(store.add(&rows).is_err());
        assert!(store.all_rows().is_empty());
        store.add(&rows).unwrap();
        assert!(store.all_rows().iter().all(|r| !r.field.contains('\0')));
    }

    #[test]
    fn retention_drops_old_days_and_keeps_first_day_honest() {
        let c = cfg();
        let store = MemLayoutEvidenceStore::new();
        store.add(&rows_from_evidence("ns", &sample(&c))).unwrap();
        assert!(store.prune(2, Duration::from_secs(3600)).unwrap() > 0);
        let read = store.read("ns", 0).unwrap();
        assert!(read.rows.iter().all(|r| r.day >= 2));
        assert_eq!(read.first_day, Some(2));
    }

    #[test]
    fn the_rewrite_bucket_is_shared_and_refunds() {
        let store = MemLayoutEvidenceStore::new();
        let t = Throttle {
            rate: 0.0,
            capacity: 1000.0,
            interval: Duration::from_secs(3600),
        };
        // Two "indexers" reserve from one bucket: never more than its capacity.
        assert_eq!(store.reserve_rewrite("a", 700, &t).unwrap(), 700);
        assert_eq!(store.reserve_rewrite("b", 700, &t).unwrap(), 300);
        assert_eq!(store.reserve_rewrite("c", 700, &t).unwrap(), 0);
        // `a` used 200 of 700: 500 back; `a` is now inside its interval.
        store.settle_rewrite("a", 700, 200, &t).unwrap();
        assert_eq!(
            store.rewrite_snapshot(&t).unwrap().recent,
            vec!["a".to_string()]
        );
        assert_eq!(store.reserve_rewrite("a", 100, &t).unwrap(), 0);
        assert_eq!(store.reserve_rewrite("c", 700, &t).unwrap(), 500);
    }
}
