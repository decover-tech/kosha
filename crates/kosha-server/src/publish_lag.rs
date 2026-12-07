//! Publication lag: how far a writer's published manifest trails what it
//! has acknowledged, the write backpressure that bounds it, and the
//! rare-path logs that make it visible.
//!
//! An acknowledged write is durable in the WAL; it reaches query pods (and,
//! with `KOSHA_WAL_MODE=local`, S3) only when a publication uploads its
//! segment and commits a manifest naming it. Nothing used to bound the gap.
//! In the 12-03 staging "publish wedge" an update workload produced about
//! 35 segments/s while one publication pass uploaded 3,028 segments one at
//! a time (26.4 min): every write was acknowledged, query pods stayed on a
//! manifest half an hour old, and no line was logged
//! (`evalruns/repro/publish-wedge/ANALYSIS.md`).
//!
//! `KOSHA_MAX_PUBLICATION_LAG_MS` (default 30 s, `0` disables) is the
//! bound. A write to a namespace is refused with the retryable 429 that
//! the unindexed-backlog cap already uses (#255) while either
//! - the oldest change this writer has not published is older than the
//!   bound, or
//! - the segments it has not uploaded yet would take longer than the bound
//!   to upload at the rate this namespace's uploads last achieved
//!   (measured, so it follows the deployment's S3 and segment sizes).
//!
//! The default follows the SDKs' per-attempt request timeout (30 s in the
//! TypeScript, Go and Rust clients, `clients/conformance/RETRY.md`): a
//! `flush()` waits for the namespace's whole backlog to publish, so a
//! backlog the writer projects to drain within one attempt's timeout is
//! one a client can still flush.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use kosha_core::NamespaceId;

/// Default `KOSHA_MAX_PUBLICATION_LAG_MS`. See the module docs.
pub(crate) const DEFAULT_MAX_PUBLICATION_LAG_MS: u64 = 30_000;

/// How often a [`ThrottledWarn`] may repeat (the manifest follower's error
/// WARN uses the same interval).
const WARN_EVERY: Duration = Duration::from_secs(10);

/// `KOSHA_MAX_PUBLICATION_LAG_MS`; `None` disables the backpressure.
pub(crate) fn max_lag_from_env() -> Option<Duration> {
    parse_max_lag(
        std::env::var("KOSHA_MAX_PUBLICATION_LAG_MS")
            .ok()
            .as_deref(),
    )
}

/// `0` disables; unparsable values fall back to the default rather than
/// silently disabling the bound.
fn parse_max_lag(raw: Option<&str>) -> Option<Duration> {
    let ms = match raw.map(str::trim) {
        None | Some("") => DEFAULT_MAX_PUBLICATION_LAG_MS,
        Some(v) => v.parse::<u64>().unwrap_or_else(|_| {
            eprintln!(
                "WARN: KOSHA_MAX_PUBLICATION_LAG_MS={v} not a number of milliseconds — using \
                 {DEFAULT_MAX_PUBLICATION_LAG_MS}"
            );
            DEFAULT_MAX_PUBLICATION_LAG_MS
        }),
    };
    (ms > 0).then(|| Duration::from_millis(ms))
}

/// Why a namespace's publication is too far behind to accept more writes.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Behind {
    /// The oldest unpublished change is this old.
    Age(Duration),
    /// This many segments are not uploaded yet, `seconds` of uploading at
    /// the namespace's measured rate.
    Drain { segments: usize, seconds: f64 },
}

impl std::fmt::Display for Behind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Age(age) => write!(
                f,
                "its oldest unpublished write is {:.1}s old",
                age.as_secs_f64()
            ),
            Self::Drain { segments, seconds } => write!(
                f,
                "{segments} segment(s) are not uploaded yet, ~{seconds:.1}s at its measured \
                 upload rate"
            ),
        }
    }
}

/// Whether a namespace at `age` (oldest unpublished change) with
/// `unsynced` segments not uploaded, uploading at `rate` segments/s, is
/// past `bound`.
pub(crate) fn over_limit(
    bound: Option<Duration>,
    age: Option<Duration>,
    unsynced: usize,
    rate: Option<f64>,
) -> Option<Behind> {
    let bound = bound?;
    if let Some(age) = age.filter(|age| *age > bound) {
        return Some(Behind::Age(age));
    }
    let seconds = projected_upload_secs(unsynced, rate)?;
    (seconds > bound.as_secs_f64()).then_some(Behind::Drain {
        segments: unsynced,
        seconds,
    })
}

/// Seconds to upload `segments` at `rate` segments/s; `None` without a
/// measured rate.
fn projected_upload_secs(segments: usize, rate: Option<f64>) -> Option<f64> {
    let rate = rate.filter(|r| r.is_finite() && *r > 0.0)?;
    Some(segments as f64 / rate)
}

/// Whether a publication pass starting with `pending` segments to upload
/// is worth a log line: it is projected to take longer than `bound`, or,
/// before any upload of the namespace was measured, it has more than one.
#[cfg_attr(not(feature = "s3"), allow(dead_code))]
pub(crate) fn large_backlog(pending: usize, rate: Option<f64>, bound: Duration) -> bool {
    match projected_upload_secs(pending, rate) {
        Some(seconds) => seconds > bound.as_secs_f64(),
        None => pending > 1,
    }
}

#[derive(Debug, Default)]
struct Entry {
    /// When this pod first saw the namespace's local manifest ahead of its
    /// last publication; `None` while caught up.
    since: Option<Instant>,
    /// Unsynced segments counted at a local manifest version.
    #[cfg_attr(not(feature = "s3"), allow(dead_code))]
    counted: Option<(u64, usize)>,
    /// Segments per second of the namespace's latest upload batch.
    rate: Option<f64>,
    /// Why the latest publication failed, while no later one committed.
    last_error: Option<PublicationFailure>,
    /// Why no publication of this namespace can ever succeed on this pod
    /// (a segment its manifest lists is gone from local disk before it was
    /// uploaded). Set once; goes with the namespace (`forget`).
    unpublishable: Option<String>,
}

/// A failed publication, as a refused write reports it: `public` names the
/// kind of failure without internal detail; `detail` is the error itself,
/// for the server log.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PublicationFailure {
    pub public: &'static str,
    pub detail: String,
}

impl PublicationFailure {
    pub(crate) fn of(error: &kosha_core::KoshaError) -> Self {
        use kosha_core::KoshaError;
        let public = match error {
            KoshaError::ManifestConflict { .. } => "a concurrent manifest commit conflicted",
            KoshaError::Fenced { .. } => "another writer holds the namespace's lease",
            KoshaError::ControlPlane(_) | KoshaError::ManifestCommitNotAttempted(_) => {
                "the control store could not be reached"
            }
            KoshaError::StorageUnavailable { .. } => "object storage was temporarily unavailable",
            _ => "uploading or preparing its segments failed",
        };
        Self {
            public,
            detail: error.to_string(),
        }
    }
}

/// The public reason of a namespace that can no longer publish
/// ([`PublicationLag::unpublishable`]).
pub(crate) const UNPUBLISHABLE: &str =
    "a segment it lists is missing from local disk before it was uploaded";

/// Per-namespace publication lag on a writer. One small entry per
/// namespace written, dropped with the namespace.
#[derive(Debug)]
pub(crate) struct PublicationLag {
    bound: Option<Duration>,
    entries: Mutex<HashMap<NamespaceId, Entry>>,
}

impl PublicationLag {
    pub(crate) fn new(bound: Option<Duration>) -> Self {
        Self {
            bound,
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn bound(&self) -> Option<Duration> {
        self.bound
    }

    /// The pass duration past which a publication logs a WARN: the lag
    /// bound, or its default when the backpressure is disabled.
    pub(crate) fn warn_after(&self) -> Duration {
        self.bound
            .unwrap_or(Duration::from_millis(DEFAULT_MAX_PUBLICATION_LAG_MS))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<NamespaceId, Entry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Record whether `ns`'s local manifest is ahead of its last
    /// publication (`behind`) at `now`; returns the age of its oldest
    /// unpublished change as far as this pod saw it.
    pub(crate) fn observe(&self, ns: &NamespaceId, behind: bool, now: Instant) -> Option<Duration> {
        let mut entries = self.lock();
        if !behind {
            if let Some(entry) = entries.get_mut(ns) {
                entry.since = None;
            }
            return None;
        }
        let since = *entries
            .entry(ns.clone())
            .or_default()
            .since
            .get_or_insert(now);
        Some(now.saturating_duration_since(since))
    }

    /// A publication of `ns` committed the manifest it snapshotted at
    /// `snapshot_at`. Whatever is still unpublished (`still_behind`) changed
    /// after that, so its age counts from then at the earliest.
    pub(crate) fn published(&self, ns: &NamespaceId, snapshot_at: Instant, still_behind: bool) {
        let mut entries = self.lock();
        let entry = entries.entry(ns.clone()).or_default();
        entry.since = still_behind.then(|| entry.since.map_or(snapshot_at, |s| s.max(snapshot_at)));
        entry.last_error = None;
    }

    /// `segments` segments of `ns` were uploaded in `elapsed`. The cached
    /// unsynced count is dropped: uploads lower it without moving the
    /// manifest version, and while writes are refused nothing else moves
    /// the version either, so a stale count would keep refusing them after
    /// the uploads caught up.
    #[cfg_attr(not(feature = "s3"), allow(dead_code))]
    pub(crate) fn record_upload(&self, ns: &NamespaceId, segments: usize, elapsed: Duration) {
        if segments == 0 {
            return;
        }
        let rate = segments as f64 / elapsed.as_secs_f64().max(1e-3);
        let mut entries = self.lock();
        let entry = entries.entry(ns.clone()).or_default();
        entry.rate = Some(rate);
        entry.counted = None;
    }

    /// Segments/s of `ns`'s latest upload batch, if any was measured.
    pub(crate) fn rate(&self, ns: &NamespaceId) -> Option<f64> {
        self.lock().get(ns).and_then(|e| e.rate)
    }

    /// Unsynced segments of `ns` at local manifest `version`, counted with
    /// `count` (outside this lock) only when the version moved since the
    /// last count.
    #[cfg_attr(not(feature = "s3"), allow(dead_code))]
    pub(crate) fn unsynced(
        &self,
        ns: &NamespaceId,
        version: u64,
        count: impl FnOnce() -> usize,
    ) -> usize {
        if let Some((counted, n)) = self.lock().get(ns).and_then(|e| e.counted) {
            if counted == version {
                return n;
            }
        }
        let n = count();
        self.lock().entry(ns.clone()).or_default().counted = Some((version, n));
        n
    }

    /// A publication of `ns` failed with `error`; kept until one commits.
    pub(crate) fn failed(&self, ns: &NamespaceId, error: &kosha_core::KoshaError) {
        self.lock().entry(ns.clone()).or_default().last_error = Some(PublicationFailure::of(error));
    }

    /// The failure of `ns`'s latest publication, if none committed since.
    pub(crate) fn last_error(&self, ns: &NamespaceId) -> Option<PublicationFailure> {
        self.lock().get(ns).and_then(|e| e.last_error.clone())
    }

    /// No publication of `ns` can succeed on this pod (`detail` says why).
    /// Returns whether this is news (the first time it was recorded).
    #[cfg_attr(not(feature = "s3"), allow(dead_code))]
    pub(crate) fn unpublishable(&self, ns: &NamespaceId, detail: &str) -> bool {
        let mut entries = self.lock();
        let entry = entries.entry(ns.clone()).or_default();
        entry.last_error = Some(PublicationFailure {
            public: UNPUBLISHABLE,
            detail: detail.to_string(),
        });
        if entry.unpublishable.is_some() {
            return false;
        }
        entry.unpublishable = Some(detail.to_string());
        true
    }

    /// Why no publication of `ns` can succeed on this pod, if that is so.
    pub(crate) fn unpublishable_reason(&self, ns: &NamespaceId) -> Option<String> {
        self.lock().get(ns).and_then(|e| e.unpublishable.clone())
    }

    pub(crate) fn forget(&self, ns: &NamespaceId) {
        self.lock().remove(ns);
    }
}

/// A WARN for an event that can happen on every request, logged at most
/// once per [`WARN_EVERY`] with how many it aggregated: strong reads a
/// query pod served without the writer's tail
/// (`diagnostics.consistency_fallback`), writes refused for publication
/// lag. A publication that stays behind is then visible in the logs, not
/// only in responses, at no per-request log cost.
#[derive(Debug)]
pub(crate) struct ThrottledWarn {
    what: &'static str,
    state: Mutex<(Option<Instant>, u64)>,
}

impl ThrottledWarn {
    /// `what` names the counted events, e.g. "writes refused".
    pub(crate) const fn new(what: &'static str) -> Self {
        Self {
            what,
            state: Mutex::new((None, 0)),
        }
    }

    /// Count one event; `latest` describes it and is only built when a
    /// line is due. Returns whether a line was logged.
    pub(crate) fn record(&self, now: Instant, latest: impl FnOnce() -> String) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.1 += 1;
        if state
            .0
            .is_some_and(|last| now.saturating_duration_since(last) < WARN_EVERY)
        {
            return false;
        }
        eprintln!(
            "WARN: {} {} since the last report; latest: {}",
            state.1,
            self.what,
            latest()
        );
        *state = (Some(now), 0);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ns(name: &str) -> NamespaceId {
        NamespaceId(name.into())
    }

    #[test]
    fn the_bound_parses_with_a_default_and_zero_disables_it() {
        assert_eq!(parse_max_lag(None), Some(Duration::from_secs(30)));
        assert_eq!(parse_max_lag(Some(" ")), Some(Duration::from_secs(30)));
        assert_eq!(
            parse_max_lag(Some("1500")),
            Some(Duration::from_millis(1500))
        );
        assert_eq!(parse_max_lag(Some("0")), None);
        assert_eq!(parse_max_lag(Some("soon")), Some(Duration::from_secs(30)));
    }

    #[test]
    fn a_namespace_is_over_the_bound_by_age_or_by_projected_upload_time() {
        let bound = Some(Duration::from_secs(30));
        assert_eq!(over_limit(bound, None, 0, None), None);
        assert_eq!(
            over_limit(None, Some(Duration::from_secs(600)), 9_999, Some(0.1)),
            None
        );
        assert_eq!(
            over_limit(bound, Some(Duration::from_secs(31)), 0, None),
            Some(Behind::Age(Duration::from_secs(31)))
        );
        assert_eq!(
            over_limit(bound, Some(Duration::from_secs(30)), 0, None),
            None
        );
        // 100 segments at 4/s is 25 s: under; 121 at 4/s is 30.25 s: over.
        assert_eq!(
            over_limit(bound, Some(Duration::ZERO), 100, Some(4.0)),
            None
        );
        assert_eq!(
            over_limit(bound, Some(Duration::ZERO), 121, Some(4.0)),
            Some(Behind::Drain {
                segments: 121,
                seconds: 30.25
            })
        );
        // No measured rate yet: only the age applies.
        assert_eq!(
            over_limit(bound, Some(Duration::ZERO), 1_000_000, None),
            None
        );
    }

    #[test]
    fn a_large_backlog_is_one_projected_past_the_bound() {
        let bound = Duration::from_secs(30);
        assert!(!large_backlog(1, None, bound));
        assert!(large_backlog(2, None, bound));
        assert!(!large_backlog(100, Some(4.0), bound));
        assert!(large_backlog(121, Some(4.0), bound));
    }

    #[test]
    fn age_counts_from_the_first_sighting_and_restarts_after_a_publication() {
        let lag = PublicationLag::new(Some(Duration::from_secs(30)));
        let a = ns("t/a");
        let t0 = Instant::now();
        assert_eq!(lag.observe(&a, false, t0), None);
        assert_eq!(lag.observe(&a, true, t0), Some(Duration::ZERO));
        let t1 = t0 + Duration::from_secs(5);
        assert_eq!(lag.observe(&a, true, t1), Some(Duration::from_secs(5)));
        // A publication of the snapshot taken at t1 leaves later changes:
        // their age counts from t1.
        lag.published(&a, t1, true);
        let t2 = t0 + Duration::from_secs(7);
        assert_eq!(lag.observe(&a, true, t2), Some(Duration::from_secs(2)));
        lag.failed(
            &a,
            &kosha_core::KoshaError::ControlPlane("connection refused".into()),
        );
        let failure = lag.last_error(&a).unwrap();
        assert_eq!(failure.public, "the control store could not be reached");
        assert!(failure.detail.contains("connection refused"));
        lag.published(&a, t2, false);
        assert_eq!(lag.last_error(&a), None, "a commit clears the failure");
        assert_eq!(lag.observe(&a, false, t2), None);
        assert_eq!(lag.observe(&a, true, t2), Some(Duration::ZERO));
    }

    #[test]
    fn the_unsynced_count_is_recomputed_only_when_the_version_moves() {
        let lag = PublicationLag::new(None);
        let a = ns("t/a");
        assert_eq!(lag.unsynced(&a, 3, || 7), 7);
        assert_eq!(lag.unsynced(&a, 3, || unreachable!("cached")), 7);
        assert_eq!(lag.unsynced(&a, 4, || 8), 8);
        lag.record_upload(&a, 10, Duration::from_secs(2));
        assert_eq!(lag.rate(&a), Some(5.0));
        assert_eq!(
            lag.unsynced(&a, 4, || 3),
            3,
            "an upload drops the cached count"
        );
        lag.record_upload(&a, 0, Duration::from_secs(2));
        assert_eq!(lag.rate(&a), Some(5.0), "an empty batch measures nothing");
        lag.forget(&a);
        assert_eq!(lag.rate(&a), None);
    }

    #[test]
    fn a_throttled_warn_is_aggregated() {
        let log = ThrottledWarn::new("events");
        let t0 = Instant::now();
        assert!(log.record(t0, || "first".into()));
        assert!(!log.record(t0 + Duration::from_secs(1), || unreachable!("not due")));
        assert!(!log.record(t0 + Duration::from_secs(9), || unreachable!("not due")));
        assert!(log.record(t0 + WARN_EVERY, || "later".into()));
    }
}
