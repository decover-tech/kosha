//! Query replicas following published manifests (#232).
//!
//! A query-role pod (`KOSHA_INGEST_HOST` set) serves searches from its own
//! in-memory manifests, which the ingest pod publishes to the control store.
//! A background refresher (`AppState::spawn_manifest_refresher`) polls every
//! namespace's stored version in one query every `KOSHA_MANIFEST_REFRESH_MS`
//! and installs the namespaces that advanced. This module is the
//! bookkeeping half: when each namespace was last known to be current, how
//! far behind it may be, and the control-plane error counters `/v1/stats`
//! reports.
//!
//! Staleness ("lag") of a namespace is the time since the last moment its
//! local manifest was confirmed to be at least the stored version. While
//! the control plane is unreachable nothing is confirmed, so lag grows and
//! the pod keeps serving its last-known-good manifest (DESIGN.md §17).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use kosha_core::NamespaceId;

/// Default refresher cadence (`KOSHA_MANIFEST_REFRESH_MS`).
pub const DEFAULT_REFRESH_MS: u64 = 500;

/// At most one control-plane warning per this window; the rest are counted.
const WARN_EVERY: Duration = Duration::from_secs(10);

/// Longest wait before the refresher tries again to install a namespace
/// whose install keeps failing ([`ManifestFollow::record_install_failure`]).
const INSTALL_RETRY_MAX: Duration = Duration::from_secs(30);

/// `KOSHA_MANIFEST_REFRESH_MS` (default 500; `0` disables the background
/// refresher, and query pods then check the control store before every
/// search, the pre-#232 behavior).
pub fn refresh_interval_from_env() -> Option<Duration> {
    parse_refresh_interval(std::env::var("KOSHA_MANIFEST_REFRESH_MS").ok().as_deref())
}

fn parse_refresh_interval(raw: Option<&str>) -> Option<Duration> {
    let ms = match raw.map(str::trim) {
        None | Some("") => DEFAULT_REFRESH_MS,
        Some(raw) => raw.parse().unwrap_or_else(|_| {
            eprintln!(
                "warn: KOSHA_MANIFEST_REFRESH_MS={raw:?} is not an integer; \
                 using {DEFAULT_REFRESH_MS}"
            );
            DEFAULT_REFRESH_MS
        }),
    };
    (ms > 0).then(|| Duration::from_millis(ms))
}

/// Parse the `max_staleness_seconds` request knob. `Ok(None)` when absent.
pub fn parse_max_staleness(value: Option<&serde_json::Value>) -> Result<Option<Duration>, String> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    let seconds = value
        .as_f64()
        .or_else(|| value.as_str().and_then(|s| s.trim().parse().ok()))
        .ok_or_else(|| "max_staleness_seconds must be a number".to_string())?;
    if !seconds.is_finite() || seconds < 0.0 {
        return Err("max_staleness_seconds must be a non-negative number".into());
    }
    Ok(Some(Duration::from_secs_f64(seconds.min(1e9))))
}

#[derive(Clone, Debug)]
pub struct FollowStatus {
    /// The stored version as of the last successful read.
    pub stored_version: u64,
    /// Wall clock of the last confirmation, for `/v1/stats`.
    pub last_refresh_at: SystemTime,
    /// Monotonic clock of the last confirmation, for lag.
    confirmed: Instant,
}

/// A refresher install that failed ([`ManifestFollow::record_install_failure`]).
struct InstallFailure {
    /// The newest stored version that failed to install.
    version: u64,
    /// Consecutive failed installs.
    failures: u32,
    /// When the next attempt is due, whatever the stored version.
    due: Instant,
    /// Whether this backoff window's one early attempt, at a stored
    /// version newer than `version`, has been spent: it has once an attempt
    /// failed before `due`, until an attempt at or after `due`.
    early_spent: bool,
}

pub struct ManifestFollow {
    /// Background refresher cadence; `None` when disabled.
    pub interval: Option<Duration>,
    namespaces: Mutex<HashMap<NamespaceId, FollowStatus>>,
    errors_total: AtomicU64,
    consecutive_errors: AtomicU64,
    last_error: Mutex<Option<(SystemTime, Instant, String)>>,
    last_poll_ok_at: Mutex<Option<SystemTime>>,
    warn: Mutex<(Option<Instant>, u64)>,
    /// Namespaces whose last install by the refresher failed: the stored
    /// version that failed, consecutive failures, and when the next attempt
    /// at that version is due.
    install_failures: Mutex<HashMap<NamespaceId, InstallFailure>>,
}

impl ManifestFollow {
    pub fn new(interval: Option<Duration>) -> Self {
        Self {
            interval,
            namespaces: Mutex::new(HashMap::new()),
            errors_total: AtomicU64::new(0),
            consecutive_errors: AtomicU64::new(0),
            last_error: Mutex::new(None),
            last_poll_ok_at: Mutex::new(None),
            warn: Mutex::new((None, 0)),
            install_failures: Mutex::new(HashMap::new()),
        }
    }

    /// Whether the refresher may try to install stored version `stored` of
    /// `ns` at `now`: once the backoff of a failed install is over, or
    /// before then once per backoff window for a stored version newer than
    /// the one that failed, since what failed (a deletion vector it could
    /// not read) may not be in it. Once only: a namespace that commits on
    /// every tick while each version still names the unreadable vector
    /// would otherwise retry on every tick.
    pub fn install_due(&self, ns: &NamespaceId, stored: u64, now: Instant) -> bool {
        self.install_failures
            .lock()
            .unwrap()
            .get(ns)
            .is_none_or(|failed| {
                now >= failed.due || (stored > failed.version && !failed.early_spent)
            })
    }

    /// The refresher could not install `ns` (a deletion vector it cannot
    /// read, a writer's rebase that aborts): back off before the next
    /// attempt, from twice the refresh interval doubling up to
    /// [`INSTALL_RETRY_MAX`], since every attempt re-reads the namespace's
    /// committed manifest and deletion vectors. Returns the consecutive
    /// failures and the wait. `version` is the stored version that failed:
    /// a newer one may be tried once before the wait is over
    /// ([`Self::install_due`]), and counts as one more consecutive failure
    /// (doubling the wait) if it fails too. So a run of failing versions
    /// costs at most two attempts per doubling window.
    pub fn record_install_failure(
        &self,
        ns: &NamespaceId,
        version: u64,
        now: Instant,
    ) -> (u32, Duration) {
        let base = self
            .interval
            .unwrap_or(Duration::from_millis(DEFAULT_REFRESH_MS));
        let mut failures = self.install_failures.lock().unwrap();
        let entry = failures.entry(ns.clone()).or_insert(InstallFailure {
            version,
            failures: 0,
            due: now,
            early_spent: false,
        });
        entry.early_spent = now < entry.due;
        entry.version = entry.version.max(version);
        entry.failures = entry.failures.saturating_add(1);
        let wait = base
            .saturating_mul(1u32 << entry.failures.min(16))
            .min(INSTALL_RETRY_MAX);
        entry.due = now + wait;
        (entry.failures, wait)
    }

    /// `ns` is installed (or gone): no backoff.
    pub fn forget_install_failure(&self, ns: &NamespaceId) {
        self.install_failures.lock().unwrap().remove(ns);
    }

    /// The namespace's local manifest was at least `stored_version` as of
    /// `observed_at` (the moment just before the version was read).
    pub fn confirm(&self, ns: &NamespaceId, stored_version: u64, observed_at: Instant) {
        let mut map = self.namespaces.lock().unwrap();
        let wall = SystemTime::now()
            .checked_sub(observed_at.elapsed())
            .unwrap_or_else(SystemTime::now);
        match map.get_mut(ns) {
            // A slower refresh that read earlier must not move it backwards.
            Some(status) if status.confirmed >= observed_at => {}
            Some(status) => {
                status.stored_version = status.stored_version.max(stored_version);
                status.confirmed = observed_at;
                status.last_refresh_at = wall;
            }
            None => {
                map.insert(
                    ns.clone(),
                    FollowStatus {
                        stored_version,
                        last_refresh_at: wall,
                        confirmed: observed_at,
                    },
                );
            }
        }
    }

    /// Record a newer stored version seen but not (yet) installed.
    pub fn note_stored_version(&self, ns: &NamespaceId, stored_version: u64) {
        if let Some(status) = self.namespaces.lock().unwrap().get_mut(ns) {
            status.stored_version = status.stored_version.max(stored_version);
        }
    }

    /// Stop following a namespace (deleted from the control store): the
    /// next search on it is a cold load.
    pub fn forget(&self, ns: &NamespaceId) {
        self.namespaces.lock().unwrap().remove(ns);
        self.forget_install_failure(ns);
    }

    /// Time since the namespace was last confirmed current; `None` if never.
    pub fn lag(&self, ns: &NamespaceId, now: Instant) -> Option<Duration> {
        self.namespaces
            .lock()
            .unwrap()
            .get(ns)
            .map(|status| now.saturating_duration_since(status.confirmed))
    }

    pub fn status(&self, ns: &NamespaceId) -> Option<FollowStatus> {
        self.namespaces.lock().unwrap().get(ns).cloned()
    }

    pub fn record_poll_ok(&self) {
        self.consecutive_errors.store(0, Ordering::Relaxed);
        *self.last_poll_ok_at.lock().unwrap() = Some(SystemTime::now());
    }

    /// Count a control-plane error and log it, rate-limited to one line per
    /// `WARN_EVERY` (with how many were suppressed since the last one).
    pub fn record_error(&self, context: &str, error: &dyn std::fmt::Display) {
        self.errors_total.fetch_add(1, Ordering::Relaxed);
        let consecutive = self.consecutive_errors.fetch_add(1, Ordering::Relaxed) + 1;
        let message = format!("{context}: {error}");
        *self.last_error.lock().unwrap() = Some((SystemTime::now(), Instant::now(), message));
        let mut warn = self.warn.lock().unwrap();
        let now = Instant::now();
        if warn
            .0
            .is_none_or(|last| now.duration_since(last) >= WARN_EVERY)
        {
            eprintln!(
                "warn: manifest refresh: {context}: {error} — serving last-known-good \
                 manifests ({consecutive} consecutive error(s), {} suppressed since last warning)",
                warn.1
            );
            *warn = (Some(now), 0);
        } else {
            warn.1 += 1;
        }
    }

    /// Whether a control-plane error happened within `window` of `now`: a
    /// search that would refresh synchronously serves last-known-good
    /// instead of queueing behind a control store that is timing out.
    pub fn failing_recently(&self, now: Instant, window: Duration) -> bool {
        self.consecutive_errors.load(Ordering::Relaxed) > 0
            && self
                .last_error
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|(_, at, _)| now.saturating_duration_since(*at) < window)
    }

    /// The pod-level block of `/v1/stats`.
    pub fn summary_json(&self, now: Instant) -> serde_json::Value {
        let max_lag = self
            .namespaces
            .lock()
            .unwrap()
            .values()
            .map(|status| {
                now.saturating_duration_since(status.confirmed)
                    .as_secs_f64()
            })
            .fold(0.0, f64::max);
        let last_error = self.last_error.lock().unwrap();
        serde_json::json!({
            "enabled": self.interval.is_some(),
            "interval_ms": self.interval.map(|d| d.as_millis() as u64),
            "control_plane_errors_total": self.errors_total.load(Ordering::Relaxed),
            "consecutive_errors": self.consecutive_errors.load(Ordering::Relaxed),
            "last_error": last_error.as_ref().map(|(_, _, m)| m.clone()),
            "last_error_at": last_error.as_ref().map(|(at, _, _)| unix_seconds(*at)),
            "last_poll_ok_at": self.last_poll_ok_at.lock().unwrap().map(unix_seconds),
            "max_manifest_lag_seconds": max_lag,
        })
    }
}

pub fn unix_seconds(at: SystemTime) -> f64 {
    at.duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refresh_interval_defaults_and_disables() {
        assert_eq!(
            parse_refresh_interval(None),
            Some(Duration::from_millis(500))
        );
        assert_eq!(
            parse_refresh_interval(Some("")),
            Some(Duration::from_millis(500))
        );
        assert_eq!(
            parse_refresh_interval(Some("250")),
            Some(Duration::from_millis(250))
        );
        assert_eq!(parse_refresh_interval(Some("0")), None);
        assert_eq!(
            parse_refresh_interval(Some("junk")),
            Some(Duration::from_millis(500))
        );
    }

    #[test]
    fn max_staleness_knob_parsing() {
        assert_eq!(parse_max_staleness(None), Ok(None));
        assert_eq!(
            parse_max_staleness(Some(&serde_json::Value::Null)),
            Ok(None)
        );
        assert_eq!(
            parse_max_staleness(Some(&serde_json::json!(0))),
            Ok(Some(Duration::ZERO))
        );
        assert_eq!(
            parse_max_staleness(Some(&serde_json::json!(1.5))),
            Ok(Some(Duration::from_millis(1500)))
        );
        assert_eq!(
            parse_max_staleness(Some(&serde_json::json!("2"))),
            Ok(Some(Duration::from_secs(2)))
        );
        assert!(parse_max_staleness(Some(&serde_json::json!(-1))).is_err());
        assert!(parse_max_staleness(Some(&serde_json::json!("x"))).is_err());
    }

    #[test]
    fn lag_grows_until_confirmed_and_never_moves_backwards() {
        let follow = ManifestFollow::new(Some(Duration::from_millis(500)));
        let ns = NamespaceId("ns".into());
        let t0 = Instant::now();
        assert_eq!(follow.lag(&ns, t0), None);
        follow.confirm(&ns, 3, t0);
        let later = t0 + Duration::from_secs(5);
        assert_eq!(follow.lag(&ns, later), Some(Duration::from_secs(5)));
        // An older observation (a slow concurrent refresh) is ignored.
        follow.confirm(&ns, 2, t0 - Duration::from_secs(1));
        assert_eq!(follow.lag(&ns, later), Some(Duration::from_secs(5)));
        assert_eq!(follow.status(&ns).unwrap().stored_version, 3);
        follow.confirm(&ns, 4, t0 + Duration::from_secs(4));
        assert_eq!(follow.lag(&ns, later), Some(Duration::from_secs(1)));
        follow.note_stored_version(&ns, 9);
        assert_eq!(follow.status(&ns).unwrap().stored_version, 9);
    }

    #[test]
    fn a_failing_install_backs_off_doubling_to_a_cap_until_it_succeeds() {
        let follow = ManifestFollow::new(Some(Duration::from_millis(500)));
        let ns = NamespaceId("t/a".into());
        let other = NamespaceId("t/b".into());
        let t0 = Instant::now();
        assert!(follow.install_due(&ns, 7, t0));
        let waits: Vec<u64> = (0..8)
            .map(|_| follow.record_install_failure(&ns, 7, t0).1.as_millis() as u64)
            .collect();
        assert_eq!(
            waits,
            [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 30_000]
        );
        assert!(!follow.install_due(&ns, 7, t0 + Duration::from_secs(29)));
        assert!(follow.install_due(&ns, 7, t0 + Duration::from_secs(30)));
        assert!(follow.install_due(&other, 7, t0), "per namespace");
        follow.forget_install_failure(&ns);
        assert!(follow.install_due(&ns, 7, t0));
        assert_eq!(follow.record_install_failure(&ns, 7, t0).0, 1, "reset");
        follow.forget(&ns);
        assert!(follow.install_due(&ns, 7, t0));
    }

    /// The backoff holds the version that failed, not the namespace: a
    /// newer stored version is tried at once, but only once per backoff
    /// window; if it fails too the backoff carries on, doubled.
    #[test]
    fn a_newer_stored_version_is_due_at_once_during_a_backoff() {
        let follow = ManifestFollow::new(Some(Duration::from_millis(500)));
        let ns = NamespaceId("t/a".into());
        let t0 = Instant::now();
        let (failures, wait) = follow.record_install_failure(&ns, 7, t0);
        assert_eq!((failures, wait), (1, Duration::from_secs(1)));
        let during = t0 + Duration::from_millis(500);
        assert!(!follow.install_due(&ns, 7, during));
        assert!(!follow.install_due(&ns, 6, during), "an older version");
        assert!(
            follow.install_due(&ns, 8, during),
            "the newer version waited"
        );
        let (failures, wait) = follow.record_install_failure(&ns, 8, during);
        assert_eq!((failures, wait), (2, Duration::from_secs(2)));
        assert!(!follow.install_due(&ns, 8, during));
        assert!(
            !follow.install_due(&ns, 9, during),
            "a second early attempt in one backoff window"
        );
        let due = during + wait;
        assert!(follow.install_due(&ns, 9, due), "the wait is over");
        follow.record_install_failure(&ns, 9, due);
        assert!(
            follow.install_due(&ns, 10, due),
            "a new window, a new early attempt"
        );
    }

    /// A namespace committing on every refresher tick whose every version
    /// still fails (each names a deletion vector that cannot be read):
    /// attempts stay at most two per doubling window, not one per tick.
    #[test]
    fn a_run_of_failing_versions_still_backs_off() {
        let tick = Duration::from_millis(500);
        let follow = ManifestFollow::new(Some(tick));
        let ns = NamespaceId("t/a".into());
        let t0 = Instant::now();
        let ticks = 240u32; // two minutes
        let mut attempts = 0;
        for i in 0..ticks {
            let now = t0 + tick * i;
            let stored = u64::from(i) + 1;
            if follow.install_due(&ns, stored, now) {
                attempts += 1;
                follow.record_install_failure(&ns, stored, now);
            }
        }
        // Windows 1, 2, 4, 8, 16 s, then 30 s: 5 + ceil((120 - 31) / 30) = 8
        // windows in two minutes, at most two attempts in each.
        assert!(attempts <= 16, "{attempts} attempts in {ticks} ticks");
        assert!(
            attempts >= 8,
            "{attempts}: a newer version still skips the wait"
        );
    }

    #[test]
    fn errors_are_counted_and_cleared_by_a_good_poll() {
        let follow = ManifestFollow::new(None);
        follow.record_error("poll", &"connection refused");
        follow.record_error("poll", &"connection refused");
        let now = Instant::now();
        assert!(follow.failing_recently(now, Duration::from_secs(1)));
        let summary = follow.summary_json(now);
        assert_eq!(summary["control_plane_errors_total"], 2);
        assert_eq!(summary["consecutive_errors"], 2);
        follow.record_poll_ok();
        assert!(!follow.failing_recently(now, Duration::from_secs(1)));
        assert_eq!(follow.summary_json(now)["consecutive_errors"], 0);
    }
}
