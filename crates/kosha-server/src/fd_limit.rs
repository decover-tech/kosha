//! File-descriptor (`RLIMIT_NOFILE`) startup tuning and `EMFILE`/`ENFILE` detection (#982).
//!
//! Bulk vector ingestion and concurrent segment flush/search open many segment
//! files at once. On platforms whose default soft limit is small (macOS defaults
//! to 256), `kosha-server` raises its soft `RLIMIT_NOFILE` toward `TARGET_NOFILE`
//! (bounded by the hard limit) at startup using safe `rustix` wrappers and warns
//! when the effective limit stays below `MIN_RECOMMENDED_NOFILE`.

/// Desired soft file-descriptor limit when the hard limit permits it.
pub(crate) const TARGET_NOFILE: u64 = 65_536;

/// Secondary fallback when macOS rejects `TARGET_NOFILE` with `EINVAL` because
/// `kern.maxfilesperproc` / `OPEN_MAX` is lower than `TARGET_NOFILE` while
/// `rlim_max` reports `RLIM_INFINITY`.
#[cfg(unix)]
const DARWIN_FALLBACK_NOFILE: u64 = 10_240;

/// Warn on startup if the effective soft FD limit stays below this floor.
pub(crate) const MIN_RECOMMENDED_NOFILE: u64 = 4_096;

/// Compute the target soft limit to request via `setrlimit`, or `None` when
/// the current soft limit is already unlimited or at least the bounded target.
pub(crate) fn compute_nofile_target(current: Option<u64>, maximum: Option<u64>) -> Option<u64> {
    let cur = current?;
    let bounded = maximum.map_or(TARGET_NOFILE, |hard| TARGET_NOFILE.min(hard));
    (cur < bounded).then_some(bounded)
}

/// Returns `true` when an effective soft limit is low enough to risk `EMFILE`.
pub(crate) fn is_low_nofile_limit(effective_soft: Option<u64>) -> bool {
    effective_soft.is_some_and(|cur| cur < MIN_RECOMMENDED_NOFILE)
}

/// Raise `RLIMIT_NOFILE` soft limit toward [`TARGET_NOFILE`] on Unix platforms.
/// Returns `(info_line, optional_warning_line)` so `main` can print both cleanly.
#[cfg(unix)]
pub(crate) fn raise_nofile_limit() -> (String, Option<String>) {
    use rustix::io::Errno;
    use rustix::process::{getrlimit, setrlimit, Resource, Rlimit};

    let initial = getrlimit(Resource::Nofile);
    let mut raised_from: Option<u64> = None;

    if let Some(target) = compute_nofile_target(initial.current, initial.maximum) {
        let mut req = Rlimit {
            current: Some(target),
            maximum: initial.maximum,
        };
        match setrlimit(Resource::Nofile, req) {
            Ok(()) => raised_from = initial.current,
            Err(Errno::INVAL) if target > DARWIN_FALLBACK_NOFILE => {
                // macOS commonly reports `maximum = RLIM_INFINITY` while
                // rejecting values above `OPEN_MAX` / `kern.maxfilesperproc`.
                let fallback = initial
                    .maximum
                    .map_or(DARWIN_FALLBACK_NOFILE, |h| DARWIN_FALLBACK_NOFILE.min(h));
                if initial.current.is_some_and(|cur| cur < fallback) {
                    req.current = Some(fallback);
                    if setrlimit(Resource::Nofile, req).is_ok() {
                        raised_from = initial.current;
                    }
                }
            }
            Err(err) => {
                let effective = getrlimit(Resource::Nofile);
                let info = format!(
                    "fd limit: RLIMIT_NOFILE soft={} hard={} (raise to {target} failed: {err})",
                    fmt_limit(effective.current),
                    fmt_limit(effective.maximum),
                );
                let warn = is_low_nofile_limit(effective.current).then(|| {
                    format!(
                        "RLIMIT_NOFILE soft limit is {} (< {MIN_RECOMMENDED_NOFILE}); \
                         raise `ulimit -n` to avoid EMFILE under concurrent flush/search",
                        fmt_limit(effective.current),
                    )
                });
                return (info, warn);
            }
        }
    }

    let effective = getrlimit(Resource::Nofile);
    let info = match raised_from {
        Some(prev) => format!(
            "fd limit: raised RLIMIT_NOFILE soft {} -> {} (hard={})",
            prev,
            fmt_limit(effective.current),
            fmt_limit(effective.maximum),
        ),
        None => format!(
            "fd limit: RLIMIT_NOFILE soft={} hard={}",
            fmt_limit(effective.current),
            fmt_limit(effective.maximum),
        ),
    };
    let warn = is_low_nofile_limit(effective.current).then(|| {
        format!(
            "RLIMIT_NOFILE soft limit is {} (< {MIN_RECOMMENDED_NOFILE}); \
             raise `ulimit -n` to avoid EMFILE under concurrent flush/search",
            fmt_limit(effective.current),
        )
    });
    (info, warn)
}

#[cfg(not(unix))]
pub(crate) fn raise_nofile_limit() -> (String, Option<String>) {
    ("fd limit: platform does not use RLIMIT_NOFILE".into(), None)
}

#[cfg(unix)]
fn fmt_limit(v: Option<u64>) -> String {
    v.map_or_else(|| "unlimited".into(), |n| n.to_string())
}

/// Returns `true` if `err` is an OS file-descriptor exhaustion error
/// (`EMFILE` per-process or `ENFILE` system-wide).
pub(crate) fn is_fd_exhausted(err: &std::io::Error) -> bool {
    #[cfg(unix)]
    {
        matches!(
            rustix::io::Errno::from_io_error(err),
            Some(rustix::io::Errno::MFILE | rustix::io::Errno::NFILE)
        )
    }
    #[cfg(not(unix))]
    {
        let _ = err;
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_nofile_target_respects_hard_limit_and_never_lowers() {
        assert_eq!(compute_nofile_target(Some(256), None), Some(TARGET_NOFILE));
        assert_eq!(compute_nofile_target(Some(256), Some(10240)), Some(10240));
        assert_eq!(
            compute_nofile_target(Some(256), Some(1_048_576)),
            Some(TARGET_NOFILE)
        );
        assert_eq!(compute_nofile_target(Some(TARGET_NOFILE), None), None);
        assert_eq!(compute_nofile_target(Some(100_000), None), None);
        assert_eq!(compute_nofile_target(None, None), None);
        assert_eq!(compute_nofile_target(Some(1024), Some(1024)), None);
    }

    #[test]
    fn low_nofile_limit_flags_values_below_recommended_floor() {
        assert!(is_low_nofile_limit(Some(256)));
        assert!(is_low_nofile_limit(Some(MIN_RECOMMENDED_NOFILE - 1)));
        assert!(!is_low_nofile_limit(Some(MIN_RECOMMENDED_NOFILE)));
        assert!(!is_low_nofile_limit(Some(65_536)));
        assert!(!is_low_nofile_limit(None));
    }

    #[cfg(unix)]
    #[test]
    fn is_fd_exhausted_matches_emfile_and_enfile_only() {
        let emfile = std::io::Error::from_raw_os_error(rustix::io::Errno::MFILE.raw_os_error());
        let enfile = std::io::Error::from_raw_os_error(rustix::io::Errno::NFILE.raw_os_error());
        let enoent = std::io::Error::from_raw_os_error(rustix::io::Errno::NOENT.raw_os_error());
        let other = std::io::Error::other("other error");

        assert!(is_fd_exhausted(&emfile));
        assert!(is_fd_exhausted(&enfile));
        assert!(!is_fd_exhausted(&enoent));
        assert!(!is_fd_exhausted(&other));
    }

    #[cfg(unix)]
    #[test]
    fn emfile_maps_to_retryable_503_unavailable_in_server_and_search_errors() {
        let err = kosha_core::KoshaError::Io(std::io::Error::from_raw_os_error(
            rustix::io::Errno::MFILE.raw_os_error(),
        ));

        let srv_resp = crate::server_error("flush error", &err);
        assert!(
            srv_resp.starts_with("HTTP/1.1 503 Service Unavailable"),
            "got: {srv_resp}"
        );
        assert!(srv_resp.contains("retry-after:"), "got: {srv_resp}");
        let srv_body = srv_resp.split_once("\r\n\r\n").unwrap().1;
        let srv_json: serde_json::Value = serde_json::from_str(srv_body).unwrap();
        assert_eq!(srv_json["code"], "unavailable");
        assert_eq!(srv_json["retryable"], true);
        assert_eq!(srv_json["details"]["reason"], "fd_exhausted");

        let search_resp = crate::search_error_response(&err);
        assert!(
            search_resp.starts_with("HTTP/1.1 503 Service Unavailable"),
            "got: {search_resp}"
        );
        let search_body = search_resp.split_once("\r\n\r\n").unwrap().1;
        let search_json: serde_json::Value = serde_json::from_str(search_body).unwrap();
        assert_eq!(search_json["code"], "unavailable");
        assert_eq!(search_json["retryable"], true);
        assert_eq!(search_json["details"]["reason"], "fd_exhausted");
    }
}
