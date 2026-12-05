//! Background builds across a graceful shutdown.
//!
//! On SIGTERM `main` drains HTTP and then exits. Before this module it
//! exited as soon as the drain finished, so every background build still
//! running (a WAL-indexer pass, a compaction pass) was killed with the
//! process: its work was thrown away and redone by the next owner, and every
//! deploy, scale-down, spot reclaim or node expiry did that to every build in
//! flight.
//!
//! Now a build takes a [`Build`] guard before it starts ([`Shutdown::start_build`]);
//! once shutdown has begun no new guard is handed out, so no new build
//! starts, and `main` waits for the running ones ([`Shutdown::wait_for_builds`])
//! up to the shutdown deadline: `KOSHA_HTTP_SHUTDOWN_GRACE_SECS` after the
//! signal, the same budget the HTTP drain already uses (both run at once).
//! A build still running at the deadline is abandoned as before: nothing it
//! did was acknowledged, and what it was building is still in the durable WAL
//! or in the committed manifest it started from.
//!
//! Handing out a guard and beginning shutdown happen under one lock, so a
//! build either got its guard before shutdown began (and is waited for) or
//! never starts.

use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

#[derive(Default)]
struct State {
    /// When shutdown began; `None` while serving.
    began: Option<Instant>,
    /// Builds holding a guard.
    builds: usize,
}

#[derive(Default)]
struct Inner {
    state: Mutex<State>,
    idle: Condvar,
}

/// Shared by the `AppState` and every [`Build`] guard.
#[derive(Clone, Default)]
pub(crate) struct Shutdown {
    inner: Arc<Inner>,
}

/// A background build in progress; shutdown waits for it while it is held.
#[must_use = "a build is tracked only while its guard is held"]
pub(crate) struct Build {
    inner: Arc<Inner>,
}

impl Drop for Build {
    fn drop(&mut self) {
        let mut state = self.inner.state.lock().unwrap();
        state.builds -= 1;
        if state.builds == 0 {
            self.inner.idle.notify_all();
        }
    }
}

impl Shutdown {
    /// Stop handing out build guards. The first call records the moment
    /// shutdown began (the deadline is measured from it) and returns `true`.
    pub(crate) fn begin(&self) -> bool {
        let mut state = self.inner.state.lock().unwrap();
        if state.began.is_some() {
            return false;
        }
        state.began = Some(Instant::now());
        true
    }

    /// Whether shutdown has begun: a running build stops at its next safe
    /// point instead of starting more work.
    pub(crate) fn draining(&self) -> bool {
        self.inner.state.lock().unwrap().began.is_some()
    }

    /// A guard for a build about to start, or `None` once shutdown has
    /// begun: the caller then does not start it.
    pub(crate) fn start_build(&self) -> Option<Build> {
        let mut state = self.inner.state.lock().unwrap();
        if state.began.is_some() {
            return None;
        }
        state.builds += 1;
        Some(Build {
            inner: Arc::clone(&self.inner),
        })
    }

    /// Builds holding a guard right now.
    #[cfg(test)]
    pub(crate) fn builds(&self) -> usize {
        self.inner.state.lock().unwrap().builds
    }

    /// `grace` after shutdown began (after now, if it has not).
    pub(crate) fn deadline(&self, grace: Duration) -> Instant {
        self.inner
            .state
            .lock()
            .unwrap()
            .began
            .unwrap_or_else(Instant::now)
            + grace
    }

    /// Wait until no build holds a guard or `deadline` passes; the number
    /// still running.
    pub(crate) fn wait_for_builds(&self, deadline: Instant) -> usize {
        let mut state = self.inner.state.lock().unwrap();
        while state.builds > 0 {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            state = self
                .inner
                .idle
                .wait_timeout(state, deadline - now)
                .unwrap()
                .0;
        }
        state.builds
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_build_starts_after_shutdown_begins() {
        let shutdown = Shutdown::default();
        let build = shutdown.start_build().expect("serving: builds start");
        assert!(!shutdown.draining());
        assert!(shutdown.begin());
        assert!(!shutdown.begin(), "only the first call begins");
        assert!(shutdown.draining());
        assert!(shutdown.start_build().is_none());
        assert_eq!(shutdown.builds(), 1);
        drop(build);
        assert_eq!(shutdown.builds(), 0);
    }

    #[test]
    fn waits_for_a_running_build_to_finish() {
        let shutdown = Shutdown::default();
        let build = shutdown.start_build().unwrap();
        shutdown.begin();
        let finisher = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(150));
            drop(build);
        });
        let started = Instant::now();
        let left = shutdown.wait_for_builds(started + Duration::from_secs(10));
        assert_eq!(left, 0);
        let waited = started.elapsed();
        assert!(waited >= Duration::from_millis(100), "{waited:?}");
        assert!(waited < Duration::from_secs(5), "{waited:?}");
        finisher.join().unwrap();
    }

    #[test]
    fn gives_up_at_the_deadline() {
        let shutdown = Shutdown::default();
        let _stuck = shutdown.start_build().unwrap();
        shutdown.begin();
        let deadline = shutdown.deadline(Duration::from_millis(200));
        let left = shutdown.wait_for_builds(deadline);
        assert_eq!(left, 1);
        let now = Instant::now();
        assert!(now >= deadline);
        assert!(now < deadline + Duration::from_secs(2));
    }
}
