//! Keeps the erasure of a storage prefix and segment uploads under it
//! apart.
//!
//! A publication uploads segments ahead of the namespace's publication lock
//! (publish wedge, 12-03), so a namespace, branch or tenant delete, which
//! holds that lock, no longer excludes them. Without this gate an upload in
//! flight when the delete erased the prefix landed afterwards, and the
//! deleted namespace kept objects the deletion record called reclaimed
//! (review of #831).
//!
//! - An upload registers under its namespace ([`UploadGate::begin`]). It
//!   waits while a prefix covering the namespace is being erased, and is
//!   refused when any erasure finished after the caller read
//!   [`UploadGate::epoch`], before taking the manifest snapshot it uploads
//!   from: that snapshot may name segments of an incarnation that is gone.
//! - An erasure ([`UploadGate::erase`]) stops new uploads under its prefix,
//!   waits for those in flight to finish (so their objects are erased too),
//!   and moves the epoch when it ends.
//!
//! The epoch is one counter for the process, not per namespace: an erasure
//! is rare, and an upload it refuses is retried by the next publication.

use std::collections::HashMap;
use std::sync::{Condvar, Mutex, MutexGuard};

use kosha_core::NamespaceId;

#[derive(Debug, Default)]
pub(crate) struct UploadGate {
    state: Mutex<GateState>,
    changed: Condvar,
}

#[derive(Debug, Default)]
struct GateState {
    in_flight: HashMap<NamespaceId, usize>,
    erasing: Vec<String>,
    epoch: u64,
}

/// Whether erasing `prefix` removes namespace `ns`'s objects: its own
/// prefix, or one above it (a tenant, a sharded root).
fn covers(prefix: &str, ns: &NamespaceId) -> bool {
    let prefix = prefix.trim_end_matches('/');
    ns.0 == prefix
        || ns
            .0
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

impl UploadGate {
    fn lock(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Read before taking the manifest snapshot an upload will use.
    pub(crate) fn epoch(&self) -> u64 {
        self.lock().epoch
    }

    /// Register an upload under `ns` from a snapshot taken after `epoch`
    /// was read; `None` when an erasure ended since (the snapshot may name
    /// erased objects). Waits while a prefix covering `ns` is being erased.
    pub(crate) fn begin(&self, ns: &NamespaceId, epoch: u64) -> Option<UploadGuard<'_>> {
        let mut state = self.lock();
        while state.erasing.iter().any(|prefix| covers(prefix, ns)) {
            state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        if state.epoch != epoch {
            return None;
        }
        *state.in_flight.entry(ns.clone()).or_default() += 1;
        Some(UploadGuard {
            gate: self,
            ns: ns.clone(),
        })
    }

    /// Erase under `prefix` while holding the returned guard: no upload
    /// under it starts, and none is in flight.
    pub(crate) fn erase(&self, prefix: &str) -> EraseGuard<'_> {
        let mut state = self.lock();
        state.erasing.push(prefix.to_string());
        while state.in_flight.keys().any(|ns| covers(prefix, ns)) {
            state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        EraseGuard {
            gate: self,
            prefix: prefix.to_string(),
        }
    }
}

/// An upload registered with [`UploadGate::begin`].
#[must_use]
pub(crate) struct UploadGuard<'a> {
    gate: &'a UploadGate,
    ns: NamespaceId,
}

impl Drop for UploadGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.lock();
        if let Some(n) = state.in_flight.get_mut(&self.ns) {
            *n -= 1;
            if *n == 0 {
                state.in_flight.remove(&self.ns);
            }
        }
        drop(state);
        self.gate.changed.notify_all();
    }
}

/// An erasure registered with [`UploadGate::erase`].
#[must_use]
pub(crate) struct EraseGuard<'a> {
    gate: &'a UploadGate,
    prefix: String,
}

impl Drop for EraseGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.lock();
        if let Some(at) = state.erasing.iter().position(|p| *p == self.prefix) {
            state.erasing.remove(at);
        }
        state.epoch += 1;
        drop(state);
        self.gate.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;

    fn ns(name: &str) -> NamespaceId {
        NamespaceId(name.into())
    }

    #[test]
    fn a_prefix_covers_its_namespace_and_those_below_only() {
        assert!(covers("t/a", &ns("t/a")));
        assert!(covers("t", &ns("t/a")));
        assert!(covers("t/a", &ns("t/a/_shard-0001")));
        assert!(!covers("t/a", &ns("t/ab")));
        assert!(!covers("t/a", &ns("u/a")));
    }

    #[test]
    fn an_erasure_waits_for_uploads_under_it_and_refuses_snapshots_older_than_it() {
        let gate = Arc::new(UploadGate::default());
        let epoch = gate.epoch();
        let upload = gate.begin(&ns("t/a"), epoch).unwrap();
        // An upload elsewhere does not hold it up.
        let other = gate.begin(&ns("t/b"), epoch).unwrap();
        let eraser = {
            let gate = Arc::clone(&gate);
            std::thread::spawn(move || drop(gate.erase("t/a")))
        };
        std::thread::sleep(Duration::from_millis(100));
        assert!(!eraser.is_finished(), "erased under an upload in flight");
        drop(upload);
        eraser.join().unwrap();
        drop(other);
        assert!(
            gate.begin(&ns("t/a"), epoch).is_none(),
            "a snapshot from before the erasure uploaded"
        );
        assert!(gate.begin(&ns("t/a"), gate.epoch()).is_some());
    }

    #[test]
    fn an_upload_waits_while_its_prefix_is_erased() {
        let gate = Arc::new(UploadGate::default());
        let erasing = gate.erase("t");
        let uploader = {
            let gate = Arc::clone(&gate);
            let epoch = gate.epoch();
            std::thread::spawn(move || gate.begin(&ns("t/a"), epoch).is_some())
        };
        std::thread::sleep(Duration::from_millis(100));
        assert!(
            !uploader.is_finished(),
            "uploaded under a prefix being erased"
        );
        drop(erasing);
        assert!(
            !uploader.join().unwrap(),
            "its snapshot predates the erasure"
        );
    }
}
