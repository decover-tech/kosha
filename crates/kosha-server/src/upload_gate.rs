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
//! - An upload takes a [`Ticket`] before the manifest snapshot it uploads
//!   from, then registers under its namespace ([`UploadGate::begin`]). It
//!   waits while a prefix covering the namespace is being erased, and is
//!   refused only when an erasure *covering its namespace* finished after
//!   its ticket: the snapshot may name segments of an incarnation that is
//!   gone. An erasure anywhere else never refuses it (review of #831: a
//!   process-wide check failed unrelated namespaces' publications).
//! - An erasure ([`UploadGate::erase`]) stops new uploads under its prefix,
//!   waits for those in flight to finish (so their objects are erased too),
//!   and when it ends records its prefix with a new epoch while tickets
//!   older than that epoch are alive.
//!
//! The record of finished erasures holds only those newer than the oldest
//! live ticket: it is pruned whenever that ticket goes, and nothing is
//! recorded while no ticket is alive.

use std::collections::{BTreeMap, HashMap};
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
    /// Epochs of live tickets, with how many hold each.
    tickets: BTreeMap<u64, usize>,
    /// Erasures that finished after the oldest live ticket: prefix and the
    /// epoch their end moved to.
    erased: Vec<(String, u64)>,
}

impl GateState {
    /// Forget erasures no live ticket can be older than.
    fn prune(&mut self) {
        match self.tickets.keys().next().copied() {
            Some(oldest) => self.erased.retain(|(_, epoch)| *epoch > oldest),
            None => self.erased.clear(),
        }
    }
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

    /// Take before the manifest snapshot an upload will use; hold until
    /// the upload is done.
    pub(crate) fn ticket(&self) -> Ticket<'_> {
        let mut state = self.lock();
        let epoch = state.epoch;
        *state.tickets.entry(epoch).or_default() += 1;
        Ticket { gate: self, epoch }
    }

    /// Register an upload under `ns` from a snapshot taken after `ticket`;
    /// `None` when an erasure covering `ns` ended since (the snapshot may
    /// name erased objects). Waits while a prefix covering `ns` is being
    /// erased.
    pub(crate) fn begin(&self, ns: &NamespaceId, ticket: &Ticket<'_>) -> Option<UploadGuard<'_>> {
        let mut state = self.lock();
        while state.erasing.iter().any(|prefix| covers(prefix, ns)) {
            state = self.changed.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        if state
            .erased
            .iter()
            .any(|(prefix, epoch)| *epoch > ticket.epoch && covers(prefix, ns))
        {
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

/// Taken before an upload's manifest snapshot ([`UploadGate::ticket`]).
#[must_use]
pub(crate) struct Ticket<'a> {
    gate: &'a UploadGate,
    epoch: u64,
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.lock();
        if let Some(n) = state.tickets.get_mut(&self.epoch) {
            *n -= 1;
            if *n == 0 {
                state.tickets.remove(&self.epoch);
            }
        }
        state.prune();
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
        if !state.tickets.is_empty() {
            let epoch = state.epoch;
            state.erased.push((self.prefix.clone(), epoch));
        }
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
        let ticket = gate.ticket();
        let upload = gate.begin(&ns("t/a"), &ticket).unwrap();
        // An upload elsewhere does not hold it up.
        let other = gate.begin(&ns("t/b"), &ticket).unwrap();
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
            gate.begin(&ns("t/a"), &ticket).is_none(),
            "a snapshot from before the erasure uploaded"
        );
        // An erasure of another prefix refuses nothing outside it.
        assert!(gate.begin(&ns("t/b"), &ticket).is_some());
        assert!(gate.begin(&ns("t/ab"), &ticket).is_some());
        assert!(gate.begin(&ns("t/a"), &gate.ticket()).is_some());
        drop(ticket);
        assert!(
            gate.lock().erased.is_empty(),
            "the record outlived every ticket"
        );
    }

    #[test]
    fn the_record_of_erasures_is_kept_only_for_older_live_tickets() {
        let gate = UploadGate::default();
        drop(gate.erase("t/x"));
        assert!(
            gate.lock().erased.is_empty(),
            "recorded with no ticket alive"
        );
        let old = gate.ticket();
        drop(gate.erase("t/a"));
        let new = gate.ticket();
        drop(gate.erase("t/b"));
        assert_eq!(gate.lock().erased.len(), 2);
        assert!(gate.begin(&ns("t/a"), &old).is_none());
        assert!(
            gate.begin(&ns("t/a"), &new).is_some(),
            "erased before this ticket"
        );
        assert!(gate.begin(&ns("t/b"), &new).is_none());
        drop(old);
        assert_eq!(
            gate.lock().erased.len(),
            1,
            "only what `new` can be older than"
        );
        drop(new);
        assert!(gate.lock().erased.is_empty());
    }

    #[test]
    fn an_upload_waits_while_its_prefix_is_erased() {
        let gate = Arc::new(UploadGate::default());
        let erasing = gate.erase("t");
        let uploader = {
            let gate = Arc::clone(&gate);
            std::thread::spawn(move || {
                let ticket = gate.ticket();
                gate.begin(&ns("t/a"), &ticket).is_some()
            })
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
