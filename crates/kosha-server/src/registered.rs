//! The namespaces this process has registered in the control store.
//!
//! A write registers its namespace (`ControlStore::ensure_namespace`: two
//! `INSERT ... ON CONFLICT DO NOTHING` on Postgres) under the process-wide
//! controller mutex. Done on every write, that mutex wait was 46 ms of a
//! 69 ms median write across 16 namespaces on the local write-path repro
//! (12-03). Registration only has to happen once per incarnation of a
//! namespace, so this memo makes it a first-sight cost.
//!
//! An entry says the rows existed when it was made. It goes when this
//! process learns they may not exist any more:
//! - it deleted the namespace, or was fenced from it
//!   (`AppState::forget_namespace_caches`);
//! - a deletion record of the namespace or its tenant was purged here, on
//!   the deleting pod in the request and on every other pod from the
//!   record (`AppState::purge_deleted_from_memory`);
//! - a publication found no stored manifest for it (`publish_locked`),
//!   which is how a writer that did not see the delete finds out. The
//!   delete wins: that writer also discards its state of the deleted
//!   incarnation (`AppState::discard_deleted_incarnation`).
//!
//! A registration that *creates* the namespace while this writer still
//! holds a published incarnation of it means another process deleted that
//! incarnation; the write path discards it before applying the write, which
//! starts the new one.
//!
//! A forget that lands between a registration's `INSERT`s and its
//! [`Registered::insert`] would leave an entry for rows that are gone;
//! the generation check drops such an insert, and the next write
//! registers again.
use std::collections::HashSet;
use std::sync::Mutex;

use kosha_core::NamespaceId;

#[derive(Default)]
pub(crate) struct Registered(Mutex<Inner>);

/// What registering a namespace found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Registration {
    /// Registered before (by this process, or the rows existed).
    Known,
    /// This registration created the namespace's rows.
    Created,
    /// The control store could not be written; the next write retries.
    Failed,
}

#[derive(Default)]
struct Inner {
    names: HashSet<NamespaceId>,
    /// Bumped by every [`Registered::forget`].
    generation: u64,
}

impl Registered {
    /// `None` when `ns` is registered. Otherwise the generation to hand to
    /// [`Self::insert`] once the registration succeeded.
    pub(crate) fn lookup(&self, ns: &NamespaceId) -> Option<u64> {
        let inner = self.0.lock().unwrap();
        (!inner.names.contains(ns)).then_some(inner.generation)
    }

    /// Remember `ns` as registered, unless something was forgotten since
    /// `generation` was read: that forget may have been of `ns`.
    pub(crate) fn insert(&self, ns: NamespaceId, generation: u64) {
        let mut inner = self.0.lock().unwrap();
        if inner.generation == generation {
            inner.names.insert(ns);
        }
    }

    /// Forget every namespace `matches` accepts.
    pub(crate) fn forget(&self, matches: impl Fn(&NamespaceId) -> bool) {
        let mut inner = self.0.lock().unwrap();
        inner.names.retain(|ns| !matches(ns));
        inner.generation += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ns(id: &str) -> NamespaceId {
        NamespaceId(id.into())
    }

    #[test]
    fn a_namespace_is_registered_once_until_forgotten() {
        let registered = Registered::default();
        let generation = registered.lookup(&ns("t/a")).unwrap();
        registered.insert(ns("t/a"), generation);
        assert_eq!(registered.lookup(&ns("t/a")), None);
        registered.forget(|id| id.0.starts_with("t/"));
        assert!(registered.lookup(&ns("t/a")).is_some());
    }

    /// A delete between a registration's INSERTs and its insert here: the
    /// rows may be gone, so the namespace must not be remembered.
    #[test]
    fn a_forget_during_a_registration_drops_its_insert() {
        let registered = Registered::default();
        let generation = registered.lookup(&ns("t/a")).unwrap();
        registered.forget(|id| id == &ns("t/a"));
        registered.insert(ns("t/a"), generation);
        assert!(registered.lookup(&ns("t/a")).is_some());
    }
}
