//! Writes against a namespace DELETE on this process.
//!
//! A write creates its namespace when it is missing (registration, the
//! first manifest compare-and-swap, a shard's first write). Without this
//! gate a write that arrives while `DELETE /v1/namespaces/{ns}` runs
//! re-creates the namespace inside the delete: its rows exist again before
//! the DELETE answers, its files sit in the prefix the DELETE is erasing,
//! and a sharded name is left with shard rows its root no longer lists.
//!
//! The gate is keyed by the *root* namespace (a shard `{root}/_shard-NNNN`
//! and the split/reshard namespaces under a root share the root's entry):
//!
//! - every write takes it shared ([`DeleteGate::enter_within`]) before it
//!   touches the namespace and holds it until it answers;
//! - a namespace, branch or tenant delete takes it exclusive
//!   ([`DeleteGate::begin_delete`]) before it drops anything, waits for the
//!   writes already inside to finish, and holds it until the storage is
//!   erased and the deletion record written.
//!
//! A write that meets a delete is refused at once (503 + `Retry-After`,
//! reason `namespace_deleting`), before it applied anything; the parts of
//! a write that already got in (a sharded write's per-shard writes) carry
//! its [`Entered`] token and are not refused. It never waits, so no request body is held
//! in memory for the length of a delete. A write therefore applies either
//! wholly before the delete (and is deleted with the namespace) or after it
//! finished (a new, empty incarnation).
//!
//! Memory: an entry exists only while a write or a delete of that root is
//! inside the gate, and goes when the last one leaves. The map is bounded
//! by the number of roots being written or deleted at once, not by every
//! namespace ever seen.
//!
//! Scope: this process. A delete on another pod does not close this pod's
//! gate; there the writer-lease revoke and the publication
//! compare-and-swap (`discard_deleted_incarnation`) decide.

use std::collections::HashMap;
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use kosha_core::NamespaceId;

/// How long a delete waits for in-flight writes before it logs that it is
/// still waiting (it keeps waiting).
const DRAIN_WARN_EVERY: Duration = Duration::from_secs(10);

#[derive(Debug, Default)]
struct Entry {
    /// Writes inside the gate.
    writers: usize,
    /// A delete holds (or is draining into) the gate.
    deleting: bool,
}

#[derive(Debug, Default)]
pub(crate) struct DeleteGate {
    entries: Mutex<HashMap<NamespaceId, Entry>>,
    /// Signalled when the last writer of a draining root leaves and when a
    /// delete releases its root.
    changed: Condvar,
}

/// The root a namespace's writes and deletes are serialized on: `ns`
/// without its first internal sharding component and everything after it
/// (`t/docs/_shard-0003` -> `t/docs`).
pub(crate) fn gate_key(ns: &NamespaceId) -> NamespaceId {
    let mut end = ns.0.len();
    let mut offset: usize = 0;
    for (i, component) in ns.0.split('/').enumerate() {
        if i > 0 && kosha_core::sharding::is_shard_internal_name(component) {
            end = offset.saturating_sub(1);
            break;
        }
        offset += component.len() + 1;
    }
    NamespaceId(ns.0[..end].to_string())
}

/// A write refused because a delete of its root is running.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Deleting {
    pub root: NamespaceId,
}

/// A write inside the gate; leaves on drop.
#[must_use = "the write is only protected while the guard is held"]
pub(crate) struct WriteGuard<'a> {
    gate: &'a DeleteGate,
    root: NamespaceId,
}

/// Proof, passed down a write's call chain (in `WriteMode`, which crosses
/// the shard fan-out's threads), that the caller holds a [`WriteGuard`] on
/// a root. A nested entry to the same root with it is let in even when a
/// delete is waiting: that delete cannot start before the caller's guard
/// drops, so refusing the nested entry would protect nothing and would
/// leave the shards that entered earlier applied under a 503. With it, a
/// write that got in applies wholly, and a refusal means nothing applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Entered {
    root_hash: u64,
}

fn root_hash(root: &NamespaceId) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    root.hash(&mut hasher);
    hasher.finish()
}

impl WriteGuard<'_> {
    /// The token nested writes under this guard pass to
    /// [`DeleteGate::enter_within`].
    pub(crate) fn token(&self) -> Entered {
        Entered {
            root_hash: root_hash(&self.root),
        }
    }
}

/// A delete holding the gate exclusively; releases on drop.
#[must_use = "the delete is only exclusive while the guard is held"]
pub(crate) struct DeleteGuard<'a> {
    gate: &'a DeleteGate,
    root: NamespaceId,
}

impl DeleteGate {
    fn lock(&self) -> MutexGuard<'_, HashMap<NamespaceId, Entry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Let a write to `ns` in, unless a delete of its root is running.
    /// (The server enters through [`Self::enter_within`].)
    #[cfg(test)]
    pub(crate) fn enter_write(&self, ns: &NamespaceId) -> Result<WriteGuard<'_>, Deleting> {
        self.enter_within(ns, None)
    }

    /// [`Self::enter_write`] for a write nested in one that holds `entered`
    /// (see [`Entered`]): let in even while a delete waits, when `entered`
    /// is for `ns`'s root and a write still holds that root. Otherwise
    /// (no token, another root's, or a stale one) the plain check.
    pub(crate) fn enter_within(
        &self,
        ns: &NamespaceId,
        entered: Option<Entered>,
    ) -> Result<WriteGuard<'_>, Deleting> {
        let root = gate_key(ns);
        let mut entries = self.lock();
        let entry = entries.entry(root.clone()).or_default();
        let nested = entered.is_some_and(|t| t.root_hash == root_hash(&root)) && entry.writers > 0;
        if entry.deleting && !nested {
            return Err(Deleting { root });
        }
        entry.writers += 1;
        drop(entries);
        Ok(WriteGuard { gate: self, root })
    }

    /// Close `ns`'s root to writes, then wait for the writes already inside
    /// to finish. A second delete of the same root waits for the first.
    pub(crate) fn begin_delete(&self, ns: &NamespaceId) -> DeleteGuard<'_> {
        let root = gate_key(ns);
        let started = Instant::now();
        let mut warned_at = started;
        let mut entries = self.lock();
        loop {
            let entry = entries.entry(root.clone()).or_default();
            if !entry.deleting {
                entry.deleting = true;
                break;
            }
            entries = self.wait(entries);
        }
        loop {
            let writers = entries.get(&root).map_or(0, |e| e.writers);
            if writers == 0 {
                break;
            }
            if warned_at.elapsed() >= DRAIN_WARN_EVERY {
                warned_at = Instant::now();
                eprintln!(
                    "WARN: delete of namespace {} waiting {:.1}s for {writers} in-flight \
                     write(s) to finish; new writes are refused meanwhile",
                    root.0,
                    started.elapsed().as_secs_f64()
                );
            }
            entries = self.wait(entries);
        }
        DeleteGuard { gate: self, root }
    }

    fn wait<'g>(
        &self,
        entries: MutexGuard<'g, HashMap<NamespaceId, Entry>>,
    ) -> MutexGuard<'g, HashMap<NamespaceId, Entry>> {
        match self.changed.wait_timeout(entries, DRAIN_WARN_EVERY) {
            Ok((guard, _)) => guard,
            Err(poisoned) => poisoned.into_inner().0,
        }
    }

    /// Roots with a write or a delete inside the gate right now.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().len()
    }

    /// Whether a delete of `ns`'s root holds the gate.
    #[cfg(test)]
    pub(crate) fn deleting(&self, ns: &NamespaceId) -> bool {
        self.lock().get(&gate_key(ns)).is_some_and(|e| e.deleting)
    }
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        let mut entries = self.gate.lock();
        let Some(entry) = entries.get_mut(&self.root) else {
            return;
        };
        entry.writers = entry.writers.saturating_sub(1);
        if entry.writers > 0 {
            return;
        }
        if entry.deleting {
            // The delete draining this root may go on.
            drop(entries);
            self.gate.changed.notify_all();
        } else {
            entries.remove(&self.root);
        }
    }
}

impl Drop for DeleteGuard<'_> {
    fn drop(&mut self) {
        let mut entries = self.gate.lock();
        if let Some(entry) = entries.get_mut(&self.root) {
            entry.deleting = false;
            if entry.writers == 0 {
                entries.remove(&self.root);
            }
        }
        drop(entries);
        // Another delete of this root may be waiting for its turn.
        self.gate.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn ns(name: &str) -> NamespaceId {
        NamespaceId(name.into())
    }

    #[test]
    fn shards_and_split_namespaces_share_their_roots_key() {
        assert_eq!(gate_key(&ns("t/docs")), ns("t/docs"));
        assert_eq!(gate_key(&ns("t/docs/_shard-0003")), ns("t/docs"));
        assert_eq!(gate_key(&ns("t/docs/_split-2/_shard-0001")), ns("t/docs"));
        assert_eq!(gate_key(&ns("docs")), ns("docs"));
        // A user component that merely starts with an underscore is not one.
        assert_eq!(gate_key(&ns("t/_docs")), ns("t/_docs"));
    }

    #[test]
    fn a_write_meeting_a_delete_is_refused_and_entries_go_when_unused() {
        let gate = DeleteGate::default();
        let w = gate.enter_write(&ns("t/a")).unwrap();
        let w2 = gate.enter_write(&ns("t/a/_shard-0001")).unwrap();
        assert_eq!(gate.len(), 1, "a shard shares its root's entry");
        drop((w, w2));
        assert_eq!(gate.len(), 0, "no entry outlives its last writer");
        let d = gate.begin_delete(&ns("t/a"));
        assert_eq!(
            gate.enter_write(&ns("t/a/_shard-0002")).err(),
            Some(Deleting { root: ns("t/a") })
        );
        // Another root is not affected.
        drop(gate.enter_write(&ns("t/b")).unwrap());
        drop(d);
        assert_eq!(gate.len(), 0);
        drop(gate.enter_write(&ns("t/a")).unwrap());
        assert_eq!(gate.len(), 0);
    }

    #[test]
    fn a_nested_write_is_let_in_while_a_delete_waits_for_its_caller() {
        let gate = Arc::new(DeleteGate::default());
        let outer = gate.enter_write(&ns("t/a")).unwrap();
        let token = outer.token();
        let other = gate.enter_write(&ns("t/b")).unwrap().token();
        let deleting = {
            let gate = Arc::clone(&gate);
            std::thread::spawn(move || drop(gate.begin_delete(&ns("t/a"))))
        };
        let closing = Instant::now();
        while !gate.deleting(&ns("t/a")) {
            assert!(
                closing.elapsed() < Duration::from_secs(5),
                "the delete did not wait for the caller"
            );
            std::thread::yield_now();
        }
        // The caller's shard writes get in; anything else is refused.
        let inner = gate
            .enter_within(&ns("t/a/_shard-0001"), Some(token))
            .unwrap();
        assert!(gate.enter_write(&ns("t/a/_shard-0000")).is_err());
        assert!(gate
            .enter_within(&ns("t/a/_shard-0000"), Some(other))
            .is_err());
        drop(inner);
        assert!(!deleting.is_finished(), "the delete went on under a write");
        drop(outer);
        deleting.join().unwrap();
        // A token whose guard is gone lets nothing past a delete.
        let d = gate.begin_delete(&ns("t/a"));
        assert!(gate.enter_within(&ns("t/a"), Some(token)).is_err());
        drop(d);
    }

    #[test]
    fn a_delete_waits_for_the_writes_already_inside() {
        let gate = Arc::new(DeleteGate::default());
        let w = gate.enter_write(&ns("t/a")).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let deleting = {
            let gate = Arc::clone(&gate);
            std::thread::spawn(move || {
                let _d = gate.begin_delete(&ns("t/a"));
                tx.send(Instant::now()).unwrap();
            })
        };
        // The delete closed the gate at once, before the write left.
        let closed = Instant::now();
        while !gate.deleting(&ns("t/a")) {
            assert!(closed.elapsed() < Duration::from_secs(5));
            std::thread::yield_now();
        }
        assert!(gate.enter_write(&ns("t/a")).is_err());
        std::thread::sleep(Duration::from_millis(50));
        assert!(rx.try_recv().is_err(), "the delete waits for the write");
        let left = Instant::now();
        drop(w);
        let entered = rx.recv().unwrap();
        assert!(entered >= left);
        deleting.join().unwrap();
        assert_eq!(gate.len(), 0);
    }

    #[test]
    fn deletes_of_one_root_take_turns() {
        let gate = Arc::new(DeleteGate::default());
        let first = gate.begin_delete(&ns("t/a"));
        let (tx, rx) = std::sync::mpsc::channel();
        let second = {
            let gate = Arc::clone(&gate);
            std::thread::spawn(move || {
                let _d = gate.begin_delete(&ns("t/a"));
                tx.send(()).unwrap();
            })
        };
        std::thread::sleep(Duration::from_millis(50));
        assert!(rx.try_recv().is_err());
        drop(first);
        rx.recv().unwrap();
        second.join().unwrap();
        assert_eq!(gate.len(), 0);
    }
}
