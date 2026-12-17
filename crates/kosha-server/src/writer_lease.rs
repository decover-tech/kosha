//! Per-namespace writer leases held by this process (#254).
//!
//! A writer pod (`ingest`, `standalone`) takes the lease on a namespace
//! before it accepts writes for it or publishes it, renews every held
//! lease in the background (`AppState::spawn_writer_lease_renewer`, every
//! TTL/3), and presents the lease's fencing token on every manifest CAS
//! (`ControlStore::compare_and_swap_manifest_fenced`). A writer whose CAS
//! or renewal finds another token is *fenced*: it stops accepting writes
//! for that namespace (503 + `Retry-After`) and drops its unpublished
//! local state (`AppState::fence_namespace`). It tries to take the lease
//! again on the next write, which succeeds only once the other writer's
//! lease has expired or been released.
//!
//! `KOSHA_WRITER_LEASE=off` turns all of it off: no lease rows, plain CAS,
//! exactly the pre-#254 behaviour.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use kosha_core::{ControlStore, KoshaError, NamespaceId};

/// Default `KOSHA_WRITER_LEASE_TTL_MS`.
pub(crate) const DEFAULT_TTL: Duration = Duration::from_millis(30_000);

/// `KOSHA_WRITER_LEASE`: anything but `off` (or `false`/`0`) leaves leases on.
pub(crate) fn enabled_from(raw: Option<&str>) -> bool {
    !matches!(
        raw.map(|v| v.trim().to_ascii_lowercase()).as_deref(),
        Some("off" | "false" | "0" | "disabled")
    )
}

/// `KOSHA_WRITER_LEASE_TTL_MS`, at least 300 ms; unparsable values fall
/// back to the default.
pub(crate) fn ttl_from(raw: Option<&str>) -> Duration {
    raw.and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|ms| *ms > 0)
        .map_or(DEFAULT_TTL, |ms| Duration::from_millis(ms.max(300)))
}

/// Where lease rows live.
pub(crate) enum LeaseBackend {
    /// Through the control store (in-memory `Controller`, or any store
    /// without its own lease client). In-memory calls never block.
    ControlStore,
    /// Postgres, on connections reserved for leases (`pg_pool`), so a
    /// renewal never waits on (or holds) `AppState::controller`'s mutex,
    /// nor for a connection behind control-plane work.
    #[cfg(feature = "postgres")]
    Postgres(kosha_control::PgWriterLeaseStore),
}

#[derive(Debug, Clone, Copy)]
struct Held {
    token: u64,
    /// Conservative local view of the lease's expiry: the TTL counted from
    /// before the acquire or renew call was sent.
    valid_until: Instant,
}

/// Whether a lease held until `valid_until` still counts as live at `now`:
/// until `valid_until` less a tenth of the TTL (3 s at the default 30 s).
///
/// `valid_until` is already taken before the store call, so it is never
/// later than the store's expiry while the two clocks run at the same
/// rate. The margin covers them not quite doing so: the database host's
/// clock slewing ahead of this pod's monotonic clock. It must stay below
/// TTL less the renewal interval (TTL/3), or a lease renewed on time would
/// read as lapsed; TTL/10 leaves most of the TTL. Not covered: a database
/// clock *step* larger than the margin, this host suspending (the monotonic
/// clock stops), or an operator editing the lease row. In those cases the
/// renewer still fences the namespace within one renewal interval, and
/// every manifest compare-and-swap is fenced.
fn live(valid_until: Instant, ttl: Duration, now: Instant) -> bool {
    valid_until
        .checked_sub(ttl / 10)
        .is_some_and(|until| until > now)
}

/// Leases this process holds and namespaces it was fenced from.
pub(crate) struct WriterLeases {
    enabled: bool,
    holder: String,
    holder_address: Option<String>,
    ttl: Duration,
    backend: LeaseBackend,
    held: Mutex<HashMap<NamespaceId, Held>>,
    fenced: Mutex<HashSet<NamespaceId>>,
}

type Controller = Mutex<Box<dyn ControlStore>>;

impl WriterLeases {
    pub(crate) fn new(enabled: bool, ttl: Duration, backend: LeaseBackend) -> Self {
        let host = std::env::var("HOSTNAME")
            .ok()
            .filter(|h| !h.is_empty())
            .unwrap_or_else(|| "kosha".into());
        // Unique per `WriterLeases` (two in one process in tests): the
        // clock plus a process-wide counter.
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let seq = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self {
            enabled,
            holder: format!("{host}/{}/{nonce:x}-{seq}", std::process::id()),
            holder_address: None,
            ttl,
            backend,
            held: Mutex::new(HashMap::new()),
            fenced: Mutex::new(HashSet::new()),
        }
    }

    pub(crate) fn with_holder_address(mut self, address: Option<String>) -> Self {
        self.holder_address = address;
        self
    }

    #[allow(dead_code)]
    pub(crate) fn holder_address(&self) -> Option<&str> {
        self.holder_address.as_deref()
    }

    #[allow(dead_code)]
    pub(crate) fn lease_info(
        &self,
        ns: &NamespaceId,
        controller: &Controller,
    ) -> Result<Option<kosha_core::WriterLeaseInfo>, KoshaError> {
        match &self.backend {
            LeaseBackend::ControlStore => controller.lock().unwrap().writer_lease_info(ns),
            #[cfg(feature = "postgres")]
            LeaseBackend::Postgres(store) => store.lease_info(ns),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn heartbeat_member(
        &self,
        member: &kosha_core::IngestMember,
        ttl: Duration,
        controller: &Controller,
    ) -> Result<(), KoshaError> {
        match &self.backend {
            LeaseBackend::ControlStore => controller
                .lock()
                .unwrap()
                .heartbeat_ingest_member(member, ttl),
            #[cfg(feature = "postgres")]
            LeaseBackend::Postgres(store) => store.heartbeat_member(member, ttl),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn list_live_members(
        &self,
        controller: &Controller,
    ) -> Result<Vec<kosha_core::IngestMember>, KoshaError> {
        match &self.backend {
            LeaseBackend::ControlStore => controller.lock().unwrap().list_live_ingest_members(),
            #[cfg(feature = "postgres")]
            LeaseBackend::Postgres(store) => store.list_live_members(),
        }
    }

    #[allow(dead_code)]
    pub(crate) fn remove_member(
        &self,
        member_id: &str,
        controller: &Controller,
    ) -> Result<(), KoshaError> {
        match &self.backend {
            LeaseBackend::ControlStore => {
                controller.lock().unwrap().remove_ingest_member(member_id)
            }
            #[cfg(feature = "postgres")]
            LeaseBackend::Postgres(store) => store.remove_member(member_id),
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) fn check_writable(&self, controller: &Controller) -> Result<(), KoshaError> {
        match &self.backend {
            LeaseBackend::ControlStore => controller.lock().unwrap().check_writable(),
            #[cfg(feature = "postgres")]
            LeaseBackend::Postgres(store) => store.check_writable(),
        }
    }

    /// How often the renewer renews every held lease: TTL/3 (10 s at the
    /// default 30 s), at least 100 ms.
    ///
    /// Also the bound past which a manifest CAS is slow enough to log
    /// (`AppState::publish_locked`). A fenced CAS holds the lease row
    /// `FOR SHARE` for its whole transaction, including any wait for the
    /// manifest row, and a renewal of that lease waits for it. A CAS that
    /// lasts a full renewal interval has therefore certainly held up a
    /// renewal, and the lease is then within one more interval of
    /// lapsing: the renewal is sent TTL/3 after the last one and this pod
    /// treats the lease as lapsed TTL less TTL/10 after it (see `live`),
    /// so a renewal blocked for more than about 0.57 TTL (17 s by
    /// default) fences the namespace and every write gets a 503.
    pub(crate) fn renew_interval(&self) -> Duration {
        (self.ttl / 3).max(Duration::from_millis(100))
    }

    pub(crate) fn holder(&self) -> &str {
        &self.holder
    }

    /// Seconds a client should wait before retrying a fenced write: about
    /// when a dead holder's lease would have expired.
    pub(crate) fn retry_after_secs(&self) -> u64 {
        self.ttl.as_secs().max(1)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn is_fenced(&self, ns: &NamespaceId) -> bool {
        self.fenced.lock().unwrap().contains(ns)
    }

    /// The token to present for `ns`, taking (or re-taking) the lease when
    /// this process does not hold a live one. `Ok(None)`: leases are off.
    /// `Err(Fenced)`: another holder's lease is live; nothing changes
    /// locally (a fence only follows a lost lease, see `lost`).
    pub(crate) fn token(
        &self,
        ns: &NamespaceId,
        controller: &Controller,
    ) -> Result<Option<u64>, KoshaError> {
        if !self.enabled {
            return Ok(None);
        }
        let now = Instant::now();
        let previous = self.held.lock().unwrap().get(ns).copied();
        if let Some(held) = previous.filter(|h| live(h.valid_until, self.ttl, now)) {
            return Ok(Some(held.token));
        }
        let granted = match &self.backend {
            LeaseBackend::ControlStore => controller
                .lock()
                .unwrap()
                .acquire_writer_lease_with_address(
                    ns,
                    &self.holder,
                    self.holder_address.as_deref(),
                    self.ttl,
                )?,
            #[cfg(feature = "postgres")]
            LeaseBackend::Postgres(store) => store.acquire_with_address(
                ns,
                &self.holder,
                self.holder_address.as_deref(),
                self.ttl,
            )?,
        };
        match granted {
            Some(token) => {
                if previous.is_some_and(|h| h.token != token) {
                    eprintln!(
                        "writer lease: ns={} re-taken under token {token} (held {} before)",
                        ns.0,
                        previous.map_or(0, |h| h.token)
                    );
                }
                self.held.lock().unwrap().insert(
                    ns.clone(),
                    Held {
                        token,
                        valid_until: now + self.ttl,
                    },
                );
                if self.fenced.lock().unwrap().remove(ns) {
                    println!(
                        "writer lease: ns={} taken under token {token}; accepting writes again",
                        ns.0
                    );
                }
                Ok(Some(token))
            }
            None => Err(KoshaError::Fenced {
                namespace: ns.clone(),
                token: previous.map_or(0, |h| h.token),
                current: 0,
            }),
        }
    }

    /// Record that this process lost `ns` (fenced CAS, failed renewal or a
    /// lease it held taken over). Returns whether it was not fenced before.
    pub(crate) fn lost(&self, ns: &NamespaceId) -> bool {
        self.held.lock().unwrap().remove(ns);
        self.fenced.lock().unwrap().insert(ns.clone())
    }

    /// Whether this process held `ns` before (so a refused acquire means
    /// someone else took it over).
    pub(crate) fn held_before(&self, ns: &NamespaceId) -> bool {
        self.held.lock().unwrap().contains_key(ns)
    }

    /// Drop this process's entry for `ns` without writing the lease row:
    /// the namespace was deleted, and the delete revoked the lease
    /// (`ControlStore::delete_namespace`). The next write takes it afresh.
    pub(crate) fn forget(&self, ns: &NamespaceId) {
        self.held.lock().unwrap().remove(ns);
    }

    /// Snapshot of all namespaces this process currently holds leases on.
    pub(crate) fn held_namespaces(&self) -> Vec<NamespaceId> {
        self.held.lock().unwrap().keys().cloned().collect()
    }

    /// Whether writes to `ns` may go ahead under a lease this process
    /// already holds and that has not expired: always with leases off.
    /// Takes nothing and asks no store.
    pub(crate) fn holds_live(&self, ns: &NamespaceId) -> bool {
        !self.enabled
            || self
                .held
                .lock()
                .unwrap()
                .get(ns)
                .is_some_and(|held| live(held.valid_until, self.ttl, Instant::now()))
    }

    /// The token this process last held for `ns`, if any (even if locally
    /// expired). Used during publication to detect a silent takeover + release
    /// by another holder while this process was paused (#254).
    pub(crate) fn held_token(&self, ns: &NamespaceId) -> Option<u64> {
        self.held.lock().unwrap().get(ns).map(|h| h.token)
    }

    /// Expire the lease row this process has on `ns` under `token`.
    fn release_row(
        &self,
        ns: &NamespaceId,
        token: u64,
        controller: &Controller,
    ) -> Result<(), KoshaError> {
        match &self.backend {
            LeaseBackend::ControlStore => {
                controller
                    .lock()
                    .unwrap()
                    .release_writer_lease(ns, &self.holder, token)
            }
            #[cfg(feature = "postgres")]
            LeaseBackend::Postgres(store) => store.release(ns, &self.holder, token),
        }
    }

    /// Release the lease on one namespace, if this process holds it: for a
    /// lease taken only to fence other writers during a short operation
    /// (the automatic deletion retry, #347), so the renewer does not keep
    /// it and lock the namespace's real writer out. A failed release only
    /// means the lease lapses on its own.
    pub(crate) fn release(&self, ns: &NamespaceId, controller: &Controller) {
        let Some(held) = self.held.lock().unwrap().remove(ns) else {
            return;
        };
        if let Err(error) = self.release_row(ns, held.token, controller) {
            eprintln!(
                "WARN: writer lease release for {} failed: {error}; it lapses on its own",
                ns.0
            );
        }
    }

    /// Release every held lease, on graceful shutdown, so the next writer
    /// takes them at once instead of waiting out the TTL. Returns how many
    /// were released; a failed release only means that lease lapses on its
    /// own.
    pub(crate) fn release_all(&self, controller: &Controller) -> usize {
        let held: Vec<(NamespaceId, Held)> = self.held.lock().unwrap().drain().collect();
        let mut released = 0;
        for (ns, held) in held {
            match self.release_row(&ns, held.token, controller) {
                Ok(()) => released += 1,
                Err(error) => eprintln!(
                    "WARN: writer lease release for {} failed: {error}; it lapses on its own",
                    ns.0
                ),
            }
        }
        released
    }

    /// Renew every held lease once. Returns the namespaces whose lease was
    /// taken over (the caller fences them). A control-plane error leaves
    /// the lease alone; it lapses locally once `valid_until` passes, and
    /// the next write re-takes it.
    pub(crate) fn renew_all(&self, controller: &Controller) -> Vec<NamespaceId> {
        let held: Vec<(NamespaceId, Held)> = self
            .held
            .lock()
            .unwrap()
            .iter()
            .map(|(ns, h)| (ns.clone(), *h))
            .collect();
        let mut lost = Vec::new();
        for (ns, held) in held {
            let started = Instant::now();
            let renewed = match &self.backend {
                LeaseBackend::ControlStore => controller.lock().unwrap().renew_writer_lease(
                    &ns,
                    &self.holder,
                    held.token,
                    self.ttl,
                ),
                #[cfg(feature = "postgres")]
                LeaseBackend::Postgres(store) => {
                    store.renew(&ns, &self.holder, held.token, self.ttl)
                }
            };
            match renewed {
                Ok(true) => {
                    if let Some(h) = self.held.lock().unwrap().get_mut(&ns) {
                        if h.token == held.token {
                            h.valid_until = started + self.ttl;
                        }
                    }
                }
                Ok(false) => lost.push(ns),
                Err(error) => eprintln!(
                    "WARN: writer lease renewal for {} failed: {error}; retrying next tick",
                    ns.0
                ),
            }
        }
        lost
    }
}

/// Prefix for per-namespace compaction leases stored in `kosha.writer_leases`
/// (#254). Keeps multi-replica `indexer` pods from racing each other's merges
/// on the same namespace without colliding with the namespace's writer lease.
const COMPACTION_LEASE_PREFIX: &str = "__compact__/";

pub(crate) fn compaction_lease_id(ns: &NamespaceId) -> NamespaceId {
    NamespaceId(format!("{COMPACTION_LEASE_PREFIX}{}", ns.0))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CompactionLeaseAcquire {
    Acquired,
    HeldByPeer,
    StoreError,
}

impl WriterLeases {
    /// Claim the compaction lease for `ns` so another `indexer` replica skips
    /// it while this pass runs. Distinguishes a lease held by a peer (caller
    /// can move on to the next due namespace) from a control-store error
    /// (caller should end the tick rather than hammer a failing store).
    pub(crate) fn acquire_compaction_lease(
        &self,
        ns: &NamespaceId,
        controller: &Controller,
    ) -> CompactionLeaseAcquire {
        if !self.enabled {
            return CompactionLeaseAcquire::Acquired;
        }
        let lease_id = compaction_lease_id(ns);
        match self.token(&lease_id, controller) {
            Ok(_) => CompactionLeaseAcquire::Acquired,
            Err(KoshaError::Fenced { .. }) => CompactionLeaseAcquire::HeldByPeer,
            Err(error) => {
                eprintln!(
                    "WARN: compaction lease acquire for {} failed: {error}; skipping this tick",
                    ns.0
                );
                CompactionLeaseAcquire::StoreError
            }
        }
    }

    /// Claim the compaction lease for `ns` so another `indexer` replica skips
    /// it while this pass runs. Returns `true` when leases are off or the
    /// lease was acquired; `false` when another indexer holds it or the
    /// control store could not be reached.
    pub(crate) fn try_acquire_compaction_lease(
        &self,
        ns: &NamespaceId,
        controller: &Controller,
    ) -> bool {
        matches!(
            self.acquire_compaction_lease(ns, controller),
            CompactionLeaseAcquire::Acquired
        )
    }

    /// Release the compaction lease for `ns` when a pass finishes.
    pub(crate) fn release_compaction_lease(&self, ns: &NamespaceId, controller: &Controller) {
        if !self.enabled {
            return;
        }
        self.release(&compaction_lease_id(ns), controller);
    }

    /// Claim the layout learner's evaluation lease of `ns` (G2/G3 phase C):
    /// with several indexer (or writer) pods following the same namespaces,
    /// exactly one evaluates and applies at a time; the others skip it this
    /// tick. Its own id, not the compaction lease, so an evaluation never
    /// releases a running pass's lease. `true` when leases are off (one pod).
    pub(crate) fn try_acquire_learner_lease(
        &self,
        ns: &NamespaceId,
        controller: &Controller,
    ) -> bool {
        !self.enabled || self.token(&learner_lease_id(ns), controller).is_ok()
    }

    /// Release the evaluation lease of `ns`.
    pub(crate) fn release_learner_lease(&self, ns: &NamespaceId, controller: &Controller) {
        if self.enabled {
            self.release(&learner_lease_id(ns), controller);
        }
    }
}

/// Prefix of the layout learner's per-namespace evaluation lease.
const LEARNER_LEASE_PREFIX: &str = "__layout_learn__/";

pub(crate) fn learner_lease_id(ns: &NamespaceId) -> NamespaceId {
    NamespaceId(format!("{LEARNER_LEASE_PREFIX}{}", ns.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_parsing() {
        assert!(enabled_from(None));
        assert!(enabled_from(Some("on")));
        assert!(!enabled_from(Some("off")));
        assert!(!enabled_from(Some(" OFF ")));
        assert_eq!(ttl_from(None), DEFAULT_TTL);
        assert_eq!(ttl_from(Some("junk")), DEFAULT_TTL);
        assert_eq!(ttl_from(Some("0")), DEFAULT_TTL);
        assert_eq!(ttl_from(Some("5000")), Duration::from_secs(5));
        assert_eq!(ttl_from(Some("10")), Duration::from_millis(300));
    }

    #[test]
    fn a_second_holder_is_refused_until_the_first_lapses() {
        let controller: Controller = Mutex::new(Box::new(kosha_control::Controller::new()));
        let ttl = Duration::from_millis(300);
        let a = WriterLeases::new(true, ttl, LeaseBackend::ControlStore);
        let b = WriterLeases::new(true, ttl, LeaseBackend::ControlStore);
        assert_ne!(a.holder(), b.holder());
        let ns = NamespaceId("n".into());
        assert_eq!(a.token(&ns, &controller).unwrap(), Some(1));
        assert!(matches!(
            b.token(&ns, &controller),
            Err(KoshaError::Fenced { .. })
        ));
        assert!(a.renew_all(&controller).is_empty());
        std::thread::sleep(ttl + Duration::from_millis(50));
        assert_eq!(b.token(&ns, &controller).unwrap(), Some(2));
        // A's renewal now finds B's token: A lost the namespace.
        assert_eq!(a.renew_all(&controller), vec![ns.clone()]);
        assert!(a.lost(&ns));
        assert!(a.is_fenced(&ns));
        let off = WriterLeases::new(false, ttl, LeaseBackend::ControlStore);
        assert_eq!(off.token(&ns, &controller).unwrap(), None);
    }

    /// A lease within the clock-skew margin of its expiry is not live: the
    /// writer re-takes it before relying on it.
    #[test]
    fn a_lease_within_the_skew_margin_is_not_live() {
        let ttl = Duration::from_secs(30);
        let now = Instant::now();
        assert!(live(now + Duration::from_secs(10), ttl, now));
        assert!(!live(now + Duration::from_secs(2), ttl, now));
        assert!(!live(now + Duration::from_secs(3), ttl, now));
        assert!(!live(now, ttl, now));
        // The margin stays below TTL less the renewal interval.
        assert!(ttl / 10 < ttl - ttl / 3);
    }
}
