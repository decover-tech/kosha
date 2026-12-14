//! Fair search admission across tenants (#341).
//!
//! [`FairSemaphore`] bounds concurrent scoring passes like the single FIFO
//! semaphore it replaces (`KOSHA_MAX_CONCURRENT_SEARCHES`), but waiters
//! queue per tenant and a freed permit goes to the next tenant in a round
//! robin over the tenants that have waiters (deficit round robin: a tenant
//! with weight `w` gets up to `w` permits per turn). One tenant's burst of
//! a hundred queued searches therefore delays another tenant's single
//! search by at most one permit turn, instead of queueing it behind all
//! hundred.
//!
//! Overload still sheds instead of piling up: the total queue is bounded
//! (`KOSHA_SEARCH_QUEUE_DEPTH`), so is each tenant's share of it
//! (`KOSHA_SEARCH_QUEUE_DEPTH_PER_TENANT`), and a waiter gives up after
//! `KOSHA_SEARCH_QUEUE_TIMEOUT_MS`. The caller answers a shed with 429.
//!
//! The total bound is shared fairly too. When the queue is full and the
//! arriving tenant holds less of it than the tenant with the most waiters,
//! that tenant's newest waiter is shed and the arrival queues in its place
//! (drop from the longest queue). So a tenant that fills the whole queue
//! sheds its own requests, not another tenant's; an arrival is refused
//! only when its tenant already has as large a share as anyone.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Mutex;
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use crate::metrics::QueueShed;

/// One tenant's waiters.
#[derive(Debug)]
struct TenantQueue {
    tickets: VecDeque<u64>,
    /// Permits this tenant may still take in its current turn.
    deficit: u32,
    weight: u32,
}

/// The permit bookkeeping, without blocking: [`FairSemaphore`] wraps it in
/// a mutex and a condition variable. Separate so the scheduling order can
/// be tested deterministically.
#[derive(Debug, Default)]
pub(crate) struct Scheduler {
    permits: usize,
    queues: HashMap<String, TenantQueue>,
    /// Tenants with waiters, in round-robin order; the front is served next.
    ring: VecDeque<String>,
    /// Tickets handed a permit whose waiter has not claimed it yet.
    granted: HashSet<u64>,
    /// Tickets shed to make room for another tenant (see
    /// [`Self::evict_for`]) whose waiter has not noticed yet.
    evicted: HashSet<u64>,
    next_ticket: u64,
    /// Queued plus granted-but-unclaimed tickets, plus held places.
    waiters: usize,
    /// Queue places held per tenant by requests not yet queued for a
    /// permit (RC5: a search waiting for live memory, see
    /// [`FairSemaphore::reserve_place`]), by id, oldest first. They count
    /// toward the queue bounds and can be shed for another tenant like a
    /// queued ticket, but are never granted a permit. Ordered so the
    /// choice of whom to shed does not depend on hash order.
    held: BTreeMap<String, Vec<u64>>,
}

impl Scheduler {
    pub(crate) fn new(permits: usize) -> Self {
        Self {
            permits,
            ..Self::default()
        }
    }

    /// Take a permit at once if one is free and nobody is waiting.
    fn try_take(&mut self) -> bool {
        if self.permits > 0 && self.waiters == 0 {
            self.permits -= 1;
            return true;
        }
        false
    }

    fn tenant_waiters(&self, tenant: &str) -> usize {
        self.queues.get(tenant).map_or(0, |q| q.tickets.len())
            + self.held.get(tenant).map_or(0, Vec::len)
    }

    /// Hold a queue place for `tenant` without queueing for a permit;
    /// returns its id (drawn from the ticket sequence, so places and
    /// tickets are ordered by arrival together).
    fn hold(&mut self, tenant: &str) -> u64 {
        let id = self.next_ticket;
        self.next_ticket += 1;
        self.waiters += 1;
        self.held.entry(tenant.to_string()).or_default().push(id);
        id
    }

    /// Give back the place `id` [`Self::hold`] took. `false` if it was
    /// shed for another tenant meanwhile ([`Self::evict_for`]).
    fn unhold(&mut self, tenant: &str, id: u64) -> bool {
        if self.evicted.remove(&id) {
            return false;
        }
        if let Some(places) = self.held.get_mut(tenant) {
            if let Some(pos) = places.iter().position(|p| *p == id) {
                places.remove(pos);
                self.waiters -= 1;
            }
            if places.is_empty() {
                self.held.remove(tenant);
            }
        }
        true
    }

    /// Queue a waiter for `tenant`; returns its ticket.
    pub(crate) fn enqueue(&mut self, tenant: &str, weight: u32) -> u64 {
        let ticket = self.next_ticket;
        self.next_ticket += 1;
        self.waiters += 1;
        match self.queues.get_mut(tenant) {
            Some(q) => {
                q.weight = weight.max(1);
                q.tickets.push_back(ticket);
            }
            None => {
                self.queues.insert(
                    tenant.to_string(),
                    TenantQueue {
                        tickets: VecDeque::from([ticket]),
                        deficit: 0,
                        weight: weight.max(1),
                    },
                );
                self.ring.push_back(tenant.to_string());
            }
        }
        ticket
    }

    /// Hand free permits to waiters, round robin across tenants. Returns
    /// whether any permit was granted.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn dispatch(&mut self) -> bool {
        let mut granted = Vec::new();
        self.dispatch_into(&mut granted);
        !granted.is_empty()
    }

    /// Hand free permits to waiters, round robin across tenants, pushing each
    /// newly granted ticket onto `out` for targeted wakeup (#988).
    fn dispatch_into(&mut self, out: &mut Vec<u64>) {
        while self.permits > 0 {
            let Some(tenant) = self.ring.front().cloned() else {
                break;
            };
            let Some(queue) = self.queues.get_mut(&tenant) else {
                self.ring.pop_front();
                continue;
            };
            let Some(ticket) = queue.tickets.pop_front() else {
                self.queues.remove(&tenant);
                self.ring.pop_front();
                continue;
            };
            if queue.deficit == 0 {
                queue.deficit = queue.weight;
            }
            queue.deficit -= 1;
            self.permits -= 1;
            self.granted.insert(ticket);
            out.push(ticket);
            if queue.tickets.is_empty() {
                self.queues.remove(&tenant);
                self.ring.pop_front();
            } else if queue.deficit == 0 {
                self.ring.rotate_left(1);
            }
        }
    }

    /// Make room in a full queue for an arrival from `tenant`: shed the
    /// newest waiter of the tenant with the most waiters, if that tenant
    /// would still have at least as many waiting as `tenant` afterwards.
    /// Returns whether a place was freed.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn evict_for(&mut self, tenant: &str) -> bool {
        self.evict_for_ticket(tenant).is_some()
    }

    /// Like [`Self::evict_for`], returning the evicted ticket for targeted
    /// wakeup (#988).
    fn evict_for_ticket(&mut self, tenant: &str) -> Option<u64> {
        let mine = self.tenant_waiters(tenant);
        // Ties go to the tenant earliest in the ring, so the choice does
        // not depend on hash order.
        // Held places count like queued tickets (RC5), so a tenant whose
        // searches wait for memory holds the queue exactly as it would
        // waiting for a slot.
        let mut longest: Option<(&String, usize)> = None;
        let held_only = self.held.keys().filter(|t| !self.queues.contains_key(*t));
        for name in self.ring.iter().chain(held_only) {
            let len = self.tenant_waiters(name);
            if longest.is_none_or(|(_, best)| len > best) {
                longest = Some((name, len));
            }
        }
        let (name, len) = longest?;
        // `len - 1 >= mine + 1`: otherwise the two would only swap places.
        if name == tenant || len < mine + 2 {
            return None;
        }
        let name = name.clone();
        // Shed its newest waiter, queued or held.
        let newest_queued = self
            .queues
            .get(&name)
            .and_then(|q| q.tickets.back().copied());
        let newest_held = self.held.get(&name).and_then(|p| p.last().copied());
        let ticket = if newest_held > newest_queued {
            let places = self.held.get_mut(&name)?;
            let id = places.pop()?;
            if places.is_empty() {
                self.held.remove(&name);
            }
            id
        } else {
            self.queues.get_mut(&name)?.tickets.pop_back()?
        };
        self.waiters -= 1;
        self.evicted.insert(ticket);
        Some(ticket)
    }

    /// Whether `ticket` was shed by [`Self::evict_for`].
    fn take_evicted(&mut self, ticket: u64) -> bool {
        self.evicted.remove(&ticket)
    }

    /// Whether `ticket` holds a granted permit; if so the caller owns it.
    pub(crate) fn claim(&mut self, ticket: u64) -> bool {
        if self.granted.remove(&ticket) {
            self.waiters -= 1;
            return true;
        }
        false
    }

    /// Withdraw `ticket` (its waiter timed out). `true` if a permit had
    /// already been granted to it, which the caller now owns.
    fn cancel(&mut self, tenant: &str, ticket: u64) -> bool {
        if self.claim(ticket) {
            return true;
        }
        if let Some(queue) = self.queues.get_mut(tenant) {
            if let Some(pos) = queue.tickets.iter().position(|t| *t == ticket) {
                queue.tickets.remove(pos);
                self.waiters -= 1;
            }
            if queue.tickets.is_empty() {
                self.queues.remove(tenant);
                self.ring.retain(|t| t != tenant);
            }
        }
        false
    }

    /// Return a permit and hand it on. Returns whether it was granted.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn release(&mut self) -> bool {
        self.permits += 1;
        self.dispatch()
    }

    /// Return a permit and hand it on, pushing any newly granted tickets onto
    /// `out` for targeted wakeup (#988).
    fn release_into(&mut self, out: &mut Vec<u64>) {
        self.permits += 1;
        self.dispatch_into(out);
    }
}

struct FairState {
    scheduler: Scheduler,
    /// Per-ticket waiter threads for O(1) targeted wakeups (`Thread::unpark`),
    /// avoiding `Condvar::notify_all` thundering-herd wakeups under high
    /// concurrency (#988).
    wakers: HashMap<u64, Thread>,
}

/// A counting semaphore whose waiters are served fairly across tenants.
/// See the module doc.
pub(crate) struct FairSemaphore {
    state: Mutex<FairState>,
    /// Permits in all (free + held), for the shed log line.
    permits: usize,
    /// Max requests waiting in all. `0` = unbounded.
    max_waiters: usize,
    /// Max requests one tenant may have waiting. `0` = only `max_waiters`.
    max_waiters_per_tenant: usize,
    /// How long a request may wait before being shed. `None` = forever.
    wait_timeout: Option<Duration>,
}

impl FairSemaphore {
    pub(crate) fn new(
        permits: usize,
        max_waiters: usize,
        max_waiters_per_tenant: usize,
        wait_timeout: Option<Duration>,
    ) -> Self {
        Self {
            state: Mutex::new(FairState {
                scheduler: Scheduler::new(permits),
                wakers: HashMap::new(),
            }),
            permits,
            max_waiters,
            max_waiters_per_tenant,
            wait_timeout,
        }
    }

    /// Acquire a permit for `tenant`, waiting in its queue, or shed (`Err`)
    /// when the queue (total or the tenant's) is full or the wait times
    /// out. `weight` is the tenant's share per round-robin turn.
    /// Search handlers use [`Self::reserve_place`] then [`QueuePlace::acquire`] (RC5).
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn try_acquire(
        &self,
        tenant: &str,
        weight: u32,
    ) -> Result<FairPermit<'_>, QueueShed> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.scheduler.try_take() {
            return Ok(FairPermit { sem: self });
        }
        let to_wake = self.make_room(&mut st, tenant)?;
        self.enqueue_and_wait(st, tenant, weight, to_wake)
    }

    /// Hold a place in `tenant`'s queue without queueing for a permit yet,
    /// or shed (`Err`) at once exactly when [`Self::try_acquire`] would
    /// (RC5). A search takes this before it waits for live memory, so a
    /// search the queue would shed is shed before it reserves or evicts
    /// any memory, and searches waiting for memory count toward the queue
    /// bounds. [`QueuePlace::acquire`] then queues for the permit.
    pub(crate) fn reserve_place(&self, tenant: &str) -> Result<QueuePlace<'_>, QueueShed> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let to_wake = self.make_room(&mut st, tenant)?;
        let id = st.scheduler.hold(tenant);
        drop(st);
        for t in to_wake {
            t.unpark();
        }
        Ok(QueuePlace {
            sem: self,
            tenant: tenant.to_string(),
            id,
            held: true,
        })
    }

    /// The queue bounds for one more waiter of `tenant`: `Err` to shed it,
    /// else the waiter (if any) shed to make room, to wake.
    fn make_room(&self, st: &mut FairState, tenant: &str) -> Result<Vec<Thread>, QueueShed> {
        // Fast-fail on a saturated queue: waiting only to time out later
        // would burn the client's deadline for nothing.
        if self.max_waiters_per_tenant > 0
            && st.scheduler.tenant_waiters(tenant) >= self.max_waiters_per_tenant
        {
            return Err(QueueShed::TenantFull);
        }
        let mut to_wake: Vec<Thread> = Vec::new();
        if self.max_waiters > 0 && st.scheduler.waiters >= self.max_waiters {
            // Full: take a place from the tenant holding the most of the
            // queue, unless this tenant already holds as much.
            let Some(evicted) = st.scheduler.evict_for_ticket(tenant) else {
                return Err(QueueShed::Full);
            };
            if let Some(t) = st.wakers.remove(&evicted) {
                to_wake.push(t);
            }
        }
        Ok(to_wake)
    }

    /// Queue `tenant` (room already made) and wait for a permit.
    fn enqueue_and_wait(
        &self,
        mut st: std::sync::MutexGuard<'_, FairState>,
        tenant: &str,
        weight: u32,
        mut to_wake: Vec<Thread>,
    ) -> Result<FairPermit<'_>, QueueShed> {
        let (ticket, to_wake) = {
            let ticket = st.scheduler.enqueue(tenant, weight);
            let mut granted = Vec::new();
            st.scheduler.dispatch_into(&mut granted);
            for t_id in granted {
                if t_id != ticket {
                    if let Some(t) = st.wakers.remove(&t_id) {
                        to_wake.push(t);
                    }
                }
            }
            if st.scheduler.claim(ticket) {
                drop(st);
                for t in to_wake {
                    t.unpark();
                }
                return Ok(FairPermit { sem: self });
            }
            st.wakers.insert(ticket, thread::current());
            drop(st);
            (ticket, to_wake)
        };
        for t in to_wake {
            t.unpark();
        }

        let deadline = self.wait_timeout.map(|t| Instant::now() + t);
        loop {
            match deadline {
                None => thread::park(),
                Some(d) => {
                    let now = Instant::now();
                    if now < d {
                        thread::park_timeout(d - now);
                    }
                }
            }
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.scheduler.claim(ticket) {
                st.wakers.remove(&ticket);
                return Ok(FairPermit { sem: self });
            }
            if st.scheduler.take_evicted(ticket) {
                st.wakers.remove(&ticket);
                return Err(QueueShed::Full);
            }
            if let Some(d) = deadline {
                if Instant::now() >= d {
                    st.wakers.remove(&ticket);
                    return if st.scheduler.cancel(tenant, ticket) {
                        Ok(FairPermit { sem: self })
                    } else {
                        Err(QueueShed::Timeout)
                    };
                }
            }
            // Ensure our waker stays registered across any spurious wakeups.
            st.wakers.entry(ticket).or_insert_with(thread::current);
        }
    }

    /// Max requests one tenant may have waiting (`0` = no per-tenant cap).
    pub(crate) fn max_waiters_per_tenant(&self) -> usize {
        self.max_waiters_per_tenant
    }

    /// The queue as a shed sees it, for its log line (shed path only):
    /// permits in all, permits held, requests waiting in all and in
    /// `tenant`'s queue.
    pub(crate) fn shed_snapshot(&self, tenant: &str) -> ShedSnapshot {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        ShedSnapshot {
            permits: self.permits,
            in_use: self.permits.saturating_sub(st.scheduler.permits),
            waiters: st.scheduler.waiters,
            tenant_waiters: st.scheduler.tenant_waiters(tenant),
        }
    }

    /// How long a request may wait before it is shed (`None` = forever).
    pub(crate) fn wait_timeout(&self) -> Option<Duration> {
        self.wait_timeout
    }

    /// Requests waiting for a permit right now (`kosha_search_queue_depth`).
    pub(crate) fn waiters(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .scheduler
            .waiters
    }
}

/// See [`FairSemaphore::shed_snapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ShedSnapshot {
    pub(crate) permits: usize,
    pub(crate) in_use: usize,
    pub(crate) waiters: usize,
    pub(crate) tenant_waiters: usize,
}

/// A place held in a tenant's queue by [`FairSemaphore::reserve_place`];
/// dropping it unused gives the place back.
pub(crate) struct QueuePlace<'a> {
    sem: &'a FairSemaphore,
    tenant: String,
    id: u64,
    held: bool,
}

impl<'a> QueuePlace<'a> {
    /// Queue for a permit in the held place: no queue-bound shed (the place
    /// is already counted), only the wait timeout — or `Full` at once if
    /// the place was shed for another tenant meanwhile.
    pub(crate) fn acquire(mut self, weight: u32) -> Result<FairPermit<'a>, QueueShed> {
        let sem = self.sem;
        let mut st = sem.state.lock().unwrap_or_else(|e| e.into_inner());
        self.held = false;
        if !st.scheduler.unhold(&self.tenant, self.id) {
            return Err(QueueShed::Full);
        }
        if st.scheduler.try_take() {
            return Ok(FairPermit { sem });
        }
        sem.enqueue_and_wait(st, &self.tenant, weight, Vec::new())
    }
}

impl Drop for QueuePlace<'_> {
    fn drop(&mut self) {
        if self.held {
            self.sem
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .scheduler
                .unhold(&self.tenant, self.id);
        }
    }
}

/// A held search permit; dropping it hands the permit to the next tenant.
pub(crate) struct FairPermit<'a> {
    sem: &'a FairSemaphore,
}

impl Drop for FairPermit<'_> {
    fn drop(&mut self) {
        let to_wake: Vec<Thread> = {
            let mut st = self.sem.state.lock().unwrap_or_else(|e| e.into_inner());
            let mut granted = Vec::new();
            st.scheduler.release_into(&mut granted);
            granted
                .into_iter()
                .filter_map(|ticket| st.wakers.remove(&ticket))
                .collect()
        };
        for t in to_wake {
            t.unpark();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    /// RC5: a tenant's places held while its searches wait for memory are
    /// shed for another tenant exactly as its queued tickets would be: the
    /// newcomer takes the newest one, whose holder then gets `Full`.
    #[test]
    fn held_places_are_shed_for_a_tenant_holding_less_of_the_queue() {
        let sem = FairSemaphore::new(1, 3, 0, Some(Duration::from_millis(1)));
        let _permit = sem.try_acquire("other", 1).unwrap();
        let places: Vec<_> = (0..3)
            .map(|_| sem.reserve_place("noisy").unwrap())
            .collect();
        assert_eq!(sem.waiters(), 3);
        // Before: every other tenant's arrival was shed `Full`.
        let quiet = sem
            .reserve_place("quiet")
            .expect("takes noisy's newest place");
        assert_eq!(sem.waiters(), 3);
        let mut places = places.into_iter();
        let (oldest, middle, newest) = (
            places.next().unwrap(),
            places.next().unwrap(),
            places.next().unwrap(),
        );
        assert!(matches!(newest.acquire(1), Err(QueueShed::Full)));
        assert_eq!(sem.waiters(), 3, "the shed place was already given up");
        // The others keep their places (and time out on the held permit).
        assert!(matches!(oldest.acquire(1), Err(QueueShed::Timeout)));
        drop(middle);
        drop(quiet);
        assert_eq!(sem.waiters(), 0);

        // Mixed: the newest of queued tickets and held places goes.
        let mut s = Scheduler::new(0);
        let queued = s.enqueue("noisy", 1);
        let place = s.hold("noisy");
        assert!(place > queued);
        assert_eq!(s.evict_for_ticket("quiet"), Some(place));
        assert!(!s.unhold("noisy", place), "its holder learns it was shed");
        assert_eq!(s.waiters, 1);
    }

    /// RC5: a held place counts toward both queue bounds and sheds exactly
    /// when a queued waiter would; dropping it gives the place back; it is
    /// never granted a permit until it queues.
    #[test]
    fn reserved_place_counts_toward_the_queue_bounds() {
        let sem = FairSemaphore::new(1, 2, 1, Some(Duration::from_millis(1)));
        let place = sem.reserve_place("a").unwrap();
        assert_eq!(sem.waiters(), 1);
        assert!(matches!(sem.reserve_place("a"), Err(QueueShed::TenantFull)));
        assert!(matches!(
            sem.try_acquire("a", 1),
            Err(QueueShed::TenantFull)
        ));
        let other = sem.reserve_place("b").unwrap();
        assert!(matches!(sem.reserve_place("c"), Err(QueueShed::Full)));
        drop(other);
        drop(place);
        assert_eq!(sem.waiters(), 0);

        // The free permit was never handed to the held place: it queues
        // for it, and gets it.
        let place = sem.reserve_place("a").unwrap();
        let permit = place.acquire(1).unwrap();
        assert_eq!(sem.waiters(), 0);
        // With the permit held, a place queues and times out.
        let place = sem.reserve_place("b").unwrap();
        assert!(matches!(place.acquire(1), Err(QueueShed::Timeout)));
        assert_eq!(sem.waiters(), 0);
        drop(permit);
        assert!(sem.try_acquire("c", 1).is_ok());
    }

    /// Release permits one at a time and return the tickets in the order
    /// they were granted.
    fn drain(s: &mut Scheduler, tickets: &[(u64, &str)]) -> Vec<String> {
        let mut order = Vec::new();
        for _ in 0..tickets.len() {
            s.release();
            let granted: Vec<u64> = s.granted.iter().copied().collect();
            assert_eq!(granted.len(), 1, "one permit, one grant");
            let ticket = granted[0];
            assert!(s.claim(ticket));
            s.permits = 0; // the claimant holds it until the next release
            let tenant = tickets.iter().find(|(t, _)| *t == ticket).unwrap().1;
            order.push(tenant.to_string());
        }
        order
    }

    #[test]
    fn a_flood_does_not_delay_another_tenant_beyond_one_turn() {
        let mut s = Scheduler::new(0);
        let mut tickets = Vec::new();
        for _ in 0..100 {
            tickets.push((s.enqueue("flood", 1), "flood"));
        }
        tickets.push((s.enqueue("quiet", 1), "quiet"));
        let order = drain(&mut s, &tickets);
        let pos = order.iter().position(|t| t == "quiet").unwrap();
        assert!(pos <= 1, "quiet tenant served at position {pos}");
        assert_eq!(order.iter().filter(|t| *t == "flood").count(), 100);
        assert_eq!(s.waiters, 0);
        assert!(s.ring.is_empty() && s.queues.is_empty());
    }

    #[test]
    fn round_robin_alternates_and_weights_scale_turns() {
        let mut s = Scheduler::new(0);
        let mut tickets = Vec::new();
        for _ in 0..3 {
            tickets.push((s.enqueue("a", 1), "a"));
        }
        for _ in 0..3 {
            tickets.push((s.enqueue("b", 1), "b"));
        }
        assert_eq!(drain(&mut s, &tickets), ["a", "b", "a", "b", "a", "b"]);

        let mut s = Scheduler::new(0);
        let mut tickets = Vec::new();
        for _ in 0..6 {
            tickets.push((s.enqueue("heavy", 2), "heavy"));
        }
        for _ in 0..3 {
            tickets.push((s.enqueue("light", 1), "light"));
        }
        assert_eq!(
            drain(&mut s, &tickets),
            ["heavy", "heavy", "light", "heavy", "heavy", "light", "heavy", "heavy", "light"]
        );
    }

    #[test]
    fn cancel_withdraws_a_waiter_and_keeps_the_ring_consistent() {
        let mut s = Scheduler::new(0);
        let a = s.enqueue("a", 1);
        let b = s.enqueue("b", 1);
        assert!(!s.cancel("a", a));
        assert_eq!(s.waiters, 1);
        assert_eq!(s.ring, ["b"]);
        assert!(s.release());
        // Granted before its waiter gave up: cancel hands it over.
        assert!(s.cancel("b", b));
        assert_eq!(s.waiters, 0);
    }

    #[test]
    fn quiet_tenant_is_served_within_one_permit_turn_under_real_threads() {
        let sem = Arc::new(FairSemaphore::new(1, 0, 0, None));
        let held = sem.try_acquire("flood", 1).unwrap();
        let served = Arc::new(Mutex::new(Vec::<String>::new()));
        let mut handles = Vec::new();
        for _ in 0..100 {
            let (sem, served) = (Arc::clone(&sem), Arc::clone(&served));
            handles.push(std::thread::spawn(move || {
                let _p = sem.try_acquire("flood", 1).unwrap();
                served.lock().unwrap().push("flood".into());
            }));
        }
        let t0 = Instant::now();
        while sem.waiters() < 100 && t0.elapsed() < Duration::from_secs(10) {
            std::thread::yield_now();
        }
        assert_eq!(sem.waiters(), 100);
        let quiet = {
            let (sem, served) = (Arc::clone(&sem), Arc::clone(&served));
            std::thread::spawn(move || {
                let _p = sem.try_acquire("quiet", 1).unwrap();
                served.lock().unwrap().push("quiet".into());
            })
        };
        while sem.waiters() < 101 && t0.elapsed() < Duration::from_secs(10) {
            std::thread::yield_now();
        }
        drop(held);
        for h in handles {
            h.join().unwrap();
        }
        quiet.join().unwrap();
        let served = served.lock().unwrap();
        let pos = served.iter().position(|t| t == "quiet").unwrap();
        assert!(pos <= 1, "quiet served at {pos} of {}", served.len());
    }

    #[test]
    fn full_queues_shed_at_once_and_waiters_time_out() {
        // The 10M vector namespace's failure mode: arrivals queued for two
        // minutes behind a saturated disk. Overload must shed, not queue.
        let sem = Arc::new(FairSemaphore::new(1, 2, 0, Some(Duration::from_millis(50))));
        let held = sem.try_acquire("t", 1).expect("first acquire must succeed");
        let mut waiting = Vec::new();
        for _ in 0..2 {
            let s = Arc::clone(&sem);
            waiting.push(std::thread::spawn(move || s.try_acquire("t", 1).is_ok()));
        }
        let t0 = Instant::now();
        while sem.waiters() < 2 && t0.elapsed() < Duration::from_secs(2) {
            std::thread::yield_now();
        }
        assert_eq!(sem.waiters(), 2, "both waiters should be queued");
        let t = Instant::now();
        // Same tenant: nobody holds more of the queue to take a place from.
        assert!(matches!(sem.try_acquire("t", 1), Err(QueueShed::Full)));
        assert!(
            t.elapsed() < Duration::from_millis(40),
            "shed must be immediate"
        );
        for h in waiting {
            assert!(!h.join().unwrap(), "queued waiter should time out");
        }
        assert_eq!(sem.waiters(), 0);
        drop(held);
        assert!(
            sem.try_acquire("t", 1).is_ok(),
            "a freed permit is acquirable"
        );
    }

    #[test]
    fn a_full_queue_evicts_from_the_longest_tenant_queue() {
        let mut s = Scheduler::new(0);
        let flood: Vec<u64> = (0..4).map(|_| s.enqueue("flood", 1)).collect();
        // The flooder itself gets no place from its own queue.
        assert!(!s.evict_for("flood"));
        // Another tenant takes the flooder's newest place.
        assert!(s.evict_for("quiet"));
        assert_eq!(s.waiters, 3);
        assert!(s.take_evicted(flood[3]));
        assert!(!s.take_evicted(flood[3]), "reported once");
        s.enqueue("quiet", 1);
        // flood 3, quiet 1: one more swap leaves 2 and 2.
        assert!(s.evict_for("quiet"));
        assert!(s.take_evicted(flood[2]));
        s.enqueue("quiet", 1);
        // Equal shares: nobody is evicted, in either direction.
        assert!(!s.evict_for("quiet"));
        assert!(!s.evict_for("flood"));
        assert_eq!(s.waiters, 4);
        // The evicted tickets are gone from the queue: only live ones are
        // granted.
        let mut granted = 0;
        while s.release() {
            let t: Vec<u64> = s.granted.iter().copied().collect();
            assert!(!flood[2..].contains(&t[0]));
            assert!(s.claim(t[0]));
            s.permits = 0;
            granted += 1;
        }
        assert_eq!(granted, 4);
        assert_eq!(s.waiters, 0);
        assert!(s.ring.is_empty() && s.queues.is_empty() && s.evicted.is_empty());

        // 2 against 1 would only swap places: no eviction.
        let mut s = Scheduler::new(0);
        s.enqueue("a", 1);
        s.enqueue("a", 1);
        s.enqueue("b", 1);
        assert!(!s.evict_for("b"));
        // 2 against 0 leaves 1 and 1.
        assert!(s.evict_for("c"));
    }

    /// The pod-wide queue bound must not let one tenant starve another
    /// (#341): a tenant that fills every permit and the whole queue sheds
    /// its own waiters when another tenant arrives.
    #[test]
    fn a_tenant_filling_the_whole_queue_does_not_shed_another_tenant() {
        let sem = Arc::new(FairSemaphore::new(2, 4, 0, Some(Duration::from_secs(30))));
        let held: Vec<_> = (0..2)
            .map(|_| sem.try_acquire("flood", 1).unwrap())
            .collect();
        let flooders: Vec<_> = (0..4)
            .map(|_| {
                let s = Arc::clone(&sem);
                std::thread::spawn(move || s.try_acquire("flood", 1).map(drop))
            })
            .collect();
        let t0 = Instant::now();
        while sem.waiters() < 4 && t0.elapsed() < Duration::from_secs(10) {
            std::thread::yield_now();
        }
        assert_eq!(sem.waiters(), 4, "the flooder fills the queue");
        // The flooder's own next request is shed: its share is the largest.
        assert!(matches!(sem.try_acquire("flood", 1), Err(QueueShed::Full)));

        let quiet = {
            let s = Arc::clone(&sem);
            std::thread::spawn(move || s.try_acquire("quiet", 1).map(drop))
        };
        // The quiet tenant queues; one flood waiter is shed for it at once,
        // long before the 30s wait timeout.
        let mut results = Vec::new();
        let mut flooders = flooders;
        while results.is_empty() && t0.elapsed() < Duration::from_secs(10) {
            if let Some(i) = flooders.iter().position(|h| h.is_finished()) {
                results.push(flooders.swap_remove(i).join().unwrap());
            } else {
                std::thread::yield_now();
            }
        }
        assert!(
            matches!(results.first(), Some(Err(QueueShed::Full))),
            "one flood waiter is shed: {results:?}"
        );
        assert_eq!(sem.waiters(), 4, "the queue stays at its bound");
        drop(held);
        assert!(quiet.join().unwrap().is_ok(), "the quiet tenant is served");
        for h in flooders {
            assert!(h.join().unwrap().is_ok(), "the remaining flood waiters run");
        }
        assert_eq!(sem.waiters(), 0);
    }

    #[test]
    fn per_tenant_cap_sheds_only_that_tenant() {
        let sem = Arc::new(FairSemaphore::new(
            1,
            0,
            1,
            Some(Duration::from_millis(200)),
        ));
        let held = sem.try_acquire("a", 1).unwrap();
        let first = {
            let s = Arc::clone(&sem);
            std::thread::spawn(move || s.try_acquire("a", 1).is_ok())
        };
        let t0 = Instant::now();
        while sem.waiters() < 1 && t0.elapsed() < Duration::from_secs(2) {
            std::thread::yield_now();
        }
        assert!(matches!(
            sem.try_acquire("a", 1),
            Err(QueueShed::TenantFull)
        ));
        let other = {
            let s = Arc::clone(&sem);
            std::thread::spawn(move || s.try_acquire("b", 1).is_ok())
        };
        while sem.waiters() < 2 && t0.elapsed() < Duration::from_secs(2) {
            std::thread::yield_now();
        }
        drop(held);
        assert!(first.join().unwrap());
        assert!(other.join().unwrap());
    }

    /// The shed log line's queue figures: permits held and waiting, in all
    /// and for the shed tenant.
    #[test]
    fn shed_snapshot_reports_the_queue_a_shed_saw() {
        let sem = FairSemaphore::new(1, 1, 0, Some(Duration::from_millis(1)));
        let held = sem.try_acquire("a", 1).expect("a free permit");
        assert_eq!(
            sem.shed_snapshot("b"),
            ShedSnapshot {
                permits: 1,
                in_use: 1,
                waiters: 0,
                tenant_waiters: 0
            }
        );
        assert!(matches!(sem.try_acquire("b", 1), Err(QueueShed::Timeout)));
        assert_eq!(sem.wait_timeout(), Some(Duration::from_millis(1)));
        drop(held);
        assert_eq!(sem.shed_snapshot("b").in_use, 0);
    }

    #[test]
    fn targeted_wakeups_complete_under_32_thread_contention_without_leaking_wakers() {
        let sem = Arc::new(FairSemaphore::new(4, 128, 0, Some(Duration::from_secs(5))));
        let handles: Vec<_> = (0..32)
            .map(|i| {
                let s = Arc::clone(&sem);
                std::thread::spawn(move || {
                    let tenant = format!("t{}", i % 4);
                    for _ in 0..20 {
                        let _permit = s.try_acquire(&tenant, 1).expect("acquired within timeout");
                        std::thread::yield_now();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(sem.waiters(), 0);
        let st = sem.state.lock().unwrap();
        assert!(st.wakers.is_empty(), "all wakers cleaned up");
        assert_eq!(st.scheduler.permits, 4);
    }
}
