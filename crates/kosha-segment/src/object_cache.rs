//! Optional shared retention for independently reloadable reader objects.
//! One ordered index doubles as the CLOCK ring. Owner ranges make teardown
//! proportional to that reader's objects, with no stale clock records.
use super::{PostingsCache, PostingsCacheCounters, SharedAccount, VECTOR_POSTINGS_COUNTERS};
use kosha_core::tenancy::TenantShares;
use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock};

// The ordinal is local to a unique cache instance. For vectors it
// includes the column slot, just like SegmentReader::vector_cache_key.
type Key = (u64, usize);

#[derive(Clone, Copy)]
pub(super) enum Kind {
    Scoring,
    Dictionary,
    Vector,
    #[cfg(test)]
    Test,
}

struct Entry {
    value: Arc<dyn Any + Send + Sync>,
    referenced: AtomicBool,
    tenant: Arc<str>,
    scope: u64,
    bytes: usize,
    counters: &'static PostingsCacheCounters,
}

#[derive(Default)]
struct State {
    entries: BTreeMap<Key, Entry>,
    hand: Key,
    tenants: HashMap<Arc<str>, usize>,
    scopes: HashMap<u64, usize>,
}

fn debit<K: Eq + std::hash::Hash>(map: &mut HashMap<K, usize>, key: &K, bytes: usize) {
    let n = map.get_mut(key).unwrap();
    *n -= bytes;
    if *n == 0 {
        map.remove(key);
    }
}
impl State {
    fn remove(&mut self, key: Key) -> Entry {
        let e = self.entries.remove(&key).unwrap();
        debit(&mut self.tenants, &e.tenant, e.bytes);
        debit(&mut self.scopes, &e.scope, e.bytes);
        e.counters.release_bytes(e.bytes);
        e
    }
    // Skip pins under the exclusive index lock. No caller can acquire a
    // new lease between the reference count check and removal.
    fn sweep(
        &mut self,
        needed: usize,
        mut eligible: impl FnMut(&Entry, usize) -> bool,
    ) -> Vec<Entry> {
        let mut gone = Vec::new();
        let mut freed = 0;
        for _ in 0..(2 * self.entries.len()).min(4096) {
            if freed >= needed {
                break;
            }
            let Some((&key, e)) = self
                .entries
                .range((Excluded(self.hand), Unbounded))
                .next()
                .or_else(|| self.entries.first_key_value())
            else {
                break;
            };
            self.hand = key;
            if Arc::strong_count(&e.value) != 1
                || !eligible(e, self.tenants[&e.tenant])
                || e.referenced.swap(false, Relaxed)
            {
                continue;
            }
            freed += e.bytes;
            e.counters.evictions.fetch_add(1, Relaxed);
            gone.push(self.remove(key));
        }
        gone
    }
}

/// Owned by the query engine. Entries retain accounts, so accounts must
/// only hold weak references back to this pool.
pub struct ObjectPool {
    limit: usize,
    scoring_cap: usize,
    dictionary_cap: usize,
    vector_cap: usize,
    live: Arc<AtomicUsize>,
    state: RwLock<State>,
    planner: Mutex<()>,
    shares: RwLock<TenantShares>,
    vector_history: PostingsCache<Key, ()>,
    bypasses: AtomicU64,
}

impl ObjectPool {
    pub fn new(limit: usize) -> Self {
        let cap = |setting: &str| {
            std::env::var(setting)
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(limit)
                .min(limit)
        };
        let vector_cap = cap("KOSHA_VECTOR_POSTINGS_CACHE_MAX_BYTES");
        Self {
            limit,
            scoring_cap: cap("KOSHA_POSTINGS_CACHE_MAX_BYTES"),
            dictionary_cap: cap("KOSHA_DICT_BLOCK_CACHE_MAX_BYTES"),
            vector_cap,
            live: Arc::default(),
            state: RwLock::new(State::default()),
            planner: Mutex::new(()),
            shares: RwLock::new(TenantShares::from_env()),
            vector_history: PostingsCache::new(vector_cap, None, &VECTOR_POSTINGS_COUNTERS),
            bypasses: AtomicU64::new(0),
        }
    }
    pub fn set_shares(&self, shares: TenantShares) {
        *self.shares.write().unwrap() = shares;
    }
    pub fn live_bytes(&self) -> usize {
        self.live.load(Relaxed)
    }
    pub fn bypasses(&self) -> u64 {
        self.bypasses.load(Relaxed)
    }
    /// For query admission only. An unrestricted sweep corresponds to
    /// Room. For stricter admission modes restrict removal to the caller.
    pub fn reclaim(&self, bytes: u64, tenant: Option<&str>) -> u64 {
        let shares = self.shares.read().unwrap().clone();
        let mut st = self.state.write().unwrap();
        let mut gone = Vec::new();
        let mut remaining = bytes as usize;
        if tenant.is_none() && st.tenants.len() > 1 {
            // Reclaim excess first, even if most of the pool is empty.
            // Admission is under *ledger* pressure, so apportion the
            // current working set, not the configured pool limit.
            let usage: Vec<_> = st.tenants.iter().map(|(t, n)| (&**t, *n as u64)).collect();
            let total = usage.iter().map(|(_, n)| *n).sum();
            let targets: HashMap<_, _> = shares
                .shares(total, &usage)
                .into_iter()
                .map(|(t, n)| (t.to_owned(), n as usize))
                .collect();
            gone = st.sweep(remaining, |e, n| n > targets[&*e.tenant]);
            remaining = remaining.saturating_sub(gone.iter().map(|e| e.bytes).sum());
        }
        gone.extend(st.sweep(remaining, |e, _| tenant.is_none_or(|t| t == &*e.tenant)));
        drop(st);
        let released = gone.iter().map(|e| e.bytes as u64).sum();
        drop(gone);
        released
    }
}

impl Drop for ObjectPool {
    fn drop(&mut self) {
        for e in self
            .state
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .values()
        {
            e.counters.release_bytes(e.bytes);
        }
    }
}

// Embedded in the decoded value, so reader teardown cannot release a
// still-leased object's ledger charge. Never holds the pool itself.
pub(super) struct Charge {
    account: SharedAccount,
    live: Arc<AtomicUsize>,
    bytes: usize,
}
impl Drop for Charge {
    fn drop(&mut self) {
        self.account.release_postings(self.bytes as u64);
        self.live.fetch_sub(self.bytes, Relaxed);
    }
}

// Only this typed handle can access an owner's range in the erased index.
pub(super) struct Store<T> {
    marker: std::marker::PhantomData<T>,
    // Negative filter for wide scans. An unset bit proves this store
    // never published that bucket. Evictions leave false positives,
    // never false negatives. Reader retirement discards the filter.
    published: AtomicU64,
    pool: Arc<ObjectPool>,
    owner: u64,
    scope: u64,
    tenant: Arc<str>,
    account: SharedAccount,
    cap: usize,
    counters: &'static PostingsCacheCounters,
}

impl<T: Any + Send + Sync> Store<T> {
    pub(super) fn new(account: Option<&SharedAccount>, kind: Kind) -> Option<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let account = account?;
        let (pool, tenant) = account.object_pool()?;
        let owner = NEXT.fetch_add(1, Relaxed);
        // Scope zero shares one vector limit across readers. Each
        // text store gets its own optional legacy ceiling.
        let (cap, scope, counters) = match kind {
            Kind::Vector => (pool.vector_cap, 0, &VECTOR_POSTINGS_COUNTERS),
            Kind::Dictionary => (pool.dictionary_cap, owner, &super::TEXT_POSTINGS_COUNTERS),
            Kind::Scoring => (pool.scoring_cap, owner, &super::TEXT_POSTINGS_COUNTERS),
            #[cfg(test)]
            Kind::Test => (pool.limit, owner, &tests::STATS),
        };
        Some(Self {
            marker: std::marker::PhantomData,
            published: AtomicU64::new(0),
            pool,
            owner,
            scope,
            tenant,
            account: account.clone(),
            cap,
            counters,
        })
    }
    pub(super) fn bytes(&self) -> usize {
        self.pool
            .state
            .read()
            .unwrap()
            .entries
            .range((self.owner, 0)..=(self.owner, usize::MAX))
            .map(|(_, e)| e.bytes)
            .sum()
    }
    pub(super) fn get(&self, i: usize) -> Option<Arc<T>> {
        if self.published.load(Relaxed) & (1 << (i & 63)) == 0 {
            return None;
        }
        let st = self.pool.state.read().unwrap();
        let e = st.entries.get(&(self.owner, i))?;
        e.referenced.store(true, Relaxed);
        self.counters.hits.fetch_add(1, Relaxed);
        Some(
            e.value
                .clone()
                .downcast()
                .expect("one value type per object store"),
        )
    }
    pub(super) fn contains(&self, i: usize) -> bool {
        self.pool
            .state
            .read()
            .unwrap()
            .entries
            .contains_key(&(self.owner, i))
    }
    pub(super) fn vector_miss(&self, i: usize, bytes: usize) -> bool {
        bytes <= self.cap
            && self
                .pool
                .vector_history
                .admit_vector_miss((self.owner, i), bytes)
    }
    fn make_room(&self, bytes: usize) -> bool {
        let pool = &self.pool;
        let shares = pool.shares.read().unwrap().clone();
        let mut st = pool.state.write().unwrap();
        let scope_used = st.scopes.get(&self.scope).copied().unwrap_or(0);
        let local = scope_used.saturating_sub(self.cap - bytes);
        let global = pool.live_bytes().saturating_sub(pool.limit - bytes);
        if local == 0 && global == 0 {
            return true;
        }
        let mut usage: Vec<_> = st.tenants.iter().map(|(t, n)| (&**t, *n as u64)).collect();
        if !st.tenants.contains_key(&self.tenant) {
            usage.push((&self.tenant, bytes as u64));
        }
        let floors: HashMap<String, usize> = shares
            .shares(pool.limit as u64, &usage)
            .into_iter()
            .map(|(t, n)| {
                (
                    t.to_owned(),
                    n.max(shares.floor(pool.limit as u64, usage.len())) as usize,
                )
            })
            .collect();
        let eligible =
            |e: &Entry, n: usize| e.tenant == self.tenant || n - e.bytes >= floors[&*e.tenant];
        let gone = st.sweep(local, |e, n| e.scope == self.scope && eligible(e, n));
        let ok = st.scopes.get(&self.scope).copied().unwrap_or(0) <= self.cap - bytes;
        let remaining = global.saturating_sub(gone.iter().map(|e| e.bytes).sum());
        let others = if ok {
            st.sweep(remaining, eligible)
        } else {
            vec![]
        };
        drop(st);
        drop((gone, others));
        ok && pool.live_bytes() <= pool.limit - bytes
    }
    pub(super) fn publish(
        &self,
        i: usize,
        mut value: T,
        bytes: usize,
        attach: impl FnOnce(&mut T, Charge),
    ) -> Arc<T> {
        let pool = &self.pool;
        let bypass = |v| {
            pool.bypasses.fetch_add(1, Relaxed);
            Arc::new(v)
        };
        let bytes = bytes.saturating_add(
            std::mem::size_of::<Entry>() + std::mem::size_of::<Key>() + std::mem::size_of::<T>(),
        );
        if bytes > self.cap {
            return bypass(value);
        }
        // When headroom exists, concurrent fills should warm the same set
        // as a serial pass. Under pressure only one worker plans eviction.
        let _guard = if pool.live_bytes() <= pool.limit - bytes {
            pool.planner.lock().unwrap()
        } else if let Ok(guard) = pool.planner.try_lock() {
            guard
        } else {
            return bypass(value);
        };
        if let Some(hit) = self.get(i) {
            return hit;
        }
        if !self.make_room(bytes) || !self.account.try_retain(bytes as u64) {
            return bypass(value);
        }
        pool.live.fetch_add(bytes, Relaxed);
        attach(
            &mut value,
            Charge {
                account: self.account.clone(),
                live: pool.live.clone(),
                bytes,
            },
        );
        let value = Arc::new(value);
        let mut st = pool.state.write().unwrap();
        *st.scopes.entry(self.scope).or_default() += bytes;
        *st.tenants.entry(self.tenant.clone()).or_default() += bytes;
        self.published.fetch_or(1 << (i & 63), Relaxed);
        st.entries.insert(
            (self.owner, i),
            Entry {
                value: value.clone(),
                referenced: AtomicBool::new(false),
                tenant: self.tenant.clone(),
                scope: self.scope,
                bytes,
                counters: self.counters,
            },
        );
        self.counters.bytes.fetch_add(bytes as u64, Relaxed);
        value
    }
}
impl<T> Drop for Store<T> {
    fn drop(&mut self) {
        let mut st = self.pool.state.write().unwrap_or_else(|e| e.into_inner());
        let keys: Vec<_> = st
            .entries
            .range((self.owner, 0)..=(self.owner, usize::MAX))
            .map(|(&k, _)| k)
            .collect();
        let gone: Vec<_> = keys.into_iter().map(|k| st.remove(k)).collect();
        drop(st);
        drop(gone);
    }
}

pub(super) struct TextCache<T> {
    local: PostingsCache<usize, Arc<T>>,
    store: Option<Store<T>>,
}
impl<T: Any + Send + Sync> TextCache<T> {
    pub(super) fn new(max: usize, account: Option<SharedAccount>, kind: Kind) -> Self {
        let counters = &super::TEXT_POSTINGS_COUNTERS;
        let store = Store::new(account.as_ref(), kind);
        Self {
            local: PostingsCache::new(store.as_ref().map_or(max, |s| s.cap), account, counters),
            store,
        }
    }
    pub(super) fn get(&self, i: usize) -> Option<Arc<T>> {
        match &self.store {
            Some(s) => s.get(i),
            None => self.local.get(i),
        }
    }
    pub(super) fn admit_on_miss(&self, i: usize) -> bool {
        self.local.admit_on_miss(i)
    }
    pub(super) fn publish(
        &self,
        i: usize,
        value: T,
        bytes: usize,
        admit: bool,
        attach: impl FnOnce(&mut T, Charge),
    ) -> Arc<T> {
        if !admit {
            return Arc::new(value);
        }
        if let Some(s) = &self.store {
            return s.publish(i, value, bytes, attach);
        }
        let value = Arc::new(value);
        self.local.insert(i, value.clone(), bytes);
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PostingsMemoryAccount;
    use std::sync::Weak;
    pub(super) static STATS: PostingsCacheCounters = PostingsCacheCounters::new();
    struct Account(Weak<ObjectPool>, AtomicUsize, &'static str);
    impl PostingsMemoryAccount for Account {
        fn object_pool(&self) -> Option<(Arc<ObjectPool>, Arc<str>)> {
            Some((self.0.upgrade()?, self.2.into()))
        }
        fn try_retain(&self, n: u64) -> bool {
            self.1.fetch_add(n as usize, Relaxed);
            true
        }
        fn add_postings(&self, _: u64) {
            panic!("double charge")
        }
        fn release_postings(&self, n: u64) {
            assert!(self.1.fetch_sub(n as usize, Relaxed) >= n as usize)
        }
    }
    fn store(pool: &Arc<ObjectPool>, tenant: &'static str) -> Store<Option<Charge>> {
        let a: SharedAccount = Arc::new(Account(Arc::downgrade(pool), AtomicUsize::new(0), tenant));
        Store::new(Some(&a), Kind::Test).unwrap()
    }
    fn put(s: &Store<Option<Charge>>, i: usize) -> Arc<Option<Charge>> {
        s.publish(i, None, 400, |v, c| *v = Some(c))
    }
    #[test]
    fn pinned_and_retired_values_hold_capacity_until_final_drop() {
        let pool = Arc::new(ObjectPool::new(800));
        let a = store(&pool, "a");
        let b = store(&pool, "a");
        let held = put(&a, 1);
        let size = pool.live_bytes();
        assert!(size >= 400);
        assert!(Arc::ptr_eq(&held, &put(&a, 1)));
        assert_eq!(pool.reclaim(800, None), 0);
        assert!(put(&b, 1).is_none());
        drop(a);
        assert_eq!(pool.live_bytes(), size);
        assert!(put(&b, 1).is_none());
        drop(held);
        assert_eq!(pool.live_bytes(), 0);
        drop(put(&b, 1));
        assert_eq!(pool.reclaim(800, Some("other")), 0);
        assert_eq!(pool.reclaim(800, Some("a")), size as u64);
        assert_eq!(pool.live_bytes(), 0);
    }
    #[test]
    fn cross_store_clock_prefers_cold_objects_and_protects_other_tenants() {
        let pool = Arc::new(ObjectPool::new(1250));
        let a = store(&pool, "a");
        let b = store(&pool, "a");
        let c = store(&pool, "b");
        drop(put(&a, 1));
        drop(put(&a, 2));
        assert!(a.get(1).is_some());
        drop(put(&b, 1));
        assert!(a.contains(1) && b.contains(1) && !a.contains(2));
        assert!(put(&c, 1).is_none());
        assert!(pool.live_bytes() <= 1250);
        drop((a, b, c));
        assert_eq!(pool.live_bytes(), 0);
    }
    #[test]
    fn blocked_dictionary_scoring_and_vector_objects_share_a_reader_budget() {
        use crate::{SegmentReader, SegmentWriter};
        use kosha_core::{Bm25Params, DocumentId, Field, SegmentId};
        let dir = tempfile::tempdir().unwrap();
        let mut writer = SegmentWriter::new(SegmentId("mixed".into()), dir.path().into())
            .with_inverted_prefix_index(true);
        for i in 0..160 {
            writer.add_document(
                DocumentId(i.to_string()),
                vec![
                    Field::text("body", format!("alpha beta word{i}")),
                    Field::vector("emb", vec![1., i as f32, 0.5]),
                ],
            );
        }
        writer.finalize(Bm25Params::default()).unwrap();
        let pool = Arc::new(ObjectPool::new(1 << 20));
        let account = Arc::new(Account(Arc::downgrade(&pool), AtomicUsize::new(0), "mixed"));
        let reader = SegmentReader::open_with_arc_footer(
            dir.path().into(),
            true,
            None,
            Some(account.clone()),
        )
        .unwrap();
        let terms = ["alpha".to_string()];
        for _ in 0..3 {
            let text = reader.scoring_postings_for_terms(&terms);
            assert_eq!(text[0].1.doc_count(), 160);
        }
        let text_bytes = pool.live_bytes();
        assert!(pool.state.read().unwrap().scopes.len() >= 2);
        let run = || {
            reader
                .knn_search_within(&[1., 0., 0.5], 10, f32::INFINITY, usize::MAX)
                .unwrap()
                .unwrap()
                .0
        };
        let cold = run();
        assert_eq!(cold, run());
        assert_eq!(cold, run());
        let vectors = reader.vector_cache_resident_bytes();
        assert!(vectors > 0);
        assert_eq!(pool.live_bytes(), text_bytes + vectors);
        assert_eq!(pool.live_bytes(), account.1.load(Relaxed));
        let held = reader.scoring_postings_for_terms(&terms);
        pool.reclaim(u64::MAX, None);
        assert!(pool.live_bytes() > 0 && pool.live_bytes() < text_bytes);
        assert_eq!(reader.vector_cache_resident_bytes(), 0);
        assert_eq!(held[0].1.doc_count(), 160);
        drop(held);
        drop(reader);
        assert_eq!(pool.live_bytes(), 0);
        assert_eq!(account.1.load(Relaxed), 0);
    }

    #[test]
    fn disabled_and_oversize_fills_leave_existing_entries_alone() {
        let pool = Arc::new(ObjectPool::new(800));
        let mut s = store(&pool, "a");
        drop(put(&s, 1));
        let before = pool.live_bytes();
        assert!(s.publish(2, None, 801, |v, c| *v = Some(c)).is_none());
        s.cap = 0;
        assert!(put(&s, 3).is_none());
        assert_eq!(pool.bypasses(), 2);
        assert!(s.contains(1));
        assert_eq!(pool.live_bytes(), before);
    }

    #[test]
    fn negative_filter_collisions_and_eviction_preserve_exact_lookup() {
        let pool = Arc::new(ObjectPool::new(4096));
        let s = store(&pool, "a");
        assert!(s.get(63).is_none());
        let first = put(&s, 63);
        assert!(s.get(127).is_none());
        let other = put(&s, 127);
        assert!(Arc::ptr_eq(&first, &s.get(63).unwrap()));
        assert!(Arc::ptr_eq(&other, &s.get(127).unwrap()));
        drop(first);
        pool.reclaim(u64::MAX, None);
        assert!(s.get(63).is_none());
        assert!(Arc::ptr_eq(&other, &s.get(127).unwrap()));
    }

    #[test]
    fn concurrent_fills_and_retirements_obey_budget() {
        let pool = Arc::new(ObjectPool::new(4096));
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..20 {
                        let s = store(&pool, "a");
                        for i in 0..32 {
                            let _pin = put(&s, i);
                            assert!(pool.live_bytes() <= 4096);
                        }
                    }
                });
            }
        });
        assert_eq!(pool.live_bytes(), 0);
    }
}
