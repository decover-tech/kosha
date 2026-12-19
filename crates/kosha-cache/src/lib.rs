//! SSD cache layer (DESIGN.md §9, implementation plan Epic 4): a read-through
//! cache over segment files, backed by local NVMe / pod disk.
//!
//! The cache is never authoritative — losing it is a performance event, not a
//! correctness event. Durable state lives in S3 (segments) + Postgres
//! (manifests).
//!
//! Phase 1: the cache root is typically the same tree as `KOSHA_DATA_DIR`
//! (segment directories written/read by the indexer and searcher). Keys are
//! relative paths like `{namespace}/{segment_id}/doc_store.bin`.
//!
//! Tenants (#342): a key's tenant is the first component of its namespace
//! (see [`kosha_core::tenancy`]). The cache keeps bytes and hit, miss and
//! eviction counts per tenant, and under pressure evicts from the tenant
//! furthest over its weighted share of `max_bytes` instead of strictly
//! least-recently-used across the whole pod — so one tenant streaming a
//! cold namespace larger than the cache cannot flush another tenant's warm
//! working set below its floor.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::ops::Bound;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, TryLockError};
use std::time::{Duration, Instant, SystemTime};

use kosha_core::tenancy::{
    tenant_of_file_key, tenant_of_namespace, tenant_of_segment_dir, TenantCacheStats, TenantLedger,
    TenantShares,
};
use kosha_core::KoshaError;

/// How many removals [`Cache::evicted_since`] remembers: about 400 KB of
/// keys at ~100 B each. A burst larger than this between two looks makes
/// the caller fall back to re-checking everything.
pub const EVICTION_LOG_CAPACITY: usize = 4096;

/// What [`Cache::evicted_since`] returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EvictedSince {
    /// [`Cache::eviction_generation`] now: the caller's next cursor.
    pub generation: u64,
    /// Keys removed after the cursor, oldest first (trimmed of `/`).
    pub keys: Vec<String>,
    /// `false` when removals after the cursor fell off the log, so `keys`
    /// is not everything that left.
    pub complete: bool,
}

/// Bounded log of `(generation, key)` per counted removal.
struct EvictionLog {
    capacity: usize,
    entries: VecDeque<(u64, Arc<str>)>,
}

impl EvictionLog {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            entries: VecDeque::new(),
        }
    }

    fn push(&mut self, generation: u64, key: &str) {
        if self.entries.len() >= self.capacity {
            self.entries.pop_front();
        }
        self.entries.push_back((generation, Arc::from(key)));
    }
}

/// The tenant of a directory key: a segment directory
/// (`{namespace}/{segment}`) or a per-file span-cache directory
/// (`{namespace}/{segment}/{file}.spans`), which is named like the file it
/// caches spans of and belongs to that file's namespace.
fn tenant_of_dir_key(key: &str) -> &str {
    if key.trim_end_matches('/').ends_with(".spans") {
        tenant_of_file_key(key)
    } else {
        tenant_of_segment_dir(key)
    }
}

pub mod instr;
mod policy;

/// Whether `key` holds a pin, either itself or through a directory that
/// contains it: a search pins its segments' directories so no file it is
/// using can be evicted mid-request.
pub(crate) fn held(pinned: &HashMap<String, usize>, key: &str) -> bool {
    let key = key.trim_start_matches('/');
    pinned.contains_key(key)
        || key
            .match_indices('/')
            .any(|(i, _)| pinned.contains_key(&key[..i]))
}
use policy::PolicyState;
pub use policy::{CachePolicy, Classifier, ReadHint, CLASS_ANY};

/// The key of the data file `key` indexes, when `key` names an index
/// sidecar ([`kosha_core::sidecar_data_file`]): a key in the same
/// directory. LRU eviction keeps such a sidecar while its data file is
/// local, so a segment's doc store is never left with `doc_store.bin` but
/// no `doc_store.offsets`: a reader opened in that state rebuilds the
/// sidecar by scanning all of `doc_store.bin` (1.4 GiB on prod), and the
/// search path does not fetch the sidecar back while `doc_store.bin` is
/// local. Read order explains why it happened: an open reader holds its
/// parsed sidecar and never reads the file again, while every page it
/// serves reads (and touches) `doc_store.bin`, so the sidecar is always
/// the older of the two. The sidecar goes once its data file has gone,
/// in its own LRU turn.
///
/// The directory part is kept as `key` spells it (a leading `/` included):
/// a sidecar and its data file are reported through the same paths, so
/// their tracked keys share a spelling, and the result is looked up in
/// `Tracked::sizes` as is.
fn sidecar_data_key(key: &str) -> Option<String> {
    let (dir, name) = match key.rsplit_once('/') {
        Some((dir, name)) => (Some(dir), name),
        None => (None, key),
    };
    let data = kosha_core::sidecar_data_file(name)?;
    Some(match dir {
        Some(dir) => format!("{dir}/{data}"),
        None => data.into_owned(),
    })
}

/// Which tracked keys the LRU may remove (see [`Cache::set_evictable`]):
/// `true` when `key` (a file's cache key) has a durable copy elsewhere, so
/// removing the local copy loses nothing.
pub type Evictable = std::sync::Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Files one [`Cache::put`] / [`Cache::put_bytes`] may evict on its own
/// thread before leaving the rest of an over-budget backlog to
/// [`Cache::evict_over_budget`] (#854). Only those two evict on the
/// caller's thread; every other write only signals the background
/// evictor (see [`Cache::wait_for_pressure`]).
const WRITE_PASS_MAX_FILES: u64 = 64;

/// Most victims chosen per hold of the cache's locks (see
/// `Cache::select_victims`); they are unlinked after the locks are
/// released.
const VICTIM_BATCH: u64 = 64;

/// Most LRU entries one victim selection looks at before it releases the
/// cache's locks: a long run of entries that cannot be evicted (pinned,
/// not durable elsewhere) is walked a slice at a time, so a `touch` or an
/// `account` never waits behind more than one slice.
const SELECT_MAX_VISITS: usize = 4096;

/// Longest one victim selection holds the cache's locks, whatever the
/// cost of [`Cache::set_evictable`]'s filter per entry.
const SELECT_MAX_HOLD: Duration = Duration::from_millis(2);

/// What one eviction pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EvictionPass {
    /// Files (or directories) removed, or found already gone and
    /// forgotten (their counted bytes freed all the same).
    pub files: u64,
    /// Tracked bytes freed: what the pass's own removals took out of the
    /// running total, not the change of the total over the pass (which
    /// concurrent writes offset).
    pub freed_bytes: u64,
    /// LRU entries dropped because they counted no bytes (zero-length
    /// files, keys never sized, or gone from disk, that count nothing).
    /// Not in `files`: they free nothing and do not use up the pass's
    /// file limit.
    pub forgotten: u64,
    /// The pass stopped because nothing over budget could be evicted
    /// (everything left pinned, or not durable elsewhere).
    pub stuck: bool,
}

/// How far one eviction pass has walked each tenant's LRU order, so the
/// pass's successive `Cache::select_victims` calls never look at an entry
/// twice (unless it was touched in between, which moves it to the end).
#[derive(Default)]
struct VictimScan {
    /// Per tenant, the first tick not looked at yet.
    from: HashMap<String, u64>,
    /// Tenants whose order was walked to its end.
    done: HashSet<String>,
    /// Data files whose index sidecar was passed over because the data
    /// file was still tracked (see `sidecar_data_key`). When the walk ends
    /// with the cache still over budget and one of these was evicted this
    /// pass, the pass walks again: its sidecar is free now. A data file
    /// that stayed (pinned, not evictable) frees nothing and causes no
    /// re-walk.
    deferred_for: HashSet<String>,
}

/// One `Cache::select_victims` result.
#[derive(Default)]
struct VictimBatch {
    /// Keys to evict, with the bytes the cache counts for each.
    victims: Vec<(Arc<str>, u64)>,
    /// Evictable keys that count no bytes (zero, or not tracked at all),
    /// with the tick they were seen at: evicting them frees nothing, so
    /// they are settled instead (see `Cache::settle_empty`).
    empty: Vec<(Arc<str>, u64)>,
    /// No tenant holding bytes has anything evictable left in this pass.
    exhausted: bool,
}

/// Startup scan progress, logged every [`SCAN_PROGRESS_EVERY`] on a large
/// directory so a long index of an NVMe cache never looks like a hang.
struct ScanProgress {
    root: PathBuf,
    started: Instant,
    last_log: Instant,
    files: u64,
    bytes: u64,
}

const SCAN_PROGRESS_EVERY: Duration = Duration::from_secs(10);

/// Construction options beyond the root directory. `Default` is today's
/// behaviour: unbounded, with #342's per-tenant LRU eviction.
#[derive(Debug, Clone, Copy, Default)]
pub struct CacheOptions {
    /// Eviction bound in bytes (`KOSHA_CACHE_MAX_BYTES`).
    pub max_bytes: Option<u64>,
    /// Opt-in scan-resistant policy (`KOSHA_CACHE_POLICY`, #389, research).
    /// `None` keeps the per-tenant LRU. Only takes effect with `max_bytes`.
    pub policy: Option<CachePolicy>,
    /// File-class classifier for [`ReadHint::Class`] hints.
    pub classify: Option<Classifier>,
    /// `KOSHA_CACHE_ACCOUNTING=exact` (#389). Superseded by #342: the cache
    /// now always counts each tracked key once (see `Tracked`), so this is
    /// accepted for compatibility and has no effect.
    pub exact_accounting: bool,
}

/// Opt-in policy state (#389), one [`PolicyState`] per tenant (#342): which
/// tenant gives up bytes stays #342's decision ([`TenantShares`]), and the
/// policy only chooses *within* that tenant, so evicting from one tenant
/// never rotates, promotes or clears another tenant's entries.
struct TenantPolicies {
    kind: CachePolicy,
    classify: Option<Classifier>,
    /// Initial budget for a new tenant's state; re-sized to the tenant's
    /// fair share before each pick (`PolicyState::set_budget`).
    max_bytes: u64,
    by_tenant: HashMap<String, PolicyState>,
}

impl TenantPolicies {
    fn state(&mut self, tenant: &str) -> &mut PolicyState {
        let (kind, max, classify) = (self.kind, self.max_bytes, self.classify);
        self.by_tenant
            .entry(tenant.to_string())
            .or_insert_with(|| PolicyState::new(kind, max, classify))
    }
}

/// Handle to a cached file. The file is present on local disk.
#[derive(Debug, Clone)]
pub struct CachedFile {
    /// The path to the cached copy.
    pub local_path: PathBuf,
}

/// Bytes the cache has accounted for, per key and per tenant.
#[derive(Default)]
struct Tracked {
    /// Size of every tracked key, as last accounted. The running total and
    /// the per-tenant totals move by exactly these values, so re-reporting
    /// a file that is already tracked replaces its size instead of counting
    /// it twice, and a file the cache never saw is never subtracted.
    sizes: HashMap<String, u64>,
    tenants: TenantLedger,
    /// instr: tracked bytes by [`instr::FILE_KINDS`].
    kind_bytes: [u64; instr::FILE_KINDS.len()],
}

impl Tracked {
    fn set(&mut self, key: &str, len: u64) -> u64 {
        let tenant = tenant_of_file_key(key);
        let prev = self.sizes.insert(key.to_string(), len).unwrap_or(0);
        self.tenants.sub_bytes(tenant, prev);
        self.tenants.add_bytes(tenant, len);
        let kind = &mut self.kind_bytes[instr::file_kind(key)];
        *kind = kind.saturating_sub(prev).saturating_add(len);
        prev
    }

    fn forget(&mut self, key: &str) -> u64 {
        let len = self.sizes.remove(key).unwrap_or(0);
        self.tenants.sub_bytes(tenant_of_file_key(key), len);
        let kind = &mut self.kind_bytes[instr::file_kind(key)];
        *kind = kind.saturating_sub(len);
        len
    }
}

/// LRU order of cache keys, kept both globally and per tenant, so the
/// eviction policy can find one tenant's least recently used unpinned key
/// by scanning only that tenant's own keys — a tenant whose keys are all
/// pinned (a cold hydration batch in progress) or all recent never makes
/// every eviction walk the whole pod's list.
///
/// Every key carries the tick of its last touch; the orders are maps from
/// tick to key, and `pos` maps each key back to its tick. Touching,
/// removing and finding the keys under a directory are O(log n), where
/// the lists this replaced scanned the whole order per key: forgetting a
/// deleted namespace's D keys cost D x (tenant keys) string compares with
/// every lookup on the pod waiting (stall-rebase, staging 12-03). Each key
/// string is allocated once and shared by the three maps.
#[derive(Default)]
struct Recency {
    /// Every key with the tick of its last touch, ordered by key, so the
    /// keys under a directory are one range.
    pos: BTreeMap<Arc<str>, u64>,
    /// Oldest-touched (first) to most-recently-touched (last).
    all: BTreeMap<u64, Arc<str>>,
    /// The same keys split by [`tenant_of_file_key`], in the same order.
    by_tenant: HashMap<String, BTreeMap<u64, Arc<str>>>,
    /// Tick of the latest touch.
    clock: u64,
}

impl Recency {
    /// `order` is oldest first; a key listed twice keeps its later place.
    fn from_order(order: Vec<String>) -> Self {
        let clock = order.len() as u64;
        let pos: BTreeMap<Arc<str>, u64> = order
            .into_iter()
            .zip(1..)
            .map(|(key, tick)| (Arc::from(key), tick))
            .collect();
        let all: BTreeMap<u64, Arc<str>> = pos.iter().map(|(k, t)| (*t, Arc::clone(k))).collect();
        let mut by_tenant: HashMap<String, BTreeMap<u64, Arc<str>>> = HashMap::new();
        for (tick, key) in &all {
            by_tenant
                .entry(tenant_of_file_key(key).to_string())
                .or_default()
                .insert(*tick, Arc::clone(key));
        }
        Self {
            pos,
            all,
            by_tenant,
            clock,
        }
    }

    /// Move `key` to the most-recently-used end (adding it if new).
    fn touch(&mut self, key: &str) {
        self.clock += 1;
        let tick = self.clock;
        let tenant = tenant_of_file_key(key);
        let key = match self.pos.get_mut(key) {
            Some(at) => {
                let prev = std::mem::replace(at, tick);
                let key = self.all.remove(&prev).expect("recency: pos and all agree");
                if let Some(list) = self.by_tenant.get_mut(tenant) {
                    list.remove(&prev);
                }
                key
            }
            None => {
                let key: Arc<str> = Arc::from(key);
                self.pos.insert(Arc::clone(&key), tick);
                key
            }
        };
        self.all.insert(tick, Arc::clone(&key));
        match self.by_tenant.get_mut(tenant) {
            Some(list) => list.insert(tick, key),
            None => self
                .by_tenant
                .entry(tenant.to_string())
                .or_default()
                .insert(tick, key),
        };
    }

    /// [`Self::touch`] every tracked key that is `key` itself or lies under
    /// directory `key`, never adding one. Returns how many were touched.
    fn touch_tracked_under(&mut self, key: &str) -> usize {
        let dir = format!("{}/", key.trim_end_matches('/'));
        let mut keys: Vec<Arc<str>> = self
            .pos
            .range::<str, _>((
                std::ops::Bound::Included(dir.as_str()),
                std::ops::Bound::Unbounded,
            ))
            .map(|(k, _)| k)
            .take_while(|k| k.starts_with(dir.as_str()))
            .cloned()
            .collect();
        if let Some((k, _)) = self.pos.get_key_value(key) {
            keys.push(Arc::clone(k));
        }
        for k in &keys {
            self.touch(k);
        }
        keys.len()
    }

    /// Drop `key`; true when it was present.
    fn remove(&mut self, key: &str) -> bool {
        let Some(tick) = self.pos.remove(key) else {
            return false;
        };
        self.all.remove(&tick);
        let tenant = tenant_of_file_key(key);
        if let Some(list) = self.by_tenant.get_mut(tenant) {
            list.remove(&tick);
            if list.is_empty() {
                self.by_tenant.remove(tenant);
            }
        }
        true
    }

    /// Up to `limit` keys that are `key` itself or under `key/`, in key
    /// order, starting after `after` (a key an earlier call returned).
    fn keys_under(&self, key: &str, after: Option<&str>, limit: usize) -> Vec<Arc<str>> {
        let below = format!("{key}/");
        let mut out = Vec::new();
        if after.is_none() {
            if let Some((exact, _)) = self.pos.get_key_value(key) {
                out.push(Arc::clone(exact));
            }
        }
        // `key` itself sorts before `key/`, and keys such as `key-2` sort
        // between them, so the range starts at `key/` or past `after`.
        let start = match after {
            Some(after) if after >= below.as_str() => Bound::Excluded(after),
            _ => Bound::Included(below.as_str()),
        };
        let room = limit.saturating_sub(out.len());
        out.extend(
            self.pos
                .range::<str, _>((start, Bound::Unbounded))
                .map(|(k, _)| k)
                .take_while(|k| k.starts_with(&below))
                .take(room)
                .cloned(),
        );
        out
    }

    fn clear(&mut self) {
        self.pos.clear();
        self.all.clear();
        self.by_tenant.clear();
    }

    #[cfg(test)]
    fn iter(&self) -> impl Iterator<Item = &Arc<str>> {
        self.all.values()
    }

    /// `tenant`'s least recently used key that `held` does not hold.
    #[cfg(test)]
    fn oldest_unpinned_of(&self, tenant: &str, held: &dyn Fn(&str) -> bool) -> Option<&Arc<str>> {
        self.by_tenant.get(tenant)?.values().find(|k| !held(k))
    }
}

/// Read-through cache for segment files.
///
/// Tracks total cached bytes with an atomic counter (rather than walking the
/// directory tree on demand — that walk used to be the dominant cost of
/// `GET /stats` on a large, long-lived cache) and, when `max_bytes` is set,
/// evicts whole files once the total exceeds the bound (DESIGN.md §9:
/// "size-bounded per node ... LRU/ARC policy"): least recently touched
/// first within a tenant, from the tenant furthest over its fair share
/// (#342, see [`TenantShares`]).
pub struct Cache {
    /// Root directory for cached files (usually `KOSHA_DATA_DIR`).
    cache_dir: PathBuf,
    /// Eviction bound in bytes. `None` means unbounded (legacy behavior).
    max_bytes: Option<u64>,
    total_bytes: AtomicU64,
    /// Bumped once per file/dir actually removed by `evict` (or the LRU,
    /// `evict_dir_unless_pinned`, `evict_prefix`) — not by
    /// `drop_superseded_dir_unless_pinned`. See `eviction_generation()`.
    eviction_generation: AtomicU64,
    /// The keys of the most recent removals counted in
    /// `eviction_generation`, for [`Self::evicted_since`]. Bounded; a
    /// leaf lock (nothing else is taken while it is held).
    eviction_log: Mutex<EvictionLog>,
    /// Whether the last `enforce_limit_protecting` ended over `max_bytes` because every
    /// remaining file was pinned. Logged on each change, not on every write.
    over_budget: AtomicBool,
    /// Cache keys ordered oldest-touched (front) to most-recently-touched
    /// (back). Touched on both read and write.
    recency: Mutex<Recency>,
    /// Ref-counted set of keys currently in use by an in-flight operation
    /// (e.g. a hydration batch still writing later files for the same
    /// segment, or a request actively reading one) — see `pin`/`unpin`.
    /// `enforce_limit_protecting` never evicts a pinned key, however stale: evicting a
    /// file something still needs doesn't free anything real (the owner
    /// just re-fetches it), and if an operation's own later writes evict
    /// its own earlier ones, the operation can spin without ever
    /// converging — see `pin`'s doc comment for the incident this closes.
    pinned: Mutex<HashMap<String, usize>>,
    /// Per-key sizes and per-tenant totals. Lock order: `recency`, then
    /// `pinned`, then `tracked`.
    tracked: Mutex<Tracked>,
    /// How `max_bytes` is split between tenants.
    shares: RwLock<TenantShares>,
    /// Opt-in eviction policy state (#389), per tenant. `None` = #342's
    /// per-tenant LRU, and read hints are ignored. Lock order: always taken
    /// last (after `recency`, `pinned`, `tracked`) or alone.
    policies: Option<Mutex<TenantPolicies>>,
    /// Logical clock for read hints (see `begin_read`). Only advanced when
    /// a policy is configured.
    read_clock: AtomicU64,
    /// Which keys the LRU may remove (see [`Self::set_evictable`]). `None`:
    /// every tracked, unpinned key. Read before the other locks.
    evictable: RwLock<Option<Evictable>>,
    /// Held for the whole of an eviction pass, so two passes never pick
    /// the same victims. Taken before every other lock; a `put`'s inline
    /// pass only tries it and leaves the work to the pass already running.
    eviction_pass: Mutex<()>,
    /// Set when a write leaves the cache over `max_bytes`, cleared by
    /// [`Self::wait_for_pressure`]: wakes the background evictor at once
    /// instead of at its next poll. `pressure_pending` skips the lock when
    /// a wake-up is already pending.
    pressure: Mutex<bool>,
    pressure_cv: Condvar,
    pressure_pending: AtomicBool,
    /// Set when a pin is released while the cache is over its bound
    /// ([`Self::wait_for_unpin`]): bytes an eviction pass found pinned may
    /// be evictable now.
    unpinned: Mutex<bool>,
    unpinned_cv: Condvar,
    /// instr: evictions by caller and kind, admissions by purpose, pass
    /// time (perf branch; see [`instr`]).
    instr: instr::CacheInstr,
}

impl Cache {
    /// Unbounded cache (no automatic eviction) — same behavior as before
    /// eviction support was added.
    pub fn new(cache_dir: PathBuf) -> Self {
        Self::with_max_bytes(cache_dir, None)
    }

    /// `max_bytes`: when set, `put`/`put_bytes` evict whole files after
    /// each write so total cached size stays at or below this bound.
    /// Tenant shares come from `KOSHA_CACHE_TENANT_MIN_BYTES`, with equal
    /// weights until [`Self::set_tenant_shares`] says otherwise.
    pub fn with_max_bytes(cache_dir: PathBuf, max_bytes: Option<u64>) -> Self {
        Self::with_tenant_shares(cache_dir, max_bytes, TenantShares::from_env())
    }

    /// Like [`Self::with_max_bytes`], with an explicit tenant policy.
    pub fn with_tenant_shares(
        cache_dir: PathBuf,
        max_bytes: Option<u64>,
        shares: TenantShares,
    ) -> Self {
        Self::with_options_and_shares(
            cache_dir,
            CacheOptions {
                max_bytes,
                ..CacheOptions::default()
            },
            shares,
        )
    }

    /// Full constructor, tenant shares from `KOSHA_CACHE_TENANT_MIN_BYTES`.
    /// With `options.policy` unset this is exactly [`Self::with_max_bytes`].
    pub fn with_options(cache_dir: PathBuf, options: CacheOptions) -> Self {
        Self::with_options_and_shares(cache_dir, options, TenantShares::from_env())
    }

    /// [`Self::with_options`] with an explicit tenant policy.
    pub fn with_options_and_shares(
        cache_dir: PathBuf,
        options: CacheOptions,
        shares: TenantShares,
    ) -> Self {
        kosha_core::create_dir_named(&cache_dir).unwrap_or_else(|e| panic!("disk cache: {e}"));
        // Directories and files a removal moved aside (see `tombstone`)
        // and a restart interrupted before they were unlinked. Whatever
        // cannot be removed is found by the scan below and stays counted.
        let tombstones = cache_dir.join(TOMBSTONES);
        if let Err(e) = ignore_not_found(std::fs::remove_dir_all(&tombstones)) {
            eprintln!(
                "WARN: disk cache: removing leftover {} failed: {e}; what is left stays counted",
                tombstones.display()
            );
        }
        let scan_started = Instant::now();
        let (recency, sizes) = Self::scan_existing(&cache_dir);
        let files = sizes.len();
        let mut tracked = Tracked::default();
        let mut total_bytes = 0u64;
        let policies = match (options.policy, options.max_bytes) {
            (Some(kind), Some(max)) => Some(TenantPolicies {
                kind,
                classify: options.classify,
                max_bytes: max,
                by_tenant: HashMap::new(),
            }),
            _ => None,
        };
        let mut policies = policies;
        for (key, len) in sizes {
            total_bytes += len;
            tracked.set(&key, len);
            // Files that survived a restart start in the main queue
            // (S3-FIFO) / oldest-first (SIEVE), unread, in their tenant's
            // state. `sizes` is oldest-modified first, like `recency`.
            if let Some(p) = policies.as_mut() {
                p.state(tenant_of_file_key(&key)).upsert(&key, len, 0, true);
            }
        }
        let cache = Self {
            cache_dir,
            max_bytes: options.max_bytes,
            total_bytes: AtomicU64::new(total_bytes),
            eviction_generation: AtomicU64::new(0),
            eviction_log: Mutex::new(EvictionLog::new(EVICTION_LOG_CAPACITY)),
            over_budget: AtomicBool::new(false),
            recency: Mutex::new(Recency::from_order(recency)),
            pinned: Mutex::new(HashMap::new()),
            tracked: Mutex::new(tracked),
            shares: RwLock::new(shares),
            policies: policies.map(Mutex::new),
            read_clock: AtomicU64::new(0),
            evictable: RwLock::new(None),
            eviction_pass: Mutex::new(()),
            pressure: Mutex::new(false),
            pressure_cv: Condvar::new(),
            pressure_pending: AtomicBool::new(false),
            unpinned: Mutex::new(false),
            unpinned_cv: Condvar::new(),
            instr: instr::CacheInstr::default(),
        };
        // Never evict here (#854): construction runs before the server
        // knows which local files are durable in S3 (an ingest pod's own
        // unpublished segments are not), and a cache found far over its
        // bound would make startup pay for the whole backlog. A cache that
        // starts over budget stays so until `evict_over_budget` (the
        // server's background evictor) or later writes bring it down.
        println!("{}", cache.init_summary(files, scan_started.elapsed()));
        if cache.max_bytes.is_some_and(|max| total_bytes > max) {
            cache.over_budget.store(true, Ordering::Relaxed);
        }
        cache
    }

    /// The startup log line: what the scan found against the bound.
    fn init_summary(&self, files: usize, took: Duration) -> String {
        let total = self.total_size();
        let head = format!(
            "disk cache: indexed {files} file(s), {} under {} in {:.1}s",
            human_bytes(total),
            self.cache_dir.display(),
            took.as_secs_f64()
        );
        match self.max_bytes {
            None => format!("{head}; unbounded (KOSHA_CACHE_MAX_BYTES unset)"),
            Some(max) if total > max => format!(
                "{head}; budget {}: OVER budget by {}, evicting in the background once the \
                 server runs (durable files only, least recently used first)",
                human_bytes(max),
                human_bytes(total - max)
            ),
            Some(max) => format!("{head}; budget {}: within budget", human_bytes(max)),
        }
    }

    /// Restrict the LRU to keys `evictable` accepts: a key it refuses is
    /// skipped like a pinned one, however stale. A server whose local
    /// files are not all copies of durable data (an ingest pod's own
    /// segments before they reach S3) sets this, so neither a write's
    /// eviction pass nor [`Self::evict_over_budget`] ever deletes the only
    /// copy. Explicit removals (`evict`, `evict_prefix`, ...) are not
    /// affected. Called while the cache's own locks are held: `evictable`
    /// must not call back into the cache.
    pub fn set_evictable(&self, evictable: Evictable) {
        *self.evictable.write().unwrap_or_else(|e| e.into_inner()) = Some(evictable);
    }

    /// The eviction bound, if any.
    pub fn max_bytes(&self) -> Option<u64> {
        self.max_bytes
    }

    /// Tracked bytes above the bound (0 within it, or unbounded). Removed
    /// files still held open on disk ([`kosha_core::removed_local_bytes_held`])
    /// count against the bound.
    pub fn over_budget_bytes(&self) -> u64 {
        self.max_bytes.map_or(0, |max| {
            (self.total_size() + kosha_core::removed_local_bytes_held()).saturating_sub(max)
        })
    }

    /// The configured opt-in policy, if any (`None` = per-tenant LRU).
    pub fn policy(&self) -> Option<CachePolicy> {
        self.policies
            .as_ref()
            .map(|p| instr::timed_lock(p).unwrap().kind)
    }

    /// Always true since #342: the running total counts each tracked key
    /// once. Kept for #389 callers and logs.
    pub fn exact_accounting(&self) -> bool {
        true
    }

    /// True when read hints change eviction (a policy is configured).
    /// Callers can skip building hints otherwise.
    pub fn tracks_reads(&self) -> bool {
        self.policies.is_some()
    }

    /// Stamp the start of a search for [`Cache::note_reads`]. A file this
    /// search inserts (hydrates) does not count the search's own hint as a
    /// re-read. Returns 0 and does nothing without a policy.
    pub fn begin_read(&self) -> u64 {
        if self.policies.is_none() {
            return 0;
        }
        self.read_clock.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Report a search's reads (#389 read signal), each hint to the state
    /// of the tenant owning its segment directory. No-op without a policy:
    /// eviction order is unchanged.
    pub fn note_reads(&self, started_at: u64, hints: &[ReadHint<'_>]) {
        let Some(policies) = &self.policies else {
            return;
        };
        let mut by_tenant: HashMap<&str, Vec<ReadHint<'_>>> = HashMap::new();
        for hint in hints {
            let dir = match hint {
                ReadHint::Class { dir, .. } | ReadHint::File { dir, .. } => *dir,
            };
            by_tenant
                .entry(tenant_of_segment_dir(dir))
                .or_default()
                .push(*hint);
        }
        let mut policies = instr::timed_lock(policies).unwrap();
        for (tenant, hints) in by_tenant {
            if let Some(state) = policies.by_tenant.get_mut(tenant) {
                state.note_reads(started_at, &hints);
            }
        }
    }

    /// Reads reported for `key` (by hints or `get`) that the policy has not
    /// consumed yet; `None` without a policy or for an untracked key. For
    /// diagnostics and tests: it shows whether hints reach an entry.
    pub fn policy_pending_reads(&self, key: &str) -> Option<u64> {
        let key = key.trim_matches('/');
        self.policies
            .as_ref()?
            .lock()
            .unwrap()
            .by_tenant
            .get(tenant_of_file_key(key))?
            .pending_reads(key)
    }

    /// Untrack `keys`, which the cache no longer holds, in their tenants'
    /// policy states: O(1) per key, never a walk of every entry. Taken
    /// alone (no other cache lock held).
    fn policy_forget<'k>(&self, keys: impl IntoIterator<Item = &'k str>) {
        if let Some(policies) = &self.policies {
            let mut policies = instr::timed_lock(policies).unwrap();
            for key in keys {
                let tenant = tenant_of_file_key(key);
                if let Some(state) = policies.by_tenant.get_mut(tenant) {
                    state.forget_key(key);
                    if state.is_empty() {
                        policies.by_tenant.remove(tenant);
                    }
                }
            }
        }
    }

    /// Replace the tenant policy (weights and floor), e.g. once the
    /// server's tenant limits are loaded.
    pub fn set_tenant_shares(&self, shares: TenantShares) {
        *self.shares.write().unwrap_or_else(|e| e.into_inner()) = shares;
    }

    /// Walk pre-existing cache contents once at startup (e.g. a warm NVMe
    /// hostPath surviving a pod restart), oldest-modified first, so LRU order
    /// and the running size totals are correct from the very first request.
    fn scan_existing(cache_dir: &Path) -> (Vec<String>, Vec<(String, u64)>) {
        fn walk(
            dir: &Path,
            root: &Path,
            out: &mut Vec<(String, SystemTime, u64)>,
            progress: &mut ScanProgress,
        ) {
            let Ok(read) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in read.flatten() {
                let path = entry.path();
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                // The WAL, a local WAL kept after moving it to S3
                // (`_wal.migrated-*`), the usage-metering spool (#348,
                // `_usage`), namespace exports (#347, `_exports`), the writer's
                // confirmed-upload journal (#857, `_upload_journal`) and the
                // pending-upload journal earlier builds kept (`_pending_uploads`)
                // are not cache content.
                if dir == root
                    && entry.file_name().to_str().is_some_and(|name| {
                        name == "_wal"
                            || name == "_control"
                            || name == "_synonyms"
                            || name == "_usage"
                            || name == "_exports"
                            || name == "_upload_journal"
                            || name == "_pending_uploads"
                            || name.starts_with("_wal.migrated-")
                    })
                {
                    continue;
                }
                if meta.is_dir() {
                    walk(&path, root, out, progress);
                } else if let Ok(rel) = path.strip_prefix(root) {
                    let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
                    out.push((rel.to_string_lossy().replace('\\', "/"), mtime, meta.len()));
                    progress.file(meta.len());
                }
            }
        }
        let now = Instant::now();
        let mut progress = ScanProgress {
            root: cache_dir.to_path_buf(),
            started: now,
            last_log: now,
            files: 0,
            bytes: 0,
        };
        let mut entries = Vec::new();
        walk(cache_dir, cache_dir, &mut entries, &mut progress);
        entries.sort_by_key(|(_, mtime, _)| *mtime);
        let order = entries.iter().map(|(key, _, _)| key.clone()).collect();
        let sizes = entries
            .into_iter()
            .map(|(key, _, len)| (key, len))
            .collect();
        (order, sizes)
    }

    pub fn root(&self) -> &Path {
        &self.cache_dir
    }

    /// Resolve a relative cache key to an absolute path under `cache_dir`.
    ///
    /// Rejects absolute paths and `..` components.
    pub fn path_for(&self, key: &str) -> Result<PathBuf, KoshaError> {
        let key = key.trim_start_matches('/');
        let mut out = self.cache_dir.clone();
        for comp in Path::new(key).components() {
            match comp {
                Component::Normal(part) => out.push(part),
                Component::CurDir => {}
                Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                    return Err(KoshaError::NotFound(format!(
                        "invalid cache key (path traversal): {key}"
                    )));
                }
            }
        }
        Ok(out)
    }

    /// Move `key` to the most-recently-used end of the recency list.
    fn touch(&self, key: &str) {
        instr::timed_lock(&self.recency).unwrap().touch(key);
    }

    /// Move every tracked file at or under `key` (a file or a directory
    /// such as a segment) to the most-recently-used end, without adding
    /// keys: a write about to read files that are already local marks them
    /// used, as a fetch marks the files it lands, so the least recently
    /// used files evicted around it are not the ones it just read.
    /// Returns how many files were touched.
    pub fn touch_tree(&self, key: &str) -> usize {
        instr::timed_lock(&self.recency)
            .unwrap()
            .touch_tracked_under(key)
    }

    /// Mark `key` as in-use by an in-flight operation — `enforce_limit_protecting`
    /// skips pinned entries regardless of age. Ref-counted: nested or
    /// concurrent pins on the same key (e.g. two hydration batches that
    /// both touch a shared file) are safe, and the key only becomes
    /// evictable again once every `pin` has a matching `unpin`.
    ///
    /// Typical use: pin every file in a hydration batch before fetching
    /// any of them, unpin them all once the batch (not just one file) is
    /// done — so a later file's write in the same batch can never evict an
    /// earlier file's write from the same batch. Without this, a working
    /// set close to `max_bytes` could make hydration spin: each new file
    /// written evicts an already-hydrated one, so the segment never
    /// finishes converging (observed in production as an incomplete-
    /// segment count climbing — 37→128→193 — instead of shrinking).
    pub fn pin(&self, key: &str) {
        self.pin_all([key]);
    }

    /// `pin` each of `keys`, under one lock.
    pub fn pin_all(&self, keys: impl IntoIterator<Item = impl AsRef<str>>) {
        let mut pinned = instr::timed_lock(&self.pinned).unwrap();
        for key in keys {
            *pinned.entry(key.as_ref().to_string()).or_insert(0) += 1;
        }
    }

    /// `unpin` each of `keys`, under one lock.
    pub fn unpin_all(&self, keys: impl IntoIterator<Item = impl AsRef<str>>) {
        let mut released = false;
        {
            let mut pinned = instr::timed_lock(&self.pinned).unwrap();
            for key in keys {
                let key = key.as_ref();
                if let Some(count) = pinned.get_mut(key) {
                    *count -= 1;
                    if *count == 0 {
                        pinned.remove(key);
                        released = true;
                    }
                }
            }
        }
        if released && self.over_budget_bytes() > 0 {
            *self.unpinned.lock().unwrap_or_else(|e| e.into_inner()) = true;
            self.unpinned_cv.notify_all();
        }
    }

    /// Block until a pin is released while the cache is over its bound, or
    /// `timeout` passes; returns at once when one was since the last call.
    /// The background evictor waits here after a pass that found only
    /// pinned (or not yet durable) bytes over the bound, instead of a fixed
    /// sleep: a write that holds segments one at a time releases each in
    /// well under that sleep, and the cache grew by a segment per hold
    /// until the evictor woke.
    pub fn wait_for_unpin(&self, timeout: Duration) {
        let released = self.unpinned.lock().unwrap_or_else(|e| e.into_inner());
        let (mut released, _) = self
            .unpinned_cv
            .wait_timeout_while(released, timeout, |released| !*released)
            .unwrap_or_else(|e| e.into_inner());
        *released = false;
    }

    /// Release one pin taken by `pin`. A mismatched call (unpinning a key
    /// that isn't pinned) is a silent no-op rather than a panic — cleanup/
    /// error paths must be able to call this unconditionally.
    pub fn unpin(&self, key: &str) {
        self.unpin_all([key]);
    }

    /// True if `key` currently has at least one outstanding pin. A pin on a
    /// directory (`pin("ns/segment")`) also holds every file under it
    /// against eviction; see [`held`].
    pub fn is_pinned(&self, key: &str) -> bool {
        instr::timed_lock(&self.pinned).unwrap().contains_key(key)
    }

    /// Choose up to `want` eviction victims, enough to bring the cache
    /// under `max` if the tenants have that much evictable, under one hold
    /// of the `recency`, `pinned` and `tracked` locks.
    ///
    /// Each pick takes the least recently used evictable key of the tenant
    /// [`TenantShares::pick_victim`] chooses, against the tenants' usage
    /// minus the victims already chosen. `scan` carries each tenant's walk
    /// of its LRU order from one call to the next within a pass, so an
    /// entry is looked at once per pass, not once per victim: before, a
    /// long run of entries that cannot be evicted (an ingest pod's own
    /// segments, not durable elsewhere, oldest of all after a restart) was
    /// walked again for every single victim, with every lookup and write
    /// on the pod waiting behind the locks. A call looks at no more than
    /// [`SELECT_MAX_VISITS`] entries and holds the locks no longer than
    /// [`SELECT_MAX_HOLD`]; the pass calls again to go on.
    ///
    /// Evictable keys that count no bytes are returned in `empty`, never
    /// as victims: removing them frees nothing, and choosing them used up
    /// a pass's file limit while the cache stayed over budget.
    fn select_victims(
        &self,
        max: u64,
        protect: Option<&str>,
        scan: &mut VictimScan,
        want: usize,
    ) -> VictimBatch {
        let evictable = self
            .evictable
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let recency = instr::timed_lock(&self.recency).unwrap();
        let pinned = instr::timed_lock(&self.pinned).unwrap();
        let tracked = instr::timed_lock(&self.tracked).unwrap();
        let held_since = Instant::now();
        let deferred = std::cell::RefCell::new(Vec::new());
        let held = |key: &str| {
            held(&pinned, key)
                || evictable.as_ref().is_some_and(|ok| !ok(key))
                || sidecar_data_key(key)
                    .filter(|data| tracked.sizes.contains_key(data))
                    .map(|data| deferred.borrow_mut().push(data))
                    .is_some()
        };
        let mut usage: Vec<(String, u64)> = tracked
            .tenants
            .usage()
            .into_iter()
            .map(|(tenant, bytes)| (tenant.to_string(), bytes))
            .collect();
        let mut need = self.total_bytes.load(Ordering::Relaxed).saturating_sub(max);
        // Each tenant's next candidate: its tick, key and counted bytes.
        let mut candidates: HashMap<String, (u64, Arc<str>, u64)> = HashMap::new();
        // Victims a policy chose out of LRU order, so the LRU walk skips them.
        let mut chosen: HashSet<Arc<str>> = HashSet::new();
        let mut batch = VictimBatch::default();
        let mut visits = 0usize;
        let out_of_budget = |visits: usize| {
            visits >= SELECT_MAX_VISITS
                || (visits.is_multiple_of(64) && held_since.elapsed() >= SELECT_MAX_HOLD)
        };
        let shares = self.shares.read().unwrap_or_else(|e| e.into_inner());
        'pick: while need > 0 && batch.victims.len() < want {
            for (tenant, _) in &usage {
                if candidates.contains_key(tenant) || scan.done.contains(tenant) {
                    continue;
                }
                let Some(order) = recency.by_tenant.get(tenant.as_str()) else {
                    scan.done.insert(tenant.clone());
                    continue;
                };
                let from = scan.from.entry(tenant.clone()).or_insert(0);
                let mut entries = order.range(*from..);
                loop {
                    let Some((tick, key)) = entries.next() else {
                        scan.done.insert(tenant.clone());
                        break;
                    };
                    *from = tick + 1;
                    visits += 1;
                    if !held(key) && !chosen.contains(key) {
                        match tracked.sizes.get(&**key) {
                            Some(&size) if size > 0 => {
                                candidates.insert(tenant.clone(), (*tick, Arc::clone(key), size));
                                break;
                            }
                            _ => batch.empty.push((Arc::clone(key), *tick)),
                        }
                    }
                    if out_of_budget(visits) {
                        break 'pick;
                    }
                }
            }
            let usage_now: Vec<(&str, u64)> = usage.iter().map(|(t, b)| (t.as_str(), *b)).collect();
            let Some(tenant) = shares.pick_victim(max, &usage_now, |tenant| {
                candidates.get(tenant).map(|(_, _, size)| *size)
            }) else {
                batch.exhausted = true;
                break;
            };
            let tenant = tenant.to_string();
            // #389: with an opt-in policy, the tenant's own SIEVE / S3-FIFO
            // state picks which of its files goes (its small queue sized
            // to its current fair share). The tenant choice above used its
            // least recently used candidate's size for the floor check, an
            // estimate when the policy picks a different file. If the
            // policy has nothing evictable for this tenant, fall back to
            // that LRU candidate, exactly as without a policy.
            let mut victim: Option<Arc<str>> = None;
            if let Some(policies) = &self.policies {
                let share = shares
                    .shares(max, &usage_now)
                    .into_iter()
                    .find(|(t, _)| *t == tenant)
                    .map_or(max, |(_, share)| share.max(1));
                let mut policies = instr::timed_lock(policies).unwrap();
                if let Some(state) = policies.by_tenant.get_mut(tenant.as_str()) {
                    state.set_budget(share);
                    let held_or_chosen = |key: &str| held(key) || chosen.contains(key);
                    if let Some(key) = state.pick_victim(&held_or_chosen, protect) {
                        victim = Some(
                            recency
                                .pos
                                .get_key_value(key.as_str())
                                .map_or_else(|| Arc::from(key.as_str()), |(k, _)| Arc::clone(k)),
                        );
                    }
                }
            }
            let key = match victim {
                Some(key) => {
                    if candidates
                        .get(&tenant)
                        .is_some_and(|(_, candidate, _)| *candidate == key)
                    {
                        candidates.remove(&tenant);
                    }
                    key
                }
                None => match candidates.remove(&tenant) {
                    Some((_, key, _)) => key,
                    None => {
                        batch.exhausted = true;
                        break;
                    }
                },
            };
            chosen.insert(Arc::clone(&key));
            let size = tracked.sizes.get(&*key).copied().unwrap_or(0);
            if size == 0 {
                if let Some(tick) = recency.pos.get(&*key) {
                    batch.empty.push((key, *tick));
                }
                continue;
            }
            if let Some((_, bytes)) = usage.iter_mut().find(|(t, _)| *t == tenant) {
                *bytes = bytes.saturating_sub(size);
            }
            need = need.saturating_sub(size);
            batch.victims.push((key, size));
        }
        // A candidate found but not taken is looked at again next call.
        for (tenant, (tick, _, _)) in candidates {
            scan.from.insert(tenant, tick);
        }
        scan.deferred_for.extend(deferred.take());
        drop(shares);
        drop(tracked);
        drop(pinned);
        drop(recency);
        warn_if_held_long("select_victims", visits, held_since);
        batch
    }

    /// Settle evictable LRU entries that count no bytes (see
    /// [`Self::select_victims`]), with no cache lock held while their
    /// files are checked: a key whose file is gone, empty or a directory
    /// leaves the LRU order (a directory's files are their own keys), and
    /// a file that has bytes the cache never counted is counted now, so it
    /// becomes a real candidate. Returns how many keys were dropped.
    fn settle_empty(&self, empty: Vec<(Arc<str>, u64)>) -> u64 {
        let mut drop_keys = Vec::with_capacity(empty.len());
        for (key, tick) in empty {
            match self
                .path_for(&key)
                .ok()
                .and_then(|path| path.symlink_metadata().ok())
            {
                Some(meta) if meta.is_file() && meta.len() > 0 => {
                    self.record_size(&key, meta.len());
                }
                _ => drop_keys.push((key, Some(tick))),
            }
        }
        let (dropped, _) = self.forget_unchanged("settle_empty", drop_keys);
        dropped as u64
    }

    /// Remove one victim [`Self::select_victims`] chose, unless it was
    /// pinned (or stopped being evictable) since: the check and the unlink
    /// of a file hold the pin lock, so a search cannot pin the file in
    /// between and then lose it. Returns the counted bytes freed, or
    /// `None` when the victim was skipped. A victim whose file was already
    /// gone is forgotten, freeing its counted bytes, with nothing removed.
    fn evict_victim(&self, key: &str) -> Result<Option<u64>, KoshaError> {
        let path = self.path_for(key)?;
        let evictable = self
            .evictable
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let unlinked = {
            let pinned = instr::timed_lock(&self.pinned).unwrap();
            if held(&pinned, key) || evictable.as_ref().is_some_and(|ok| !ok(key)) {
                return Ok(None);
            }
            // A sidecar whose data file landed since it was chosen (or that
            // the cache never counted) stays: see `sidecar_data_key`.
            if sidecar_data_key(key).is_some_and(|data| {
                self.path_for(&data)
                    .is_ok_and(|p| p.symlink_metadata().is_ok_and(|m| m.is_file()))
            }) {
                return Ok(None);
            }
            match path.symlink_metadata() {
                Ok(meta) if meta.is_dir() => None,
                Ok(_) => Some(ignore_not_found(std::fs::remove_file(&path)).map(|()| true)),
                Err(_) => Some(Ok(false)),
            }
        };
        let removed = match unlinked {
            // A directory key: removed whole, as `evict` does.
            None => {
                let (_, freed) = self.evict_counted(key, false)?;
                return Ok(Some(freed));
            }
            Some(removed) => removed,
        };
        if removed.as_ref().is_ok_and(|removed| *removed) {
            // After the pin lock is released (see `evict_files_unless_pinned`).
            kosha_core::note_local_removal(&path);
            self.note_eviction(tenant_of_file_key(key), key, false);
        }
        removed?;
        Ok(Some(self.forget_gone_under("evict", key.trim_matches('/'))))
    }

    /// Evict evictable files until `total_bytes` is within bound, at most
    /// `max_files` of them (`None`: no limit), choosing them a batch at a
    /// time with [`Self::select_victims`] and unlinking them after its locks
    /// are released. Pinned entries (see `pin`) and keys
    /// [`Self::set_evictable`] refuses are never chosen as a victim, however
    /// stale; if nothing evictable is left, eviction stops even while still
    /// over budget — the same "nothing safe left to evict" fallback as a
    /// single file bigger than the whole bound.
    ///
    /// `protect` (the key just written) is never chosen as a policy victim
    /// (#389). Without a policy `protect` is ignored, as in #342.
    ///
    /// One pass runs at a time. With `wait` false (a `put`'s inline pass)
    /// this returns at once, having done nothing, while another runs.
    fn enforce_limit_protecting(
        &self,
        protect: Option<&str>,
        max_files: Option<u64>,
        wait: bool,
    ) -> EvictionPass {
        let mut pass = EvictionPass::default();
        let Some(max) = self.max_bytes else {
            return pass;
        };
        let instr_started = Instant::now();
        // Removed files still held open (mapped) occupy disk the tracked
        // total no longer counts: they count against the budget until
        // released. Re-read each round, as this pass's own evictions can
        // add to it.
        let budget = || max.saturating_sub(kosha_core::removed_local_bytes_held());
        let _running = match self.eviction_pass.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
            Err(TryLockError::WouldBlock) if wait => {
                self.eviction_pass.lock().unwrap_or_else(|e| e.into_inner())
            }
            Err(TryLockError::WouldBlock) => return pass,
        };
        let mut scan = VictimScan::default();
        let mut rewalked = false;
        // A data file whose sidecar was passed over went this pass.
        let mut freed_deferred = false;
        let mut failed = 0u32;
        loop {
            if self.total_bytes.load(Ordering::Relaxed) <= budget() {
                break;
            }
            let room = max_files.map_or(VICTIM_BATCH, |limit| {
                limit.saturating_sub(pass.files).min(VICTIM_BATCH)
            });
            if room == 0 {
                break;
            }
            let batch = self.select_victims(budget(), protect, &mut scan, room as usize);
            pass.forgotten += self.settle_empty(batch.empty);
            for (key, _) in batch.victims {
                match self.evict_victim(&key) {
                    Ok(Some(freed)) => {
                        pass.files += 1;
                        pass.freed_bytes += freed;
                        freed_deferred |= scan.deferred_for.contains(&*key);
                    }
                    // Pinned since it was chosen: left for a later pass.
                    Ok(None) => {}
                    // Still on disk, so its bytes stay counted; take it out
                    // of the candidates so no later pass re-picks it
                    // forever, and evict other files to make room for it.
                    Err(e) => {
                        failed += 1;
                        instr::timed_lock(&self.recency).unwrap().remove(&key);
                        self.policy_forget([&*key]);
                        eprintln!(
                            "WARN: disk cache eviction of {key} failed: {e}; \
                             left on disk and counted, no longer an eviction candidate"
                        );
                    }
                }
            }
            if batch.exhausted {
                // A sidecar passed over for a data file this pass removed:
                // walk once more. Once only, so a pass stays linear in the
                // entries it looks at; anything still deferred after that
                // is left to the next pass, which is not "stuck".
                let deferred_progress = freed_deferred;
                if deferred_progress && !rewalked {
                    scan = VictimScan::default();
                    rewalked = true;
                    continue;
                }
                pass.stuck =
                    self.total_bytes.load(Ordering::Relaxed) > budget() && !deferred_progress;
                break;
            }
            // Let a lookup or write that queued behind this batch in.
            std::thread::yield_now();
        }
        if pass.files > 0 || pass.forgotten > 0 {
            self.instr.pass(instr_started);
        }
        let now = self.total_bytes.load(Ordering::Relaxed);
        let over = now > budget();
        // "Over budget" is reported once nothing more could go; a pass
        // that only reached its file limit leaves the rest to the next.
        if over && !pass.stuck {
            return pass;
        }
        if self.over_budget.swap(over, Ordering::Relaxed) != over {
            println!(
                "disk cache {}: size_mb={:.1} max_mb={:.1} pinned_keys={}",
                if over && failed > 0 {
                    "over budget, nothing evictable (some files could not be removed)"
                } else if over {
                    "over budget, nothing evictable (pinned, or not durable elsewhere)"
                } else {
                    "back within budget"
                },
                now as f64 / 1048576.0,
                max as f64 / 1048576.0,
                instr::timed_lock(&self.pinned).unwrap().len()
            );
        }
        pass
    }

    /// One bounded pass of background eviction: evict up to `max_files`
    /// least recently used, evictable files while the cache is over its
    /// bound. Does not log the files it removed (the caller reports
    /// progress). A cache that starts over budget (#854), or that a write
    /// pushed over it (writes never evict on their own thread, except
    /// [`Self::put`] / [`Self::put_bytes`]), is brought down by calling this
    /// repeatedly from a background thread; see [`Self::wait_for_pressure`].
    /// Waits for a pass already running to finish.
    pub fn evict_over_budget(&self, max_files: u64) -> EvictionPass {
        self.enforce_limit_protecting(None, Some(max_files.max(1)), true)
    }

    /// [`Self::evict_over_budget`] that never waits: while another pass
    /// runs it returns at once, having done nothing (that pass does the
    /// work). For a caller that may hold other locks.
    pub fn try_evict_over_budget(&self, max_files: u64) -> EvictionPass {
        self.enforce_limit_protecting(None, Some(max_files.max(1)), false)
    }

    /// Block until a write leaves the cache over its bound, or `timeout`
    /// passes; returns at once when a write did so since the last call.
    /// True when the cache is over its bound on return. The background
    /// evictor waits here while the cache is within budget, so it starts
    /// on a write's overflow at once and no write has to evict on its own
    /// thread.
    pub fn wait_for_pressure(&self, timeout: Duration) -> bool {
        let signaled = self.pressure.lock().unwrap_or_else(|e| e.into_inner());
        let (mut signaled, _) = self
            .pressure_cv
            .wait_timeout_while(signaled, timeout, |signaled| !*signaled)
            .unwrap_or_else(|e| e.into_inner());
        *signaled = false;
        self.pressure_pending.store(false, Ordering::Relaxed);
        drop(signaled);
        self.over_budget_bytes() > 0
    }

    /// Wake [`Self::wait_for_pressure`] when the cache is over its bound.
    /// Cheap when it is not, or when a wake-up is already pending.
    fn signal_if_over_budget(&self) {
        if self.over_budget_bytes() == 0 || self.pressure_pending.swap(true, Ordering::Relaxed) {
            return;
        }
        *self.pressure.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.pressure_cv.notify_all();
    }

    /// Attempt to retrieve a file from cache.
    ///
    /// Returns `None` if the file is not cached (cache miss). Either way
    /// the lookup counts toward the key's tenant's hits or misses.
    pub fn get(&self, key: &str) -> Option<CachedFile> {
        let path = self.path_for(key).ok()?;
        if path.is_file() {
            self.touch(key);
            if let Some(policies) = &self.policies {
                let key = key.trim_start_matches('/');
                if let Some(state) = policies
                    .lock()
                    .unwrap()
                    .by_tenant
                    .get_mut(tenant_of_file_key(key))
                {
                    state.note_key_read(key);
                }
            }
            self.record_lookup(tenant_of_file_key(key), true);
            Some(CachedFile { local_path: path })
        } else {
            self.record_lookup(tenant_of_file_key(key), false);
            None
        }
    }

    /// Count one lookup for `tenant` that a caller answered itself (for
    /// example a search that found its segment files already local, or
    /// had to hydrate them), so per-tenant hit rates cover the paths that
    /// check the disk directly instead of calling [`Self::get`].
    pub fn record_lookup(&self, tenant: &str, hit: bool) {
        let (hits, misses) = if hit { (1, 0) } else { (0, 1) };
        self.record_lookups(tenant, hits, misses);
    }

    /// Count `hits` and `misses` lookups for `tenant` at once (for example
    /// every segment of a warm search whose cached hydration verdict says
    /// its scoring files are all local).
    pub fn record_lookups(&self, tenant: &str, hits: u64, misses: u64) {
        if hits == 0 && misses == 0 {
            return;
        }
        let mut tracked = instr::timed_lock(&self.tracked).unwrap();
        tracked.tenants.hits(tenant, hits);
        tracked.tenants.misses(tenant, misses);
    }

    /// True when a segment directory (or file) is already present locally.
    pub fn contains(&self, key: &str) -> bool {
        self.path_for(key).map(|p| p.exists()).unwrap_or(false)
    }

    /// Store a file in the cache by copying `source_path` under `key`.
    pub fn put(&self, key: &str, source_path: &Path) -> Result<CachedFile, KoshaError> {
        let dest = self.path_for(key)?;
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }
        self.write_atomically(key, &dest, |tmp| {
            std::fs::copy(source_path, tmp).map(|_| ())
        })?;
        let new_len = dest.metadata().map(|m| m.len()).unwrap_or(0);
        self.account(key, new_len);
        self.evict_inline(key);
        Ok(CachedFile { local_path: dest })
    }

    /// Store bytes directly under `key` (used when downloading from S3).
    pub fn put_bytes(&self, key: &str, data: &[u8]) -> Result<CachedFile, KoshaError> {
        let dest = self.path_for(key)?;
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)?;
        }
        self.write_atomically(key, &dest, |tmp| std::fs::write(tmp, data))?;
        self.account(key, data.len() as u64);
        self.evict_inline(key);
        Ok(CachedFile { local_path: dest })
    }

    /// The bounded eviction pass [`Self::put`] and [`Self::put_bytes`] run
    /// on the caller's thread after their write, so a caller that stores
    /// files through the cache itself (tools, tests) finds it within its
    /// bound when the call returns, as it always has. These two copy the
    /// bytes in themselves and are called with no lock of the caller's
    /// held; the server's write paths, which may hold a namespace's
    /// publication lock, report files with [`Self::note_external_write`]
    /// and [`Self::track_dir`], which never evict. Skipped while another
    /// pass runs: that pass does the work.
    fn evict_inline(&self, key: &str) {
        let pass = self.enforce_limit_protecting(Some(key), Some(WRITE_PASS_MAX_FILES), false);
        if pass.files > 0 {
            println!(
                "disk cache evicted: files={} freed_mb={:.1} size_mb={:.1} max_mb={:.1}",
                pass.files,
                pass.freed_bytes as f64 / 1048576.0,
                self.total_size() as f64 / 1048576.0,
                self.max_bytes.unwrap_or(u64::MAX) as f64 / 1048576.0
            );
        }
    }

    /// Write `key`'s file through a temp file and a rename
    /// ([`kosha_core::atomic_write_with`]), so a write that fails part-way
    /// (`ENOSPC`, say) never leaves a truncated file that [`Self::get`]
    /// would serve as a hit; an existing file stays as it was.
    fn write_atomically(
        &self,
        key: &str,
        dest: &Path,
        fill: impl FnOnce(&Path) -> std::io::Result<()>,
    ) -> Result<(), KoshaError> {
        kosha_core::atomic_write_with(dest, fill).inspect_err(|e| {
            eprintln!("WARN: disk cache write {key} failed: {e} (partial removed)");
        })
    }

    /// Record `key`'s new size in the running and per-tenant totals and the
    /// LRU order after a write, and wake the background evictor if the
    /// write pushed the cache over `max_bytes`. Never evicts on this
    /// thread: a caller may hold a namespace's publication lock (a publish
    /// that rebases reads the new segments' files through here), and an
    /// eviction pass there stalled every write to the namespace for as
    /// long as the pass took (minutes, on an over-budget ingest pod). The
    /// previous size is the one the cache tracked (zero for a key it never
    /// saw), so a rewrite or a repeated report of the same file never
    /// counts it twice.
    fn account(&self, key: &str, new_len: u64) {
        self.record_size(key, new_len);
        // A removal that ran between this file's write and the accounting
        // above (a namespace deletion, a directory eviction) has already
        // forgotten the key, and would leave it counted with no file
        // behind it: forget it again (one `stat` when the file is there).
        if self
            .path_for(key)
            .is_ok_and(|path| path.symlink_metadata().is_err())
        {
            let mut once = Some(Arc::<str>::from(key));
            self.forget_gone("account", |_| once.take().into_iter().collect());
        }
        self.signal_if_over_budget();
    }

    /// [`Self::account`] without the eviction that may follow. Touches
    /// `key` before sizing it: [`Self::forget_gone`] relies on that order
    /// to never forget a file written back after its removal.
    fn record_size(&self, key: &str, new_len: u64) {
        self.touch(key);
        let old_len = instr::timed_lock(&self.tracked).unwrap().set(key, new_len);
        if let Some(policies) = &self.policies {
            let clock = self.read_clock.load(Ordering::Relaxed);
            policies
                .lock()
                .unwrap()
                .state(tenant_of_file_key(key))
                .upsert(key, new_len, clock, false);
        }
        if new_len >= old_len {
            self.instr.admitted(new_len - old_len);
            self.total_bytes
                .fetch_add(new_len - old_len, Ordering::Relaxed);
        } else {
            self.sub_total(old_len - new_len);
        }
    }

    /// Start tracking every file under directory `key` that is already on
    /// disk (say, a segment an ingest pod wrote itself and has just made
    /// durable in S3), so it counts toward the bound and can be evicted
    /// like a fetched file. Never evicts on this thread: it wakes the
    /// background evictor ([`Self::wait_for_pressure`]) when this puts the
    /// cache over its bound. Returns the bytes tracked.
    /// A file already tracked is re-counted at its current size, never
    /// twice. Atomic-write temps (`.tmp.` in the name) are skipped.
    pub fn track_dir(&self, key: &str) -> u64 {
        let Ok(dir) = self.path_for(key) else {
            return 0;
        };
        let mut files = Vec::new();
        collect_files(&dir, &mut files);
        let mut bytes = 0;
        for (file, len) in files {
            let Some(name) = file.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if name.contains(".tmp.") {
                continue;
            }
            if let Some(key) = self.key_of(&file) {
                self.record_size(&key, len);
                bytes += len;
            }
        }
        self.signal_if_over_budget();
        bytes
    }

    fn sub_total(&self, bytes: u64) {
        let mut total = self.total_bytes.load(Ordering::Relaxed);
        while let Err(actual) = self.total_bytes.compare_exchange_weak(
            total,
            total.saturating_sub(bytes),
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            total = actual;
        }
    }

    /// Record that `key` was already written to disk by something else that
    /// shares this cache's root directory (e.g. `S3Storage`'s own download
    /// path) — updates size accounting and LRU order without re-touching the
    /// file. Use this instead of `put`/`put_bytes` when the bytes are
    /// already on disk at the right path, to avoid a redundant copy.
    pub fn note_external_write(&self, key: &str) {
        let Ok(path) = self.path_for(key) else {
            return;
        };
        let new_len = path.metadata().map(|m| m.len()).unwrap_or(0);
        self.account(key, new_len);
    }

    /// Remove a file, or a whole directory such as a segment, from the
    /// cache. Returns the bytes removed.
    pub fn evict(&self, key: &str) -> Result<u64, KoshaError> {
        self.evict_counted(key, true).map(|(removed, _)| removed)
    }

    /// [`Self::evict`], also returning the counted bytes it freed.
    fn evict_counted(&self, key: &str, explicit: bool) -> Result<(u64, u64), KoshaError> {
        let path = self.path_for(key)?;
        let mut removed = 0;
        let mut tenant = None;
        let mut result = Ok(());
        if path.is_file() {
            removed = path.metadata().map(|m| m.len()).unwrap_or(0);
            let unlinked = ignore_not_found(std::fs::remove_file(&path));
            kosha_core::note_local_removal(&path);
            unlinked?;
            tenant = Some(tenant_of_file_key(key));
        } else if path.is_dir() {
            removed = dir_size(&path);
            // A walk that fails part-way has still unlinked files: those
            // are forgotten below and the survivors stay counted.
            result = ignore_not_found(std::fs::remove_dir_all(&path));
            kosha_core::note_local_removal(&path);
            tenant = Some(tenant_of_dir_key(key));
        }
        if let Some(tenant) = tenant {
            self.note_eviction(tenant, key, explicit);
        }
        // Only bytes the cache counted leave the totals: a directory can
        // hold files written by something that never reported them (an
        // ingest pod's own flushes), and subtracting those would drive the
        // total below real usage, so `KOSHA_CACHE_MAX_BYTES` stops binding.
        let freed = self.forget_gone_under("evict", key.trim_matches('/'));
        result?;
        Ok((removed, freed))
    }

    /// The cache key of a file under the cache root.
    fn key_of(&self, file: &Path) -> Option<String> {
        let rel = file.strip_prefix(&self.cache_dir).ok()?;
        Some(rel.to_string_lossy().replace('\\', "/"))
    }

    /// Count one eviction for `tenant` and bump
    /// [`Self::eviction_generation`]: right after the removal from disk,
    /// before the accounting catches up, so no presence verdict taken in
    /// between outlives the generation it was taken under.
    /// `key` (the file or directory removed) goes to the eviction log for
    /// [`Self::evicted_since`], under the generation it bumped to.
    fn note_eviction(&self, tenant: &str, key: &str, explicit: bool) {
        self.instr.eviction(explicit, key);
        instr::timed_lock(&self.tracked)
            .unwrap()
            .tenants
            .evicted(tenant);
        // Bumped under the log's lock, so the log's generations are
        // consecutive and `evicted_since` can tell what fell off it.
        let mut log = instr::timed_lock(&self.eviction_log).unwrap();
        let generation = self.eviction_generation.fetch_add(1, Ordering::Relaxed) + 1;
        log.push(generation, key.trim_matches('/'));
    }

    /// Forget every tracked key that is `key` or under `key/` and whose
    /// file is no longer on disk (see [`Self::forget_gone`]). Returns the
    /// counted bytes freed.
    fn forget_gone_under(&self, op: &str, key: &str) -> u64 {
        let mut after: Option<Arc<str>> = None;
        self.forget_gone(op, |recency| {
            let batch = recency.keys_under(key, after.as_deref(), FORGET_BATCH);
            if let Some(last) = batch.last() {
                after = Some(Arc::clone(last));
            }
            batch
        })
    }

    /// Drop the keys `next_batch` yields from the LRU order, the size
    /// accounting and the policy state, subtracting only the bytes the
    /// cache tracked, unless the key's file is (again) on disk. At most
    /// [`FORGET_BATCH`] keys per call of `next_batch`, and the cache's
    /// locks are released between batches and while the files are
    /// checked: forgetting a deleted namespace's keys never holds up the
    /// lookups and writes of every other namespace for more than one
    /// batch's map updates. Returns the counted bytes freed.
    ///
    /// A key is forgotten only if it was not touched since its file was
    /// found missing: [`Self::record_size`] touches a key before it sizes
    /// it, so a file written back meanwhile (a search re-fetching an
    /// evicted segment file) is either seen as touched and kept, or
    /// accounted again after this forgot the old entry; never subtracted
    /// twice, never left on disk uncounted. A file removed between its
    /// write and its accounting is forgotten by [`Self::account`]'s own
    /// check.
    fn forget_gone(&self, op: &str, mut next_batch: impl FnMut(&Recency) -> Vec<Arc<str>>) -> u64 {
        let mut freed = 0;
        loop {
            // The next keys, with the tick of each one's last touch (`None`:
            // sized but not in the LRU order).
            let batch: Vec<(Arc<str>, Option<u64>)> = {
                let recency = instr::timed_lock(&self.recency).unwrap();
                let keys = next_batch(&recency);
                if keys.is_empty() {
                    return freed;
                }
                keys.into_iter()
                    .map(|key| {
                        let tick = recency.pos.get(&*key).copied();
                        (key, tick)
                    })
                    .collect()
            };
            // Which of them are gone from disk, with no cache lock held.
            let gone: Vec<(Arc<str>, Option<u64>)> = batch
                .into_iter()
                .filter(|(key, _)| {
                    !self
                        .path_for(key)
                        .is_ok_and(|path| path.symlink_metadata().is_ok())
                })
                .collect();
            if gone.is_empty() {
                continue;
            }
            freed += self.forget_unchanged(op, gone).1;
            // Let a lookup that queued behind this batch in before the next.
            std::thread::yield_now();
        }
    }

    /// Drop each of `keys` that was not touched since the tick given with
    /// it (`None`: not in the LRU order) from the LRU order, the size
    /// accounting and the policy state, under one hold of the `recency`
    /// and `tracked` locks. Returns how many were dropped and the counted
    /// bytes that freed.
    fn forget_unchanged(&self, op: &str, keys: Vec<(Arc<str>, Option<u64>)>) -> (usize, u64) {
        if keys.is_empty() {
            return (0, 0);
        }
        let mut recency = instr::timed_lock(&self.recency).unwrap();
        let mut tracked = instr::timed_lock(&self.tracked).unwrap();
        let held_since = Instant::now();
        let mut freed = 0u64;
        let mut dropped = Vec::with_capacity(keys.len());
        for (key, tick) in keys {
            if recency.pos.get(&*key).copied() == tick {
                recency.remove(&key);
                freed += tracked.forget(&key);
                dropped.push(key);
            }
        }
        drop(tracked);
        drop(recency);
        warn_if_held_long(op, dropped.len(), held_since);
        self.sub_total(freed);
        self.policy_forget(dropped.iter().map(|k| &**k));
        (dropped.len(), freed)
    }

    /// A fresh path under [`TOMBSTONES`] to move a directory or files to,
    /// so they leave the cache tree with one rename while a pin lock is
    /// held and are unlinked after it is released. Unique across restarts
    /// (the process's start time) and across caches in one process.
    fn tombstone(&self) -> Result<PathBuf, KoshaError> {
        static STARTED: OnceLock<u128> = OnceLock::new();
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let started = STARTED.get_or_init(|| {
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        });
        let parent = self.cache_dir.join(TOMBSTONES);
        std::fs::create_dir_all(&parent)?;
        Ok(parent.join(format!(
            "{started}-{}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        )))
    }

    /// Unlink a tombstone (no cache lock held). What a removal that fails
    /// part-way leaves stays counted under its tombstone key, as an
    /// eviction candidate like any other file, and is removed at the next
    /// start at the latest. Returns the bytes left.
    fn empty_tombstone(&self, tomb: &Path) -> (u64, std::io::Result<()>) {
        let removed = ignore_not_found(if tomb.is_dir() {
            std::fs::remove_dir_all(tomb)
        } else {
            Ok(())
        });
        let Err(e) = removed else {
            return (0, Ok(()));
        };
        let mut left = Vec::new();
        collect_files(tomb, &mut left);
        let bytes: u64 = left.iter().map(|(_, len)| len).sum();
        for (file, len) in &left {
            if let Some(key) = self.key_of(file) {
                self.record_size(&key, *len);
            }
        }
        eprintln!(
            "WARN: disk cache: removing {} failed part-way: {e}; {} file(s), {bytes} bytes \
             left there stay counted and are eviction candidates",
            tomb.display(),
            left.len()
        );
        (bytes, Err(e))
    }

    /// Remove a whole directory (a superseded segment) and every file under
    /// it, unless any key at or under `key` is pinned. Returns
    /// `Ok(None)` when a pin blocked the eviction (nothing was removed), or
    /// `Ok(Some(bytes))` with the bytes actually freed on disk (`0` when the
    /// directory was already gone).
    ///
    /// Unlike `evict` on a directory key, this keeps the LRU list and the
    /// running total exact: every file key under the directory leaves the
    /// recency list, and the total drops only by the files the cache was
    /// tracking (files written straight to disk by the indexer were never
    /// counted, so subtracting them would wrap the counter).
    ///
    /// The pin lock is held across the check and a rename that moves the
    /// directory out of the cache tree, so a hydration batch cannot pin a
    /// file in between and then lose it; the files are unlinked and
    /// forgotten after it is released.
    pub fn evict_dir_unless_pinned(&self, key: &str) -> Result<Option<u64>, KoshaError> {
        self.remove_dir_unless_pinned(key, true)
    }

    /// [`Self::evict_dir_unless_pinned`] for a directory whose contents are
    /// now redundant because the data became *more* local: the span cache of
    /// a file that a promotion just landed whole. The bytes and the LRU list
    /// are updated exactly as for an eviction, but this is not one: nothing
    /// that was readable locally stops being readable (the whole file wins
    /// every read), so neither `eviction_generation` nor the tenant's
    /// eviction count moves. Bumping the generation here invalidated the
    /// server's whole-namespace posting presence cache after every promotion,
    /// and each following distinct query re-planned every segment from its
    /// `inverted.idx` (~450 ms on staging) to find nothing to fetch.
    ///
    /// Only for that case: any removal of data a reader may still need goes
    /// through [`Self::evict_dir_unless_pinned`] or [`Self::evict`].
    pub fn drop_superseded_dir_unless_pinned(&self, key: &str) -> Result<Option<u64>, KoshaError> {
        self.remove_dir_unless_pinned(key, false)
    }

    /// Whether any pin is at or under directory `key` (normalised).
    fn pinned_at_or_under(pinned: &HashMap<String, usize>, key: &str) -> bool {
        let prefix = format!("{key}/");
        pinned.keys().any(|k| {
            let k = k.trim_start_matches('/');
            k == key || k.starts_with(&prefix)
        })
    }

    /// [`Self::evict_dir_unless_pinned`] for some of a directory's files:
    /// those directly in directory `key` whose file name `select` picks
    /// (a segment's corrupt vector index, re-downloaded by the next search
    /// that needs it). Only files this cache tracks, i.e. fetched into it:
    /// a file written straight to disk (an indexer's flush, which may not
    /// be in S3 yet) is never removed. Refused, with `Ok(None)`, while any key at or under
    /// `key` is pinned; the check and the renames that move the files out
    /// of the cache tree hold the pin lock, so no search can pin the
    /// segment in between. `Ok(Some(bytes))` is what left the disk (`0`
    /// when nothing matched). Counts as an eviction: bumps
    /// [`Self::eviction_generation`].
    pub fn evict_files_unless_pinned(
        &self,
        key: &str,
        select: impl Fn(&str) -> bool,
    ) -> Result<Option<u64>, KoshaError> {
        let dir = self.path_for(key)?;
        let key = key.trim_matches('/').to_string();
        let tomb = self.tombstone()?;
        let mut result: Result<(), KoshaError> = Ok(());
        let mut moved: Vec<(PathBuf, String, u64)> = Vec::new();
        {
            let pinned = instr::timed_lock(&self.pinned).unwrap();
            let held_since = Instant::now();
            if Self::pinned_at_or_under(&pinned, &key) {
                return Ok(None);
            }
            let tracked = instr::timed_lock(&self.tracked).unwrap();
            let doomed: Vec<(PathBuf, String, u64)> = std::fs::read_dir(&dir)
                .into_iter()
                .flatten()
                .flatten()
                .filter(|entry| entry.file_type().is_ok_and(|t| t.is_file()))
                .filter(|entry| entry.file_name().to_str().is_some_and(&select))
                .filter_map(|entry| {
                    let rel = self.key_of(&entry.path())?;
                    tracked.sizes.contains_key(&rel).then(|| {
                        let len = entry.metadata().map(|m| m.len()).unwrap_or(0);
                        (entry.path(), rel, len)
                    })
                })
                .collect();
            drop(tracked);
            if !doomed.is_empty() {
                std::fs::create_dir(&tomb)?;
            }
            for (path, rel, len) in doomed {
                let to = tomb.join(path.file_name().unwrap_or_default());
                // Already gone (removed by someone else in between): the
                // outcome wanted, and its key is forgotten like the others.
                // A file that cannot be moved (another filesystem) is
                // unlinked in place, as before tombstones.
                let gone = ignore_not_found(std::fs::rename(&path, &to)).or_else(|e| {
                    eprintln!(
                        "WARN: disk cache: moving {} aside failed: {e}; removing it in place",
                        path.display()
                    );
                    ignore_not_found(std::fs::remove_file(&path))
                });
                match gone {
                    Ok(()) => moved.push((path, rel, len)),
                    Err(e) => result = Err(e.into()),
                }
            }
            drop(pinned);
            warn_if_held_long("evict_files_unless_pinned", moved.len(), held_since);
        }
        // Reported after the cache's locks are released: the observer takes
        // its own lock, which must never hold up every cache lookup.
        for (path, _, _) in &moved {
            kosha_core::note_local_removal(path);
        }
        let mut removed_bytes: u64 = moved.iter().map(|(_, _, len)| len).sum();
        // Unlinked before they are forgotten, so the files stay counted
        // until they have left the disk: forgetting first under-counts by
        // what is still being unlinked, and the cache admits that much over
        // `max_bytes`. Also when every rename failed: the tombstone exists,
        // empty.
        let (left, emptied) = self.empty_tombstone(&tomb);
        removed_bytes = removed_bytes.saturating_sub(left);
        if let Err(e) = emptied {
            result = Err(e.into());
        }
        if !moved.is_empty() {
            self.note_eviction(tenant_of_dir_key(&key), &key, true);
            let keys: Vec<Arc<str>> = moved
                .iter()
                .map(|(_, rel, _)| Arc::from(rel.as_str()))
                .collect();
            let mut batches = keys.chunks(FORGET_BATCH);
            self.forget_gone("evict_files_unless_pinned", |_| {
                batches.next().map(<[_]>::to_vec).unwrap_or_default()
            });
        }
        result?;
        Ok(Some(removed_bytes))
    }

    fn remove_dir_unless_pinned(
        &self,
        key: &str,
        is_eviction: bool,
    ) -> Result<Option<u64>, KoshaError> {
        let path = self.path_for(key)?;
        let key = key.trim_matches('/').to_string();
        let tomb = self.tombstone()?;
        // `Ok` once the directory is in the tombstone; `Err` with what a
        // removal in place left when it could not be moved.
        let moved: Result<(), (u64, std::io::Result<()>)> = {
            let pinned = instr::timed_lock(&self.pinned).unwrap();
            let held_since = Instant::now();
            if Self::pinned_at_or_under(&pinned, &key) {
                return Ok(None);
            }
            if !path.is_dir() {
                return Ok(Some(0));
            }
            // One rename however many files the directory holds: from here
            // on nothing can find them under `key`, as if unlinked.
            let moved = match std::fs::rename(&path, &tomb) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Some(0)),
                // It cannot leave its parent (read-only, another
                // filesystem): remove it in place under the pin lock, as
                // before tombstones. A walk that fails part-way has still
                // unlinked files; the survivors stay counted.
                Err(e) => {
                    eprintln!(
                        "WARN: disk cache: moving {} aside failed: {e}; removing it in place",
                        path.display()
                    );
                    let mut files = Vec::new();
                    collect_files(&path, &mut files);
                    let on_disk = files.iter().map(|(_, len)| len).sum();
                    Err((on_disk, std::fs::remove_dir_all(&path)))
                }
            };
            drop(pinned);
            warn_if_held_long("evict_dir_unless_pinned", 1, held_since);
            moved
        };
        // After the cache's locks are released (see
        // `evict_files_unless_pinned`).
        kosha_core::note_local_removal(&path);
        let (on_disk, result) = match moved {
            Ok(()) => {
                let mut files = Vec::new();
                collect_files(&tomb, &mut files);
                (files.iter().map(|(_, len)| len).sum(), None)
            }
            Err((on_disk, removed)) => (on_disk, Some(removed)),
        };
        // Unlinked before they are forgotten (see
        // `evict_files_unless_pinned`); survivors are counted again under
        // their tombstone key, briefly alongside their old one.
        let removed = match result {
            None => self.empty_tombstone(&tomb).1,
            Some(removed) => removed,
        };
        if is_eviction {
            self.note_eviction(tenant_of_dir_key(&key), &key, true);
        }
        self.forget_gone_under("evict_dir_unless_pinned", &key);
        removed?;
        Ok(Some(on_disk))
    }

    /// Remove everything under the directory `prefix` (a deleted
    /// namespace's segments), tracked or not, and drop the tracked keys
    /// below it from the size accounting and LRU order. Only the bytes the
    /// cache had accounted for are subtracted, so files written straight to
    /// disk by the indexer cannot underflow the total. No cache lock is
    /// held while the files are unlinked, and the keys are forgotten in
    /// batches (see [`Self::forget_gone`]).
    pub fn evict_prefix(&self, prefix: &str) -> Result<(), KoshaError> {
        let prefix = prefix.trim_matches('/');
        if prefix.is_empty() {
            return Err(KoshaError::NotFound(
                "refusing to evict the cache root".into(),
            ));
        }
        let dir = self.path_for(prefix)?;
        // Remove first, then forget only what is gone: a walk that fails
        // part-way leaves files on disk (the rest of the namespace when it
        // aborts early), and forgetting those would leave them on disk
        // and untracked until a restart rescans the cache.
        let result = if dir.is_dir() {
            let removed = std::fs::remove_dir_all(&dir);
            kosha_core::note_local_removal(&dir);
            removed
        } else {
            Ok(())
        };
        self.note_eviction(tenant_of_namespace(prefix), prefix, true);
        self.forget_gone_under("evict_prefix", prefix);
        result?;
        Ok(())
    }

    /// Monotonic counter bumped once per file/dir this cache has actually
    /// removed (LRU `enforce_limit_protecting` or an explicit `evict` call) — never on
    /// a no-op `evict` of an already-absent key, and never on
    /// [`Self::drop_superseded_dir_unless_pinned`] (redundant spans of a
    /// file now whole: nothing became less present). Callers that cache their
    /// own "is this file present on disk" verdicts across requests (e.g.
    /// the server's posting-blob presence cache) can snapshot this value
    /// alongside a verdict and treat any change as "something was removed
    /// since — don't trust stale presence verdicts, re-check." Global
    /// rather than per-key by design: the cost of a spurious wide
    /// invalidation (one extra real stat, on the next warm query) is far
    /// cheaper than the plumbing needed for a precise per-key signal, and
    /// eviction is rare relative to query volume, so the blast radius of
    /// "invalidate everything on any eviction" is small in practice.
    ///
    /// Equal to the sum of every tenant's `evictions` in
    /// [`Self::tenant_stats`].
    pub fn eviction_generation(&self) -> u64 {
        self.eviction_generation.load(Ordering::Relaxed)
    }

    /// The keys removed since generation `cursor` of
    /// [`Self::eviction_generation`] (files, segment directories or
    /// namespace prefixes, oldest first), for a caller that keeps derived
    /// state about what is on disk and wants to re-check only what left.
    /// The log keeps the last [`EVICTION_LOG_CAPACITY`] removals:
    /// [`EvictedSince::complete`] is `false` when some removal after
    /// `cursor` already fell off it, and the caller must re-check
    /// everything.
    pub fn evicted_since(&self, cursor: u64) -> EvictedSince {
        let log = instr::timed_lock(&self.eviction_log).unwrap();
        let generation = self.eviction_generation.load(Ordering::Relaxed);
        let complete = generation <= cursor
            || log
                .entries
                .front()
                .is_some_and(|(oldest, _)| *oldest <= cursor + 1);
        let keys = log
            .entries
            .iter()
            .filter(|(g, _)| *g > cursor)
            .map(|(_, k)| k.to_string())
            .collect();
        EvictedSince {
            generation,
            keys,
            complete,
        }
    }

    /// Change the eviction log's bound (tests: overflow it cheaply).
    #[doc(hidden)]
    pub fn set_eviction_log_capacity(&self, capacity: usize) {
        let mut log = instr::timed_lock(&self.eviction_log).unwrap();
        log.capacity = capacity.max(1);
        while log.entries.len() > log.capacity {
            log.entries.pop_front();
        }
    }

    /// Clear the entire cache.
    pub fn clear(&self) -> Result<(), KoshaError> {
        if self.cache_dir.exists() {
            let removed = std::fs::remove_dir_all(&self.cache_dir);
            kosha_core::note_local_removal(&self.cache_dir);
            removed?;
            std::fs::create_dir_all(&self.cache_dir)?;
        }
        let mut recency = instr::timed_lock(&self.recency).unwrap();
        let mut tracked = instr::timed_lock(&self.tracked).unwrap();
        recency.clear();
        tracked.sizes.clear();
        tracked.tenants.clear_bytes();
        tracked.kind_bytes = Default::default();
        drop(tracked);
        drop(recency);
        if let Some(policies) = &self.policies {
            instr::timed_lock(policies).unwrap().by_tenant.clear();
        }
        self.total_bytes.store(0, Ordering::Relaxed);
        Ok(())
    }

    /// Return the total size of cached files in bytes. O(1) — tracked
    /// incrementally rather than walked on every call.
    pub fn total_size(&self) -> u64 {
        self.total_bytes.load(Ordering::Relaxed)
    }

    /// instr (perf branch): evictions by path, caller and file kind, bytes
    /// admitted by purpose, eviction pass time by caller, and tracked bytes
    /// by file kind now.
    pub fn instr_snapshot(&self) -> instr::CacheInstrSnapshot {
        let resident = instr::timed_lock(&self.tracked).unwrap().kind_bytes;
        self.instr.snapshot(resident)
    }

    /// Bytes `tenant` holds in the cache.
    pub fn tenant_bytes(&self, tenant: &str) -> u64 {
        instr::timed_lock(&self.tracked)
            .unwrap()
            .tenants
            .bytes(tenant)
    }

    /// Bytes, hits, misses and evictions for every tenant seen, sorted by
    /// tenant id.
    pub fn tenant_stats(&self) -> Vec<TenantCacheStats> {
        instr::timed_lock(&self.tracked).unwrap().tenants.stats()
    }
}

/// Directory under the cache root that removals move directories and
/// files into, to unlink them after the cache's locks are released (see
/// `Cache::tombstone`). Internal like `_wal` and `_usage`; emptied at start.
const TOMBSTONES: &str = "_evicting";

/// Most keys forgotten per hold of the cache's `recency` and `tracked`
/// locks. Under the locks a key costs a few O(log n) map updates, about
/// 1 µs (its file is checked before, with no lock held), so a batch holds
/// them for about a millisecond: what a search's lookup waits at worst
/// behind a namespace's deletion, whatever the namespace's size.
const FORGET_BATCH: usize = 1024;

/// Holding a cache lock this long stalls every lookup on the pod.
const LONG_LOCK_HOLD: Duration = Duration::from_secs(1);

/// WARN when an operation held the cache's locks for [`LONG_LOCK_HOLD`]
/// or more: which operation, how many keys, how long. Bulk operations
/// only (removals, forgetting), never the per-lookup path.
fn warn_if_held_long(op: &str, keys: usize, held_since: Instant) {
    let held = held_since.elapsed();
    if held >= LONG_LOCK_HOLD {
        eprintln!(
            "WARN: disk cache lock held {:.1}s by {op} ({keys} key(s)): every cache lookup \
             on this pod waited",
            held.as_secs_f64()
        );
    }
}

fn collect_files(dir: &Path, out: &mut Vec<(PathBuf, u64)>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if meta.is_dir() {
            collect_files(&entry.path(), out);
        } else {
            out.push((entry.path(), meta.len()));
        }
    }
}

fn dir_size(path: &Path) -> u64 {
    let mut total = 0u64;
    if let Ok(entries) = std::fs::read_dir(path) {
        for entry in entries.flatten() {
            let meta = match entry.metadata() {
                Ok(m) => m,
                Err(_) => continue,
            };
            if meta.is_dir() {
                total += dir_size(&entry.path());
            } else {
                total += meta.len();
            }
        }
    }
    total
}

impl ScanProgress {
    fn file(&mut self, len: u64) {
        self.files += 1;
        self.bytes += len;
        // Checking the clock on every file would cost more than the stat.
        if self.files.is_multiple_of(4096) && self.last_log.elapsed() >= SCAN_PROGRESS_EVERY {
            self.last_log = Instant::now();
            println!(
                "disk cache: indexing {}: {} file(s), {} so far ({:.0}s)",
                self.root.display(),
                self.files,
                human_bytes(self.bytes),
                self.started.elapsed().as_secs_f64()
            );
        }
    }
}

/// `bytes` for a log line, in the largest binary unit that keeps it >= 1.
pub fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// `Ok` for a removal whose target was already gone (removed by someone
/// else in between): the outcome the caller wanted.
fn ignore_not_found(result: std::io::Result<()>) -> std::io::Result<()> {
    match result {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn evict_prefix_removes_one_namespace_and_keeps_its_neighbours() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-evict-prefix-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::new(dir.clone());
        cache.put_bytes("t/gone/seg-1/a.bin", &[0; 100]).unwrap();
        cache.put_bytes("t/gone2/seg-1/a.bin", &[0; 10]).unwrap();
        // Written behind the cache's back (the indexer does this).
        fs::create_dir_all(dir.join("t/gone/seg-2")).unwrap();
        fs::write(dir.join("t/gone/seg-2/b.bin"), [0; 1000]).unwrap();
        let generation = cache.eviction_generation();

        cache.evict_prefix("t/gone").unwrap();
        assert!(!dir.join("t/gone").exists());
        assert!(cache.contains("t/gone2/seg-1/a.bin"));
        assert_eq!(cache.total_size(), 10, "only tracked bytes are released");
        assert!(cache.eviction_generation() > generation);
        assert!(cache.evict_prefix("/").is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_miss_returns_none() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-miss-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::new(dir.clone());
        assert!(cache.get("nonexistent-key").is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_put_and_get_preserves_hierarchy() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-put-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::new(dir.clone());

        let src = dir.join("source.txt");
        fs::write(&src, b"hello world").unwrap();

        let cached = cache.put("my-ns/my-seg/doc_store.bin", &src).unwrap();
        assert!(cached.local_path.exists());
        assert!(cached.local_path.ends_with("doc_store.bin"));
        assert!(cached.local_path.to_string_lossy().contains("my-ns"));

        let retrieved = cache.get("my-ns/my-seg/doc_store.bin").unwrap();
        assert_eq!(
            fs::read_to_string(retrieved.local_path).unwrap(),
            "hello world"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rejects_path_traversal() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-trav-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::new(dir.clone());
        assert!(cache.path_for("../etc/passwd").is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_evict() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-evict-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::new(dir.clone());

        let src = dir.join("src.txt");
        fs::write(&src, b"data").unwrap();

        cache.put("key.bin", &src).unwrap();
        assert!(cache.get("key.bin").is_some());

        cache.evict("key.bin").unwrap();
        assert!(cache.get("key.bin").is_none());

        // A whole segment directory, including bytes the cache never saw.
        cache.put("ns/seg/a.bin", &src).unwrap();
        fs::write(dir.join("ns/seg/unreported.bin"), b"0123456789").unwrap();
        let before = cache.eviction_generation();
        assert_eq!(cache.evict("ns/seg").unwrap(), 14);
        assert!(!dir.join("ns/seg").exists());
        assert_eq!(cache.eviction_generation(), before + 1);
        assert_eq!(cache.total_size(), 0, "never underflows");
        // Untracked bytes in an evicted directory never offset tracked
        // bytes elsewhere: the total stays what the cache holds.
        cache.put_bytes("other/x.bin", &[0u8; 100]).unwrap();
        cache.put("ns/seg2/a.bin", &src).unwrap();
        fs::write(dir.join("ns/seg2/flushed.bin"), [0u8; 1000]).unwrap();
        assert_eq!(cache.total_size(), 104);
        assert_eq!(cache.evict("ns/seg2").unwrap(), 1004);
        assert_eq!(cache.total_size(), 100);
        assert!(cache
            .recency
            .lock()
            .unwrap()
            .iter()
            .all(|k| !k.starts_with("ns/seg")));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_clear() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-clear-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::new(dir.clone());

        let src = dir.join("src.txt");
        fs::write(&src, b"data").unwrap();

        cache.put("k1", &src).unwrap();
        cache.put("k2", &src).unwrap();
        assert!(cache.total_size() > 0);

        cache.clear().unwrap();
        assert_eq!(cache.total_size(), 0);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn total_size_is_incremental_not_a_directory_walk() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-incremental-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::new(dir.clone());

        cache.put_bytes("a/b.bin", &[0u8; 100]).unwrap();
        cache.put_bytes("a/c.bin", &[0u8; 50]).unwrap();
        assert_eq!(cache.total_size(), 150);

        cache.evict("a/b.bin").unwrap();
        assert_eq!(cache.total_size(), 50);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn eviction_bounds_total_size_lru_first() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-lru-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::with_max_bytes(dir.clone(), Some(100));

        cache.put_bytes("first", &[0u8; 60]).unwrap();
        cache.put_bytes("second", &[0u8; 60]).unwrap();
        // Writing "second" pushed total to 120 > 100, so "first" (LRU) must
        // have been evicted to bring it back under the bound.
        assert!(cache.total_size() <= 100);
        assert!(cache.get("first").is_none());
        assert!(cache.get("second").is_some());

        let _ = fs::remove_dir_all(&dir);
    }

    /// `touch_tree` moves the files under a directory (already local, not
    /// re-written) to the most-recently-used end, so the next eviction
    /// takes an older file instead; it never touches a sibling that only
    /// shares the name's prefix, and never adds a key.
    #[test]
    fn touch_tree_marks_files_under_a_directory_as_recently_used() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-touch-tree-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::with_max_bytes(dir.clone(), Some(200));

        cache.put_bytes("ns/seg/a", &[0u8; 40]).unwrap();
        cache.put_bytes("ns/seg/b", &[0u8; 40]).unwrap();
        cache.put_bytes("ns/segment2/c", &[0u8; 40]).unwrap();
        assert_eq!(cache.touch_tree("ns/seg"), 2);
        assert_eq!(cache.touch_tree("ns/missing"), 0);
        // 120 + 100 > 200: the least recently used file goes, which is now
        // `segment2/c`, not the older but touched `seg/a`.
        cache.put_bytes("ns/seg3/new", &[0u8; 100]).unwrap();
        assert!(cache.total_size() <= 200);
        assert!(!dir.join("ns/segment2/c").exists());
        assert!(dir.join("ns/seg/a").exists());
        assert!(dir.join("ns/seg/b").exists());
    }

    /// `eviction_generation` must bump for an automatic LRU eviction
    /// (`enforce_limit_protecting`'s internal `evict` call), not just an explicit
    /// `Cache::evict` from outside — callers that snapshot this counter to
    /// invalidate their own presence caches (see kosha-server's
    /// `posting_blob_presence`) need to catch space-pressure evictions,
    /// which are exactly the LRU path, not the explicit one.
    #[test]
    fn eviction_generation_bumps_on_automatic_lru_eviction() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-eviction-gen-lru-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::with_max_bytes(dir.clone(), Some(100));

        cache.put_bytes("first", &[0u8; 60]).unwrap();
        assert_eq!(cache.eviction_generation(), 0);

        // Pushes total to 120 > 100, forcing "first" out via enforce_limit.
        cache.put_bytes("second", &[0u8; 60]).unwrap();
        assert_eq!(
            cache.eviction_generation(),
            1,
            "the LRU eviction inside enforce_limit must bump the generation"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// `evicted_since` names what each counted removal took (LRU file,
    /// explicit directory, namespace prefix) after a cursor, and says when
    /// the bounded log no longer covers the cursor.
    #[test]
    fn evicted_since_lists_removed_keys_and_detects_overflow() {
        let dir = std::env::temp_dir().join("kosha-test-cache-evicted-since");
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::with_max_bytes(dir.clone(), Some(100));
        let none = cache.evicted_since(0);
        assert_eq!((none.generation, none.complete), (0, true));
        assert!(none.keys.is_empty());

        cache.put_bytes("t/ns/s1/a.bin", &[0u8; 60]).unwrap();
        // Over 100 bytes: the LRU removes the older file.
        cache.put_bytes("t/ns/s2/b.bin", &[0u8; 60]).unwrap();
        let after_lru = cache.evicted_since(0);
        assert_eq!(after_lru.keys, vec!["t/ns/s1/a.bin".to_string()]);
        assert!(after_lru.complete);
        cache.evict("/t/ns/s2/").unwrap();
        cache.put_bytes("u/ns/s3/c.bin", &[0u8; 10]).unwrap();
        cache.evict_prefix("u/ns").unwrap();
        let since = cache.evicted_since(after_lru.generation);
        assert_eq!(since.keys, vec!["t/ns/s2".to_string(), "u/ns".to_string()]);
        assert!(since.complete);
        assert_eq!(since.generation, cache.eviction_generation());
        assert!(cache.evicted_since(since.generation).keys.is_empty());

        // Two more removals than a log of 2 keeps: cursor 0 is not covered,
        // the last generation is.
        cache.set_eviction_log_capacity(2);
        let gen = cache.eviction_generation();
        for i in 0..3 {
            let key = format!("t/ns/x{i}/f.bin");
            cache.put_bytes(&key, &[0u8; 5]).unwrap();
            cache.evict(&key).unwrap();
        }
        let overflowed = cache.evicted_since(gen);
        assert!(!overflowed.complete);
        assert_eq!(overflowed.keys.len(), 2);
        let covered = cache.evicted_since(gen + 1);
        assert!(covered.complete);
        assert_eq!(covered.keys.len(), 2);

        let _ = fs::remove_dir_all(&dir);
    }

    /// Regression for the BM25 benchmark re-run's bug #5
    /// (`scripts/bench/bm25_scale/RESULTS.md`): "disk-cache LRU evicts
    /// files that in-flight hydration still needs." "first" is oldest and
    /// would normally be the LRU victim (as in
    /// `eviction_bounds_total_size_lru_first`), but it's pinned here — the
    /// sweep must skip it and fall through to "second" (next-oldest,
    /// unpinned) instead of either evicting a pinned key or refusing to
    /// evict anything at all.
    #[test]
    fn pinned_entries_are_skipped_in_favor_of_the_next_oldest_unpinned_entry() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-pin-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::with_max_bytes(dir.clone(), Some(200));

        cache.put_bytes("first", &[0u8; 60]).unwrap();
        cache.pin("first");
        cache.put_bytes("second", &[0u8; 60]).unwrap();
        cache.put_bytes("third", &[0u8; 60]).unwrap();
        // Total so far: 180, under 200 — no eviction yet.
        assert!(cache.get("first").is_some());
        assert!(cache.get("second").is_some());
        assert!(cache.get("third").is_some());

        // Pushes total to 240 > 200: "first" is oldest but pinned, so
        // "second" (next-oldest, unpinned) must be the one evicted instead.
        cache.put_bytes("fourth", &[0u8; 60]).unwrap();
        assert!(
            cache.get("first").is_some(),
            "a pinned entry must survive eviction even though it's the oldest"
        );
        assert!(
            cache.get("second").is_none(),
            "eviction must fall through to the next-oldest *unpinned* entry"
        );
        assert!(cache.get("third").is_some());
        assert!(cache.get("fourth").is_some());

        // Once unpinned, "first" becomes evictable again like any other
        // stale entry — pinning isn't a permanent exemption.
        cache.unpin("first");
        cache.put_bytes("fifth", &[0u8; 60]).unwrap();
        assert!(
            cache.get("first").is_none(),
            "unpinning must restore normal LRU eligibility"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_pinned_directory_holds_every_file_under_it() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-pin-dir-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::with_max_bytes(dir.clone(), Some(200));

        cache
            .put_bytes("ns/seg-a/inverted.idx", &[0u8; 60])
            .unwrap();
        cache.put_bytes("ns/seg-a/filters.bin", &[0u8; 60]).unwrap();
        cache.pin("ns/seg-a");
        cache
            .put_bytes("ns/seg-b/inverted.idx", &[0u8; 60])
            .unwrap();
        // 240 > 200: both seg-a files are older, but the directory pin holds
        // them, so seg-b's file is the one to go.
        cache
            .put_bytes("ns/seg-c/inverted.idx", &[0u8; 60])
            .unwrap();
        assert!(cache.get("ns/seg-a/inverted.idx").is_some());
        assert!(cache.get("ns/seg-a/filters.bin").is_some());
        assert!(cache.get("ns/seg-b/inverted.idx").is_none());
        // A directory pin matches whole path components: "ns/seg" does not
        // hold "ns/seg-a/...".
        let pinned = HashMap::from([("ns/seg".to_string(), 1)]);
        assert!(held(&pinned, "ns/seg/inverted.idx"));
        assert!(!held(&pinned, "ns/seg-a/inverted.idx"));

        let _ = fs::remove_dir_all(&dir);
    }

    /// #242: compaction evicts a superseded segment directory. A pin on any
    /// file under it must block the eviction; otherwise the directory goes,
    /// its file keys leave the LRU list, and the running total drops only
    /// by the bytes the cache was tracking (an untracked file written by the
    /// indexer must not wrap the counter).
    #[test]
    fn evict_dir_unless_pinned_respects_pins_and_keeps_accounting_exact() {
        let dir =
            std::env::temp_dir().join(format!("kosha-test-cache-evict-dir-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::new(dir.clone());
        cache
            .put_bytes("ns/seg-a/doc_store.bin", &[0u8; 40])
            .unwrap();
        cache
            .put_bytes("ns/seg-a/inverted.idx", &[0u8; 10])
            .unwrap();
        cache
            .put_bytes("ns/seg-a2/doc_store.bin", &[0u8; 7])
            .unwrap();
        // Written straight to disk, never accounted (an indexer flush).
        fs::write(dir.join("ns/seg-a/filters.bin"), [0u8; 5]).unwrap();
        assert_eq!(cache.total_size(), 57);

        cache.pin("ns/seg-a/inverted.idx");
        assert_eq!(cache.evict_dir_unless_pinned("ns/seg-a").unwrap(), None);
        assert!(dir.join("ns/seg-a/doc_store.bin").exists(), "pinned: kept");
        cache.unpin("ns/seg-a/inverted.idx");

        let gen = cache.eviction_generation();
        assert_eq!(
            cache.evict_dir_unless_pinned("ns/seg-a").unwrap(),
            Some(55),
            "all bytes on disk, tracked or not"
        );
        assert!(!dir.join("ns/seg-a").exists());
        assert_eq!(cache.total_size(), 7, "only tracked bytes subtracted");
        assert!(cache.eviction_generation() > gen);
        assert!(!cache
            .recency
            .lock()
            .unwrap()
            .iter()
            .any(|k| k.starts_with("ns/seg-a/")));
        // A sibling whose name shares the prefix is untouched, and an
        // already-gone directory is a no-op.
        assert!(cache.get("ns/seg-a2/doc_store.bin").is_some());
        assert_eq!(cache.evict_dir_unless_pinned("ns/seg-a").unwrap(), Some(0));
        let _ = fs::remove_dir_all(&dir);
    }

    /// Only the selected files of the directory go, never while anything
    /// in it is pinned (a search's segment pin), and the accounting stays
    /// exact.
    #[test]
    fn evict_files_unless_pinned_removes_only_selected_files() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-evict-files-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::new(dir.clone());
        cache.put_bytes("ns/seg/vector.idx", &[0u8; 40]).unwrap();
        cache.put_bytes("ns/seg/vector.offsets", &[0u8; 8]).unwrap();
        cache.put_bytes("ns/seg/inverted.idx", &[0u8; 10]).unwrap();
        // Written straight to disk, never accounted (an indexer flush).
        fs::write(dir.join("ns/seg/vector.1.idx"), [0u8; 5]).unwrap();
        assert_eq!(cache.total_size(), 58);
        let vector = |name: &str| name.starts_with("vector.");

        cache.pin("ns/seg");
        assert_eq!(
            cache.evict_files_unless_pinned("ns/seg", vector).unwrap(),
            None
        );
        assert!(dir.join("ns/seg/vector.idx").exists(), "pinned: kept");
        cache.unpin("ns/seg");

        let gen = cache.eviction_generation();
        assert_eq!(
            cache.evict_files_unless_pinned("ns/seg", vector).unwrap(),
            Some(48)
        );
        assert!(!dir.join("ns/seg/vector.idx").exists());
        assert!(!dir.join("ns/seg/vector.offsets").exists());
        assert!(cache.get("ns/seg/inverted.idx").is_some(), "not selected");
        assert!(dir.join("ns/seg/vector.1.idx").exists(), "untracked: kept");
        assert_eq!(cache.total_size(), 10);
        assert!(cache.eviction_generation() > gen);
        // Nothing left to select: a no-op that is not an eviction.
        let gen = cache.eviction_generation();
        assert_eq!(
            cache.evict_files_unless_pinned("ns/seg", vector).unwrap(),
            Some(0)
        );
        assert_eq!(cache.eviction_generation(), gen);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Every removal is reported (to kosha-segment's span listing cache,
    /// through `kosha_core::note_local_removal`) only once the cache's own
    /// locks are released: the observer takes its own lock, and holding the
    /// cache's global locks across it would stall every lookup behind it.
    #[test]
    fn removals_are_reported_after_the_cache_locks_are_released() {
        use std::sync::{Mutex as StdMutex, OnceLock as StdOnceLock};
        static CACHE: StdOnceLock<Cache> = StdOnceLock::new();
        static SEEN: StdMutex<Vec<(PathBuf, bool)>> = StdMutex::new(Vec::new());
        fn observe(path: &Path) {
            let free = CACHE.get().is_some_and(|c| {
                c.recency.try_lock().is_ok()
                    && c.pinned.try_lock().is_ok()
                    && c.tracked.try_lock().is_ok()
            });
            SEEN.lock().unwrap().push((path.to_path_buf(), free));
        }
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-removal-report-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = CACHE.get_or_init(|| Cache::new(dir.clone()));
        assert!(kosha_core::observe_local_removals(observe));
        for key in [
            "t/ns/seg/doc_store.bin.spans/0-10",
            "t/ns/seg/doc_store.bin.spans/10-20",
            "t/ns/seg/vector.idx",
            "t/ns/seg2/postings-00.bin.spans/0-10",
            "t/ns/seg3/a.bin",
        ] {
            cache.put_bytes(key, &[0u8; 10]).unwrap();
        }
        cache.evict("t/ns/seg/doc_store.bin.spans/0-10").unwrap();
        cache
            .evict_files_unless_pinned("t/ns/seg", |name| name == "vector.idx")
            .unwrap();
        cache
            .drop_superseded_dir_unless_pinned("t/ns/seg2/postings-00.bin.spans")
            .unwrap();
        cache.evict_dir_unless_pinned("t/ns/seg3").unwrap();
        // Only this test's removals: other tests' caches report through
        // the same process-wide observer, at any moment of this one.
        let seen: Vec<(PathBuf, bool)> = SEEN
            .lock()
            .unwrap()
            .iter()
            .filter(|(p, _)| p.starts_with(&dir))
            .cloned()
            .collect();
        let reported: Vec<PathBuf> = seen.iter().map(|(p, _)| p.clone()).collect();
        for key in [
            "t/ns/seg/doc_store.bin.spans/0-10",
            "t/ns/seg/vector.idx",
            "t/ns/seg2/postings-00.bin.spans",
            "t/ns/seg3",
        ] {
            assert!(
                reported.contains(&dir.join(key)),
                "{key} not reported: {seen:?}"
            );
        }
        assert!(
            seen.iter().all(|(_, free)| *free),
            "reported under a lock: {seen:?}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// Dropping the spans of a file a promotion just landed whole frees the
    /// bytes exactly like an eviction but is not one: the eviction
    /// generation (which invalidates the server's posting presence cache)
    /// and the tenant's eviction count stay put, pins still block it, and a
    /// real eviction afterwards still bumps both.
    #[test]
    fn dropping_superseded_spans_is_not_an_eviction() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-superseded-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::new(dir.clone());
        cache
            .put_bytes("acme/ns/seg/postings-00.bin.spans/0-10", &[0u8; 10])
            .unwrap();
        cache
            .put_bytes("acme/ns/seg/postings-00.bin", &[0u8; 30])
            .unwrap();
        cache
            .put_bytes("acme/ns/seg/postings-01.bin", &[0u8; 5])
            .unwrap();
        let evictions = |c: &Cache| {
            c.tenant_stats()
                .iter()
                .find(|s| s.tenant == "acme")
                .map_or(0, |s| s.evictions)
        };

        cache.pin("acme/ns/seg/postings-00.bin.spans/0-10");
        assert_eq!(
            cache
                .drop_superseded_dir_unless_pinned("acme/ns/seg/postings-00.bin.spans")
                .unwrap(),
            None
        );
        cache.unpin("acme/ns/seg/postings-00.bin.spans/0-10");

        assert_eq!(
            cache
                .drop_superseded_dir_unless_pinned("acme/ns/seg/postings-00.bin.spans")
                .unwrap(),
            Some(10)
        );
        assert!(!dir.join("acme/ns/seg/postings-00.bin.spans").exists());
        assert_eq!(cache.total_size(), 35, "the spans' bytes left the total");
        assert_eq!(cache.eviction_generation(), 0, "not an eviction");
        assert_eq!(evictions(&cache), 0);

        cache.evict("acme/ns/seg/postings-01.bin").unwrap();
        assert_eq!(
            cache.eviction_generation(),
            1,
            "a real eviction still bumps"
        );
        assert_eq!(evictions(&cache), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #342 review: evicting a span-cache directory
    /// (`{ns}/{seg}/{file}.spans`) counts against the file's tenant, not a
    /// pseudo-tenant named after a bare namespace.
    #[test]
    fn span_dir_evictions_count_against_the_files_tenant() {
        assert_eq!(tenant_of_dir_key("docs/seg/doc_store.bin.spans"), "_legacy");
        assert_eq!(tenant_of_dir_key("docs/_shard-0001/seg/x.spans"), "_legacy");
        assert_eq!(
            tenant_of_dir_key("acme/docs/seg/doc_store.bin.spans"),
            "acme"
        );
        assert_eq!(tenant_of_dir_key("acme/docs/seg"), "acme");
        assert_eq!(tenant_of_dir_key("docs/seg"), "_legacy");

        let dir =
            std::env::temp_dir().join(format!("kosha-test-cache-span-dir-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::new(dir.clone());
        cache
            .put_bytes("docs/seg-1/doc_store.bin.spans/0-10", &[0u8; 10])
            .unwrap();
        cache
            .put_bytes("acme/docs/seg-1/postings-00.bin.spans/0-4", &[0u8; 4])
            .unwrap();
        cache
            .put_bytes("acme/docs/seg-2/doc_store.bin.spans/0-4", &[0u8; 4])
            .unwrap();
        assert_eq!(
            cache
                .evict_dir_unless_pinned("docs/seg-1/doc_store.bin.spans")
                .unwrap(),
            Some(10)
        );
        assert_eq!(
            cache
                .evict_dir_unless_pinned("acme/docs/seg-1/postings-00.bin.spans")
                .unwrap(),
            Some(4)
        );
        cache.evict("acme/docs/seg-2/doc_store.bin.spans").unwrap();
        let stats = cache.tenant_stats();
        let evictions = |t: &str| {
            stats
                .iter()
                .find(|s| s.tenant == t)
                .map_or(0, |s| s.evictions)
        };
        assert_eq!(evictions("_legacy"), 1);
        assert_eq!(evictions("acme"), 2);
        assert!(
            stats.iter().all(|s| s.tenant != "docs"),
            "no pseudo-tenant: {stats:?}"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// When *everything* remaining is pinned, eviction must give up rather
    /// than evict a pinned key — the same "nothing safe left to evict"
    /// fallback as a single file bigger than the whole bound.
    #[test]
    fn enforce_limit_stops_when_every_remaining_entry_is_pinned() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-pin-all-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::with_max_bytes(dir.clone(), Some(100));

        // Pin both keys *before* writing them — `pin` doesn't require the
        // key to exist yet, and pinning after the write that would trigger
        // eviction is too late (enforce_limit runs synchronously inside
        // that same write, before a subsequent `pin` call could land).
        cache.pin("first");
        cache.pin("second");
        cache.put_bytes("first", &[0u8; 60]).unwrap();
        cache.put_bytes("second", &[0u8; 60]).unwrap();
        // Total is 120 > 100, but both entries are pinned — nothing evictable.
        assert!(cache.total_size() > 100);
        assert!(cache.get("first").is_some());
        assert!(cache.get("second").is_some());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn pin_is_ref_counted_and_unpin_is_safe_on_an_unpinned_key() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-pin-refcount-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        let cache = Cache::with_max_bytes(dir.clone(), Some(100));

        cache.put_bytes("first", &[0u8; 60]).unwrap();
        cache.pin("first");
        cache.pin("first"); // two concurrent pins on the same key
        cache.unpin("first"); // only one released — still pinned
        assert!(cache.is_pinned("first"));

        cache.put_bytes("second", &[0u8; 60]).unwrap();
        assert!(
            cache.get("first").is_some(),
            "one remaining pin must still block eviction"
        );

        cache.unpin("first"); // second (matching) release
        assert!(!cache.is_pinned("first"));

        // Unpinning an already-unpinned (or never-pinned) key must not panic.
        cache.unpin("first");
        cache.unpin("never-pinned-key");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_eviction_never_removes_recovery_log_or_sequence() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-wal-safety-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        fs::create_dir_all(dir.join("_wal")).unwrap();
        fs::write(dir.join("_wal/sequence"), b"100").unwrap();
        fs::write(dir.join("_wal/record.wal"), [1u8; 100]).unwrap();
        fs::create_dir_all(dir.join("_wal.migrated-1")).unwrap();
        fs::write(dir.join("_wal.migrated-1/record.wal"), [2u8; 100]).unwrap();
        // The usage-metering spool (#348) is not cache content either.
        fs::create_dir_all(dir.join("_usage")).unwrap();
        fs::write(dir.join("_usage/sealed-1.jsonl"), [3u8; 100]).unwrap();
        // Nor is the confirmed-upload journal (#857).
        fs::create_dir_all(dir.join("_upload_journal")).unwrap();
        fs::write(dir.join("_upload_journal/confirmed-uploads"), [4u8; 100]).unwrap();
        let cache = Cache::with_max_bytes(dir.clone(), Some(1));
        cache.put_bytes("ns/seg/large.bin", &[0u8; 10]).unwrap();
        assert!(dir.join("_usage/sealed-1.jsonl").exists());
        assert!(dir.join("_upload_journal/confirmed-uploads").exists());
        assert!(dir.join("_wal.migrated-1/record.wal").exists());
        assert_eq!(fs::read(dir.join("_wal/sequence")).unwrap(), b"100");
        assert_eq!(
            fs::read(dir.join("_wal/record.wal")).unwrap(),
            vec![1u8; 100]
        );
        fs::remove_dir_all(dir).unwrap();
    }

    /// Tenant B's repeat pass over its warm set: the fraction of lookups
    /// that hit.
    fn repeat_pass_hit_rate(cache: &Cache, keys: &[String]) -> f64 {
        let hits = keys.iter().filter(|k| cache.get(k).is_some()).count();
        hits as f64 / keys.len() as f64
    }

    /// #342: tenant A streaming a working set larger than the whole cache
    /// must not flush tenant B's warm set. Under plain LRU every B file is
    /// older than A's stream and would all be gone.
    #[test]
    fn a_tenant_streaming_past_the_cache_leaves_another_tenants_warm_set() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-tenant-iso-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let floor = 2_000;
        let cache = Cache::with_tenant_shares(dir.clone(), Some(10_000), TenantShares::new(floor));
        let warm: Vec<String> = (0..40)
            .map(|i| format!("beta/docs/seg-1/f{i}.bin"))
            .collect();
        for key in &warm {
            cache.put_bytes(key, &[0u8; 100]).unwrap();
        }
        // A cold namespace five times B's set, twice the whole cache.
        for i in 0..200 {
            cache
                .put_bytes(&format!("acme/big/seg-{i}/doc_store.bin"), &[0u8; 100])
                .unwrap();
        }
        assert!(cache.total_size() <= 10_000);
        assert!(
            cache.tenant_bytes("beta") >= floor,
            "B keeps at least its floor ({} bytes)",
            cache.tenant_bytes("beta")
        );
        // B was under its fair share (5,000), so it lost nothing at all.
        let rate = repeat_pass_hit_rate(&cache, &warm);
        assert!(rate >= 0.95, "B's warm hit rate stays within bound: {rate}");
        let stats = cache.tenant_stats();
        let acme = stats.iter().find(|s| s.tenant == "acme").unwrap();
        let beta = stats.iter().find(|s| s.tenant == "beta").unwrap();
        assert!(acme.evictions >= 100, "A paid for its own stream");
        assert_eq!(beta.evictions, 0);
        assert_eq!(beta.hits, 40);
        assert_eq!(
            stats.iter().map(|s| s.evictions).sum::<u64>(),
            cache.eviction_generation(),
            "per-tenant evictions add up to the generation"
        );
        assert_eq!(
            stats.iter().map(|s| s.bytes).sum::<u64>(),
            cache.total_size()
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// A low-weight tenant whose warm set is over its weighted share is
    /// trimmed to its floor, never below, while the other tenant streams.
    #[test]
    fn a_low_weight_tenant_keeps_its_floor() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-tenant-floor-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let floor = 2_000;
        let shares = TenantShares::new(floor).with_weights(Some(std::sync::Arc::new(|t: &str| {
            if t == "acme" {
                9
            } else {
                1
            }
        })));
        let cache = Cache::with_tenant_shares(dir.clone(), Some(10_000), shares);
        let warm: Vec<String> = (0..50)
            .map(|i| format!("beta/docs/seg-1/f{i}.bin"))
            .collect();
        for key in &warm {
            cache.put_bytes(key, &[0u8; 100]).unwrap();
        }
        for i in 0..300 {
            cache
                .put_bytes(&format!("acme/big/seg-{i}/doc_store.bin"), &[0u8; 100])
                .unwrap();
            assert!(cache.tenant_bytes("beta") >= floor);
        }
        assert!(cache.total_size() <= 10_000);
        assert_eq!(cache.tenant_bytes("beta"), floor, "trimmed to its floor");
        // The most recently used part of B's set survived.
        let rate = repeat_pass_hit_rate(&cache, &warm[30..]);
        assert_eq!(rate, 1.0);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A tenant whose keys are all pinned (its cold hydration batch is in
    /// progress) holds most of a large cache. Every eviction must still
    /// pick the other tenant's oldest unpinned key, and each tenant's own
    /// recency list must stay in step with the global one.
    #[test]
    fn eviction_with_one_tenant_fully_pinned_picks_from_the_other() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-tenant-pinned-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::with_tenant_shares(dir.clone(), Some(50_000), TenantShares::new(0));
        let pinned: Vec<String> = (0..2_000)
            .map(|i| format!("acme/cold/seg-{}/f{i}.bin", i / 100))
            .collect();
        for key in &pinned {
            cache.pin(key);
            cache.put_bytes(key, &[0u8; 10]).unwrap();
        }
        // acme: 20,000 bytes, all pinned. beta streams past the bound.
        for i in 0..5_000 {
            cache
                .put_bytes(&format!("beta/docs/seg-{}/f{i}.bin", i / 100), &[0u8; 10])
                .unwrap();
        }
        assert!(cache.total_size() <= 50_000);
        assert_eq!(cache.tenant_bytes("acme"), 20_000, "pins hold");
        assert_eq!(cache.tenant_bytes("beta"), 30_000);
        // beta lost its oldest files, kept its newest.
        assert!(cache.get("beta/docs/seg-0/f0.bin").is_none());
        assert!(cache.get("beta/docs/seg-49/f4999.bin").is_some());
        {
            let recency = cache.recency.lock().unwrap();
            let per_tenant: usize = recency.by_tenant.values().map(BTreeMap::len).sum();
            assert_eq!(per_tenant, recency.all.len());
            assert_eq!(recency.pos.len(), recency.all.len());
            assert_eq!(recency.by_tenant["acme"].len(), 2_000);
        }
        for key in &pinned {
            cache.unpin(key);
        }
        // Once unpinned, a third tenant's write is paid for by beta, which
        // is over its share, not by the larger-but-under-share acme.
        cache
            .put_bytes("gamma/docs/seg/new.bin", &[0u8; 10])
            .unwrap();
        assert_eq!(cache.tenant_bytes("acme"), 20_000);
        assert_eq!(cache.tenant_bytes("beta"), 29_990);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A key reported twice (a cached file noted again after a hydration
    /// race) is counted once, for the total and for its tenant.
    #[test]
    fn re_reporting_a_tracked_file_does_not_double_count() {
        let dir =
            std::env::temp_dir().join(format!("kosha-test-cache-rereport-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::new(dir.clone());
        cache.put_bytes("acme/docs/seg/a.bin", &[0u8; 30]).unwrap();
        cache.note_external_write("acme/docs/seg/a.bin");
        cache.note_external_write("acme/docs/seg/a.bin");
        assert_eq!(cache.total_size(), 30);
        assert_eq!(cache.tenant_bytes("acme"), 30);
        cache.put_bytes("acme/docs/seg/a.bin", &[0u8; 10]).unwrap();
        assert_eq!(cache.total_size(), 10);
        assert_eq!(cache.tenant_bytes("acme"), 10);
        cache.record_lookup("acme", false);
        assert_eq!(cache.tenant_stats()[0].misses, 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn scan_existing_accounts_for_pre_populated_cache_dir() {
        let dir_guard = tempfile::Builder::new()
            .prefix("kosha-test-cache-prescan-")
            .tempdir()
            .unwrap();
        let dir = dir_guard.path().to_path_buf();
        fs::create_dir_all(dir.join("ns/seg")).unwrap();
        fs::write(dir.join("ns/seg/doc_store.bin"), [0u8; 42]).unwrap();

        let cache = Cache::new(dir.clone());
        assert_eq!(cache.total_size(), 42);

        let _ = fs::remove_dir_all(&dir);
    }

    // ---- #389: opt-in scan-resistant policies -------------------------

    fn policy_cache(name: &str, policy: Option<CachePolicy>, max: u64) -> (Cache, PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-policy-{name}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::with_options(
            dir.clone(),
            CacheOptions {
                max_bytes: Some(max),
                policy,
                classify: None,
                exact_accounting: false,
            },
        );
        (cache, dir)
    }

    /// One search that hydrates `key` (100 bytes) and reads it: the search's
    /// own hint must not make the new file look re-read.
    fn one_touch_search(cache: &Cache, ns: &str, seg: &str) {
        let t = cache.begin_read();
        let key = format!("{ns}/{seg}/doc_store.bin");
        cache.put_bytes(&key, &[0u8; 100]).unwrap();
        cache.note_reads(
            t,
            &[ReadHint::File {
                dir: &format!("{ns}/{seg}"),
                file: "doc_store.bin",
            }],
        );
    }

    /// A hot segment re-read by every search while a stream of one-touch
    /// segments (a scan: warmup of a cold namespace, a one-off query) flows
    /// through a cache 10 files big. Returns whether the hot files survived.
    /// `ns` is the namespace directory: `ns` (pre-#262 layout) or
    /// `default/ns` (the server's tenant-scoped layout).
    fn hot_survives_scan_in(policy: Option<CachePolicy>, ns: &str) -> bool {
        let name = format!(
            "{}-{}",
            policy.map_or("legacy", CachePolicy::as_str),
            ns.replace('/', "_")
        );
        let (cache, dir) = policy_cache(&name, policy, 1000);
        let hot = format!("{ns}/hot");
        let t = cache.begin_read();
        cache
            .put_bytes(&format!("{hot}/inverted.idx"), &[0u8; 100])
            .unwrap();
        cache
            .put_bytes(&format!("{hot}/footer.json"), &[0u8; 100])
            .unwrap();
        cache.note_reads(
            t,
            &[ReadHint::Class {
                dir: &hot,
                class: CLASS_ANY,
            }],
        );
        for i in 0..40 {
            let t = cache.begin_read();
            cache.note_reads(
                t,
                &[ReadHint::Class {
                    dir: &hot,
                    class: CLASS_ANY,
                }],
            );
            one_touch_search(&cache, ns, &format!("scan-{i}"));
            assert!(cache.total_size() <= 1000);
        }
        // `contains`, not `get`: `get` would itself count as a read.
        let survived = cache.contains(&format!("{hot}/inverted.idx"))
            && cache.contains(&format!("{hot}/footer.json"));
        let _ = fs::remove_dir_all(&dir);
        survived
    }

    fn hot_survives_scan(policy: Option<CachePolicy>) -> bool {
        hot_survives_scan_in(policy, "ns")
    }

    /// The server's real layout is `{tenant}/{ns}/{segment}/{file}` (#262)
    /// and its hints name `{tenant}/{ns}/{segment}`. Grouping by the first
    /// two key components (the original #389 prototype) dropped every hint
    /// there, so both policies degraded to FIFO; this is the regression test.
    #[test]
    fn policies_keep_re_read_entries_under_the_tenant_scoped_layout() {
        assert!(!hot_survives_scan_in(None, "default/msmarco"));
        assert!(hot_survives_scan_in(
            Some(CachePolicy::Sieve),
            "default/msmarco"
        ));
        assert!(hot_survives_scan_in(
            Some(CachePolicy::S3Fifo),
            "default/msmarco"
        ));
    }

    /// Span-cache entries under the tenant layout belong to the segment
    /// file they cache ranges of, and a `File` hint for that file reaches
    /// them.
    #[test]
    fn span_entries_under_the_tenant_layout_take_file_hints() {
        fn classify(name: &str) -> u8 {
            if name.starts_with("postings-") {
                1
            } else {
                0
            }
        }
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-policy-tenant-spans-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::with_options(
            dir.clone(),
            CacheOptions {
                max_bytes: Some(300),
                policy: Some(CachePolicy::Sieve),
                classify: Some(classify),
                ..CacheOptions::default()
            },
        );
        let seg = "default/msmarco/seg-1";
        cache
            .put_bytes(&format!("{seg}/postings-02.bin.spans/0-10"), &[0u8; 100])
            .unwrap();
        cache
            .put_bytes(&format!("{seg}/doc_store.bin.spans/0-10"), &[0u8; 100])
            .unwrap();
        cache
            .put_bytes(&format!("{seg}/postings-03.bin"), &[0u8; 100])
            .unwrap();
        let t = cache.begin_read();
        cache.note_reads(
            t,
            &[ReadHint::File {
                dir: seg,
                file: "postings-02.bin",
            }],
        );
        cache.put_bytes("default/other/seg/a", &[0u8; 100]).unwrap();
        // One eviction: the oldest unread entry (the doc-store span), not
        // the read posting span.
        assert!(cache.contains(&format!("{seg}/postings-02.bin.spans/0-10")));
        assert!(!cache.contains(&format!("{seg}/doc_store.bin.spans/0-10")));
        assert!(cache.contains(&format!("{seg}/postings-03.bin")));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_policy_evicts_re_read_entries_under_a_one_touch_scan() {
        // Today's behaviour, unchanged by default: read hints are ignored
        // and eviction is insertion order, so the scan flushes the hot set.
        assert!(!hot_survives_scan(None));
    }

    #[test]
    fn sieve_keeps_re_read_entries_under_a_one_touch_scan() {
        assert!(hot_survives_scan(Some(CachePolicy::Sieve)));
    }

    #[test]
    fn s3fifo_keeps_re_read_entries_under_a_one_touch_scan() {
        assert!(hot_survives_scan(Some(CachePolicy::S3Fifo)));
    }

    #[test]
    fn policies_still_evict_hot_entries_once_they_stop_being_read() {
        for policy in [CachePolicy::Sieve, CachePolicy::S3Fifo] {
            let (cache, dir) =
                policy_cache(&format!("cooled-{}", policy.as_str()), Some(policy), 1000);
            cache.put_bytes("ns/hot/inverted.idx", &[0u8; 100]).unwrap();
            for _ in 0..3 {
                let t = cache.begin_read();
                cache.note_reads(
                    t,
                    &[ReadHint::File {
                        dir: "ns/hot",
                        file: "inverted.idx",
                    }],
                );
            }
            // A sliding working set: each round one new segment arrives
            // and the latest eight are re-read; older ones go cold, as does
            // the formerly hot segment.
            for round in 0..30 {
                let seg = format!("ns/new-{round}");
                let t = cache.begin_read();
                cache
                    .put_bytes(&format!("{seg}/inverted.idx"), &[0u8; 100])
                    .unwrap();
                cache.note_reads(
                    t,
                    &[ReadHint::File {
                        dir: &seg,
                        file: "inverted.idx",
                    }],
                );
                let live: Vec<String> = (round.max(7) - 7..=round)
                    .map(|i| format!("ns/new-{i}"))
                    .collect();
                for _ in 0..2 {
                    let t = cache.begin_read();
                    let hints: Vec<ReadHint<'_>> = live
                        .iter()
                        .map(|dir| ReadHint::File {
                            dir,
                            file: "inverted.idx",
                        })
                        .collect();
                    cache.note_reads(t, &hints);
                }
            }
            let live_kept = (22..30)
                .filter(|i| cache.contains(&format!("ns/new-{i}/inverted.idx")))
                .count();
            assert_eq!(live_kept, 8, "{policy:?}: the live set stays");
            assert!(
                !cache.contains("ns/hot/inverted.idx"),
                "{policy:?}: frequency must decay, not pin forever"
            );
            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn class_and_file_hints_only_visit_what_they_name() {
        fn classify(name: &str) -> u8 {
            if name.starts_with("postings-") {
                1
            } else {
                0
            }
        }
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-policy-hints-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::with_options(
            dir.clone(),
            CacheOptions {
                max_bytes: Some(400),
                policy: Some(CachePolicy::Sieve),
                classify: Some(classify),
                exact_accounting: false,
            },
        );
        cache.put_bytes("ns/s/footer.json", &[0u8; 100]).unwrap();
        cache
            .put_bytes("ns/s/postings-01.bin", &[0u8; 100])
            .unwrap();
        // A span-cache entry belongs to the shard it caches.
        cache
            .put_bytes("ns/s/postings-02.bin.spans/0-10", &[0u8; 100])
            .unwrap();
        cache
            .put_bytes("ns/s/postings-03.bin", &[0u8; 100])
            .unwrap();
        let t = cache.begin_read();
        cache.note_reads(
            t,
            &[
                ReadHint::Class {
                    dir: "ns/s",
                    class: 0,
                },
                ReadHint::File {
                    dir: "ns/s",
                    file: "postings-02.bin",
                },
            ],
        );
        // Two more files force two evictions: the unread shards 01 and 03.
        cache.put_bytes("ns/other/a", &[0u8; 100]).unwrap();
        cache.put_bytes("ns/other/b", &[0u8; 100]).unwrap();
        assert!(cache.contains("ns/s/footer.json"));
        assert!(cache.contains("ns/s/postings-02.bin.spans/0-10"));
        assert!(!cache.contains("ns/s/postings-01.bin"));
        assert!(!cache.contains("ns/s/postings-03.bin"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn policy_accounting_does_not_double_count_a_re_noted_file() {
        let (cache, dir) = policy_cache("renote", Some(CachePolicy::S3Fifo), 10_000);
        fs::create_dir_all(dir.join("ns/seg")).unwrap();
        fs::write(dir.join("ns/seg/inverted.idx"), [0u8; 70]).unwrap();
        // The hydration path notes every file of a batch, including files
        // it found already local.
        cache.note_external_write("ns/seg/inverted.idx");
        cache.note_external_write("ns/seg/inverted.idx");
        assert_eq!(cache.total_size(), 70);
        let (small, main) = cache
            .policies
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .by_tenant
            .values()
            .map(|state| state.queue_bytes())
            .fold((0, 0), |(s, m), (a, b)| (s + a, m + b));
        assert_eq!(small + main, 70);
        cache.evict("ns/seg").unwrap();
        assert_eq!(cache.total_size(), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #389 added `exact_accounting` (KOSHA_CACHE_ACCOUNTING=exact) because
    /// the legacy path counted a re-noted file twice. #342 made the cache
    /// count each tracked key once on every path, so the option is now
    /// accepted for compatibility and changes nothing: totals are exact
    /// either way.
    #[test]
    fn accounting_is_exact_with_or_without_the_superseded_option() {
        for exact in [false, true] {
            let dir = std::env::temp_dir().join(format!(
                "kosha-test-cache-exact-{exact}-{}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&dir);
            let cache = Cache::with_options(
                dir.clone(),
                CacheOptions {
                    max_bytes: Some(10_000),
                    exact_accounting: exact,
                    ..CacheOptions::default()
                },
            );
            assert!(cache.exact_accounting());
            fs::create_dir_all(dir.join("default/ns/seg")).unwrap();
            fs::write(dir.join("default/ns/seg/inverted.idx"), [0u8; 70]).unwrap();
            cache.note_external_write("default/ns/seg/inverted.idx");
            cache.note_external_write("default/ns/seg/inverted.idx");
            assert_eq!(cache.total_size(), 70);
            cache.evict("default/ns/seg").unwrap();
            assert_eq!(cache.total_size(), 0);
            fs::create_dir_all(dir.join("default/ns/seg")).unwrap();
            fs::write(dir.join("default/ns/seg/inverted.idx"), [0u8; 30]).unwrap();
            cache.note_external_write("default/ns/seg/inverted.idx");
            assert_eq!(cache.total_size(), 30);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn policies_respect_pins_and_forget_external_evictions() {
        for policy in [CachePolicy::Sieve, CachePolicy::S3Fifo] {
            let (cache, dir) =
                policy_cache(&format!("pins-{}", policy.as_str()), Some(policy), 200);
            cache.pin("ns/a/x");
            cache.put_bytes("ns/a/x", &[0u8; 100]).unwrap();
            cache.put_bytes("ns/b/x", &[0u8; 100]).unwrap();
            cache.put_bytes("ns/c/x", &[0u8; 100]).unwrap();
            assert!(cache.contains("ns/a/x"), "{policy:?}: pinned survives");
            assert!(!cache.contains("ns/b/x"));
            cache.unpin("ns/a/x");
            // Externally evicted keys leave the policy too: the next victim
            // is a live file, so the bound still holds.
            cache.evict_prefix("ns/c").unwrap();
            cache.put_bytes("ns/d/x", &[0u8; 100]).unwrap();
            cache.put_bytes("ns/e/x", &[0u8; 100]).unwrap();
            assert!(cache.total_size() <= 200);
            // Everything pinned: stop instead of spinning.
            cache.clear().unwrap();
            assert_eq!(cache.total_size(), 0);
            for seg in ["p", "q", "r"] {
                let key = format!("ns/{seg}/x");
                cache.pin(&key);
                cache.put_bytes(&key, &[0u8; 100]).unwrap();
            }
            assert_eq!(cache.total_size(), 300);
            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn policy_adopts_files_found_on_disk_at_startup() {
        for policy in [CachePolicy::Sieve, CachePolicy::S3Fifo] {
            let dir = std::env::temp_dir().join(format!(
                "kosha-test-cache-policy-prescan-{}-{}",
                policy.as_str(),
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(dir.join("ns/seg")).unwrap();
            fs::write(dir.join("ns/seg/a"), [0u8; 100]).unwrap();
            fs::write(dir.join("ns/seg/b"), [0u8; 100]).unwrap();
            let cache = Cache::with_options(
                dir.clone(),
                CacheOptions {
                    max_bytes: Some(150),
                    policy: Some(policy),
                    classify: None,
                    exact_accounting: false,
                },
            );
            // Construction never evicts (#854); the background pass does,
            // through the policy's state for the files it adopted.
            assert_eq!(cache.total_size(), 200, "{policy:?}");
            let pass = cache.evict_over_budget(16);
            assert_eq!(pass.files, 1, "{policy:?}");
            assert_eq!(cache.total_size(), 100, "{policy:?}");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// #854: a cache found over its bound at startup is not evicted while
    /// it is constructed; bounded background passes bring it under the
    /// bound least recently used first, and never touch a key the
    /// `evictable` filter refuses (a file with no durable copy elsewhere).
    #[test]
    fn over_budget_at_startup_is_evicted_in_the_background_durable_files_only() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-startup-over-budget-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        // Ten 100-byte segments, oldest first; seg-8 and seg-9 (the newest)
        // and seg-0 (the oldest) are not durable.
        for i in 0..10 {
            let seg = dir.join(format!("ns/seg-{i}"));
            fs::create_dir_all(&seg).unwrap();
            fs::write(seg.join("doc_store.bin"), [0u8; 100]).unwrap();
            let mtime = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000 + i);
            fs::File::options()
                .write(true)
                .open(seg.join("doc_store.bin"))
                .unwrap()
                .set_modified(mtime)
                .unwrap();
        }
        let cache = Cache::with_max_bytes(dir.clone(), Some(450));
        assert_eq!(cache.total_size(), 1000, "construction must not evict");
        assert_eq!(cache.over_budget_bytes(), 550);
        for i in 0..10 {
            assert!(dir.join(format!("ns/seg-{i}/doc_store.bin")).exists());
        }
        let not_durable = ["ns/seg-0/", "ns/seg-8/", "ns/seg-9/"];
        cache.set_evictable(std::sync::Arc::new(move |key: &str| {
            !not_durable.iter().any(|p| key.starts_with(p))
        }));

        // Bounded passes: two files at a time.
        let first = cache.evict_over_budget(2);
        assert_eq!(first.files, 2);
        assert!(!first.stuck);
        // Least recently used durable files first: seg-1, seg-2.
        assert!(!dir.join("ns/seg-1/doc_store.bin").exists());
        assert!(!dir.join("ns/seg-2/doc_store.bin").exists());
        let mut passes = 1;
        while cache.over_budget_bytes() > 0 && passes < 10 {
            cache.evict_over_budget(2);
            passes += 1;
        }
        assert!(cache.total_size() <= 450, "{}", cache.total_size());
        for seg in ["seg-0", "seg-8", "seg-9"] {
            assert!(
                dir.join(format!("ns/{seg}/doc_store.bin")).exists(),
                "{seg} has no durable copy and must never be evicted"
            );
        }

        // A bound only non-durable files could satisfy: the pass stops,
        // stuck, instead of deleting them.
        let small = Cache::with_max_bytes(dir.clone(), Some(100));
        small.set_evictable(std::sync::Arc::new(move |key: &str| {
            !not_durable.iter().any(|p| key.starts_with(p))
        }));
        let mut pass = small.evict_over_budget(100);
        while !pass.stuck && pass.files > 0 {
            pass = small.evict_over_budget(100);
        }
        assert!(pass.stuck);
        assert_eq!(small.total_size(), 300);
        let _ = fs::remove_dir_all(&dir);
    }

    /// #854 follow-on: files written straight to disk (an ingest pod's own
    /// flushed segment) count toward the bound once tracked, without the
    /// tracking call evicting anything itself.
    #[test]
    fn track_dir_counts_files_written_outside_the_cache_without_evicting() {
        let dir =
            std::env::temp_dir().join(format!("kosha-test-cache-track-dir-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::with_max_bytes(dir.clone(), Some(150));
        cache
            .put_bytes("ns/old/doc_store.bin", &[0u8; 100])
            .unwrap();
        let seg = dir.join("ns/new");
        fs::create_dir_all(&seg).unwrap();
        fs::write(seg.join("doc_store.bin"), [0u8; 80]).unwrap();
        fs::write(seg.join("inverted.idx"), [0u8; 20]).unwrap();
        fs::write(seg.join(".inverted.idx.tmp.1.2"), [0u8; 5]).unwrap();
        assert_eq!(cache.total_size(), 100);

        assert_eq!(cache.track_dir("ns/new"), 100);
        assert_eq!(cache.total_size(), 200);
        assert!(
            dir.join("ns/old/doc_store.bin").exists(),
            "tracking never evicts"
        );
        // Tracking again re-counts, never doubles.
        assert_eq!(cache.track_dir("ns/new"), 100);
        assert_eq!(cache.total_size(), 200);

        let pass = cache.evict_over_budget(8);
        assert_eq!(pass.files, 1);
        assert!(!dir.join("ns/old/doc_store.bin").exists());
        assert_eq!(cache.total_size(), 100);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn human_bytes_picks_a_readable_unit() {
        assert_eq!(human_bytes(512), "512 B");
        assert_eq!(human_bytes(1536), "1.5 KiB");
        assert_eq!(human_bytes(1_200_000_000_000), "1.1 TiB");
    }

    #[test]
    fn policy_parse_defaults_to_legacy() {
        assert_eq!(CachePolicy::parse(None), Ok(None));
        assert_eq!(CachePolicy::parse(Some("")), Ok(None));
        assert_eq!(CachePolicy::parse(Some("legacy")), Ok(None));
        assert_eq!(
            CachePolicy::parse(Some("SIEVE")),
            Ok(Some(CachePolicy::Sieve))
        );
        assert_eq!(
            CachePolicy::parse(Some("s3-fifo")),
            Ok(Some(CachePolicy::S3Fifo))
        );
        assert!(CachePolicy::parse(Some("arc")).is_err());
        // Without a bound there is nothing to evict, so no policy state.
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-policy-unbounded-{}",
            std::process::id()
        ));
        let cache = Cache::with_options(
            dir.clone(),
            CacheOptions {
                max_bytes: None,
                policy: Some(CachePolicy::Sieve),
                classify: None,
                exact_accounting: false,
            },
        );
        assert!(!cache.tracks_reads());
        assert_eq!(cache.begin_read(), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    // ---- #389 x #342: the policy chooses within the tenant #342 picks ----

    fn two_tenant_cache(name: &str, policy: Option<CachePolicy>) -> (Cache, PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-policy-tenants-{name}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::with_options_and_shares(
            dir.clone(),
            CacheOptions {
                max_bytes: Some(1000),
                policy,
                ..CacheOptions::default()
            },
            TenantShares::default(),
        );
        (cache, dir)
    }

    /// Tenant `a` streams one-touch segments through a full cache while
    /// tenant `b` holds two files, under its fair share. Whatever the policy,
    /// #342 still decides that `a` (over its share) pays, so `b` keeps its
    /// files.
    #[test]
    fn tenant_floors_hold_with_or_without_a_policy() {
        for policy in [None, Some(CachePolicy::Sieve), Some(CachePolicy::S3Fifo)] {
            let name = policy.map_or("legacy", CachePolicy::as_str);
            let (cache, dir) = two_tenant_cache(name, policy);
            cache
                .put_bytes("b/ns/seg-b/inverted.idx", &[0u8; 100])
                .unwrap();
            cache
                .put_bytes("b/ns/seg-b/footer.json", &[0u8; 100])
                .unwrap();
            for i in 0..20 {
                let t = cache.begin_read();
                let seg = format!("a/ns/seg-{i}");
                cache
                    .put_bytes(&format!("{seg}/doc_store.bin"), &[0u8; 100])
                    .unwrap();
                cache.note_reads(
                    t,
                    &[ReadHint::File {
                        dir: &seg,
                        file: "doc_store.bin",
                    }],
                );
                assert!(cache.total_size() <= 1000, "{name}: bound holds");
            }
            assert!(
                cache.contains("b/ns/seg-b/inverted.idx")
                    && cache.contains("b/ns/seg-b/footer.json"),
                "{name}: the tenant under its share keeps its files"
            );
            assert_eq!(cache.tenant_bytes("b"), 200, "{name}");
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// Evicting from tenant `a` must not scan tenant `b`'s policy state: a
    /// read `b` reported stays unconsumed (no visited bit cleared, no S3-FIFO
    /// rotation or frequency change) until `b` itself is chosen.
    #[test]
    fn evicting_one_tenant_leaves_another_tenants_policy_state_alone() {
        for policy in [CachePolicy::Sieve, CachePolicy::S3Fifo] {
            let (cache, dir) =
                two_tenant_cache(&format!("isolation-{}", policy.as_str()), Some(policy));
            cache
                .put_bytes("b/ns/seg-b/inverted.idx", &[0u8; 100])
                .unwrap();
            let t = cache.begin_read();
            cache.note_reads(
                t,
                &[ReadHint::File {
                    dir: "b/ns/seg-b",
                    file: "inverted.idx",
                }],
            );
            let before = cache.policy_pending_reads("b/ns/seg-b/inverted.idx");
            assert!(
                before.is_some_and(|n| n > 0),
                "{policy:?}: the hint reached b's state: {before:?}"
            );
            for i in 0..20 {
                cache
                    .put_bytes(&format!("a/ns/seg-{i}/doc_store.bin"), &[0u8; 100])
                    .unwrap();
            }
            assert_eq!(
                cache.policy_pending_reads("b/ns/seg-b/inverted.idx"),
                before,
                "{policy:?}: a's evictions never visited b's entries"
            );
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// A victim whose file cannot be removed used to stay first in the LRU
    /// list, so `enforce_limit_protecting` re-picked it forever on the writer thread.
    /// It must be skipped (left on disk, still counted) and the next
    /// victim evicted instead.
    #[cfg(unix)]
    #[test]
    fn failed_eviction_is_skipped_not_retried_forever() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-evict-fail-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = std::sync::Arc::new(Cache::with_max_bytes(dir.clone(), Some(100)));
        cache.put_bytes("t/ns/locked/x.bin", &[0; 40]).unwrap();
        cache.put_bytes("t/ns/seg-z/z.bin", &[0; 40]).unwrap();
        let locked = dir.join("t/ns/locked");
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o555)).unwrap();
        if fs::write(locked.join("probe"), b"").is_ok() {
            // Running as root: permissions do not stop the removal.
            println!("skipped: running as root, a read-only directory cannot block removal");
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
            let _ = fs::remove_dir_all(&dir);
            return;
        }

        let (done, finished) = std::sync::mpsc::channel();
        let writer = std::sync::Arc::clone(&cache);
        std::thread::spawn(move || {
            let result = writer.put_bytes("t/ns/seg-y/y.bin", &[0; 40]).map(|_| ());
            let _ = done.send(result);
        });
        let result = finished.recv_timeout(std::time::Duration::from_secs(10));
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
        let result = result.expect("put_bytes must not spin on an eviction that keeps failing");
        assert!(result.is_ok());
        assert!(locked.join("x.bin").exists(), "the locked file stays");
        assert!(
            !cache.contains("t/ns/seg-z/z.bin"),
            "the next victim is evicted instead"
        );
        assert!(cache.contains("t/ns/seg-y/y.bin"));
        assert_eq!(cache.total_size(), 80, "the undeletable file stays counted");
        let _ = fs::remove_dir_all(&dir);
    }

    /// A cache with a tracked 100-byte file in each of `t/ns/seg-a`,
    /// `t/ns/seg-b/{in_b}` and `t/ns/seg-c`, and `seg-b` read-only: a
    /// removal walk cannot unlink `seg-b/x.bin` (it survives), and unlinks
    /// `seg-b/inner/x.bin` but then cannot rmdir `inner` (it is gone, and
    /// the walk still fails). `None` when running as root (permissions do
    /// not block removal).
    #[cfg(unix)]
    fn cache_with_a_locked_segment(name: &str, in_b: &str) -> Option<(PathBuf, Cache)> {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("kosha-test-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::new(dir.clone());
        for file in ["seg-a/x.bin", &format!("seg-b/{in_b}"), "seg-c/x.bin"] {
            cache.put_bytes(&format!("t/ns/{file}"), &[0; 100]).unwrap();
        }
        let locked = dir.join("t/ns/seg-b");
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o555)).unwrap();
        if fs::write(locked.join("probe"), b"").is_ok() {
            println!("skipped: running as root, a read-only directory cannot block removal");
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o755)).unwrap();
            let _ = fs::remove_dir_all(&dir);
            return None;
        }
        Some((dir, cache))
    }

    /// After a removal that failed part-way, the cache counts exactly the
    /// tracked files still on disk: each one tracked, nothing removed
    /// tracked.
    #[cfg(unix)]
    fn assert_counts_exactly_what_is_left(dir: &Path, cache: &Cache) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir.join("t/ns/seg-b"), fs::Permissions::from_mode(0o755)).unwrap();
        let mut left = Vec::new();
        collect_files(dir, &mut left);
        let left: Vec<String> = left
            .iter()
            .map(|(f, _)| f.strip_prefix(dir).unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            cache.total_size(),
            100 * left.len() as u64,
            "left: {left:?}"
        );
        let recency = cache.recency.lock().unwrap();
        let mut tracked: Vec<&str> = recency.iter().map(|k| &**k).collect();
        tracked.sort();
        let mut left: Vec<&str> = left.iter().map(String::as_str).collect();
        left.sort();
        assert_eq!(tracked, left, "tracked keys are the files on disk");
    }

    /// Namespace deletion forgot every key under the prefix before removing
    /// it, so a walk that failed part-way left the files it had not
    /// removed (with an early abort, the rest of the namespace) on disk and
    /// untracked until a restart (finding 33).
    #[cfg(unix)]
    #[test]
    fn evict_prefix_that_fails_part_way_keeps_the_survivors_counted() {
        let Some((dir, cache)) = cache_with_a_locked_segment("evict-prefix-partial", "x.bin")
        else {
            return;
        };
        let generation = cache.eviction_generation();
        assert!(cache.evict_prefix("t/ns").is_err());
        assert!(cache.eviction_generation() > generation);
        assert!(
            dir.join("t/ns/seg-b/x.bin").exists(),
            "it cannot be unlinked"
        );
        assert_counts_exactly_what_is_left(&dir, &cache);
        let _ = fs::remove_dir_all(&dir);
    }

    /// `evict` of a directory returned before forgetting anything, so the
    /// files its walk had already unlinked stayed counted (finding 33).
    #[cfg(unix)]
    #[test]
    fn evict_dir_that_fails_part_way_forgets_only_what_it_removed() {
        let Some((dir, cache)) = cache_with_a_locked_segment("evict-dir-partial", "inner/x.bin")
        else {
            return;
        };
        assert!(cache.evict("t/ns").is_err());
        assert!(
            !dir.join("t/ns/seg-b/inner/x.bin").exists(),
            "unlinked before the failure"
        );
        assert_counts_exactly_what_is_left(&dir, &cache);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A write that fails part-way leaves the cached file as it was (no
    /// truncated file for `get` to serve as a hit), its size unchanged,
    /// and no temp file behind.
    #[test]
    fn failed_write_leaves_no_partial_file() {
        let dir =
            std::env::temp_dir().join(format!("kosha-test-cache-partial-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::with_max_bytes(dir.clone(), Some(1000));
        cache.put_bytes("t/ns/seg/a.bin", &[0; 100]).unwrap();

        let dest = cache.path_for("t/ns/seg/a.bin").unwrap();
        let result = cache.write_atomically("t/ns/seg/a.bin", &dest, |tmp| {
            fs::write(tmp, [1u8; 10])?;
            Err(std::io::Error::other("no space left on device"))
        });
        assert!(result.is_err());
        assert_eq!(
            fs::read(&dest).unwrap(),
            vec![0u8; 100],
            "the old file is intact"
        );
        assert_eq!(cache.total_size(), 100);
        assert_eq!(
            fs::read_dir(dest.parent().unwrap()).unwrap().count(),
            1,
            "no temp file left"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    /// Staging 12-03 (stall-rebase): a namespace DELETE on the ingest held
    /// the cache's `recency`/`tracked` locks for 14-23 min in
    /// `evict_prefix` -> `forget_removed` -> `Recency::retain`, which scans
    /// the tenant's whole LRU list once per dropped key (quadratic). Every
    /// search hydration (`note_external_write` -> `account`) waited behind
    /// it, in every namespace of the tenant. Forgetting a deleted
    /// namespace's keys must not hold the cache for time that grows with
    /// (deleted keys x tenant keys).
    #[test]
    fn evict_prefix_does_not_hold_the_cache_for_quadratic_time() {
        use std::time::{Duration, Instant};
        const PER_NS: usize = 40_000;
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-evict-quadratic-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        // Files on disk before the cache opens: the startup scan tracks
        // them all (as on a restarted ingest), in one tenant.
        for ns in ["keep", "gone"] {
            for seg in 0..PER_NS / 100 {
                let seg_dir = dir.join(format!("t/{ns}/seg-{seg:05}"));
                fs::create_dir_all(&seg_dir).unwrap();
                for f in 0..100 {
                    fs::write(seg_dir.join(format!("f{f:03}.bin")), [1u8]).unwrap();
                }
            }
        }
        let cache = std::sync::Arc::new(Cache::new(dir.clone()));
        assert_eq!(cache.total_size(), 2 * PER_NS as u64);

        let deleting = {
            let cache = std::sync::Arc::clone(&cache);
            std::thread::spawn(move || {
                let t = Instant::now();
                cache.evict_prefix("t/gone").unwrap();
                t.elapsed()
            })
        };
        // Search hydrations in a neighbouring namespace for as long as the
        // delete runs: the longest single cache access is what a search
        // waits.
        let mut waited = Duration::ZERO;
        while !deleting.is_finished() {
            let t = Instant::now();
            cache.note_external_write("t/keep/seg-00000/f000.bin");
            waited = waited.max(t.elapsed());
            std::thread::sleep(Duration::from_millis(5));
        }
        let delete_took = deleting.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(cache.total_size(), PER_NS as u64);
        assert!(
            waited < Duration::from_millis(500),
            "a cache access waited {waited:?} behind evict_prefix of {PER_NS} keys \
             (evict_prefix took {delete_took:?})"
        );
    }

    /// Files on disk before the cache opens, so the startup scan tracks
    /// them all (as on a restarted ingest): `per_ns` 1-byte files in each
    /// of `namespaces`, 100 per segment directory.
    fn cache_over_files(name: &str, namespaces: &[&str], per_ns: usize) -> (PathBuf, Cache) {
        let dir = std::env::temp_dir().join(format!("kosha-test-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        for ns in namespaces {
            for seg in 0..per_ns / 100 {
                let seg_dir = dir.join(format!("{ns}/seg-{seg:05}"));
                fs::create_dir_all(&seg_dir).unwrap();
                for f in 0..100 {
                    fs::write(seg_dir.join(format!("f{f:03}.bin")), [1u8]).unwrap();
                }
            }
        }
        let cache = Cache::new(dir.clone());
        assert_eq!(cache.total_size(), (namespaces.len() * per_ns) as u64);
        (dir, cache)
    }

    /// Run `op` on another thread while this one accounts a write to
    /// `neighbour` every 5 ms (what a search hydration does). Returns the
    /// longest single access and how long `op` took.
    fn longest_access_during(
        cache: &std::sync::Arc<Cache>,
        neighbour: &str,
        op: impl FnOnce(&Cache) + Send + 'static,
    ) -> (std::time::Duration, std::time::Duration) {
        use std::time::{Duration, Instant};
        let running = {
            let cache = std::sync::Arc::clone(cache);
            std::thread::spawn(move || {
                let t = Instant::now();
                op(&cache);
                t.elapsed()
            })
        };
        let mut waited = Duration::ZERO;
        while !running.is_finished() {
            let t = Instant::now();
            cache.note_external_write(neighbour);
            waited = waited.max(t.elapsed());
            std::thread::sleep(Duration::from_millis(5));
        }
        (waited, running.join().unwrap())
    }

    /// Tenant deletion (namespace_deletion.rs) deletes the tenant's
    /// namespaces one by one, then its prefix. Each namespace's keys were
    /// forgotten with one scan of the tenant's whole list per key, under
    /// the locks every tenant's lookups take.
    #[test]
    fn deleting_a_tenant_does_not_hold_the_cache_for_quadratic_time() {
        const PER_NS: usize = 5_000;
        let (dir, cache) = cache_over_files(
            "cache-tenant-delete",
            &["t/ns-0", "t/ns-1", "t/ns-2", "t/ns-3", "u/keep"],
            PER_NS,
        );
        let cache = std::sync::Arc::new(cache);
        let (waited, took) = longest_access_during(&cache, "u/keep/seg-00000/f000.bin", |cache| {
            for ns in ["t/ns-3", "t/ns-2", "t/ns-1", "t/ns-0", "t"] {
                cache.evict_prefix(ns).unwrap();
            }
        });
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(cache.total_size(), PER_NS as u64);
        assert_eq!(cache.tenant_bytes("t"), 0);
        assert!(
            waited < std::time::Duration::from_millis(500),
            "a cache access waited {waited:?} behind a tenant deletion (took {took:?})"
        );
    }

    /// The LRU loop evicts one victim per lock hold, but forgetting each
    /// victim scanned every tracked key: a write that pushed the cache far
    /// over its bound took victims x keys. The victims here are files
    /// removed behind the cache's back (as a compaction's superseded
    /// directories can be), so the time is the loop's own bookkeeping, not
    /// the filesystem's unlinks.
    #[test]
    fn an_eviction_storm_takes_time_linear_in_its_victims() {
        use std::time::{Duration, Instant};
        const KEYS: usize = 40_000;
        let (dir, cache) = cache_over_files("cache-evict-storm", &["t/a"], KEYS);
        drop(cache);
        let cache = Cache::with_max_bytes(dir.clone(), Some(KEYS as u64));
        fs::remove_dir_all(dir.join("t/a")).unwrap();
        let t = Instant::now();
        // Half the bound in one write: `put_bytes` evicts up to
        // `WRITE_PASS_MAX_FILES` and `evict_over_budget` finishes the
        // remaining oldest KEYS / 2 keys, one victim at a time.
        cache
            .put_bytes("t/b/seg/big.bin", &vec![0u8; KEYS / 2])
            .unwrap();
        cache.evict_over_budget(KEYS as u64);
        let took = t.elapsed();
        let _ = fs::remove_dir_all(&dir);
        assert_eq!(cache.total_size(), KEYS as u64);
        assert_eq!(cache.recency.lock().unwrap().all.len(), KEYS / 2 + 1);
        assert!(
            took < Duration::from_secs(20),
            "evicting {} of {KEYS} keys took {took:?}",
            KEYS / 2
        );
    }

    /// The tick-indexed LRU order evicts exactly what the per-key-scan
    /// lists it replaced did: the same global order and the same oldest
    /// unpinned key per tenant, on a random mix of touches, removals,
    /// directory forgets and pins.
    #[test]
    fn recency_order_matches_the_list_implementation_it_replaced() {
        /// The implementation before the stall-rebase fix, as the oracle.
        #[derive(Default)]
        struct Lists {
            all: std::collections::VecDeque<String>,
            by_tenant: HashMap<String, std::collections::VecDeque<String>>,
        }
        fn remove_from(list: &mut std::collections::VecDeque<String>, key: &str) -> bool {
            match list.iter().position(|k| k == key) {
                Some(pos) => {
                    list.remove(pos);
                    true
                }
                None => false,
            }
        }
        impl Lists {
            fn touch(&mut self, key: &str) {
                remove_from(&mut self.all, key);
                self.all.push_back(key.to_string());
                let list = self
                    .by_tenant
                    .entry(tenant_of_file_key(key).to_string())
                    .or_default();
                remove_from(list, key);
                list.push_back(key.to_string());
            }
            fn remove(&mut self, key: &str) -> bool {
                if !remove_from(&mut self.all, key) {
                    return false;
                }
                let tenant = tenant_of_file_key(key);
                if let Some(list) = self.by_tenant.get_mut(tenant) {
                    remove_from(list, key);
                    if list.is_empty() {
                        self.by_tenant.remove(tenant);
                    }
                }
                true
            }
            fn oldest_unpinned_of(
                &self,
                tenant: &str,
                pinned: &HashMap<String, usize>,
            ) -> Option<&String> {
                self.by_tenant
                    .get(tenant)?
                    .iter()
                    .find(|k| !held(pinned, k))
            }
        }
        // xorshift64*: deterministic, no dependency.
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = |n: u64| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            state.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
        };
        // Segment names whose directory keys sort around each other's
        // (`s1` < `s1-b` < `s1/...` < `s10`), as `keys_under` must not
        // stop at a sibling or run into one.
        const SEGS: [&str; 5] = ["s", "s1", "s1-b", "s10", "s2"];
        let key = |t: u64, ns: u64, seg: u64, f: u64| {
            format!("t{t}/ns{ns}/{}/f{f}.bin", SEGS[seg as usize])
        };
        let initial: Vec<String> = (0..200).map(|i| key(i % 3, i % 4, i % 5, i)).collect();
        let mut lists = Lists::default();
        for k in &initial {
            lists.touch(k);
        }
        let mut ticks = Recency::from_order(initial);
        let mut pinned: HashMap<String, usize> = HashMap::new();
        for step in 0..20_000 {
            let k = key(next(3), next(4), next(5), next(300));
            match next(10) {
                0..=5 => {
                    lists.touch(&k);
                    ticks.touch(&k);
                }
                6 | 7 => assert_eq!(lists.remove(&k), ticks.remove(&k), "step {step}"),
                8 => {
                    // Forget a segment directory, as `forget_gone_under` does.
                    let dir = format!("t{}/ns{}/{}", next(3), next(4), SEGS[next(5) as usize]);
                    let below = format!("{dir}/");
                    let mut under = ticks.keys_under(&dir, None, 7);
                    while let Some(last) = under.last().cloned() {
                        for k in &under {
                            assert!(
                                **k == *dir || k.starts_with(&below),
                                "step {step}: {k} is not under {dir}"
                            );
                            assert!(lists.remove(k) && ticks.remove(k), "step {step}");
                        }
                        under = ticks.keys_under(&dir, Some(&last), 7);
                    }
                    assert!(
                        !lists.all.iter().any(|k| k.starts_with(&below)),
                        "step {step}: keys_under missed a key"
                    );
                }
                _ => {
                    let seg = format!("t{}/ns{}/{}", next(3), next(4), SEGS[next(5) as usize]);
                    if pinned.remove(&seg).is_none() {
                        pinned.insert(seg, 1);
                    }
                }
            }
            if step % 97 == 0 {
                let order: Vec<&str> = ticks.iter().map(|k| &**k).collect();
                let expected: Vec<&str> = lists.all.iter().map(String::as_str).collect();
                assert_eq!(order, expected, "step {step}: global order");
                for t in 0..3 {
                    let tenant = format!("t{t}");
                    assert_eq!(
                        ticks
                            .oldest_unpinned_of(&tenant, &|k| held(&pinned, k))
                            .map(|k| &**k),
                        lists
                            .oldest_unpinned_of(&tenant, &pinned)
                            .map(String::as_str),
                        "step {step}: victim of {tenant}"
                    );
                }
                assert_eq!(ticks.pos.len(), ticks.all.len());
                let per_tenant: usize = ticks.by_tenant.values().map(BTreeMap::len).sum();
                assert_eq!(per_tenant, ticks.all.len());
            }
        }
    }

    /// Every tracked key is a file on disk and every file on disk is
    /// tracked, with the total equal to their sizes.
    fn assert_accounting_matches_disk(dir: &Path, cache: &Cache) {
        let mut files = Vec::new();
        collect_files(dir, &mut files);
        let mut on_disk: Vec<String> = files
            .iter()
            .map(|(f, _)| f.strip_prefix(dir).unwrap().to_string_lossy().into_owned())
            .collect();
        on_disk.sort();
        let bytes: u64 = files.iter().map(|(_, len)| len).sum();
        let recency = cache.recency.lock().unwrap();
        let tracked = cache.tracked.lock().unwrap();
        let mut in_lru: Vec<String> = recency.iter().map(|k| k.to_string()).collect();
        in_lru.sort();
        let mut sized: Vec<String> = tracked.sizes.keys().cloned().collect();
        sized.sort();
        assert_eq!(in_lru, on_disk, "LRU keys are the files on disk");
        assert_eq!(sized, on_disk, "sized keys are the files on disk");
        assert_eq!(cache.total_size(), bytes, "total is what is on disk");
        assert_eq!(tracked.sizes.values().sum::<u64>(), bytes);
    }

    /// A file removed between its write and its accounting (a namespace
    /// deletion's walk landing between a hydration's write and its
    /// `account`, after the deletion forgot the key) is not left counted
    /// with nothing on disk.
    #[test]
    fn a_file_removed_before_it_is_accounted_is_not_counted() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-removed-before-account-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::new(dir.clone());
        cache.put_bytes("t/ns/seg/keep.bin", &[0u8; 5]).unwrap();
        // A new file: written, removed, then accounted.
        cache.account("t/ns/seg/gone.bin", 10);
        assert_eq!(cache.total_size(), 5);
        assert!(!cache
            .tracked
            .lock()
            .unwrap()
            .sizes
            .contains_key("t/ns/seg/gone.bin"));
        assert!(!cache
            .recency
            .lock()
            .unwrap()
            .pos
            .contains_key("t/ns/seg/gone.bin"));
        // A rewrite of a tracked file, removed before it was accounted.
        fs::remove_file(dir.join("t/ns/seg/keep.bin")).unwrap();
        cache.account("t/ns/seg/keep.bin", 7);
        assert_eq!(cache.total_size(), 0);
        assert_eq!(cache.tenant_bytes("t"), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A directory eviction keeps counting the files it moved aside until
    /// they have left the disk: forgetting them first under-counted by up
    /// to a segment while it was unlinked, and the cache admitted that much
    /// over `max_bytes`. A sample of the total is compared with the bytes
    /// still on disk counted after it (disk only shrinks meanwhile).
    #[test]
    fn a_directory_eviction_never_counts_less_than_is_on_disk() {
        const FILES: usize = 3_000;
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-undercount-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = std::sync::Arc::new(Cache::new(dir.clone()));
        for round in 0..3 {
            for f in 0..FILES {
                cache
                    .put_bytes(&format!("t/ns/seg/f{f}.bin"), &[0u8; 100])
                    .unwrap();
            }
            let evicting = {
                let cache = std::sync::Arc::clone(&cache);
                std::thread::spawn(move || {
                    if round % 2 == 0 {
                        cache.evict_dir_unless_pinned("t/ns/seg").unwrap();
                    } else {
                        cache
                            .evict_files_unless_pinned("t/ns/seg", |_| true)
                            .unwrap();
                    }
                })
            };
            while !evicting.is_finished() {
                let counted = cache.total_size();
                let mut files = Vec::new();
                collect_files(&dir, &mut files);
                // A file renamed into the tombstone during the walk can be
                // seen in both directories; file names are unique here.
                let on_disk: u64 = files
                    .iter()
                    .map(|(path, len)| (path.file_name().unwrap().to_owned(), *len))
                    .collect::<HashMap<_, _>>()
                    .values()
                    .sum();
                assert!(
                    counted >= on_disk,
                    "counted {counted} bytes with {on_disk} still on disk"
                );
            }
            evicting.join().unwrap();
            assert_eq!(cache.total_size(), 0);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// Writes into a directory while it is being removed and forgotten in
    /// batches: a file written back after its removal stays counted once,
    /// a removed one is never counted, and a pinned directory never loses
    /// a file to `evict_dir_unless_pinned`.
    #[test]
    fn writes_racing_a_removal_keep_the_accounting_exact() {
        use std::sync::atomic::AtomicBool;
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-race-removal-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = std::sync::Arc::new(Cache::new(dir.clone()));
        for round in 0..8 {
            for seg in 0..10 {
                for f in 0..100 {
                    cache
                        .put_bytes(&format!("t/gone/seg-{seg}/f{f}.bin"), &[0u8; 3])
                        .unwrap();
                }
            }
            cache.put_bytes("t/keep/seg/f.bin", &[0u8; 5]).unwrap();
            let stop = std::sync::Arc::new(AtomicBool::new(false));
            let writer = {
                let (cache, stop) = (std::sync::Arc::clone(&cache), std::sync::Arc::clone(&stop));
                std::thread::spawn(move || {
                    let mut i = 0usize;
                    while !stop.load(Ordering::Relaxed) {
                        // Rewrites (some removed already, some not yet),
                        // pinning the segment as a hydration does: a
                        // namespace deletion ignores pins, a directory
                        // eviction waits for them.
                        let seg = format!("t/gone/seg-{}", i % 10);
                        cache.pin(&seg);
                        let _ = cache.put_bytes(&format!("{seg}/f{}.bin", i % 100), &[0u8; 7]);
                        cache.unpin(&seg);
                        // A pinned segment: never loses its file while pinned.
                        cache.pin("t/pinned/seg");
                        if cache.put_bytes("t/pinned/seg/f.bin", &[0u8; 2]).is_ok() {
                            assert!(
                                cache.contains("t/pinned/seg/f.bin"),
                                "a file of a pinned segment was removed"
                            );
                        }
                        cache.unpin("t/pinned/seg");
                        i += 1;
                    }
                })
            };
            let evictor = {
                let (cache, stop) = (std::sync::Arc::clone(&cache), std::sync::Arc::clone(&stop));
                std::thread::spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        let _ = cache.evict_dir_unless_pinned("t/pinned/seg");
                    }
                })
            };
            if round % 2 == 0 {
                let _ = cache.evict_prefix("t/gone");
            } else {
                for seg in 0..10 {
                    let _ = cache.evict_dir_unless_pinned(&format!("t/gone/seg-{seg}"));
                }
            }
            stop.store(true, Ordering::Relaxed);
            writer.join().unwrap();
            evictor.join().unwrap();
            let tombstones: Vec<_> = fs::read_dir(dir.join(TOMBSTONES))
                .into_iter()
                .flatten()
                .flatten()
                .map(|e| e.path())
                .collect();
            assert!(tombstones.is_empty(), "tombstones left: {tombstones:?}");
            assert_accounting_matches_disk(&dir, &cache);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// Prod (v0.6.1, an ingest pod over its bound): every write evicted
    /// "files=64 freed_mb=0.0" and the cache never got under budget. A
    /// victim that counts no bytes (a zero-length file, a key the cache
    /// never sized, a key whose file is already gone) frees nothing, yet
    /// used up one of the pass's file slots, so a run of them at the head
    /// of the LRU order ate every pass. Such keys are settled (dropped from
    /// the LRU order, or counted when their file turns out to hold bytes)
    /// and the pass goes on to files that free real bytes.
    #[test]
    fn a_pass_frees_real_bytes_past_entries_that_count_no_bytes() {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-empty-victims-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::with_max_bytes(dir.clone(), Some(1_000));
        // Oldest: 200 zero-length files, counted at zero bytes.
        for i in 0..200 {
            cache.put_bytes(&format!("ns/empty/f{i:03}"), &[]).unwrap();
        }
        // Then 50 keys whose files are gone, and 30 files on disk the cache
        // never sized (in the LRU order through a lookup only).
        for i in 0..50 {
            cache.touch(&format!("ns/gone/f{i:03}"));
        }
        fs::create_dir_all(dir.join("ns/unsized")).unwrap();
        for i in 0..30 {
            let key = format!("ns/unsized/f{i:03}");
            fs::write(dir.join(&key), [3u8; 10]).unwrap();
            assert!(cache.get(&key).is_some());
        }
        assert_eq!(cache.total_size(), 0);
        // Newest: 20 real files, 2,000 bytes, written by something else.
        fs::create_dir_all(dir.join("ns/real")).unwrap();
        for i in 0..20 {
            let key = format!("ns/real/f{i:03}");
            fs::write(dir.join(&key), [7u8; 100]).unwrap();
            cache.note_external_write(&key);
        }
        assert_eq!(cache.total_size(), 2_000);
        assert_eq!(cache.eviction_generation(), 0, "writes never evict");

        let pass = cache.evict_over_budget(64);
        assert!(!pass.stuck);
        assert_eq!(pass.forgotten, 250, "zero-length and gone keys dropped");
        assert!(
            cache.total_size() <= 1_000,
            "the pass freed real bytes: {pass:?}, size {}",
            cache.total_size()
        );
        assert!(pass.freed_bytes >= 1_000, "{pass:?}");
        assert!(pass.files >= 10 && pass.files <= 20, "{pass:?}");
        // Dropping a zero-length key from the LRU order removes nothing.
        assert!(dir.join("ns/empty/f000").exists());
        {
            let recency = cache.recency.lock().unwrap();
            assert!(!recency.pos.keys().any(|k| k.starts_with("ns/empty/")));
            assert!(!recency.pos.keys().any(|k| k.starts_with("ns/gone/")));
            // The unsized files are counted now, at their real size, and
            // newest: still there.
            let tracked = cache.tracked.lock().unwrap();
            for i in 0..30 {
                assert_eq!(tracked.sizes.get(&format!("ns/unsized/f{i:03}")), Some(&10));
            }
        }
        let mut files = Vec::new();
        collect_files(&dir, &mut files);
        let on_disk: u64 = files.iter().map(|(_, len)| len).sum();
        assert_eq!(cache.total_size(), on_disk, "the total is what is on disk");
        let _ = fs::remove_dir_all(&dir);
    }

    /// The prod stall: a publish that rebases holds the namespace's
    /// publication lock while it reads the new segments' files, and each
    /// file's `note_external_write` ran an eviction pass on that thread
    /// (131 s for three files). Writes now only account and wake the
    /// background evictor.
    #[test]
    fn note_external_write_over_budget_wakes_the_evictor_instead_of_evicting() {
        use std::time::{Duration, Instant};
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-write-signals-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        let cache = Cache::with_max_bytes(dir.clone(), Some(100));
        cache
            .put_bytes("ns/old/doc_store.bin", &[0u8; 100])
            .unwrap();
        // Within budget: nothing to wake the evictor for.
        let t = Instant::now();
        assert!(!cache.wait_for_pressure(Duration::from_millis(50)));
        assert!(t.elapsed() >= Duration::from_millis(40));

        fs::create_dir_all(dir.join("ns/new")).unwrap();
        fs::write(dir.join("ns/new/ids.bin"), [1u8; 50]).unwrap();
        cache.note_external_write("ns/new/ids.bin");
        assert_eq!(cache.total_size(), 150, "over budget, and left so");
        assert!(dir.join("ns/old/doc_store.bin").exists());
        assert_eq!(cache.eviction_generation(), 0);

        // The evictor wakes at once, not after its timeout.
        let t = Instant::now();
        assert!(cache.wait_for_pressure(Duration::from_secs(30)));
        assert!(t.elapsed() < Duration::from_secs(5));
        let pass = cache.evict_over_budget(64);
        assert_eq!((pass.files, pass.freed_bytes), (1, 100));
        assert!(!dir.join("ns/old/doc_store.bin").exists());
        assert_eq!(cache.total_size(), 50);
        let _ = fs::remove_dir_all(&dir);
    }

    /// The other half of the stall: each victim pick walked the whole run
    /// of entries that cannot be evicted (on an ingest pod, its own
    /// segments not yet durable elsewhere, which a restart leaves oldest
    /// of all) under the cache's locks, calling the server's evictable
    /// filter on every one, so every lookup and write on the pod waited
    /// 15-30 s per 64 victims. A pass now walks that run once, a slice at
    /// a time, releasing the locks in between: a write accounted while a
    /// long pass runs waits for one slice at most.
    #[test]
    fn writes_do_not_wait_behind_a_long_eviction_pass() {
        use std::time::{Duration, Instant};
        const HELD: usize = 20_000;
        let dir =
            std::env::temp_dir().join(format!("kosha-test-cache-long-pass-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let cache = std::sync::Arc::new(Cache::with_max_bytes(dir.clone(), Some(1_000)));
        // A slow filter (20 µs a key) that refuses every key, as the server's
        // does for a segment that is not durable in S3.
        cache.set_evictable(std::sync::Arc::new(|_: &str| {
            let t = Instant::now();
            while t.elapsed() < Duration::from_micros(20) {
                std::hint::spin_loop();
            }
            false
        }));
        for i in 0..HELD {
            cache.record_size(&format!("ns/unsynced/f{i:05}"), 10);
        }
        fs::create_dir_all(dir.join("ns/hydrated")).unwrap();
        fs::write(dir.join("ns/hydrated/ids.bin"), [1u8; 10]).unwrap();

        let (longest, pass_took) = longest_access_during(&cache, "ns/hydrated/ids.bin", |cache| {
            let pass = cache.evict_over_budget(64);
            assert!(pass.stuck, "nothing evictable: {pass:?}");
            assert_eq!(pass.files, 0);
        });
        let _ = fs::remove_dir_all(&dir);
        assert!(
            pass_took >= Duration::from_millis(300),
            "test setup: the pass must be long ({pass_took:?})"
        );
        assert!(
            longest < Duration::from_millis(150),
            "a write waited {longest:?} behind a {pass_took:?} eviction pass"
        );
    }

    /// Lay out `files` (`(key, bytes)`, oldest first) under a fresh
    /// directory, mtimes in that order, and open a cache over it with
    /// `max` bytes and `policy`: the startup scan adopts them in LRU order.
    fn aged_cache(
        name: &str,
        policy: Option<CachePolicy>,
        max: u64,
        files: &[(&str, usize)],
    ) -> (Cache, PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "kosha-test-cache-{name}-{}-{}",
            policy.map_or("legacy", CachePolicy::as_str),
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        for (i, (key, bytes)) in files.iter().enumerate() {
            let path = dir.join(key);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, vec![0u8; *bytes]).unwrap();
            fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000 + i as u64))
                .unwrap();
        }
        let cache = Cache::with_options(
            dir.clone(),
            CacheOptions {
                max_bytes: Some(max),
                policy,
                classify: None,
                exact_accounting: false,
            },
        );
        (cache, dir)
    }

    fn drain(cache: &Cache) -> EvictionPass {
        let mut total = EvictionPass::default();
        loop {
            let pass = cache.evict_over_budget(100);
            total.files += pass.files;
            total.freed_bytes += pass.freed_bytes;
            total.stuck = pass.stuck;
            if pass.stuck || pass.files == 0 || cache.over_budget_bytes() == 0 {
                return total;
            }
        }
    }

    /// Prod 12-14: the evictor removed a segment's small, oldest
    /// `doc_store.offsets` and kept its `doc_store.bin`; every later open of
    /// that segment rebuilt the sidecar by reading all of `doc_store.bin`
    /// (725 warnings a day, ~1.4 GiB each). An open reader never reads its
    /// parsed sidecar again while each page reads `doc_store.bin`, so the
    /// sidecar is always the older one. LRU now passes over a sidecar
    /// while its data file is local and takes the next oldest file.
    #[test]
    fn eviction_never_leaves_a_data_file_without_its_index_sidecar() {
        for policy in [None, Some(CachePolicy::Sieve), Some(CachePolicy::S3Fifo)] {
            let files = [
                ("ns/s1/doc_store.offsets", 100),
                ("ns/s1/vector.offsets", 40),
                ("ns/s1/doc_store.bin", 600),
                ("ns/s1/vector.idx", 200),
                ("ns/s2/inverted.idx", 300),
            ];
            // 1,240 bytes; 50 over.
            let (cache, dir) = aged_cache("sidecar-coherent", policy, 1190, &files);
            let pass = drain(&cache);
            assert!(!pass.stuck, "{policy:?}");
            assert!(cache.total_size() <= 1190, "{policy:?}");
            let local = |key: &str| dir.join(key).exists();
            for (sidecar, data) in [
                ("ns/s1/doc_store.offsets", "ns/s1/doc_store.bin"),
                ("ns/s1/vector.offsets", "ns/s1/vector.idx"),
            ] {
                assert!(
                    !local(data) || local(sidecar),
                    "{policy:?}: {data} left without {sidecar}"
                );
            }
            if policy.is_none() {
                // Strict LRU: the sidecars are held, the oldest other file
                // (doc_store.bin) goes; the doc store's sidecar stays until
                // its own turn.
                assert!(!local("ns/s1/doc_store.bin"));
                assert!(local("ns/s1/doc_store.offsets"));
                assert!(local("ns/s1/vector.idx"));
                assert_eq!(pass.files, 1);
            }
            let _ = fs::remove_dir_all(&dir);
        }
    }

    /// A sidecar passed over for its data file is evicted in the same pass
    /// once that data file has gone, instead of the pass reporting itself
    /// stuck while over budget.
    #[test]
    fn a_held_sidecar_goes_in_the_same_pass_once_its_data_file_has() {
        let files = [
            ("ns/s1/doc_store.offsets", 100),
            ("ns/s1/doc_store.bin", 600),
        ];
        let (cache, dir) = aged_cache("sidecar-then", None, 50, &files);
        let pass = cache.evict_over_budget(100);
        assert!(!pass.stuck);
        assert_eq!(pass.files, 2);
        assert_eq!(pass.freed_bytes, 700);
        assert_eq!(cache.total_size(), 0);
        assert!(!dir.join("ns/s1/doc_store.offsets").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    /// A sidecar held by a data file that stays (pinned) is not a reason
    /// to walk again or to call the pass unstuck: evicting something else
    /// freed nothing for it, so a pass still over budget says so.
    #[test]
    fn a_sidecar_behind_a_pinned_data_file_does_not_hide_a_stuck_pass() {
        let files = [
            ("ns/s1/doc_store.offsets", 100),
            ("ns/s2/inverted.idx", 100),
            ("ns/s1/doc_store.bin", 600),
        ];
        let (cache, dir) = aged_cache("sidecar-pinned-data", None, 150, &files);
        cache.pin("ns/s1/doc_store.bin");
        let pass = cache.evict_over_budget(100);
        assert_eq!(pass.files, 1);
        assert!(!dir.join("ns/s2/inverted.idx").exists());
        assert!(dir.join("ns/s1/doc_store.offsets").exists());
        assert!(pass.stuck, "over budget with nothing evictable is stuck");
        let _ = fs::remove_dir_all(&dir);
    }

    /// The pairing keeps a key's spelling, so a sidecar reported with a
    /// leading `/` looks up its data file spelled the same way.
    #[test]
    fn sidecar_data_key_keeps_the_key_spelling() {
        assert_eq!(
            sidecar_data_key("ns/s1/doc_store.offsets").as_deref(),
            Some("ns/s1/doc_store.bin")
        );
        assert_eq!(
            sidecar_data_key("/ns/s1/vector.2.offsets").as_deref(),
            Some("/ns/s1/vector.2.idx")
        );
        assert_eq!(
            sidecar_data_key("doc_store.offsets").as_deref(),
            Some("doc_store.bin")
        );
        assert_eq!(sidecar_data_key("ns/s1/doc_store.bin"), None);
    }

    /// A data file on disk that the cache does not count (written behind
    /// its back) still holds its sidecar: the unlink re-checks the disk.
    #[test]
    fn an_untracked_data_file_still_holds_its_sidecar() {
        let files = [
            ("ns/s1/doc_store.offsets", 100),
            ("ns/s2/inverted.idx", 100),
        ];
        let (cache, dir) = aged_cache("sidecar-untracked", None, 150, &files);
        fs::write(dir.join("ns/s1/doc_store.bin"), [0u8; 10]).unwrap();
        let pass = drain(&cache);
        assert!(!pass.stuck);
        assert!(dir.join("ns/s1/doc_store.offsets").exists());
        assert!(!dir.join("ns/s2/inverted.idx").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    /// Victim choice ignores size, on purpose: freeing 5 bytes removes the
    /// least recently used file whatever its size, and only it. The surplus
    /// is room the next writes fill without evicting; over time the bytes
    /// evicted equal the bytes written either way. Choosing a smaller,
    /// more recently used file instead would evict data still being read.
    #[test]
    fn eviction_takes_the_oldest_file_even_when_it_frees_far_more_than_needed() {
        let files = [("ns/a/doc_store.bin", 1000), ("ns/b/inverted.idx", 10)];
        let (cache, dir) = aged_cache("overshoot", None, 1005, &files);
        let pass = cache.evict_over_budget(100);
        assert_eq!(pass.files, 1);
        assert_eq!(pass.freed_bytes, 1000);
        assert!(!dir.join("ns/a/doc_store.bin").exists());
        assert!(dir.join("ns/b/inverted.idx").exists());
        assert_eq!(cache.total_size(), 10);
        let _ = fs::remove_dir_all(&dir);
    }
}
