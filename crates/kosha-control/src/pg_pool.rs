//! One bounded set of Postgres connections per process.
//!
//! Every Postgres-backed store of a process ([`PgStore`](crate::PgStore),
//! the writer- and hydration-lease stores, usage, billing, the billing
//! ledger) takes its connections from the [`PgPools`] of its database URL,
//! shared through a process-wide registry, instead of opening a pool of its
//! own. A process therefore holds at most `KOSHA_PG_MAX_CONNECTIONS` plus
//! the reserved connections of the roles it plays ([`LEASE_CONNECTIONS`] on
//! a writer, [`HYDRATION_CONNECTIONS`] on a query pod), whatever number of
//! stores it builds; before this, each store had its own pool
//! (5 + 5 + 3 + 2 + 2 + 2 + 2, plus 5 more for every further `PgStore`) and
//! a fleet of idle pods could hold every connection slot of the server, so
//! the next pod to start could not connect at all.
//!
//! Three pools, one runtime:
//!
//! - `pool` (the general budget, `KOSHA_PG_MAX_CONNECTIONS`): manifests,
//!   namespaces, API keys, organizations, usage, billing.
//! - `leases` ([`LEASE_CONNECTIONS`]): writer-lease acquire, renew, release
//!   and the write-path `check_writable`. Reserved so a renewal never queues
//!   behind slow control-plane work: a lease that is not renewed in time
//!   expires, another writer takes it, and this one is fenced. Its renewals
//!   also wait on the `FOR SHARE` row lock a fenced manifest CAS takes in
//!   the general pool, so sharing one pool would let a full pool of CAS
//!   transactions starve the renewals they block. Both opened by the
//!   writer-lease store, which only writer roles build (query pods and CLIs
//!   hold none of it), and never closed: no idle timeout, so a writer that sat idle does
//!   not find the server full when its next write checks writability.
//! - `hydration` ([`HYDRATION_CONNECTIONS`]): cross-replica hydration
//!   leases. Their 100 ms deadline abandons a claim mid-statement by
//!   design (fail open), which leaves its connection busy on the server
//!   until the statement ends; the next user of that connection waits for
//!   it. Kept apart so an abandoned claim never stalls a manifest read.
//!   Opened when the hydration store is built, which only query pods
//!   (`POD_IP` set) do, and kept at one warm connection
//!   ([`HYDRATION_WARM_CONNECTIONS`]).
//!
//! All three open connections on demand (the other two with
//! `min_connections` 0); the general and hydration pools close one after
//! [`IDLE_TIMEOUT`] unused, the lease pool never does. None
//! closes a connection for its age (no `max_lifetime`, see
//! [`IDLE_TIMEOUT`]): a connection a running process uses is never handed
//! back to a full server it may not get it back from.
//!
//! The pools are kept alive by the stores that use them: the registry holds
//! weak references, so dropping every store of a URL closes its
//! connections, as dropping a store's own pool did.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use sqlx::postgres::PgConnection;
use sqlx::Connection;

/// `KOSHA_PG_MAX_CONNECTIONS`: the general pool's size.
pub const MAX_CONNECTIONS_ENV: &str = "KOSHA_PG_MAX_CONNECTIONS";

/// Default general budget. Sized to what one process uses at once, not to
/// any server's `max_connections`: the control store sits behind the
/// server's controller mutex (one connection), and the API-key refresh,
/// usage flush, billing scheduler and manifest refresher are each one
/// serial loop. Four lets those overlap without queueing, plus admin and
/// export requests now and then.
pub const DEFAULT_MAX_CONNECTIONS: u32 = 4;

/// Connections reserved for writer leases (see the module doc). Two, as
/// the dedicated lease pool had: a renewal waiting on a CAS row lock does
/// not hold up the write path's `check_writable` (500 ms deadline).
///
/// Both are opened when the writer-lease store is built
/// (`PgWriterLeaseStore::new`), and once open they stay open: the lease pool has no idle timeout (nor a
/// lifetime). A writer with no lease to renew (a fresh pod, or ingest
/// under `KOSHA_WAL_INDEXING=indexer`, which still runs `check_writable`)
/// can sit idle for minutes; had its connection closed, the next write
/// would have to win a slot back from a full server within 500 ms, and
/// lose it to pods waiting at startup (503). At most two per writer pod,
/// inside its budget. `min_connections` stays 0, so a process that never
/// builds the lease store (query pods, CLIs) never opens one. Both, not
/// one: only open connections are reserved, and a renewal and a write
/// check overlap (a renewal can wait on a CAS row lock), so a second
/// connection opened on demand against a full server failed the write.
pub const LEASE_CONNECTIONS: u32 = 2;

/// Connections reserved for hydration leases (see the module doc). A claim
/// is a single-row upsert of about one round trip (~1 ms), so two serve
/// about 2,000 claims a second — a cold pod's burst — and one connection
/// left busy by an abandoned claim still leaves the other. The dedicated
/// pool this replaces had three.
pub const HYDRATION_CONNECTIONS: u32 = 2;

/// Hydration connections kept open once the pool is in use. A claim's
/// whole budget is 100 ms, which opening a connection (TCP, TLS, SCRAM
/// auth, plus the writability check of `after_connect` and
/// `before_acquire`) can use up, so a claim on an empty pool fails open
/// for no reason but the handshake; the dedicated pool this replaces opened
/// one at construction for the same reason. sqlx reopens it in the
/// background when the idle timeout closes it. A process that never
/// claims never opens the pool, so this is one connection per query pod.
pub const HYDRATION_WARM_CONNECTIONS: u32 = 1;

/// As the dedicated hydration-lease pool had; claims bound themselves at
/// 100 ms anyway.
const HYDRATION_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);

/// An unused connection is closed after this long. A Postgres connection
/// is a server process and one of `max_connections` slots for as long as
/// it is open; reopening one costs a TCP + TLS + auth handshake (a few
/// round trips, milliseconds). After a minute unused, the slot is worth
/// more to the next pod than the handshake is to this one.
///
/// It is the only reason a connection closes: there is no `max_lifetime`
/// (sqlx's default is 30 min; it is switched off). A lifetime closes
/// connections a running process is using, and while the server is full
/// the slot goes to whoever asks first — pods waiting at startup retry
/// every few seconds — so a running writer could not reopen its lease
/// connection: write checks time out (503) and renewals fail until the
/// lease lapses. sqlx hands out idle connections first-in first-out, so a
/// steady trickle of queries keeps every connection a burst opened; that
/// is bounded by the pool sizes, never more than this process's budget.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a query waits for a general connection before failing, as
/// `PgStore`'s own pool did.
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);

/// As the dedicated writer-lease pool had.
const LEASE_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);

/// `KOSHA_POSTGRES_BUSY_WAIT_SECS`: how long startup waits for a free
/// connection slot (see [`busy_wait_from`]).
pub const BUSY_WAIT_ENV: &str = "KOSHA_POSTGRES_BUSY_WAIT_SECS";

/// Default startup wait for a free connection slot: half the base
/// manifests' startup-probe budget (60 × 10 s), leaving the other half for
/// the manifest restore that follows, and as long as the kubelet's longest
/// restart back-off, so waiting in the process is never slower than
/// exiting and being restarted.
pub const DEFAULT_BUSY_WAIT: Duration = Duration::from_secs(300);

/// `KOSHA_PG_STATEMENT_TIMEOUT_MS`: per-statement execution bound applied to
/// every session in Kosha's Postgres pools (`0` disables).
pub const STATEMENT_TIMEOUT_ENV: &str = "KOSHA_PG_STATEMENT_TIMEOUT_MS";

/// Default `statement_timeout` on every pooled Postgres session. Bounds any
/// slow or abandoned statement (including hydration claims dropped at their
/// client deadline) so it cannot pin a pool connection indefinitely.
pub const DEFAULT_STATEMENT_TIMEOUT: Duration = Duration::from_secs(30);

/// `KOSHA_PG_LOCK_TIMEOUT_MS`: per-statement lock-wait bound applied to every
/// session in Kosha's Postgres pools (`0` disables).
pub const LOCK_TIMEOUT_ENV: &str = "KOSHA_PG_LOCK_TIMEOUT_MS";

/// Default `lock_timeout` on every pooled Postgres session. Shorter than
/// `DEFAULT_STATEMENT_TIMEOUT` and the default 30 s writer-lease TTL so row
/// lock contention between manifest CAS and lease renewals fails fast with
/// SQLSTATE `55P03` instead of pinning `leases` connections or the controller
/// mutex. Startup migrations override this locally via
/// `KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS`.
pub const DEFAULT_LOCK_TIMEOUT: Duration = Duration::from_secs(10);

/// `KOSHA_PG_IDLE_IN_TRANSACTION_TIMEOUT_MS`: how long a pooled Postgres
/// session may sit `idle in transaction` before Postgres terminates it and
/// releases any locks it holds (`0` disables).
pub const IDLE_IN_TRANSACTION_TIMEOUT_ENV: &str = "KOSHA_PG_IDLE_IN_TRANSACTION_TIMEOUT_MS";

/// Default `idle_in_transaction_session_timeout` on every pooled Postgres
/// session. Bounds how long a stalled client or a pod on a lost node can hold
/// row or table locks (such as `RowExclusiveLock` on `kosha.manifests`) open
/// across an abandoned transaction.
pub const DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT: Duration = Duration::from_secs(30);

/// Postgres caps millisecond GUC timeouts (`statement_timeout`, `lock_timeout`,
/// `idle_in_transaction_session_timeout`) at `INT_MAX` (`2_147_483_647` ms).
const MAX_PG_TIMEOUT_MS: u64 = i32::MAX as u64;

/// Session-level Postgres timeout bounds applied in `after_connect` to every
/// connection across the `general`, `leases`, and `hydration` pools.
/// `Duration::ZERO` sets the Postgres parameter to `0` (disabled).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgSessionTimeouts {
    pub statement_timeout: Duration,
    pub lock_timeout: Duration,
    pub idle_in_transaction_session_timeout: Duration,
}

impl Default for PgSessionTimeouts {
    fn default() -> Self {
        Self {
            statement_timeout: DEFAULT_STATEMENT_TIMEOUT,
            lock_timeout: DEFAULT_LOCK_TIMEOUT,
            idle_in_transaction_session_timeout: DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT,
        }
    }
}

impl PgSessionTimeouts {
    /// Parse all three session timeouts from process environment variables.
    pub fn from_env() -> Result<Self, String> {
        Self::from_raw(
            std::env::var(STATEMENT_TIMEOUT_ENV).ok().as_deref(),
            std::env::var(LOCK_TIMEOUT_ENV).ok().as_deref(),
            std::env::var(IDLE_IN_TRANSACTION_TIMEOUT_ENV)
                .ok()
                .as_deref(),
        )
    }

    /// Parse all three session timeouts from raw env-var strings.
    pub fn from_raw(
        statement_ms: Option<&str>,
        lock_ms: Option<&str>,
        idle_in_tx_ms: Option<&str>,
    ) -> Result<Self, String> {
        Ok(Self {
            statement_timeout: timeout_ms_from(
                STATEMENT_TIMEOUT_ENV,
                statement_ms,
                DEFAULT_STATEMENT_TIMEOUT,
            )?,
            lock_timeout: timeout_ms_from(LOCK_TIMEOUT_ENV, lock_ms, DEFAULT_LOCK_TIMEOUT)?,
            idle_in_transaction_session_timeout: timeout_ms_from(
                IDLE_IN_TRANSACTION_TIMEOUT_ENV,
                idle_in_tx_ms,
                DEFAULT_IDLE_IN_TRANSACTION_TIMEOUT,
            )?,
        })
    }

    /// Single-round-trip SQL (`sqlx::raw_sql`) that applies these timeouts to
    /// a freshly opened session.
    pub(crate) fn apply_sql(&self) -> String {
        let clamp = |d: Duration| d.as_millis().min(u128::from(MAX_PG_TIMEOUT_MS));
        format!(
            "SET statement_timeout = {}; SET lock_timeout = {}; SET idle_in_transaction_session_timeout = {}",
            clamp(self.statement_timeout),
            clamp(self.lock_timeout),
            clamp(self.idle_in_transaction_session_timeout),
        )
    }
}

/// The connections of one database URL in this process.
pub(crate) struct PgPools {
    /// The general budget.
    pub(crate) pool: sqlx::PgPool,
    /// Reserved for writer leases.
    pub(crate) leases: sqlx::PgPool,
    /// Reserved for hydration leases.
    pub(crate) hydration: sqlx::PgPool,
    /// Whether this process migrated the schema of this database
    /// (`PgStore::new`), so later stores skip it. Also serializes that
    /// migration, so stores built at once wait here rather than each
    /// holding a pool connection while waiting for the cross-process
    /// advisory lock.
    pub(crate) migrated: Mutex<bool>,
    /// Drives the pools' connections. Declared last: the pools close
    /// before the runtime that owns their sockets goes away.
    pub(crate) rt: tokio::runtime::Runtime,
}

impl PgPools {
    fn open(
        database_url: &str,
        max_connections: u32,
        timeouts: PgSessionTimeouts,
    ) -> Result<Self, String> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("kosha-postgres")
            .enable_all()
            .build()
            .map_err(|e| format!("failed to create tokio runtime: {e}"))?;
        let (pool, leases, hydration) = {
            let _guard = rt.enter();
            let options = |max: u32, min: u32, idle: Option<Duration>, acquire: Duration| {
                crate::postgres::writer_pool_options_with_timeouts(timeouts)
                    .max_connections(max)
                    .min_connections(min)
                    .idle_timeout(idle)
                    .max_lifetime(None)
                    .acquire_timeout(acquire)
                    .connect_lazy(database_url)
                    .map_err(|e| format!("invalid postgres url: {e}"))
            };
            (
                options(max_connections, 0, Some(IDLE_TIMEOUT), ACQUIRE_TIMEOUT)?,
                // Never closed once open: see LEASE_CONNECTIONS.
                options(LEASE_CONNECTIONS, 0, None, LEASE_ACQUIRE_TIMEOUT)?,
                options(
                    HYDRATION_CONNECTIONS,
                    HYDRATION_WARM_CONNECTIONS,
                    Some(IDLE_TIMEOUT),
                    HYDRATION_ACQUIRE_TIMEOUT,
                )?,
            )
        };
        Ok(Self {
            pool,
            leases,
            hydration,
            migrated: Mutex::new(false),
            rt,
        })
    }
}

/// Have `n` connections of `pool` open (opening those it lacks) and leave
/// them idle in the pool. All `n` are borrowed at once, so `n` distinct
/// connections exist. Dropping a borrowed connection returns it from a
/// spawned task, so right after a drop the pool can still look empty and
/// the next acquire opens another connection; this returns them before
/// resolving.
pub(crate) async fn open(pool: &sqlx::PgPool, n: u32) -> Result<(), sqlx::Error> {
    let mut held = Vec::with_capacity(n as usize);
    let mut result = Ok(());
    for _ in 0..n {
        match pool.acquire().await {
            Ok(conn) => held.push(conn),
            Err(e) => {
                result = Err(e);
                break;
            }
        }
    }
    for mut conn in held {
        conn.return_to_pool().await;
    }
    result
}

type Registry = Mutex<HashMap<String, Weak<PgPools>>>;

fn registry() -> &'static Registry {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    REGISTRY.get_or_init(Default::default)
}

/// The pools of `database_url` in this process, opened (lazily: no
/// connection yet) on first use.
pub(crate) fn shared(database_url: &str) -> Result<Arc<PgPools>, String> {
    let mut pools = registry().lock().unwrap_or_else(|e| e.into_inner());
    if let Some(live) = pools.get(database_url).and_then(Weak::upgrade) {
        return Ok(live);
    }
    pools.retain(|_, pool| pool.strong_count() > 0);
    let max = max_connections_from(std::env::var(MAX_CONNECTIONS_ENV).ok().as_deref())?;
    let timeouts = PgSessionTimeouts::from_env()?;
    let opened = Arc::new(PgPools::open(database_url, max, timeouts)?);
    pools.insert(database_url.to_string(), Arc::downgrade(&opened));
    Ok(opened)
}

/// Parse a Postgres millisecond timeout env var: unset or empty uses `default`,
/// `0` disables the bound, and any value above Postgres's `INT_MAX` ms cap is
/// rejected.
pub fn timeout_ms_from(
    env: &str,
    raw: Option<&str>,
    default: Duration,
) -> Result<Duration, String> {
    match raw.map(str::trim).filter(|v| !v.is_empty()) {
        None => Ok(default),
        Some(v) => v
            .parse::<u64>()
            .ok()
            .filter(|ms| *ms <= MAX_PG_TIMEOUT_MS)
            .map(Duration::from_millis)
            .ok_or_else(|| {
                format!(
                    "{env}={v:?} is not a whole number of milliseconds (0..={MAX_PG_TIMEOUT_MS})"
                )
            }),
    }
}

/// Parse `KOSHA_PG_MAX_CONNECTIONS`: unset or empty is the default; any
/// other value must be a whole number of at least 1.
pub fn max_connections_from(raw: Option<&str>) -> Result<u32, String> {
    match raw.map(str::trim).filter(|v| !v.is_empty()) {
        None => Ok(DEFAULT_MAX_CONNECTIONS),
        Some(v) => v.parse::<u32>().ok().filter(|n| *n >= 1).ok_or_else(|| {
            format!("{MAX_CONNECTIONS_ENV}={v:?} is not a whole number of at least 1")
        }),
    }
}

/// Parse `KOSHA_POSTGRES_BUSY_WAIT_SECS`: unset or empty is the default,
/// `0` does not wait.
pub fn busy_wait_from(raw: Option<&str>) -> Result<Duration, String> {
    match raw.map(str::trim).filter(|v| !v.is_empty()) {
        None => Ok(DEFAULT_BUSY_WAIT),
        Some(v) => v
            .parse::<u64>()
            .map(Duration::from_secs)
            .map_err(|_| format!("{BUSY_WAIT_ENV}={v:?} is not a whole number of seconds")),
    }
}

/// When this process stops waiting for a free connection slot. One
/// deadline per process, from the first wait: the API-key load and the
/// control-plane connect both wait at startup, and together they must not
/// wait longer than the budget.
pub(crate) fn busy_deadline() -> Result<Instant, String> {
    static DEADLINE: OnceLock<Result<Instant, String>> = OnceLock::new();
    DEADLINE
        .get_or_init(|| {
            busy_wait_from(std::env::var(BUSY_WAIT_ENV).ok().as_deref())
                .map(|wait| Instant::now() + wait)
        })
        .clone()
}

/// Why a connection could not be opened, as far as it decides what to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Unavailable {
    /// Postgres answered and authenticated, but has no connection slot for
    /// us right now (or is a read-only endpoint mid-failover). Waiting
    /// helps.
    Busy(String),
    /// Anything else: unreachable, refused, wrong credentials, missing
    /// database, TLS. Waiting does not help; fail fast.
    Down(String),
}

/// SQLSTATEs meaning "reachable, but no connection for you right now":
/// class 53 (insufficient resources: 53300 too_many_connections, which is
/// also what a role's or database's `CONNECTION LIMIT` raises) and 57P03
/// (cannot_connect_now: starting up or in recovery).
pub(crate) fn busy_sqlstate(code: &str) -> bool {
    code.starts_with("53") || code == "57P03"
}

/// Open one connection outside the pools to learn why the pool could not:
/// the pool retries "too many connections" and "connection refused" alike
/// until its acquire timeout and then reports only "pool timed out".
pub(crate) fn diagnose(database_url: &str, rt: &tokio::runtime::Runtime) -> Unavailable {
    let probe = async {
        let mut conn = match PgConnection::connect(database_url).await {
            Err(sqlx::Error::Database(e)) if e.code().is_some_and(|c| busy_sqlstate(&c)) => {
                return Unavailable::Busy(e.to_string());
            }
            Err(e) => return Unavailable::Down(e.to_string()),
            Ok(conn) => conn,
        };
        let writable = crate::postgres::is_writable(&mut conn).await;
        // A probe: when the polite close fails, dropping the socket ends
        // the session just the same, and the answer is already in hand.
        if let Err(e) = conn.close().await {
            eprintln!("WARN: postgres probe connection did not close cleanly: {e}");
        }
        match writable {
            Ok(true) => Unavailable::Busy(
                "a direct connection succeeded; the slots were taken when the pool tried".into(),
            ),
            Ok(false) => Unavailable::Busy("the endpoint is read-only (failover?)".into()),
            Err(e) => Unavailable::Down(e.to_string()),
        }
    };
    // The timer is built inside the runtime, whose clock it needs.
    rt.block_on(async { tokio::time::timeout(ACQUIRE_TIMEOUT, probe).await })
        .unwrap_or_else(|_| {
            Unavailable::Down(format!(
                "a direct connection did not answer within {ACQUIRE_TIMEOUT:?}"
            ))
        })
}

/// Connections of one pool, over every database URL of this process.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolStats {
    /// Open connections idle in the pool.
    pub idle: u64,
    /// Open connections lent out to a query or transaction.
    pub in_use: u64,
    /// The pool's size limit.
    pub max: u64,
}

/// Names of the pools [`connection_stats`] reports, in its order.
pub const POOL_NAMES: [&str; 3] = ["general", "leases", "hydration"];

/// This process's Postgres connections, per pool of [`POOL_NAMES`]. `None`
/// when no Postgres store is open.
pub fn connection_stats() -> Option<[PoolStats; 3]> {
    let pools = registry().lock().unwrap_or_else(|e| e.into_inner());
    let mut stats = [PoolStats::default(); 3];
    let mut any = false;
    for live in pools.values().filter_map(Weak::upgrade) {
        any = true;
        for (stat, pool) in stats
            .iter_mut()
            .zip([&live.pool, &live.leases, &live.hydration])
        {
            let size = u64::from(pool.size());
            let idle = pool.num_idle() as u64;
            stat.idle += idle;
            stat.in_use += size.saturating_sub(idle);
            stat.max += u64::from(pool.options().get_max_connections());
        }
    }
    any.then_some(stats)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_connections_defaults_and_rejects_nonsense() {
        assert_eq!(max_connections_from(None), Ok(DEFAULT_MAX_CONNECTIONS));
        assert_eq!(max_connections_from(Some(" ")), Ok(DEFAULT_MAX_CONNECTIONS));
        assert_eq!(max_connections_from(Some("12")), Ok(12));
        assert!(max_connections_from(Some("0")).is_err());
        assert!(max_connections_from(Some("-1")).is_err());
        assert!(max_connections_from(Some("four")).is_err());
    }

    #[test]
    fn busy_wait_defaults_and_allows_zero() {
        assert_eq!(busy_wait_from(None), Ok(DEFAULT_BUSY_WAIT));
        assert_eq!(busy_wait_from(Some("0")), Ok(Duration::ZERO));
        assert_eq!(busy_wait_from(Some("42")), Ok(Duration::from_secs(42)));
        assert!(busy_wait_from(Some("1m")).is_err());
    }

    #[test]
    fn session_timeouts_default_allow_zero_and_reject_invalid() {
        assert_eq!(
            PgSessionTimeouts::from_raw(None, Some(" "), None),
            Ok(PgSessionTimeouts::default())
        );
        assert_eq!(
            PgSessionTimeouts::from_raw(Some("0"), Some("0"), Some("0")),
            Ok(PgSessionTimeouts {
                statement_timeout: Duration::ZERO,
                lock_timeout: Duration::ZERO,
                idle_in_transaction_session_timeout: Duration::ZERO,
            })
        );
        assert_eq!(
            PgSessionTimeouts::from_raw(
                Some("15000"),
                Some("5000"),
                Some(&MAX_PG_TIMEOUT_MS.to_string()),
            ),
            Ok(PgSessionTimeouts {
                statement_timeout: Duration::from_secs(15),
                lock_timeout: Duration::from_secs(5),
                idle_in_transaction_session_timeout: Duration::from_millis(MAX_PG_TIMEOUT_MS),
            })
        );
        for bad in ["-1", "30s", "abc", "2147483648"] {
            let err = PgSessionTimeouts::from_raw(Some(bad), None, None).unwrap_err();
            assert!(
                err.contains(STATEMENT_TIMEOUT_ENV),
                "expected env name in error for {bad:?}, got {err}"
            );
            let err = PgSessionTimeouts::from_raw(None, Some(bad), None).unwrap_err();
            assert!(
                err.contains(LOCK_TIMEOUT_ENV),
                "expected env name in error for {bad:?}, got {err}"
            );
            let err = PgSessionTimeouts::from_raw(None, None, Some(bad)).unwrap_err();
            assert!(
                err.contains(IDLE_IN_TRANSACTION_TIMEOUT_ENV),
                "expected env name in error for {bad:?}, got {err}"
            );
        }
    }

    #[test]
    fn session_timeouts_apply_sql_formats_and_clamps_all_three_settings() {
        assert_eq!(
            PgSessionTimeouts::default().apply_sql(),
            "SET statement_timeout = 30000; SET lock_timeout = 10000; SET idle_in_transaction_session_timeout = 30000"
        );
        assert_eq!(
            PgSessionTimeouts {
                statement_timeout: Duration::ZERO,
                lock_timeout: Duration::from_millis(250),
                idle_in_transaction_session_timeout: Duration::from_secs(u64::MAX / 1000),
            }
            .apply_sql(),
            format!(
                "SET statement_timeout = 0; SET lock_timeout = 250; SET idle_in_transaction_session_timeout = {MAX_PG_TIMEOUT_MS}"
            )
        );
    }

    #[test]
    fn only_slot_exhaustion_and_startup_are_busy() {
        // too_many_connections (max_connections, or a role's or
        // database's CONNECTION LIMIT), out of memory, cannot_connect_now.
        for code in ["53300", "53200", "57P03"] {
            assert!(busy_sqlstate(code), "{code}");
        }
        // Wrong password, unknown role or database, admin shutdown.
        for code in ["28P01", "28000", "3D000", "57P01", "08006"] {
            assert!(!busy_sqlstate(code), "{code}");
        }
    }

    #[test]
    fn stores_of_one_url_share_one_pool_and_dropping_them_closes_it() {
        // `connect_lazy` opens nothing, so no database is needed.
        let url = "postgres://kosha:x@127.0.0.1:1/share-test";
        let a = shared(url).unwrap();
        let b = shared(url).unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(
            a.pool.options().get_max_connections(),
            DEFAULT_MAX_CONNECTIONS
        );
        assert_eq!(a.leases.options().get_max_connections(), LEASE_CONNECTIONS);
        assert_eq!(
            a.hydration.options().get_max_connections(),
            HYDRATION_CONNECTIONS
        );
        assert_eq!(a.pool.options().get_min_connections(), 0);
        assert_eq!(a.leases.options().get_min_connections(), 0);
        assert_eq!(
            a.hydration.options().get_min_connections(),
            HYDRATION_WARM_CONNECTIONS
        );
        assert_eq!(
            a.hydration.size(),
            0,
            "lazy until a hydration store warms it"
        );
        for pool in [&a.pool, &a.leases, &a.hydration] {
            assert_eq!(pool.options().get_max_lifetime(), None, "see IDLE_TIMEOUT");
        }
        assert_eq!(a.pool.options().get_idle_timeout(), Some(IDLE_TIMEOUT));
        assert_eq!(a.hydration.options().get_idle_timeout(), Some(IDLE_TIMEOUT));
        assert_eq!(
            a.leases.options().get_idle_timeout(),
            None,
            "see LEASE_CONNECTIONS"
        );
        assert_eq!(
            a.leases.size(),
            0,
            "lazy until a writer-lease store opens it"
        );
        assert_eq!(a.pool.size(), 0, "nothing is opened before first use");
        let weak = Arc::downgrade(&a);
        drop((a, b));
        assert!(
            weak.upgrade().is_none(),
            "the registry must not keep a pool alive"
        );
        assert_eq!(shared(url).unwrap().pool.size(), 0);
    }
}
