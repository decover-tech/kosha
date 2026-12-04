//! Postgres connections per process, against the real binary: a small,
//! shared budget per process, and a startup that waits for a free
//! connection slot instead of exiting.
//!
//! Each test makes its own login role with a `CONNECTION LIMIT` (and a
//! database it owns), which Postgres enforces exactly like
//! `max_connections` (SQLSTATE 53300), so one shared test server stands in
//! for a small one. Needs a disposable database whose user may create roles
//! and databases:
//! KOSHA_TEST_DATABASE_URL=... cargo test -p kosha-server --features postgres --test postgres_connection_budget -- --ignored
#![cfg(feature = "postgres")]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

use sqlx::Connection;

/// One test at a time: each starts servers and holds connection slots, and
/// their deadlines (a 30 s fail-fast bound, slot timings) are about this
/// process, not a machine shared with other tests' servers.
fn serial() -> std::sync::MutexGuard<'static, ()> {
    static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());
    ONE.lock().unwrap_or_else(|e| e.into_inner())
}

fn admin_url() -> String {
    std::env::var("KOSHA_TEST_DATABASE_URL").expect("set a dedicated test database URL")
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Run each of `statements` as the test database's user (one at a time:
/// `CREATE DATABASE` refuses to run inside a transaction).
fn admin(statements: &[&str]) {
    runtime().block_on(async {
        let mut conn = sqlx::PgConnection::connect(&admin_url()).await.unwrap();
        for sql in statements {
            sqlx::raw_sql(sql).execute(&mut conn).await.unwrap();
        }
        conn.close().await.unwrap();
    });
}

/// Open connections of `role`, as Postgres counts them.
fn connections_of(role: &str) -> i64 {
    runtime().block_on(async {
        let pool = sqlx::PgPool::connect(&admin_url()).await.unwrap();
        let n = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE usename = $1")
            .bind(role)
            .fetch_one(&pool)
            .await
            .unwrap();
        pool.close().await;
        n
    })
}

/// A login role allowed `limit` connections and a database it owns; the
/// URL connecting as it. Dropped (with every connection) on drop.
struct LimitedRole {
    role: String,
    url: String,
}

impl LimitedRole {
    fn new(tag: &str, limit: u32) -> Self {
        let role = format!("kosha_budget_{tag}_{}", std::process::id());
        admin(&[
            &format!("DROP DATABASE IF EXISTS {role} WITH (FORCE)"),
            &format!("DROP ROLE IF EXISTS {role}"),
            &format!("CREATE ROLE {role} LOGIN PASSWORD 'pw' CONNECTION LIMIT {limit}"),
            &format!("CREATE DATABASE {role} OWNER {role}"),
        ]);
        // postgres://user:pass@host:port/db?params → same host, our role.
        let admin = admin_url();
        let rest = admin.split_once("://").unwrap().1;
        let host_and_rest = rest.rsplit_once('@').map_or(rest, |(_, r)| r);
        let host = host_and_rest.split(['/', '?']).next().unwrap();
        let params = host_and_rest
            .split_once('?')
            .map_or(String::new(), |(_, q)| format!("?{q}"));
        let url = format!("postgres://{role}:pw@{host}/{role}{params}");
        Self { role, url }
    }
}

impl Drop for LimitedRole {
    fn drop(&mut self) {
        let role = &self.role;
        admin(&[
            &format!("DROP DATABASE IF EXISTS {role} WITH (FORCE)"),
            &format!("DROP ROLE IF EXISTS {role}"),
        ]);
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Server {
    child: Child,
    port: u16,
    log: std::path::PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.child.kill().ok();
        self.child.wait().ok();
    }
}

impl Server {
    /// A standalone server on `url` with an admin key (so it starts without
    /// database keys), its output to a file.
    fn spawn(url: &str, envs: &[(&str, &str)]) -> Self {
        let port = free_port();
        let dir =
            std::env::temp_dir().join(format!("kosha-pg-budget-{}-{port}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // stdout and stderr in one file: the API-key load logs to stdout.
        let log = dir.join("server.log");
        let out = std::fs::File::create(&log).unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_kosha-server"));
        cmd.env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("KOSHA_HTTP_PORT", port.to_string())
            .env("KOSHA_DATA_DIR", dir.join("data"))
            .env("KOSHA_ROLE", "standalone")
            .env("KOSHA_ADMIN_API_KEY", "budget-admin")
            .env("DATABASE_URL", url)
            .stdout(out.try_clone().unwrap())
            .stderr(out);
        for (k, v) in envs {
            cmd.env(k, v);
        }
        Self {
            child: cmd.spawn().unwrap(),
            port,
            log,
        }
    }

    fn get(&self, path: &str) -> Option<String> {
        let mut s = TcpStream::connect(("127.0.0.1", self.port)).ok()?;
        s.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
        write!(s, "GET {path} HTTP/1.1\r\nconnection: close\r\n\r\n").ok()?;
        let mut out = String::new();
        s.read_to_string(&mut out).ok()?;
        Some(out)
    }

    /// The status code of a document write to `namespace` with `key`.
    fn write(&self, key: &str, namespace: &str, id: u32) -> Option<u16> {
        let body = format!(
            r#"{{"documents":[{{"id":"{id}","fields":[{{"name":"title","field_type":"Text","value":"doc {id}"}}]}}]}}"#
        );
        let mut s = TcpStream::connect(("127.0.0.1", self.port)).ok()?;
        s.set_read_timeout(Some(Duration::from_secs(30))).ok()?;
        write!(
            s,
            "POST /v1/namespaces/{namespace}/documents HTTP/1.1\r\nauthorization: Bearer {key}\r\n\
             content-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
        .ok()?;
        let mut out = String::new();
        s.read_to_string(&mut out).ok()?;
        out.split(' ').nth(1)?.parse().ok()
    }

    fn healthy(&self) -> bool {
        self.get("/healthz")
            .is_some_and(|r| r.starts_with("HTTP/1.1 200"))
    }

    fn exited(&mut self) -> Option<std::process::ExitStatus> {
        self.child.try_wait().unwrap()
    }

    fn stderr(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    fn wait_healthy(&mut self, within: Duration) {
        let deadline = Instant::now() + within;
        while !self.healthy() {
            if let Some(status) = self.exited() {
                panic!("server exited ({status}): {}", self.stderr());
            }
            assert!(Instant::now() < deadline, "not healthy: {}", self.stderr());
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    /// `kosha_postgres_connections` over every pool, from `/metrics`.
    fn open_connections(&self) -> Option<u64> {
        let metrics = self.get("/metrics")?;
        let lines: Vec<u64> = metrics
            .lines()
            .filter(|l| l.starts_with("kosha_postgres_connections{"))
            .filter_map(|l| l.rsplit(' ').next()?.parse().ok())
            .collect();
        (!lines.is_empty()).then(|| lines.iter().sum())
    }
}

/// Before: each idle server held five connections (a pool per store), so
/// under a limit that fits three servers' budgets the third could not
/// start ("cannot connect the writer lease pool: pool timed out"). After:
/// one budget per process, plus the writer's reserved lease connections.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn idle_servers_each_stay_within_their_budget() {
    let _serial = serial();
    const SERVERS: u32 = 3;
    const BUDGET: u32 = 2;
    // A standalone server is a writer: it may also hold the reserved lease
    // connections (one open from startup).
    const PER_PROCESS: u32 = BUDGET + kosha_control::pg_pool::LEASE_CONNECTIONS;
    let role = LimitedRole::new("idle", SERVERS * PER_PROCESS);
    let budget = BUDGET.to_string();
    let mut servers = Vec::new();
    for _ in 0..SERVERS {
        let mut server = Server::spawn(&role.url, &[("KOSHA_PG_MAX_CONNECTIONS", &budget)]);
        server.wait_healthy(Duration::from_secs(60));
        servers.push(server);
    }
    std::thread::sleep(Duration::from_secs(2));
    for server in &servers {
        let open = server
            .open_connections()
            .expect("/metrics has kosha_postgres_connections");
        assert!(
            open <= u64::from(PER_PROCESS),
            "{open} open, budget {BUDGET} + {} lease",
            kosha_control::pg_pool::LEASE_CONNECTIONS
        );
    }
    let held = connections_of(&role.role);
    eprintln!("{SERVERS} idle servers hold {held} connections");
    assert!(held <= i64::from(SERVERS * PER_PROCESS));
}

/// Before: a server started while every slot was taken retried five times
/// and exited (FATAL ~87 s in), and then waited out its restart back-off
/// even once slots were free. After: it waits, not ready, and starts
/// within seconds of a slot freeing.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn startup_waits_for_a_free_connection_slot() {
    let _serial = serial();
    // Longer than the five attempts the server used to make.
    const HELD: Duration = Duration::from_secs(100);
    let role = LimitedRole::new("busy", 2);
    let rt = runtime();
    // Plain connections, not a pool: nothing to hand back on unwind.
    let holders = rt.block_on(async {
        let a = sqlx::PgConnection::connect(&role.url).await.unwrap();
        let b = sqlx::PgConnection::connect(&role.url).await.unwrap();
        (a, b)
    });
    let mut server = Server::spawn(&role.url, &[]);
    let start = Instant::now();
    while start.elapsed() < HELD {
        if let Some(status) = server.exited() {
            panic!(
                "exited after {:?} while waiting for a slot ({status}): {}",
                start.elapsed(),
                server.stderr()
            );
        }
        assert!(!server.healthy(), "healthy without a connection");
        std::thread::sleep(Duration::from_secs(1));
    }
    assert!(
        server.stderr().contains("no connection for this process"),
        "{}",
        server.stderr()
    );
    rt.block_on(async {
        let (a, b) = holders;
        a.close().await.unwrap();
        b.close().await.unwrap();
    });
    let freed = Instant::now();
    server.wait_healthy(Duration::from_secs(30));
    eprintln!("healthy {:?} after the slots freed", freed.elapsed());
    // The API keys waited too: loaded at startup, not left to a later
    // refresh with the pod already serving.
    let stderr = server.stderr();
    assert!(
        stderr.contains("api keys: loaded 0 key(s) from postgres"),
        "{stderr}"
    );
    assert!(!stderr.contains("initial postgres load failed"), "{stderr}");
}

/// The wait has an end: past `KOSHA_POSTGRES_BUSY_WAIT_SECS` the server
/// exits as before, so a slot that never frees still surfaces as a
/// failing pod.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn startup_stops_waiting_after_the_busy_budget() {
    let _serial = serial();
    let role = LimitedRole::new("budget", 1);
    let rt = runtime();
    let holder = rt.block_on(async {
        sqlx::postgres::PgConnection::connect(&role.url)
            .await
            .unwrap()
    });
    let mut server = Server::spawn(&role.url, &[("KOSHA_POSTGRES_BUSY_WAIT_SECS", "5")]);
    let deadline = Instant::now() + Duration::from_secs(120);
    let status = loop {
        if let Some(status) = server.exited() {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "still waiting: {}",
            server.stderr()
        );
        std::thread::sleep(Duration::from_millis(500));
    };
    assert_eq!(status.code(), Some(1));
    let stderr = server.stderr();
    assert!(stderr.contains("stopped waiting after"), "{stderr}");
    assert!(
        stderr.contains("FATAL: failed to connect to postgres"),
        "{stderr}"
    );
    rt.block_on(holder.close()).ok();
}

/// Waiting is only for a full server: wrong credentials still fail fast.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn wrong_credentials_still_fail_fast() {
    let _serial = serial();
    let role = LimitedRole::new("auth", 5);
    let url = role.url.replacen(":pw@", ":not-the-password@", 1);
    let mut server = Server::spawn(&url, &[]);
    let start = Instant::now();
    let status = loop {
        if let Some(status) = server.exited() {
            break status;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "{}",
            server.stderr()
        );
        std::thread::sleep(Duration::from_millis(200));
    };
    assert_eq!(status.code(), Some(1));
    let stderr = server.stderr();
    assert!(
        !stderr.contains("no connection for this process"),
        "{stderr}"
    );
    assert!(
        stderr.contains("password authentication failed"),
        "{stderr}"
    );
}

/// A running writer keeps working while the server is full. Every slot it
/// gives back goes to someone else at once (here a client standing in for
/// pods waiting at startup, which retry every few seconds), so a pool that
/// closed connections for their age (a 300 s `max_lifetime` did) left the
/// writer unable to reopen its lease connection: write checks timed out
/// (503) and renewals failed. Runs past that lifetime.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn running_writer_keeps_its_connections_while_the_server_is_full() {
    let _serial = serial();
    const WATCH: Duration = Duration::from_secs(330);
    let role = LimitedRole::new("full", 6);
    let key = "sk-budget-writer";
    let mut server = Server::spawn(&role.url, &[("KOSHA_API_KEY", key)]);
    server.wait_healthy(Duration::from_secs(60));
    assert_eq!(
        server.write(key, "demo", 0),
        Some(200),
        "{}",
        server.stderr()
    );

    // Take every slot the server leaves or gives back, and keep it.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let filler = {
        let (stop, url) = (stop.clone(), role.url.clone());
        std::thread::spawn(move || {
            let rt = runtime();
            let mut held = Vec::new();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                if let Ok(conn) = rt.block_on(sqlx::PgConnection::connect(&url)) {
                    held.push(conn);
                }
                std::thread::sleep(Duration::from_millis(300));
            }
            held.len()
        })
    };

    let start = Instant::now();
    let mut statuses = Vec::new();
    let mut id = 1;
    while start.elapsed() < WATCH {
        std::thread::sleep(Duration::from_secs(15));
        statuses.push((start.elapsed().as_secs(), server.write(key, "demo", id)));
        id += 1;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let taken = filler.join().unwrap();
    eprintln!("filler held {taken} slot(s); writes: {statuses:?}");
    assert!(
        taken > 0,
        "the server left no slot to take: the test proves nothing"
    );
    let failed: Vec<_> = statuses.iter().filter(|(_, s)| *s != Some(200)).collect();
    assert!(
        failed.is_empty(),
        "writes failed at (s, status) {failed:?}: {}",
        server.stderr()
    );
}

/// A writer that has not written for longer than the idle timeout still
/// writes while the server is full. A fresh writer holds no lease to renew
/// (nor does ingest under `KOSHA_WAL_INDEXING=indexer`), so nothing kept a
/// lease connection busy; a lease pool that closed idle connections (or
/// opened none at startup) left the next write's `check_writable` racing
/// pods waiting at startup for a slot, and losing (503).
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn idle_writer_writes_while_the_server_is_full() {
    let _serial = serial();
    // Past the 60 s idle timeout, with room for the reaper's period.
    const IDLE: Duration = Duration::from_secs(150);
    let role = LimitedRole::new("idlewriter", 6);
    let key = "sk-budget-idle-writer";
    let mut server = Server::spawn(&role.url, &[("KOSHA_API_KEY", key)]);
    server.wait_healthy(Duration::from_secs(60));

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let filler = {
        let (stop, url) = (stop.clone(), role.url.clone());
        std::thread::spawn(move || {
            let rt = runtime();
            let mut held = Vec::new();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                if let Ok(conn) = rt.block_on(sqlx::PgConnection::connect(&url)) {
                    held.push(conn);
                }
                std::thread::sleep(Duration::from_millis(300));
            }
            held.len()
        })
    };
    std::thread::sleep(IDLE);
    let status = server.write(key, "idle", 1);
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let taken = filler.join().unwrap();
    eprintln!("filler held {taken} slot(s); write after {IDLE:?} idle: {status:?}");
    assert!(
        taken > 0,
        "the server left no slot to take: the test proves nothing"
    );
    assert_eq!(status, Some(200), "{}", server.stderr());
}
