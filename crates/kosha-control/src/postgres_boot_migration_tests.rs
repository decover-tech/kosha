//! Boot migrations against a real Postgres (`KOSHA_TEST_DATABASE_URL`):
//! a pod booting on a current schema must not lock any table, so it cannot
//! stall the cluster's manifest CAS behind an unrelated open transaction
//! (staging: a 23.6 s write while the indexer scaled from 1 to 4 pods).
//! Each test works in databases of its own, dropped at the end.

use super::*;
use sqlx::Connection;
use std::time::Instant;

/// How long a holder keeps its transaction open. Longer than any bound
/// below, so a statement that waits for it shows.
const HOLD: Duration = Duration::from_secs(3);

/// A manifest CAS while a pod boots: the CAS itself is a millisecond
/// round trip; this bound only has to separate "did not wait" from
/// "waited for the holder" (`HOLD`).
const CAS_BOUND: Duration = Duration::from_secs(1);

fn test_url() -> String {
    std::env::var("KOSHA_TEST_DATABASE_URL").expect("set a dedicated test database URL")
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// `url` with its database name replaced by `db`.
fn with_database(url: &str, db: &str) -> String {
    let (base, query) = match url.split_once('?') {
        Some((base, query)) => (base, Some(query)),
        None => (url, None),
    };
    let authority_start = base.find("://").map_or(0, |i| i + 3);
    let server = match base[authority_start..].find('/') {
        Some(slash) => &base[..authority_start + slash],
        None => base,
    };
    match query {
        Some(query) => format!("{server}/{db}?{query}"),
        None => format!("{server}/{db}"),
    }
}

/// A fresh, empty database on the test server, dropped with this value.
struct Scratch {
    admin: String,
    name: String,
    url: String,
}

impl Scratch {
    fn new() -> Self {
        let admin = test_url();
        let name = format!("kosha_boot_{}", uuid::Uuid::new_v4().simple());
        admin_exec(&admin, &format!("CREATE DATABASE {name}"));
        let url = with_database(&admin, &name);
        Self { admin, name, url }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        admin_exec(
            &self.admin,
            &format!("DROP DATABASE IF EXISTS {} WITH (FORCE)", self.name),
        );
    }
}

fn admin_exec(url: &str, sql: &str) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut conn = sqlx::PgConnection::connect(url).await.unwrap();
        sqlx::raw_sql(sql).execute(&mut conn).await.unwrap();
        conn.close().await.unwrap();
    });
}

async fn test_pool(url: &str) -> sqlx::PgPool {
    writer_pool_options()
        .max_connections(4)
        .connect(url)
        .await
        .unwrap()
}

async fn migrate(pool: &sqlx::PgPool) {
    migrate_once(pool, Duration::from_secs(10))
        .await
        .map_err(|(e, which)| format!("{which}: {e}"))
        .unwrap();
}

/// Tables with their columns, indexes and constraints of schema `kosha`,
/// apart from the migrator's own bookkeeping table.
async fn schema(pool: &sqlx::PgPool) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT 'column ' || table_name || '.' || column_name || ' ' || data_type || ' ' || \
                is_nullable || ' ' || COALESCE(column_default, '') \
         FROM information_schema.columns \
         WHERE table_schema = 'kosha' AND table_name <> 'schema_migrations' \
         UNION ALL \
         SELECT 'index ' || indexdef FROM pg_indexes \
         WHERE schemaname = 'kosha' AND tablename <> 'schema_migrations' \
         UNION ALL \
         SELECT 'constraint ' || conrelid::regclass::text || ' ' || conname || ' ' || \
                pg_get_constraintdef(oid) \
         FROM pg_constraint \
         WHERE connamespace = 'kosha'::regnamespace \
           AND conrelid <> COALESCE(to_regclass('kosha.schema_migrations'), 0) \
         ORDER BY 1",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

/// `(name, checksum, applied_at)` of every recorded migration, by name.
async fn recorded(pool: &sqlx::PgPool) -> Vec<(String, String, String)> {
    sqlx::query_as(
        "SELECT name, checksum, applied_at::text FROM kosha.schema_migrations ORDER BY name",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

/// Every embedded migration with the checksum of its current text, by name.
fn expected_records() -> Vec<(String, String)> {
    let mut all: Vec<(String, String)> = MIGRATIONS
        .iter()
        .map(|m| (m.name.to_string(), migration_checksum(m.sql)))
        .collect();
    all.sort();
    all
}

fn names_and_checksums(rows: &[(String, String, String)]) -> Vec<(String, String)> {
    rows.iter()
        .map(|(n, c, _)| (n.clone(), c.clone()))
        .collect()
}

/// A second pod boots while another session has a transaction open on a
/// table the migrations touch. Before this fix the boot re-ran every
/// file: `CREATE INDEX IF NOT EXISTS` on `kosha.manifests` (001) took a
/// SHARE lock held to commit, and a later no-op statement then waited
/// for the holder (005's index for a usage-events writer, 013's
/// `ALTER TABLE` for an `org_sso` reader), so every manifest CAS waited
/// as long. Now a boot on a recorded schema locks nothing, and one on an
/// unrecorded but current schema (the first boot of this build) takes no
/// lock that conflicts with ordinary reads and writes.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn boot_migration_on_a_current_schema_does_not_block_a_manifest_cas() {
    let db = Scratch::new();
    let mut store = PgStore::new(&db.url).unwrap();
    let ns = NamespaceId("boot-lock/ns".into());
    let mut version = 0u64;
    store
        .compare_and_swap_manifest(&ns, version, empty_manifest(version + 1))
        .unwrap();
    version += 1;

    let rt = runtime();
    let pool = rt.block_on(test_pool(&db.url));
    let holders: [(&str, String); 3] = [
        (
            "a usage-events writer",
            "INSERT INTO kosha.usage_events \
             (event_id, meter, tenant_id, namespace, quantity, occurred_at_ms) \
             VALUES ('boot-lock', 'queries', 't', 'n', 1, 0)"
                .into(),
        ),
        (
            "an org_sso reader",
            "SELECT count(*) FROM kosha.org_sso".into(),
        ),
        // Another pod in the middle of migrating.
        (
            "the migration lock",
            format!("SELECT pg_advisory_xact_lock({MIGRATION_LOCK_KEY})"),
        ),
    ];

    for recorded_schema in [true, false] {
        for (holder, sql) in &holders {
            if !recorded_schema && *holder == "the migration lock" {
                // Unrecorded, the boot has files to apply: it waits for
                // the migration lock by design.
                continue;
            }
            if !recorded_schema {
                // The first boot of this build on a schema an older build
                // migrated: no record yet.
                rt.block_on(sqlx::query("DROP TABLE kosha.schema_migrations").execute(&pool))
                    .unwrap();
            }
            let case = format!("{holder}, recorded schema: {recorded_schema}");
            let holding = {
                let pool = pool.clone();
                let sql = sql.clone();
                rt.spawn(async move {
                    let mut tx = pool.begin().await.unwrap();
                    sqlx::query(&sql).execute(&mut *tx).await.unwrap();
                    tokio::time::sleep(HOLD).await;
                    let released = Instant::now();
                    tx.rollback().await.unwrap();
                    released
                })
            };
            std::thread::sleep(Duration::from_millis(200));
            // A second pod: its own connections, on a thread of its own.
            let booting = {
                let url = db.url.clone();
                std::thread::spawn(move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    rt.block_on(async {
                        let pool = test_pool(&url).await;
                        migrate(&pool).await;
                        let booted = Instant::now();
                        pool.close().await;
                        booted
                    })
                })
            };
            std::thread::sleep(Duration::from_millis(300));

            let started = Instant::now();
            store
                .compare_and_swap_manifest(&ns, version, empty_manifest(version + 1))
                .unwrap();
            let cas = started.elapsed();
            version += 1;

            let released = rt.block_on(holding).unwrap();
            let booted = booting.join().unwrap();
            assert!(cas < CAS_BOUND, "{case}: the manifest CAS took {cas:?}");
            assert!(
                booted < released,
                "{case}: the boot migration waited for the holder"
            );
            assert_eq!(
                names_and_checksums(&rt.block_on(recorded(&pool))),
                expected_records(),
                "{case}"
            );
        }
    }

    // Once per process: a further store of this database does not migrate
    // again, so it neither waits for a migrator's lock nor reads the
    // record. With the record gone and the lock held, a store that did
    // would wait for the lock.
    rt.block_on(sqlx::query("DROP TABLE kosha.schema_migrations").execute(&pool))
        .unwrap();
    let mut locker = rt.block_on(pool.begin()).unwrap();
    rt.block_on(
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(MIGRATION_LOCK_KEY)
            .execute(&mut *locker),
    )
    .unwrap();
    let started = Instant::now();
    let again = PgStore::new(&db.url).unwrap();
    assert!(
        started.elapsed() < CAS_BOUND,
        "a second store of one database migrated again: {:?}",
        started.elapsed()
    );
    rt.block_on(locker.rollback()).unwrap();
    drop((again, store));
    rt.block_on(pool.close());
}

/// A fresh database gets every table and records every file; a second
/// boot applies nothing; a file whose text changed (an edited migration)
/// runs again, alone.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn fresh_database_migrates_fully_and_records_every_file() {
    let db = Scratch::new();
    let rt = runtime();
    rt.block_on(async {
        let pool = test_pool(&db.url).await;
        migrate(&pool).await;
        let first = recorded(&pool).await;
        assert_eq!(names_and_checksums(&first), expected_records());
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT table_name::text FROM information_schema.tables \
             WHERE table_schema = 'kosha'",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        for table in ["manifests", "usage_events", "org_sso", "ingest_members"] {
            assert!(tables.iter().any(|t| t == table), "kosha.{table} missing");
        }

        migrate(&pool).await;
        assert_eq!(recorded(&pool).await, first, "a second boot re-applied");

        let edited = "013_saml_and_verified_domains.sql";
        sqlx::query("UPDATE kosha.schema_migrations SET checksum = 'old' WHERE name = $1")
            .bind(edited)
            .execute(&pool)
            .await
            .unwrap();
        migrate(&pool).await;
        let after = recorded(&pool).await;
        assert_eq!(names_and_checksums(&after), expected_records());
        for (before, now) in first.iter().zip(&after) {
            if before.0 == edited {
                assert_ne!(before.2, now.2, "{edited} did not run again");
            } else {
                assert_eq!(before, now, "{} ran again", before.0);
            }
        }
        pool.close().await;
    });
}

/// A database an older build migrated (only the first `n` files, and no
/// record) upgrades to exactly the schema a fresh database gets, for
/// every `n`.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn an_old_schema_upgrades_to_the_fresh_schema() {
    let rt = runtime();
    let reference = Scratch::new();
    let fresh = rt.block_on(async {
        let pool = test_pool(&reference.url).await;
        migrate(&pool).await;
        let fresh = schema(&pool).await;
        pool.close().await;
        fresh
    });
    assert!(fresh.len() > 100, "{fresh:?}");

    for n in 1..MIGRATIONS.len() {
        let db = Scratch::new();
        rt.block_on(async {
            let pool = test_pool(&db.url).await;
            let mut tx = pool.begin().await.unwrap();
            for migration in &MIGRATIONS[..n] {
                sqlx::raw_sql(migration.sql)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
            }
            tx.commit().await.unwrap();

            migrate(&pool).await;
            assert_eq!(
                schema(&pool).await,
                fresh,
                "upgrading after {}",
                MIGRATIONS[n - 1].name
            );
            assert_eq!(
                names_and_checksums(&recorded(&pool).await),
                expected_records()
            );
            pool.close().await;
        });
    }
}

/// `url` connecting as `user` with password `password` instead.
fn with_user(url: &str, user: &str, password: &str) -> String {
    let start = url.find("://").map_or(0, |i| i + 3);
    let rest = &url[start..];
    let host = rest.find('@').map_or(rest, |at| &rest[at + 1..]);
    format!("{}{user}:{password}@{host}", &url[..start])
}

/// A role that can read the record but not write it (only `SELECT` on
/// `kosha.schema_migrations`) boots with a file pending: it applies the
/// file, leaves the record alone and warns, instead of failing the boot
/// on the record's `INSERT`. `has_table_privilege` with a list of
/// privileges is true when the role holds any one of them.
#[test]
#[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
fn a_role_that_can_only_read_the_record_still_boots() {
    /// Dropped after the database (declared first), whatever happens.
    struct Role(String);
    impl Drop for Role {
        fn drop(&mut self) {
            admin_exec(&test_url(), &format!("DROP ROLE IF EXISTS {}", self.0));
        }
    }
    let role = Role(format!("kosha_ro_{}", uuid::Uuid::new_v4().simple()));
    let db = Scratch::new();
    let role = &role.0;
    let rt = runtime();
    rt.block_on(async {
        let pool = test_pool(&db.url).await;
        migrate(&pool).await;
        let edited = "013_saml_and_verified_domains.sql";
        sqlx::raw_sql(&format!(
            "CREATE ROLE {role} LOGIN PASSWORD 'pw'; \
             GRANT CREATE ON DATABASE {} TO {role}; \
             GRANT USAGE, CREATE ON SCHEMA kosha TO {role}; \
             GRANT ALL ON ALL TABLES IN SCHEMA kosha TO {role}; \
             REVOKE INSERT, UPDATE ON kosha.schema_migrations FROM {role}; \
             UPDATE kosha.schema_migrations SET checksum = 'old' WHERE name = '{edited}';",
            db.name
        ))
        .execute(&pool)
        .await
        .unwrap();

        let limited = test_pool(&with_user(&db.url, role, "pw")).await;
        migrate(&limited).await;
        let usable: Option<bool> = sqlx::query_scalar(SCHEMA_MIGRATIONS_STATE)
            .fetch_one(&limited)
            .await
            .unwrap();
        assert_eq!(usable, Some(false));
        limited.close().await;

        let checksum: String =
            sqlx::query_scalar("SELECT checksum FROM kosha.schema_migrations WHERE name = $1")
                .bind(edited)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(checksum, "old", "a role without INSERT wrote the record");
        pool.close().await;
    });
}

#[test]
fn with_user_replaces_only_the_credentials() {
    assert_eq!(
        with_user("postgres://postgres@127.0.0.1:5432/db", "r", "pw"),
        "postgres://r:pw@127.0.0.1:5432/db"
    );
    assert_eq!(
        with_user("postgres://u:p@h/db?sslmode=disable", "r", "pw"),
        "postgres://r:pw@h/db?sslmode=disable"
    );
}
