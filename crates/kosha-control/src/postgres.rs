//! Postgres-backed namespace registry and manifest store.
//!
//! Activated by setting the `DATABASE_URL` environment variable (along with the
//! `postgres` feature).  Falls back to the in-memory `Controller` otherwise.
//!
//! Tables live in a `kosha` schema — see `migrations/001_create_kosha_tables.sql`.

use kosha_core::deletion::{DeletionFilter, DeletionRecord, NewDeletion};
use kosha_core::{
    ControlStore, Footer, KoshaError, Manifest, ManifestEntry, NamespaceId, SegmentId,
};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnection, PgPoolOptions};
use std::future::Future;
use std::time::Duration;

/// Postgres-backed store.
///
/// Wraps the process's shared `sqlx` pool (`pg_pool`) behind its long-lived
/// multi-thread Tokio runtime. Creating a fresh current-thread runtime per
/// call is unsafe with sqlx: the pool's connections are tied to the runtime
/// that created them, and dropping that runtime causes subsequent acquires
/// to hang until `acquire_timeout` ("pool timed out while waiting for an
/// open connection"). Every `PgStore` of one database URL in a process,
/// clones or not, shares one pool.
#[derive(Clone)]
pub struct PgStore {
    pg: std::sync::Arc<crate::pg_pool::PgPools>,
}

/// JSON-serialisable segment entry stored inside the manifest text column.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct SegmentEntry {
    segment_id: String,
    doc_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    footer: Option<Footer>,
}

/// Why [`PgStore::open`] failed: no connection, or anything after it.
enum OpenError {
    Connect(sqlx::Error),
    Other(String),
}

/// A Postgres failure as a [`KoshaError`] of the right class, the
/// control-store counterpart of the object store's `s3_error`; every
/// conversion of a `sqlx::Error` in this crate goes through it:
/// - transient ([`transient_pg_error`]: no connection, a pool timeout, too
///   many connections, starting up, a read-only endpoint mid-failover):
///   [`KoshaError::ControlPlane`], which the API answers with a retryable
///   503 (`details.reason: "control_store"`);
/// - a row that is not there (`RowNotFound`): [`KoshaError::NotFound`];
/// - anything else (a constraint, a type or schema mismatch, bad SQL) is
///   permanent: an I/O error, a 500. The identical request fails the same
///   way, so it must not be advertised as retryable.
///
/// Before, these were `ControlPlane` at most sites and `NotFound` at
/// others, so a Postgres outage reached clients as a 404 or a 500 and a
/// constraint violation as a retryable 503.
pub(crate) fn control_plane_error(e: sqlx::Error) -> KoshaError {
    if transient_pg_error(&e) {
        KoshaError::ControlPlane(e.to_string())
    } else if matches!(e, sqlx::Error::RowNotFound) {
        KoshaError::NotFound(e.to_string())
    } else {
        KoshaError::Io(std::io::Error::other(format!("control store: {e}")))
    }
}

/// A stored row this build cannot read (an unknown enum value, bad JSON):
/// permanent, like [`control_plane_error`]'s non-transient class.
pub(crate) fn corrupt_row(message: String) -> KoshaError {
    KoshaError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    ))
}

/// What a pooled connection's `after_connect` check says when the endpoint
/// it reached is read-only ([`writer_pool_options`]).
const READ_ONLY_ENDPOINT: &str = "Postgres endpoint is read-only";

pub(crate) async fn is_writable(conn: &mut PgConnection) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT NOT pg_is_in_recovery() AND current_setting('transaction_read_only') = 'off'",
    )
    .fetch_one(conn)
    .await
}

async fn init_writer_connection(
    conn: &mut PgConnection,
    apply_sql: String,
) -> Result<(), sqlx::Error> {
    if !is_writable(conn).await? {
        return Err(sqlx::Error::Protocol(READ_ONLY_ENDPOINT.into()));
    }
    sqlx::Executor::execute(conn, apply_sql.as_str()).await?;
    Ok(())
}

#[cfg(test)]
pub(crate) fn writer_pool_options() -> PgPoolOptions {
    writer_pool_options_with_timeouts(crate::pg_pool::PgSessionTimeouts::default())
}

pub(crate) fn writer_pool_options_with_timeouts(
    timeouts: crate::pg_pool::PgSessionTimeouts,
) -> PgPoolOptions {
    let apply_sql = timeouts.apply_sql();
    PgPoolOptions::new()
        .test_before_acquire(false)
        .before_acquire(|conn, _| Box::pin(is_writable(conn)))
        .after_connect(move |conn, _| Box::pin(init_writer_connection(conn, apply_sql.clone())))
}

fn transient_pg_sqlstate(code: &str) -> bool {
    code.starts_with("08")
        || crate::pg_pool::busy_sqlstate(code)
        || matches!(
            code,
            "57P01" | "57P02" | "25006" | "40001" | "40P01" | "58030"
        )
}

/// Whether the identical statement may succeed later: the connection
/// failed or could not be had (`08xxx`, an I/O error, a pool timeout, a
/// connection the pool or its worker dropped, a read-only endpoint), the
/// server is busy or starting ([`crate::pg_pool::busy_sqlstate`]:
/// `53xxx`, `57P03`), shutting down (`57P01`, `57P02`), read-only
/// (`25006`), the transaction lost a race (`40001`, `40P01`), or the
/// server hit an I/O error (`58030`). A statement or lock timeout
/// (`57014`, `55P03`) is not: retrying it multiplies the latency.
pub(crate) fn transient_pg_error(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Io(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::WorkerCrashed => true,
        sqlx::Error::Protocol(message) => message == READ_ONLY_ENDPOINT,
        sqlx::Error::Database(error) => error
            .code()
            .is_some_and(|code| transient_pg_sqlstate(code.as_ref())),
        _ => false,
    }
}

async fn retry_pg<T, F: Future<Output = Result<T, sqlx::Error>>>(
    mut operation: impl FnMut() -> F,
) -> Result<T, sqlx::Error> {
    for delay_ms in [25, 75] {
        match operation().await {
            Err(error) if transient_pg_error(&error) => {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            result => return result,
        }
    }
    operation().await
}

/// A manifest read, retried on transient errors within 2 s. Every failure
/// is [`KoshaError::ControlPlane`], whatever its class: the query
/// replicas' callers (`follow_for_query`, the refresher) serve the last
/// manifest they loaded on `ControlPlane`, and a read that fails for any
/// reason (a TLS or protocol error, a cancelled statement, an internal
/// error) must not turn searches of a namespace already loaded into
/// failures.
async fn retry_manifest_read<T, F: Future<Output = Result<T, sqlx::Error>>>(
    operation: impl FnMut() -> F,
) -> Result<T, KoshaError> {
    tokio::time::timeout(Duration::from_secs(2), retry_pg(operation))
        .await
        .map_err(|_| KoshaError::ControlPlane("Postgres manifest read timed out".into()))?
        .map_err(|e| KoshaError::ControlPlane(e.to_string()))
}

fn decode_manifest(version: u64, segments_json: &str) -> Option<Manifest> {
    if let Ok(mut manifest) = serde_json::from_str::<Manifest>(segments_json) {
        manifest.version = version;
        return Some(manifest);
    }
    let entries: Vec<SegmentEntry> = serde_json::from_str(segments_json).ok()?;
    let mut manifest = Manifest {
        version,
        segments: entries
            .iter()
            .map(|e| ManifestEntry {
                segment_id: SegmentId(e.segment_id.clone()),
                doc_count: e.doc_count,
                size_bytes: None,
                time_bounds: None,
                inverted_prefix_index: false,
                key_bounds: None,
                arrival: None,
                level: None,
                row_ids: None,
            })
            .collect(),
        segment_footers: Default::default(),
        footer_crc32: Default::default(),
        wal_checkpoint: 0,
        wal_origin: None,
        tombstones: Default::default(),
        deletion_vectors: Default::default(),
        deletion_snapshot: None,
        branch: None,
        schema: None,
        retired: Default::default(),
        shards: None,
        ..Default::default()
    };
    for entry in entries {
        if let Some(footer) = entry.footer {
            manifest.remember_segment_footer(footer);
        }
    }
    Some(manifest)
}

/// Insert a namespace's empty manifest row at the version its next
/// incarnation starts at: 0, or one past the version a deleted incarnation
/// retired at (`kosha.retired_namespaces`). Never replaces a row. `$1` is
/// the namespace id.
const INSERT_INITIAL_MANIFEST: &str = "INSERT INTO kosha.manifests (namespace_id, version, segments_json) \
     VALUES ($1, COALESCE((SELECT last_version + 1 FROM kosha.retired_namespaces WHERE id = $1), 0), '[]') \
     ON CONFLICT DO NOTHING";

fn empty_manifest(version: u64) -> Manifest {
    Manifest::empty(version)
}

/// Key of the transaction-scoped advisory lock that serializes the inline
/// schema migration (#330): the ASCII bytes of "kosha_mg" as a big-endian
/// i64. Any fixed value works as long as every migrator uses the same one.
const MIGRATION_LOCK_KEY: i64 = i64::from_be_bytes(*b"kosha_mg");

/// SQLSTATEs a concurrent `CREATE ... IF NOT EXISTS` can still raise when
/// the other migrator does not take `MIGRATION_LOCK_KEY` (an older binary
/// mid-rollout, or `make db-migrate` run by hand through psql): Postgres
/// checks "if not exists" before inserting the catalog row, so the loser of
/// that race gets a unique violation on a catalog index (23505) or a
/// duplicate schema/table (42P06/42P07) instead of a no-op.
const MIGRATION_RACE_SQLSTATES: [&str; 3] = ["23505", "42P06", "42P07"];

fn is_migration_race(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|db| db.code())
        .is_some_and(|code| MIGRATION_RACE_SQLSTATES.contains(&code.as_ref()))
}

/// One embedded schema migration: its file under `migrations/`, the prefix
/// of the error its failure reports, and its SQL.
struct Migration {
    name: &'static str,
    failed: &'static str,
    sql: &'static str,
}

macro_rules! migration {
    ($file:literal, $failed:literal) => {
        Migration {
            name: $file,
            failed: $failed,
            sql: include_str!(concat!("../migrations/", $file)),
        }
    };
}

/// The schema migrations the server applies, in order. `make db-migrate`
/// applies the same files in the same order (`tests/migration_lists.rs`).
/// Each is additive and idempotent, and guards every statement that would
/// lock an existing table (a no-op `CREATE INDEX IF NOT EXISTS` takes a
/// SHARE lock and a no-op `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` an
/// ACCESS EXCLUSIVE one before they look), because a file runs again
/// whenever [`SCHEMA_MIGRATIONS_TABLE`] does not record its checksum.
const MIGRATIONS: &[Migration] = &[
    migration!("001_create_kosha_tables.sql", "migration failed"),
    // Writer leases (#254).
    migration!("003_writer_leases.sql", "migration 003 failed"),
    // Scoped, hashed API keys (#346): additive columns on kosha.api_keys.
    migration!(
        "003_scoped_api_keys.sql",
        "migration 003_scoped_api_keys failed"
    ),
    // Deletion records (#347).
    migration!("004_deletion_records.sql", "migration 004 failed"),
    // Usage events (#348).
    migration!("005_usage_events.sql", "migration 005 failed"),
    // Organizations, users, projects, audit log (#345).
    migration!("006_orgs_users_projects.sql", "migration 006 failed"),
    // Billing accounts and invoices (#349).
    migration!("007_billing.sql", "migration 007 failed"),
    migration!("008_tenant_kms_keys.sql", "migration 008 failed"),
    // Sign-up, sessions, identities, SSO (#345 part 2).
    migration!("008_identity_sessions.sql", "migration 008 failed"),
    // Automatic plaintext scrub of API keys (#346).
    migration!("009_api_key_scrub.sql", "migration 009 failed"),
    // Namespace lifecycle (#347): branch / migrated deletion scopes, pod
    // registry and acknowledgements, exports.
    migration!("010_namespace_lifecycle.sql", "migration 010 failed"),
    // Billing ledger (#349): plan changes, webhook events, dunning.
    migration!("011_billing_ledger.sql", "migration 011 failed"),
    // Idempotency keys for admin provisioning (#622).
    migration!("012_admin_idempotency.sql", "migration 012 failed"),
    // SAML 2.0 SSO, replay protection, and verified domains (#546).
    migration!("013_saml_and_verified_domains.sql", "migration 013 failed"),
    // Per-tenant and per-key client IP allowlists (#812).
    migration!("014_ip_allowlists.sql", "migration 014 failed"),
    // Multi-pod ingest placement and lease holder addresses (sharding v2 P2-1).
    migration!("015_ingest_placement.sql", "migration 015 failed"),
    // Tenant-scoped namespace aliases (#707).
    migration!("016_namespace_aliases.sql", "migration 016 failed"),
    // Tenant-scoped synonym sets (#947).
    migration!("017_synonym_sets.sql", "migration 017 failed"),
    // Per-organization private networking policies (#807).
    migration!("018_org_network_policies.sql", "migration 018 failed"),
    // Pinned query pool membership and per-replica readiness (#808).
    migration!("019_pinned_pool.sql", "migration 019 failed"),
    // Organization-scoped client IP allowlists (#812).
    migration!(
        "020_ip_allowlists_org_scope.sql",
        "migration 020_ip_allowlists_org_scope failed"
    ),
    // Per-key document- and field-level security policies (#991).
    migration!("021_api_key_dls_fls.sql", "migration 021 failed"),
    // Layout learner evidence, state and rewrite throttle (G2/G3 phase C).
    migration!("022_layout_learner.sql", "migration 022 failed"),
];

/// The migrator's own bookkeeping: one row per embedded migration file
/// this server applied, with the SHA-256 of the text it applied. Not a
/// migration file of its own: the server creates it (it owns schema
/// `kosha`, which `CREATE TABLE IF NOT EXISTS` already requires of it) the
/// first time it applies anything, and `make db-migrate` neither needs nor
/// writes it. Builds without it ignore it, so a rollback leaves it
/// unread, and the next roll forward re-runs only files whose text
/// changed since.
const SCHEMA_MIGRATIONS_TABLE: &str = "kosha.schema_migrations";

const CREATE_SCHEMA_MIGRATIONS: &str = "CREATE TABLE IF NOT EXISTS kosha.schema_migrations (\
     name TEXT PRIMARY KEY, \
     checksum TEXT NOT NULL, \
     applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())";

/// Whether [`SCHEMA_MIGRATIONS_TABLE`] exists (`Some(usable)`), and if so
/// whether this role can read and write it. `to_regclass` takes no lock
/// and is NULL while schema `kosha` does not exist either. One
/// `has_table_privilege` per privilege: given a list, it is true when the
/// role holds *any* of them.
const SCHEMA_MIGRATIONS_STATE: &str = "SELECT CASE \
     WHEN to_regclass('kosha.schema_migrations') IS NULL THEN NULL \
     ELSE has_table_privilege(to_regclass('kosha.schema_migrations'), 'SELECT') \
      AND has_table_privilege(to_regclass('kosha.schema_migrations'), 'INSERT') \
      AND has_table_privilege(to_regclass('kosha.schema_migrations'), 'UPDATE') \
     END";

/// The statement an admin runs so this role can keep the record. A GRANT
/// on this one table: it locks nothing the server uses, unlike
/// `002_grant_kosha_role.sql`, whose `ALTER TABLE ... OWNER TO` takes an
/// ACCESS EXCLUSIVE lock on every table it names (manifests included).
fn schema_migrations_grant(role: &str) -> String {
    format!(
        "GRANT SELECT, INSERT, UPDATE ON {SCHEMA_MIGRATIONS_TABLE} TO \"{}\"",
        role.replace('"', "\"\"")
    )
}

const RECORD_MIGRATION: &str = "INSERT INTO kosha.schema_migrations (name, checksum) \
     VALUES ($1, $2) \
     ON CONFLICT (name) DO UPDATE SET checksum = EXCLUDED.checksum, applied_at = NOW()";

fn migration_checksum(sql: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(sql.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// What [`SCHEMA_MIGRATIONS_TABLE`] says about the embedded migrations.
struct Applied {
    /// `None`: no usable table (a database no build of this kind migrated
    /// yet, or one whose table this role cannot write).
    usable: Option<bool>,
    /// Indexes into [`MIGRATIONS`] of the files not recorded with their
    /// current checksum, in order.
    pending: Vec<usize>,
}

async fn applied_migrations(conn: &mut PgConnection) -> Result<Applied, sqlx::Error> {
    let usable: Option<bool> = sqlx::query_scalar(SCHEMA_MIGRATIONS_STATE)
        .fetch_one(&mut *conn)
        .await?;
    let recorded: std::collections::HashMap<String, String> = if usable == Some(true) {
        sqlx::query_as("SELECT name, checksum FROM kosha.schema_migrations")
            .fetch_all(&mut *conn)
            .await?
            .into_iter()
            .collect()
    } else {
        Default::default()
    };
    let pending = MIGRATIONS
        .iter()
        .enumerate()
        .filter(|(_, m)| recorded.get(m.name) != Some(&migration_checksum(m.sql)))
        .map(|(i, _)| i)
        .collect();
    Ok(Applied { usable, pending })
}

/// Apply the embedded migrations a database lacks, in one transaction on
/// one connection, holding a transaction-scoped advisory lock while it
/// changes anything.
///
/// When [`SCHEMA_MIGRATIONS_TABLE`] records every file at its current
/// checksum, which is every boot after the first on a current schema, the
/// transaction reads that table and commits: no advisory lock and no lock
/// on any other table. Before it existed every boot re-ran every file, and
/// the no-op `CREATE INDEX IF NOT EXISTS` / `ALTER TABLE ... IF NOT EXISTS`
/// statements in them took SHARE / ACCESS EXCLUSIVE locks held to commit,
/// each waiting behind any open transaction on its table: a pod booting
/// next to a usage flush blocked every manifest CAS in the cluster for as
/// long (23.6 s on staging when the indexer scaled from 1 to 4 pods).
///
/// Otherwise it takes the advisory lock, reads the table again (another
/// migrator may have committed meanwhile), runs the files still pending
/// and records them. Concurrent constructors against a fresh database
/// (several pods booting at once, or the API-key loader and the manifest
/// store in one pod) used to race inside `CREATE SCHEMA IF NOT EXISTS` and
/// fail with a duplicate key on `pg_namespace` (#330). With the lock they
/// queue up: the first creates everything and commits (which releases the
/// lock), the rest find it all recorded. Every statement in these files is
/// valid inside a transaction (no `CREATE INDEX CONCURRENTLY`, no
/// `VACUUM`), and running them in one transaction also means a failure
/// leaves no half-applied schema behind, nor a record of it.
///
/// A database without the table (the first boot of this build on an
/// existing schema) runs every file once more; their guards keep that
/// catalog-only on a current schema. So does a database whose table this
/// role cannot write; it is not recorded, and says so.
///
/// A migrator that does not take the lock can still race with us, so a
/// failure with one of `MIGRATION_RACE_SQLSTATES` is retried once: by then
/// the other side has committed and the retry is all no-ops.
async fn run_migrations(pool: &sqlx::PgPool) -> Result<(), String> {
    let lock_timeout = migration_lock_timeout();
    match migrate_once(pool, lock_timeout).await {
        Err((e, _)) if is_migration_race(&e) => migrate_once(pool, lock_timeout).await,
        other => other,
    }
    .map_err(|(e, which)| {
        if is_lock_timeout(&e) {
            format!(
                "{which}: waited {lock_timeout:?} (KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS) for the \
                 schema migration lock or a table lock it needs; another session holds it \
                 (look in pg_locks / pg_stat_activity, e.g. for a connection left open by a \
                 pod on a lost node): {e}"
            )
        } else {
            format!("{which}: {e}")
        }
    })
}

/// SQLSTATE of a statement cancelled by `lock_timeout`.
const LOCK_NOT_AVAILABLE: &str = "55P03";

fn is_lock_timeout(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|db| db.code())
        .is_some_and(|code| code == LOCK_NOT_AVAILABLE)
}

/// Default bound on how long the startup migration waits for a lock.
const DEFAULT_MIGRATION_LOCK_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the startup migration waits for the migration lock or a table
/// lock before failing (#854): `KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS`,
/// default 60 s, `0` = wait forever (the old behaviour). The migration
/// itself takes well under a second; without a bound, one session that
/// holds the lock and never ends (an idle connection of a pod on a lost
/// node that Postgres has not noticed is gone) stalls every booting pod in
/// `PgStore::new` silently, with nothing in its log after the API-key line.
fn migration_lock_timeout() -> Duration {
    parse_migration_lock_timeout(
        std::env::var("KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS")
            .ok()
            .as_deref(),
    )
}

fn parse_migration_lock_timeout(value: Option<&str>) -> Duration {
    match value.map(str::trim).filter(|v| !v.is_empty()) {
        None => DEFAULT_MIGRATION_LOCK_TIMEOUT,
        Some(v) => match v.parse::<u64>() {
            Ok(secs) => Duration::from_secs(secs),
            Err(_) => {
                eprintln!(
                    "WARN: invalid KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS={v:?} (expected whole \
                     seconds); using {DEFAULT_MIGRATION_LOCK_TIMEOUT:?}"
                );
                DEFAULT_MIGRATION_LOCK_TIMEOUT
            }
        },
    }
}

/// One migration attempt (see [`run_migrations`]). The error carries the
/// message prefix the caller reports: "migration failed" for 001 and the
/// lock/transaction plumbing, otherwise the `failed` of the file's
/// [`MIGRATIONS`] entry ("migration 003 failed" for 003_writer_leases, ...).
async fn migrate_once(
    pool: &sqlx::PgPool,
    lock_timeout: Duration,
) -> Result<(), (sqlx::Error, &'static str)> {
    const FAILED: &str = "migration failed";
    let mut tx = pool.begin().await.map_err(|e| (e, FAILED))?;
    // Bounds the advisory lock below and every DDL lock after it, for this
    // transaction only (`SET LOCAL`); 0 disables the bound. Lift the session's
    // `statement_timeout` locally so a migration waiting on a lock is governed
    // by `KOSHA_PG_MIGRATION_LOCK_TIMEOUT_SECS` (SQLSTATE 55P03) instead of
    // being cut short by a shorter `KOSHA_PG_STATEMENT_TIMEOUT_MS` (57014).
    sqlx::raw_sql(&format!(
        "SET LOCAL lock_timeout = {}; SET LOCAL statement_timeout = 0",
        lock_timeout.as_millis()
    ))
    .execute(&mut *tx)
    .await
    .map_err(|e| (e, FAILED))?;
    // A current schema: nothing to apply, nothing locked.
    if applied_migrations(&mut tx)
        .await
        .map_err(|e| (e, FAILED))?
        .pending
        .is_empty()
    {
        return tx.commit().await.map_err(|e| (e, FAILED));
    }
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(MIGRATION_LOCK_KEY)
        .execute(&mut *tx)
        .await
        .map_err(|e| (e, FAILED))?;
    let applied = applied_migrations(&mut tx).await.map_err(|e| (e, FAILED))?;
    for &i in &applied.pending {
        let migration = &MIGRATIONS[i];
        sqlx::raw_sql(migration.sql)
            .execute(&mut *tx)
            .await
            .map_err(|e| (e, migration.failed))?;
    }
    match applied.usable {
        Some(false) => {
            let role: String = sqlx::query_scalar("SELECT current_user::text")
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| (e, FAILED))?;
            eprintln!(
                "WARN: the database role this server connects as ({role}) cannot read and \
                 write {SCHEMA_MIGRATIONS_TABLE}, so every boot re-runs every schema migration \
                 under the migration lock (each is a catalog-only no-op on a current schema). A database admin can let it keep the \
                 record with: {};",
                schema_migrations_grant(&role)
            );
        }
        usable => {
            // No table yet: schema `kosha` exists now (001 ran).
            if usable.is_none() {
                sqlx::query(CREATE_SCHEMA_MIGRATIONS)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| (e, FAILED))?;
            }
            for &i in &applied.pending {
                let migration = &MIGRATIONS[i];
                sqlx::query(RECORD_MIGRATION)
                    .bind(migration.name)
                    .bind(migration_checksum(migration.sql))
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| (e, FAILED))?;
            }
        }
    }
    tx.commit().await.map_err(|e| (e, FAILED))
}

/// The tables and sequences of schema `kosha` that the connected role cannot
/// fully use: a table it cannot `SELECT`, `INSERT`, `UPDATE` and `DELETE`, or
/// a sequence it cannot draw from. One `relname` per row, in name order.
///
/// The embedded migrations run as the server's role and only create what is
/// missing, so they succeed on an instance whose tables an admin created
/// (`make db-migrate`) even when `002_grant_kosha_role.sql` never handed one
/// of them over. That was `kosha.hydration_leases` until #426: the server
/// booted, and every lease claim and namespace deletion then failed with
/// "permission denied". Only an admin can repair it, so the server reports it
/// at startup (`warn_about_unusable_relations`).
pub const UNUSABLE_RELATIONS_SQL: &str = "\
    SELECT c.relname::text \
    FROM pg_catalog.pg_class c \
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
    WHERE n.nspname = 'kosha' \
      AND c.relkind IN ('r', 'p', 'S') \
      AND CASE c.relkind \
            WHEN 'S' THEN NOT has_sequence_privilege(c.oid, 'USAGE') \
            ELSE NOT (has_table_privilege(c.oid, 'SELECT') \
                  AND has_table_privilege(c.oid, 'INSERT') \
                  AND has_table_privilege(c.oid, 'UPDATE') \
                  AND has_table_privilege(c.oid, 'DELETE')) \
          END \
    ORDER BY 1";

/// What the server logs at startup when [`UNUSABLE_RELATIONS_SQL`] finds
/// something. `None` when `relations` is empty.
pub fn unusable_relations_warning(relations: &[String]) -> Option<String> {
    if relations.is_empty() {
        return None;
    }
    let names: Vec<String> = relations.iter().map(|r| format!("kosha.{r}")).collect();
    Some(format!(
        "WARNING: the database role this server connects as cannot read and write {}. \
         Requests that touch {} will fail with \"permission denied\" until a database admin \
         re-runs crates/kosha-control/migrations/002_grant_kosha_role.sql on this database \
         (`make db-migrate` does; it is safe to re-run). See \"Upgrading\" in the README.",
        names.join(", "),
        if names.len() == 1 { "it" } else { "them" },
    ))
}

/// Report, without failing the boot, relations of schema `kosha` the server's
/// role cannot use. A pod that refused to start here would turn a partly
/// working instance into an outage on upgrade.
async fn warn_about_unusable_relations(pool: &sqlx::PgPool) {
    match sqlx::query_scalar::<_, String>(UNUSABLE_RELATIONS_SQL)
        .fetch_all(pool)
        .await
    {
        Ok(relations) => {
            if let Some(warning) = unusable_relations_warning(&relations) {
                eprintln!("{warning}");
            }
        }
        Err(e) => eprintln!("could not check the privileges on schema kosha: {e}"),
    }
}

/// Expire a namespace's writer lease and raise its token, holder cleared:
/// the holder's renewal and every CAS under its token now fail, and the
/// next holder takes the lease over at once, above that token.
pub(crate) const REVOKE_WRITER_LEASE: &str = "UPDATE kosha.writer_leases \
     SET token = token + 1, holder = '', holder_address = NULL, expires_at = now() \
     WHERE namespace_id = $1";

/// Remove a namespace's manifest and registry rows inside `tx` and raise its
/// retired version (see [`ControlStore::delete_namespace`]). The caller
/// commits. `NamespaceNotFound` when there is no such namespace; the caller
/// then drops `tx`, which rolls back.
async fn delete_namespace_rows(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: &NamespaceId,
    retire_at_least: u64,
) -> Result<(Manifest, u64), KoshaError> {
    let id_str = id.0.clone();
    let io_error = control_plane_error;
    // Revoke the writer lease: a writer on another pod holding it fails
    // its next renewal and learns of the delete then, instead of
    // acknowledging writes into the deleted incarnation until its next
    // publication (see `kosha_core::ControlStore::delete_namespace`).
    // Before the manifest row, the order a fenced CAS locks them in.
    sqlx::query(REVOKE_WRITER_LEASE)
        .bind(&id_str)
        .execute(&mut **tx)
        .await
        .map_err(io_error)?;
    // Lock the manifest row first so a concurrent CAS either lands
    // before the delete (and its segments are reclaimed with the
    // rest) or finds no row afterwards.
    let row: Option<(i64, String)> = sqlx::query_as(
        "SELECT version, segments_json FROM kosha.manifests \
         WHERE namespace_id = $1 FOR UPDATE",
    )
    .bind(&id_str)
    .fetch_optional(&mut **tx)
    .await
    .map_err(io_error)?;
    sqlx::query("DELETE FROM kosha.manifests WHERE namespace_id = $1")
        .bind(&id_str)
        .execute(&mut **tx)
        .await
        .map_err(io_error)?;
    let deleted = sqlx::query("DELETE FROM kosha.namespaces WHERE id = $1")
        .bind(&id_str)
        .execute(&mut **tx)
        .await
        .map_err(io_error)?;
    if deleted.rows_affected() == 0 {
        return Err(KoshaError::NamespaceNotFound(id.clone()));
    }
    if let Some((tenant, ns)) = id_str.split_once('/') {
        let _ =
            sqlx::query("DELETE FROM kosha.namespace_aliases WHERE tenant = $1 AND namespace = $2")
                .bind(tenant)
                .bind(ns)
                .execute(&mut **tx)
                .await;
    }
    let manifest = match row {
        Some((version, json)) => decode_manifest(version as u64, &json)
            .ok_or_else(|| KoshaError::NotFound(format!("undecodable manifest for {id_str}")))?,
        None => empty_manifest(0),
    };
    let floor = manifest.version.max(retire_at_least) as i64;
    let (retired,): (i64,) = sqlx::query_as(
        "INSERT INTO kosha.retired_namespaces AS r (id, last_version) VALUES ($1, $2) \
         ON CONFLICT (id) DO UPDATE SET \
         last_version = GREATEST(r.last_version, EXCLUDED.last_version), \
         retired_at = NOW() \
         RETURNING last_version",
    )
    .bind(&id_str)
    .bind(floor)
    .fetch_one(&mut **tx)
    .await
    .map_err(io_error)?;
    Ok((manifest, retired as u64))
}

impl PgStore {
    /// Create a new Postgres-backed store on the process's shared pool for
    /// `database_url` (see `pg_pool`).
    ///
    /// Runs the schema migration on construction. Fails, as before the pool
    /// was shared, when no connection can be opened.
    pub fn new(database_url: &str) -> Result<Self, String> {
        Self::open(database_url).map_err(|e| match e {
            OpenError::Connect(e) => format!("failed to connect to postgres: {e}"),
            OpenError::Other(e) => e,
        })
    }

    fn open(database_url: &str) -> Result<Self, OpenError> {
        let pg = crate::pg_pool::shared(database_url).map_err(OpenError::Other)?;
        let pool = &pg.pool;
        // The pool opens connections on first use: open one now, so a
        // store that cannot connect fails here. It is back in the pool for
        // the migrations.
        pg.rt
            .block_on(crate::pg_pool::open(pool, 1))
            .map_err(OpenError::Connect)?;

        // Run migrations inline (no external migrator dependency), serialized
        // across processes by an advisory lock (#330), and once per process
        // and database by `migrated`: a pod builds several stores, and
        // stores built at once wait here instead of each holding a
        // connection of the shared pool while waiting for that lock. A
        // failed attempt leaves it unset, so the next store tries again.
        {
            let mut migrated = pg.migrated.lock().unwrap_or_else(|e| e.into_inner());
            if !*migrated {
                pg.rt
                    .block_on(run_migrations(pool))
                    .map_err(OpenError::Other)?;
                *migrated = true;
            }
        }
        // The migrations cannot fix ownership (002 is the admin's); say so
        // now if a table is out of this role's reach.
        // A pod builds several stores on one database: once is enough.
        static CHECKED: std::sync::Once = std::sync::Once::new();
        CHECKED.call_once(|| pg.rt.block_on(warn_about_unusable_relations(pool)));

        Ok(Self { pg })
    }

    /// The tables and sequences of schema `kosha` this store's role cannot
    /// fully use (see [`UNUSABLE_RELATIONS_SQL`]). Empty on a healthy
    /// instance.
    pub fn unusable_relations(&self) -> Result<Vec<String>, String> {
        self.pg
            .rt
            .block_on(
                sqlx::query_scalar::<_, String>(UNUSABLE_RELATIONS_SQL).fetch_all(&self.pg.pool),
            )
            .map_err(|e| format!("privilege check failed: {e}"))
    }

    /// Bounded attempts for the initial connect, mirroring
    /// `s3_storage::FETCH_MAX_ATTEMPTS`'s reasoning: a pod's very first
    /// connect frequently races pod-startup conditions that resolve within
    /// seconds (CNI not yet routable, Postgres briefly out of free
    /// connections during a rolling restart, DNS not yet warm) — a single
    /// attempt turns any of those into a permanent, silent failure (see
    /// `connect_with_retry`'s doc comment for the incident this fixes).
    const CONNECT_MAX_ATTEMPTS: u32 = 5;

    /// The backoff delay before each retry (not the initial attempt) — a
    /// plain `Vec` rather than inlined into `connect_with_retry`'s loop so
    /// the schedule itself has a direct, network-free unit test. Starts at
    /// 500ms, doubles, capped at 5s so a raised `CONNECT_MAX_ATTEMPTS`
    /// later can't silently balloon total startup wait.
    fn connect_retry_backoff_schedule() -> Vec<Duration> {
        let mut delay = Duration::from_millis(500);
        let cap = Duration::from_secs(5);
        let mut schedule = Vec::new();
        for _ in 1..Self::CONNECT_MAX_ATTEMPTS {
            schedule.push(delay);
            delay = (delay * 2).min(cap);
        }
        schedule
    }

    /// `new`, retried with backoff before giving up.
    ///
    /// Fixes a real incident: a single failed connect attempt at boot
    /// (`pool timed out while waiting for an open connection`, most likely
    /// pod-startup network-readiness timing, not Postgres actually being
    /// down) used to be indistinguishable from "Postgres doesn't exist" —
    /// the caller fell back to an empty in-memory control plane
    /// permanently for that pod's lifetime, with `/healthz`/`/readyz`
    /// still reporting healthy, so Kubernetes kept routing real traffic to
    /// a pod that silently had zero namespaces. `CONNECT_MAX_ATTEMPTS`
    /// attempts with the schedule above (~500ms+1s+2s+4s ≈ 7.5s of backoff,
    /// plus each attempt's own `acquire_timeout`) absorbs exactly that
    /// class of transient blip before the caller has to decide what to do
    /// about a *genuinely* unreachable Postgres (see
    /// `main.rs`'s control-plane init, which now treats that as fatal
    /// rather than silently degrading).
    ///
    /// A Postgres that answers but has no free connection slot (every slot
    /// taken, a `CONNECTION LIMIT` reached, starting up, or a read-only
    /// endpoint mid-failover) is not counted against those attempts: it is
    /// waited for, with backoff capped at 5 s, until
    /// `KOSHA_POSTGRES_BUSY_WAIT_SECS` after this process first waited
    /// (`pg_pool::busy_deadline`). The caller has not bound its listener
    /// yet, so the pod stays not ready meanwhile, and it starts within
    /// seconds of a slot freeing instead of after its restart back-off.
    pub fn connect_with_retry(database_url: &str) -> Result<Self, String> {
        Self::connect_patiently(database_url, Self::CONNECT_MAX_ATTEMPTS)
    }

    /// `new`, waiting while Postgres is busy as [`Self::connect_with_retry`]
    /// does, but making one attempt when it is down. For a first connection
    /// whose failure the caller tolerates (the API-key load at startup).
    pub fn connect_waiting_for_slots(database_url: &str) -> Result<Self, String> {
        Self::connect_patiently(database_url, 1)
    }

    fn connect_patiently(database_url: &str, attempts: u32) -> Result<Self, String> {
        let mut backoffs = Self::connect_retry_backoff_schedule()
            .into_iter()
            .take(attempts.saturating_sub(1) as usize);
        let mut busy_delay = Duration::from_millis(500);
        let mut failures = 0u32;
        loop {
            let (error, busy) = match Self::open(database_url) {
                Ok(store) => return Ok(store),
                Err(OpenError::Other(e)) => (e, None),
                Err(OpenError::Connect(e)) => {
                    let busy = match &e {
                        // The pool retries refused connections and full
                        // servers alike until it times out; ask directly.
                        sqlx::Error::PoolTimedOut => Self::busy_reason(database_url),
                        _ => None,
                    };
                    (format!("failed to connect to postgres: {e}"), busy)
                }
            };
            if let Some(reason) = busy {
                let deadline = crate::pg_pool::busy_deadline()?;
                let left = deadline.saturating_duration_since(std::time::Instant::now());
                if left.is_zero() {
                    return Err(format!(
                        "{error} (Postgres is reachable but has no connection for this \
                         process: {reason}; stopped waiting after {}s)",
                        crate::pg_pool::BUSY_WAIT_ENV
                    ));
                }
                let delay = busy_delay.min(left);
                eprintln!(
                    "WARN: postgres is reachable but has no connection for this process \
                     ({reason}); not ready, retrying in {delay:?} for up to {left:.0?} more \
                     ({}): {error}",
                    crate::pg_pool::BUSY_WAIT_ENV
                );
                std::thread::sleep(delay);
                busy_delay = (busy_delay * 2).min(Duration::from_secs(5));
                continue;
            }
            failures += 1;
            let Some(delay) = backoffs.next() else {
                return Err(error);
            };
            eprintln!(
                "WARN: postgres connect failed (attempt {failures}/{attempts}): {error}; \
                 retrying in {delay:?}"
            );
            std::thread::sleep(delay);
        }
    }

    /// Why the pool timed out, when the reason is one that waiting cures
    /// (`pg_pool::diagnose`); `None` when Postgres is down.
    fn busy_reason(database_url: &str) -> Option<String> {
        let pg = crate::pg_pool::shared(database_url).ok()?;
        match crate::pg_pool::diagnose(database_url, &pg.rt) {
            crate::pg_pool::Unavailable::Busy(reason) => Some(reason),
            crate::pg_pool::Unavailable::Down(_) => None,
        }
    }

    /// Delete every API key of a tenant, revoked ones included (tenant
    /// deletion, #347). Returns how many rows went.
    pub fn delete_api_keys(&self, tenant_id: &str) -> Result<u64, KoshaError> {
        self.pg.rt.block_on(async {
            sqlx::query("DELETE FROM kosha.api_keys WHERE tenant_id = $1")
                .bind(tenant_id)
                .execute(&self.pg.pool)
                .await
                .map(|done| done.rows_affected())
                .map_err(control_plane_error)
        })
    }
}

impl ControlStore for PgStore {
    fn check_writable(&self) -> Result<(), KoshaError> {
        self.pg
            .rt
            .block_on(crate::writer_lease::check_writable(&self.pg.pool))
    }

    fn create_namespace(&mut self, id: NamespaceId) -> Result<(), KoshaError> {
        let id_str = id.0.clone();
        self.pg.rt.block_on(async {
            let io_error = control_plane_error;
            let mut tx = self.pg.pool.begin().await.map_err(io_error)?;
            let inserted =
                sqlx::query("INSERT INTO kosha.namespaces (id) VALUES ($1) ON CONFLICT DO NOTHING")
                    .bind(&id_str)
                    .execute(&mut *tx)
                    .await
                    .map_err(io_error)?;
            if inserted.rows_affected() == 0 {
                return Err(KoshaError::NamespaceExists(NamespaceId(id_str)));
            }
            sqlx::query(INSERT_INITIAL_MANIFEST)
                .bind(&id_str)
                .execute(&mut *tx)
                .await
                .map_err(io_error)?;
            tx.commit().await.map_err(io_error)?;
            Ok(())
        })
    }

    fn ensure_namespace(&mut self, id: NamespaceId) {
        if let Err(error) = self.try_ensure_namespace(id.clone()) {
            eprintln!(
                "WARN: registering namespace {} in the control store failed: {error}",
                id.0
            );
        }
    }

    fn try_ensure_namespace(&mut self, id: NamespaceId) -> Result<bool, KoshaError> {
        let id_str = id.0;
        self.pg.rt.block_on(async {
            let inserted =
                sqlx::query("INSERT INTO kosha.namespaces (id) VALUES ($1) ON CONFLICT DO NOTHING")
                    .bind(&id_str)
                    .execute(&self.pg.pool)
                    .await
                    .map_err(control_plane_error)?;
            sqlx::query(INSERT_INITIAL_MANIFEST)
                .bind(&id_str)
                .execute(&self.pg.pool)
                .await
                .map_err(control_plane_error)?;
            Ok(inserted.rows_affected() > 0)
        })
    }

    fn has_namespace(&self, id: &NamespaceId) -> bool {
        let id_str = id.0.clone();
        self.pg.rt.block_on(async {
            let row: Option<(i64,)> =
                sqlx::query_as("SELECT COUNT(*) FROM kosha.namespaces WHERE id = $1")
                    .bind(&id_str)
                    .fetch_optional(&self.pg.pool)
                    .await
                    .unwrap_or(None);

            matches!(row, Some((count,)) if count > 0)
        })
    }

    fn manifest(&self, _id: &NamespaceId) -> Option<&Manifest> {
        // Cannot return a borrowed reference from a database query — use
        // `manifest_cloned()` below, which is the read path callers take.
        None
    }

    fn manifest_mut(&mut self, _id: &NamespaceId) -> Option<&mut Manifest> {
        // Same limitation as `manifest()` above.
        None
    }

    /// One integer off the primary key, not the `segments_json` text.
    /// Query errors surface as `KoshaError::ControlPlane`, never as a
    /// missing namespace (#232).
    fn manifest_version(&self, id: &NamespaceId) -> Result<Option<u64>, KoshaError> {
        let id_str = id.0.clone();
        self.pg.rt.block_on(async {
            let row: Option<(i64,)> = retry_manifest_read(|| {
                sqlx::query_as("SELECT version FROM kosha.manifests WHERE namespace_id = $1")
                    .bind(&id_str)
                    .fetch_optional(&self.pg.pool)
            })
            .await?;
            Ok(row.map(|(version,)| version as u64))
        })
    }

    fn retired_version(&self, id: &NamespaceId) -> Result<Option<u64>, KoshaError> {
        let id_str = id.0.clone();
        self.pg.rt.block_on(async {
            let row: Option<(i64,)> = retry_manifest_read(|| {
                sqlx::query_as("SELECT last_version FROM kosha.retired_namespaces WHERE id = $1")
                    .bind(&id_str)
                    .fetch_optional(&self.pg.pool)
            })
            .await?;
            Ok(row.map(|(version,)| version as u64))
        })
    }

    /// The query replicas' refresher poll: one small query for every
    /// namespace, independent of how many namespaces the pod serves.
    fn manifest_versions(&self) -> Result<Vec<(NamespaceId, u64)>, KoshaError> {
        self.pg.rt.block_on(async {
            let rows: Vec<(String, i64)> = retry_manifest_read(|| {
                sqlx::query_as("SELECT namespace_id, version FROM kosha.manifests")
                    .fetch_all(&self.pg.pool)
            })
            .await?;
            Ok(rows
                .into_iter()
                .map(|(id, version)| (NamespaceId(id), version as u64))
                .collect())
        })
    }

    fn manifest_cloned(&self, id: &NamespaceId) -> Option<Manifest> {
        self.try_manifest_cloned(id).ok().flatten()
    }

    fn try_manifest_cloned(&self, id: &NamespaceId) -> Result<Option<Manifest>, KoshaError> {
        let id_str = id.0.clone();
        self.pg.rt.block_on(async {
            let row: Option<(i64, String)> = retry_manifest_read(|| {
                sqlx::query_as(
                    "SELECT version, segments_json FROM kosha.manifests WHERE namespace_id = $1",
                )
                .bind(&id_str)
                .fetch_optional(&self.pg.pool)
            })
            .await?;

            let Some((version, segments_json)) = row else {
                return Ok(None);
            };
            decode_manifest(version as u64, &segments_json)
                .map(Some)
                .ok_or_else(|| {
                    KoshaError::ControlPlane(format!(
                        "manifest row for '{id_str}' (version {version}) is not decodable"
                    ))
                })
        })
    }

    fn save_manifest(&mut self, id: &NamespaceId, manifest: &Manifest) -> Result<(), KoshaError> {
        let id_str = id.0.clone();
        let version = manifest.version as i64;
        let segments_json = serde_json::to_string(&manifest)?;

        self.pg.rt.block_on(async {
            // kosha.manifests has a FK to kosha.namespaces — ensure the
            // namespace row exists first.
            sqlx::query("INSERT INTO kosha.namespaces (id) VALUES ($1) ON CONFLICT DO NOTHING")
                .bind(&id_str)
                .execute(&self.pg.pool)
                .await
                .map_err(control_plane_error)?;

            sqlx::query(
                "INSERT INTO kosha.manifests (namespace_id, version, segments_json) \
                 VALUES ($1, $2, $3) \
                 ON CONFLICT (namespace_id) DO UPDATE \
                 SET version = $2, segments_json = $3, updated_at = NOW()",
            )
            .bind(&id_str)
            .bind(version)
            .bind(&segments_json)
            .execute(&self.pg.pool)
            .await
            .map_err(control_plane_error)?;

            Ok(())
        })
    }

    /// Both rows go in one transaction (the manifest row first: it holds
    /// the foreign key), so a reader never sees a manifest without its
    /// namespace or the reverse.
    fn remove_namespace(&mut self, id: &NamespaceId) -> Result<Option<Manifest>, KoshaError> {
        let id_str = id.0.clone();
        self.pg.rt.block_on(async {
            let mut tx = self.pg.pool.begin().await.map_err(control_plane_error)?;
            let row: Option<(i64, String)> = sqlx::query_as(
                "DELETE FROM kosha.manifests WHERE namespace_id = $1 \
                 RETURNING version, segments_json",
            )
            .bind(&id_str)
            .fetch_optional(&mut *tx)
            .await
            .map_err(control_plane_error)?;
            let deleted = sqlx::query("DELETE FROM kosha.namespaces WHERE id = $1")
                .bind(&id_str)
                .execute(&mut *tx)
                .await
                .map_err(control_plane_error)?;
            tx.commit().await.map_err(control_plane_error)?;
            if deleted.rows_affected() == 0 && row.is_none() {
                return Ok(None);
            }
            Ok(Some(
                row.and_then(|(version, json)| decode_manifest(version as u64, &json))
                    .unwrap_or_else(|| decode_manifest(0, "[]").expect("empty manifest")),
            ))
        })
    }

    fn compare_and_swap_manifest(
        &mut self,
        id: &NamespaceId,
        expected_version: u64,
        new_manifest: Manifest,
    ) -> Result<(), KoshaError> {
        self.compare_and_swap_manifest_fenced(id, expected_version, new_manifest, None)
    }

    fn acquire_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        ttl: Duration,
    ) -> Result<Option<u64>, KoshaError> {
        self.pg
            .rt
            .block_on(crate::writer_lease::acquire(&self.pg.pool, id, holder, ttl))
    }

    fn acquire_writer_lease_with_address(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        holder_address: Option<&str>,
        ttl: Duration,
    ) -> Result<Option<u64>, KoshaError> {
        self.pg
            .rt
            .block_on(crate::writer_lease::acquire_with_address(
                &self.pg.pool,
                id,
                holder,
                holder_address,
                ttl,
            ))
    }

    fn writer_lease_info(
        &self,
        id: &NamespaceId,
    ) -> Result<Option<kosha_core::WriterLeaseInfo>, KoshaError> {
        self.pg
            .rt
            .block_on(crate::writer_lease::lease_info(&self.pg.pool, id))
    }

    fn heartbeat_ingest_member(
        &mut self,
        member: &kosha_core::IngestMember,
        ttl: Duration,
    ) -> Result<(), KoshaError> {
        self.pg.rt.block_on(crate::writer_lease::heartbeat_member(
            &self.pg.pool,
            member,
            ttl,
        ))
    }

    fn list_live_ingest_members(&self) -> Result<Vec<kosha_core::IngestMember>, KoshaError> {
        self.pg
            .rt
            .block_on(crate::writer_lease::list_live_members(&self.pg.pool))
    }

    fn remove_ingest_member(&mut self, member_id: &str) -> Result<(), KoshaError> {
        self.pg
            .rt
            .block_on(crate::writer_lease::remove_member(&self.pg.pool, member_id))
    }

    fn heartbeat_pinned_member(
        &mut self,
        member: &kosha_core::PinnedMember,
        ttl: Duration,
    ) -> Result<(), KoshaError> {
        let ttl_secs = ttl.as_secs_f64();
        self.pg
            .rt
            .block_on(
                sqlx::query(
                    "INSERT INTO kosha.pinned_members \
                     (member_id, address, capacity_bytes, used_bytes, expires_at, updated_at) \
                     VALUES ($1, $2, $3, $4, NOW() + make_interval(secs => $5), NOW()) \
                     ON CONFLICT (member_id) DO UPDATE SET \
                         address = EXCLUDED.address, \
                         capacity_bytes = EXCLUDED.capacity_bytes, \
                         used_bytes = EXCLUDED.used_bytes, \
                         expires_at = EXCLUDED.expires_at, \
                         updated_at = NOW()",
                )
                .bind(&member.member_id)
                .bind(&member.address)
                .bind(member.capacity_bytes.min(i64::MAX as u64) as i64)
                .bind(member.used_bytes.min(i64::MAX as u64) as i64)
                .bind(ttl_secs)
                .execute(&self.pg.pool),
            )
            .map_err(|e| KoshaError::ControlPlane(format!("heartbeat_pinned_member: {e}")))?;
        Ok(())
    }

    fn list_live_pinned_members(&self) -> Result<Vec<kosha_core::PinnedMember>, KoshaError> {
        let rows: Vec<(String, String, i64, i64)> = self
            .pg
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT member_id, address, capacity_bytes, used_bytes \
                     FROM kosha.pinned_members \
                     WHERE expires_at > NOW() \
                     ORDER BY member_id ASC",
                )
                .fetch_all(&self.pg.pool),
            )
            .map_err(|e| KoshaError::ControlPlane(format!("list_live_pinned_members: {e}")))?;
        Ok(rows
            .into_iter()
            .map(
                |(member_id, address, capacity_bytes, used_bytes)| kosha_core::PinnedMember {
                    member_id,
                    address,
                    capacity_bytes: capacity_bytes.max(0) as u64,
                    used_bytes: used_bytes.max(0) as u64,
                },
            )
            .collect())
    }

    fn remove_pinned_member(&mut self, member_id: &str) -> Result<(), KoshaError> {
        self.pg
            .rt
            .block_on(async {
                sqlx::query("DELETE FROM kosha.pinned_replica_state WHERE member_id = $1")
                    .bind(member_id)
                    .execute(&self.pg.pool)
                    .await?;
                sqlx::query("DELETE FROM kosha.pinned_members WHERE member_id = $1")
                    .bind(member_id)
                    .execute(&self.pg.pool)
                    .await?;
                Ok::<(), sqlx::Error>(())
            })
            .map_err(|e| KoshaError::ControlPlane(format!("remove_pinned_member: {e}")))?;
        Ok(())
    }

    fn upsert_pinned_replica_state(
        &mut self,
        state: &kosha_core::PinnedReplicaState,
    ) -> Result<(), KoshaError> {
        self.pg
            .rt
            .block_on(
                sqlx::query(
                    "INSERT INTO kosha.pinned_replica_state \
                     (namespace, member_id, ready, manifest_version, qps, updated_at) \
                     VALUES ($1, $2, $3, $4, $5, NOW()) \
                     ON CONFLICT (namespace, member_id) DO UPDATE SET \
                         ready = EXCLUDED.ready, \
                         manifest_version = EXCLUDED.manifest_version, \
                         qps = EXCLUDED.qps, \
                         updated_at = NOW()",
                )
                .bind(&state.namespace)
                .bind(&state.member_id)
                .bind(state.ready)
                .bind(state.manifest_version.min(i64::MAX as u64) as i64)
                .bind(state.qps)
                .execute(&self.pg.pool),
            )
            .map_err(|e| KoshaError::ControlPlane(format!("upsert_pinned_replica_state: {e}")))?;
        Ok(())
    }

    fn remove_pinned_replica_state(
        &mut self,
        namespace: &str,
        member_id: &str,
    ) -> Result<(), KoshaError> {
        self.pg
            .rt
            .block_on(
                sqlx::query(
                    "DELETE FROM kosha.pinned_replica_state \
                     WHERE namespace = $1 AND member_id = $2",
                )
                .bind(namespace)
                .bind(member_id)
                .execute(&self.pg.pool),
            )
            .map_err(|e| KoshaError::ControlPlane(format!("remove_pinned_replica_state: {e}")))?;
        Ok(())
    }

    fn list_pinned_replica_states(
        &self,
        namespace: &str,
    ) -> Result<Vec<kosha_core::PinnedReplicaState>, KoshaError> {
        let rows: Vec<(String, bool, i64, f64, i64)> = self
            .pg
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT member_id, ready, manifest_version, qps, \
                            (EXTRACT(EPOCH FROM updated_at) * 1000)::BIGINT \
                     FROM kosha.pinned_replica_state \
                     WHERE namespace = $1 \
                     ORDER BY member_id ASC",
                )
                .bind(namespace)
                .fetch_all(&self.pg.pool),
            )
            .map_err(|e| KoshaError::ControlPlane(format!("list_pinned_replica_states: {e}")))?;
        Ok(rows
            .into_iter()
            .map(|(member_id, ready, manifest_version, qps, updated_at_ms)| {
                kosha_core::PinnedReplicaState {
                    namespace: namespace.to_string(),
                    member_id,
                    ready,
                    manifest_version: manifest_version.max(0) as u64,
                    qps,
                    updated_at_ms: updated_at_ms.max(0) as u64,
                }
            })
            .collect())
    }

    fn renew_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
        ttl: Duration,
    ) -> Result<bool, KoshaError> {
        self.pg.rt.block_on(crate::writer_lease::renew(
            &self.pg.pool,
            id,
            holder,
            token,
            ttl,
        ))
    }

    fn release_writer_lease(
        &mut self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
    ) -> Result<(), KoshaError> {
        self.pg.rt.block_on(crate::writer_lease::release(
            &self.pg.pool,
            id,
            holder,
            token,
        ))
    }

    /// The plain CAS plus, with a token, the fencing check in the same
    /// transaction, before the `UPDATE` (see `writer_lease::fencing_conflict`).
    fn compare_and_swap_manifest_fenced(
        &mut self,
        id: &NamespaceId,
        expected_version: u64,
        new_manifest: Manifest,
        token: Option<u64>,
    ) -> Result<(), KoshaError> {
        let id_str = id.0.clone();
        let segments_json = serde_json::to_string(&new_manifest)?;

        self.pg.rt.block_on(retry_pg(|| async {
            let mut tx = self.pg.pool.begin().await?;
            if let Some(token) = token {
                if let Some(conflict) = crate::writer_lease::fencing_conflict(&mut tx, id, token).await? {
                    return Ok(Err(conflict));
                }
            }
            // Bootstrap is transactional and never replaces an existing row.
            // A missing namespace is bootstrapped by a writer that knows
            // nothing (expected 0) or one that knows the version a deleted
            // and re-created namespace starts at (see `delete_namespace`).
            let retired: Option<(i64,)> =
                sqlx::query_as("SELECT last_version FROM kosha.retired_namespaces WHERE id = $1")
                    .bind(&id_str).fetch_optional(&mut *tx).await?;
            let initial = kosha_core::initial_manifest_version(retired.map(|(v,)| v as u64));
            let bootstrap = expected_version == 0 || expected_version == initial;
            if bootstrap {
                sqlx::query("INSERT INTO kosha.namespaces (id) VALUES ($1) ON CONFLICT DO NOTHING")
                    .bind(&id_str).execute(&mut *tx).await?;
                sqlx::query(INSERT_INITIAL_MANIFEST)
                    .bind(&id_str).execute(&mut *tx).await?;
            }
            let result = sqlx::query(
                "UPDATE kosha.manifests SET version = $1, segments_json = $2, updated_at = NOW() \
                 WHERE namespace_id = $3 AND version = $4 AND version < $1"
            ).bind(new_manifest.version as i64).bind(&segments_json).bind(&id_str)
                .bind(expected_version as i64).execute(&mut *tx).await?;
            if result.rows_affected() == 0 {
                // A retry after a lost reply succeeds only for the exact
                // snapshot already committed. Equal version alone is unsafe.
                let row: Option<(i64, String)> = sqlx::query_as(
                    "SELECT version, segments_json FROM kosha.manifests WHERE namespace_id = $1 FOR UPDATE"
                ).bind(&id_str).fetch_optional(&mut *tx).await?;
                let same = row.as_ref().and_then(|(version, json)| decode_manifest(*version as u64, json))
                    .is_some_and(|current| current.same_contents(&new_manifest));
                if !same {
                    // Keep a bootstrap row: a writer with no version (0)
                    // that met a retired namespace rebases onto the empty
                    // manifest at its initial version, which must exist.
                    if bootstrap && row.is_some() {
                        if let Err(error) = tx.commit().await {
                            return Ok(Err(control_plane_error(error)));
                        }
                    }
                    return Ok(Err(KoshaError::ManifestConflict {
                        namespace: id.clone(), expected: expected_version,
                        actual: row.map(|(version, _)| version as u64),
                    }));
                }
            }
            // A lost COMMIT reply is ambiguous. Do not replay it here:
            // a subsequent publication might already have superseded it.
            Ok(tx.commit().await.map_err(control_plane_error))
        }))
        .map_err(|error| KoshaError::ManifestCommitNotAttempted(error.to_string()))?
    }

    fn compare_and_swap_manifests_batch(
        &mut self,
        ops: Vec<kosha_core::ManifestCasOp>,
    ) -> Result<(), KoshaError> {
        if ops.is_empty() {
            return Ok(());
        }
        // Sort deterministically by namespace_id before taking row locks to
        // prevent deadlocks between concurrent multi-row transactions.
        let mut prepared: Vec<(kosha_core::ManifestCasOp, String)> = Vec::with_capacity(ops.len());
        let mut seen = std::collections::HashSet::with_capacity(ops.len());
        for op in ops {
            if !seen.insert(op.namespace.clone()) {
                return Err(KoshaError::InvalidQuery(format!(
                    "duplicate namespace '{}' in batch manifest CAS",
                    op.namespace.0
                )));
            }
            let json = serde_json::to_string(&op.new_manifest)?;
            prepared.push((op, json));
        }
        prepared.sort_by(|(a, _), (b, _)| a.namespace.0.cmp(&b.namespace.0));

        self.pg
            .rt
            .block_on(retry_pg(|| async {
                let mut tx = self.pg.pool.begin().await?;
                for (op, segments_json) in &prepared {
                    let id_str = &op.namespace.0;
                    if let Some(token) = op.token {
                        if let Some(conflict) =
                            crate::writer_lease::fencing_conflict(&mut tx, &op.namespace, token)
                                .await?
                        {
                            return Ok(Err(conflict));
                        }
                    }
                    let retired: Option<(i64,)> = sqlx::query_as(
                        "SELECT last_version FROM kosha.retired_namespaces WHERE id = $1",
                    )
                    .bind(id_str)
                    .fetch_optional(&mut *tx)
                    .await?;
                    let initial =
                        kosha_core::initial_manifest_version(retired.map(|(v,)| v as u64));
                    if op.expected_version == 0 || op.expected_version == initial {
                        sqlx::query(
                            "INSERT INTO kosha.namespaces (id) VALUES ($1) ON CONFLICT DO NOTHING",
                        )
                        .bind(id_str)
                        .execute(&mut *tx)
                        .await?;
                        sqlx::query(INSERT_INITIAL_MANIFEST)
                            .bind(id_str)
                            .execute(&mut *tx)
                            .await?;
                    }
                    let result = sqlx::query(
                        "UPDATE kosha.manifests SET version = $1, segments_json = $2, updated_at = NOW() \
                         WHERE namespace_id = $3 AND version = $4 AND version < $1",
                    )
                    .bind(op.new_manifest.version as i64)
                    .bind(segments_json)
                    .bind(id_str)
                    .bind(op.expected_version as i64)
                    .execute(&mut *tx)
                    .await?;
                    if result.rows_affected() == 0 {
                        let row: Option<(i64, String)> = sqlx::query_as(
                            "SELECT version, segments_json FROM kosha.manifests WHERE namespace_id = $1 FOR UPDATE",
                        )
                        .bind(id_str)
                        .fetch_optional(&mut *tx)
                        .await?;
                        let same = row
                            .as_ref()
                            .and_then(|(version, json)| decode_manifest(*version as u64, json))
                            .is_some_and(|current| current.same_contents(&op.new_manifest));
                        if !same {
                            // Dropping `tx` without committing rolls back every row
                            // touched earlier in the batch.
                            return Ok(Err(KoshaError::ManifestConflict {
                                namespace: op.namespace.clone(),
                                expected: op.expected_version,
                                actual: row.map(|(version, _)| version as u64),
                            }));
                        }
                    }
                }
                Ok(tx.commit().await.map_err(control_plane_error))
            }))
            .map_err(|error| KoshaError::ManifestCommitNotAttempted(error.to_string()))?
    }

    fn delete_namespace(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
    ) -> Result<(Manifest, u64), KoshaError> {
        self.pg.rt.block_on(async {
            let io_error = control_plane_error;
            let mut tx = self.pg.pool.begin().await.map_err(io_error)?;
            let deleted = delete_namespace_rows(&mut tx, id, retire_at_least).await?;
            tx.commit().await.map_err(io_error)?;
            Ok(deleted)
        })
    }

    /// The namespace's rows and its pending deletion record in one
    /// transaction: a crash on either side of the commit leaves both or
    /// neither. Hydration leases on the namespace's segment files go too
    /// (they would only expire otherwise).
    fn delete_namespace_recorded(
        &mut self,
        id: &NamespaceId,
        retire_at_least: u64,
        deletion: &NewDeletion,
    ) -> Result<(Manifest, u64, DeletionRecord), KoshaError> {
        self.pg.rt.block_on(async {
            let mut tx = self.pg.pool.begin().await.map_err(control_plane_error)?;
            let (manifest, retired) = delete_namespace_rows(&mut tx, id, retire_at_least).await?;
            sqlx::query("DELETE FROM kosha.hydration_leases WHERE starts_with(segment_key, $1)")
                .bind(format!("{}/", id.0))
                .execute(&mut *tx)
                .await
                .map_err(control_plane_error)?;
            let record = crate::deletion::insert(&mut *tx, deletion, retired).await?;
            tx.commit().await.map_err(control_plane_error)?;
            Ok((manifest, retired, record))
        })
    }

    fn begin_deletion(
        &mut self,
        deletion: &NewDeletion,
        last_version: u64,
    ) -> Result<DeletionRecord, KoshaError> {
        self.pg.rt.block_on(crate::deletion::insert(
            &self.pg.pool,
            deletion,
            last_version,
        ))
    }

    fn record_deletion_attempt(
        &mut self,
        deletion_id: &str,
        objects_deleted: u64,
        error: Option<&str>,
    ) -> Result<DeletionRecord, KoshaError> {
        self.pg.rt.block_on(crate::deletion::record_attempt(
            &self.pg.pool,
            deletion_id,
            objects_deleted,
            error,
        ))
    }

    fn deletion(&self, deletion_id: &str) -> Result<Option<DeletionRecord>, KoshaError> {
        self.pg
            .rt
            .block_on(crate::deletion::get(&self.pg.pool, deletion_id))
    }

    fn deletions(&self, filter: &DeletionFilter) -> Result<Vec<DeletionRecord>, KoshaError> {
        self.pg
            .rt
            .block_on(crate::deletion::list(&self.pg.pool, filter))
    }

    fn deletions_after(
        &self,
        after: Option<&kosha_core::deletion::DeletionPosition>,
        limit: u32,
    ) -> Result<Vec<DeletionRecord>, KoshaError> {
        self.pg
            .rt
            .block_on(crate::deletion::list_after(&self.pg.pool, after, limit))
    }

    fn note_deletion_exports(&mut self, deletion_id: &str, count: u64) -> Result<(), KoshaError> {
        self.pg.rt.block_on(crate::deletion::note_exports(
            &self.pg.pool,
            deletion_id,
            count,
        ))
    }

    fn heartbeat_pod(
        &mut self,
        pod: &kosha_core::deletion::PodHeartbeat,
    ) -> Result<(), KoshaError> {
        self.pg
            .rt
            .block_on(crate::deletion::heartbeat(&self.pg.pool, pod))
    }

    fn acknowledge_deletion(&mut self, deletion_id: &str, pod_id: &str) -> Result<(), KoshaError> {
        self.pg.rt.block_on(crate::deletion::acknowledge(
            &self.pg.pool,
            deletion_id,
            pod_id,
        ))
    }

    fn deletion_ack_status(
        &self,
        deletion_id: &str,
        live_within_ms: u64,
    ) -> Result<kosha_core::deletion::AckStatus, KoshaError> {
        self.pg.rt.block_on(crate::deletion::ack_status(
            &self.pg.pool,
            deletion_id,
            live_within_ms,
        ))
    }

    fn finalize_deletion(
        &mut self,
        deletion_id: &str,
        live_within_ms: u64,
    ) -> Result<DeletionRecord, KoshaError> {
        self.pg.rt.block_on(crate::deletion::finalize(
            &self.pg.pool,
            deletion_id,
            live_within_ms,
        ))
    }

    fn create_export(
        &mut self,
        export: &kosha_core::export::NewExport,
    ) -> Result<kosha_core::export::ExportRecord, KoshaError> {
        self.pg
            .rt
            .block_on(crate::export::create(&self.pg.pool, export))
    }

    fn export(
        &self,
        export_id: &str,
    ) -> Result<Option<kosha_core::export::ExportRecord>, KoshaError> {
        self.pg
            .rt
            .block_on(crate::export::get(&self.pg.pool, export_id))
    }

    fn exports(
        &self,
        filter: &kosha_core::export::ExportFilter,
    ) -> Result<Vec<kosha_core::export::ExportRecord>, KoshaError> {
        self.pg
            .rt
            .block_on(crate::export::list(&self.pg.pool, filter))
    }

    fn update_export(
        &mut self,
        export_id: &str,
        update: &kosha_core::export::ExportUpdate,
    ) -> Result<Option<kosha_core::export::ExportRecord>, KoshaError> {
        self.pg
            .rt
            .block_on(crate::export::update(&self.pg.pool, export_id, update))
    }

    fn claim_export(
        &mut self,
        export_id: &str,
        holder: &str,
        stale_after_ms: u64,
    ) -> Result<Option<kosha_core::export::ExportRecord>, KoshaError> {
        self.pg.rt.block_on(crate::export::claim(
            &self.pg.pool,
            export_id,
            holder,
            stale_after_ms,
        ))
    }

    fn delete_exports(&mut self, export_ids: &[String]) -> Result<u64, KoshaError> {
        self.pg
            .rt
            .block_on(crate::export::delete(&self.pg.pool, export_ids))
    }

    fn list_namespaces(&self) -> Vec<NamespaceId> {
        self.pg.rt.block_on(async {
            let rows: Vec<(String,)> =
                sqlx::query_as("SELECT id FROM kosha.namespaces ORDER BY created_at DESC")
                    .fetch_all(&self.pg.pool)
                    .await
                    .unwrap_or_default();

            rows.into_iter().map(|(id,)| NamespaceId(id)).collect()
        })
    }

    fn namespace_count(&self) -> usize {
        self.pg.rt.block_on(async {
            let row: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM kosha.namespaces")
                .fetch_one(&self.pg.pool)
                .await
                .unwrap_or((0,));

            row.0 as usize
        })
    }

    fn list_aliases(
        &self,
        tenant: &str,
    ) -> Result<std::collections::BTreeMap<String, Vec<String>>, KoshaError> {
        self.pg.rt.block_on(async {
            let rows: Vec<(String, String)> = sqlx::query_as(
                "SELECT alias, namespace FROM kosha.namespace_aliases \
                 WHERE tenant = $1 ORDER BY alias, namespace",
            )
            .bind(tenant)
            .fetch_all(&self.pg.pool)
            .await
            .map_err(control_plane_error)?;
            let mut out: std::collections::BTreeMap<String, Vec<String>> =
                std::collections::BTreeMap::new();
            for (alias, ns) in rows {
                out.entry(alias).or_default().push(ns);
            }
            Ok(out)
        })
    }

    fn add_alias(&mut self, tenant: &str, alias: &str, namespace: &str) -> Result<(), KoshaError> {
        self.pg.rt.block_on(async {
            sqlx::query(
                "INSERT INTO kosha.namespace_aliases (tenant, alias, namespace) \
                 VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
            )
            .bind(tenant)
            .bind(alias)
            .bind(namespace)
            .execute(&self.pg.pool)
            .await
            .map_err(control_plane_error)?;
            Ok(())
        })
    }

    fn remove_alias(
        &mut self,
        tenant: &str,
        alias: &str,
        namespace: &str,
    ) -> Result<bool, KoshaError> {
        self.pg.rt.block_on(async {
            let res = sqlx::query(
                "DELETE FROM kosha.namespace_aliases \
                 WHERE tenant = $1 AND alias = $2 AND namespace = $3",
            )
            .bind(tenant)
            .bind(alias)
            .bind(namespace)
            .execute(&self.pg.pool)
            .await
            .map_err(control_plane_error)?;
            Ok(res.rows_affected() > 0)
        })
    }

    fn remove_aliases_for_namespace(
        &mut self,
        tenant: &str,
        namespace: &str,
    ) -> Result<(), KoshaError> {
        self.pg.rt.block_on(async {
            sqlx::query("DELETE FROM kosha.namespace_aliases WHERE tenant = $1 AND namespace = $2")
                .bind(tenant)
                .bind(namespace)
                .execute(&self.pg.pool)
                .await
                .map_err(control_plane_error)?;
            Ok(())
        })
    }

    fn put_synonym_set(
        &mut self,
        tenant: &str,
        name: &str,
        rules: Vec<String>,
    ) -> Result<kosha_core::SynonymSet, KoshaError> {
        kosha_core::synonyms::validate_synonym_set_name(name).map_err(KoshaError::InvalidQuery)?;
        let (normalized, rule_count) = kosha_core::synonyms::validate_and_normalize_rules(&rules)
            .map_err(KoshaError::InvalidQuery)?;
        let rules_json = serde_json::to_string(&normalized)
            .map_err(|e| KoshaError::ControlPlane(format!("serialize synonym rules: {e}")))?;
        let revision = kosha_core::synonyms::synonym_set_revision(&normalized);
        let updated_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        self.pg.rt.block_on(async {
            let mut tx = self.pg.pool.begin().await.map_err(control_plane_error)?;
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM kosha.synonym_sets WHERE tenant = $1 AND name = $2)",
            )
            .bind(tenant)
            .bind(name)
            .fetch_one(&mut *tx)
            .await
            .map_err(control_plane_error)?;
            if !exists {
                let count: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM kosha.synonym_sets WHERE tenant = $1")
                        .bind(tenant)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(control_plane_error)?;
                if count as usize >= kosha_core::MAX_SYNONYM_SETS_PER_TENANT {
                    return Err(KoshaError::InvalidQuery(format!(
                        "tenant has reached the maximum of {} synonym sets",
                        kosha_core::MAX_SYNONYM_SETS_PER_TENANT
                    )));
                }
            }
            sqlx::query(
                "INSERT INTO kosha.synonym_sets (tenant, name, rules_json, rule_count, revision, updated_at_ms) \
                 VALUES ($1, $2, $3, $4, $5, $6) \
                 ON CONFLICT (tenant, name) DO UPDATE SET \
                     rules_json = EXCLUDED.rules_json, \
                     rule_count = EXCLUDED.rule_count, \
                     revision = EXCLUDED.revision, \
                     updated_at_ms = EXCLUDED.updated_at_ms",
            )
            .bind(tenant)
            .bind(name)
            .bind(&rules_json)
            .bind(rule_count as i32)
            .bind(&revision)
            .bind(updated_at_ms)
            .execute(&mut *tx)
            .await
            .map_err(control_plane_error)?;
            tx.commit().await.map_err(control_plane_error)?;
            Ok(kosha_core::SynonymSet {
                name: name.to_string(),
                rules: normalized,
                rule_count,
                revision,
                updated_at_ms,
            })
        })
    }

    fn get_synonym_set(
        &self,
        tenant: &str,
        name: &str,
    ) -> Result<Option<kosha_core::SynonymSet>, KoshaError> {
        self.pg.rt.block_on(async {
            let row: Option<(String, String, i32, String, i64)> = sqlx::query_as(
                "SELECT name, rules_json, rule_count, revision, updated_at_ms \
                 FROM kosha.synonym_sets WHERE tenant = $1 AND name = $2",
            )
            .bind(tenant)
            .bind(name)
            .fetch_optional(&self.pg.pool)
            .await
            .map_err(control_plane_error)?;
            match row {
                Some((name, rules_json, rule_count, revision, updated_at_ms)) => {
                    let rules: Vec<String> = serde_json::from_str(&rules_json).map_err(|e| {
                        KoshaError::ControlPlane(format!("corrupt synonym rules for {name:?}: {e}"))
                    })?;
                    Ok(Some(kosha_core::SynonymSet {
                        name,
                        rules,
                        rule_count: rule_count.max(0) as usize,
                        revision,
                        updated_at_ms,
                    }))
                }
                None => Ok(None),
            }
        })
    }

    fn get_synonym_sets(
        &self,
        tenant: &str,
        names: &[String],
    ) -> Result<std::collections::BTreeMap<String, kosha_core::SynonymSet>, KoshaError> {
        if names.is_empty() {
            return Ok(std::collections::BTreeMap::new());
        }
        self.pg.rt.block_on(async {
            let rows: Vec<(String, String, i32, String, i64)> = sqlx::query_as(
                "SELECT name, rules_json, rule_count, revision, updated_at_ms \
                 FROM kosha.synonym_sets WHERE tenant = $1 AND name = ANY($2)",
            )
            .bind(tenant)
            .bind(names)
            .fetch_all(&self.pg.pool)
            .await
            .map_err(control_plane_error)?;
            let mut out = std::collections::BTreeMap::new();
            for (name, rules_json, rule_count, revision, updated_at_ms) in rows {
                let rules: Vec<String> = serde_json::from_str(&rules_json).map_err(|e| {
                    KoshaError::ControlPlane(format!("corrupt synonym rules for {name:?}: {e}"))
                })?;
                out.insert(
                    name.clone(),
                    kosha_core::SynonymSet {
                        name,
                        rules,
                        rule_count: rule_count.max(0) as usize,
                        revision,
                        updated_at_ms,
                    },
                );
            }
            Ok(out)
        })
    }

    fn list_synonym_sets(
        &self,
        tenant: &str,
        prefix: Option<&str>,
        after: Option<&str>,
        limit: usize,
    ) -> Result<(Vec<kosha_core::SynonymSetSummary>, bool), KoshaError> {
        let cap = limit.clamp(1, kosha_core::MAX_SYNONYM_LIST_LIMIT);
        let fetch_limit = (cap + 1) as i64;
        self.pg.rt.block_on(async {
            let rows: Vec<(String, i32, String, i64)> = sqlx::query_as(
                "SELECT name, rule_count, revision, updated_at_ms \
                 FROM kosha.synonym_sets \
                 WHERE tenant = $1 \
                   AND ($2::text IS NULL OR starts_with(name, $2)) \
                   AND ($3::text IS NULL OR name > $3) \
                 ORDER BY name ASC \
                 LIMIT $4",
            )
            .bind(tenant)
            .bind(prefix)
            .bind(after)
            .bind(fetch_limit)
            .fetch_all(&self.pg.pool)
            .await
            .map_err(control_plane_error)?;
            let has_more = rows.len() > cap;
            let page = rows
                .into_iter()
                .take(cap)
                .map(
                    |(name, rule_count, revision, updated_at_ms)| kosha_core::SynonymSetSummary {
                        name,
                        rule_count: rule_count.max(0) as usize,
                        revision,
                        updated_at_ms,
                    },
                )
                .collect();
            Ok((page, has_more))
        })
    }

    fn delete_synonym_set(&mut self, tenant: &str, name: &str) -> Result<bool, KoshaError> {
        self.pg.rt.block_on(async {
            let res = sqlx::query("DELETE FROM kosha.synonym_sets WHERE tenant = $1 AND name = $2")
                .bind(tenant)
                .bind(name)
                .execute(&self.pg.pool)
                .await
                .map_err(control_plane_error)?;
            Ok(res.rows_affected() > 0)
        })
    }

    fn delete_tenant_synonym_sets(&mut self, tenant: &str) -> Result<u64, KoshaError> {
        self.pg.rt.block_on(async {
            let res = sqlx::query("DELETE FROM kosha.synonym_sets WHERE tenant = $1")
                .bind(tenant)
                .execute(&self.pg.pool)
                .await
                .map_err(control_plane_error)?;
            Ok(res.rows_affected())
        })
    }
}

impl PgStore {
    /// Returns the operator-configured KMS key, if the tenant has one.
    pub fn tenant_kms_key_id(&self, tenant_id: &str) -> Result<Option<String>, KoshaError> {
        self.pg
            .rt
            .block_on(
                sqlx::query_scalar::<_, Option<String>>(
                    "SELECT kms_key_id FROM kosha.tenants WHERE tenant_id = $1",
                )
                .bind(tenant_id)
                .fetch_optional(&self.pg.pool),
            )
            .map(Option::flatten)
            .map_err(control_plane_error)
    }

    /// The pool and the runtime that owns it, for sibling modules that
    /// run their own transactions (`namespace_rename`).
    pub(crate) fn pool_and_runtime(&self) -> (&sqlx::PgPool, &tokio::runtime::Runtime) {
        (&self.pg.pool, &self.pg.rt)
    }
}

#[cfg(test)]
#[path = "postgres_boot_migration_tests.rs"]
mod boot_migration_tests;

#[cfg(test)]
mod retry_tests {
    use super::*;

    #[test]
    fn migration_lock_timeout_defaults_to_a_minute_and_zero_waits_forever() {
        assert_eq!(parse_migration_lock_timeout(None), Duration::from_secs(60));
        assert_eq!(
            parse_migration_lock_timeout(Some(" ")),
            Duration::from_secs(60)
        );
        assert_eq!(
            parse_migration_lock_timeout(Some("5")),
            Duration::from_secs(5)
        );
        assert_eq!(parse_migration_lock_timeout(Some("0")), Duration::ZERO);
        assert_eq!(
            parse_migration_lock_timeout(Some("soon")),
            Duration::from_secs(60)
        );
    }

    /// #854: a session that holds the migration lock and never ends (a
    /// connection of a pod on a lost node) used to stall every booting pod
    /// in `PgStore::new`, which waited for the lock without a bound. The
    /// migration now gives up after its lock timeout with an error that
    /// says what it waited for, and succeeds once the holder is gone.
    #[test]
    #[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
    fn migration_gives_up_on_a_lock_held_by_a_session_that_never_ends() {
        let url =
            std::env::var("KOSHA_TEST_DATABASE_URL").expect("set a dedicated test database URL");
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let pool = writer_pool_options()
                .max_connections(2)
                .connect(&url)
                .await
                .unwrap();
            // The stale session: holds the migration lock in an open
            // transaction.
            let mut stale = pool.begin().await.unwrap();
            sqlx::query("SELECT pg_advisory_xact_lock($1)")
                .bind(MIGRATION_LOCK_KEY)
                .execute(&mut *stale)
                .await
                .unwrap();

            let started = std::time::Instant::now();
            let (e, _) = migrate_once(&pool, Duration::from_millis(300))
                .await
                .expect_err("the lock is held");
            assert!(is_lock_timeout(&e), "{e}");
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "waited {:?}",
                started.elapsed()
            );

            stale.rollback().await.unwrap();
            migrate_once(&pool, Duration::from_millis(300))
                .await
                .map_err(|(e, which)| format!("{which}: {e}"))
                .unwrap();
        });
    }

    #[test]
    #[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
    fn pool_discards_a_connection_that_became_read_only() {
        let url =
            std::env::var("KOSHA_TEST_DATABASE_URL").expect("set a dedicated test database URL");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let pool = writer_pool_options()
                .max_connections(1)
                .connect(&url)
                .await
                .unwrap();
            let mut conn = pool.acquire().await.unwrap();
            let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            sqlx::query("SET default_transaction_read_only TO on")
                .execute(&mut *conn)
                .await
                .unwrap();
            drop(conn);

            let new_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_ne!(pid, new_pid);
        });
    }

    #[test]
    fn timeout_sqlstates_are_not_retried_as_transient() {
        // statement_timeout (57014), lock_timeout (55P03), and
        // idle_in_transaction_session_timeout (25P03) must surface immediately
        // instead of multiplying latency through retry_pg.
        for code in ["57014", "55P03", "25P03"] {
            assert!(!transient_pg_sqlstate(code), "{code}");
        }
        for code in ["08006", "57P01", "57P03", "25006", "40001", "40P01"] {
            assert!(transient_pg_sqlstate(code), "{code}");
        }
    }

    #[test]
    #[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
    fn pool_connections_enforce_statement_lock_and_idle_in_transaction_timeouts() {
        let url =
            std::env::var("KOSHA_TEST_DATABASE_URL").expect("set a dedicated test database URL");
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let timeouts = crate::pg_pool::PgSessionTimeouts {
                statement_timeout: Duration::from_millis(200),
                lock_timeout: Duration::from_millis(150),
                idle_in_transaction_session_timeout: Duration::from_millis(250),
            };
            let pool = writer_pool_options_with_timeouts(timeouts)
                .max_connections(2)
                .connect(&url)
                .await
                .unwrap();

            // 1. Settings are active on newly connected sessions.
            let (stmt, lock, idle): (String, String, String) = sqlx::query_as(
                "SELECT current_setting('statement_timeout'), \
                        current_setting('lock_timeout'), \
                        current_setting('idle_in_transaction_session_timeout')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(stmt, "200ms");
            assert_eq!(lock, "150ms");
            assert_eq!(idle, "250ms");

            // 2. statement_timeout cancels slow queries (SQLSTATE 57014).
            let started = std::time::Instant::now();
            let err = sqlx::query("SELECT pg_sleep(5)")
                .execute(&pool)
                .await
                .expect_err("pg_sleep(5) must hit statement_timeout");
            assert_eq!(
                err.as_database_error().and_then(|d| d.code()).as_deref(),
                Some("57014"),
                "expected query_canceled (57014), got: {err}"
            );
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "statement_timeout took {:?}",
                started.elapsed()
            );

            // 3. lock_timeout fails fast on lock contention (SQLSTATE 55P03).
            let holder_pool =
                writer_pool_options_with_timeouts(crate::pg_pool::PgSessionTimeouts {
                    statement_timeout: Duration::ZERO,
                    lock_timeout: Duration::ZERO,
                    idle_in_transaction_session_timeout: Duration::ZERO,
                })
                .max_connections(1)
                .connect(&url)
                .await
                .unwrap();
            let mut holder_tx = holder_pool.begin().await.unwrap();
            let lock_key: i64 = i64::from_be_bytes(*b"kosha_to");
            sqlx::query("SELECT pg_advisory_xact_lock($1)")
                .bind(lock_key)
                .execute(&mut *holder_tx)
                .await
                .unwrap();

            let started = std::time::Instant::now();
            let err = sqlx::query("SELECT pg_advisory_lock($1)")
                .bind(lock_key)
                .execute(&pool)
                .await
                .expect_err("advisory lock wait must hit lock_timeout");
            assert!(is_lock_timeout(&err), "expected 55P03, got: {err}");
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "lock_timeout took {:?}",
                started.elapsed()
            );
            holder_tx.rollback().await.unwrap();

            // 4. idle_in_transaction_session_timeout terminates abandoned
            // transactions and the pool recovers on the next query.
            let mut idle_tx = pool.begin().await.unwrap();
            let _: (i32,) = sqlx::query_as("SELECT 1")
                .fetch_one(&mut *idle_tx)
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(500)).await;
            let err = sqlx::query("SELECT 1")
                .execute(&mut *idle_tx)
                .await
                .expect_err("idle transaction must have been terminated by Postgres");
            if let Some(code) = err.as_database_error().and_then(|d| d.code()) {
                assert_eq!(code.as_ref(), "25P03", "unexpected db error: {err}");
            }
            drop(idle_tx);

            let (ok,): (i32,) = sqlx::query_as("SELECT 1").fetch_one(&pool).await.unwrap();
            assert_eq!(ok, 1);
        });
    }

    #[test]
    #[ignore = "requires a disposable KOSHA_TEST_DATABASE_URL"]
    fn migration_lock_timeout_is_not_preempted_by_shorter_statement_timeout() {
        let url =
            std::env::var("KOSHA_TEST_DATABASE_URL").expect("set a dedicated test database URL");
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // Session statement_timeout (100 ms) is shorter than the migration's
            // lock_timeout (400 ms); migrate_once must still fail with 55P03
            // after ~400 ms rather than 57014 after 100 ms.
            let pool = writer_pool_options_with_timeouts(crate::pg_pool::PgSessionTimeouts {
                statement_timeout: Duration::from_millis(100),
                lock_timeout: Duration::from_millis(50),
                idle_in_transaction_session_timeout: Duration::from_secs(30),
            })
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();

            let holder_pool =
                writer_pool_options_with_timeouts(crate::pg_pool::PgSessionTimeouts {
                    statement_timeout: Duration::ZERO,
                    lock_timeout: Duration::ZERO,
                    idle_in_transaction_session_timeout: Duration::ZERO,
                })
                .max_connections(1)
                .connect(&url)
                .await
                .unwrap();
            let mut stale = holder_pool.begin().await.unwrap();
            sqlx::query("SELECT pg_advisory_xact_lock($1)")
                .bind(MIGRATION_LOCK_KEY)
                .execute(&mut *stale)
                .await
                .unwrap();

            let started = std::time::Instant::now();
            let (e, _) = migrate_once(&pool, Duration::from_millis(400))
                .await
                .expect_err("the lock is held");
            assert!(is_lock_timeout(&e), "expected 55P03, got: {e}");
            assert!(
                started.elapsed() >= Duration::from_millis(350),
                "failed too early (preempted by statement_timeout?): {:?}",
                started.elapsed()
            );

            stale.rollback().await.unwrap();
            migrate_once(&pool, Duration::from_millis(400))
                .await
                .map_err(|(e, which)| format!("{which}: {e}"))
                .unwrap();

            // SET LOCAL inside migrate_once must not leak past the transaction.
            let (stmt, lock): (String, String) = sqlx::query_as(
                "SELECT current_setting('statement_timeout'), current_setting('lock_timeout')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(stmt, "100ms");
            assert_eq!(lock, "50ms");
        });
    }

    #[test]
    fn runtime_retry_recovers_only_from_transient_errors_and_is_bounded() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let mut attempts = 0;
        let transient = || sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into());
        let recovered = rt.block_on(retry_pg(|| {
            attempts += 1;
            std::future::ready(if attempts < 3 {
                Err(transient())
            } else {
                Ok(7)
            })
        }));
        assert_eq!(recovered.unwrap(), 7);
        assert_eq!(attempts, 3);

        attempts = 0;
        let offline = rt.block_on(retry_pg(|| {
            attempts += 1;
            std::future::ready(Err::<(), _>(transient()))
        }));
        assert!(matches!(offline, Err(sqlx::Error::Io(_))));
        assert_eq!(attempts, 3);

        attempts = 0;
        let permanent = rt.block_on(retry_pg(|| {
            attempts += 1;
            std::future::ready(Err::<(), _>(sqlx::Error::RowNotFound))
        }));
        assert!(matches!(permanent, Err(sqlx::Error::RowNotFound)));
        assert_eq!(attempts, 1);
    }

    #[test]
    fn connect_retry_backoff_schedule_doubles_from_500ms_capped_at_5s() {
        let schedule = PgStore::connect_retry_backoff_schedule();
        // CONNECT_MAX_ATTEMPTS attempts => CONNECT_MAX_ATTEMPTS - 1 backoff delays.
        assert_eq!(schedule.len(), (PgStore::CONNECT_MAX_ATTEMPTS - 1) as usize);
        assert_eq!(schedule[0], Duration::from_millis(500));
        assert_eq!(schedule[1], Duration::from_secs(1));
        assert_eq!(schedule[2], Duration::from_secs(2));
        assert_eq!(schedule[3], Duration::from_secs(4));
    }

    #[test]
    fn connect_retry_backoff_schedule_never_exceeds_the_5s_cap() {
        // Guards against a future CONNECT_MAX_ATTEMPTS bump silently
        // ballooning total startup wait — the cap must hold regardless of
        // how many attempts are configured.
        for delay in PgStore::connect_retry_backoff_schedule() {
            assert!(
                delay <= Duration::from_secs(5),
                "delay {delay:?} exceeds the 5s cap"
            );
        }
    }

    // `connect_with_retry` itself (the loop against a real/unreachable
    // Postgres) is intentionally not unit-tested here — no network access
    // in this test binary, and DNS-resolution failure timing for an
    // unreachable host isn't hermetic (varies by environment, can hang
    // without egress). Covered instead by the schedule tests above (the
    // retry *shape* is what regresses silently) plus live validation
    // against a real pool-timeout on staging.
}

#[cfg(test)]
mod manifest_encoding_tests {
    use super::*;
    #[test]
    fn legacy_and_durable_manifests_round_trip() {
        let legacy = decode_manifest(7, r#"[{"segment_id":"s","doc_count":2}]"#).unwrap();
        assert_eq!(legacy.segments.len(), 1);
        assert_eq!(legacy.wal_checkpoint, 0);
        assert!(legacy.tombstones.is_empty());
        let mut durable = legacy;
        durable.wal_checkpoint = 42;
        durable
            .tombstones
            .insert(SegmentId("s".into()), std::collections::HashSet::from([1]));
        let encoded = serde_json::to_string(&durable).unwrap();
        let decoded = decode_manifest(8, &encoded).unwrap();
        assert_eq!(decoded.version, 8);
        assert_eq!(decoded.wal_checkpoint, 42);
        assert_eq!(decoded.tombstones, durable.tombstones);
    }
}

#[cfg(test)]
mod error_class_tests {
    use super::*;

    /// A server error answer with SQLSTATE `code`.
    #[derive(Debug)]
    struct Sqlstate(&'static str);
    impl std::fmt::Display for Sqlstate {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "sqlstate {}", self.0)
        }
    }
    impl std::error::Error for Sqlstate {}
    impl sqlx::error::DatabaseError for Sqlstate {
        fn message(&self) -> &str {
            self.0
        }
        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(self.0.into())
        }
        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }
        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    fn database(code: &'static str) -> sqlx::Error {
        sqlx::Error::Database(Box::new(Sqlstate(code)))
    }

    /// An outage (no connection, a pool timeout, too many connections,
    /// starting up, a read-only endpoint) is the retryable `ControlPlane`;
    /// a missing row `NotFound`; a constraint or schema error permanent.
    #[test]
    fn postgres_errors_are_classified_once() {
        let transient = [
            sqlx::Error::PoolTimedOut,
            sqlx::Error::PoolClosed,
            sqlx::Error::Io(std::io::ErrorKind::ConnectionRefused.into()),
            sqlx::Error::Protocol(READ_ONLY_ENDPOINT.into()),
            database("08006"),
            database("53300"),
            database("57P03"),
            database("57P01"),
            database("25006"),
            database("40001"),
            database("58030"),
        ];
        for error in transient {
            let text = error.to_string();
            assert!(
                matches!(control_plane_error(error), KoshaError::ControlPlane(_)),
                "{text}"
            );
        }
        assert!(matches!(
            control_plane_error(sqlx::Error::RowNotFound),
            KoshaError::NotFound(_)
        ));
        for error in [
            database("23505"),
            database("23503"),
            database("42P01"),
            sqlx::Error::Protocol("unexpected message".into()),
            sqlx::Error::ColumnNotFound("version".into()),
        ] {
            let text = error.to_string();
            assert!(
                matches!(control_plane_error(error), KoshaError::Io(_)),
                "{text}"
            );
        }
    }

    /// A manifest read that fails for any reason, permanent classes
    /// included, is `ControlPlane`: query replicas serve the last manifest
    /// they loaded on it instead of failing searches of a loaded namespace.
    #[test]
    fn a_failed_manifest_read_is_always_a_control_plane_error() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        for code in ["XX000", "42P01", "57014"] {
            let read = rt.block_on(retry_manifest_read(|| async {
                Err::<(), _>(database(code))
            }));
            assert!(matches!(read, Err(KoshaError::ControlPlane(_))), "{code}");
        }
        let read = rt.block_on(retry_manifest_read(|| async {
            Err::<(), _>(sqlx::Error::Tls("handshake".into()))
        }));
        assert!(matches!(read, Err(KoshaError::ControlPlane(_))));
    }

    /// A Postgres that cannot be reached: creating, saving or deleting a
    /// namespace used to fail as `NotFound` (the API's 404 / 500), not as
    /// the retryable `ControlPlane` every other control-store call returns.
    #[test]
    fn an_unreachable_store_reports_an_outage_not_a_missing_namespace() {
        // `connect_lazy`: nothing listens on port 1, every call fails to
        // connect and the pool gives up after its acquire timeout.
        let mut store = PgStore {
            pg: crate::pg_pool::shared("postgres://kosha:x@127.0.0.1:1/outage-test").unwrap(),
        };
        let id = NamespaceId("acme/docs".into());
        let created = store.create_namespace(id.clone()).unwrap_err();
        assert!(
            matches!(created, KoshaError::ControlPlane(_)),
            "{created:?}"
        );
    }
}
