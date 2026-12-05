//! Writer lease and fencing token per namespace (#254), on Postgres.
//!
//! `kosha.writer_leases` (migration 003) holds one row per namespace: the
//! holder, its fencing token and when the lease expires. A writer takes
//! the lease before it publishes, renews it in the background, and
//! presents the token on every manifest CAS
//! ([`PgStore`](crate::PgStore)'s `compare_and_swap_manifest_fenced`,
//! which reads the row `FOR SHARE` in the CAS transaction).
//!
//! The server's renewal thread uses [`PgWriterLeaseStore`], on the
//! connections `pg_pool` reserves for leases, rather than `PgStore` behind
//! `AppState::controller`'s mutex: a renewal stuck on a slow database must
//! not serialize every manifest read and write in the process behind it,
//! and must not queue behind them for a connection either. `PgStore`
//! implements the same `ControlStore` methods with these queries for
//! callers that only have the control store.

use std::time::Duration;

use kosha_core::{KoshaError, NamespaceId};

fn control_plane_error(e: sqlx::Error) -> KoshaError {
    KoshaError::ControlPlane(e.to_string())
}

/// Take the lease when there is no row, the row expired, or `holder`
/// already holds it. A takeover by a different holder sets the token to
/// the old one + 1; the same holder keeps its token. No row back means a
/// live lease belongs to someone else.
const ACQUIRE: &str =
    "INSERT INTO kosha.writer_leases AS l (namespace_id, holder, holder_address, token, expires_at) \
     VALUES ($1, $2, $4, 1, now() + ($3 * interval '1 second')) \
     ON CONFLICT (namespace_id) DO UPDATE \
         SET token = CASE WHEN l.holder = EXCLUDED.holder THEN l.token ELSE l.token + 1 END, \
             holder = EXCLUDED.holder, \
             holder_address = COALESCE(EXCLUDED.holder_address, CASE WHEN l.holder = EXCLUDED.holder THEN l.holder_address ELSE NULL END), \
             expires_at = EXCLUDED.expires_at \
         WHERE l.holder = EXCLUDED.holder OR l.expires_at < now() \
     RETURNING token";

const LEASE_INFO: &str = "SELECT holder, holder_address, token FROM kosha.writer_leases \
     WHERE namespace_id = $1 AND expires_at > now()";

const HEARTBEAT_MEMBER: &str =
    "INSERT INTO kosha.ingest_members (member_id, address, wal_writer_id, expires_at, updated_at) \
     VALUES ($1, $2, $3, now() + ($4 * interval '1 second'), now()) \
     ON CONFLICT (member_id) DO UPDATE \
         SET address = EXCLUDED.address, \
             wal_writer_id = EXCLUDED.wal_writer_id, \
             expires_at = EXCLUDED.expires_at, \
             updated_at = now()";

const LIST_LIVE_MEMBERS: &str =
    "SELECT member_id, address, wal_writer_id FROM kosha.ingest_members \
     WHERE expires_at > now() ORDER BY member_id";

const REMOVE_MEMBER: &str = "DELETE FROM kosha.ingest_members WHERE member_id = $1";

const RENEW: &str = "UPDATE kosha.writer_leases \
     SET expires_at = now() + ($4 * interval '1 second') \
     WHERE namespace_id = $1 AND holder = $2 AND token = $3";

const RELEASE: &str = "UPDATE kosha.writer_leases SET expires_at = now() \
     WHERE namespace_id = $1 AND holder = $2 AND token = $3";

pub(crate) async fn acquire(
    pool: &sqlx::PgPool,
    id: &NamespaceId,
    holder: &str,
    ttl: Duration,
) -> Result<Option<u64>, KoshaError> {
    acquire_with_address(pool, id, holder, None, ttl).await
}

pub(crate) async fn acquire_with_address(
    pool: &sqlx::PgPool,
    id: &NamespaceId,
    holder: &str,
    holder_address: Option<&str>,
    ttl: Duration,
) -> Result<Option<u64>, KoshaError> {
    let row: Option<(i64,)> = sqlx::query_as(ACQUIRE)
        .bind(&id.0)
        .bind(holder)
        .bind(ttl.as_secs_f64())
        .bind(holder_address)
        .fetch_optional(pool)
        .await
        .map_err(control_plane_error)?;
    Ok(row.map(|(token,)| token as u64))
}

pub(crate) async fn lease_info(
    pool: &sqlx::PgPool,
    id: &NamespaceId,
) -> Result<Option<kosha_core::WriterLeaseInfo>, KoshaError> {
    let row: Option<(String, Option<String>, i64)> = sqlx::query_as(LEASE_INFO)
        .bind(&id.0)
        .fetch_optional(pool)
        .await
        .map_err(control_plane_error)?;
    Ok(row.map(
        |(holder, holder_address, token)| kosha_core::WriterLeaseInfo {
            holder,
            holder_address,
            token: token as u64,
        },
    ))
}

pub(crate) async fn heartbeat_member(
    pool: &sqlx::PgPool,
    member: &kosha_core::IngestMember,
    ttl: Duration,
) -> Result<(), KoshaError> {
    sqlx::query(HEARTBEAT_MEMBER)
        .bind(&member.member_id)
        .bind(&member.address)
        .bind(&member.wal_writer_id)
        .bind(ttl.as_secs_f64())
        .execute(pool)
        .await
        .map_err(control_plane_error)?;
    Ok(())
}

pub(crate) async fn list_live_members(
    pool: &sqlx::PgPool,
) -> Result<Vec<kosha_core::IngestMember>, KoshaError> {
    let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(LIST_LIVE_MEMBERS)
        .fetch_all(pool)
        .await
        .map_err(control_plane_error)?;
    Ok(rows
        .into_iter()
        .map(
            |(member_id, address, wal_writer_id)| kosha_core::IngestMember {
                member_id,
                address,
                wal_writer_id,
            },
        )
        .collect())
}

pub(crate) async fn remove_member(pool: &sqlx::PgPool, member_id: &str) -> Result<(), KoshaError> {
    sqlx::query(REMOVE_MEMBER)
        .bind(member_id)
        .execute(pool)
        .await
        .map_err(control_plane_error)?;
    Ok(())
}

pub(crate) async fn renew(
    pool: &sqlx::PgPool,
    id: &NamespaceId,
    holder: &str,
    token: u64,
    ttl: Duration,
) -> Result<bool, KoshaError> {
    let done = sqlx::query(RENEW)
        .bind(&id.0)
        .bind(holder)
        .bind(token as i64)
        .bind(ttl.as_secs_f64())
        .execute(pool)
        .await
        .map_err(control_plane_error)?;
    Ok(done.rows_affected() == 1)
}

pub(crate) async fn release(
    pool: &sqlx::PgPool,
    id: &NamespaceId,
    holder: &str,
    token: u64,
) -> Result<(), KoshaError> {
    sqlx::query(RELEASE)
        .bind(&id.0)
        .bind(holder)
        .bind(token as i64)
        .execute(pool)
        .await
        .map_err(control_plane_error)?;
    Ok(())
}

/// The fencing check of a fenced manifest CAS, inside its transaction:
/// a conflict when a lease row exists for `id` under another token. The
/// `FOR SHARE` lock holds off a concurrent takeover (an `UPDATE` of the
/// row) until the CAS commits or rolls back.
pub(crate) async fn fencing_conflict(
    tx: &mut sqlx::PgConnection,
    id: &NamespaceId,
    token: u64,
) -> Result<Option<KoshaError>, sqlx::Error> {
    let row: Option<(i64,)> =
        sqlx::query_as("SELECT token FROM kosha.writer_leases WHERE namespace_id = $1 FOR SHARE")
            .bind(&id.0)
            .fetch_optional(&mut *tx)
            .await?;
    Ok(match row {
        Some((current,)) if current as u64 != token => Some(KoshaError::Fenced {
            namespace: id.clone(),
            token,
            current: current as u64,
        }),
        _ => None,
    })
}

pub(crate) async fn check_writable(pool: &sqlx::PgPool) -> Result<(), KoshaError> {
    tokio::time::timeout(Duration::from_millis(500), pool.acquire())
        .await
        .map_err(|_| KoshaError::ControlPlane("Postgres write check timed out".into()))?
        .map_err(control_plane_error)?;
    Ok(())
}

/// Writer-lease client on the process's reserved lease connections (see
/// the module doc and `pg_pool`).
pub struct PgWriterLeaseStore {
    pg: std::sync::Arc<crate::pg_pool::PgPools>,
}

impl PgWriterLeaseStore {
    /// A store on the reserved lease connections of the process's shared
    /// pools. Opens them now and keeps them (`pg_pool`'s
    /// `LEASE_CONNECTIONS`), so a write of a pod that has sat idle, or one
    /// overlapping a renewal, does not have to win a slot from a full
    /// server. Best effort: when
    /// it cannot open one, a lease operation opens its own later (and
    /// fails like any other while it cannot), instead of startup failing.
    /// Assumes `kosha.writer_leases` exists: `PgStore::new` applies
    /// migration 003 at startup.
    pub fn new(database_url: &str) -> Result<Self, String> {
        let pg = crate::pg_pool::shared(database_url)?;
        if let Err(e) = pg.rt.block_on(crate::pg_pool::open(
            &pg.leases,
            crate::pg_pool::LEASE_CONNECTIONS,
        )) {
            eprintln!(
                "WARN: writer leases: could not open a connection yet ({e}); lease \
                 operations open one when they run"
            );
        }
        Ok(Self { pg })
    }

    /// Check the write endpoint without waiting behind the manifest store.
    pub fn check_writable(&self) -> Result<(), KoshaError> {
        self.pg.rt.block_on(check_writable(&self.pg.leases))
    }

    /// See `ControlStore::acquire_writer_lease`.
    pub fn acquire(
        &self,
        id: &NamespaceId,
        holder: &str,
        ttl: Duration,
    ) -> Result<Option<u64>, KoshaError> {
        self.acquire_with_address(id, holder, None, ttl)
    }

    /// See `ControlStore::acquire_writer_lease_with_address`.
    pub fn acquire_with_address(
        &self,
        id: &NamespaceId,
        holder: &str,
        holder_address: Option<&str>,
        ttl: Duration,
    ) -> Result<Option<u64>, KoshaError> {
        self.pg.rt.block_on(acquire_with_address(
            &self.pg.leases,
            id,
            holder,
            holder_address,
            ttl,
        ))
    }

    /// See `ControlStore::writer_lease_info`.
    pub fn lease_info(
        &self,
        id: &NamespaceId,
    ) -> Result<Option<kosha_core::WriterLeaseInfo>, KoshaError> {
        self.pg.rt.block_on(lease_info(&self.pg.leases, id))
    }

    /// See `ControlStore::heartbeat_ingest_member`.
    pub fn heartbeat_member(
        &self,
        member: &kosha_core::IngestMember,
        ttl: Duration,
    ) -> Result<(), KoshaError> {
        self.pg
            .rt
            .block_on(heartbeat_member(&self.pg.leases, member, ttl))
    }

    /// See `ControlStore::list_live_ingest_members`.
    pub fn list_live_members(&self) -> Result<Vec<kosha_core::IngestMember>, KoshaError> {
        self.pg.rt.block_on(list_live_members(&self.pg.leases))
    }

    /// See `ControlStore::remove_ingest_member`.
    pub fn remove_member(&self, member_id: &str) -> Result<(), KoshaError> {
        self.pg
            .rt
            .block_on(remove_member(&self.pg.leases, member_id))
    }

    /// See `ControlStore::renew_writer_lease`.
    pub fn renew(
        &self,
        id: &NamespaceId,
        holder: &str,
        token: u64,
        ttl: Duration,
    ) -> Result<bool, KoshaError> {
        self.pg
            .rt
            .block_on(renew(&self.pg.leases, id, holder, token, ttl))
    }

    /// See `ControlStore::release_writer_lease`.
    pub fn release(&self, id: &NamespaceId, holder: &str, token: u64) -> Result<(), KoshaError> {
        self.pg
            .rt
            .block_on(release(&self.pg.leases, id, holder, token))
    }
}
