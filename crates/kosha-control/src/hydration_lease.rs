//! Cross-replica hydration coordination.
//!
//! The architectural gap this closes: every kosha-query pod has its own
//! fully-independent local cache (in-memory segment cache + on-disk NVMe).
//! `kosha-server`'s per-process `in_flight_segments` registry (see
//! `ensure_segments_local` in main.rs) already coalesces concurrent requests
//! *within one pod* down to a single S3 GET per segment file. It does
//! nothing across pods — so N replicas hitting a cold namespace at once
//! still independently re-fetch the same segments from S3 at the same
//! time. That's what turned "one cold namespace" into "6 pods all hammering
//! the same S3 prefix simultaneously" during the staging outage this exists
//! to fix.
//!
//! This extends the same single-flight idea across the fleet, using a lease
//! row in Postgres — the control plane every query pod is already connected
//! to — as the coordination point:
//!
//!   1. Every pod that misses locally calls [`HydrationLeaseStore::try_claim`].
//!      Exactly one pod gets back [`HydrationLease::Owner`]; the rest get
//!      [`HydrationLease::OwnedBy`] the owner's own address.
//!   2. The owner fetches from S3 as before, then calls
//!      [`HydrationLeaseStore::release`].
//!   3. Waiters fetch the bytes directly from the owner pod over HTTP
//!      (`GET /internal/segment/...`, see kosha-server's main.rs) instead of
//!      touching S3 themselves — this is the actual request-volume win: a
//!      segment that's cold across the whole fleet now costs one S3 GET
//!      total, not one per replica.
//!
//! Fails open throughout: any Postgres error skips coordination, so an
//! outage degrades to every pod fetching its own copy.
//!
//! Deliberately a store of its own, not `PgStore`: `PgStore` sits behind
//! `AppState::controller`'s single `Mutex` in kosha-server; a waiter
//! blocked retrying `try_claim` while holding that lock would serialize
//! every manifest read/write in the process behind lease contention, which
//! would be a worse regression than the S3 storm this is meant to fix. Its
//! connections are reserved apart from the general budget too (`pg_pool`):
//! a claim abandoned at its deadline leaves its connection busy until the
//! statement ends.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

const LEASE_OPERATION_TIMEOUT: Duration = Duration::from_millis(100);
const LEASE_BATCH_OPERATION_TIMEOUT: Duration = Duration::from_millis(250);
/// Maximum number of segment keys per batched `try_claim_many` / `release_many`
/// SQL statement. Keeps round trips O(files / 500) instead of O(files) while
/// bounding per-statement parameter size and lock duration.
const LEASE_BATCH_SIZE: usize = 500;

/// Outcome of [`HydrationLeaseStore::try_claim`] / [`HydrationLeaseStore::try_claim_many`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HydrationLease {
    /// This caller must fetch the segment itself — either a fresh claim, or
    /// a stale lease it just took over from a replica that crashed or
    /// stalled mid-fetch (see `expires_at`).
    Owner,
    /// Another replica already owns this fetch. Reachable at this address
    /// (`host:port`, as published via `try_claim`'s own `self_addr`).
    OwnedBy(String),
    /// Coordination failed; fetch directly without claiming or releasing a lease.
    Unavailable,
}

/// Postgres-backed cross-replica lease coordinator for segment hydration.
pub struct HydrationLeaseStore {
    pg: Arc<crate::pg_pool::PgPools>,
    /// Bounds concurrent background `release_many_async` tasks to 1 permit so
    /// asynchronous releases can use at most one of `pg.hydration`'s two
    /// connections, always leaving the other available for foreground claims.
    async_release_sem: Arc<tokio::sync::Semaphore>,
}

impl HydrationLeaseStore {
    /// A store on the connections the process's shared pools reserve for
    /// hydration leases (`pg_pool`), which connect on first use. Assumes
    /// `kosha.hydration_leases` already exists — created by
    /// `PgStore::new`'s migration, which every query pod already runs at
    /// startup against the same database.
    ///
    /// Opens the warm connection claims use (`pg_pool`'s
    /// `HYDRATION_WARM_CONNECTIONS`) now, so the first claim does not spend
    /// its 100 ms on a handshake. Best effort: when that fails, claims open
    /// their own (failing open meanwhile) and startup goes on.
    pub fn new(database_url: &str) -> Result<Self, String> {
        let pg = crate::pg_pool::shared(database_url)?;
        let pool = &pg.hydration;
        if let Err(e) = pg.rt.block_on(crate::pg_pool::open(
            pool,
            crate::pg_pool::HYDRATION_WARM_CONNECTIONS,
        )) {
            eprintln!(
                "WARN: hydration leases: could not open a connection yet ({e}); claims \
                 fail open until one opens"
            );
        }
        Ok(Self {
            pg,
            async_release_sem: Arc::new(tokio::sync::Semaphore::new(1)),
        })
    }

    /// Atomically claim `segment_key` for `self_addr`, or learn who already
    /// owns it.
    ///
    /// One round trip: the CTE either inserts/refreshes the row (claim) or,
    /// when a live lease already exists, just reads it back — so there's no
    /// window between "check" and "claim" for two replicas to both believe
    /// they're the owner. `ttl` bounds how long a claim survives a crashed
    /// or stalled owner before another replica may take it over.
    pub fn try_claim(&self, segment_key: &str, self_addr: &str, ttl: Duration) -> HydrationLease {
        let key = segment_key.to_string();
        let addr = self_addr.to_string();
        let ttl_secs = ttl.as_secs_f64();

        let result = self.pg.rt.block_on(async {
            tokio::time::timeout(
                LEASE_OPERATION_TIMEOUT,
                sqlx::query_as::<_, (String,)>(
                    "WITH upsert AS ( \
                    INSERT INTO kosha.hydration_leases (segment_key, owner_addr, expires_at) \
                    VALUES ($1, $2, now() + ($3 * interval '1 second')) \
                    ON CONFLICT (segment_key) DO UPDATE \
                        SET owner_addr = EXCLUDED.owner_addr, \
                            claimed_at = now(), \
                            expires_at = EXCLUDED.expires_at \
                        WHERE kosha.hydration_leases.expires_at < now() \
                    RETURNING owner_addr \
                 ) \
                 SELECT owner_addr FROM upsert \
                 UNION ALL \
                 SELECT owner_addr FROM kosha.hydration_leases \
                 WHERE segment_key = $1 AND NOT EXISTS (SELECT 1 FROM upsert) \
                 LIMIT 1",
                )
                .bind(&key)
                .bind(&addr)
                .bind(ttl_secs)
                .fetch_optional(&self.pg.hydration),
            )
            .await
        });

        match result {
            Ok(Ok(Some((owner,)))) if owner == self_addr => HydrationLease::Owner,
            Ok(Ok(Some((owner,)))) => HydrationLease::OwnedBy(owner),
            // Reachable only via a race between the CTE's two branches (the
            // lease got deleted — i.e. released — between them):
            // vanishingly rare, and safe to treat as "nobody owns it right
            // now, so we do."
            Ok(Ok(None)) => HydrationLease::Owner,
            Ok(Err(e)) => {
                eprintln!(
                    "WARN: hydration lease claim failed for {segment_key}: {e}; fetching directly"
                );
                HydrationLease::Unavailable
            }
            Err(_) => {
                eprintln!(
                    "WARN: hydration lease claim timed out for {segment_key}; fetching directly"
                );
                HydrationLease::Unavailable
            }
        }
    }

    /// Release a lease this replica owns, so a future miss on `segment_key`
    /// doesn't wait out the rest of the TTL.
    ///
    /// Best-effort and scoped to `self_addr`: only clears the row if we're
    /// still its recorded owner, so a lease that already expired and was
    /// reclaimed by someone else is never deleted out from under its new
    /// owner. A failure here just means the row expires naturally instead.
    pub fn release(&self, segment_key: &str, self_addr: &str) -> bool {
        let key = segment_key.to_string();
        let addr = self_addr.to_string();
        let result =
            self.pg.rt.block_on(async {
                tokio::time::timeout(LEASE_OPERATION_TIMEOUT, sqlx::query(
                "DELETE FROM kosha.hydration_leases WHERE segment_key = $1 AND owner_addr = $2",
            )
            .bind(&key)
            .bind(&addr)
            .execute(&self.pg.hydration))
            .await
            });
        match result {
            Ok(Ok(_)) => true,
            Ok(Err(e)) => {
                eprintln!("WARN: failed to release hydration lease for {segment_key}: {e}");
                false
            }
            Err(_) => {
                eprintln!("WARN: hydration lease release timed out for {segment_key}");
                false
            }
        }
    }

    /// Atomically claim a batch of `segment_keys` for `self_addr` in chunked
    /// SQL round trips (`LEASE_BATCH_SIZE` keys per query) instead of one RTT
    /// per file.
    ///
    /// Keys are deduplicated and ordered inside each statement (`ORDER BY k`)
    /// so concurrent replicas acquire row locks in a consistent order and never
    /// deadlock or trip `ON CONFLICT DO UPDATE` duplicate-row errors. Returns
    /// one [`HydrationLease`] per input key in input order; fails open with
    /// [`HydrationLease::Unavailable`] for the failing chunk and all remaining
    /// keys if Postgres errors or times out.
    pub fn try_claim_many(
        &self,
        segment_keys: &[String],
        self_addr: &str,
        ttl: Duration,
    ) -> Vec<HydrationLease> {
        if segment_keys.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(segment_keys.len());
        let addr = self_addr.to_string();
        let ttl_secs = ttl.as_secs_f64();

        for chunk in segment_keys.chunks(LEASE_BATCH_SIZE) {
            let result = self.pg.rt.block_on(async {
                tokio::time::timeout(
                    LEASE_BATCH_OPERATION_TIMEOUT,
                    sqlx::query_as::<_, (String, String)>(
                        "WITH input AS ( \
                            SELECT DISTINCT k AS segment_key \
                            FROM unnest($1::text[]) AS t(k) \
                            ORDER BY k \
                         ), \
                         upsert AS ( \
                            INSERT INTO kosha.hydration_leases (segment_key, owner_addr, expires_at) \
                            SELECT segment_key, $2, now() + ($3 * interval '1 second') \
                            FROM input \
                            ORDER BY segment_key \
                            ON CONFLICT (segment_key) DO UPDATE \
                                SET owner_addr = EXCLUDED.owner_addr, \
                                    claimed_at = now(), \
                                    expires_at = EXCLUDED.expires_at \
                                WHERE kosha.hydration_leases.expires_at < now() \
                            RETURNING segment_key, owner_addr \
                         ) \
                         SELECT segment_key, owner_addr FROM upsert \
                         UNION ALL \
                         SELECT h.segment_key, h.owner_addr \
                         FROM kosha.hydration_leases h \
                         JOIN input i ON h.segment_key = i.segment_key \
                         WHERE NOT EXISTS ( \
                             SELECT 1 FROM upsert u WHERE u.segment_key = h.segment_key \
                         )",
                    )
                    .bind(chunk)
                    .bind(&addr)
                    .bind(ttl_secs)
                    .fetch_all(&self.pg.hydration),
                )
                .await
            });

            match result {
                Ok(Ok(rows)) => {
                    out.extend(map_batch_claim_rows(chunk, rows, self_addr));
                }
                Ok(Err(e)) => {
                    eprintln!(
                        "WARN: hydration lease batch claim failed for {} key(s): {e}; \
                         fetching remaining directly",
                        chunk.len()
                    );
                    out.resize(segment_keys.len(), HydrationLease::Unavailable);
                    break;
                }
                Err(_) => {
                    eprintln!(
                        "WARN: hydration lease batch claim timed out for {} key(s); \
                         fetching remaining directly",
                        chunk.len()
                    );
                    out.resize(segment_keys.len(), HydrationLease::Unavailable);
                    break;
                }
            }
        }
        out
    }

    /// Release a batch of leases owned by `self_addr` in chunked SQL round
    /// trips. Best-effort and scoped to `self_addr`.
    pub fn release_many(&self, segment_keys: &[String], self_addr: &str) -> bool {
        if segment_keys.is_empty() {
            return true;
        }
        let addr = self_addr.to_string();
        for chunk in segment_keys.chunks(LEASE_BATCH_SIZE) {
            let result = self.pg.rt.block_on(async {
                tokio::time::timeout(
                    LEASE_BATCH_OPERATION_TIMEOUT,
                    sqlx::query(
                        "DELETE FROM kosha.hydration_leases \
                         WHERE owner_addr = $2 AND segment_key = ANY($1::text[])",
                    )
                    .bind(chunk)
                    .bind(&addr)
                    .execute(&self.pg.hydration),
                )
                .await
            });
            match result {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    eprintln!(
                        "WARN: failed to release {} hydration lease(s): {e}",
                        chunk.len()
                    );
                    return false;
                }
                Err(_) => {
                    eprintln!(
                        "WARN: hydration lease batch release timed out for {} key(s)",
                        chunk.len()
                    );
                    return false;
                }
            }
        }
        true
    }

    /// Fire-and-forget batched lease release on the pool's tokio runtime so
    /// search requests do not block on Postgres `DELETE` after files have
    /// already landed locally. Concurrency is bounded to one permit so
    /// background releases never starve foreground `try_claim_many` calls on
    /// `pg.hydration`.
    pub fn release_many_async(&self, segment_keys: Vec<String>, self_addr: String) {
        if segment_keys.is_empty() {
            return;
        }
        let pg = Arc::clone(&self.pg);
        let sem = Arc::clone(&self.async_release_sem);
        self.pg.rt.spawn(async move {
            let Ok(_permit) =
                tokio::time::timeout(LEASE_BATCH_OPERATION_TIMEOUT, sem.acquire_owned()).await
            else {
                eprintln!(
                    "WARN: async hydration lease release skipped for {} key(s): release queue busy",
                    segment_keys.len()
                );
                return;
            };
            let Ok(_permit) = _permit else {
                return;
            };
            for chunk in segment_keys.chunks(LEASE_BATCH_SIZE) {
                let result = tokio::time::timeout(
                    LEASE_BATCH_OPERATION_TIMEOUT,
                    sqlx::query(
                        "DELETE FROM kosha.hydration_leases \
                         WHERE owner_addr = $2 AND segment_key = ANY($1::text[])",
                    )
                    .bind(chunk)
                    .bind(&self_addr)
                    .execute(&pg.hydration),
                )
                .await;
                match result {
                    Ok(Ok(_)) => {}
                    Ok(Err(e)) => {
                        eprintln!(
                            "WARN: async hydration lease release failed for {} key(s): {e}",
                            chunk.len()
                        );
                        break;
                    }
                    Err(_) => {
                        eprintln!(
                            "WARN: async hydration lease release timed out for {} key(s)",
                            chunk.len()
                        );
                        break;
                    }
                }
            }
        });
    }
}

/// Map `(segment_key, owner_addr)` rows returned by `try_claim_many`'s CTE
/// back onto the caller's input key slice (preserving order and handling
/// duplicate input keys).
fn map_batch_claim_rows(
    chunk: &[String],
    rows: Vec<(String, String)>,
    self_addr: &str,
) -> Vec<HydrationLease> {
    let owners: HashMap<String, String> = rows.into_iter().collect();
    chunk
        .iter()
        .map(|key| match owners.get(key) {
            Some(owner) if owner == self_addr => HydrationLease::Owner,
            Some(owner) => HydrationLease::OwnedBy(owner.clone()),
            // Reachable only via the vanishingly rare race where another
            // replica deleted (released) the row between the CTE's upsert and
            // select branches: safe to treat as unowned / ours.
            None => HydrationLease::Owner,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_claim_mapping_preserves_order_and_handles_duplicates_and_races() {
        let keys = vec![
            "ns/seg-a/inverted.idx".to_string(),
            "ns/seg-b/inverted.idx".to_string(),
            "ns/seg-a/inverted.idx".to_string(),
            "ns/seg-c/inverted.idx".to_string(),
        ];
        let rows = vec![
            (
                "ns/seg-a/inverted.idx".to_string(),
                "10.0.0.1:8080".to_string(),
            ),
            (
                "ns/seg-b/inverted.idx".to_string(),
                "10.0.0.2:8080".to_string(),
            ),
            // seg-c absent -> simulated release race between CTE branches
        ];
        let mapped = map_batch_claim_rows(&keys, rows, "10.0.0.1:8080");
        assert_eq!(
            mapped,
            vec![
                HydrationLease::Owner,
                HydrationLease::OwnedBy("10.0.0.2:8080".to_string()),
                HydrationLease::Owner,
                HydrationLease::Owner,
            ]
        );
    }
}
