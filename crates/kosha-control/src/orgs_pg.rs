//! Postgres storage for the organization model (#345): the [`OrgTx`]
//! primitives over the tables of migration 006, and [`OrgStore`] for
//! [`PgStore`]. The rules are in `orgs`; nothing here decides anything.

use crate::orgs::{
    ApiKey, AuditEvent, IdempotencyRecord, Member, NewAuditEvent, OrgError, OrgNetworkPolicy,
    OrgStore, OrgTx, Organization, Project, Role, TenantLink, User, IDEMPOTENCY_EXISTS, MAX_LIST,
    ORG_EXISTS, PROJECT_EXISTS, TENANT_LINKED, USER_EXISTS,
};
use crate::PgStore;

/// A Postgres failure as an [`OrgError`]: transient (the store could not
/// be reached, see `postgres::control_plane_error`) is
/// [`OrgError::Unavailable`], a retryable 503; anything else a store
/// failure (500).
pub(crate) fn store_error(e: sqlx::Error) -> OrgError {
    if crate::postgres::transient_pg_error(&e) {
        OrgError::Unavailable(e.to_string())
    } else {
        OrgError::Store(e.to_string())
    }
}

/// A unique violation (SQLSTATE 23505) on an insert is the collision
/// `OrgTx` documents; anything else is a store failure.
pub(crate) fn insert_error(e: sqlx::Error, conflict: &str) -> OrgError {
    let unique_violation = e
        .as_database_error()
        .and_then(|db| db.code())
        .is_some_and(|code| code == "23505");
    if unique_violation {
        OrgError::Conflict(conflict.to_string())
    } else {
        store_error(e)
    }
}

pub(crate) fn parse_role(role: &str) -> Result<Role, OrgError> {
    Role::parse(role)
        .ok_or_else(|| OrgError::Store(format!("unknown role '{role}' in org_members")))
}

/// Timestamps cross the boundary as Unix milliseconds: bound as seconds for
/// `to_timestamp`, read back with `CREATED_MS`-style expressions.
pub(crate) fn seconds(ms: i64) -> f64 {
    ms as f64 / 1000.0
}

/// Appends one `kosha.audit_log` row. Binds, in order: `org_id`, `actor`,
/// `action`, `target_type`, `target_id`, `detail` (JSON text). Shared with
/// the operator-credential changes in `api_key_store`, which audit inside
/// their own transaction.
pub(crate) const INSERT_AUDIT: &str = "INSERT INTO kosha.audit_log \
         (org_id, actor, action, target_type, target_id, detail) \
     VALUES ($1, $2, $3, $4, $5, $6)";

pub(crate) struct PgTx<'a> {
    pub(crate) tx: sqlx::Transaction<'static, sqlx::Postgres>,
    pub(crate) rt: &'a tokio::runtime::Runtime,
}

impl OrgStore for PgStore {
    fn transact(
        &self,
        f: &mut dyn FnMut(&mut dyn OrgTx) -> Result<(), OrgError>,
    ) -> Result<(), OrgError> {
        let (pool, rt) = self.pool_and_runtime();
        // A connection going back to the pool needs the runtime's context,
        // including when `f` panics and the transaction is dropped.
        let _context = rt.enter();
        let tx = rt.block_on(pool.begin()).map_err(store_error)?;
        let mut pg = PgTx { tx, rt };
        match f(&mut pg) {
            Ok(()) => rt.block_on(pg.tx.commit()).map_err(store_error),
            Err(e) => {
                // The error being returned is the one that matters; a
                // failed rollback still ends the transaction when the
                // connection is dropped.
                let _ = rt.block_on(pg.tx.rollback());
                Err(e)
            }
        }
    }
}

impl OrgTx for PgTx<'_> {
    fn user(&mut self, id: &str) -> Result<Option<User>, OrgError> {
        let row: Option<(String, String, String, i64)> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT id, email, display_name, \
                            ROUND(EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT \
                     FROM kosha.users WHERE id = $1",
                )
                .bind(id)
                .fetch_optional(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(row.map(|(id, email, display_name, created_at_ms)| User {
            id,
            email,
            display_name,
            created_at_ms,
        }))
    }

    fn insert_user(&mut self, user: &User) -> Result<(), OrgError> {
        self.rt
            .block_on(
                sqlx::query(
                    "INSERT INTO kosha.users (id, email, display_name, created_at) \
                     VALUES ($1, $2, $3, to_timestamp($4))",
                )
                .bind(&user.id)
                .bind(&user.email)
                .bind(&user.display_name)
                .bind(seconds(user.created_at_ms))
                .execute(&mut *self.tx),
            )
            .map(|_| ())
            .map_err(|e| insert_error(e, USER_EXISTS))
    }

    fn org(&mut self, id: &str, lock: bool) -> Result<Option<Organization>, OrgError> {
        let query = if lock {
            "SELECT id, slug, name, ROUND(EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT \
             FROM kosha.organizations WHERE id = $1 FOR UPDATE"
        } else {
            "SELECT id, slug, name, ROUND(EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT \
             FROM kosha.organizations WHERE id = $1"
        };
        let row: Option<(String, String, String, i64)> = self
            .rt
            .block_on(sqlx::query_as(query).bind(id).fetch_optional(&mut *self.tx))
            .map_err(store_error)?;
        Ok(row.map(|(id, slug, name, created_at_ms)| Organization {
            id,
            slug,
            name,
            created_at_ms,
        }))
    }

    fn insert_org(&mut self, org: &Organization) -> Result<(), OrgError> {
        self.rt
            .block_on(
                sqlx::query(
                    "INSERT INTO kosha.organizations (id, slug, name, created_at) \
                     VALUES ($1, $2, $3, to_timestamp($4))",
                )
                .bind(&org.id)
                .bind(&org.slug)
                .bind(&org.name)
                .bind(seconds(org.created_at_ms))
                .execute(&mut *self.tx),
            )
            .map(|_| ())
            .map_err(|e| insert_error(e, ORG_EXISTS))
    }

    fn member_role(&mut self, org_id: &str, user_id: &str) -> Result<Option<Role>, OrgError> {
        let row: Option<(String,)> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT role FROM kosha.org_members WHERE org_id = $1 AND user_id = $2",
                )
                .bind(org_id)
                .bind(user_id)
                .fetch_optional(&mut *self.tx),
            )
            .map_err(store_error)?;
        row.map(|(role,)| parse_role(&role)).transpose()
    }

    fn owner_count(&mut self, org_id: &str) -> Result<u64, OrgError> {
        let (count,): (i64,) = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT COUNT(*) FROM kosha.org_members \
                     WHERE org_id = $1 AND role = 'owner'",
                )
                .bind(org_id)
                .fetch_one(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(count.max(0) as u64)
    }

    fn put_member(
        &mut self,
        org_id: &str,
        user_id: &str,
        role: Role,
        created_at_ms: i64,
    ) -> Result<(), OrgError> {
        self.rt
            .block_on(
                sqlx::query(
                    "INSERT INTO kosha.org_members (org_id, user_id, role, created_at) \
                     VALUES ($1, $2, $3, to_timestamp($4)) \
                     ON CONFLICT (org_id, user_id) DO UPDATE SET role = EXCLUDED.role",
                )
                .bind(org_id)
                .bind(user_id)
                .bind(role.as_str())
                .bind(seconds(created_at_ms))
                .execute(&mut *self.tx),
            )
            .map(|_| ())
            .map_err(store_error)
    }

    fn remove_member(&mut self, org_id: &str, user_id: &str) -> Result<(), OrgError> {
        self.rt
            .block_on(
                sqlx::query("DELETE FROM kosha.org_members WHERE org_id = $1 AND user_id = $2")
                    .bind(org_id)
                    .bind(user_id)
                    .execute(&mut *self.tx),
            )
            .map(|_| ())
            .map_err(store_error)
    }

    fn members(&mut self, org_id: &str) -> Result<Vec<Member>, OrgError> {
        let rows: Vec<(String, String, String, String, i64)> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT m.user_id, u.email, u.display_name, m.role, \
                            ROUND(EXTRACT(EPOCH FROM m.created_at) * 1000)::BIGINT \
                     FROM kosha.org_members m JOIN kosha.users u ON u.id = m.user_id \
                     WHERE m.org_id = $1 \
                     ORDER BY u.email LIMIT $2",
                )
                .bind(org_id)
                .bind(i64::from(MAX_LIST))
                .fetch_all(&mut *self.tx),
            )
            .map_err(store_error)?;
        rows.into_iter()
            .map(|(user_id, email, display_name, role, created_at_ms)| {
                Ok(Member {
                    user_id,
                    email,
                    display_name,
                    role: parse_role(&role)?,
                    created_at_ms,
                })
            })
            .collect()
    }

    fn project(&mut self, id: &str) -> Result<Option<Project>, OrgError> {
        let row: Option<(String, String, String, String, i64)> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT id, org_id, slug, name, \
                            ROUND(EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT \
                     FROM kosha.projects WHERE id = $1",
                )
                .bind(id)
                .fetch_optional(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(row.map(|(id, org_id, slug, name, created_at_ms)| Project {
            id,
            org_id,
            slug,
            name,
            created_at_ms,
        }))
    }

    fn insert_project(&mut self, project: &Project) -> Result<(), OrgError> {
        self.rt
            .block_on(
                sqlx::query(
                    "INSERT INTO kosha.projects (id, org_id, slug, name, created_at) \
                     VALUES ($1, $2, $3, $4, to_timestamp($5))",
                )
                .bind(&project.id)
                .bind(&project.org_id)
                .bind(&project.slug)
                .bind(&project.name)
                .bind(seconds(project.created_at_ms))
                .execute(&mut *self.tx),
            )
            .map(|_| ())
            .map_err(|e| insert_error(e, PROJECT_EXISTS))
    }

    fn projects(&mut self, org_id: &str) -> Result<Vec<Project>, OrgError> {
        let rows: Vec<(String, String, String, String, i64)> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT id, org_id, slug, name, \
                            ROUND(EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT \
                     FROM kosha.projects WHERE org_id = $1 \
                     ORDER BY slug LIMIT $2",
                )
                .bind(org_id)
                .bind(i64::from(MAX_LIST))
                .fetch_all(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(rows
            .into_iter()
            .map(|(id, org_id, slug, name, created_at_ms)| Project {
                id,
                org_id,
                slug,
                name,
                created_at_ms,
            })
            .collect())
    }

    fn tenant(&mut self, tenant_id: &str) -> Result<Option<TenantLink>, OrgError> {
        let row: Option<(String, String, Option<String>, i64)> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT tenant_id, org_id, project_id, \
                            ROUND(EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT \
                     FROM kosha.tenants WHERE tenant_id = $1",
                )
                .bind(tenant_id)
                .fetch_optional(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(row.map(
            |(tenant_id, org_id, project_id, created_at_ms)| TenantLink {
                tenant_id,
                org_id,
                project_id,
                created_at_ms,
            },
        ))
    }

    fn ip_allowlist(&mut self, scope: &str, id: &str) -> Result<Vec<String>, OrgError> {
        let row: Option<(Vec<String>,)> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT cidrs FROM kosha.ip_allowlists WHERE scope = $1 AND id = $2",
                )
                .bind(scope)
                .bind(id)
                .fetch_optional(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(row.map(|(cidrs,)| cidrs).unwrap_or_default())
    }

    fn put_ip_allowlist(
        &mut self,
        scope: &str,
        id: &str,
        cidrs: &[String],
    ) -> Result<(), OrgError> {
        let query = if cidrs.is_empty() {
            sqlx::query("DELETE FROM kosha.ip_allowlists WHERE scope = $1 AND id = $2")
                .bind(scope)
                .bind(id)
        } else {
            sqlx::query(
                "INSERT INTO kosha.ip_allowlists (scope, id, cidrs, updated_at) \
                 VALUES ($1, $2, $3, now()) \
                 ON CONFLICT (scope, id) DO UPDATE SET cidrs = EXCLUDED.cidrs, updated_at = now()",
            )
            .bind(scope)
            .bind(id)
            .bind(cidrs)
        };
        self.rt
            .block_on(query.execute(&mut *self.tx))
            .map(|_| ())
            .map_err(store_error)
    }

    fn api_key_tenant(&mut self, key_hash: &str) -> Result<Option<String>, OrgError> {
        let row: Option<(String,)> = self
            .rt
            .block_on(
                sqlx::query_as("SELECT tenant_id FROM kosha.api_keys WHERE key_hash = $1")
                    .bind(key_hash)
                    .fetch_optional(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(row.map(|(tenant_id,)| tenant_id))
    }

    fn org_network_policy(&mut self, org_id: &str) -> Result<OrgNetworkPolicy, OrgError> {
        let row: Option<(bool, Vec<String>)> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT private_only, allowed_vpce_ids \
                     FROM kosha.org_network_policies WHERE org_id = $1",
                )
                .bind(org_id)
                .fetch_optional(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(row
            .map(|(private_only, allowed_vpce_ids)| OrgNetworkPolicy {
                private_only,
                allowed_vpce_ids,
            })
            .unwrap_or_default())
    }

    fn put_org_network_policy(
        &mut self,
        org_id: &str,
        policy: &OrgNetworkPolicy,
    ) -> Result<(), OrgError> {
        let query = if !policy.private_only && policy.allowed_vpce_ids.is_empty() {
            sqlx::query("DELETE FROM kosha.org_network_policies WHERE org_id = $1").bind(org_id)
        } else {
            sqlx::query(
                "INSERT INTO kosha.org_network_policies \
                 (org_id, private_only, allowed_vpce_ids, updated_at) \
                 VALUES ($1, $2, $3, now()) \
                 ON CONFLICT (org_id) DO UPDATE SET \
                     private_only = EXCLUDED.private_only, \
                     allowed_vpce_ids = EXCLUDED.allowed_vpce_ids, \
                     updated_at = now()",
            )
            .bind(org_id)
            .bind(policy.private_only)
            .bind(&policy.allowed_vpce_ids)
        };
        self.rt
            .block_on(query.execute(&mut *self.tx))
            .map(|_| ())
            .map_err(store_error)
    }

    fn tenant_network_policy(
        &mut self,
        tenant_id: &str,
    ) -> Result<Option<(String, OrgNetworkPolicy)>, OrgError> {
        let row: Option<(String, Option<bool>, Option<Vec<String>>)> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT t.org_id, p.private_only, p.allowed_vpce_ids \
                     FROM kosha.tenants t \
                     LEFT JOIN kosha.org_network_policies p ON p.org_id = t.org_id \
                     WHERE t.tenant_id = $1",
                )
                .bind(tenant_id)
                .fetch_optional(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(row.map(|(org_id, private_only, allowed_vpce_ids)| {
            (
                org_id,
                OrgNetworkPolicy {
                    private_only: private_only.unwrap_or(false),
                    allowed_vpce_ids: allowed_vpce_ids.unwrap_or_default(),
                },
            )
        }))
    }

    fn insert_tenant(&mut self, tenant: &TenantLink) -> Result<(), OrgError> {
        self.rt
            .block_on(
                sqlx::query(
                    "INSERT INTO kosha.tenants (tenant_id, org_id, project_id, created_at) \
                     VALUES ($1, $2, $3, to_timestamp($4))",
                )
                .bind(&tenant.tenant_id)
                .bind(&tenant.org_id)
                .bind(&tenant.project_id)
                .bind(seconds(tenant.created_at_ms))
                .execute(&mut *self.tx),
            )
            .map(|_| ())
            .map_err(|e| insert_error(e, TENANT_LINKED))
    }

    fn tenants(&mut self, org_id: &str) -> Result<Vec<TenantLink>, OrgError> {
        let rows: Vec<(String, String, Option<String>, i64)> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT tenant_id, org_id, project_id, \
                            ROUND(EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT \
                     FROM kosha.tenants WHERE org_id = $1 \
                     ORDER BY tenant_id LIMIT $2",
                )
                .bind(org_id)
                .bind(i64::from(MAX_LIST))
                .fetch_all(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(rows
            .into_iter()
            .map(
                |(tenant_id, org_id, project_id, created_at_ms)| TenantLink {
                    tenant_id,
                    org_id,
                    project_id,
                    created_at_ms,
                },
            )
            .collect())
    }

    fn insert_api_key(&mut self, key: &ApiKey) -> Result<(), OrgError> {
        // Hashed at rest like every key since #346: the row holds the hash and
        // a placeholder, never the key itself.
        let key_hash = crate::api_keys::hash_api_key(&key.api_key);
        self.rt
            .block_on(
                sqlx::query(
                    "INSERT INTO kosha.api_keys (api_key, key_hash, tenant_id, description) \
                     VALUES ($1, $2, $3, $4)",
                )
                .bind(crate::api_key_store::placeholder(&key_hash))
                .bind(&key_hash)
                .bind(&key.tenant_id)
                .bind(&key.description)
                .execute(&mut *self.tx),
            )
            .map(|_| ())
            .map_err(store_error)
    }

    fn insert_audit(&mut self, event: &NewAuditEvent) -> Result<(), OrgError> {
        self.rt
            .block_on(
                sqlx::query(INSERT_AUDIT)
                    .bind(&event.org_id)
                    .bind(&event.actor)
                    .bind(event.action)
                    .bind(event.target_type)
                    .bind(&event.target_id)
                    .bind(event.detail.to_string())
                    .execute(&mut *self.tx),
            )
            .map(|_| ())
            .map_err(store_error)
    }

    fn audit(
        &mut self,
        org_id: &str,
        limit: u32,
        before: Option<i64>,
    ) -> Result<Vec<AuditEvent>, OrgError> {
        type Row = (
            i64,
            Option<String>,
            String,
            String,
            String,
            String,
            String,
            i64,
        );
        let rows: Vec<Row> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT id, org_id, actor, action, target_type, target_id, detail, \
                            ROUND(EXTRACT(EPOCH FROM created_at) * 1000)::BIGINT \
                     FROM kosha.audit_log \
                     WHERE org_id = $1 AND ($2::BIGINT IS NULL OR id < $2) \
                     ORDER BY id DESC LIMIT $3",
                )
                .bind(org_id)
                .bind(before)
                .bind(i64::from(limit))
                .fetch_all(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(rows
            .into_iter()
            .map(
                |(id, org_id, actor, action, target_type, target_id, detail, created_at_ms)| {
                    AuditEvent {
                        id,
                        org_id,
                        actor,
                        action,
                        target_type,
                        target_id,
                        // Written by `insert_audit` as JSON; a row edited by
                        // hand into something else is shown as its text.
                        detail: serde_json::from_str(&detail)
                            .unwrap_or(serde_json::Value::String(detail)),
                        created_at_ms,
                    }
                },
            )
            .collect())
    }

    fn idempotency(
        &mut self,
        scope: &str,
        key: &str,
        now_ms: i64,
    ) -> Result<Option<IdempotencyRecord>, OrgError> {
        let row: Option<(String, String, String, String, i64)> = self
            .rt
            .block_on(
                sqlx::query_as(
                    "SELECT scope, idempotency_key, request_hash, response_json, \
                            ROUND(EXTRACT(EPOCH FROM expires_at) * 1000)::BIGINT \
                     FROM kosha.admin_idempotency \
                     WHERE scope = $1 AND idempotency_key = $2 AND expires_at > to_timestamp($3)",
                )
                .bind(scope)
                .bind(key)
                .bind(seconds(now_ms))
                .fetch_optional(&mut *self.tx),
            )
            .map_err(store_error)?;
        Ok(row.map(
            |(scope, key, request_hash, response_json, expires_at_ms)| IdempotencyRecord {
                scope,
                key,
                request_hash,
                response_json,
                expires_at_ms,
            },
        ))
    }

    fn insert_idempotency(
        &mut self,
        record: &IdempotencyRecord,
        now_ms: i64,
    ) -> Result<(), OrgError> {
        self.rt
            .block_on(
                sqlx::query(
                    "DELETE FROM kosha.admin_idempotency WHERE expires_at <= to_timestamp($1)",
                )
                .bind(seconds(now_ms))
                .execute(&mut *self.tx),
            )
            .map_err(store_error)?;
        self.rt
            .block_on(
                sqlx::query(
                    "INSERT INTO kosha.admin_idempotency \
                         (scope, idempotency_key, request_hash, response_json, expires_at) \
                     VALUES ($1, $2, $3, $4, to_timestamp($5))",
                )
                .bind(&record.scope)
                .bind(&record.key)
                .bind(&record.request_hash)
                .bind(&record.response_json)
                .bind(seconds(record.expires_at_ms))
                .execute(&mut *self.tx),
            )
            .map(|_| ())
            .map_err(|e| insert_error(e, IDEMPOTENCY_EXISTS))
    }
}
