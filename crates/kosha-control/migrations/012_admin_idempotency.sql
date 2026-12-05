-- Idempotency keys for admin provisioning routes (#622):
-- POST /v1/admin/users, POST /v1/admin/orgs, POST /v1/admin/orgs/{org}/tenants,
-- and POST /v1/admin/orgs/{org}/tenants/{tenant}/api-keys.
--
-- Embedded in the server binary and run at boot, again whenever
-- kosha.schema_migrations lacks its current text (see
-- kosha-control/src/postgres.rs), so every statement is idempotent.

CREATE TABLE IF NOT EXISTS kosha.admin_idempotency (
    scope           TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    response_json   TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope, idempotency_key)
);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_indexes
                   WHERE schemaname = 'kosha' AND indexname = 'idx_admin_idempotency_expires_at')
    THEN
        CREATE INDEX IF NOT EXISTS idx_admin_idempotency_expires_at
            ON kosha.admin_idempotency (expires_at);
    END IF;
END
$$;
