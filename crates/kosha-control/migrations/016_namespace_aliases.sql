-- Phase S (#707): tenant-scoped namespace aliases for OpenSearch `_aliases`
-- and index-pattern search across namespaces.
--
-- Additive and idempotent: run at boot again whenever kosha.schema_migrations
-- lacks its current text, so every statement is idempotent.

CREATE TABLE IF NOT EXISTS kosha.namespace_aliases (
    tenant     TEXT        NOT NULL,
    alias      TEXT        NOT NULL,
    namespace  TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant, alias, namespace)
);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_indexes
                   WHERE schemaname = 'kosha' AND indexname = 'idx_namespace_aliases_tenant_ns')
    THEN
        CREATE INDEX IF NOT EXISTS idx_namespace_aliases_tenant_ns
            ON kosha.namespace_aliases (tenant, namespace);
    END IF;
END
$$;
