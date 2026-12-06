-- Phase S (#707): tenant-scoped namespace aliases for OpenSearch `_aliases`
-- and index-pattern search across namespaces.
--
-- Additive and idempotent: safe to re-run on every startup.

CREATE TABLE IF NOT EXISTS kosha.namespace_aliases (
    tenant     TEXT        NOT NULL,
    alias      TEXT        NOT NULL,
    namespace  TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant, alias, namespace)
);

CREATE INDEX IF NOT EXISTS idx_namespace_aliases_tenant_ns
    ON kosha.namespace_aliases (tenant, namespace);
