-- Per-tenant and per-API-key client IP allowlists (#812). `scope` is
-- 'tenant' (id = tenant id) or 'key' (id = the key's hash). No row, or an
-- empty `cidrs`, allows every address.
CREATE TABLE IF NOT EXISTS kosha.ip_allowlists (
    scope      TEXT        NOT NULL CHECK (scope IN ('tenant', 'key')),
    id         TEXT        NOT NULL,
    cidrs      TEXT[]      NOT NULL DEFAULT '{}',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, id)
);
