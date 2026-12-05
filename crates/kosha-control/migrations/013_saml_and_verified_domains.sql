-- SAML 2.0 SSO, assertion replay protection, and DNS TXT domain ownership
-- verification (#546). Additive and idempotent (run again at boot whenever
-- kosha.schema_migrations lacks its current text).

-- Guarded: even a no-op ALTER TABLE takes an ACCESS EXCLUSIVE lock.
DO $$
BEGIN
    IF (SELECT count(*) FROM pg_catalog.pg_attribute
        WHERE attrelid = 'kosha.org_sso'::regclass
          AND attname IN ('protocol', 'sso_url', 'idp_certificates',
                          'sp_encryption_key', 'sp_encryption_cert')
          AND NOT attisdropped) < 5
    THEN
        ALTER TABLE kosha.org_sso
            ADD COLUMN IF NOT EXISTS protocol TEXT NOT NULL DEFAULT 'oidc',
            ADD COLUMN IF NOT EXISTS sso_url TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS idp_certificates TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS sp_encryption_key TEXT NOT NULL DEFAULT '',
            ADD COLUMN IF NOT EXISTS sp_encryption_cert TEXT NOT NULL DEFAULT '';
    END IF;
END
$$;

-- Domains an organization has registered and (once verified_at is set) proven
-- ownership of via a DNS TXT record. SSO domain rules (just-in-time accounts)
-- apply only to verified domains.
CREATE TABLE IF NOT EXISTS kosha.org_domains (
    org_id             TEXT NOT NULL REFERENCES kosha.organizations(id),
    domain             TEXT NOT NULL,
    verification_token TEXT NOT NULL,
    verified_at        TIMESTAMPTZ,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (org_id, domain)
);

-- Seen SAML assertion IDs, kept until their NotOnOrAfter (+ clock skew) passes
-- to reject replayed assertions.
CREATE TABLE IF NOT EXISTS kosha.saml_replays (
    org_id       TEXT NOT NULL REFERENCES kosha.organizations(id),
    assertion_id TEXT NOT NULL,
    expires_at   TIMESTAMPTZ NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (org_id, assertion_id)
);

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_indexes
                   WHERE schemaname = 'kosha' AND indexname = 'idx_saml_replays_expires')
    THEN
        CREATE INDEX IF NOT EXISTS idx_saml_replays_expires
            ON kosha.saml_replays (expires_at);
    END IF;
END
$$;
