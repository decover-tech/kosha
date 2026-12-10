-- Allow organization-scoped client IP allowlists alongside tenant- and
-- key-scoped lists (#812). Safe to re-run: drops whatever check constraint
-- Postgres generated on `kosha.ip_allowlists` and installs the named check.
DO $$
DECLARE
    c RECORD;
BEGIN
    FOR c IN
        SELECT conname
        FROM pg_constraint
        WHERE conrelid = 'kosha.ip_allowlists'::regclass
          AND contype = 'c'
    LOOP
        EXECUTE format('ALTER TABLE kosha.ip_allowlists DROP CONSTRAINT %I', c.conname);
    END LOOP;
END $$;

ALTER TABLE kosha.ip_allowlists
    ADD CONSTRAINT ip_allowlists_scope_check
    CHECK (scope IN ('org', 'tenant', 'key'));
