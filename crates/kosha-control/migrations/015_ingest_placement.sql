-- Sharding v2 (P2-1): multi-pod ingest placement and leaseholder address.
--
-- Additive and idempotent:
--   1. Adds nullable `holder_address` to `kosha.writer_leases` so peers and
--      query pods know which ingest pod currently owns a shard's lease (for
--      write forwarding, `/exists`, conditional writes, and strong-read tails).
--   2. Creates `kosha.ingest_members` for live ingest pod heartbeats used by
--      rendezvous placement.

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'kosha'
          AND table_name = 'writer_leases'
          AND column_name = 'holder_address'
    ) THEN
        ALTER TABLE kosha.writer_leases ADD COLUMN IF NOT EXISTS holder_address TEXT;
    END IF;
END
$$;

CREATE TABLE IF NOT EXISTS kosha.ingest_members (
    member_id     TEXT        PRIMARY KEY,
    address       TEXT        NOT NULL,
    wal_writer_id TEXT,
    expires_at    TIMESTAMPTZ NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
