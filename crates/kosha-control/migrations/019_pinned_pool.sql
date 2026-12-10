-- Dedicated pinned query pool membership and per-replica readiness state (#808).
-- Pinned pods (`KOSHA_QUERY_POOL=pinned`) heartbeat their reachable address and
-- disk cache capacity into `kosha.pinned_members`; rendezvous placement assigns
-- each pinned namespace to its top-N live members. Per-replica warm readiness
-- and observed QPS are stored in `kosha.pinned_replica_state` for `/metadata`,
-- `/stats`, and shared-pod routing.
CREATE TABLE IF NOT EXISTS kosha.pinned_members (
    member_id      TEXT        PRIMARY KEY,
    address        TEXT        NOT NULL,
    capacity_bytes BIGINT      NOT NULL DEFAULT 0,
    used_bytes     BIGINT      NOT NULL DEFAULT 0,
    expires_at     TIMESTAMPTZ NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS kosha.pinned_replica_state (
    namespace        TEXT             NOT NULL,
    member_id        TEXT             NOT NULL,
    ready            BOOLEAN          NOT NULL DEFAULT FALSE,
    manifest_version BIGINT           NOT NULL DEFAULT 0,
    qps              DOUBLE PRECISION NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (namespace, member_id)
);
