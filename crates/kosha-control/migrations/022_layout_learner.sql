-- G2/G3 phase C: the layout learner's shared state (design §6.1).
--
-- Additive and idempotent: run at boot again whenever kosha.schema_migrations
-- lacks its current text, so every statement is idempotent. Only new tables;
-- nothing existing is altered. With KOSHA_LAYOUT_COMPACTION off (the default)
-- nothing reads or writes them.
--
-- Evidence: per (namespace, learner day, kind, field) additive counters that
-- query pods flush every few minutes (`kosha_control::layout_evidence`).
-- `day` is the learner day index (unix ms / KOSHA_LAYOUT_LEARN_DAY_SECS);
-- kind 0 = namespace totals, 1 = field (or `sort:<field>`), 2 = field pair,
-- 3 = freshly flushed bytes entering compaction. Rows older than
-- KOSHA_LAYOUT_LEARN_RETENTION_DAYS (default 30) are deleted in batches.
CREATE TABLE IF NOT EXISTS kosha.namespace_filter_stats (
    namespace    TEXT             NOT NULL,
    day          BIGINT           NOT NULL,
    kind         SMALLINT         NOT NULL,
    field        TEXT             NOT NULL,
    queries      BIGINT           NOT NULL DEFAULT 0,
    opens        BIGINT           NOT NULL DEFAULT 0,
    wasted_opens BIGINT           NOT NULL DEFAULT 0,
    docs_matched BIGINT           NOT NULL DEFAULT 0,
    docs_total   BIGINT           NOT NULL DEFAULT 0,
    open_ms      DOUBLE PRECISION NOT NULL DEFAULT 0,
    bytes        BIGINT           NOT NULL DEFAULT 0,
    updated_at   TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (namespace, day, kind, field)
);

-- "Namespaces with evidence in the window" (kind 0) and retention by day.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_indexes
                   WHERE schemaname = 'kosha' AND indexname = 'idx_namespace_filter_stats_kind_day')
    THEN
        CREATE INDEX IF NOT EXISTS idx_namespace_filter_stats_kind_day
            ON kosha.namespace_filter_stats (kind, day, namespace);
    END IF;
END
$$;

-- Per-namespace learner state (JSON: streak, challenger, applied score, last
-- evaluation) and the namespace's last throttled rewrite.
CREATE TABLE IF NOT EXISTS kosha.layout_namespace_state (
    namespace       TEXT        PRIMARY KEY,
    learner_state   TEXT,
    last_rewrite_at TIMESTAMPTZ,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The cluster-wide rewrite token bucket (one row, scope 'global').
CREATE TABLE IF NOT EXISTS kosha.layout_rewrite_budget (
    scope       TEXT             PRIMARY KEY,
    tokens      DOUBLE PRECISION NOT NULL,
    refilled_at TIMESTAMPTZ      NOT NULL
);
