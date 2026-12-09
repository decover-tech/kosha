-- Phase AB (#947): tenant-scoped user-defined synonym sets, expanded at query
-- time.
--
-- Additive and idempotent: run at boot again whenever kosha.schema_migrations
-- lacks its current text, so every statement is idempotent.

CREATE TABLE IF NOT EXISTS kosha.synonym_sets (
    tenant        TEXT   NOT NULL,
    name          TEXT   NOT NULL,
    rules_json    TEXT   NOT NULL,
    rule_count    INT    NOT NULL,
    revision      TEXT   NOT NULL,
    updated_at_ms BIGINT NOT NULL,
    PRIMARY KEY (tenant, name)
);
