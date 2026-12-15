-- CAUTION: every `ALTER TABLE ... OWNER TO` below takes an ACCESS EXCLUSIVE
-- lock on its table until this script ends: on a live instance it blocks
-- every read and write of kosha.manifests (and the rest) meanwhile, and
-- waits itself behind any open transaction on them. Run it in a quiet window
-- (no ingest, no indexer, no queries), not to fix one table: for that, use
-- the single statement the server's warning names.
--
-- 001 runs as the RDS admin (see 000_bootstrap_database.sql and Makefile's
-- db-migrate), so the schema/tables it creates end up owned by that admin —
-- not the `kosha` role the server actually connects as. But 001 is also
-- embedded into the server binary and run at boot, until kosha.schema_migrations
-- records its text (see kosha-control/src/postgres.rs), executed as `kosha`. A non-owner role
-- can't run privilege-changing statements on objects it doesn't own, so
-- ownership has to move to `kosha` itself rather than just granting it
-- access. Run once per RDS instance as admin, after 001. Safe to re-run.

ALTER SCHEMA kosha OWNER TO kosha;
ALTER TABLE kosha.namespaces OWNER TO kosha;
ALTER TABLE kosha.manifests OWNER TO kosha;
ALTER TABLE kosha.api_keys OWNER TO kosha;
ALTER TABLE kosha.retired_namespaces OWNER TO kosha;
-- Also from 001, and missing here until #426's migrations were first run
-- together: without it the server's role could not touch the table on an
-- instance migrated with `make db-migrate`, and deleting a namespace failed
-- with "permission denied for table hydration_leases".
-- An instance that ran the earlier 002 needs this file run again (the
-- server cannot do it; it warns at startup instead, see README "Upgrading").
ALTER TABLE IF EXISTS kosha.hydration_leases OWNER TO kosha;
-- 003_writer_leases.sql (#254). IF EXISTS: 002 may run before 003 on an
-- instance that has not been migrated past 001 yet.
ALTER TABLE IF EXISTS kosha.writer_leases OWNER TO kosha;
-- 004_deletion_records.sql (#347). IF EXISTS, as for 003.
ALTER TABLE IF EXISTS kosha.deletion_records OWNER TO kosha;
-- 005_usage_events.sql (#348). IF EXISTS for the same reason.
ALTER TABLE IF EXISTS kosha.usage_events OWNER TO kosha;
-- 006_orgs_users_projects.sql (#345). IF EXISTS for the same reason. Moving
-- audit_log also moves the sequence its BIGSERIAL id owns.
ALTER TABLE IF EXISTS kosha.users OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.organizations OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.org_members OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.projects OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.tenants OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.audit_log OWNER TO kosha;
-- 007_billing.sql (#349). IF EXISTS for the same reason.
ALTER TABLE IF EXISTS kosha.billing_accounts OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.billing_invoices OWNER TO kosha;
-- 008_identity_sessions.sql (#345 part 2). IF EXISTS for the same reason.
ALTER TABLE IF EXISTS kosha.user_credentials OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.auth_tokens OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.sessions OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.user_identities OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.org_sso OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.login_flows OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.api_key_creators OWNER TO kosha;
-- 009_api_key_scrub.sql (#346). IF EXISTS for the same reason.
ALTER TABLE IF EXISTS kosha.api_key_scrub OWNER TO kosha;
-- 010_namespace_lifecycle.sql (#347). IF EXISTS for the same reason.
ALTER TABLE IF EXISTS kosha.pods OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.deletion_acks OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.exports OWNER TO kosha;
-- 011_billing_ledger.sql (#349). IF EXISTS for the same reason. Moving
-- billing_plan_changes also moves the sequence its BIGSERIAL id owns.
ALTER TABLE IF EXISTS kosha.billing_plan_changes OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.billing_webhook_events OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.billing_payment_failures OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.billing_notices OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.billing_payment_methods OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.billing_jobs OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.billing_leases OWNER TO kosha;
-- 012_admin_idempotency.sql (#622). IF EXISTS for the same reason.
ALTER TABLE IF EXISTS kosha.admin_idempotency OWNER TO kosha;
-- 013_saml_and_verified_domains.sql (#546). IF EXISTS for the same reason.
ALTER TABLE IF EXISTS kosha.org_domains OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.saml_replays OWNER TO kosha;
-- 014_ip_allowlists.sql (#812)
ALTER TABLE IF EXISTS kosha.ip_allowlists OWNER TO kosha;
-- 015_ingest_placement.sql (sharding v2 P2-1)
ALTER TABLE IF EXISTS kosha.ingest_members OWNER TO kosha;
-- 016_namespace_aliases.sql (#707)
ALTER TABLE IF EXISTS kosha.namespace_aliases OWNER TO kosha;
-- 017_synonym_sets.sql (#947)
ALTER TABLE IF EXISTS kosha.synonym_sets OWNER TO kosha;
-- 018_org_network_policies.sql (#807)
ALTER TABLE IF EXISTS kosha.org_network_policies OWNER TO kosha;
-- 019_pinned_pool.sql (#808)
ALTER TABLE IF EXISTS kosha.pinned_members OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.pinned_replica_state OWNER TO kosha;
-- 022_layout_learner.sql (G2/G3 phase C)
ALTER TABLE IF EXISTS kosha.namespace_filter_stats OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.layout_namespace_state OWNER TO kosha;
ALTER TABLE IF EXISTS kosha.layout_rewrite_budget OWNER TO kosha;
-- The server's record of the migrations it applied (SCHEMA_MIGRATIONS_TABLE
-- in kosha-control/src/postgres.rs). The server creates it itself, so it is
-- normally its own already; IF EXISTS for an instance it never booted on.
ALTER TABLE IF EXISTS kosha.schema_migrations OWNER TO kosha;
