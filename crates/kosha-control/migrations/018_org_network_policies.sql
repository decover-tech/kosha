-- Per-organization private networking policy (#807).
-- When `private_only` is true, tenant-key requests for any tenant in this org
-- must arrive through a private endpoint (AWS PrivateLink / GCP PSC) and, when
-- `allowed_vpce_ids` is non-empty, carry one of the allowlisted AWS VPC
-- endpoint IDs parsed from PROXY protocol v2 TLV 0xEA subtype 0x01.
CREATE TABLE IF NOT EXISTS kosha.org_network_policies (
    org_id           TEXT        PRIMARY KEY REFERENCES kosha.organizations(org_id) ON DELETE CASCADE,
    private_only     BOOLEAN     NOT NULL DEFAULT FALSE,
    allowed_vpce_ids TEXT[]      NOT NULL DEFAULT '{}',
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
