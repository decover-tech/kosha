-- Per-API-key document-level security (mandatory_filter) and field-level
-- security (excluded_fields) (#991).
ALTER TABLE kosha.api_keys
    ADD COLUMN IF NOT EXISTS mandatory_filter JSONB,
    ADD COLUMN IF NOT EXISTS excluded_fields TEXT[];
