-- Migration 002: etl_column_mappings
-- Column rename, type cast, and PII masking metadata.

CREATE TABLE IF NOT EXISTS etl_column_mappings (
    mapping_id     SERIAL PRIMARY KEY,
    pipeline_id    INT NOT NULL REFERENCES etl_pipelines (pipeline_id) ON DELETE CASCADE,
    source_column  VARCHAR(100) NOT NULL,
    target_column  VARCHAR(100) NOT NULL,
    is_pii         BOOLEAN DEFAULT FALSE,
    mask_strategy  VARCHAR(30) CHECK (mask_strategy IN ('hash_sha256','mask_last4','redact','pseudonym','none')),
    cast_type      VARCHAR(20) CHECK (cast_type IN ('date','float','int','string','bool')),
    default_value  TEXT
);

CREATE INDEX IF NOT EXISTS idx_col_mappings_pipeline ON etl_column_mappings (pipeline_id);

COMMENT ON TABLE  etl_column_mappings IS 'Per-column rename, cast, and PII masking rules.';
COMMENT ON COLUMN etl_column_mappings.mask_strategy IS 'hash_sha256 | mask_last4 | redact | pseudonym | none';
