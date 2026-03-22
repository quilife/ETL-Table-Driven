-- Migration 006: etl_source_schemas
-- Source table/file schema registry. Catches drift before data moves.
CREATE TABLE IF NOT EXISTS etl_source_schemas (
    schema_id       SERIAL PRIMARY KEY,
    pipeline_id     INT NOT NULL REFERENCES etl_pipelines (pipeline_id) ON DELETE CASCADE,
    column_name     VARCHAR(100) NOT NULL,
    expected_type   VARCHAR(30) NOT NULL,
    nullable        BOOLEAN DEFAULT TRUE,
    min_value       NUMERIC,
    max_value       NUMERIC,
    enum_allowlist  JSONB,          -- e.g. ["USD","EUR","GBP"]
    pattern_regex   VARCHAR(500),   -- e.g. ICD-10, IBAN, postcode patterns
    schema_version  VARCHAR(20) DEFAULT '1.0.0'
);
CREATE INDEX IF NOT EXISTS idx_source_schema_pipeline ON etl_source_schemas (pipeline_id);
