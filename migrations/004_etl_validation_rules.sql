-- Migration 004: etl_validation_rules
CREATE TABLE IF NOT EXISTS etl_validation_rules (
    validation_id  SERIAL PRIMARY KEY,
    pipeline_id    INT NOT NULL REFERENCES etl_pipelines (pipeline_id) ON DELETE CASCADE,
    rule_name      VARCHAR(100),
    column_name    VARCHAR(100),
    condition      TEXT NOT NULL,
    severity       VARCHAR(10) DEFAULT 'error' CHECK (severity IN ('error','warn'))
);
CREATE INDEX IF NOT EXISTS idx_validation_pipeline ON etl_validation_rules (pipeline_id);
COMMENT ON COLUMN etl_validation_rules.severity IS 'error = halts pipeline; warn = logs and continues.';
