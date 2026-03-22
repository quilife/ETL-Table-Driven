-- Migration 003: etl_transform_rules
CREATE TABLE IF NOT EXISTS etl_transform_rules (
    rule_id        SERIAL PRIMARY KEY,
    pipeline_id    INT NOT NULL REFERENCES etl_pipelines (pipeline_id) ON DELETE CASCADE,
    target_column  VARCHAR(100) NOT NULL,
    expression     TEXT NOT NULL,
    priority       INT DEFAULT 10,
    engine_filter  VARCHAR(20)
);
CREATE INDEX IF NOT EXISTS idx_transform_pipeline ON etl_transform_rules (pipeline_id);
COMMENT ON COLUMN etl_transform_rules.priority      IS 'Lower value = runs first. Enables chained expression dependencies.';
COMMENT ON COLUMN etl_transform_rules.engine_filter IS 'NULL = universal. Set to engine key to restrict to one engine.';
