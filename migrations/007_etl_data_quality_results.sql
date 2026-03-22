-- Migration 007: etl_data_quality_results
-- Per-run, per-rule validation outcomes. Powers DQ dashboards.
CREATE TABLE IF NOT EXISTS etl_data_quality_results (
    dq_id                  BIGSERIAL PRIMARY KEY,
    run_id                 BIGINT NOT NULL,
    pipeline_id            INT NOT NULL,
    validation_id          INT NOT NULL,
    rule_name              VARCHAR(100),
    rows_evaluated         BIGINT DEFAULT 0,
    rows_passed            BIGINT DEFAULT 0,
    rows_failed            BIGINT DEFAULT 0,
    pass_rate_pct          NUMERIC(8,4) DEFAULT 0,
    sample_failing_values  JSONB,
    evaluated_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_dq_run_id     ON etl_data_quality_results (run_id);
CREATE INDEX IF NOT EXISTS idx_dq_pipeline   ON etl_data_quality_results (pipeline_id);
COMMENT ON COLUMN etl_data_quality_results.sample_failing_values IS 'Up to 10 sample failing values for DQ debugging.';
