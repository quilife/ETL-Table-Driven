-- Migration 005: etl_run_audit
-- Full lineage and run history. No FK — audit survives pipeline deletion.
CREATE TABLE IF NOT EXISTS etl_run_audit (
    run_id            BIGSERIAL PRIMARY KEY,
    pipeline_id       INT,
    execution_engine  VARCHAR(20),
    run_started       TIMESTAMP,
    run_ended         TIMESTAMP,
    rows_extracted    BIGINT DEFAULT 0,
    rows_loaded       BIGINT DEFAULT 0,
    status            VARCHAR(20) CHECK (status IN ('success','failed','partial','dry_run')),
    error_message     TEXT,
    config_snapshot   JSONB
);
CREATE INDEX IF NOT EXISTS idx_audit_pipeline    ON etl_run_audit (pipeline_id);
CREATE INDEX IF NOT EXISTS idx_audit_run_started ON etl_run_audit (run_started DESC);
COMMENT ON TABLE etl_run_audit IS 'Immutable run history. config_snapshot enables lineage replay.';
