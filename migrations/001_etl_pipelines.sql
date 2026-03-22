-- Migration 001: etl_pipelines
-- Core pipeline definition and routing table.

CREATE TABLE IF NOT EXISTS etl_pipelines (
    pipeline_id       SERIAL PRIMARY KEY,
    pipeline_name     VARCHAR(120) UNIQUE NOT NULL,
    domain            VARCHAR(50),
    dataset_key       VARCHAR(100) NOT NULL,
    execution_engine  VARCHAR(20) NOT NULL CHECK (execution_engine IN (
                        'polars','pandas','pyspark','duckdb',
                        'sqlalchemy','dbt','bigquery','snowflake')),
    source_type       VARCHAR(30) NOT NULL,
    source_config     JSONB NOT NULL,
    target_type       VARCHAR(30) NOT NULL,
    target_config     JSONB NOT NULL,
    load_strategy     VARCHAR(20) NOT NULL CHECK (load_strategy IN (
                        'append','merge','upsert','overwrite','delta-merge')),
    is_incremental    BOOLEAN DEFAULT FALSE,
    watermark_column  VARCHAR(100),
    active            BOOLEAN DEFAULT TRUE,
    created_at        TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at        TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_pipelines_domain  ON etl_pipelines (domain);
CREATE INDEX IF NOT EXISTS idx_pipelines_active  ON etl_pipelines (active);

COMMENT ON TABLE  etl_pipelines IS 'Master pipeline registry — one row per pipeline.';
COMMENT ON COLUMN etl_pipelines.source_config IS 'JSONB: connection/path/format details for the source.';
COMMENT ON COLUMN etl_pipelines.target_config IS 'JSONB: table, write mode, merge keys for the target.';
COMMENT ON COLUMN etl_pipelines.watermark_column IS 'Column used to track incremental load progress.';
