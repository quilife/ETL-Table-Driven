-- Migration 008: etl_masking_audit
-- Immutable PII protection trail. Satisfies GDPR Art.30, HIPAA, PCI-DSS.
CREATE TABLE IF NOT EXISTS etl_masking_audit (
    masking_audit_id       BIGSERIAL PRIMARY KEY,
    run_id                 BIGINT NOT NULL,
    pipeline_id            INT NOT NULL,
    source_column          VARCHAR(100) NOT NULL,
    target_column          VARCHAR(100) NOT NULL,
    mask_strategy_applied  VARCHAR(30) NOT NULL,
    pii_classification     VARCHAR(30),  -- PAN | SSN | DOB | NAME | EMAIL | PHONE | SALARY
    rows_masked            BIGINT DEFAULT 0,
    rows_null_skipped      BIGINT DEFAULT 0,
    framework_version      VARCHAR(20) DEFAULT '1.0.0',
    masked_at              TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
-- IMMUTABLE: no UPDATE or DELETE ever issued on this table.
CREATE INDEX IF NOT EXISTS idx_masking_run_id   ON etl_masking_audit (run_id);
CREATE INDEX IF NOT EXISTS idx_masking_pipeline ON etl_masking_audit (pipeline_id);
