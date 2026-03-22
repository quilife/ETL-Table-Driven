-- Migration 009: etl_pipeline_tags
-- Owner, domain, team, and operational metadata.
-- Enables data catalogue integration, cost attribution, on-call routing.
CREATE TABLE IF NOT EXISTS etl_pipeline_tags (
    tag_id               SERIAL PRIMARY KEY,
    pipeline_id          INT NOT NULL REFERENCES etl_pipelines (pipeline_id) ON DELETE CASCADE,
    owner_name           VARCHAR(120),
    owner_email          VARCHAR(200),
    team                 VARCHAR(100),
    domain               VARCHAR(50),
    subdomain            VARCHAR(50),
    criticality          VARCHAR(20) CHECK (criticality IN ('critical','high','medium','low')),
    data_classification  VARCHAR(20) CHECK (data_classification IN ('public','internal','confidential','restricted')),
    contains_pii         BOOLEAN DEFAULT FALSE,
    regulatory_scope     TEXT[],           -- e.g. ARRAY['GDPR','HIPAA','PCI-DSS']
    cost_centre          VARCHAR(50),
    data_catalogue_url   TEXT,
    slack_alert_channel  VARCHAR(100),
    sla_max_runtime_mins INT,
    created_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tags_pipeline ON etl_pipeline_tags (pipeline_id);
