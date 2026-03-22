from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field, model_validator


# ─────────────────────────────────────────────
# 1. etl_pipelines
# ─────────────────────────────────────────────

VALID_ENGINES = frozenset(
    {"polars", "pandas", "pyspark", "duckdb",
        "sqlalchemy", "dbt", "bigquery", "snowflake"}
)
VALID_LOAD_STRATEGIES = frozenset(
    {"append", "merge", "upsert", "overwrite", "delta-merge"})


class PipelineConfig(BaseModel):
    pipeline_id: int
    pipeline_name: str
    domain: str | None = None
    dataset_key: str
    execution_engine: str
    source_type: str
    source_config: dict[str, Any]
    target_type: str
    target_config: dict[str, Any]
    load_strategy: str
    is_incremental: bool = False
    watermark_column: str | None = None
    active: bool = True
    created_at: datetime | None = None
    updated_at: datetime | None = None

    # Populated by the runner after loading sub-configs
    column_mappings: list[ColumnMappingConfig] = Field(default_factory=list)
    transform_rules: list[TransformRuleConfig] = Field(default_factory=list)
    validation_rules: list[ValidationRuleConfig] = Field(default_factory=list)

    @model_validator(mode="after")
    def check_engine_and_strategy(self) -> "PipelineConfig":
        if self.execution_engine not in VALID_ENGINES:
            raise ValueError(
                f"execution_engine '{self.execution_engine}' is invalid. "
                f"Choose from: {sorted(VALID_ENGINES)}"
            )
        if self.load_strategy not in VALID_LOAD_STRATEGIES:
            raise ValueError(
                f"load_strategy '{self.load_strategy}' is invalid. "
                f"Choose from: {sorted(VALID_LOAD_STRATEGIES)}"
            )
        if self.is_incremental and not self.watermark_column:
            raise ValueError(
                "is_incremental=True requires watermark_column to be set.")
        return self


# ─────────────────────────────────────────────
# 2. etl_column_mappings
# ─────────────────────────────────────────────

VALID_MASK_STRATEGIES = frozenset(
    {"hash_sha256", "mask_last4", "redact", "pseudonym", "none"})
VALID_CAST_TYPES = frozenset({"date", "float", "int", "string", "bool"})


class ColumnMappingConfig(BaseModel):
    mapping_id: int
    pipeline_id: int
    source_column: str
    target_column: str
    is_pii: bool = False
    mask_strategy: str | None = None
    cast_type: str | None = None
    default_value: str | None = None

    @model_validator(mode="after")
    def check_mask(self) -> "ColumnMappingConfig":
        if self.mask_strategy and self.mask_strategy not in VALID_MASK_STRATEGIES:
            raise ValueError(f"mask_strategy '{self.mask_strategy}' invalid.")
        if self.cast_type and self.cast_type not in VALID_CAST_TYPES:
            raise ValueError(f"cast_type '{self.cast_type}' invalid.")
        if self.is_pii and not self.mask_strategy:
            raise ValueError(
                f"Column '{self.source_column}' is marked is_pii=True but has no mask_strategy."
            )
        return self


class TransformRuleConfig(BaseModel):
    rule_id: int
    pipeline_id: int
    target_column: str
    expression: str
    priority: int = 10
    engine_filter: str | None = None  # None = universal; 'pyspark' = Spark only


# ─────────────────────────────────────────────
# 4. etl_validation_rules
# ─────────────────────────────────────────────

VALID_SEVERITIES = frozenset({"error", "warn"})


class ValidationRuleConfig(BaseModel):
    validation_id: int
    pipeline_id: int
    rule_name: str | None = None
    column_name: str | None = None
    condition: str
    severity: str = "error"

    @model_validator(mode="after")
    def check_severity(self) -> "ValidationRuleConfig":
        if self.severity not in VALID_SEVERITIES:
            raise ValueError(
                f"severity must be 'error' or 'warn', got '{self.severity}'.")
        return self


# ─────────────────────────────────────────────
# 5. etl_run_audit
# ─────────────────────────────────────────────

class AuditResult(BaseModel):
    run_id: int | None = None
    pipeline_id: int
    execution_engine: str
    run_started: datetime
    run_ended: datetime | None = None
    rows_extracted: int = 0
    rows_loaded: int = 0
    status: str = "success"          # success | failed | partial
    error_message: str | None = None
    config_snapshot: dict[str, Any] = Field(default_factory=dict)


# ─────────────────────────────────────────────
# 6. etl_source_schemas
# ─────────────────────────────────────────────

class SourceSchemaConfig(BaseModel):
    schema_id: int
    pipeline_id: int
    column_name: str
    expected_type: str
    nullable: bool = True
    min_value: float | None = None
    max_value: float | None = None
    enum_allowlist: list[str] | None = None
    pattern_regex: str | None = None
    schema_version: str = "1.0.0"


# ─────────────────────────────────────────────
# 7. etl_data_quality_results
# ─────────────────────────────────────────────

class DataQualityResult(BaseModel):
    dq_id: int | None = None
    run_id: int
    pipeline_id: int
    validation_id: int
    rule_name: str | None = None
    rows_evaluated: int = 0
    rows_passed: int = 0
    rows_failed: int = 0
    pass_rate_pct: float = 0.0
    sample_failing_values: list[Any] = Field(default_factory=list)
    evaluated_at: datetime | None = None


# ─────────────────────────────────────────────
# 8. etl_masking_audit
# ─────────────────────────────────────────────

class MaskingAuditEntry(BaseModel):
    masking_audit_id: int | None = None
    run_id: int
    pipeline_id: int
    source_column: str
    target_column: str
    mask_strategy_applied: str
    # PAN | SSN | DOB | NAME | EMAIL | PHONE | SALARY
    pii_classification: str | None = None
    rows_masked: int = 0
    rows_null_skipped: int = 0
    framework_version: str = "1.0.0"
    masked_at: datetime | None = None


# ─────────────────────────────────────────────
# 9. etl_pipeline_tags
# ─────────────────────────────────────────────

class PipelineTagConfig(BaseModel):
    tag_id: int | None = None
    pipeline_id: int
    owner_name: str | None = None
    owner_email: str | None = None
    team: str | None = None
    domain: str | None = None
    subdomain: str | None = None
    criticality: str | None = None           # critical | high | medium | low
    # public | internal | confidential | restricted
    data_classification: str | None = None
    contains_pii: bool = False
    regulatory_scope: list[str] = Field(
        default_factory=list)  # ['GDPR','HIPAA','PCI-DSS']
    cost_centre: str | None = None
    data_catalogue_url: str | None = None
    slack_alert_channel: str | None = None
    sla_max_runtime_mins: int | None = None
