from __future__ import annotations

import logging
from abc import ABC
from datetime import datetime, timezone
from typing import Any

import polars as pl

from src.audit.audit_logger import AuditLogger
from src.chains.transformation_chain import TransformationChain
from src.chains.validation_chain import ValidationChain, ValidationError
from src.core.engine_factory import EngineFactory
from src.infrastructure.config_repository import ConfigRepository
from src.infrastructure.models import (
    AuditResult,
    MaskingAuditEntry,
    PipelineConfig,
)
from src.strategies.load_strategy import get_load_strategy
from src.strategies.mask_strategy import get_mask_strategy

logger = logging.getLogger(__name__)


class BaseETLRunner(ABC):
    """
    Fixed 6-step ETL pipeline runner.
    Subclass to customise individual steps; never override run().
    """

    def __init__(
        self,
        repo: ConfigRepository,
        audit_logger: AuditLogger | None = None,
    ) -> None:
        self.repo = repo
        self.audit_logger = audit_logger or AuditLogger()

    # ─────────────────────────────────────────────────────────────────────
    # PUBLIC — FINAL — do not override
    # ─────────────────────────────────────────────────────────────────────

    def run(self, pipeline_name: str) -> AuditResult:
        """Execute the 6-step pipeline. FINAL — sequence cannot be changed."""
        started = datetime.now(timezone.utc)
        result = AuditResult(
            pipeline_id=0,
            execution_engine="unknown",
            run_started=started,
            status="failed",
        )

        try:
            # ── Load config ────────────────────────────────────────────
            logger.info(f"▶ Pipeline: {pipeline_name}")
            config = self.repo.get_pipeline(pipeline_name)
            config.column_mappings = self.repo.get_column_mappings(
                config.pipeline_id)
            config.transform_rules = self.repo.get_transform_rules(
                config.pipeline_id)
            config.validation_rules = self.repo.get_validation_rules(
                config.pipeline_id)

            result.pipeline_id = config.pipeline_id
            result.execution_engine = config.execution_engine
            result.config_snapshot = config.model_dump(
                exclude={"column_mappings", "transform_rules", "validation_rules"})

            executor = EngineFactory.create(config)

            # ── Step 1: Extract ────────────────────────────────────────
            logger.info("  [1/6] Extract")
            df = self.extract(config, executor)
            result.rows_extracted = len(df)

            # ── Step 2: Map & Cast (incl. PII masking) ─────────────────
            logger.info("  [2/6] Map & Cast")
            df, masking_entries = self.map_and_cast(df, config)

            # ── Step 3: Transform ──────────────────────────────────────
            logger.info("  [3/6] Transform")
            df = self.transform(df, config, executor)

            # ── Step 4: Validate ───────────────────────────────────────
            logger.info("  [4/6] Validate")
            dq_results = self.validate(df, config)

            # ── Step 5: Load ───────────────────────────────────────────
            logger.info("  [5/6] Load")
            self.load(df, config, executor)
            result.rows_loaded = len(df)

            # ── Step 6: Audit ──────────────────────────────────────────
            logger.info("  [6/6] Audit")
            result.status = "success"
            result.run_ended = datetime.now(timezone.utc)
            self.audit_logger.log_run(result)
            self.audit_logger.log_dq_results(
                [dq.model_copy(update={"run_id": result.run_id or 0})
                 for dq in dq_results]
            )
            self.audit_logger.log_masking(masking_entries)

            logger.info(
                f"✓ Pipeline '{pipeline_name}' complete — {result.rows_loaded} rows loaded.")

        except ValidationError as exc:
            result.status = "failed"
            result.error_message = str(exc)
            result.run_ended = datetime.now(timezone.utc)
            self.audit_logger.log_run(result)
            logger.error(
                f"✗ Pipeline '{pipeline_name}' FAILED (validation): {exc}")
            raise

        except Exception as exc:
            result.status = "failed"
            result.error_message = str(exc)
            result.run_ended = datetime.now(timezone.utc)
            self.audit_logger.log_run(result)
            logger.exception(f"✗ Pipeline '{pipeline_name}' FAILED: {exc}")
            raise

        return result

    # ─────────────────────────────────────────────────────────────────────
    # OVERRIDABLE STEPS
    # ─────────────────────────────────────────────────────────────────────

    def extract(self, config: PipelineConfig, executor) -> pl.DataFrame:
        """Step 1 — Read from source. Override for custom extraction logic."""
        df = executor.read(config.source_config)
        if config.is_incremental and config.watermark_column:
            df = self._apply_watermark_filter(df, config)
        return df

    def map_and_cast(
        self, df: pl.DataFrame, config: PipelineConfig
    ) -> tuple[pl.DataFrame, list[MaskingAuditEntry]]:
        """
        Step 2 — Rename columns, cast types, apply PII masking.
        Returns (transformed_df, masking_audit_entries).
        Masking is column-level; NOT a separate pipeline stage.
        """
        masking_entries: list[MaskingAuditEntry] = []
        # reuse if already created; fine for mapping step
        executor = EngineFactory.create(config)

        for mapping in config.column_mappings:
            src = mapping.source_column
            tgt = mapping.target_column

            if src not in df.columns:
                logger.warning(
                    f"  Source column '{src}' not found — skipping.")
                continue

            # Rename
            if src != tgt:
                df = df.rename({src: tgt})

            # Cast
            if mapping.cast_type:
                df = executor.cast_column(df, tgt, mapping.cast_type)

            # Default value for nulls
            if mapping.default_value is not None:
                df = df.with_columns(
                    pl.col(tgt).fill_null(pl.lit(mapping.default_value))
                )

            # PII Masking (Strategy pattern)
            if mapping.is_pii and mapping.mask_strategy and mapping.mask_strategy != "none":
                strategy = get_mask_strategy(mapping.mask_strategy)
                null_count = df[tgt].null_count()
                df = df.with_columns(
                    pl.col(tgt).map_elements(
                        strategy.mask, return_dtype=pl.Utf8)
                )
                rows_masked = len(df) - null_count
                masking_entries.append(
                    MaskingAuditEntry(
                        run_id=0,  # filled by audit step
                        pipeline_id=config.pipeline_id,
                        source_column=src,
                        target_column=tgt,
                        mask_strategy_applied=mapping.mask_strategy,
                        rows_masked=rows_masked,
                        rows_null_skipped=null_count,
                    )
                )

        return df, masking_entries

    def transform(
        self, df: pl.DataFrame, config: PipelineConfig, executor
    ) -> pl.DataFrame:
        """
        Step 3 — Apply expression-based transform rules.
        Chain of Responsibility with engine_filter and priority ordering.
        """
        if not config.transform_rules:
            return df

        chain = TransformationChain(
            config.transform_rules, config.execution_engine)
        data = df.to_dict(as_series=False)
        data = chain.apply(data)

        # For rules that need engine-native expressions, delegate to executor
        for rule in sorted(config.transform_rules, key=lambda r: r.priority):
            if rule.engine_filter and rule.engine_filter != config.execution_engine:
                continue
            if rule.target_column not in data or data[rule.target_column] == [rule.expression] * len(df):
                # Chain returned placeholder — executor handles it natively
                try:
                    df = executor.apply_expression(
                        df, rule.target_column, rule.expression)
                except Exception as exc:
                    logger.warning(
                        f"  Executor expression '{rule.expression}' failed: {exc}")
                continue

        # Rebuild df from chain-modified data
        try:
            df = pl.DataFrame(data)
        except Exception as exc:
            logger.warning(
                f"  Could not rebuild df from chain data: {exc} — using pre-chain df")

        return df

    def validate(
        self, df: pl.DataFrame, config: PipelineConfig
    ) -> list:
        """
        Step 4 — Run validation rules.
        severity=error halts; severity=warn logs and continues.
        Returns list of DataQualityResult.
        """
        if not config.validation_rules:
            return []

        chain = ValidationChain(config.validation_rules)
        data = df.to_dict(as_series=False)
        validation_result = chain.run(data, config.pipeline_id)
        return validation_result.dq_results

    def load(self, df: pl.DataFrame, config: PipelineConfig, executor) -> None:
        """Step 5 — Write to target using the configured load strategy."""
        strategy = get_load_strategy(config.load_strategy)
        strategy.execute(df, config.target_config, executor)

    def audit(self, *args, **kwargs):
        """Step 6 is handled inline in run(). This hook is reserved for subclass extension."""
        pass

    # ─────────────────────────────────────────────────────────────────────
    # INTERNAL HELPERS
    # ─────────────────────────────────────────────────────────────────────

    def _apply_watermark_filter(self, df: pl.DataFrame, config: PipelineConfig) -> pl.DataFrame:
        """
        Filter to rows where watermark_column > last_watermark.
        In production, last_watermark is read from etl_run_audit.
        Here we expose it as a hook; subclasses can override.
        """
        watermark_col = config.watermark_column
        last_watermark = self._get_last_watermark(config)
        if last_watermark is None or watermark_col not in df.columns:
            return df
        logger.info(
            f"  Incremental filter: {watermark_col} > {last_watermark}")
        return df.filter(pl.col(watermark_col) > pl.lit(last_watermark))

    def _get_last_watermark(self, config: PipelineConfig) -> Any | None:
        """Override to return the last watermark from the audit store."""
        return None


# ─────────────────────────────────────────────
# Concrete default runner — no customisation
# ─────────────────────────────────────────────

class ETLRunner(BaseETLRunner):
    """
    Drop-in concrete runner. Uses default implementations for all 6 steps.
    Suitable for most pipelines; subclass BaseETLRunner for custom behaviour.
    """
    ...
