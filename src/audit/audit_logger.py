from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any

from src.infrastructure.models import (
    AuditResult,
    DataQualityResult,
    MaskingAuditEntry,
)

logger = logging.getLogger(__name__)


class AuditLogger:
    """
    Writes audit records to the config store.
    Currently uses DuckDB tables; swap the writer for PostgreSQL in production.
    """

    def __init__(self, conn: Any | None = None) -> None:
        """
        conn: a DuckDB connection (or compatible cursor).
        If None, audit records are only logged to stdout.
        """
        self._conn = conn
        if conn:
            self._bootstrap_audit_tables()

    def _bootstrap_audit_tables(self) -> None:
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS etl_run_audit (
                run_id            BIGINT,
                pipeline_id       INTEGER,
                execution_engine  VARCHAR,
                run_started       TIMESTAMP,
                run_ended         TIMESTAMP,
                rows_extracted    BIGINT,
                rows_loaded       BIGINT,
                status            VARCHAR,
                error_message     VARCHAR,
                config_snapshot   VARCHAR
            )
        """)
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS etl_data_quality_results (
                dq_id                  BIGINT,
                run_id                 BIGINT,
                pipeline_id            INTEGER,
                validation_id          INTEGER,
                rule_name              VARCHAR,
                rows_evaluated         BIGINT,
                rows_passed            BIGINT,
                rows_failed            BIGINT,
                pass_rate_pct          DOUBLE,
                sample_failing_values  VARCHAR,
                evaluated_at           TIMESTAMP
            )
        """)
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS etl_masking_audit (
                masking_audit_id       BIGINT,
                run_id                 BIGINT,
                pipeline_id            INTEGER,
                source_column          VARCHAR,
                target_column          VARCHAR,
                mask_strategy_applied  VARCHAR,
                pii_classification     VARCHAR,
                rows_masked            BIGINT,
                rows_null_skipped      BIGINT,
                framework_version      VARCHAR,
                masked_at              TIMESTAMP
            )
        """)

    # ─────────────────────────────────────────────

    def log_run(self, result: AuditResult) -> None:
        logger.info(
            f"[Audit] pipeline_id={result.pipeline_id} status={result.status} "
            f"extracted={result.rows_extracted} loaded={result.rows_loaded} "
            f"engine={result.execution_engine}"
        )
        if not self._conn:
            return
        self._conn.execute(
            """INSERT INTO etl_run_audit VALUES (?,?,?,?,?,?,?,?,?,?)""",
            [
                result.run_id or _next_id(),
                result.pipeline_id,
                result.execution_engine,
                result.run_started,
                result.run_ended or datetime.now(timezone.utc),
                result.rows_extracted,
                result.rows_loaded,
                result.status,
                result.error_message,
                json.dumps(result.config_snapshot),
            ],
        )

    def log_dq_results(self, results: list[DataQualityResult]) -> None:
        for dq in results:
            logger.debug(
                f"[DQ] rule={dq.rule_name} pass_rate={dq.pass_rate_pct:.1f}% "
                f"failed={dq.rows_failed}/{dq.rows_evaluated}"
            )
            if not self._conn:
                continue
            self._conn.execute(
                """INSERT INTO etl_data_quality_results VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                [
                    _next_id(), dq.run_id, dq.pipeline_id, dq.validation_id,
                    dq.rule_name, dq.rows_evaluated, dq.rows_passed, dq.rows_failed,
                    dq.pass_rate_pct, json.dumps(dq.sample_failing_values),
                    datetime.now(timezone.utc),
                ],
            )

    def log_masking(self, entries: list[MaskingAuditEntry]) -> None:
        for entry in entries:
            logger.debug(
                f"[Masking] col={entry.source_column}→{entry.target_column} "
                f"strategy={entry.mask_strategy_applied} masked={entry.rows_masked}"
            )
            if not self._conn:
                continue
            self._conn.execute(
                """INSERT INTO etl_masking_audit VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                [
                    _next_id(), entry.run_id, entry.pipeline_id,
                    entry.source_column, entry.target_column,
                    entry.mask_strategy_applied, entry.pii_classification,
                    entry.rows_masked, entry.rows_null_skipped,
                    entry.framework_version, datetime.now(timezone.utc),
                ],
            )


_counter = 0


def _next_id() -> int:
    global _counter
    _counter += 1
    return _counter
