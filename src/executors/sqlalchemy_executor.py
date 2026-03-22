from __future__ import annotations

import logging
import polars as pl
from typing import Any

from src.executors.base_executor import BaseExecutor
from src.infrastructure.models import PipelineConfig

logger = logging.getLogger(__name__)


class SQLAlchemyExecutor(BaseExecutor):
    def __init__(self, config: PipelineConfig) -> None:
        super().__init__(config)
        import os
        from sqlalchemy import create_engine
        db_url = config.source_config.get(
            "db_url") or os.environ.get("ETL_SOURCE_DB_URL", "")
        self._engine = create_engine(db_url)

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        from sqlalchemy import text
        import pandas as pd
        query = source_config.get(
            "query") or f"SELECT * FROM {source_config.get('schema', 'public')}.{source_config['table']}"
        with self._engine.connect() as conn:
            pdf = pd.read_sql(text(query), conn)
        return pl.from_pandas(pdf)

    def write_append(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write(df, target_config, "append")

    def write_overwrite(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write(df, target_config, "replace")

    def write_merge(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write(df, target_config, "append")

    def write_upsert(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write(df, target_config, "append")

    def write_delta_merge(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write(df, target_config, "append")

    def _write(self, df: pl.DataFrame, cfg: dict, if_exists: str) -> None:
        import os
        from sqlalchemy import create_engine
        db_url = cfg.get("db_url") or os.environ.get("ETL_TARGET_DB_URL", "")
        engine = create_engine(db_url)
        df.to_pandas().to_sql(cfg["table"], engine, schema=cfg.get(
            "schema", "public"), if_exists=if_exists, index=False)

    def apply_expression(self, df: pl.DataFrame, target_col: str, expression: str) -> pl.DataFrame:
        logger.warning(
            f"SQLAlchemyExecutor: apply_expression deferred to Polars fallback.")
        from src.executors.polars_executor import _parse_polars_expr
        try:
            return df.with_columns(_parse_polars_expr(expression, df.columns).alias(target_col))
        except Exception:
            return df
