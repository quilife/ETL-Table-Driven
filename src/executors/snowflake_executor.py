from __future__ import annotations

import logging
import polars as pl
import pandas as pd
from typing import Any

from dotenv import load_dotenv
from src.executors.base_executor import BaseExecutor
from src.infrastructure.models import PipelineConfig

load_dotenv()
logger = logging.getLogger(__name__)


class SnowflakeExecutor(BaseExecutor):
    _conn = None

    def __init__(self, config: PipelineConfig) -> None:
        super().__init__(config)

    def _get_conn(self):
        if SnowflakeExecutor._conn is None:
            import os
            import snowflake.connector
            SnowflakeExecutor._conn = snowflake.connector.connect(
                account=os.environ["SNOWFLAKE_ACCOUNT"],
                user=os.environ["SNOWFLAKE_USER"],
                password=os.environ["SNOWFLAKE_PASSWORD"],
            )
            logger.info(
                "[Snowflake] Connection initialised (lazy, singleton).")
        return SnowflakeExecutor._conn

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        conn = self._get_conn()
        query = source_config.get("query") or (
            f"SELECT * FROM {source_config['database']}.{source_config['schema']}.{source_config['table']}"
        )
        cur = conn.cursor()
        cur.execute(query)
        df = pd.DataFrame(cur.fetchall(), columns=[
                          d[0] for d in cur.description])
        return pl.from_pandas(df)

    def write_append(self, df, cfg): self._write_sf(df, cfg)
    def write_overwrite(self, df, cfg): self._write_sf(df, cfg)
    def write_merge(self, df, cfg): self._write_sf(df, cfg)
    def write_upsert(self, df, cfg): self._write_sf(df, cfg)
    def write_delta_merge(self, df, cfg): self._write_sf(df, cfg)

    def _write_sf(self, df: pl.DataFrame, cfg: dict) -> None:
        from snowflake.connector.pandas_tools import write_pandas
        conn = self._get_conn()
        write_pandas(conn, df.to_pandas(
        ), cfg["table"], database=cfg["database"], schema=cfg["schema"])

    def apply_expression(self, df: pl.DataFrame, target_col: str, expression: str) -> pl.DataFrame:
        from src.executors.polars_executor import _parse_polars_expr
        try:
            return df.with_columns(_parse_polars_expr(expression, df.columns).alias(target_col))
        except Exception:
            return df
