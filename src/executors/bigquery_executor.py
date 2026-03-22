from __future__ import annotations

import logging
import polars as pl
from typing import Any

from src.executors.base_executor import BaseExecutor
from src.infrastructure.models import PipelineConfig

logger = logging.getLogger(__name__)


class BigQueryExecutor(BaseExecutor):
    _client = None  # Lazy init

    def __init__(self, config: PipelineConfig) -> None:
        super().__init__(config)

    def _get_client(self):
        if BigQueryExecutor._client is None:
            from google.cloud import bigquery
            BigQueryExecutor._client = bigquery.Client()
            logger.info("[BigQuery] Client initialised (lazy, singleton).")
        return BigQueryExecutor._client

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        client = self._get_client()
        query = source_config.get("query") or (
            f"SELECT * FROM `{source_config['project']}.{source_config['dataset']}.{source_config['table']}`"
        )
        return pl.from_pandas(client.query(query).to_dataframe())

    def write_append(self, df: pl.DataFrame, cfg: dict) -> None:
        self._write_bq(df, cfg, "WRITE_APPEND")

    def write_overwrite(self, df: pl.DataFrame, cfg: dict) -> None:
        self._write_bq(df, cfg, "WRITE_TRUNCATE")

    def write_merge(self, df: pl.DataFrame, cfg: dict) -> None:
        self._write_bq(df, cfg, "WRITE_APPEND")

    def write_upsert(self, df: pl.DataFrame, cfg: dict) -> None:
        self._write_bq(df, cfg, "WRITE_APPEND")

    def write_delta_merge(self, df: pl.DataFrame, cfg: dict) -> None:
        self._write_bq(df, cfg, "WRITE_APPEND")

    def _write_bq(self, df: pl.DataFrame, cfg: dict, disposition: str) -> None:
        from google.cloud import bigquery
        client = self._get_client()
        table_ref = f"{cfg['project']}.{cfg['dataset']}.{cfg['table']}"
        job_config = bigquery.LoadJobConfig(write_disposition=disposition)
        job = client.load_table_from_dataframe(
            df.to_pandas(), table_ref, job_config=job_config)
        job.result()

    def apply_expression(self, df: pl.DataFrame, target_col: str, expression: str) -> pl.DataFrame:
        from src.executors.polars_executor import _parse_polars_expr
        try:
            return df.with_columns(_parse_polars_expr(expression, df.columns).alias(target_col))
        except Exception:
            return df
