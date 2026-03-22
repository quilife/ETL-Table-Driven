from __future__ import annotations

import logging
import polars as pl
from typing import Any

from src.executors.base_executor import BaseExecutor
from src.infrastructure.models import PipelineConfig

logger = logging.getLogger(__name__)


class DbtExecutor(BaseExecutor):
    def __init__(self, config: PipelineConfig) -> None:
        super().__init__(config)
        from src.executors.duckdb_executor import DuckDBExecutor
        self._inner = DuckDBExecutor(config)

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        return self._inner.read(source_config)

    def write_append(self, df, cfg): self._inner.write_append(df, cfg)
    def write_overwrite(self, df, cfg): self._inner.write_overwrite(df, cfg)
    def write_merge(self, df, cfg): self._inner.write_merge(df, cfg)
    def write_upsert(self, df, cfg): self._inner.write_upsert(df, cfg)

    def write_delta_merge(
        self, df, cfg): self._inner.write_delta_merge(df, cfg)

    def apply_expression(self, df: pl.DataFrame, target_col: str, expression: str) -> pl.DataFrame:
        return self._inner.apply_expression(df, target_col, expression)
