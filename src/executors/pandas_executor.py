from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import polars as pl
import pandas as pd

from src.executors.base_executor import BaseExecutor
from src.infrastructure.models import PipelineConfig

logger = logging.getLogger(__name__)


class PandasExecutor(BaseExecutor):
    def __init__(self, config: PipelineConfig) -> None:
        super().__init__(config)

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        source_type = self.config.source_type.lower()
        logger.info(f"[Pandas] Reading source_type='{source_type}'")

        if source_type == "csv":
            pdf = pd.read_csv(
                source_config["path"], sep=source_config.get("delimiter", ","))
        elif source_type == "parquet":
            pdf = pd.read_parquet(source_config["path"])
        elif source_type == "json":
            pdf = pd.read_json(source_config["path"])
        else:
            raise NotImplementedError(
                f"PandasExecutor: unsupported source_type '{source_type}'")
        return pl.from_pandas(pdf)

    def write_append(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write_parquet(df, target_config, "append")

    def write_overwrite(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write_parquet(df, target_config, "overwrite")

    def write_merge(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write_parquet(df, target_config, "append")

    def write_upsert(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write_parquet(df, target_config, "append")

    def write_delta_merge(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write_parquet(df, target_config, "append")

    def _write_parquet(self, df: pl.DataFrame, cfg: dict, mode: str) -> None:
        path = cfg.get("path", "output/data.parquet")
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        pdf = df.to_pandas()
        if mode == "append" and Path(path).exists():
            existing = pd.read_parquet(path)
            pdf = pd.concat([existing, pdf], ignore_index=True)
        pdf.to_parquet(path, index=False)

    def apply_expression(self, df: pl.DataFrame, target_col: str, expression: str) -> pl.DataFrame:
        pdf = df.to_pandas()
        try:
            pdf[target_col] = pdf.eval(expression)
        except Exception as exc:
            logger.warning(f"Pandas eval '{expression}' failed: {exc}")
        return pl.from_pandas(pdf)
