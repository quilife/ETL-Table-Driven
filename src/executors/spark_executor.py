from __future__ import annotations

import logging
import polars as pl
from typing import Any

from src.executors.base_executor import BaseExecutor
from src.infrastructure.models import PipelineConfig

logger = logging.getLogger(__name__)


class PySparkExecutor(BaseExecutor):
    _spark = None  # Singleton

    def __init__(self, config: PipelineConfig) -> None:
        super().__init__(config)
        if PySparkExecutor._spark is None:
            try:
                from pyspark.sql import SparkSession
                PySparkExecutor._spark = (
                    SparkSession.builder
                    .appName("table-driven-etl")
                    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                    .getOrCreate()
                )
                logger.info("[PySpark] SparkSession initialised (singleton).")
            except ImportError as e:
                raise ImportError(
                    "PySparkExecutor requires pyspark: pip install pyspark") from e

    @property
    def spark(self):
        return PySparkExecutor._spark

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        source_type = self.config.source_type.lower()
        logger.info(f"[PySpark] Reading source_type='{source_type}'")
        if source_type == "parquet":
            sdf = self.spark.read.parquet(source_config["path"])
        elif source_type == "csv":
            sdf = self.spark.read.csv(
                source_config["path"], header=True, inferSchema=True)
        elif source_type == "delta":
            sdf = self.spark.read.format("delta").load(source_config["path"])
        else:
            raise NotImplementedError(
                f"PySparkExecutor: unsupported source_type '{source_type}'")
        return pl.from_pandas(sdf.toPandas())

    def write_append(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write_spark(df, target_config, "append")

    def write_overwrite(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write_spark(df, target_config, "overwrite")

    def write_merge(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._delta_merge(df, target_config)

    def write_upsert(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._delta_merge(df, target_config)

    def write_delta_merge(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._delta_merge(df, target_config)

    def _write_spark(self, df: pl.DataFrame, cfg: dict, mode: str) -> None:
        sdf = self.spark.createDataFrame(df.to_pandas())
        path = cfg.get("path")
        fmt = cfg.get("format", "parquet")
        sdf.write.format(fmt).mode(mode).save(path)

    def _delta_merge(self, df: pl.DataFrame, cfg: dict) -> None:
        from delta.tables import DeltaTable  # type: ignore
        path = cfg["path"]
        merge_keys = cfg.get("merge_keys", [])
        keys = merge_keys if isinstance(merge_keys, list) else [merge_keys]
        sdf = self.spark.createDataFrame(df.to_pandas())
        if DeltaTable.isDeltaTable(self.spark, path):
            dt = DeltaTable.forPath(self.spark, path)
            condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
            dt.alias("t").merge(sdf.alias("s"), condition) \
                .whenMatchedUpdateAll() \
                .whenNotMatchedInsertAll() \
                .execute()
        else:
            sdf.write.format("delta").save(path)

    def apply_expression(self, df: pl.DataFrame, target_col: str, expression: str) -> pl.DataFrame:
        from pyspark.sql.functions import expr as spark_expr
        sdf = self.spark.createDataFrame(df.to_pandas())
        sdf = sdf.withColumn(target_col, spark_expr(expression))
        return pl.from_pandas(sdf.toPandas())
