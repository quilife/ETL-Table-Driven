from __future__ import annotations

import logging
from typing import ClassVar

from src.executors.base_executor import BaseExecutor
from src.executors.duckdb_executor import DuckDBExecutor
from src.executors.pandas_executor import PandasExecutor
from src.executors.polars_executor import PolarsExecutor
from src.executors.spark_executor import PySparkExecutor
from src.executors.sqlalchemy_executor import SQLAlchemyExecutor
from src.executors.bigquery_executor import BigQueryExecutor
from src.executors.dbt_executor import DbtExecutor
from src.executors.snowflake_executor import SnowflakeExecutor

from src.infrastructure.models import PipelineConfig

logger = logging.getLogger(__name__)


class EngineFactory:
    _registry: ClassVar[dict[str, type[BaseExecutor]]] = {
        # batch
        "polars":     PolarsExecutor,
        "pandas":     PandasExecutor,
        # big data
        "pyspark":    PySparkExecutor,
        # sql
        "duckdb":     DuckDBExecutor,
        "sqlalchemy": SQLAlchemyExecutor,
        # transform
        "dbt":        DbtExecutor,
        # cloud DWH (lazy init)
        "bigquery":   BigQueryExecutor,
        "snowflake":  SnowflakeExecutor,
    }

    @classmethod
    def create(cls, config: PipelineConfig) -> BaseExecutor:
        klass = cls._registry.get(config.execution_engine)
        if not klass:
            raise ValueError(
                f"Unknown engine: '{config.execution_engine}'. "
                f"Available: {sorted(cls._registry)}"
            )
        logger.info(f"[EngineFactory] Creating executor: {klass.__name__}")
        return klass(config)

    @classmethod
    def register(cls, name: str, executor_cls: type[BaseExecutor]) -> None:
        """Plugin hook — third-party executors register via entry_points or direct call."""
        if not issubclass(executor_cls, BaseExecutor):
            raise TypeError(
                f"executor_cls must be a subclass of BaseExecutor, got {executor_cls}")
        cls._registry[name] = executor_cls
        logger.info(
            f"[EngineFactory] Registered custom executor '{name}': {executor_cls.__name__}")

    @classmethod
    def load_plugins(cls) -> None:
        """
        Auto-discover executors from installed packages.
        Packages declare:
            [project.entry-points."etl.executors"]
            redshift = "mypackage.executors:RedshiftExecutor"
        """
        try:
            from importlib.metadata import entry_points
            for ep in entry_points(group="etl.executors"):
                cls.register(ep.name, ep.load())
                logger.info(
                    f"[EngineFactory] Loaded plugin executor '{ep.name}'")
        except Exception as exc:
            logger.warning(f"[EngineFactory] Plugin discovery failed: {exc}")

    @classmethod
    def available_engines(cls) -> list[str]:
        return sorted(cls._registry.keys())
