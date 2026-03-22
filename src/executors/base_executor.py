from __future__ import annotations

import polars as pl
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any
from src.infrastructure.models import PipelineConfig


class BaseExecutor(ABC):
    def __init__(self, config: "PipelineConfig") -> None:
        self.config = config

    @abstractmethod
    def read(self, source_config: dict[str, Any]) -> "pl.DataFrame":
        """
        Read from source. Returns a Polars-compatible DataFrame.
        Executors that use non-Polars frames (Spark, pandas) must
        convert to Polars for the framework steps, then convert back
        for their native write methods.
        """
        ...

    @abstractmethod
    def write_append(self, df: "pl.DataFrame",
                     target_config: dict[str, Any]) -> None: ...

    @abstractmethod
    def write_merge(self, df: "pl.DataFrame",
                    target_config: dict[str, Any]) -> None: ...

    @abstractmethod
    def write_upsert(self, df: "pl.DataFrame",
                     target_config: dict[str, Any]) -> None: ...

    @abstractmethod
    def write_overwrite(self, df: "pl.DataFrame",
                        target_config: dict[str, Any]) -> None: ...

    @abstractmethod
    def write_delta_merge(self, df: "pl.DataFrame",
                          target_config: dict[str, Any]) -> None: ...

    @abstractmethod
    def apply_expression(
        self, df: "pl.DataFrame", target_col: str, expression: str
    ) -> "pl.DataFrame":
        """
        Apply a single transform expression natively (SQL / Polars expr / Spark expr).
        Called by the runner for rules where the base chain defers to the executor.
        """
        ...

    def cast_column(self, df: "pl.DataFrame", col: str, cast_type: str) -> "pl.DataFrame":
        """
        Default Polars-based casting. Override in non-Polars executors.
        """
        import polars as pl

        type_map = {
            "date": pl.Date,
            "float": pl.Float64,
            "int": pl.Int64,
            "string": pl.Utf8,
            "bool": pl.Boolean,
        }
        target = type_map.get(cast_type)
        if target and col in df.columns:
            return df.with_columns(pl.col(col).cast(target, strict=False))
        return df
