from __future__ import annotations

import logging
import os
import polars as pl

from pathlib import Path
from typing import Any
from sqlalchemy import create_engine

from src.executors.base_executor import BaseExecutor
from src.infrastructure.models import PipelineConfig
from src.infrastructure.s3 import is_s3_path, s3_storage_options, object_exists


logger = logging.getLogger(__name__)


class PolarsExecutor(BaseExecutor):
    def __init__(self, config: PipelineConfig) -> None:
        super().__init__(config)

    # ── Extract ───────────────────────────────────────────────────────────

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        source_type = self.config.source_type.lower()
        logger.info(f"[Polars] Reading from source_type='{source_type}'")

        readers = {
            "parquet":    self._read_parquet,
            "csv":        self._read_csv,
            "json":       self._read_json,
            "ndjson":     self._read_ndjson,
            "postgresql": self._read_postgres,
            "duckdb":     self._read_duckdb,
            # S3 source_type aliases — path field holds the s3:// URI
            "s3_parquet": self._read_parquet,
            "s3_csv":     self._read_csv,
            "s3_ndjson":  self._read_ndjson,
        }
        reader = readers.get(source_type)
        if not reader:
            raise NotImplementedError(
                f"PolarsExecutor does not support source_type='{source_type}'. "
                f"Available: {sorted(readers)}"
            )
        return reader(source_config)

    def _read_parquet(self, cfg: dict) -> pl.DataFrame:
        path = cfg["path"]
        if is_s3_path(path):
            logger.info(f"[Polars] Reading parquet from S3: {path}")
            return pl.read_parquet(path, storage_options=s3_storage_options())
        return pl.read_parquet(path)

    def _read_csv(self, cfg: dict) -> pl.DataFrame:
        path = cfg["path"]
        kwargs = dict(
            separator=cfg.get("delimiter", ","),
            encoding=cfg.get("encoding", "utf8"),
            null_values=cfg.get("null_values", ["", "NULL", "null", "N/A"]),
        )
        if is_s3_path(path):
            logger.info(f"[Polars] Reading CSV from S3: {path}")
            return pl.read_csv(path, storage_options=s3_storage_options(), **kwargs)
        return pl.read_csv(path, **kwargs)

    def _read_json(self, cfg: dict) -> pl.DataFrame:
        path = cfg["path"]
        if is_s3_path(path):
            return pl.read_json(path, storage_options=s3_storage_options())
        return pl.read_json(path)

    def _read_ndjson(self, cfg: dict) -> pl.DataFrame:
        path = cfg["path"]
        if is_s3_path(path):
            return pl.read_ndjson(path, storage_options=s3_storage_options())
        return pl.read_ndjson(path)

    def _read_postgres(self, cfg: dict) -> pl.DataFrame:
        from sqlalchemy import create_engine, text
        import os

        db_url = cfg.get("db_url") or os.environ.get("ETL_SOURCE_DB_URL", "")
        query = cfg.get(
            "query") or f"SELECT * FROM {cfg.get('schema', 'public')}.{cfg['table']}"
        engine = create_engine(db_url)
        with engine.connect() as conn:
            import pandas as pd
            pdf = pd.read_sql(text(query), conn)
        return pl.from_pandas(pdf)

    def _read_duckdb(self, cfg: dict) -> pl.DataFrame:
        import duckdb
        db_path = cfg.get("db_path", ":memory:")
        query = cfg.get("query") or f"SELECT * FROM {cfg['table']}"
        conn = duckdb.connect(db_path)
        return conn.execute(query).pl()

    # ── Load ─────────────────────────────────────────────────────────────

    def write_append(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write(df, target_config, mode="append")

    def write_overwrite(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._write(df, target_config, mode="overwrite")

    def write_merge(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        # For Polars targeting Parquet: read existing + concat + dedup by merge_keys
        self._merge_parquet(df, target_config)

    def write_upsert(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._merge_parquet(df, target_config)

    def write_delta_merge(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        # SCD Type 2 — simplified: tag is_current on existing rows, append new
        path = target_config.get("path", "output/data.parquet")
        merge_keys = target_config.get("merge_keys", [])
        storage_opts = s3_storage_options() if is_s3_path(path) else {}
        try:
            existing = pl.read_parquet(
                path, **({"storage_options": storage_opts} if storage_opts else {}))
            if "is_current" in existing.columns and merge_keys:
                keys = merge_keys if isinstance(
                    merge_keys, list) else [merge_keys]
                closed = existing.join(df.select(keys), on=keys, how="inner")
                open_rows = existing.join(df.select(keys), on=keys, how="anti")
                closed = closed.with_columns(pl.lit(False).alias("is_current"))
                combined = pl.concat(
                    [open_rows, closed, df.with_columns(pl.lit(True).alias("is_current"))])
            else:
                combined = pl.concat([existing, df])
        except FileNotFoundError:
            combined = df.with_columns(pl.lit(True).alias(
                "is_current")) if "is_current" not in df.columns else df

        if is_s3_path(path):
            combined.write_parquet(path, storage_options=s3_storage_options())
        else:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            combined.write_parquet(path)

    def _merge_parquet(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        path = target_config.get("path", "output/data.parquet")
        merge_keys = target_config.get("merge_keys", [])
        keys = merge_keys if isinstance(merge_keys, list) else [merge_keys]
        storage_opts = s3_storage_options() if is_s3_path(path) else {}
        try:
            read_kwargs = {
                "storage_options": storage_opts} if storage_opts else {}
            existing = pl.read_parquet(path, **read_kwargs)
            if keys:
                existing = existing.join(df.select(keys), on=keys, how="anti")
            combined = pl.concat([existing, df])
        except FileNotFoundError:
            combined = df
        except Exception as exc:
            logger.warning(
                f"[Polars] Could not read existing parquet at {path}: {exc}")
            combined = df

        if is_s3_path(path):
            combined.write_parquet(path, storage_options=storage_opts)
        else:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            combined.write_parquet(path)

    def _write(self, df: pl.DataFrame, target_config: dict[str, Any], mode: str) -> None:
        target_type = self.config.target_type.lower()

        writers = {
            "parquet":    self._write_parquet,
            "csv":        self._write_csv,
            "duckdb":     self._write_duckdb,
            "postgresql": self._write_postgres,
            # S3 target_type aliases
            "s3_parquet": self._write_parquet,
            "s3_csv":     self._write_csv,
        }
        writer = writers.get(target_type)
        if not writer:
            raise NotImplementedError(
                f"PolarsExecutor: unsupported target_type '{target_type}'")
        writer(df, target_config, mode)

    def _write_parquet(self, df: pl.DataFrame, cfg: dict, mode: str) -> None:
        path = cfg.get("path", "output/data.parquet")
        partition_by = cfg.get("partition_by", [])

        if is_s3_path(path):
            self._write_parquet_s3(df, path, mode, partition_by, cfg)
            return

        Path(path).parent.mkdir(parents=True, exist_ok=True)
        if partition_by:
            for key, group in df.group_by(partition_by):
                suffix = "__".join(str(k) for k in (
                    key if isinstance(key, tuple) else (key,)))
                part_path = Path(path) / f"part_{suffix}.parquet"
                part_path.parent.mkdir(parents=True, exist_ok=True)
                if mode == "append" and part_path.exists():
                    existing = pl.read_parquet(part_path)
                    group = pl.concat([existing, group])
                group.write_parquet(str(part_path))
        else:
            if mode == "append" and Path(path).exists():
                existing = pl.read_parquet(path)
                df = pl.concat([existing, df])
            df.write_parquet(path)

    def _write_parquet_s3(
        self, df: pl.DataFrame, s3_path: str, mode: str,
        partition_by: list, cfg: dict,
    ) -> None:
        """Write a Parquet file directly to S3 via Polars native storage_options."""
        storage_opts = s3_storage_options()

        if partition_by:
            # Write each partition as a separate S3 object
            for key, group in df.group_by(partition_by):
                suffix = "__".join(str(k) for k in (
                    key if isinstance(key, tuple) else (key,)))
                part_path = s3_path.rstrip("/") + f"/part_{suffix}.parquet"
                if mode == "append" and object_exists(part_path):
                    existing = pl.read_parquet(
                        part_path, storage_options=storage_opts)
                    group = pl.concat([existing, group])
                group.write_parquet(part_path, storage_options=storage_opts)
                logger.info(f"[Polars/S3] Wrote partition → {part_path}")
        else:
            if mode == "append" and object_exists(s3_path):
                existing = pl.read_parquet(
                    s3_path, storage_options=storage_opts)
                df = pl.concat([existing, df])
            df.write_parquet(s3_path, storage_options=storage_opts)
            logger.info(f"[Polars/S3] Wrote {len(df)} rows → {s3_path}")

    def _write_csv(self, df: pl.DataFrame, cfg: dict, mode: str) -> None:
        path = cfg.get("path", "output/data.csv")

        if is_s3_path(path):
            storage_opts = s3_storage_options()
            if mode == "append" and object_exists(path):
                existing = pl.read_csv(path, storage_options=storage_opts)
                df = pl.concat([existing, df])
            df.write_csv(path, storage_options=storage_opts)
            logger.info(f"[Polars/S3] Wrote CSV {len(df)} rows → {path}")
            return

        Path(path).parent.mkdir(parents=True, exist_ok=True)
        if mode == "append" and Path(path).exists():
            existing = pl.read_csv(path)
            df = pl.concat([existing, df])
        df.write_csv(path)

    def _write_duckdb(self, df: pl.DataFrame, cfg: dict, mode: str) -> None:
        import duckdb
        db_path = cfg.get("db_path", ":memory:")
        table = cfg.get("table", "output")
        conn = duckdb.connect(db_path)
        if mode == "overwrite":
            conn.execute(f"DROP TABLE IF EXISTS {table}")
        conn.execute(
            f"CREATE TABLE IF NOT EXISTS {table} AS SELECT * FROM df LIMIT 0")
        conn.execute(f"INSERT INTO {table} SELECT * FROM df")

    def _write_postgres(self, df: pl.DataFrame, cfg: dict, mode: str) -> None:

        db_url = cfg.get("db_url") or os.environ.get("ETL_TARGET_DB_URL", "")
        schema = cfg.get("schema", "public")
        table = cfg.get("table", "output")
        engine = create_engine(db_url)
        pdf = df.to_pandas()
        pdf.to_sql(table, engine, schema=schema, if_exists="append" if mode ==
                   "append" else "replace", index=False)

    # ── Expression ────────────────────────────────────────────────────────

    def apply_expression(self, df: pl.DataFrame, target_col: str, expression: str) -> pl.DataFrame:
        """
        Apply a Polars expression string.
        Simple arithmetic and column references are handled natively.
        Complex expressions fall back to eval (controlled, no user code).
        """
        try:
            expr = _parse_polars_expr(expression, df.columns)
            return df.with_columns(expr.alias(target_col))
        except Exception as exc:
            logger.warning(
                f"Polars expression '{expression}' failed: {exc} — column skipped.")
            return df


def _parse_polars_expr(expression: str, columns: list[str]) -> pl.Expr:
    """Convert a simple arithmetic/column expression into a Polars Expr."""
    expr = expression.strip()

    # Pure column reference
    if expr in columns:
        return pl.col(expr)

    # Binary arithmetic: col OP col or col OP literal
    import operator as op_m
    import re

    for symbol, method in [("*", "__mul__"), ("/", "__truediv__"), ("+", "__add__"), ("-", "__sub__")]:
        if symbol in expr:
            lhs_s, rhs_s = expr.split(symbol, 1)
            lhs_s, rhs_s = lhs_s.strip(), rhs_s.strip()
            lhs = pl.col(lhs_s) if lhs_s in columns else pl.lit(float(lhs_s))
            try:
                rhs_f = float(rhs_s)
                rhs = pl.lit(rhs_f)
            except ValueError:
                rhs = pl.col(rhs_s) if rhs_s in columns else pl.lit(rhs_s)
            return getattr(lhs, method)(rhs)

    # Fallback — wrap as literal string
    return pl.lit(expr)
