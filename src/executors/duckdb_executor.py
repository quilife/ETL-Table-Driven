from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import duckdb
import polars as pl

from src.executors.base_executor import BaseExecutor
from src.infrastructure.models import PipelineConfig
from src.infrastructure.s3 import is_s3_path, s3_storage_options, download_to_tmp

logger = logging.getLogger(__name__)


class DuckDBExecutor(BaseExecutor):
    def __init__(self, config: PipelineConfig) -> None:
        super().__init__(config)
        db_path = config.source_config.get(
            "db_path") or config.target_config.get("db_path", ":memory:")
        self._conn = duckdb.connect(db_path)

    def read(self, source_config: dict[str, Any]) -> pl.DataFrame:
        source_type = self.config.source_type.lower()
        logger.info(f"[DuckDB] Reading source_type='{source_type}'")

        if source_type == "duckdb":
            query = source_config.get(
                "query") or f"SELECT * FROM {source_config['table']}"
            return self._conn.execute(query).pl()
        path = source_config.get("path", "")
        if source_type in ("parquet", "s3_parquet"):
            if is_s3_path(path):
                self._configure_duckdb_s3()
                return self._conn.execute(f"SELECT * FROM read_parquet('{path}')").pl()
            return self._conn.execute(f"SELECT * FROM read_parquet('{path}')").pl()
        if source_type in ("csv", "s3_csv"):
            if is_s3_path(path):
                self._configure_duckdb_s3()
                return self._conn.execute(f"SELECT * FROM read_csv_auto('{path}')").pl()
            return self._conn.execute(f"SELECT * FROM read_csv_auto('{path}')").pl()
        raise NotImplementedError(
            f"DuckDBExecutor: unsupported source_type '{source_type}'")

    def write_append(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._register_and_insert(df, target_config, mode="append")

    def write_overwrite(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._register_and_insert(df, target_config, mode="overwrite")

    def write_merge(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._upsert_duckdb(df, target_config)

    def write_upsert(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._upsert_duckdb(df, target_config)

    def write_delta_merge(self, df: pl.DataFrame, target_config: dict[str, Any]) -> None:
        self._upsert_duckdb(df, target_config)

    def _register_and_insert(self, df: pl.DataFrame, cfg: dict, mode: str) -> None:
        table = cfg.get("table", "output")
        self._conn.register("_df_tmp", df.to_pandas())
        if mode == "overwrite":
            self._conn.execute(f"DROP TABLE IF EXISTS {table}")
            self._conn.execute(
                f"CREATE TABLE {table} AS SELECT * FROM _df_tmp")
        else:
            self._conn.execute(
                f"CREATE TABLE IF NOT EXISTS {table} AS SELECT * FROM _df_tmp LIMIT 0")
            self._conn.execute(f"INSERT INTO {table} SELECT * FROM _df_tmp")

    def _upsert_duckdb(self, df: pl.DataFrame, cfg: dict) -> None:
        table = cfg.get("table", "output")
        merge_keys = cfg.get("merge_keys", [])
        if not isinstance(merge_keys, list):
            merge_keys = [merge_keys]
        self._conn.register("_df_tmp", df.to_pandas())
        self._conn.execute(
            f"CREATE TABLE IF NOT EXISTS {table} AS SELECT * FROM _df_tmp LIMIT 0")
        if merge_keys:
            join_cond = " AND ".join(f"t.{k} = s.{k}" for k in merge_keys)
            cols = df.columns
            update_set = ", ".join(
                f"t.{c} = s.{c}" for c in cols if c not in merge_keys)
            insert_cols = ", ".join(cols)
            insert_vals = ", ".join(f"s.{c}" for c in cols)
            self._conn.execute(f"""
                MERGE INTO {table} AS t
                USING _df_tmp AS s ON {join_cond}
                WHEN MATCHED THEN UPDATE SET {update_set}
                WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
            """)
        else:
            self._conn.execute(f"INSERT INTO {table} SELECT * FROM _df_tmp")

    def _configure_duckdb_s3(self) -> None:
        """Install and configure DuckDB httpfs extension for S3 access."""
        opts = s3_storage_options()
        try:
            self._conn.execute("INSTALL httpfs; LOAD httpfs;")
        except Exception:
            pass  # already installed
        if opts.get("aws_access_key_id"):
            self._conn.execute(
                f"SET s3_access_key_id='{opts['aws_access_key_id']}';")
        if opts.get("aws_secret_access_key"):
            self._conn.execute(
                f"SET s3_secret_access_key='{opts['aws_secret_access_key']}';")
        if opts.get("aws_session_token"):
            self._conn.execute(
                f"SET s3_session_token='{opts['aws_session_token']}';")
        if opts.get("region_name"):
            self._conn.execute(f"SET s3_region='{opts['region_name']}';")
        if opts.get("endpoint_url"):
            endpoint = opts["endpoint_url"].replace(
                "https://", "").replace("http://", "")
            self._conn.execute(f"SET s3_endpoint='{endpoint}';")
            self._conn.execute(
                f"SET s3_use_ssl={'true' if opts.get('use_ssl') else 'false'};")

    def apply_expression(self, df: pl.DataFrame, target_col: str, expression: str) -> pl.DataFrame:
        """Use DuckDB SQL to evaluate the expression."""
        self._conn.register("_expr_df", df.to_pandas())
        try:
            result = self._conn.execute(
                f"SELECT *, ({expression}) AS {target_col} FROM _expr_df"
            ).pl()
            return result
        except Exception as exc:
            logger.warning(f"DuckDB expression '{expression}' failed: {exc}")
            return df
