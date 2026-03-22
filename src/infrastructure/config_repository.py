from __future__ import annotations

import json
import os
from dotenv import load_dotenv
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any

import duckdb


from src.infrastructure.models import (
    ColumnMappingConfig,
    PipelineConfig,
    TransformRuleConfig,
    ValidationRuleConfig,
)

load_dotenv()


class ConfigRepository(ABC):
    """Returns typed Pydantic models only. Never raw dicts or SQL rows."""

    @abstractmethod
    def get_pipeline(self, pipeline_name: str) -> PipelineConfig: ...

    @abstractmethod
    def get_column_mappings(
        self, pipeline_id: int) -> list[ColumnMappingConfig]: ...

    @abstractmethod
    def get_transform_rules(
        self, pipeline_id: int) -> list[TransformRuleConfig]: ...

    @abstractmethod
    def get_validation_rules(
        self, pipeline_id: int) -> list[ValidationRuleConfig]: ...

    @abstractmethod
    def list_pipelines(self, domain: str | None = None) -> list[str]: ...


class DuckDBConfigRepository(ConfigRepository):
    """
    Uses DuckDB as the config store.
    Pass db_path=':memory:' for fully in-memory CI usage.
    Pass a file path for persistent local dev.
    """

    def __init__(self, db_path: str = ":memory:") -> None:
        self._conn = duckdb.connect(db_path)
        self._bootstrap_schema()

    def _bootstrap_schema(self) -> None:
        """Create tables if they don't exist (for in-memory / fresh file)."""
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS etl_pipelines (
                pipeline_id      INTEGER PRIMARY KEY,
                pipeline_name    VARCHAR NOT NULL UNIQUE,
                domain           VARCHAR,
                dataset_key      VARCHAR NOT NULL,
                execution_engine VARCHAR NOT NULL,
                source_type      VARCHAR NOT NULL,
                source_config    VARCHAR NOT NULL,   -- JSON string
                target_type      VARCHAR NOT NULL,
                target_config    VARCHAR NOT NULL,   -- JSON string
                load_strategy    VARCHAR NOT NULL,
                is_incremental   BOOLEAN DEFAULT FALSE,
                watermark_column VARCHAR,
                active           BOOLEAN DEFAULT TRUE,
                created_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS etl_column_mappings (
                mapping_id    INTEGER PRIMARY KEY,
                pipeline_id   INTEGER NOT NULL,
                source_column VARCHAR NOT NULL,
                target_column VARCHAR NOT NULL,
                is_pii        BOOLEAN DEFAULT FALSE,
                mask_strategy VARCHAR,
                cast_type     VARCHAR,
                default_value VARCHAR
            )
        """)
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS etl_transform_rules (
                rule_id       INTEGER PRIMARY KEY,
                pipeline_id   INTEGER NOT NULL,
                target_column VARCHAR NOT NULL,
                expression    VARCHAR NOT NULL,
                priority      INTEGER DEFAULT 10,
                engine_filter VARCHAR
            )
        """)
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS etl_validation_rules (
                validation_id INTEGER PRIMARY KEY,
                pipeline_id   INTEGER NOT NULL,
                rule_name     VARCHAR,
                column_name   VARCHAR,
                condition     VARCHAR NOT NULL,
                severity      VARCHAR DEFAULT 'error'
            )
        """)

    def _row_to_dict(self, cursor, row) -> dict[str, Any]:
        return {desc[0]: val for desc, val in zip(cursor.description, row)}

    def get_pipeline(self, pipeline_name: str) -> PipelineConfig:
        cur = self._conn.execute(
            "SELECT * FROM etl_pipelines WHERE pipeline_name = ? AND active = TRUE",
            [pipeline_name],
        )
        row = cur.fetchone()
        if not row:
            raise KeyError(
                f"Pipeline '{pipeline_name}' not found or inactive.")
        d = self._row_to_dict(cur, row)
        d["source_config"] = json.loads(d["source_config"])
        d["target_config"] = json.loads(d["target_config"])
        return PipelineConfig(**d)

    def get_column_mappings(self, pipeline_id: int) -> list[ColumnMappingConfig]:
        cur = self._conn.execute(
            "SELECT * FROM etl_column_mappings WHERE pipeline_id = ?", [
                pipeline_id]
        )
        return [ColumnMappingConfig(**self._row_to_dict(cur, r)) for r in cur.fetchall()]

    def get_transform_rules(self, pipeline_id: int) -> list[TransformRuleConfig]:
        cur = self._conn.execute(
            "SELECT * FROM etl_transform_rules WHERE pipeline_id = ? ORDER BY priority ASC",
            [pipeline_id],
        )
        return [TransformRuleConfig(**self._row_to_dict(cur, r)) for r in cur.fetchall()]

    def get_validation_rules(self, pipeline_id: int) -> list[ValidationRuleConfig]:
        cur = self._conn.execute(
            "SELECT * FROM etl_validation_rules WHERE pipeline_id = ?", [
                pipeline_id]
        )
        return [ValidationRuleConfig(**self._row_to_dict(cur, r)) for r in cur.fetchall()]

    def list_pipelines(self, domain: str | None = None) -> list[str]:
        if domain:
            cur = self._conn.execute(
                "SELECT pipeline_name FROM etl_pipelines WHERE active=TRUE AND domain=?",
                [domain],
            )
        else:
            cur = self._conn.execute(
                "SELECT pipeline_name FROM etl_pipelines WHERE active=TRUE"
            )
        return [r[0] for r in cur.fetchall()]

    def seed_from_json(self, json_path: str | Path) -> None:
        """Load a JSON pipeline config file into the DuckDB store."""
        data = json.loads(Path(json_path).read_text())
        p = data["pipeline"]
        self._conn.execute(
            """INSERT INTO etl_pipelines VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            [
                p["pipeline_id"], p["pipeline_name"], p.get(
                    "domain"), p["dataset_key"],
                p["execution_engine"], p["source_type"], json.dumps(
                    p["source_config"]),
                p["target_type"], json.dumps(p["target_config"]),
                p["load_strategy"], p.get(
                    "is_incremental", False), p.get("watermark_column"),
                p.get("active", True), None, None,
            ],
        )
        pid = p["pipeline_id"]
        for m in data.get("column_mappings", []):
            self._conn.execute(
                "INSERT INTO etl_column_mappings VALUES (?,?,?,?,?,?,?,?)",
                [m["mapping_id"], pid, m["source_column"], m["target_column"],
                 m.get("is_pii", False), m.get(
                     "mask_strategy"), m.get("cast_type"),
                 m.get("default_value")],
            )
        for t in data.get("transform_rules", []):
            self._conn.execute(
                "INSERT INTO etl_transform_rules VALUES (?,?,?,?,?,?)",
                [t["rule_id"], pid, t["target_column"], t["expression"],
                 t.get("priority", 10), t.get("engine_filter")],
            )
        for v in data.get("validation_rules", []):
            self._conn.execute(
                "INSERT INTO etl_validation_rules VALUES (?,?,?,?,?,?)",
                [v["validation_id"], pid, v.get("rule_name"), v.get("column_name"),
                 v["condition"], v.get("severity", "error")],
            )


class PostgresConfigRepository(ConfigRepository):
    """Production config store backed by PostgreSQL."""

    def __init__(self, db_url: str | None = None) -> None:
        from sqlalchemy import create_engine, text
        url = db_url or os.environ["ETL_DB_URL"]
        self._engine = create_engine(url)
        self._text = text

    def _fetch_all(self, sql: str, params: dict) -> list[dict[str, Any]]:
        with self._engine.connect() as conn:
            result = conn.execute(self._text(sql), params)
            keys = result.keys()
            return [dict(zip(keys, row)) for row in result.fetchall()]

    def _fetch_one(self, sql: str, params: dict) -> dict[str, Any] | None:
        rows = self._fetch_all(sql, params)
        return rows[0] if rows else None

    def get_pipeline(self, pipeline_name: str) -> PipelineConfig:
        row = self._fetch_one(
            "SELECT * FROM etl_pipelines WHERE pipeline_name = :name AND active = TRUE",
            {"name": pipeline_name},
        )
        if not row:
            raise KeyError(f"Pipeline '{pipeline_name}' not found.")
        return PipelineConfig(**row)

    def get_column_mappings(self, pipeline_id: int) -> list[ColumnMappingConfig]:
        rows = self._fetch_all(
            "SELECT * FROM etl_column_mappings WHERE pipeline_id = :pid",
            {"pid": pipeline_id},
        )
        return [ColumnMappingConfig(**r) for r in rows]

    def get_transform_rules(self, pipeline_id: int) -> list[TransformRuleConfig]:
        rows = self._fetch_all(
            "SELECT * FROM etl_transform_rules WHERE pipeline_id = :pid ORDER BY priority",
            {"pid": pipeline_id},
        )
        return [TransformRuleConfig(**r) for r in rows]

    def get_validation_rules(self, pipeline_id: int) -> list[ValidationRuleConfig]:
        rows = self._fetch_all(
            "SELECT * FROM etl_validation_rules WHERE pipeline_id = :pid",
            {"pid": pipeline_id},
        )
        return [ValidationRuleConfig(**r) for r in rows]

    def list_pipelines(self, domain: str | None = None) -> list[str]:
        if domain:
            rows = self._fetch_all(
                "SELECT pipeline_name FROM etl_pipelines WHERE active=TRUE AND domain=:d",
                {"d": domain},
            )
        else:
            rows = self._fetch_all(
                "SELECT pipeline_name FROM etl_pipelines WHERE active=TRUE", {}
            )
        return [r["pipeline_name"] for r in rows]


# ─────────────────────────────────────────────
# JSON Implementation (local fallback / seeding)
# ─────────────────────────────────────────────

class JsonConfigRepository(ConfigRepository):
    """
    Reads pipeline configs from JSON files under config/pipelines/.
    Useful for bootstrapping a DuckDB store or running without a database.
    """

    def __init__(self, config_dir: str | Path = "config/pipelines") -> None:
        self._dir = Path(config_dir)

    def _load(self, pipeline_name: str) -> dict[str, Any]:
        path = self._dir / f"{pipeline_name}.json"
        if not path.exists():
            raise KeyError(
                f"No config file found for pipeline '{pipeline_name}'.")
        return json.loads(path.read_text())

    def get_pipeline(self, pipeline_name: str) -> PipelineConfig:
        data = self._load(pipeline_name)
        return PipelineConfig(**data["pipeline"])

    def get_column_mappings(self, pipeline_id: int) -> list[ColumnMappingConfig]:
        # JsonRepo uses pipeline_name; we scan all files and match by id
        for path in self._dir.glob("*.json"):
            data = json.loads(path.read_text())
            if data["pipeline"]["pipeline_id"] == pipeline_id:
                return [ColumnMappingConfig(**m) for m in data.get("column_mappings", [])]
        return []

    def get_transform_rules(self, pipeline_id: int) -> list[TransformRuleConfig]:
        for path in self._dir.glob("*.json"):
            data = json.loads(path.read_text())
            if data["pipeline"]["pipeline_id"] == pipeline_id:
                rules = sorted(data.get("transform_rules", []),
                               key=lambda r: r.get("priority", 10))
                return [TransformRuleConfig(**r) for r in rules]
        return []

    def get_validation_rules(self, pipeline_id: int) -> list[ValidationRuleConfig]:
        for path in self._dir.glob("*.json"):
            data = json.loads(path.read_text())
            if data["pipeline"]["pipeline_id"] == pipeline_id:
                return [ValidationRuleConfig(**v) for v in data.get("validation_rules", [])]
        return []

    def list_pipelines(self, domain: str | None = None) -> list[str]:
        names = []
        for path in self._dir.glob("*.json"):
            data = json.loads(path.read_text())
            p = data["pipeline"]
            if not domain or p.get("domain") == domain:
                names.append(p["pipeline_name"])
        return names


def build_repository(db_url: str | None = None) -> ConfigRepository:
    """
    Auto-selects the repository based on ETL_DB_URL env var or explicit arg.
    - duckdb://  → DuckDBConfigRepository
    - postgresql:// → PostgresConfigRepository
    - json://    → JsonConfigRepository (path after ://)
    - None       → DuckDBConfigRepository (in-memory)
    """
    url = db_url or os.environ.get("ETL_DB_URL", "duckdb://:memory:")
    if url.startswith("duckdb://"):
        path = url[len("duckdb://"):]
        return DuckDBConfigRepository(db_path=path or ":memory:")
    if url.startswith("postgresql://") or url.startswith("postgres://"):
        return PostgresConfigRepository(db_url=url)
    if url.startswith("json://"):
        return JsonConfigRepository(config_dir=url[len("json://"):])
    raise ValueError(f"Unsupported ETL_DB_URL scheme: '{url}'")
