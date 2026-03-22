from __future__ import annotations

import json

from dataclasses import dataclass
from datetime import datetime, timezone

from src.core.base_etl_runner import ETLRunner
from src.infrastructure.config_repository import ConfigRepository, DuckDBConfigRepository
from src.infrastructure.models import AuditResult


@dataclass
class RunPipelineCommand:
    """
    Encapsulates a single pipeline run request.
    Can be serialised to JSON and enqueued for async execution.
    """
    pipeline_name: str
    engine_override: str | None = None
    dry_run: bool = False

    def execute(self, repo: ConfigRepository) -> AuditResult:
        if self.dry_run:
            config = repo.get_pipeline(self.pipeline_name)
            config.column_mappings = repo.get_column_mappings(
                config.pipeline_id)
            config.transform_rules = repo.get_transform_rules(
                config.pipeline_id)
            config.validation_rules = repo.get_validation_rules(
                config.pipeline_id)
            print(
                f"[DryRun] Pipeline '{self.pipeline_name}' config is valid.")
            print(
                f"  engine={config.execution_engine}  load_strategy={config.load_strategy}")
            print(f"  columns={len(config.column_mappings)}  "
                  f"transforms={len(config.transform_rules)}  "
                  f"validations={len(config.validation_rules)}")

            return AuditResult(
                pipeline_id=config.pipeline_id,
                execution_engine=config.execution_engine,
                run_started=datetime.now(timezone.utc),
                status="dry_run",
            )

        if self.engine_override:
            # Patch config in-flight without touching the config store
            config = repo.get_pipeline(self.pipeline_name)
            config.execution_engine = self.engine_override
            # Re-inject patched config into a temporary single-use repo

            tmp_repo = DuckDBConfigRepository(":memory:")
            tmp_repo._conn.execute(
                "INSERT INTO etl_pipelines VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [
                    config.pipeline_id, config.pipeline_name, config.domain,
                    config.dataset_key, config.execution_engine,
                    config.source_type, json.dumps(config.source_config),
                    config.target_type, json.dumps(config.target_config),
                    config.load_strategy, config.is_incremental, config.watermark_column,
                    config.active, None, None,
                ],
            )
            # Copy sub-configs
            for m in repo.get_column_mappings(config.pipeline_id):
                tmp_repo._conn.execute(
                    "INSERT INTO etl_column_mappings VALUES (?,?,?,?,?,?,?,?)",
                    [m.mapping_id, m.pipeline_id, m.source_column, m.target_column,
                        m.is_pii, m.mask_strategy, m.cast_type, m.default_value],
                )
            runner = ETLRunner(tmp_repo)
        else:
            runner = ETLRunner(repo)

        return runner.run(self.pipeline_name)


@dataclass
class RunDomainCommand:
    """Run all active pipelines in a domain, in order."""
    domain: str

    def execute(self, repo: ConfigRepository) -> list[AuditResult]:
        pipeline_names = repo.list_pipelines(domain=self.domain)
        results = []
        for name in pipeline_names:
            cmd = RunPipelineCommand(pipeline_name=name)
            result = cmd.execute(repo)
            results.append(result)
        return results
