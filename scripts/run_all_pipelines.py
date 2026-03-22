from __future__ import annotations

import argparse
import os
import sys
import time
from dotenv import load_dotenv
from dataclasses import dataclass
from pathlib import Path

load_dotenv()
# Ensure project root on path
sys.path.insert(0, str(Path(__file__).parent.parent))


@dataclass
class RunSummary:
    pipeline_name: str
    domain: str
    status: str
    rows_extracted: int = 0
    rows_loaded: int = 0
    duration_ms: int = 0
    error: str = ""


def run_all(domain_filter: str | None = None, fail_fast: bool = False) -> list[RunSummary]:
    from src.core.pipeline_command import RunPipelineCommand
    from src.infrastructure.config_repository import build_repository

    db_url = os.environ.get("ETL_DB_URL", "json://config/pipelines")
    repo = build_repository(db_url)
    all_names = repo.list_pipelines(domain=domain_filter)

    if not all_names:
        print(
            f"No active pipelines found{f' for domain={domain_filter}' if domain_filter else ''}.")
        return []

    summaries: list[RunSummary] = []

    for name in sorted(all_names):
        config = repo.get_pipeline(name)
        summary = RunSummary(pipeline_name=name,
                             domain=config.domain or "—", status="—")
        t0 = time.time()
        try:
            result = RunPipelineCommand(pipeline_name=name).execute(repo)
            summary.status = result.status
            summary.rows_extracted = result.rows_extracted
            summary.rows_loaded = result.rows_loaded
        except Exception as exc:
            summary.status = "failed"
            summary.error = str(exc)[:80]
        summary.duration_ms = int((time.time() - t0) * 1000)
        summaries.append(summary)

        icon = "✓" if summary.status == "success" else "✗"
        print(
            f"  {icon} {name:<45} {summary.rows_loaded:>6} rows  {summary.duration_ms:>5}ms")

        if fail_fast and summary.status != "success":
            print(f"\n✗ Fail-fast triggered: {name} → {summary.error}")
            break

    return summaries


def print_summary(summaries: list[RunSummary]) -> int:
    passed = [s for s in summaries if s.status == "success"]
    failed = [s for s in summaries if s.status != "success"]
    total_rows = sum(s.rows_loaded for s in summaries)
    total_ms = sum(s.duration_ms for s in summaries)

    print("\n" + "─" * 60)
    print(f"  Pipelines : {len(summaries)}")
    print(f"  Passed    : {len(passed)}")
    print(f"  Failed    : {len(failed)}")
    print(f"  Total rows: {total_rows:,}")
    print(f"  Total time: {total_ms:,}ms")

    if failed:
        print("\nFailed pipelines:")
        for s in failed:
            print(f"  ✗ {s.pipeline_name}: {s.error}")
        return False
    return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run all ETL pipelines")
    parser.add_argument("--domain", help="Filter by domain")
    parser.add_argument("--fail-fast", action="store_true",
                        help="Stop on first failure")
    args = parser.parse_args()

    print(
        f"Running pipelines{f' (domain={args.domain})' if args.domain else ''}...\n")
    summaries = run_all(domain_filter=args.domain, fail_fast=args.fail_fast)
    rc = print_summary(summaries)
    sys.exit(rc)
