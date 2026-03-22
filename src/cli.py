from __future__ import annotations

import os
import logging
import typer

from pathlib import Path
from typing import Optional
from dotenv import load_dotenv

from rich.console import Console
from rich.table import Table

from src.core.pipeline_command import RunPipelineCommand, RunDomainCommand
load_dotenv()

app = typer.Typer(
    name="etl-table-driven",
    help="Table-Driven ETL Framework — metadata-driven, multi-engine pipeline runner.",
    add_completion=False,
)

console = Console()


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  %(message)s",
    datefmt="%H:%M:%S",
)


def _get_repo():
    from src.infrastructure.config_repository import build_repository
    return build_repository(os.environ.get("ETL_DB_URL", "json://config/pipelines"))


def _print_result(result):
    status_fmt = (
        f"[bold green]{result.status}[/]"
        if result.status == "success"
        else f"[bold red]{result.status}[/]"
    )
    console.print(
        f"  pipeline_id={result.pipeline_id}  "
        f"engine={result.execution_engine}  "
        f"extracted={result.rows_extracted}  loaded={result.rows_loaded}  "
        f"status={status_fmt}"
    )
    if result.error_message:
        console.print(f"  [red]error:[/] {result.error_message}")


@app.command('run')
def run_pipeline(
    pipeline: str = typer.Option(..., "--pipeline",
                                 "-p", help="Pipeline name"),
    engine: Optional[str] = typer.Option(
        None, "--engine", "-e", help="Override execution engine"),
    dry_run: bool = typer.Option(
        False, "--dry-run", help="Validate config only; do not execute"),
):
    repo = _get_repo()
    cmd = RunPipelineCommand(pipeline_name=pipeline,
                             engine_override=engine, dry_run=dry_run)

    with console.status(f"[bold green]Running pipeline: {pipeline}[/]"):
        try:
            result = cmd.execute(repo)
        except Exception as exc:
            console.print(f"[bold red]✗ Pipeline failed:[/] {exc}")
            raise typer.Exit(code=1)

    _print_result(result)


@app.command("run-domain")
def run_domain(
    domain: str = typer.Option(..., "--domain", "-d",
                               help="Domain name (e.g. finance, health)"),
):
    """Run all active pipelines in a domain."""

    repo = _get_repo()
    cmd = RunDomainCommand(domain=domain)

    with console.status(f"[bold green]Running domain: {domain}[/]"):
        try:
            results = cmd.execute(repo)
        except Exception as exc:
            console.print(f"[bold red]✗ Domain run failed:[/] {exc}")
            raise typer.Exit(code=1)

    console.print(
        f"\n[bold]Domain '{domain}' — {len(results)} pipeline(s) completed[/]")
    for r in results:
        _print_result(r)


@app.command("validate")
def validate_pipeline(
    pipeline: str = typer.Option(..., "--pipeline",
                                 "-p", help="Pipeline name"),
):
    """Validate pipeline config without executing it."""

    repo = _get_repo()
    cmd = RunPipelineCommand(pipeline_name=pipeline, dry_run=True)
    result = cmd.execute(repo)
    console.print(f"[bold green]✓ Config is valid:[/] {pipeline}")


@app.command("info")
def pipeline_info(
    pipeline: str = typer.Option(..., "--pipeline",
                                 "-p", help="Pipeline name"),
):
    """Show detailed config for a pipeline."""
    repo = _get_repo()
    config = repo.get_pipeline(pipeline)
    config.column_mappings = repo.get_column_mappings(config.pipeline_id)
    config.transform_rules = repo.get_transform_rules(config.pipeline_id)
    config.validation_rules = repo.get_validation_rules(config.pipeline_id)

    console.print(f"\n[bold cyan]Pipeline:[/] {config.pipeline_name}")
    console.print(f"  domain          : {config.domain}")
    console.print(f"  dataset_key     : {config.dataset_key}")
    console.print(f"  execution_engine: {config.execution_engine}")
    console.print(f"  source_type     : {config.source_type}")
    console.print(f"  target_type     : {config.target_type}")
    console.print(f"  load_strategy   : {config.load_strategy}")
    console.print(f"  is_incremental  : {config.is_incremental}")
    console.print(f"  watermark_column: {config.watermark_column}")

    # Column mappings table
    t = Table(title="Column Mappings", show_lines=True)
    for col in ("source_column", "target_column", "cast_type", "is_pii", "mask_strategy"):
        t.add_column(col)
    for m in config.column_mappings:
        t.add_row(
            m.source_column, m.target_column,
            m.cast_type or "-",
            "✓" if m.is_pii else "",
            m.mask_strategy or "-",
        )
    console.print(t)

    # Transform rules
    if config.transform_rules:
        t2 = Table(title="Transform Rules", show_lines=True)
        for col in ("priority", "target_column", "expression", "engine_filter"):
            t2.add_column(col)
        for r in config.transform_rules:
            t2.add_row(str(r.priority), r.target_column,
                       r.expression, r.engine_filter or "all")
        console.print(t2)

    # Validation rules
    if config.validation_rules:
        t3 = Table(title="Validation Rules", show_lines=True)
        for col in ("rule_name", "column_name", "condition", "severity"):
            t3.add_column(col)
        for v in config.validation_rules:
            sev_fmt = f"[red]{v.severity}[/]" if v.severity == "error" else f"[yellow]{v.severity}[/]"
            t3.add_row(v.rule_name or "-", v.column_name or "-",
                       v.condition, sev_fmt)
        console.print(t3)


@app.command("list")
def list_pipelines(
    domain: Optional[str] = typer.Option(
        None, "--domain", "-d", help="Filter by domain"),
):
    """List all active pipelines."""
    repo = _get_repo()
    names = repo.list_pipelines(domain=domain)

    t = Table(
        title=f"Active Pipelines{f' — domain: {domain}' if domain else ''}")
    t.add_column("Pipeline Name", style="cyan")
    for name in sorted(names):
        t.add_row(name)
    console.print(t)
    console.print(f"  Total: {len(names)}")


@app.command("seed")
def seed_pipeline(
    pipeline: str = typer.Option(..., "--pipeline",
                                 "-p", help="Pipeline name to seed from JSON"),
):
    """
    Seed a pipeline config from its JSON file into the DuckDB store.
    Only needed when ETL_DB_URL points to a DuckDB file (not json://).
    """
    from src.infrastructure.config_repository import DuckDBConfigRepository

    db_url = os.environ.get("ETL_DB_URL", "")
    if not db_url.startswith("duckdb://"):
        console.print("[yellow]seed only applies to duckdb:// stores.[/]")
        raise typer.Exit()

    db_path = db_url[len("duckdb://"):]
    repo = DuckDBConfigRepository(db_path=db_path)
    json_path = Path("config/pipelines") / f"{pipeline}.json"
    if not json_path.exists():
        console.print(f"[red]JSON config not found:[/] {json_path}")
        raise typer.Exit(code=1)

    repo.seed_from_json(json_path)
    console.print(f"[green]✓ Seeded:[/] {pipeline} → {db_path}")


@app.command("engines")
def list_engines():
    """List all registered execution engines."""
    from src.core.engine_factory import EngineFactory
    EngineFactory.load_plugins()

    t = Table(title="Registered Execution Engines")
    t.add_column("Engine Key", style="cyan")
    t.add_column("Class")
    for key, klass in sorted(EngineFactory._registry.items()):
        t.add_row(key, klass.__name__)
    console.print(t)


if __name__ == "__main__":
    app()
