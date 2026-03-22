from __future__ import annotations


import sys
import argparse
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def main(db_path: str = "./config/etl_config.duckdb", dry_run: bool = False) -> None:
    from src.infrastructure.config_repository import DuckDBConfigRepository
    if dry_run:
        print(f"[DryRun] Would initialise DuckDB store at: {db_path}")
        db_path = ":memory:"

    print(f"Initialising DuckDB config store: {db_path}")
    repo = DuckDBConfigRepository(db_path=db_path)

    config_dir = Path("config/pipelines")
    json_files = sorted(config_dir.glob("*.json"))

    if not json_files:
        print(f"  No JSON files found in {config_dir}/")
        print("  Generate sample data first: python scripts/generate_sample_data.py")
        return

    seeded = 0
    for json_path in json_files:
        try:
            repo.seed_from_json(json_path)
            print(f"  ✓ Seeded: {json_path.name}")
            seeded += 1
        except Exception as exc:
            print(f"  ✗ Failed: {json_path.name} — {exc}")

    print(f"\n{seeded}/{len(json_files)} pipelines seeded into {db_path}")

    # Verify
    names = repo.list_pipelines()
    print(f"\nActive pipelines ({len(names)}):")
    for name in sorted(names):
        config = repo.get_pipeline(name)
        mappings = repo.get_column_mappings(config.pipeline_id)
        transforms = repo.get_transform_rules(config.pipeline_id)
        validations = repo.get_validation_rules(config.pipeline_id)
        print(
            f"  {name:40s}  engine={config.execution_engine:12s}  "
            f"cols={len(mappings)}  transforms={len(transforms)}  "
            f"validations={len(validations)}"
        )

    print("\nDone. Set ETL_DB_URL to use this store:")
    print(f"  export ETL_DB_URL='duckdb://{db_path}'")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Bootstrap DuckDB ETL config store")
    parser.add_argument("--db-path", default="./config/etl_config.duckdb",
                        help="DuckDB file path (default: ./config/etl_config.duckdb)")
    parser.add_argument("--dry-run", action="store_true",
                        help="Validate JSON configs without writing to disk")
    args = parser.parse_args()
    main(db_path=args.db_path, dry_run=args.dry_run)
