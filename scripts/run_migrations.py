from __future__ import annotations

import argparse
import os
from pathlib import Path
from dotenv import load_dotenv

load_dotenv()
MIGRATION_DIR = Path("migrations")
MIGRATION_ORDER = [
    "001_etl_pipelines.sql",
    "002_etl_column_mappings.sql",
    "003_etl_transform_rules.sql",
    "004_etl_validation_rules.sql",
    "005_etl_run_audit.sql",
    "006_etl_source_schemas.sql",
    "007_etl_data_quality_results.sql",
    "008_etl_masking_audit.sql",
    "009_etl_pipeline_tags.sql",
]


def run_migrations(db_url: str, dry_run: bool = False) -> None:
    print(f"Target: {db_url}")
    print(f"Mode:   {'DRY RUN (no changes)' if dry_run else 'LIVE'}\n")

    if not dry_run:
        from sqlalchemy import create_engine, text
        engine = create_engine(db_url)

    applied = 0
    for filename in MIGRATION_ORDER:
        path = MIGRATION_DIR / filename
        if not path.exists():
            print(f"  ⚠  MISSING: {filename}")
            continue

        sql = path.read_text()
        if dry_run:
            print(f"  [DRY RUN] Would apply: {filename}")
            print(f"    {sql[:120].strip()!r}...")
        else:
            try:
                with engine.begin() as conn:
                    # Split on semicolons to handle multi-statement files
                    for statement in sql.split(";"):
                        stmt = statement.strip()
                        if stmt:
                            conn.execute(text(stmt))
                print(f"  ✓ Applied: {filename}")
                applied += 1
            except Exception as exc:
                print(f"  ✗ Failed:  {filename} — {exc}")
                raise

    if dry_run:
        print(
            f"\nDry run complete. {len(MIGRATION_ORDER)} migrations would be applied.")
    else:
        print(f"\n{applied}/{len(MIGRATION_ORDER)} migrations applied successfully.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Apply ETL config database migrations")
    parser.add_argument(
        "--db-url",
        default=os.environ.get("ETL_DB_URL", ""),
        help="PostgreSQL connection URL (default: ETL_DB_URL env var)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print SQL without executing",
    )
    args = parser.parse_args()

    if not args.db_url and not args.dry_run:
        print("Error: --db-url or ETL_DB_URL environment variable required.")
        raise SystemExit(1)

    run_migrations(db_url=args.db_url or "dry_run_placeholder",
                   dry_run=args.dry_run)
