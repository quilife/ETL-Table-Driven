# Table-Driven ETL Framework

A production-grade, metadata-driven ETL pipeline framework where **all business logic lives in config — not code**. Adding a new pipeline requires zero Python. You drop a JSON file and run.

[![Python](https://img.shields.io/badge/Python-3.11+-3776AB?style=flat-square&logo=python&logoColor=white)](https://python.org)
[![Polars](https://img.shields.io/badge/Polars-default_engine-CD792C?style=flat-square)](https://pola.rs)
[![DuckDB](https://img.shields.io/badge/DuckDB-embedded_SQL-FFF000?style=flat-square)](https://duckdb.org)
[![Tests](https://img.shields.io/badge/tests-128_passing-brightgreen?style=flat-square)]()
[![Sectors](https://img.shields.io/badge/sectors-12-blue?style=flat-square)]()

---

## The Core Idea

In a typical ETL project, every new data source means new Python code. This project flips that completely.

**The Python engine is fixed and never changes. Everything that differs between pipelines — column names, data types, PII masking rules, validation conditions, load strategy, source, target — is stored as config.**

```
┌──────────────────────────────────────────────────────┐
│                    Config (JSON / DB)                │
│                                                      │
│  source  →  rename columns  →  mask PII             │
│  cast types  →  validate  →  load strategy          │
│  target path (local file or s3://)                  │
└────────────────────────┬─────────────────────────────┘
                         │  read at runtime
                         ▼
┌──────────────────────────────────────────────────────┐
│               Fixed Python Engine                    │
│                                                      │
│   1. Extract   →   2. Map & Cast   →   3. Transform │
│   4. Validate  →   5. Load         →   6. Audit     │
└──────────────────────────────────────────────────────┘
                         │
                         ▼
         Local Parquet  /  S3  /  PostgreSQL  /  DuckDB
         BigQuery  /  Snowflake  /  Delta Lake
```

---

## Quick Start

### 1. Install

```bash
git clone https://github.com/yourname/table-driven-etl.git
cd table-driven-etl

python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Generate sample data

```bash
# Finance only
python scripts/generate_sample_data.py --rows 1000

# All 12 sectors at once
python scripts/generate_all_sectors.py --rows 500
```

### 3. Run your first pipeline

```bash
python -m etl run --pipeline finance_transactions
```

The framework reads the config, extracts the CSV, renames columns, masks PII, validates data quality, and writes Parquet — zero code required.

### 4. Common commands

```bash
python -m etl run-domain --domain finance        # run all finance pipelines
python -m etl list                               # list all active pipelines
python -m etl list --domain health              # filter by domain
python -m etl info --pipeline finance_transactions  # show full config detail
python -m etl validate --pipeline finance_transactions  # dry-run check
python -m etl engines                           # list registered engines
```

### 5. Run the test suite

```bash
pytest                          # 128 tests, ~4 seconds, no external services
pytest tests/unit/              # unit tests only
pytest tests/integration/       # end-to-end with temp files
pytest --cov=src --cov-report=html
```

---

## How a Pipeline Runs

Every pipeline runs the same **6 fixed steps** in the same order, always. The sequence is enforced by `BaseETLRunner` and cannot be changed by subclasses.

```
Source (CSV / DB / S3 / API)
         │
         ▼
  ┌─────────────┐
  │  1. Extract │  Read raw data. Applies watermark filter if incremental.
  └──────┬──────┘
         │
         ▼
  ┌─────────────────┐
  │  2. Map & Cast  │  Rename columns → cast types → mask PII (Strategy pattern).
  └──────┬──────────┘  Every PII field is recorded in etl_masking_audit.
         │
         ▼
  ┌───────────────┐
  │  3. Transform │  Apply expression-based derived columns in priority order.
  └──────┬────────┘  Rules with engine_filter skip if engine does not match.
         │
         ▼
  ┌───────────────┐
  │  4. Validate  │  Run data quality rules (Chain of Responsibility).
  └──────┬────────┘  severity=error → pipeline halts, nothing is loaded.
         │            severity=warn  → logged, pipeline continues.
         ▼
  ┌──────────┐
  │  5. Load │  Write to target using the configured load strategy.
  └──────┬───┘
         │
         ▼
  ┌──────────┐
  │  6. Audit│  Write to etl_run_audit + etl_data_quality_results + etl_masking_audit.
  └──────────┘
         │
         ▼
Target (Local / S3 / PostgreSQL / DuckDB / BigQuery / Snowflake)
```

---

## Pipeline Config in Depth

Each pipeline is one JSON file in `config/pipelines/`. It has four sections.

### Section 1 — Pipeline definition

```json
{
	"pipeline": {
		"pipeline_id": 1,
		"pipeline_name": "finance_transactions",
		"domain": "finance",
		"execution_engine": "polars",
		"source_type": "csv",
		"source_config": {
			"path": "data/finance/raw/transactions.csv"
		},
		"target_type": "parquet",
		"target_config": {
			"path": "data/finance/processed/transactions.parquet"
		},
		"load_strategy": "append",
		"is_incremental": true,
		"watermark_column": "transaction_date"
	}
}
```

For S3, swap the path — everything else stays the same:

```json
"source_config": { "path": "s3://my-data-lake/finance/raw/transactions.csv" },
"target_config": { "path": "s3://my-data-lake/finance/processed/transactions.parquet" }
```

| Field              | Options                                                                        | Notes                                                                |
| ------------------ | ------------------------------------------------------------------------------ | -------------------------------------------------------------------- |
| `execution_engine` | `polars` `duckdb` `pandas` `pyspark` `sqlalchemy` `dbt` `bigquery` `snowflake` | Selected at runtime — override with `--engine` flag                  |
| `source_type`      | `csv` `parquet` `ndjson` `postgresql` `duckdb` `s3_csv` `s3_parquet` `hl7`     | `s3_*` aliases make intent explicit                                  |
| `target_type`      | `parquet` `csv` `postgresql` `duckdb` `s3_parquet` `s3_csv`                    |                                                                      |
| `load_strategy`    | `append` `upsert` `merge` `overwrite` `delta-merge`                            | See Load Strategies section                                          |
| `is_incremental`   | `true` / `false`                                                               | If true, `watermark_column` is required                              |
| `watermark_column` | column name                                                                    | Rows where this column is less than or equal to last run are skipped |

### Section 2 — Column mappings

Rename, cast, set defaults, and mask PII — all from config.

```json
"column_mappings": [
  {
    "source_column": "txn_id",
    "target_column": "transaction_id",
    "cast_type": "string"
  },
  {
    "source_column": "acct_no",
    "target_column": "account_number",
    "is_pii": true,
    "mask_strategy": "hash_sha256",
    "cast_type": "string"
  },
  {
    "source_column": "card_pan",
    "target_column": "card_number",
    "is_pii": true,
    "mask_strategy": "mask_last4",
    "cast_type": "string"
  },
  {
    "source_column": "amt",
    "target_column": "amount",
    "cast_type": "float",
    "default_value": "0.0"
  }
]
```

**PII masking strategies:**

| Key           | What it produces                       | Used for                                   |
| ------------- | -------------------------------------- | ------------------------------------------ |
| `hash_sha256` | 64-char hex digest — `4d8ab72f947a...` | Account numbers, SSNs, national IDs, MRNs  |
| `mask_last4`  | `************1234`                     | Card PANs, phone numbers                   |
| `redact`      | `REDACTED`                             | Full names, salary, medical diagnoses      |
| `pseudonym`   | `PSE-A3F9D2C1...` — deterministic      | User IDs for ML datasets (preserves joins) |

**Cast types:** `string` `int` `float` `date` `bool`

Every masked field is logged to `etl_masking_audit` with the strategy used, row count, and null count — satisfying GDPR Article 30, HIPAA, and PCI-DSS audit requirements automatically.

### Section 3 — Transform rules

Derived columns calculated at runtime from expressions.

```json
"transform_rules": [
  {
    "target_column": "amount_usd",
    "expression": "amount * exchange_rate",
    "priority": 10,
    "engine_filter": null
  },
  {
    "target_column": "spark_specific_col",
    "expression": "some_spark_sql_expr(amount)",
    "priority": 20,
    "engine_filter": "pyspark"
  }
]
```

Rules run in ascending `priority` order — lower number runs first. A rule at priority 20 can safely reference a column created by priority 10. `engine_filter: null` runs on all engines. A named engine skips all others.

### Section 4 — Validation rules

Data quality gates that run before any data is loaded.

```json
"validation_rules": [
  {
    "rule_name": "positive_amount",
    "column_name": "amount",
    "condition": "amount >= 0",
    "severity": "error"
  },
  {
    "rule_name": "valid_currency",
    "column_name": "currency_code",
    "condition": "currency_code IN ('USD','PHP','EUR','GBP','SGD','JPY','AUD')",
    "severity": "error"
  },
  {
    "rule_name": "country_present",
    "column_name": "merchant_country",
    "condition": "merchant_country IS NOT NULL",
    "severity": "warn"
  }
]
```

`severity: error` — any failing row halts the pipeline immediately. The target is not written. Failing row count and up to 10 sample bad values are recorded in `etl_data_quality_results`.

`severity: warn` — failures are logged and recorded, but the pipeline continues and loads all data.

**Supported condition syntax:**

```
column >= 0
column <= 10000
column IN ('A', 'B', 'C')
column NOT IN ('DELETED', 'BANNED')
column IS NOT NULL
column IS NULL
```

---

## Source & Target Combinations

The Polars executor handles all mixed-source pipelines. Use the table below to pick the right `execution_engine`, `source_type`, and `target_type` for your use case.

| Source        | Target        | `execution_engine` | `source_type` | `target_type` |
| ------------- | ------------- | ------------------ | ------------- | ------------- |
| Local CSV     | Local Parquet | `polars`           | `csv`         | `parquet`     |
| Local CSV     | PostgreSQL    | `polars`           | `csv`         | `postgresql`  |
| Local CSV     | S3 Parquet    | `polars`           | `csv`         | `s3_parquet`  |
| S3 CSV        | Local Parquet | `polars`           | `s3_csv`      | `parquet`     |
| S3 CSV        | S3 Parquet    | `polars`           | `s3_csv`      | `s3_parquet`  |
| S3 CSV        | PostgreSQL    | `polars`           | `s3_csv`      | `postgresql`  |
| S3 Parquet    | PostgreSQL    | `polars`           | `s3_parquet`  | `postgresql`  |
| PostgreSQL    | Local Parquet | `polars`           | `postgresql`  | `parquet`     |
| PostgreSQL    | S3 Parquet    | `polars`           | `postgresql`  | `s3_parquet`  |
| PostgreSQL    | PostgreSQL    | `polars`           | `postgresql`  | `postgresql`  |
| Local Parquet | PostgreSQL    | `polars`           | `parquet`     | `postgresql`  |

> **SQLAlchemy executor is DB → DB only.** Its `read()` method queries a SQL
> table — it cannot read CSV or Parquet files. Use `execution_engine: "polars"`
> for any pipeline where the source is a file (local or S3). See the
> [Execution Engines](#execution-engines) section for details.

---

## PostgreSQL Targets

### CSV → PostgreSQL

Read a local CSV file and load it into a PostgreSQL table.

```json
{
	"pipeline": {
		"pipeline_id": 1,
		"pipeline_name": "finance_transactions_postgresql",
		"domain": "finance",
		"dataset_key": "transactions",
		"execution_engine": "polars",
		"source_type": "csv",
		"source_config": {
			"path": "data/finance/raw/transactions.csv",
			"delimiter": ","
		},
		"target_type": "postgresql",
		"target_config": {
			"table": "transactions",
			"schema": "public"
		},
		"load_strategy": "append",
		"is_incremental": false,
		"watermark_column": null,
		"active": true
	}
}
```

Set the connection string in `.env`:

```dotenv
ETL_TARGET_DB_URL=postgresql://user:pass@localhost:5432/finance_db
```

Or inline in `target_config` — this takes priority over the env var:

```json
"target_config": {
  "db_url": "postgresql://user:pass@localhost:5432/finance_db",
  "table": "transactions",
  "schema": "public"
}
```

> **The target table must exist before the first run.** The framework does not
> auto-create tables. Create it with columns matching your `target_column` names
> from `column_mappings` (after all renaming and masking has been applied).
> The exception is `load_strategy: "overwrite"` — that drops and recreates the
> table automatically on every run.

**Example DDL** for the transactions pipeline above:

```sql
CREATE TABLE IF NOT EXISTS public.transactions (
    transaction_id      TEXT,
    account_number      TEXT,
    card_number         TEXT,
    amount              DOUBLE PRECISION,
    currency_code       TEXT DEFAULT 'USD',
    transaction_date    DATE,
    merchant_country    TEXT,
    card_issuer_country TEXT,
    exchange_rate       DOUBLE PRECISION DEFAULT 1.0,
    amount_usd          DOUBLE PRECISION
);
```

Include any columns created by `transform_rules` (e.g. `amount_usd`) — they are
added to the DataFrame before the load step.

---

### S3 CSV → PostgreSQL

The most common production pattern — read raw files from a data lake and load
into a relational warehouse. Change only `source_type` and `source_config.path`
compared to the local CSV example above:

```json
{
	"pipeline": {
		"pipeline_id": 1,
		"pipeline_name": "finance_transactions_postgresql",
		"domain": "finance",
		"dataset_key": "transactions",
		"execution_engine": "polars",
		"source_type": "s3_csv",
		"source_config": {
			"path": "s3://my-bucket/finance/raw/transactions.csv",
			"delimiter": ","
		},
		"target_type": "postgresql",
		"target_config": {
			"table": "transactions",
			"schema": "public"
		},
		"load_strategy": "append",
		"is_incremental": true,
		"watermark_column": "transaction_date",
		"active": true
	}
}
```

Requires S3 credentials in `.env` (see [S3 Support](#s3-support)) and
`ETL_TARGET_DB_URL` pointing to your PostgreSQL instance.

---

### S3 Parquet → PostgreSQL

Same as above but for Parquet sources — common when reading from a processed
data lake layer:

```json
"execution_engine": "polars",
"source_type": "s3_parquet",
"source_config": {
  "path": "s3://my-bucket/finance/processed/transactions.parquet"
},
"target_type": "postgresql",
"target_config": {
  "table": "transactions",
  "schema": "public"
}
```

---

### PostgreSQL → PostgreSQL

Read from one database and write to another. Use `polars` as the engine — it
handles both the read and write via SQLAlchemy under the hood:

```json
"execution_engine": "polars",
"source_type": "postgresql",
"source_config": {
  "db_url": "postgresql://source_user:source_pass@localhost:5433/source_db",
  "table": "raw_transactions",
  "schema": "public"
},
"target_type": "postgresql",
"target_config": {
  "db_url": "postgresql://target_user:target_pass@localhost:5434/analytics_db",
  "table": "transactions",
  "schema": "public"
}
```

Or use environment variables instead of inline `db_url`:

```dotenv
ETL_SOURCE_DB_URL=postgresql://source_user:source_pass@localhost:5433/source_db
ETL_TARGET_DB_URL=postgresql://target_user:target_pass@localhost:5434/analytics_db
```

You can also supply a custom query instead of reading an entire table:

```json
"source_config": {
  "query": "SELECT * FROM public.raw_transactions WHERE status = 'active'",
  "schema": "public"
}
```

---

### PostgreSQL → S3 Parquet

Read from a relational database and write to a data lake:

```json
"execution_engine": "polars",
"source_type": "postgresql",
"source_config": {
  "table": "transactions",
  "schema": "public"
},
"target_type": "s3_parquet",
"target_config": {
  "path": "s3://my-bucket/finance/processed/transactions.parquet"
}
```

---

## S3 Support

S3 paths work transparently in `source_config.path` and `target_config.path`.
Just use an `s3://` URI — no other field changes.

### Reading from S3

```json
"source_type": "s3_parquet",
"source_config": { "path": "s3://my-lake/finance/raw/transactions.parquet" }
```

```json
"source_type": "s3_csv",
"source_config": { "path": "s3://my-lake/health/raw/claims.csv", "delimiter": "," }
```

### Writing to S3

```json
"target_type": "s3_parquet",
"target_config": { "path": "s3://my-lake/finance/processed/transactions.parquet" }
```

With partitioning:

```json
"target_config": {
  "path": "s3://my-lake/finance/processed/transactions/",
  "partition_by": ["transaction_month"]
}
```

All five load strategies (`append`, `upsert`, `merge`, `overwrite`, `delta-merge`)
work with S3 paths. For upsert and merge, the executor reads the existing S3
object, applies the merge logic in memory, and writes back.

### S3-compatible stores (MinIO, LocalStack)

Set `AWS_ENDPOINT_URL` and the same executor handles real AWS, MinIO, or
LocalStack identically:

```bash
# MinIO (local dev / on-premise data lake)
export AWS_ENDPOINT_URL=http://localhost:9000
export AWS_ACCESS_KEY_ID=minioadmin
export AWS_SECRET_ACCESS_KEY=minioadmin

# LocalStack (CI integration testing)
export AWS_ENDPOINT_URL=http://localhost:4566
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test
```

### Engine S3 support

| Engine    | Read S3 | Write S3 | How                                            |
| --------- | ------- | -------- | ---------------------------------------------- |
| `polars`  | ✅      | ✅       | Native `storage_options` via fsspec/s3fs       |
| `duckdb`  | ✅      | ✅       | httpfs extension (auto-installed on first use) |
| `pandas`  | ✅      | ✅       | Via s3fs                                       |
| `pyspark` | ✅      | ✅       | Hadoop S3A connector (built-in)                |

```bash
pip install s3fs    # required for polars + pandas S3
pip install boto3   # required for explicit upload/download utilities
```

---

## Execution Engines

Change `execution_engine` in config, or override at runtime with no code changes.

| Key          | Engine               | Best for                                                                        |
| ------------ | -------------------- | ------------------------------------------------------------------------------- |
| `polars`     | Polars               | **Default.** Rust-backed, fast. Handles local files, S3, and PostgreSQL targets |
| `duckdb`     | DuckDB               | SQL-heavy transforms, analytical queries, zero-infrastructure                   |
| `pandas`     | Pandas               | Compatibility with existing data science tooling                                |
| `pyspark`    | PySpark + Delta Lake | Very large datasets — CDRs, clickstream, meter reads                            |
| `sqlalchemy` | SQLAlchemy           | Legacy RDBMS sources and targets (DB → DB only)                                 |
| `dbt`        | dbt                  | SQL-native transform layer for actuarial / financial models                     |
| `bigquery`   | Google BigQuery      | GCP analytics warehouse                                                         |
| `snowflake`  | Snowflake            | Snowflake DWH targets                                                           |

> **SQLAlchemy executor limitations.**
> The `sqlalchemy` engine reads from a SQL table only — its `read()` method
> does not understand file paths. It cannot read CSV, Parquet, or S3 sources.
> Use it only when both source and target are relational databases.
>
> Additionally, `write_upsert`, `write_merge`, and `write_delta_merge` in the
> SQLAlchemy executor currently behave as a plain `append` — there is no
> `ON CONFLICT DO UPDATE` logic. For a true upsert into PostgreSQL, use
> `execution_engine: "polars"` with `target_type: "postgresql"`.

**Override at runtime:**

```bash
python -m etl run --pipeline finance_transactions --engine duckdb
```

**Add a new engine in 3 steps with zero changes to existing files:**

```python
# 1. Implement the interface
class RedshiftExecutor(BaseExecutor):
    def read(self, source_config): ...
    def write_append(self, df, target_config): ...
    def write_merge(self, df, target_config): ...
    def write_upsert(self, df, target_config): ...
    def write_overwrite(self, df, target_config): ...
    def write_delta_merge(self, df, target_config): ...
    def apply_expression(self, df, target_col, expression): ...

# 2. Register it (one line)
EngineFactory.register("redshift", RedshiftExecutor)

# 3. Use it — set execution_engine = "redshift" in any pipeline JSON
```

Third-party packages can also self-register via Python `entry_points`:

```toml
[project.entry-points."etl.executors"]
redshift = "mypackage.executors:RedshiftExecutor"
```

---

## Load Strategies

| Strategy    | Key           | Behaviour                            | Typical use                                   |
| ----------- | ------------- | ------------------------------------ | --------------------------------------------- |
| Append      | `append`      | Add rows, never modify existing      | Event logs, CDRs, clickstream, meter reads    |
| Merge       | `merge`       | Dedup by key — keep newest           | Inventory sync, merchant settlements          |
| Upsert      | `upsert`      | Insert new + update existing by key  | KYC refresh, subscriptions, property listings |
| Overwrite   | `overwrite`   | Delete all and reload                | Monthly snapshots, price indices              |
| Delta Merge | `delta-merge` | SCD Type 2 — close old row, open new | Employee org hierarchy, claim lifecycle       |

For `upsert`, `merge`, and `delta-merge`, specify the key in `target_config`:

```json
"target_config": {
  "path": "s3://my-lake/health/processed/claims.parquet",
  "merge_keys": ["claim_id"]
}
```

For PostgreSQL targets with `upsert`, specify `merge_keys` in `target_config` as well:

```json
"target_config": {
  "table": "customers_kyc",
  "schema": "public",
  "merge_keys": ["customer_id"]
}
```

> **Note:** Upsert into PostgreSQL requires the `polars` engine. The `sqlalchemy`
> executor's upsert behaves as append only. The target table must also exist
> and have a primary key or unique constraint on the `merge_keys` column(s)
> for conflict resolution to work correctly.

---

## All 12 Sectors

The same framework runs every sector. Only the config rows change.

| Domain             | Pipelines                               | Load strategy               | PII handled                              |
| ------------------ | --------------------------------------- | --------------------------- | ---------------------------------------- |
| **Finance**        | transactions, customers_kyc, aml_alerts | append, upsert, delta-merge | card_pan mask_last4, SSN/account hash    |
| **Healthcare**     | patients, claims                        | upsert, delta-merge         | name/DOB redact, SSN/MRN hash            |
| **E-commerce**     | orders, inventory                       | append, merge               | customer_id pseudonym                    |
| **Telco**          | cdr, subscribers                        | append, upsert              | MSISDN mask_last4                        |
| **Logistics**      | shipments                               | upsert                      | sender/recipient redact                  |
| **HR**             | employees, payroll                      | delta-merge                 | salary redact, email/ID hash             |
| **Retail Banking** | pos_transactions                        | append                      | card mask_last4, fraud flag              |
| **Insurance**      | claims                                  | delta-merge                 | claimant hash, FNOL→settlement lifecycle |
| **Energy**         | meter_reads                             | append                      | account hash, tamper detection           |
| **Real Estate**    | listings                                | upsert                      | owner hash                               |
| **Media**          | viewing_events                          | append                      | user pseudonym                           |
| **Government**     | permits                                 | upsert                      | applicant hash/redact, immutable audit   |

---

## Adding a New Pipeline

No Python. No code review on the engine. Just a JSON file.

```bash
# 1. Copy the nearest sector as a template
cp config/pipelines/finance_transactions.json config/pipelines/my_pipeline.json

# 2. Edit the JSON:
#    - Set a unique pipeline_id and pipeline_name
#    - Set domain, source_config.path, target_config.path
#    - Update column_mappings to match your source columns
#    - Add validation_rules for your data quality requirements
#    - Set load_strategy to match your update pattern

# 3. If target is PostgreSQL, create the table first (see PostgreSQL Targets section)

# 4. Validate the config (no data moved)
python -m etl validate --pipeline my_pipeline

# 5. Run it
python -m etl run --pipeline my_pipeline
```

---

## Config Store Options

The framework reads configs from JSON files by default. Switch to a database
for production with just an environment variable.

| `ETL_DB_URL` value                    | What it does                                         |
| ------------------------------------- | ---------------------------------------------------- |
| `json://config/pipelines`             | Reads JSON files directly — default, no setup needed |
| `duckdb://./config/etl_config.duckdb` | Persistent local DuckDB store                        |
| `postgresql://user:pw@host:5432/db`   | Production PostgreSQL                                |

```bash
# Bootstrap a DuckDB store from JSON configs
python scripts/setup_duckdb.py

# Run PostgreSQL migrations
psql -U postgres -d etl_config -f migrations/001_etl_pipelines.sql
# repeat for 002 through 009
```

---

## Audit Trail

Three tables are written automatically after every run.

**`etl_run_audit`** — one row per pipeline run

```
run_id | pipeline_id | execution_engine | run_started | run_ended
rows_extracted | rows_loaded | status | error_message | config_snapshot
```

**`etl_data_quality_results`** — one row per validation rule per run

```
rule_name | rows_evaluated | rows_passed | rows_failed | pass_rate_pct
sample_failing_values (up to 10 examples of bad data)
```

**`etl_masking_audit`** — one row per PII column per run, immutable

```
source_column | target_column | mask_strategy_applied | pii_classification
rows_masked | rows_null_skipped | framework_version
```

The masking audit satisfies GDPR Article 30, HIPAA audit requirements, and
PCI-DSS data handling obligations — automatically, with no extra code per pipeline.

---

## Project Structure

```
table-driven-etl/
│
├── config/pipelines/           ← One JSON file per pipeline (20 pipelines, 12 sectors)
│   ├── finance_transactions.json
│   ├── health_claims.json
│   └── ...
│
├── src/
│   ├── core/
│   │   ├── base_etl_runner.py      ← Fixed 6-step engine (Template Method)
│   │   ├── engine_factory.py       ← Registry + plugin hook (Factory Method)
│   │   └── pipeline_command.py     ← Encapsulates a run request (Command)
│   │
│   ├── infrastructure/
│   │   ├── models.py               ← Pydantic v2 models for all 9 config tables
│   │   ├── config_repository.py    ← DuckDB + PostgreSQL + JSON (Repository)
│   │   └── s3.py                   ← S3 utilities: credentials, upload, download, list
│   │
│   ├── executors/
│   │   ├── polars_executor.py      ← Default engine (local + S3 read/write + PostgreSQL write)
│   │   ├── duckdb_executor.py      ← SQL engine (local + S3 via httpfs)
│   │   ├── pandas_executor.py      ← Compatibility engine
│   │   └── other_executors.py      ← PySpark, dbt, BigQuery, Snowflake, SQLAlchemy
│   │
│   ├── strategies/
│   │   ├── load_strategy.py        ← 5 load strategies (Strategy)
│   │   └── mask_strategy.py        ← 4 mask strategies (Strategy)
│   │
│   ├── chains/
│   │   ├── validation_chain.py     ← halt-on-error / warn-and-continue
│   │   └── transformation_chain.py ← priority order + engine_filter
│   │
│   ├── adapters/
│   │   └── adapters.py             ← Fixed-width, XML, HL7/FHIR, FedEx, DHL, J&T
│   │
│   ├── audit/
│   │   └── audit_logger.py         ← Writes all 3 audit tables
│   │
│   └── cli.py                      ← Typer CLI
│
├── migrations/                 ← 9 SQL files (001–009) for PostgreSQL setup
│
├── tests/
│   ├── unit/                   ← 9 files, 128 tests, no external services needed
│   ├── integration/            ← End-to-end with temp files + in-memory DuckDB
│   └── builders/               ← Fluent PipelineConfigBuilder for test fixtures
│
├── scripts/
│   ├── generate_sample_data.py     ← Finance CSV sample data
│   ├── generate_all_sectors.py     ← All 12 sectors in one command
│   └── setup_duckdb.py             ← Bootstrap local DuckDB config store
│
├── dags/
│   ├── finance_domain.py           ← Airflow DAG (daily, task per pipeline)
│   └── all_domains.py              ← 11 remaining domain DAGs
│
├── .env.example
├── QUICKSTART.md
├── requirements.txt
└── pyproject.toml
```

---

## Design Patterns Reference

| Pattern                     | File                                             | What it does here                                                                                    |
| --------------------------- | ------------------------------------------------ | ---------------------------------------------------------------------------------------------------- |
| **Repository**              | `config_repository.py`                           | Same interface for JSON, DuckDB, and PostgreSQL. Tests use in-memory DuckDB with zero setup.         |
| **Factory Method**          | `engine_factory.py`                              | Registry dict maps engine key to executor class. Adding a new engine is one line.                    |
| **Strategy**                | `load_strategy.py`, `mask_strategy.py`           | Both are swappable at runtime from config. No pipeline code changes when switching strategies.       |
| **Template Method**         | `base_etl_runner.py`                             | `run()` is final — the 6-step sequence cannot be reordered. Individual steps are overridable.        |
| **Chain of Responsibility** | `validation_chain.py`, `transformation_chain.py` | Validation halts on error, continues on warn. Transforms skip rules that do not match engine_filter. |
| **Command**                 | `pipeline_command.py`                            | `RunPipelineCommand` can be serialised to JSON and queued for Airflow, Celery, or any scheduler.     |
| **Adapter**                 | `adapters/adapters.py`                           | Normalises fixed-width, XML, HL7/FHIR, and carrier APIs into a standard Polars DataFrame.            |
| **Builder**                 | `tests/builders/pipeline_config_builder.py`      | Fluent API for building test fixtures — eliminates boilerplate across 128 tests.                     |

---

## Environment Variables

Copy `.env.example` to `.env`.

```bash
# Config store (required — pick one)
ETL_DB_URL=json://config/pipelines           # default, no DB needed
# ETL_DB_URL=duckdb://./config/etl.duckdb    # local persistent
# ETL_DB_URL=postgresql://user:pw@host/db    # production

# Relational DB sources/targets
# Used when db_url is not set directly in source_config / target_config
# Supports: postgresql:// mysql+pymysql:// mssql+pyodbc:// sqlite:/// oracle+cx_oracle://
# ETL_SOURCE_DB_URL=postgresql://user:pw@host:5432/source_db
# ETL_TARGET_DB_URL=postgresql://user:pw@host:5432/target_db

# AWS S3 (required for any s3:// path)
# AWS_ACCESS_KEY_ID=your-access-key
# AWS_SECRET_ACCESS_KEY=your-secret-key
# AWS_SESSION_TOKEN=session-token           # temporary credentials only
# AWS_DEFAULT_REGION=ap-southeast-1
# AWS_ENDPOINT_URL=http://localhost:9000    # MinIO / LocalStack — omit for real AWS

# Google BigQuery
# GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json

# Snowflake
# SNOWFLAKE_ACCOUNT=your-account.snowflakecomputing.com
# SNOWFLAKE_USER=etl_user
# SNOWFLAKE_PASSWORD=your-password
```

> **db_url priority:** If `db_url` is set inside `source_config` or
> `target_config` in the JSON, it takes priority over the corresponding
> environment variable. Use the env var for shared credentials and override
> inline for pipelines that need a different database.

---

## CLI Reference

```bash
python -m etl run --pipeline <name>                  # run one pipeline
python -m etl run --pipeline <name> --engine duckdb  # override engine
python -m etl run --pipeline <name> --dry-run        # validate config only, no execution
python -m etl run-domain --domain <name>             # run all pipelines in a domain

python -m etl list                                   # all active pipelines
python -m etl list --domain <name>                   # filter by domain
python -m etl info --pipeline <name>                 # show full config breakdown
python -m etl validate --pipeline <name>             # config check, no data moved
python -m etl engines                                # show all registered engines
python -m etl seed --pipeline <name>                 # load JSON config into DuckDB store
```

---

## FAQ

**Do I need a database to run this?**
No. The default `ETL_DB_URL=json://config/pipelines` reads JSON files directly. Nothing extra required for local development.

**How do I add a completely new pipeline?**
Create a JSON file in `config/pipelines/`, set a unique `pipeline_id` and `pipeline_name`, run `python -m etl run --pipeline your_name`. No Python required.

**How do I connect to a different relational database?**
Set `ETL_SOURCE_DB_URL` or `ETL_TARGET_DB_URL` to any SQLAlchemy connection string. PostgreSQL, MySQL, MSSQL, SQLite, and Oracle all work without code changes. Alternatively, set `db_url` directly inside `source_config` or `target_config` — this takes priority over the environment variable.

**What happens when a validation rule fails?**
`severity: error` — pipeline stops immediately, target is untouched, failure details written to `etl_data_quality_results`. `severity: warn` — failure is logged and recorded, pipeline continues and loads all data.

**How does incremental loading work?**
Set `is_incremental: true` and `watermark_column` to a date/timestamp column. Each run only processes rows where that column is strictly greater than the last recorded watermark. The very first run loads everything.

**Why does my incremental pipeline reload all rows on every run?**
`_get_last_watermark()` in `BaseETLRunner` returns `None` by default, which skips the watermark filter and causes every run to load all rows. To enable true incremental loads, subclass `BaseETLRunner` and override `_get_last_watermark()` to read the last `run_ended` timestamp from `etl_run_audit` for the current pipeline.

**Do I need to create the PostgreSQL table before running?**
Yes, for `load_strategy: "append"`, `"upsert"`, `"merge"`, and `"delta-merge"` — the table must exist before the first run. Column names must match your `target_column` values in `column_mappings`, and any columns produced by `transform_rules` must also be present. For `load_strategy: "overwrite"`, the table is dropped and recreated automatically on every run.

**Which engine should I use for CSV to PostgreSQL?**
Use `execution_engine: "polars"`. The `sqlalchemy` executor cannot read CSV or Parquet files — it only supports SQL table sources. The Polars executor handles CSV, Parquet, S3, and PostgreSQL natively.

**Can I use S3 for source and target at the same time?**
Yes. `source_config.path` and `target_config.path` are completely independent. You can read from one S3 bucket and write to another, or mix local paths and S3 URIs freely.

**Can I read from PostgreSQL and write to S3?**
Yes. Set `source_type: "postgresql"` with a `db_url` or `ETL_SOURCE_DB_URL`, and `target_type: "s3_parquet"` with an `s3://` path. Use `execution_engine: "polars"`.

**Can I run the same pipeline with a different engine?**
Yes. `python -m etl run --pipeline finance_transactions --engine duckdb` overrides the engine for that run only. The config file is not changed.

**How do I add a new execution engine?**
Subclass `BaseExecutor`, implement the 7 required methods, call `EngineFactory.register("key", YourExecutor)`. No changes to any existing file.

**Where does PII masking happen?**
Step 2 (Map & Cast), column by column, driven by `is_pii` and `mask_strategy` in column mappings. It is not a separate pipeline stage. Every masked field is logged to `etl_masking_audit`.

---

## License

MIT — see LICENSE for details.
