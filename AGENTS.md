# AGENTS.md

## Setup commands

- Install: Docker and Docker Compose required (16GB RAM, ~20GB disk)
- Run full pipeline: `make pipeline`
- Run individual stages:
  - `make ingest` - Download data from NYC TLC
  - `make load-raw` - Load into Iceberg tables
  - `make transform` - Build dimensional model
  - `make serve` - Load into YugabyteDB
- Start database: `make db-up`
- Stop database: `make db-down`
- Clean up: `make clean`

## Code style

- Python 3.11+ with type hints
- Ruff linting with line-length 100
- Single quotes avoided, double quotes preferred
- Job structure: `jobs/{job_name}/{job_name}.py`
- Shared config: `jobs/common/storage_config.py`

## Testing instructions

- Run tests: `pytest jobs/tests/ -v --tb=short`
- Set environment: `ENVIRONMENT=local GCP_PROJECT_ID=test-project`
- Fixtures located in `jobs/tests/conftest.py`
- Lint check: `ruff check jobs/ dags/`
- Format check: `ruff format jobs/ dags/ --check`

## Project structure

```
jobs/
├── common/storage_config.py    # Environment-aware path resolution
├── ingest_taxi_data/           # Download trip parquet files
├── ingest_taxi_zone_lookup/    # Download zone CSV
├── load_raw_trip_data/         # MERGE into Iceberg
├── load_raw_taxi_zone_lookup/  # MERGE into Iceberg
├── build_dimensional_model/    # Star schema creation
├── load_yugabytedb/            # Serve to DB (local) or BigQuery (GCP)
└── tests/                      # pytest unit tests

dags/
├── nyc_taxi_pipeline.py        # Airflow DAG for Cloud Composer
└── config/pipeline_config.py   # GCP configuration

terraform/
├── modules/                    # Reusable infrastructure modules
└── environments/{dev,staging,prod}/
```

## Architecture

- Medallion architecture: Landing -> Raw -> Curated -> Serving
- Landing: Downloaded parquet/CSV files from NYC TLC
- Raw: Iceberg tables with MERGE INTO for deduplication
- Curated: Star schema dimensional model (MERGE + SCD Type 2)
- Serving: BigQuery (GCP) or YugabyteDB (local)

## Environment handling

- Variable: `ENVIRONMENT` (local, dev, staging, prod)
- Config module: `jobs/common/storage_config.py`
- Usage:
  ```python
  from common.storage_config import get_environment, get_storage_paths
  env = get_environment()
  paths = get_storage_paths()
  ```

## Spark/Iceberg patterns

- Catalogs: `raw`, `dimensional`, `local`
- Raw layer: MERGE INTO for idempotent loads
- Fact table: MERGE INTO on trip_key for idempotent updates
- Reference dimensions: SCD Type 2 (dim_location, dim_vendor, dim_rate_code, dim_payment_type)
- Static dimensions: Full rebuild each run (dim_date, dim_time)
- Configure GCS connector for cloud environments
- Partition fact tables by `month(pickup_datetime)`

## Terraform

- Modules in `terraform/modules/` (networking, storage, bigquery, composer, dataproc, iam)
- Environment configs in `terraform/environments/{dev,staging,prod}/`
- Naming convention: `{prefix}-{layer}-{env}-{project}`
- GCS buckets: landing, raw, curated, dataproc-staging, dataproc-temp
