# NYC Taxi Data Pipeline

A data engineering pipeline that processes NYC Yellow Taxi trip data using Apache Spark, loads it into a dimensional model stored in Apache Iceberg tables, and provisions infrastructure on Google Cloud Platform using Terraform.

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Dataset](#dataset)
- [Data Model](#data-model)
- [Historical Processing Strategy](#historical-processing-strategy)
- [Running Locally](#running-locally)
- [CI/CD Pipeline](#cicd-pipeline)
- [Terraform Infrastructure](#terraform-infrastructure)
- [Limitations and Future Improvements](#limitations-and-future-improvements)

## Overview

This pipeline implements a medallion architecture (Landing → Raw → Curated → Serving) to process NYC Yellow Taxi trip data and build an analytics-ready dimensional model.

### Technology Stack

| Component | Technology |
|-----------|------------|
| Processing | Apache Spark (PySpark) |
| Table Format | Apache Iceberg |
| Orchestration | Cloud Composer 3 (Airflow) / Docker Compose |
| Compute | Dataproc Serverless / Local Docker |
| Storage | Google Cloud Storage / Local Filesystem |
| Data Warehouse | BigQuery (GCP) / YugabyteDB (Local) |
| Infrastructure | Terraform |
| CI/CD | GitHub Actions |

## Architecture

The pipeline follows a medallion architecture with four layers:

```mermaid
flowchart LR
    subgraph sources [External Sources]
        TLC[NYC TLC Website]
    end

    subgraph landing [Landing Zone]
        trip_parquet[Trip Data<br/>Parquet Files]
        zone_csv[Zone Lookup<br/>CSV]
    end

    subgraph raw [Raw Zone]
        raw_trip[trip_data<br/>Iceberg Table]
        raw_zone[taxi_zone_lookup<br/>Iceberg Table]
    end

    subgraph curated [Curated Zone]
        fact[fact_trip]
        dims[Dimension Tables]
    end

    subgraph serving [Serving Layer]
        BQ[BigQuery]
        YB[YugabyteDB]
    end

    TLC -->|ingest| trip_parquet
    TLC -->|ingest| zone_csv
    trip_parquet -->|load_raw| raw_trip
    zone_csv -->|load_raw| raw_zone
    raw_trip -->|transform| fact
    raw_trip -->|transform| dims
    raw_zone -->|transform| dims
    fact -->|serve| BQ
    fact -->|serve| YB
    dims -->|serve| BQ
    dims -->|serve| YB
```

### Pipeline Stages

| Stage | Job | Description |
|-------|-----|-------------|
| **Ingest** | `ingest_taxi_data` | Downloads Yellow Taxi trip parquet files from NYC TLC |
| **Ingest** | `ingest_taxi_zone_lookup` | Downloads taxi zone lookup CSV |
| **Load Raw** | `load_raw_trip_data` | Merges trip data into Iceberg table |
| **Load Raw** | `load_raw_taxi_zone_lookup` | Merges zone lookup into Iceberg table |
| **Transform** | `build_dimensional_model` | Builds star schema (fact + dimensions) |
| **Serve** | `load_yugabytedb` | Loads to YugabyteDB (local) or BigQuery (GCP) |

### GCP Architecture

```mermaid
flowchart TB
    subgraph gcp [Google Cloud Platform]
        subgraph vpc [VPC Network]
            subgraph private [Private Subnet]
                Composer[Cloud Composer 3]
                DataProc[Dataproc Serverless]
            end
            NAT[Cloud NAT]
        end

        subgraph storage [Cloud Storage]
            Landing[Landing Bucket]
            Raw[Raw Bucket]
            Curated[Curated Bucket]
        end

        subgraph analytics [BigQuery]
            Datasets[Datasets]
            BigLake[BigLake Connection]
        end
    end

    Internet[NYC TLC Data] -->|HTTP| NAT
    NAT --> private
    Composer -->|submits| DataProc
    DataProc -->|read/write| storage
    DataProc -->|query| BigLake
    BigLake --> Datasets
```

## Dataset

### Source

- **Provider**: NYC Taxi and Limousine Commission (TLC)
- **Dataset**: Yellow Taxi Trip Records
- **URL**: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- **Format**: Parquet files (monthly)

### Data Period

- **Time Range**: 2024 (January - December)
- **Volume**: ~40 million trips (~41M raw, ~1M filtered for quality)

### Key Fields

| Field | Type | Description |
|-------|------|-------------|
| `VendorID` | Long | Technology provider (1=CMT, 2=Curb) |
| `tpep_pickup_datetime` | Timestamp | Pickup date and time |
| `tpep_dropoff_datetime` | Timestamp | Dropoff date and time |
| `passenger_count` | Long | Number of passengers |
| `trip_distance` | Double | Trip distance in miles |
| `PULocationID` | Long | Pickup taxi zone ID |
| `DOLocationID` | Long | Dropoff taxi zone ID |
| `RatecodeID` | Long | Rate code (1=Standard, 2=JFK, etc.) |
| `payment_type` | Long | Payment method (1=Credit, 2=Cash) |
| `fare_amount` | Double | Base fare |
| `tip_amount` | Double | Tip amount |
| `total_amount` | Double | Total charged |

For the complete data dictionary, see the [TLC Data Dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf).

## Data Model

The dimensional model follows a star schema design optimized for analytical queries.

```mermaid
erDiagram
    fact_trip }|--|| dim_location_pu : "pickup_location_key"
    fact_trip }|--|| dim_location_do : "dropoff_location_key"
    fact_trip }|--|| dim_date_pu : "pickup_date_key"
    fact_trip }|--|| dim_date_do : "dropoff_date_key"
    fact_trip }|--|| dim_time_pu : "pickup_time_key"
    fact_trip }|--|| dim_time_do : "dropoff_time_key"
    fact_trip }|--|| dim_vendor : "vendor_key"
    fact_trip }|--|| dim_rate_code : "rate_code_key"
    fact_trip }|--|| dim_payment_type : "payment_type_key"

    fact_trip {
        int trip_key PK
        int pickup_location_key FK
        int dropoff_location_key FK
        int pickup_date_key FK
        int dropoff_date_key FK
        int pickup_time_key FK
        int dropoff_time_key FK
        int vendor_key FK
        int rate_code_key FK
        int payment_type_key FK
        double trip_distance_miles
        double trip_duration_minutes
        double fare_amount
        double tip_amount
        double total_amount
    }

    dim_location_pu {
        int location_key PK
        string borough
        string zone_name
        string service_zone
        date effective_start_date
        date effective_end_date
        boolean is_current
        string row_hash
    }

    dim_date_pu {
        int date_key PK
        date full_date
        int year
        int month
        string day_name
        boolean is_weekend
    }

    dim_time_pu {
        int time_key PK
        int hour
        string time_period
        boolean is_rush_hour
    }

    dim_vendor {
        int vendor_key PK
        string vendor_name
        date effective_start_date
        date effective_end_date
        boolean is_current
        string row_hash
    }

    dim_rate_code {
        int rate_code_key PK
        string rate_code_name
        date effective_start_date
        date effective_end_date
        boolean is_current
        string row_hash
    }

    dim_payment_type {
        int payment_type_key PK
        string payment_type_name
        date effective_start_date
        date effective_end_date
        boolean is_current
        string row_hash
    }
```

### Tables

| Table | Rows | Description |
|-------|------|-------------|
| `fact_trip` | ~40M | Transaction fact table, one row per trip (MERGE) |
| `dim_location` | 266+ | NYC taxi zones - SCD Type 2 |
| `dim_date` | 430 | Calendar dimension (Dec 2023 - Feb 2025) |
| `dim_time` | 25 | Time of day (24 hours + unknown) |
| `dim_vendor` | 5+ | Taxi technology providers - SCD Type 2 |
| `dim_rate_code` | 8+ | Fare rate codes - SCD Type 2 |
| `dim_payment_type` | 8+ | Payment methods - SCD Type 2 |

### Partitioning

The fact table is partitioned by `month(pickup_datetime)`, creating 12 partitions for 2024 data:
- Enables efficient time-range queries via partition pruning
- Optimal file sizes (~3M records per partition)
- Aligned with monthly reporting cycles

For complete data model documentation, see [docs/DIMENSIONAL_MODEL.md](docs/DIMENSIONAL_MODEL.md).

## Historical Processing Strategy

The pipeline supports processing multiple historical months, re-running specific months for backfill, and avoiding data duplicates.

### Processing Multiple Historical Months

The ingest job accepts dates in two formats:

```bash
# Comma-separated list
--dates "2024-01,2024-02,2024-03"

# Date range
--start-date 2024-01 --end-date 2024-12
```

By default, Docker Compose is configured to ingest all 12 months of 2024.

### Re-running or Backfilling a Specific Month

To re-process a specific month (e.g., for backfill or data correction):

```bash
# Modify docker-compose.yml command or run directly
docker compose run --rm ingest-taxi-data --dates "2024-06"
```

The pipeline is **idempotent** - re-running with the same data produces the same result.

### Avoiding Duplicates and Data Corruption

**Raw Layer (MERGE INTO):**

The `load_raw_trip_data` job uses Iceberg's MERGE INTO operation with a composite key:

```sql
MERGE INTO raw.nyc_taxi.trip_data AS target
USING source_trip_data AS source
ON target.VendorID = source.VendorID
   AND target.tpep_pickup_datetime = source.tpep_pickup_datetime
   AND target.tpep_dropoff_datetime = source.tpep_dropoff_datetime
   AND target.PULocationID = source.PULocationID
   AND target.DOLocationID = source.DOLocationID
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

Additionally, source data is deduplicated on merge keys before the MERGE operation:

```python
source_df = source_df.dropDuplicates(merge_keys)
```

**Curated Layer (SCD Type 2 + MERGE):**

The dimensional model uses incremental updates:

*Dimension Tables (SCD Type 2):*
- Tracks historical changes with effective dates
- New records are inserted; changed records are versioned
- Columns: `effective_start_date`, `effective_end_date`, `is_current`, `row_hash`
- Affected: dim_location, dim_vendor, dim_rate_code, dim_payment_type

*Fact Table (MERGE):*
- Uses MERGE INTO to prevent duplicates
- Matches on `trip_key` (hash of natural keys)
- Updates existing records, inserts new ones

*Static Dimensions (Full Rebuild):*
- dim_date and dim_time are regenerated each run

### Data Quality Filters

Records are excluded from the fact table if they have:
- NULL pickup or dropoff timestamps
- Negative duration (dropoff before pickup)
- Negative distance or total amount

## Running Locally

### Prerequisites

- Docker and Docker Compose
- At least 16GB RAM available (Spark jobs require ~10GB)
- ~20GB disk space for data

### Makefile Commands

| Command | Description |
|---------|-------------|
| `make pipeline` | Run the complete pipeline end-to-end |
| `make ingest` | Stage 1: Download data from NYC TLC website |
| `make load-raw` | Stage 2: Load data into Iceberg tables |
| `make transform` | Stage 3: Build dimensional model (star schema) |
| `make serve` | Stage 4: Load data into YugabyteDB |
| `make db-up` | Start YugabyteDB in the background |
| `make db-down` | Stop YugabyteDB |
| `make clean` | Remove containers and data directories |
| `make clean-docker` | Remove containers only (keep data) |
| `make help` | Show all available commands |

### Running the Pipeline

**Full Pipeline:**

```bash
make pipeline
```

This runs all four stages sequentially: ingest → load-raw → transform → serve.

**Individual Stages:**

```bash
# Download data
make ingest

# Load into Iceberg tables
make load-raw

# Build dimensional model
make transform

# Load into YugabyteDB
make serve
```

### Accessing YugabyteDB

After running `make serve` or `make db-up`:

| Service | URL/Port |
|---------|----------|
| YSQL (PostgreSQL) | `localhost:5433` |
| Web UI | http://localhost:15433 |
| YCQL (Cassandra) | `localhost:9042` |

**Credentials:** `yugabyte` / `yugabyte`

**Connect via psql:**

```bash
psql -h localhost -p 5433 -U yugabyte -d nyc_taxi
```

**Example Query:**

```sql
SELECT 
    l.borough,
    SUM(f.total_amount) as revenue,
    COUNT(*) as trips
FROM fact_trip f
JOIN dim_location l ON f.pickup_location_key = l.location_key
GROUP BY l.borough
ORDER BY revenue DESC;
```

### Data Directories

After running the pipeline, data is stored in:

```
data/
├── landing/
│   ├── trip-data/           # Downloaded parquet files
│   └── taxi-zone-lookup/    # Downloaded CSV
├── raw/                     # Iceberg tables (raw layer)
└── dimensional/             # Iceberg tables (star schema)
```

## CI/CD Pipeline

The repository uses GitHub Actions for continuous integration and deployment.

### Workflows

#### CI Workflow (`ci.yml`)

**Triggers:**
- Pull requests to `main`, `develop`, `release/**`
- Pushes to `develop`

**Jobs:**
1. **Lint** - Ruff linting and formatting checks on `jobs/` and `dags/`
2. **Test** - pytest unit tests on `jobs/tests/`
3. **Terraform Validate** - Format check and validation for dev, staging, prod

#### Deploy Workflow (`deploy.yml`)

**Triggers:**
- Push to `main`, `develop`, `release/**` (when `jobs/` or `dags/` change)
- Manual workflow dispatch

**Branch → Environment Mapping:**

| Branch | Environment |
|--------|-------------|
| `develop` | dev |
| `release/*` | staging |
| `main` | prod |

**Process:**
1. Run tests
2. Authenticate to GCP
3. Get Cloud Composer DAG bucket
4. Deploy jobs and DAGs via `scripts/deploy-to-composer.sh`
5. Verify deployment

#### Terraform Workflow (`terraform.yml`)

**Triggers:**
- Push/PR to target branches (when `terraform/` changes)

**Process:**
- **On PR:** Run `terraform plan`, comment results on PR
- **On Push:** Run `terraform apply` with auto-approve

### Required Secrets

| Secret | Description |
|--------|-------------|
| `GCP_SA_KEY` | Service account JSON key |
| `GCP_PROJECT_ID_DEV` | Dev GCP project ID |
| `GCP_PROJECT_ID_STAGING` | Staging GCP project ID |
| `GCP_PROJECT_ID_PROD` | Prod GCP project ID |

## Terraform Infrastructure

Infrastructure is provisioned on GCP using modular Terraform configurations.

### Directory Structure

```
terraform/
├── modules/
│   ├── networking/   # VPC, subnet, NAT, firewall rules
│   ├── storage/      # GCS buckets with lifecycle policies
│   ├── bigquery/     # Datasets and BigLake connection
│   ├── composer/     # Cloud Composer 3 environment
│   ├── dataproc/     # Workflow templates for Spark
│   └── iam/          # Service accounts and roles
├── environments/
│   ├── dev/          # Development configuration
│   ├── staging/      # Staging configuration
│   └── prod/         # Production configuration
└── shared/           # Shared backend and provider configs
```

### Resources Provisioned

| Module | Resources |
|--------|-----------|
| **Networking** | VPC, private subnet (10.0.0.0/20), Cloud Router, Cloud NAT, firewall rules |
| **Storage** | 5 GCS buckets: landing, raw, curated, dataproc-staging, dataproc-temp |
| **BigQuery** | 3 datasets (landing, raw, curated), BigLake connection for Iceberg |
| **Composer** | Cloud Composer 3 with managed Airflow |
| **Dataproc** | Workflow templates for Serverless Spark |
| **IAM** | 3 service accounts: composer-sa, dataproc-sa, data-pipeline-sa |

### Environment Sizing

| Component | Dev | Staging | Prod |
|-----------|-----|---------|------|
| Composer Size | SMALL | MEDIUM | LARGE |
| Composer Workers | 1-3 | 2-6 | 3-10 |
| DataProc Workers | 2x n2-standard-2 | 3x n2-standard-4 | 5x n2-standard-8 |
| Autoscaling | Disabled | Disabled | Enabled |
| Landing Retention | 90 days | 90 days | 180 days |

### Deployment

```bash
# Initialize Terraform
cd terraform/environments/dev
terraform init

# Plan changes
terraform plan

# Apply changes
terraform apply
```

For complete infrastructure documentation, see [docs/TERRAFORM_ARCHITECTURE.md](docs/TERRAFORM_ARCHITECTURE.md).

## Limitations and Future Improvements

### Current Limitations

- **Yellow Taxi Only:** Currently limited to Yellow Taxi data; Green Taxi and FHV data not supported
- **Batch Processing:** No real-time or streaming ingestion capability
- **Local Memory Requirements:** Local Docker runs require significant memory (~16GB) for processing all 12 months

### Future Improvements

- **Additional Datasets:** Support for Green Taxi and For-Hire Vehicle (FHV) trip data
- **Data Quality:** Integrate Great Expectations for automated data quality monitoring
- **Visualization:** Add Looker or Apache Superset dashboards
- **Real-time Processing:** Streaming ingestion with Pub/Sub and Dataflow
- **Observability:** Cloud Monitoring alerts and dashboards
- **Cost Optimization:** Enhanced Dataproc autoscaling and preemptible instances

## License

This project is for educational and demonstration purposes.

## References

- [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
- [Apache Iceberg Documentation](https://iceberg.apache.org/docs/latest/)
- [Cloud Composer Documentation](https://cloud.google.com/composer/docs)
- [Dataproc Serverless Documentation](https://cloud.google.com/dataproc-serverless/docs)
