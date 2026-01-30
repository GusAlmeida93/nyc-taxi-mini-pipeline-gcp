"""
Pipeline Configuration for NYC Taxi Data Pipeline

This module contains all configuration constants for the Airflow DAG
that orchestrates the NYC taxi data pipeline on GCP using Dataproc Serverless.

Configuration is derived from environment variables set in Cloud Composer
and follows the same patterns as the jobs/common/storage_config.py module.
"""

import os
from typing import Dict, List

ENVIRONMENT = os.getenv("ENVIRONMENT", "dev")
GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID", "")
GCP_REGION = os.getenv("GCP_REGION", "us-central1")

COMPOSER_BUCKET = os.getenv("COMPOSER_GCS_BUCKET", "")

DATAPROC_SERVICE_ACCOUNT = os.getenv(
    "DATAPROC_SERVICE_ACCOUNT",
    f"composer-sa@{GCP_PROJECT_ID}.iam.gserviceaccount.com"
)

BUCKET_PREFIX = "nyc-taxi"


def get_bucket_name(layer: str) -> str:
    """Get the GCS bucket name for a given layer."""
    return f"{BUCKET_PREFIX}-{layer}-{ENVIRONMENT}-{GCP_PROJECT_ID}"


LANDING_BUCKET = get_bucket_name("landing")
RAW_BUCKET = get_bucket_name("raw")
CURATED_BUCKET = get_bucket_name("curated")

LANDING_TRIP_DATA_PATH = f"gs://{LANDING_BUCKET}/trip-data"
LANDING_ZONE_LOOKUP_PATH = f"gs://{LANDING_BUCKET}/taxi-zone-lookup"
RAW_WAREHOUSE_PATH = f"gs://{RAW_BUCKET}"
CURATED_WAREHOUSE_PATH = f"gs://{CURATED_BUCKET}"

ICEBERG_SPARK_RUNTIME_JAR = (
    "gs://spark-lib/iceberg/iceberg-spark-runtime-3.5_2.12-1.5.2.jar"
)

GCS_CONNECTOR_JAR = (
    "gs://hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar"
)

BIGQUERY_CONNECTOR_JAR = (
    "gs://spark-lib/bigquery/spark-bigquery-with-dependencies_2.12-0.36.1.jar"
)

ICEBERG_JARS: List[str] = [
    ICEBERG_SPARK_RUNTIME_JAR,
    GCS_CONNECTOR_JAR,
]

BIGQUERY_JARS: List[str] = [
    ICEBERG_SPARK_RUNTIME_JAR,
    GCS_CONNECTOR_JAR,
    BIGQUERY_CONNECTOR_JAR,
]

SPARK_PROPERTIES: Dict[str, str] = {
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.local": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.local.type": "hadoop",
    "spark.sql.catalog.local.warehouse": RAW_WAREHOUSE_PATH,
    "spark.sql.catalog.raw": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.raw.type": "hadoop",
    "spark.sql.catalog.raw.warehouse": RAW_WAREHOUSE_PATH,
    "spark.sql.catalog.dimensional": "org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.dimensional.type": "hadoop",
    "spark.sql.catalog.dimensional.warehouse": CURATED_WAREHOUSE_PATH,
    "spark.hadoop.fs.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
    "spark.hadoop.fs.AbstractFileSystem.gs.impl": "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
    "spark.hadoop.google.cloud.auth.service.account.enable": "true",
    "spark.sql.parquet.compression.codec": "snappy",
    "spark.dynamicAllocation.enabled": "true",
    "spark.dynamicAllocation.minExecutors": "2",
    "spark.dynamicAllocation.maxExecutors": "10",
}

PYTHON_PACKAGES: List[str] = [
    "requests>=2.31.0",
    "google-cloud-storage>=2.14.0",
    "google-cloud-bigquery>=3.14.0",
]

def get_job_python_file(job_name: str) -> str:
    """Get the GCS path to a job's main Python file."""
    return f"gs://{COMPOSER_BUCKET}/dags/jobs/{job_name}/{job_name}.py"


def get_common_module_path() -> str:
    """Get the GCS path to the common module."""
    return f"gs://{COMPOSER_BUCKET}/dags/jobs/common/storage_config.py"


def get_common_init_path() -> str:
    """Get the GCS path to the common module's __init__.py."""
    return f"gs://{COMPOSER_BUCKET}/dags/jobs/common/__init__.py"


BIGQUERY_DATASET_PREFIX = "nyc_taxi"
BIGQUERY_DATASET = f"{GCP_PROJECT_ID}.{BIGQUERY_DATASET_PREFIX}_curated_{ENVIRONMENT}"
BIGQUERY_TEMP_BUCKET = CURATED_BUCKET

DAG_DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay_seconds": 300,
}

BATCH_JOB_TIMEOUT = 7200

BATCH_CONFIG_BASE = {
    "environment_config": {
        "execution_config": {
            "service_account": DATAPROC_SERVICE_ACCOUNT,
            "subnetwork_uri": f"projects/{GCP_PROJECT_ID}/regions/{GCP_REGION}/subnetworks/composer-subnet-{ENVIRONMENT}",
        },
    },
    "runtime_config": {
        "version": "2.2",
        "properties": SPARK_PROPERTIES,
    },
}
