"""
Configuration package for NYC Taxi Pipeline DAG.

This package contains configuration constants and utilities
for the Airflow DAG that orchestrates the NYC taxi data pipeline.
"""

from config.pipeline_config import (
    ENVIRONMENT,
    GCP_PROJECT_ID,
    GCP_REGION,
    COMPOSER_BUCKET,
    DATAPROC_SERVICE_ACCOUNT,
    LANDING_TRIP_DATA_PATH,
    LANDING_ZONE_LOOKUP_PATH,
    RAW_WAREHOUSE_PATH,
    CURATED_WAREHOUSE_PATH,
    ICEBERG_JARS,
    BIGQUERY_JARS,
    SPARK_PROPERTIES,
    PYTHON_PACKAGES,
    DAG_DEFAULT_ARGS,
    BATCH_JOB_TIMEOUT,
    get_job_python_file,
    get_common_module_path,
)

__all__ = [
    "ENVIRONMENT",
    "GCP_PROJECT_ID",
    "GCP_REGION",
    "COMPOSER_BUCKET",
    "DATAPROC_SERVICE_ACCOUNT",
    "LANDING_TRIP_DATA_PATH",
    "LANDING_ZONE_LOOKUP_PATH",
    "RAW_WAREHOUSE_PATH",
    "CURATED_WAREHOUSE_PATH",
    "ICEBERG_JARS",
    "BIGQUERY_JARS",
    "SPARK_PROPERTIES",
    "PYTHON_PACKAGES",
    "DAG_DEFAULT_ARGS",
    "BATCH_JOB_TIMEOUT",
    "get_job_python_file",
    "get_common_module_path",
]
