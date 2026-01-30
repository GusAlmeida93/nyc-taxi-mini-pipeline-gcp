"""
NYC Taxi Data Pipeline - Airflow DAG

This DAG orchestrates the NYC taxi data pipeline on GCP using:
- Cloud Composer (Airflow) for orchestration
- Dataproc Serverless for PySpark job execution
- GCS for data storage (landing, raw, curated layers)
- Apache Iceberg for table format
- BigQuery for serving layer

Pipeline Flow:
1. Ingest Layer: Download raw data from NYC TLC website
   - ingest_taxi_data: Download yellow taxi trip parquet files
   - ingest_taxi_zone_lookup: Download taxi zone lookup CSV

2. Raw Layer: Load data into Iceberg tables
   - load_raw_trip_data: Merge trip data into Iceberg table
   - load_raw_taxi_zone_lookup: Merge zone lookup into Iceberg table

3. Curated Layer: Build dimensional model
   - build_dimensional_model: Create star schema (dims + fact)

4. Serving Layer: Load to BigQuery
   - load_to_bigquery: Export dimensional model to BigQuery

Schedule: Daily at midnight UTC
"""

from datetime import datetime, timedelta
from typing import Any, Dict, List

from airflow import DAG
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocCreateBatchOperator,
)
from airflow.operators.empty import EmptyOperator
from airflow.models import Variable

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
    get_common_init_path,
)


DAG_ID = "nyc_taxi_pipeline"
SCHEDULE = "@daily"
START_DATE = datetime(2024, 1, 1)

default_args = {
    "owner": DAG_DEFAULT_ARGS["owner"],
    "depends_on_past": DAG_DEFAULT_ARGS["depends_on_past"],
    "email_on_failure": DAG_DEFAULT_ARGS["email_on_failure"],
    "email_on_retry": DAG_DEFAULT_ARGS["email_on_retry"],
    "retries": DAG_DEFAULT_ARGS["retries"],
    "retry_delay": timedelta(seconds=DAG_DEFAULT_ARGS["retry_delay_seconds"]),
    "execution_timeout": timedelta(seconds=BATCH_JOB_TIMEOUT),
}


def create_batch_config(
    job_name: str,
    args: List[str],
    jar_file_uris: List[str],
    extra_python_files: List[str] = None,
    extra_properties: Dict[str, str] = None,
) -> Dict[str, Any]:
    """
    Create a Dataproc Serverless batch configuration for a PySpark job.

    Args:
        job_name: Name of the job (used to locate the Python file)
        args: Command line arguments to pass to the job
        jar_file_uris: List of JAR file URIs to include
        extra_python_files: Additional Python files to include
        extra_properties: Additional Spark properties to merge

    Returns:
        Batch configuration dictionary for DataprocCreateBatchOperator
    """
    python_file_uris = [
        get_common_module_path(),
        get_common_init_path(),
    ]

    if extra_python_files:
        python_file_uris.extend(extra_python_files)

    properties = SPARK_PROPERTIES.copy()
    if extra_properties:
        properties.update(extra_properties)

    return {
        "pyspark_batch": {
            "main_python_file_uri": get_job_python_file(job_name),
            "python_file_uris": python_file_uris,
            "jar_file_uris": jar_file_uris,
            "args": args,
        },
        "environment_config": {
            "execution_config": {
                "service_account": DATAPROC_SERVICE_ACCOUNT,
                "subnetwork_uri": f"projects/{GCP_PROJECT_ID}/regions/{GCP_REGION}/subnetworks/composer-subnet-{ENVIRONMENT}",
            },
        },
        "runtime_config": {
            "version": "2.2",
            "properties": properties,
        },
    }


def generate_batch_id(job_name: str, ds: str) -> str:
    """
    Generate a unique batch ID for a Dataproc Serverless job.

    Batch IDs must be unique and follow specific naming rules:
    - 4-63 characters
    - Start with a letter
    - Contain only lowercase letters, numbers, and hyphens

    Args:
        job_name: Name of the job
        ds: Airflow execution date string (YYYY-MM-DD)

    Returns:
        Unique batch ID string
    """
    safe_name = job_name.replace("_", "-").lower()
    safe_date = ds.replace("-", "")
    return f"{safe_name}-{safe_date}"


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description="NYC Taxi Data Pipeline - Ingest, Transform, and Load to BigQuery",
    schedule=SCHEDULE,
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    tags=["nyc-taxi", "dataproc", "iceberg", "bigquery", ENVIRONMENT],
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    ingest_taxi_data = DataprocCreateBatchOperator(
        task_id="ingest_taxi_data",
        batch_id="{{ task.task_id.replace('_', '-') }}-{{ ds_nodash }}",
        batch=create_batch_config(
            job_name="ingest_taxi_data",
            args=[
                "--dates", "{{ ds[:7] }}",
                "--output-path", LANDING_TRIP_DATA_PATH,
            ],
            jar_file_uris=ICEBERG_JARS,
        ),
        region=GCP_REGION,
        project_id=GCP_PROJECT_ID,
    )

    ingest_taxi_zone_lookup = DataprocCreateBatchOperator(
        task_id="ingest_taxi_zone_lookup",
        batch_id="{{ task.task_id.replace('_', '-') }}-{{ ds_nodash }}",
        batch=create_batch_config(
            job_name="ingest_taxi_zone_lookup",
            args=[],
            jar_file_uris=ICEBERG_JARS,
        ),
        region=GCP_REGION,
        project_id=GCP_PROJECT_ID,
    )

    load_raw_trip_data = DataprocCreateBatchOperator(
        task_id="load_raw_trip_data",
        batch_id="{{ task.task_id.replace('_', '-') }}-{{ ds_nodash }}",
        batch=create_batch_config(
            job_name="load_raw_trip_data",
            args=[
                "--input-path", LANDING_TRIP_DATA_PATH,
                "--warehouse-path", RAW_WAREHOUSE_PATH,
            ],
            jar_file_uris=ICEBERG_JARS,
        ),
        region=GCP_REGION,
        project_id=GCP_PROJECT_ID,
    )

    load_raw_taxi_zone_lookup = DataprocCreateBatchOperator(
        task_id="load_raw_taxi_zone_lookup",
        batch_id="{{ task.task_id.replace('_', '-') }}-{{ ds_nodash }}",
        batch=create_batch_config(
            job_name="load_raw_taxi_zone_lookup",
            args=[
                "--input-path", LANDING_ZONE_LOOKUP_PATH,
                "--warehouse-path", RAW_WAREHOUSE_PATH,
            ],
            jar_file_uris=ICEBERG_JARS,
        ),
        region=GCP_REGION,
        project_id=GCP_PROJECT_ID,
    )

    build_dimensional_model = DataprocCreateBatchOperator(
        task_id="build_dimensional_model",
        batch_id="{{ task.task_id.replace('_', '-') }}-{{ ds_nodash }}",
        batch=create_batch_config(
            job_name="build_dimensional_model",
            args=[
                "--raw-warehouse", RAW_WAREHOUSE_PATH,
                "--dimensional-warehouse", CURATED_WAREHOUSE_PATH,
            ],
            jar_file_uris=ICEBERG_JARS,
        ),
        region=GCP_REGION,
        project_id=GCP_PROJECT_ID,
    )

    load_to_bigquery = DataprocCreateBatchOperator(
        task_id="load_to_bigquery",
        batch_id="{{ task.task_id.replace('_', '-') }}-{{ ds_nodash }}",
        batch=create_batch_config(
            job_name="load_yugabytedb",
            args=[
                "--dimensional-warehouse", CURATED_WAREHOUSE_PATH,
            ],
            jar_file_uris=BIGQUERY_JARS,
        ),
        region=GCP_REGION,
        project_id=GCP_PROJECT_ID,
    )

    start >> [ingest_taxi_data, ingest_taxi_zone_lookup]

    ingest_taxi_data >> load_raw_trip_data
    ingest_taxi_zone_lookup >> load_raw_taxi_zone_lookup

    [load_raw_trip_data, load_raw_taxi_zone_lookup] >> build_dimensional_model

    build_dimensional_model >> load_to_bigquery

    load_to_bigquery >> end
