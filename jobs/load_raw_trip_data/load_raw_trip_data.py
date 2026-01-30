"""
NYC Yellow Taxi Data - Load Raw Layer PySpark Job

This job reads NYC yellow taxi trip data from the landing zone (parquet files)
and performs an idempotent MERGE INTO an Apache Iceberg table in the raw layer.

The job is idempotent - running it multiple times with the same input data
produces the same result.

Supports both local filesystem and Google Cloud Storage based on ENVIRONMENT variable.

Merge Key: VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, PULocationID, DOLocationID
Partitioning: year, month (extracted from tpep_pickup_datetime)

Environment Variables:
    ENVIRONMENT: One of 'local', 'dev', 'staging', 'prod' (default: 'local')
    GCP_PROJECT_ID: Required when ENVIRONMENT != 'local'
"""

import argparse
import logging
import os
import sys
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql import DataFrame

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common.storage_config import (
    get_storage_paths,
    is_gcs_path,
    get_gcs_bucket_and_prefix,
    get_environment,
    Environment,
    configure_spark_for_gcs,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

EXPECTED_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "Airport_fee",
]

CATALOG_NAME = "local"
DATABASE_NAME = "nyc_taxi"
TABLE_NAME = "trip_data"
FULL_TABLE_NAME = f"{CATALOG_NAME}.{DATABASE_NAME}.{TABLE_NAME}"


def path_exists(path: str) -> bool:
    """
    Check if a path exists (local filesystem or GCS).
    
    Args:
        path: Path to check (local path or gs:// path)
        
    Returns:
        True if path exists, False otherwise
    """
    if is_gcs_path(path):
        try:
            from google.cloud import storage
            bucket_name, prefix = get_gcs_bucket_and_prefix(path)
            client = storage.Client()
            bucket = client.bucket(bucket_name)

            blobs = list(bucket.list_blobs(prefix=prefix, max_results=1))
            return len(blobs) > 0
        except Exception as e:
            logger.warning(f"Error checking GCS path {path}: {e}")
            return False
    else:
        return os.path.exists(path)


def create_spark_session(warehouse_path: str) -> SparkSession:
    """
    Create a SparkSession configured for Iceberg.
    
    Note: When running via spark-submit with --packages and --conf,
    these configurations are already set. This function provides
    fallback defaults for local development/testing.
    
    Args:
        warehouse_path: Path to the Iceberg warehouse directory
        
    Returns:
        Configured SparkSession
    """
    env = get_environment()
    
    builder = SparkSession.builder \
        .appName("Load Raw Trip Data") \
        .config("spark.sql.extensions", 
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config(f"spark.sql.catalog.{CATALOG_NAME}", 
                "org.apache.iceberg.spark.SparkCatalog") \
        .config(f"spark.sql.catalog.{CATALOG_NAME}.type", "hadoop") \
        .config(f"spark.sql.catalog.{CATALOG_NAME}.warehouse", warehouse_path)
    
    if env != Environment.LOCAL:
        builder = configure_spark_for_gcs(builder)
    
    return builder.getOrCreate()


def table_exists(spark: SparkSession) -> bool:
    """
    Check if the Iceberg table already exists.
    
    Args:
        spark: SparkSession instance
        
    Returns:
        True if table exists, False otherwise
    """
    try:
        spark.sql(f"DESCRIBE TABLE {FULL_TABLE_NAME}")
        return True
    except Exception:
        return False


def create_iceberg_table(spark: SparkSession, source_df: DataFrame) -> None:
    """
    Create the Iceberg table based on the source DataFrame schema.
    
    The table is partitioned by month extracted from tpep_pickup_datetime
    using Iceberg's hidden partitioning feature. Iceberg's month() transform
    stores months since epoch, which inherently includes year information.
    
    Args:
        spark: SparkSession instance
        source_df: Source DataFrame to derive schema from
    """
    logger.info(f"Creating Iceberg table: {FULL_TABLE_NAME}")
    
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {CATALOG_NAME}.{DATABASE_NAME}")

    column_defs = []
    for field in source_df.schema.fields:
        spark_type = field.dataType.simpleString()
        column_defs.append(f"{field.name} {spark_type}")
    
    columns_sql = ",\n        ".join(column_defs)
    
    create_table_sql = f"""
    CREATE TABLE IF NOT EXISTS {FULL_TABLE_NAME} (
        {columns_sql}
    )
    USING iceberg
    PARTITIONED BY (month(tpep_pickup_datetime))
    """
    
    logger.info(f"Creating table with SQL:\n{create_table_sql}")
    spark.sql(create_table_sql)
    logger.info(f"Iceberg table created successfully: {FULL_TABLE_NAME}")


def load_source_data(spark: SparkSession, input_path: str) -> DataFrame:
    """
    Load parquet files from the landing zone.
    
    Schema is inferred from the parquet files to ensure compatibility
    with the actual data types in the source files.
    
    Supports both local filesystem and GCS paths.
    
    Args:
        spark: SparkSession instance
        input_path: Path to the directory containing parquet files
        
    Returns:
        DataFrame with the source data
    """
    logger.info(f"Loading parquet files from: {input_path}")
    
    parquet_path = f"{input_path.rstrip('/')}/*.parquet"

    df = spark.read.parquet(parquet_path)

    logger.info(f"Inferred schema: {df.schema.simpleString()}")

    actual_columns = set(df.columns)
    expected_columns = set(EXPECTED_COLUMNS)
    
    missing_columns = expected_columns - actual_columns
    if missing_columns:
        logger.warning(f"Missing expected columns: {missing_columns}")
    
    extra_columns = actual_columns - expected_columns
    if extra_columns:
        logger.info(f"Extra columns found: {extra_columns}")
    
    logger.info("Source data loaded (row count deferred to avoid full scan)")
    
    return df


def merge_into_iceberg(spark: SparkSession, source_df: DataFrame) -> dict:
    """
    Perform MERGE INTO operation to upsert data into the Iceberg table.
    
    This operation is idempotent:
    - If a record with the same merge key exists, it updates all columns
    - If a record doesn't exist, it inserts a new record
    
    Merge Key: VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, 
               PULocationID, DOLocationID
    
    Args:
        spark: SparkSession instance
        source_df: DataFrame with source data to merge
        
    Returns:
        Dictionary with merge statistics
    """
    source_view_name = "source_trip_data"
    source_df.createOrReplaceTempView(source_view_name)
    
    logger.info(f"Executing MERGE INTO {FULL_TABLE_NAME}")
    
    merge_sql = f"""
    MERGE INTO {FULL_TABLE_NAME} AS target
    USING {source_view_name} AS source
    ON target.VendorID = source.VendorID
       AND target.tpep_pickup_datetime = source.tpep_pickup_datetime
       AND target.tpep_dropoff_datetime = source.tpep_dropoff_datetime
       AND target.PULocationID = source.PULocationID
       AND target.DOLocationID = source.DOLocationID
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    """
    
    spark.sql(merge_sql)
    logger.info("MERGE INTO completed successfully")
    
    final_count = spark.sql(f"SELECT COUNT(*) as cnt FROM {FULL_TABLE_NAME}").collect()[0]["cnt"]
    
    stats = {
        "final_row_count": final_count,
    }
    
    return stats


def parse_args() -> argparse.Namespace:
    """Parse command line arguments."""
    storage_paths = get_storage_paths()
    default_input_path = storage_paths.landing_trip_data
    default_warehouse_path = storage_paths.raw_warehouse
    
    parser = argparse.ArgumentParser(
        description="Load NYC Yellow Taxi trip data from landing zone to raw Iceberg table"
    )
    
    parser.add_argument(
        "--input-path",
        type=str,
        default=default_input_path,
        help=f"Path to the landing zone directory with parquet files (default: {default_input_path})"
    )
    
    parser.add_argument(
        "--warehouse-path",
        type=str,
        default=default_warehouse_path,
        help=f"Path to the Iceberg warehouse directory (default: {default_warehouse_path})"
    )
    
    return parser.parse_args()


def main():
    """Main entry point for the load raw job."""
    args = parse_args()
    
    env = get_environment()
    logger.info("=" * 60)
    logger.info("NYC Yellow Taxi - Load Raw Layer Job")
    logger.info("=" * 60)
    logger.info(f"Environment: {env.value}")
    logger.info(f"Input path: {args.input_path}")
    logger.info(f"Warehouse path: {args.warehouse_path}")
    logger.info(f"Target table: {FULL_TABLE_NAME}")
    
    if not path_exists(args.input_path):
        logger.error(f"Input path does not exist: {args.input_path}")
        sys.exit(1)
    
    spark = create_spark_session(args.warehouse_path)
    spark.conf.set("spark.sql.parquet.enableVectorizedReader", "false")
    spark.conf.set("spark.sql.iceberg.vectorization.enabled", "false")
    logger.info("Disabled vectorized readers for Parquet and Iceberg")
    
    try:
        source_df = load_source_data(spark, args.input_path)

        merge_keys = [
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "PULocationID",
            "DOLocationID",
        ]
        source_df = source_df.dropDuplicates(merge_keys)
        logger.info("Deduplicated source data on merge keys")

        if source_df.limit(1).count() == 0:
            logger.warning("No data found in source parquet files")
            sys.exit(0)
        
        if not table_exists(spark):
            create_iceberg_table(spark, source_df)
        else:
            logger.info(f"Iceberg table already exists: {FULL_TABLE_NAME}")
        
        stats = merge_into_iceberg(spark, source_df)

        logger.info("=" * 60)
        logger.info("Job Summary")
        logger.info("=" * 60)
        logger.info(f"Final table row count: {stats['final_row_count']:,}")
        logger.info("Job completed successfully!")
        
    except Exception as e:
        logger.error(f"Job failed with error: {e}")
        raise
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
