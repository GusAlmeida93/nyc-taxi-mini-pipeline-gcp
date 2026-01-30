"""
NYC Taxi Zone Lookup - Load Raw Layer PySpark Job

This job reads NYC taxi zone lookup data from the landing zone (CSV file)
and performs an idempotent MERGE INTO an Apache Iceberg table in the raw layer.

The job is idempotent - running it multiple times with the same input data
produces the same result.

Supports both local filesystem and Google Cloud Storage based on ENVIRONMENT variable.

Merge Key: LocationID

Environment Variables:
    ENVIRONMENT: One of 'local', 'dev', 'staging', 'prod' (default: 'local')
    GCP_PROJECT_ID: Required when ENVIRONMENT != 'local'
"""

import argparse
import logging
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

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

TAXI_ZONE_SCHEMA = StructType([
    StructField("LocationID", IntegerType(), True),
    StructField("Borough", StringType(), True),
    StructField("Zone", StringType(), True),
    StructField("service_zone", StringType(), True),
])

CATALOG_NAME = "local"
DATABASE_NAME = "nyc_taxi"
TABLE_NAME = "taxi_zone_lookup"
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


def file_exists(file_path: str) -> bool:
    """
    Check if a specific file exists (local filesystem or GCS).
    
    Args:
        file_path: Path to the file (local path or gs:// path)
        
    Returns:
        True if file exists, False otherwise
    """
    if is_gcs_path(file_path):
        try:
            from google.cloud import storage
            bucket_name, blob_path = get_gcs_bucket_and_prefix(file_path)
            client = storage.Client()
            bucket = client.bucket(bucket_name)
            blob = bucket.blob(blob_path)
            return blob.exists()
        except Exception as e:
            logger.warning(f"Error checking GCS file {file_path}: {e}")
            return False
    else:
        return os.path.exists(file_path)


def construct_file_path(base_path: str, filename: str) -> str:
    """
    Construct the full file path from base path and filename.
    
    Args:
        base_path: Base path (local or GCS)
        filename: File name
        
    Returns:
        Full file path
    """
    if is_gcs_path(base_path):
        return f"{base_path.rstrip('/')}/{filename}"
    else:
        return os.path.join(base_path, filename)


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
        .appName("Load Raw Taxi Zone Lookup") \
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
    
    This is a small reference table, so no partitioning is applied.
    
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
    """
    
    logger.info(f"Creating table with SQL:\n{create_table_sql}")
    spark.sql(create_table_sql)
    logger.info(f"Iceberg table created successfully: {FULL_TABLE_NAME}")


def load_source_data(spark: SparkSession, input_path: str) -> DataFrame:
    """
    Load CSV file from the landing zone.
    
    Uses explicit schema enforcement to ensure data type safety.
    Supports both local filesystem and GCS paths.
    
    Args:
        spark: SparkSession instance
        input_path: Path to the directory containing the CSV file
        
    Returns:
        DataFrame with the source data
    """
    logger.info(f"Loading CSV file from: {input_path}")
    
    csv_path = construct_file_path(input_path, "taxi_zone_lookup.csv")

    df = spark.read \
        .option("header", "true") \
        .schema(TAXI_ZONE_SCHEMA) \
        .csv(csv_path)

    logger.info(f"Schema: {df.schema.simpleString()}")

    actual_columns = set(df.columns)
    expected_columns = set([field.name for field in TAXI_ZONE_SCHEMA.fields])
    
    missing_columns = expected_columns - actual_columns
    if missing_columns:
        logger.warning(f"Missing expected columns: {missing_columns}")
    
    extra_columns = actual_columns - expected_columns
    if extra_columns:
        logger.info(f"Extra columns found: {extra_columns}")
    
    row_count = df.count()
    logger.info(f"Source data loaded: {row_count:,} rows")
    
    return df


def merge_into_iceberg(spark: SparkSession, source_df: DataFrame) -> dict:
    """
    Perform MERGE INTO operation to upsert data into the Iceberg table.
    
    This operation is idempotent:
    - If a record with the same LocationID exists, it updates all columns
    - If a record doesn't exist, it inserts a new record
    
    Merge Key: LocationID
    
    Args:
        spark: SparkSession instance
        source_df: DataFrame with source data to merge
        
    Returns:
        Dictionary with merge statistics
    """
    source_view_name = "source_taxi_zone"
    source_df.createOrReplaceTempView(source_view_name)
    
    logger.info(f"Executing MERGE INTO {FULL_TABLE_NAME}")
    
    merge_sql = f"""
    MERGE INTO {FULL_TABLE_NAME} AS target
    USING {source_view_name} AS source
    ON target.LocationID = source.LocationID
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
    default_input_path = storage_paths.landing_zone_lookup
    default_warehouse_path = storage_paths.raw_warehouse
    
    parser = argparse.ArgumentParser(
        description="Load NYC Taxi Zone Lookup data from landing zone to raw Iceberg table"
    )
    
    parser.add_argument(
        "--input-path",
        type=str,
        default=default_input_path,
        help=f"Path to the landing zone directory with CSV file (default: {default_input_path})"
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
    logger.info("NYC Taxi Zone Lookup - Load Raw Layer Job")
    logger.info("=" * 60)
    logger.info(f"Environment: {env.value}")
    logger.info(f"Input path: {args.input_path}")
    logger.info(f"Warehouse path: {args.warehouse_path}")
    logger.info(f"Target table: {FULL_TABLE_NAME}")
    
    if not path_exists(args.input_path):
        logger.error(f"Input path does not exist: {args.input_path}")
        sys.exit(1)
    
    csv_file = construct_file_path(args.input_path, "taxi_zone_lookup.csv")
    if not file_exists(csv_file):
        logger.error(f"CSV file does not exist: {csv_file}")
        sys.exit(1)
    
    spark = create_spark_session(args.warehouse_path)
    
    try:
        source_df = load_source_data(spark, args.input_path)

        if source_df.count() == 0:
            logger.warning("No data found in source CSV file")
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
