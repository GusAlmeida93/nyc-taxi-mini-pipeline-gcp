"""
NYC Yellow Taxi Data - Load to Serving Layer PySpark Job

This job reads dimensional model tables from Iceberg and loads them into a serving layer:
- LOCAL environment: YugabyteDB (PostgreSQL-compatible distributed database) via JDBC
- GCP environments (dev/staging/prod): BigQuery via Spark BigQuery connector

Tables loaded:
- dim_location: Location dimension (~267 rows)
- dim_date: Date dimension (~430 rows)
- dim_time: Time dimension (25 rows)
- dim_vendor: Vendor dimension (5 rows)
- dim_rate_code: Rate code dimension (8 rows)
- dim_payment_type: Payment type dimension (8 rows)
- fact_trip: Trip fact table (~40M rows)

The job is idempotent - tables are truncated and reloaded on each run.

Environment Variables:
    ENVIRONMENT: One of 'local', 'dev', 'staging', 'prod' (default: 'local')
    GCP_PROJECT_ID: Required when ENVIRONMENT != 'local'
"""

import argparse
import logging
import os
import sys
import time

from pyspark.sql import SparkSession, DataFrame
from py4j.protocol import Py4JJavaError

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common.storage_config import (
    get_storage_paths,
    is_gcs_path,
    get_environment,
    Environment,
    configure_spark_for_gcs,
    get_bigquery_dataset,
    get_bigquery_temp_bucket,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

ICEBERG_CATALOG = "dimensional"
ICEBERG_DATABASE = "nyc_taxi"

DIM_LOCATION_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_DATABASE}.dim_location"
DIM_DATE_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_DATABASE}.dim_date"
DIM_TIME_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_DATABASE}.dim_time"
DIM_VENDOR_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_DATABASE}.dim_vendor"
DIM_RATE_CODE_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_DATABASE}.dim_rate_code"
DIM_PAYMENT_TYPE_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_DATABASE}.dim_payment_type"
FACT_TRIP_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_DATABASE}.fact_trip"

DEFAULT_JDBC_HOST = "yugabytedb"
DEFAULT_JDBC_PORT = "5433"
DEFAULT_JDBC_DATABASE = "nyc_taxi"
DEFAULT_JDBC_USER = "yugabyte"
DEFAULT_JDBC_PASSWORD = "yugabyte"


def create_spark_session(dimensional_warehouse: str) -> SparkSession:
    """
    Create a SparkSession configured for Iceberg.
    
    Supports both local filesystem and GCS paths.
    
    Args:
        dimensional_warehouse: Path to the dimensional Iceberg warehouse
        
    Returns:
        Configured SparkSession
    """
    env = get_environment()
    
    builder = SparkSession.builder \
        .appName("Load YugabyteDB") \
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}",
                "org.apache.iceberg.spark.SparkCatalog") \
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.type", "hadoop") \
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.warehouse", dimensional_warehouse)
    
    if env != Environment.LOCAL:
        builder = configure_spark_for_gcs(builder)
    
    return builder.getOrCreate()


def get_jdbc_url(host: str, port: str, database: str) -> str:
    """
    Build JDBC URL for YugabyteDB (PostgreSQL-compatible).
    
    Includes connection parameters to handle long-running writes:
    - socketTimeout=0: No timeout for socket operations
    - tcpKeepAlive=true: Keep connection alive during long operations
    - connectTimeout=60: 60 seconds to establish connection
    - rewriteBatchedStatements=true: Rewrite batch inserts as multi-value INSERTs (huge speedup)
    - autosave=conservative: Use savepoints for error recovery
    """
    params = "&".join([
        "socketTimeout=0",
        "tcpKeepAlive=true",
        "connectTimeout=60",
        "rewriteBatchedStatements=true",
        "autosave=conservative",
    ])
    return f"jdbc:postgresql://{host}:{port}/{database}?{params}"


def get_jdbc_properties(user: str, password: str) -> dict:
    """
    Build JDBC connection properties.
    
    Note: Connection timeout settings are in the JDBC URL.
    """
    return {
        "user": user,
        "password": password,
        "driver": "org.postgresql.Driver",
    }


def is_transient_connection_error(exc: Exception) -> bool:
    """
    Check whether an exception looks like a transient JDBC connection error.
    """
    if isinstance(exc, Py4JJavaError):
        message = f"{exc.java_exception}\n{exc}"
    else:
        message = str(exc)
    message = message.lower()
    transient_signatures = (
        "connection attempt failed",
        "could not connect",
        "connection refused",
        "connection reset",
        "eofexception",
        "timed out",
        "timeout",
        "terminating connection",
        "the database system is starting up",
    )
    return any(signature in message for signature in transient_signatures)


def assert_table_exists(spark: SparkSession, table_name: str) -> None:
    """Raise a clear error if a required Iceberg table is missing."""
    try:
        spark.sql(f"DESCRIBE TABLE {table_name}")
    except Exception as exc:
        raise RuntimeError(
            f"Required Iceberg table not found: {table_name}. "
            "Ensure the dimensional model build job has been run."
        ) from exc


def write_dimension_table(
    spark: SparkSession,
    iceberg_table: str,
    yugabyte_table: str,
    jdbc_url: str,
    jdbc_properties: dict
) -> int:
    """
    Read a dimension table from Iceberg and write to YugabyteDB.
    
    Dimension tables are small, so we use simple overwrite mode.
    
    Args:
        spark: SparkSession instance
        iceberg_table: Full Iceberg table name (catalog.database.table)
        yugabyte_table: Target table name in YugabyteDB
        jdbc_url: JDBC connection URL
        jdbc_properties: JDBC connection properties
        
    Returns:
        Number of rows written
    """
    logger.info(f"Loading dimension table: {iceberg_table} -> {yugabyte_table}")
    
    df = spark.table(iceberg_table)
    row_count = df.count()

    df.write \
        .mode("overwrite") \
        .jdbc(jdbc_url, yugabyte_table, properties=jdbc_properties)
    
    logger.info(f"  Loaded {row_count:,} rows to {yugabyte_table}")
    return row_count


def write_fact_table(
    spark: SparkSession,
    iceberg_table: str,
    yugabyte_table: str,
    jdbc_url: str,
    jdbc_properties: dict,
    batch_size: int = 1000,
    num_partitions: int = 16,
    max_retries: int = 3,
    retry_backoff_seconds: int = 30
) -> int:
    """
    Read the fact table from Iceberg and write to YugabyteDB.
    
    The fact table is large (~40M rows), so we use:
    - Small batch sizes (1000) for frequent commits
    - Moderate partitions (default 16) to limit concurrent connections
    - Truncate mode to avoid DROP TABLE overhead
    
    Args:
        spark: SparkSession instance
        iceberg_table: Full Iceberg table name
        yugabyte_table: Target table name in YugabyteDB
        jdbc_url: JDBC connection URL
        jdbc_properties: JDBC connection properties
        batch_size: Number of rows per batch insert (default: 1000)
        num_partitions: Number of parallel write partitions (default: 16)
        max_retries: Max retries for transient connection errors
        retry_backoff_seconds: Initial backoff between retries
        
    Returns:
        Number of rows written
    """
    logger.info(f"Loading fact table: {iceberg_table} -> {yugabyte_table}")
    logger.info(f"  Configuration: batch_size={batch_size}, num_partitions={num_partitions}")
    
    df = spark.table(iceberg_table)

    row_count = df.count()
    logger.info(f"  Source row count: {row_count:,}")
    logger.info(f"  Rows per partition: ~{row_count // num_partitions:,}")
    
    df_repartitioned = df.repartition(num_partitions)

    write_properties = jdbc_properties.copy()
    write_properties["batchsize"] = str(batch_size)
    write_properties["truncate"] = "true"

    for attempt in range(max_retries + 1):
        try:
            logger.info("  Writing to YugabyteDB (this may take a while)...")
            df_repartitioned.write \
                .mode("overwrite") \
                .option("truncate", "true") \
                .option("batchsize", batch_size) \
                .jdbc(jdbc_url, yugabyte_table, properties=write_properties)
            break
        except Exception as exc:
            if attempt >= max_retries or not is_transient_connection_error(exc):
                logger.error("  Fact table load failed and will not be retried.", exc_info=True)
                raise
            backoff_seconds = retry_backoff_seconds * (2 ** attempt)
            logger.warning(
                "  Fact table write failed with a transient connection error "
                f"(retry {attempt + 1}/{max_retries}) - waiting {backoff_seconds}s",
                exc_info=True
            )
            time.sleep(backoff_seconds)
    
    logger.info(f"  Loaded {row_count:,} rows to {yugabyte_table}")
    return row_count


def write_dimension_table_bigquery(
    spark: SparkSession,
    iceberg_table: str,
    bq_table: str,
    bq_dataset: str,
    temp_bucket: str
) -> int:
    """
    Read a dimension table from Iceberg and write to BigQuery.
    
    Dimension tables are small, so we use simple overwrite mode.
    
    Args:
        spark: SparkSession instance
        iceberg_table: Full Iceberg table name (catalog.database.table)
        bq_table: Target table name in BigQuery
        bq_dataset: BigQuery dataset (project.dataset format)
        temp_bucket: GCS bucket for temporary staging
        
    Returns:
        Number of rows written
    """
    full_table_name = f"{bq_dataset}.{bq_table}"
    logger.info(f"Loading dimension table: {iceberg_table} -> {full_table_name}")
    
    df = spark.table(iceberg_table)
    row_count = df.count()

    df.write \
        .format("bigquery") \
        .option("table", full_table_name) \
        .option("temporaryGcsBucket", temp_bucket) \
        .mode("overwrite") \
        .save()
    
    logger.info(f"  Loaded {row_count:,} rows to {full_table_name}")
    return row_count


def write_fact_table_bigquery(
    spark: SparkSession,
    iceberg_table: str,
    bq_table: str,
    bq_dataset: str,
    temp_bucket: str,
    partition_field: str = "pickup_date_key"
) -> int:
    """
    Read the fact table from Iceberg and write to BigQuery.
    
    The fact table is large (~40M rows), so we:
    - Partition by date for query performance
    - Use overwrite mode for idempotency
    
    Args:
        spark: SparkSession instance
        iceberg_table: Full Iceberg table name
        bq_table: Target table name in BigQuery
        bq_dataset: BigQuery dataset (project.dataset format)
        temp_bucket: GCS bucket for temporary staging
        partition_field: Field to partition by (default: pickup_date_key)
        
    Returns:
        Number of rows written
    """
    full_table_name = f"{bq_dataset}.{bq_table}"
    logger.info(f"Loading fact table: {iceberg_table} -> {full_table_name}")
    
    df = spark.table(iceberg_table)

    row_count = df.count()
    logger.info(f"  Source row count: {row_count:,}")

    logger.info("  Writing to BigQuery (this may take a while)...")
    df.write \
        .format("bigquery") \
        .option("table", full_table_name) \
        .option("temporaryGcsBucket", temp_bucket) \
        .option("partitionField", partition_field) \
        .option("partitionType", "DAY") \
        .mode("overwrite") \
        .save()
    
    logger.info(f"  Loaded {row_count:,} rows to {full_table_name}")
    return row_count


def load_all_tables_bigquery(
    spark: SparkSession,
    bq_dataset: str,
    temp_bucket: str
) -> dict:
    """
    Load all dimensional model tables to BigQuery.
    
    Loads dimension tables first, then the fact table.
    
    Args:
        spark: SparkSession instance
        bq_dataset: BigQuery dataset (project.dataset format)
        temp_bucket: GCS bucket for temporary staging
    
    Returns:
        Dictionary with table names and row counts
    """
    stats = {}
    
    dimension_tables = [
        (DIM_LOCATION_TABLE, "dim_location"),
        (DIM_DATE_TABLE, "dim_date"),
        (DIM_TIME_TABLE, "dim_time"),
        (DIM_VENDOR_TABLE, "dim_vendor"),
        (DIM_RATE_CODE_TABLE, "dim_rate_code"),
        (DIM_PAYMENT_TYPE_TABLE, "dim_payment_type"),
    ]
    
    logger.info("Verifying source Iceberg tables...")
    for iceberg_table, _ in dimension_tables:
        assert_table_exists(spark, iceberg_table)
    assert_table_exists(spark, FACT_TRIP_TABLE)
    logger.info("All source tables verified")
    
    logger.info("-" * 60)
    logger.info("Loading Dimension Tables to BigQuery")
    logger.info("-" * 60)
    
    for iceberg_table, bq_table in dimension_tables:
        row_count = write_dimension_table_bigquery(
            spark, iceberg_table, bq_table, bq_dataset, temp_bucket
        )
        stats[bq_table] = row_count
    
    logger.info("-" * 60)
    logger.info("Loading Fact Table to BigQuery")
    logger.info("-" * 60)
    
    row_count = write_fact_table_bigquery(
        spark,
        FACT_TRIP_TABLE,
        "fact_trip",
        bq_dataset,
        temp_bucket
    )
    stats["fact_trip"] = row_count
    
    return stats


def load_all_tables(
    spark: SparkSession,
    jdbc_url: str,
    jdbc_properties: dict,
    batch_size: int,
    num_partitions: int,
    max_retries: int,
    retry_backoff_seconds: int
) -> dict:
    """
    Load all dimensional model tables to YugabyteDB.
    
    Loads dimension tables first, then the fact table.
    
    Returns:
        Dictionary with table names and row counts
    """
    stats = {}
    
    dimension_tables = [
        (DIM_LOCATION_TABLE, "dim_location"),
        (DIM_DATE_TABLE, "dim_date"),
        (DIM_TIME_TABLE, "dim_time"),
        (DIM_VENDOR_TABLE, "dim_vendor"),
        (DIM_RATE_CODE_TABLE, "dim_rate_code"),
        (DIM_PAYMENT_TYPE_TABLE, "dim_payment_type"),
    ]
    
    logger.info("Verifying source Iceberg tables...")
    for iceberg_table, _ in dimension_tables:
        assert_table_exists(spark, iceberg_table)
    assert_table_exists(spark, FACT_TRIP_TABLE)
    logger.info("All source tables verified")
    
    logger.info("-" * 60)
    logger.info("Loading Dimension Tables")
    logger.info("-" * 60)
    
    for iceberg_table, yugabyte_table in dimension_tables:
        row_count = write_dimension_table(
            spark, iceberg_table, yugabyte_table, jdbc_url, jdbc_properties
        )
        stats[yugabyte_table] = row_count
    
    logger.info("-" * 60)
    logger.info("Loading Fact Table")
    logger.info("-" * 60)
    
    row_count = write_fact_table(
        spark,
        FACT_TRIP_TABLE,
        "fact_trip",
        jdbc_url,
        jdbc_properties,
        batch_size=batch_size,
        num_partitions=num_partitions,
        max_retries=max_retries,
        retry_backoff_seconds=retry_backoff_seconds
    )
    stats["fact_trip"] = row_count
    
    return stats


def log_summary(stats: dict) -> None:
    """Log summary of loaded tables."""
    logger.info("=" * 60)
    logger.info("Load Summary")
    logger.info("=" * 60)
    
    total_rows = 0
    for table_name, row_count in stats.items():
        logger.info(f"  {table_name}: {row_count:,} rows")
        total_rows += row_count
    
    logger.info("-" * 60)
    logger.info(f"  Total rows loaded: {total_rows:,}")


def parse_args() -> argparse.Namespace:
    """Parse command line arguments."""
    storage_paths = get_storage_paths()
    default_dimensional_warehouse = storage_paths.curated_warehouse
    
    parser = argparse.ArgumentParser(
        description="Load NYC Yellow Taxi dimensional model from Iceberg to serving layer "
                    "(YugabyteDB for local, BigQuery for GCP environments)"
    )
    
    parser.add_argument(
        "--dimensional-warehouse",
        type=str,
        default=default_dimensional_warehouse,
        help=f"Path to the dimensional Iceberg warehouse (default: {default_dimensional_warehouse})"
    )
    
    parser.add_argument(
        "--jdbc-host",
        type=str,
        default=DEFAULT_JDBC_HOST,
        help=f"YugabyteDB host (default: {DEFAULT_JDBC_HOST})"
    )
    
    parser.add_argument(
        "--jdbc-port",
        type=str,
        default=DEFAULT_JDBC_PORT,
        help=f"YugabyteDB YSQL port (default: {DEFAULT_JDBC_PORT})"
    )
    
    parser.add_argument(
        "--jdbc-database",
        type=str,
        default=DEFAULT_JDBC_DATABASE,
        help=f"YugabyteDB database name (default: {DEFAULT_JDBC_DATABASE})"
    )
    
    parser.add_argument(
        "--jdbc-user",
        type=str,
        default=DEFAULT_JDBC_USER,
        help=f"YugabyteDB username (default: {DEFAULT_JDBC_USER})"
    )
    
    parser.add_argument(
        "--jdbc-password",
        type=str,
        default=DEFAULT_JDBC_PASSWORD,
        help=f"YugabyteDB password (default: {DEFAULT_JDBC_PASSWORD})"
    )
    
    parser.add_argument(
        "--batch-size",
        type=int,
        default=1000,
        help="Batch size for fact table inserts (default: 1000)"
    )
    
    parser.add_argument(
        "--num-partitions",
        type=int,
        default=16,
        help="Number of parallel write partitions for fact table (default: 16)"
    )

    parser.add_argument(
        "--max-retries",
        type=int,
        default=3,
        help="Maximum retries for fact table writes on transient errors (default: 3)"
    )

    parser.add_argument(
        "--retry-backoff-seconds",
        type=int,
        default=30,
        help="Initial backoff in seconds between retries (default: 30)"
    )
    
    return parser.parse_args()


def main():
    """Main entry point for the serving layer load job."""
    args = parse_args()
    
    env = get_environment()
    is_local = env == Environment.LOCAL
    
    logger.info("=" * 60)
    if is_local:
        logger.info("NYC Yellow Taxi - Load to YugabyteDB (Local)")
    else:
        logger.info(f"NYC Yellow Taxi - Load to BigQuery ({env.value})")
    logger.info("=" * 60)
    logger.info(f"Environment: {env.value}")
    logger.info(f"Dimensional warehouse: {args.dimensional_warehouse}")
    
    if is_local:
        logger.info(f"Target: YugabyteDB at {args.jdbc_host}:{args.jdbc_port}/{args.jdbc_database}")
        logger.info(f"Batch size: {args.batch_size}")
        logger.info(f"Parallel partitions: {args.num_partitions}")
        logger.info(f"Max retries: {args.max_retries}")
        logger.info(f"Retry backoff (seconds): {args.retry_backoff_seconds}")
    else:
        bq_dataset = get_bigquery_dataset()
        temp_bucket = get_bigquery_temp_bucket()
        logger.info(f"Target: BigQuery dataset {bq_dataset}")
        logger.info(f"Temp bucket: {temp_bucket}")
    
    spark = create_spark_session(args.dimensional_warehouse)
    spark.conf.set("spark.sql.parquet.enableVectorizedReader", "false")
    spark.conf.set("spark.sql.iceberg.vectorization.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", str(args.num_partitions))
    logger.info("Disabled vectorized readers for Parquet and Iceberg")
    
    try:
        if is_local:
            jdbc_url = get_jdbc_url(args.jdbc_host, args.jdbc_port, args.jdbc_database)
            jdbc_properties = get_jdbc_properties(args.jdbc_user, args.jdbc_password)
            
            stats = load_all_tables(
                spark,
                jdbc_url,
                jdbc_properties,
                args.batch_size,
                args.num_partitions,
                args.max_retries,
                args.retry_backoff_seconds
            )
            target_name = "YugabyteDB"
        else:
            bq_dataset = get_bigquery_dataset()
            temp_bucket = get_bigquery_temp_bucket()
            
            stats = load_all_tables_bigquery(
                spark,
                bq_dataset,
                temp_bucket
            )
            target_name = "BigQuery"

        log_summary(stats)
        
        logger.info("=" * 60)
        logger.info(f"{target_name} load completed successfully!")
        logger.info("=" * 60)
        
    except Exception as e:
        logger.error(f"Job failed with error: {e}")
        raise
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
