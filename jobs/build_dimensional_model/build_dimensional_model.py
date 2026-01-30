"""
NYC Yellow Taxi Data - Build Dimensional Model PySpark Job

This job reads raw layer Iceberg tables and builds a star schema dimensional model
with one fact table (fact_trip) and six dimension tables.

The job is idempotent - tables are dropped and recreated on each run.

Supports both local filesystem and Google Cloud Storage based on ENVIRONMENT variable.

Dimensional Model:
- fact_trip: Transaction fact table at trip grain
- dim_location: Location dimension from taxi zone lookup
- dim_date: Date dimension (generated)
- dim_time: Time of day dimension (generated)
- dim_vendor: Vendor dimension (static mapping)
- dim_rate_code: Rate code dimension (static mapping)
- dim_payment_type: Payment type dimension (static mapping)

Environment Variables:
    ENVIRONMENT: One of 'local', 'dev', 'staging', 'prod' (default: 'local')
    GCP_PROJECT_ID: Required when ENVIRONMENT != 'local'
"""

import argparse
import logging
import os
import sys
from datetime import date, timedelta

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, BooleanType, DateType
)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common.storage_config import (
    get_storage_paths,
    is_gcs_path,
    get_environment,
    Environment,
    configure_spark_for_gcs,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

RAW_CATALOG = "raw"
RAW_DATABASE = "nyc_taxi"
DIMENSIONAL_CATALOG = "dimensional"
DIMENSIONAL_DATABASE = "nyc_taxi"

RAW_TRIP_TABLE = f"{RAW_CATALOG}.{RAW_DATABASE}.trip_data"
RAW_ZONE_TABLE = f"{RAW_CATALOG}.{RAW_DATABASE}.taxi_zone_lookup"

DIM_LOCATION_TABLE = f"{DIMENSIONAL_CATALOG}.{DIMENSIONAL_DATABASE}.dim_location"
DIM_DATE_TABLE = f"{DIMENSIONAL_CATALOG}.{DIMENSIONAL_DATABASE}.dim_date"
DIM_TIME_TABLE = f"{DIMENSIONAL_CATALOG}.{DIMENSIONAL_DATABASE}.dim_time"
DIM_VENDOR_TABLE = f"{DIMENSIONAL_CATALOG}.{DIMENSIONAL_DATABASE}.dim_vendor"
DIM_RATE_CODE_TABLE = f"{DIMENSIONAL_CATALOG}.{DIMENSIONAL_DATABASE}.dim_rate_code"
DIM_PAYMENT_TYPE_TABLE = f"{DIMENSIONAL_CATALOG}.{DIMENSIONAL_DATABASE}.dim_payment_type"
FACT_TRIP_TABLE = f"{DIMENSIONAL_CATALOG}.{DIMENSIONAL_DATABASE}.fact_trip"

VENDORS = {
    1: "Creative Mobile Technologies",
    2: "Curb Mobility",
    6: "Myle Technologies",
    7: "Helix",
    -1: "Unknown"
}

RATE_CODES = {
    1: "Standard",
    2: "JFK",
    3: "Newark",
    4: "Nassau/Westchester",
    5: "Negotiated",
    6: "Group ride",
    99: "Unknown",
    -1: "Unknown"
}

PAYMENT_TYPES = {
    0: "Unknown",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
    -1: "Unknown"
}


def create_spark_session(raw_warehouse: str, dimensional_warehouse: str) -> SparkSession:
    """
    Create a SparkSession configured for Iceberg with two catalogs.
    
    Supports both local filesystem and GCS paths.
    
    Args:
        raw_warehouse: Path to the raw Iceberg warehouse (source)
        dimensional_warehouse: Path to the dimensional Iceberg warehouse (target)
        
    Returns:
        Configured SparkSession
    """
    env = get_environment()
    
    builder = SparkSession.builder \
        .appName("Build Dimensional Model") \
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
        .config(f"spark.sql.catalog.{RAW_CATALOG}",
                "org.apache.iceberg.spark.SparkCatalog") \
        .config(f"spark.sql.catalog.{RAW_CATALOG}.type", "hadoop") \
        .config(f"spark.sql.catalog.{RAW_CATALOG}.warehouse", raw_warehouse) \
        .config(f"spark.sql.catalog.{DIMENSIONAL_CATALOG}",
                "org.apache.iceberg.spark.SparkCatalog") \
        .config(f"spark.sql.catalog.{DIMENSIONAL_CATALOG}.type", "hadoop") \
        .config(f"spark.sql.catalog.{DIMENSIONAL_CATALOG}.warehouse", dimensional_warehouse)
    
    if env != Environment.LOCAL:
        builder = configure_spark_for_gcs(builder)
    
    return builder.getOrCreate()


def create_database(spark: SparkSession) -> None:
    """Create the dimensional database if it doesn't exist."""
    logger.info(f"Creating database: {DIMENSIONAL_CATALOG}.{DIMENSIONAL_DATABASE}")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DIMENSIONAL_CATALOG}.{DIMENSIONAL_DATABASE}")


def drop_table_if_exists(spark: SparkSession, table_name: str) -> None:
    """Drop a table if it exists (for idempotent rebuilds)."""
    logger.info(f"Dropping table if exists: {table_name}")
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def assert_table_exists(spark: SparkSession, table_name: str) -> None:
    """Raise a clear error if a required Iceberg table is missing."""
    try:
        spark.sql(f"DESCRIBE TABLE {table_name}")
    except Exception as exc:
        raise RuntimeError(
            f"Required Iceberg table not found: {table_name}. "
            "Ensure the raw load job has created it."
        ) from exc


def build_dim_location(spark: SparkSession) -> None:
    """
    Build dim_location from taxi_zone_lookup.
    
    Schema:
    - location_key (INT): Primary key (same as LocationID)
    - borough (STRING): NYC borough name
    - zone_name (STRING): Zone name
    - service_zone (STRING): Service zone type
    """
    logger.info("Building dim_location...")
    
    drop_table_if_exists(spark, DIM_LOCATION_TABLE)
    
    spark.sql(f"""
        CREATE TABLE {DIM_LOCATION_TABLE}
        USING iceberg
        AS SELECT
            LocationID AS location_key,
            Borough AS borough,
            Zone AS zone_name,
            service_zone
        FROM {RAW_ZONE_TABLE}
    """)
    
    spark.sql(f"""
        INSERT INTO {DIM_LOCATION_TABLE}
        VALUES (-1, 'Unknown', 'Unknown', 'Unknown')
    """)
    
    count = spark.sql(f"SELECT COUNT(*) FROM {DIM_LOCATION_TABLE}").collect()[0][0]
    logger.info(f"dim_location created with {count} rows")


def build_dim_date(spark: SparkSession) -> None:
    """
    Build dim_date - a date dimension covering the data range.
    
    Schema:
    - date_key (INT): Primary key (YYYYMMDD format)
    - full_date (DATE): Full date
    - year (INT): Year
    - quarter (INT): Quarter (1-4)
    - month (INT): Month (1-12)
    - day (INT): Day of month
    - day_of_week (INT): Day of week (1=Sunday, 7=Saturday)
    - day_name (STRING): Day name
    - month_name (STRING): Month name
    - is_weekend (BOOLEAN): Weekend flag
    """
    logger.info("Building dim_date...")
    
    drop_table_if_exists(spark, DIM_DATE_TABLE)
    
    start_date = date(2023, 12, 1)
    end_date = date(2025, 2, 1)
    
    date_list = []
    current_date = start_date
    while current_date <= end_date:
        date_key = int(current_date.strftime("%Y%m%d"))
        day_of_week = current_date.isoweekday() % 7 + 1  # 1=Sunday, 7=Saturday
        is_weekend = day_of_week in (1, 7)
        day_names = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]
        month_names = ["", "January", "February", "March", "April", "May", "June",
                       "July", "August", "September", "October", "November", "December"]
        
        date_list.append((
            date_key,
            current_date,
            current_date.year,
            (current_date.month - 1) // 3 + 1,
            current_date.month,
            current_date.day,
            day_of_week,
            day_names[day_of_week - 1],
            month_names[current_date.month],
            is_weekend
        ))
        current_date += timedelta(days=1)
    
    schema = StructType([
        StructField("date_key", IntegerType(), False),
        StructField("full_date", DateType(), False),
        StructField("year", IntegerType(), False),
        StructField("quarter", IntegerType(), False),
        StructField("month", IntegerType(), False),
        StructField("day", IntegerType(), False),
        StructField("day_of_week", IntegerType(), False),
        StructField("day_name", StringType(), False),
        StructField("month_name", StringType(), False),
        StructField("is_weekend", BooleanType(), False),
    ])
    
    df = spark.createDataFrame(date_list, schema)
    df.writeTo(DIM_DATE_TABLE).using("iceberg").create()

    spark.sql(f"""
        INSERT INTO {DIM_DATE_TABLE}
        VALUES (-1, DATE '1900-01-01', 1900, 1, 1, 1, 1, 'Unknown', 'Unknown', false)
    """)
    
    count = spark.sql(f"SELECT COUNT(*) FROM {DIM_DATE_TABLE}").collect()[0][0]
    logger.info(f"dim_date created with {count} rows")


def build_dim_time(spark: SparkSession) -> None:
    """
    Build dim_time - a time of day dimension (24 hours).
    
    Schema:
    - time_key (INT): Primary key (0-23)
    - hour (INT): Hour of day (0-23)
    - time_period (STRING): Time period (Morning, Afternoon, Evening, Night)
    - is_rush_hour (BOOLEAN): Rush hour flag (7-9 AM, 4-7 PM on weekdays)
    """
    logger.info("Building dim_time...")
    
    drop_table_if_exists(spark, DIM_TIME_TABLE)
    
    time_list = []
    for hour in range(24):
        if 5 <= hour < 12:
            time_period = "Morning"
        elif 12 <= hour < 17:
            time_period = "Afternoon"
        elif 17 <= hour < 21:
            time_period = "Evening"
        else:
            time_period = "Night"
        
        is_rush_hour = (7 <= hour <= 9) or (16 <= hour <= 19)
        
        time_list.append((hour, hour, time_period, is_rush_hour))
    
    schema = StructType([
        StructField("time_key", IntegerType(), False),
        StructField("hour", IntegerType(), False),
        StructField("time_period", StringType(), False),
        StructField("is_rush_hour", BooleanType(), False),
    ])
    
    df = spark.createDataFrame(time_list, schema)
    df.writeTo(DIM_TIME_TABLE).using("iceberg").create()

    spark.sql(f"""
        INSERT INTO {DIM_TIME_TABLE}
        VALUES (-1, -1, 'Unknown', false)
    """)
    
    count = spark.sql(f"SELECT COUNT(*) FROM {DIM_TIME_TABLE}").collect()[0][0]
    logger.info(f"dim_time created with {count} rows")


def build_dim_vendor(spark: SparkSession) -> None:
    """
    Build dim_vendor - vendor dimension from static mapping.
    
    Schema:
    - vendor_key (INT): Primary key
    - vendor_name (STRING): Vendor name
    """
    logger.info("Building dim_vendor...")
    
    drop_table_if_exists(spark, DIM_VENDOR_TABLE)
    
    vendor_list = [(k, v) for k, v in VENDORS.items()]
    
    schema = StructType([
        StructField("vendor_key", IntegerType(), False),
        StructField("vendor_name", StringType(), False),
    ])
    
    df = spark.createDataFrame(vendor_list, schema)
    df.writeTo(DIM_VENDOR_TABLE).using("iceberg").create()
    
    count = spark.sql(f"SELECT COUNT(*) FROM {DIM_VENDOR_TABLE}").collect()[0][0]
    logger.info(f"dim_vendor created with {count} rows")


def build_dim_rate_code(spark: SparkSession) -> None:
    """
    Build dim_rate_code - rate code dimension from static mapping.
    
    Schema:
    - rate_code_key (INT): Primary key
    - rate_code_name (STRING): Rate code description
    """
    logger.info("Building dim_rate_code...")
    
    drop_table_if_exists(spark, DIM_RATE_CODE_TABLE)
    
    rate_code_list = [(k, v) for k, v in RATE_CODES.items()]
    
    schema = StructType([
        StructField("rate_code_key", IntegerType(), False),
        StructField("rate_code_name", StringType(), False),
    ])
    
    df = spark.createDataFrame(rate_code_list, schema)
    df.writeTo(DIM_RATE_CODE_TABLE).using("iceberg").create()
    
    count = spark.sql(f"SELECT COUNT(*) FROM {DIM_RATE_CODE_TABLE}").collect()[0][0]
    logger.info(f"dim_rate_code created with {count} rows")


def build_dim_payment_type(spark: SparkSession) -> None:
    """
    Build dim_payment_type - payment type dimension from static mapping.
    
    Schema:
    - payment_type_key (INT): Primary key
    - payment_type_name (STRING): Payment type description
    """
    logger.info("Building dim_payment_type...")
    
    drop_table_if_exists(spark, DIM_PAYMENT_TYPE_TABLE)
    
    payment_type_list = [(k, v) for k, v in PAYMENT_TYPES.items()]
    
    schema = StructType([
        StructField("payment_type_key", IntegerType(), False),
        StructField("payment_type_name", StringType(), False),
    ])
    
    df = spark.createDataFrame(payment_type_list, schema)
    df.writeTo(DIM_PAYMENT_TYPE_TABLE).using("iceberg").create()
    
    count = spark.sql(f"SELECT COUNT(*) FROM {DIM_PAYMENT_TYPE_TABLE}").collect()[0][0]
    logger.info(f"dim_payment_type created with {count} rows")


def build_fact_trip(spark: SparkSession) -> None:
    """
    Build fact_trip - transaction fact table at trip grain.
    
    Applies data quality filters:
    - Excludes NULL timestamps
    - Excludes negative duration trips
    - Excludes negative distances
    - Excludes negative total amounts
    
    Includes transformations:
    - Calculate trip_duration_minutes
    - Extract date/time keys
    - Handle unknown dimension values with -1
    
    Note: Reads from the raw Iceberg table.
    """
    logger.info("Building fact_trip...")
    
    drop_table_if_exists(spark, FACT_TRIP_TABLE)
    
    assert_table_exists(spark, RAW_TRIP_TABLE)
    logger.info(f"Reading from Iceberg table: {RAW_TRIP_TABLE}")
    raw_df = spark.table(RAW_TRIP_TABLE)

    from pyspark.sql import functions as F

    fact_df = raw_df \
        .filter(F.col("tpep_pickup_datetime").isNotNull()) \
        .filter(F.col("tpep_dropoff_datetime").isNotNull()) \
        .filter(F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime")) \
        .filter(F.col("trip_distance") >= 0) \
        .filter(F.col("total_amount") >= 0) \
        .select(
            F.hash(
                F.coalesce(F.col("VendorID"), F.lit(-1)),
                F.col("tpep_pickup_datetime"),
                F.col("tpep_dropoff_datetime"),
                F.coalesce(F.col("PULocationID"), F.lit(-1)),
                F.coalesce(F.col("DOLocationID"), F.lit(-1))
            ).alias("trip_key"),

            F.coalesce(F.col("PULocationID"), F.lit(-1)).alias("pickup_location_key"),
            F.coalesce(F.col("DOLocationID"), F.lit(-1)).alias("dropoff_location_key"),
            F.date_format(F.col("tpep_pickup_datetime"), "yyyyMMdd").cast("int").alias("pickup_date_key"),
            F.date_format(F.col("tpep_dropoff_datetime"), "yyyyMMdd").cast("int").alias("dropoff_date_key"),
            F.hour(F.col("tpep_pickup_datetime")).alias("pickup_time_key"),
            F.hour(F.col("tpep_dropoff_datetime")).alias("dropoff_time_key"),
            F.coalesce(F.col("VendorID").cast("int"), F.lit(-1)).alias("vendor_key"),
            F.coalesce(F.col("RatecodeID").cast("int"), F.lit(-1)).alias("rate_code_key"),
            F.coalesce(F.col("payment_type").cast("int"), F.lit(-1)).alias("payment_type_key"),

            F.coalesce(F.col("passenger_count"), F.lit(0)).alias("passenger_count"),
            F.col("trip_distance").alias("trip_distance_miles"),
            F.round(
                (F.unix_timestamp(F.col("tpep_dropoff_datetime")) - 
                 F.unix_timestamp(F.col("tpep_pickup_datetime"))) / 60.0,
                2
            ).alias("trip_duration_minutes"),
            F.col("fare_amount"),
            F.col("extra").alias("extra_amount"),
            F.col("mta_tax"),
            F.col("tip_amount"),
            F.col("tolls_amount"),
            F.col("improvement_surcharge"),
            F.col("congestion_surcharge"),
            F.col("Airport_fee").alias("airport_fee"),
            F.col("total_amount"),

            F.col("store_and_fwd_flag"),

            F.col("tpep_pickup_datetime").alias("pickup_datetime"),
            F.col("tpep_dropoff_datetime").alias("dropoff_datetime")
        )
    
    logger.info("Writing fact_trip to Iceberg...")
    fact_df.writeTo(FACT_TRIP_TABLE) \
        .partitionedBy(F.months("pickup_datetime")) \
        .using("iceberg") \
        .create()
    
    count = spark.sql(f"SELECT COUNT(*) FROM {FACT_TRIP_TABLE}").collect()[0][0]
    logger.info(f"fact_trip created with {count:,} rows")


def log_data_quality_summary(spark: SparkSession) -> None:
    """Log summary statistics about data quality filtering."""
    logger.info("=" * 60)
    logger.info("Data Quality Summary")
    logger.info("=" * 60)
    
    raw_count = spark.sql(f"SELECT COUNT(*) FROM {RAW_TRIP_TABLE}").collect()[0][0]
    fact_count = spark.sql(f"SELECT COUNT(*) FROM {FACT_TRIP_TABLE}").collect()[0][0]
    filtered_count = raw_count - fact_count
    
    logger.info(f"Raw trip records: {raw_count:,}")
    logger.info(f"Fact table records: {fact_count:,}")
    logger.info(f"Filtered records: {filtered_count:,} ({100*filtered_count/raw_count:.2f}%)")


def log_dimensional_model_summary(spark: SparkSession) -> None:
    """Log summary of all dimensional model tables."""
    logger.info("=" * 60)
    logger.info("Dimensional Model Summary")
    logger.info("=" * 60)
    
    tables = [
        ("dim_location", DIM_LOCATION_TABLE),
        ("dim_date", DIM_DATE_TABLE),
        ("dim_time", DIM_TIME_TABLE),
        ("dim_vendor", DIM_VENDOR_TABLE),
        ("dim_rate_code", DIM_RATE_CODE_TABLE),
        ("dim_payment_type", DIM_PAYMENT_TYPE_TABLE),
        ("fact_trip", FACT_TRIP_TABLE),
    ]
    
    for name, full_name in tables:
        count = spark.sql(f"SELECT COUNT(*) FROM {full_name}").collect()[0][0]
        logger.info(f"  {name}: {count:,} rows")


def parse_args() -> argparse.Namespace:
    """Parse command line arguments."""
    storage_paths = get_storage_paths()
    default_raw_warehouse = storage_paths.raw_warehouse
    default_dimensional_warehouse = storage_paths.curated_warehouse
    
    parser = argparse.ArgumentParser(
        description="Build NYC Yellow Taxi dimensional model from raw Iceberg tables"
    )
    
    parser.add_argument(
        "--raw-warehouse",
        type=str,
        default=default_raw_warehouse,
        help=f"Path to the raw Iceberg warehouse (default: {default_raw_warehouse})"
    )
    
    parser.add_argument(
        "--dimensional-warehouse",
        type=str,
        default=default_dimensional_warehouse,
        help=f"Path to the dimensional Iceberg warehouse (default: {default_dimensional_warehouse})"
    )
    
    return parser.parse_args()


def main():
    """Main entry point for the dimensional model build job."""
    args = parse_args()
    
    env = get_environment()
    logger.info("=" * 60)
    logger.info("NYC Yellow Taxi - Build Dimensional Model")
    logger.info("=" * 60)
    logger.info(f"Environment: {env.value}")
    logger.info(f"Raw warehouse: {args.raw_warehouse}")
    logger.info(f"Dimensional warehouse: {args.dimensional_warehouse}")
    
    spark = create_spark_session(args.raw_warehouse, args.dimensional_warehouse)
    spark.conf.set("spark.sql.parquet.enableVectorizedReader", "false")
    spark.conf.set("spark.sql.iceberg.vectorization.enabled", "false")
    logger.info("Disabled vectorized readers for Parquet and Iceberg")
    
    try:
        create_database(spark)

        logger.info("-" * 60)
        logger.info("Building Dimension Tables")
        logger.info("-" * 60)
        
        build_dim_location(spark)
        build_dim_date(spark)
        build_dim_time(spark)
        build_dim_vendor(spark)
        build_dim_rate_code(spark)
        build_dim_payment_type(spark)

        logger.info("-" * 60)
        logger.info("Building Fact Table")
        logger.info("-" * 60)
        
        build_fact_trip(spark)

        log_data_quality_summary(spark)
        log_dimensional_model_summary(spark)
        
        logger.info("=" * 60)
        logger.info("Dimensional model build completed successfully!")
        logger.info("=" * 60)
        
    except Exception as e:
        logger.error(f"Job failed with error: {e}")
        raise
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
