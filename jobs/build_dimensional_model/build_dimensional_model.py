"""
NYC Yellow Taxi Data - Build Dimensional Model PySpark Job

This job reads raw layer Iceberg tables and builds a star schema dimensional model
with one fact table (fact_trip) and six dimension tables.

The job is idempotent using:
- SCD Type 2 for dimension tables (tracks historical changes)
- MERGE operations for fact table (prevents duplicates)

Supports both local filesystem and Google Cloud Storage based on ENVIRONMENT variable.

Dimensional Model:
- fact_trip: Transaction fact table at trip grain (MERGE for deduplication)
- dim_location: Location dimension from taxi zone lookup (SCD Type 2)
- dim_date: Date dimension (generated, full rebuild)
- dim_time: Time of day dimension (generated, full rebuild)
- dim_vendor: Vendor dimension (SCD Type 2)
- dim_rate_code: Rate code dimension (SCD Type 2)
- dim_payment_type: Payment type dimension (SCD Type 2)

SCD Type 2 Implementation:
- effective_start_date: When this version became active
- effective_end_date: When this version was superseded (NULL = current)
- is_current: Flag for current record
- row_hash: Hash of tracked attributes for change detection

Environment Variables:
    ENVIRONMENT: One of 'local', 'dev', 'staging', 'prod' (default: 'local')
    GCP_PROJECT_ID: Required when ENVIRONMENT != 'local'
"""

import argparse
import logging
import os
import sys
from dataclasses import dataclass
from datetime import date, timedelta
from typing import List

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, BooleanType, DateType
)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common.storage_config import (
    get_storage_paths,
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


@dataclass
class SCD2Stats:
    """Statistics from an SCD Type 2 merge operation."""
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    total_current: int = 0


@dataclass
class MergeStats:
    """Statistics from a MERGE operation."""
    inserted: int = 0
    updated: int = 0
    total: int = 0


def table_exists(spark: SparkSession, table_name: str) -> bool:
    """Check if a table exists in the catalog."""
    try:
        spark.sql(f"DESCRIBE TABLE {table_name}")
        return True
    except Exception:
        return False


def table_has_scd2_columns(spark: SparkSession, table_name: str) -> bool:
    """Check if a table has the SCD Type 2 columns (is_current, effective_start_date, etc.)."""
    try:
        schema_df = spark.sql(f"DESCRIBE TABLE {table_name}")
        columns = [row["col_name"] for row in schema_df.collect()]
        required_columns = {"is_current", "effective_start_date", "effective_end_date", "row_hash"}
        return required_columns.issubset(set(columns))
    except Exception:
        return False


def compute_row_hash(df: DataFrame, columns: List[str]) -> DataFrame:
    """
    Add a row_hash column computed from the specified columns.
    
    Args:
        df: Source DataFrame
        columns: List of column names to include in the hash
        
    Returns:
        DataFrame with row_hash column added
    """
    hash_expr = F.sha2(
        F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in columns]),
        256
    )
    return df.withColumn("row_hash", hash_expr)


def merge_scd2_dimension(
    spark: SparkSession,
    source_df: DataFrame,
    table_name: str,
    natural_key: str,
    tracked_columns: List[str],
    create_table_sql: str,
) -> SCD2Stats:
    """
    Perform SCD Type 2 merge on a dimension table.
    
    This operation:
    1. Creates the table if it doesn't exist
    2. Expires changed records (sets is_current=false, effective_end_date=today)
    3. Inserts new versions for changed records
    4. Inserts new records for new natural keys
    
    Args:
        spark: SparkSession instance
        source_df: DataFrame with source data (must have natural_key and tracked columns)
        table_name: Fully qualified table name
        natural_key: Column name for the natural key
        tracked_columns: List of column names to track for changes
        create_table_sql: SQL to create the table if it doesn't exist
        
    Returns:
        SCD2Stats with counts of inserted, updated, and unchanged records
    """
    stats = SCD2Stats()
    
    source_with_scd2 = source_df \
        .withColumn("effective_start_date", F.current_date()) \
        .withColumn("effective_end_date", F.lit(None).cast("date")) \
        .withColumn("is_current", F.lit(True))
    
    source_with_scd2 = compute_row_hash(source_with_scd2, tracked_columns)
    
    source_view = f"source_{table_name.split('.')[-1]}"
    source_with_scd2.createOrReplaceTempView(source_view)
    
    if not table_exists(spark, table_name):
        logger.info(f"Creating new table: {table_name}")
        spark.sql(create_table_sql)
        
        spark.sql(f"""
            INSERT INTO {table_name}
            SELECT * FROM {source_view}
        """)
        
        stats.inserted = source_df.count()
        stats.total_current = stats.inserted
        logger.info(f"Inserted {stats.inserted} new records into {table_name}")
        return stats
    
    if not table_has_scd2_columns(spark, table_name):
        logger.warning(f"Table {table_name} exists but lacks SCD2 columns. Migrating schema...")
        spark.sql(f"DROP TABLE {table_name}")
        spark.sql(create_table_sql)
        
        spark.sql(f"""
            INSERT INTO {table_name}
            SELECT * FROM {source_view}
        """)
        
        stats.inserted = source_df.count()
        stats.total_current = stats.inserted
        logger.info(f"Migrated table with {stats.inserted} records")
        return stats
    
    before_current = spark.sql(
        f"SELECT COUNT(*) FROM {table_name} WHERE is_current = true"
    ).collect()[0][0]
    
    changed_keys_df = spark.sql(f"""
        SELECT s.{natural_key}
        FROM {source_view} s
        JOIN {table_name} t ON s.{natural_key} = t.{natural_key}
        WHERE t.is_current = true AND t.row_hash != s.row_hash
    """)
    changed_keys = [row[0] for row in changed_keys_df.collect()]
    stats.updated = len(changed_keys)
    
    if changed_keys:
        keys_list = ", ".join(str(k) for k in changed_keys)
        spark.sql(f"""
            UPDATE {table_name}
            SET is_current = false, effective_end_date = current_date()
            WHERE {natural_key} IN ({keys_list}) AND is_current = true
        """)
        logger.info(f"Expired {stats.updated} changed records")
        
        spark.sql(f"""
            INSERT INTO {table_name}
            SELECT * FROM {source_view}
            WHERE {natural_key} IN ({keys_list})
        """)
        logger.info(f"Inserted {stats.updated} new versions for changed records")
    
    new_records_df = spark.sql(f"""
        SELECT s.*
        FROM {source_view} s
        LEFT JOIN {table_name} t ON s.{natural_key} = t.{natural_key}
        WHERE t.{natural_key} IS NULL
    """)
    new_count = new_records_df.count()
    
    if new_count > 0:
        new_records_df.writeTo(table_name).append()
        stats.inserted = new_count
        logger.info(f"Inserted {stats.inserted} new records")
    
    stats.unchanged = before_current - stats.updated
    stats.total_current = spark.sql(
        f"SELECT COUNT(*) FROM {table_name} WHERE is_current = true"
    ).collect()[0][0]
    
    return stats


def merge_fact_table(
    spark: SparkSession,
    source_df: DataFrame,
    table_name: str,
    merge_key: str,
    create_table_sql: str,
    partition_col: str = None,
) -> MergeStats:
    """
    Perform MERGE operation on a fact table to prevent duplicates.
    
    Args:
        spark: SparkSession instance
        source_df: DataFrame with source data
        table_name: Fully qualified table name
        merge_key: Column name for the merge key
        create_table_sql: SQL to create the table if it doesn't exist
        partition_col: Optional column name for partitioning
        
    Returns:
        MergeStats with counts of inserted and updated records
    """
    stats = MergeStats()
    
    source_view = "source_fact_data"
    source_df.createOrReplaceTempView(source_view)
    
    if not table_exists(spark, table_name):
        logger.info(f"Creating new table: {table_name}")
        
        if partition_col:
            source_df.writeTo(table_name) \
                .partitionedBy(F.months(partition_col)) \
                .using("iceberg") \
                .create()
        else:
            source_df.writeTo(table_name).using("iceberg").create()
        
        stats.inserted = source_df.count()
        stats.total = stats.inserted
        logger.info(f"Inserted {stats.inserted:,} new records into {table_name}")
        return stats
    
    before_count = spark.sql(f"SELECT COUNT(*) FROM {table_name}").collect()[0][0]
    
    logger.info(f"Executing MERGE INTO {table_name}")
    spark.sql(f"""
        MERGE INTO {table_name} AS target
        USING {source_view} AS source
        ON target.{merge_key} = source.{merge_key}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    
    after_count = spark.sql(f"SELECT COUNT(*) FROM {table_name}").collect()[0][0]
    
    stats.inserted = after_count - before_count
    stats.updated = source_df.count() - stats.inserted  # Approximate
    stats.total = after_count
    
    logger.info(f"MERGE complete: ~{stats.inserted:,} inserted, ~{stats.updated:,} updated")
    return stats


def build_dim_location(spark: SparkSession) -> SCD2Stats:
    """
    Build dim_location from taxi_zone_lookup using SCD Type 2.
    
    Schema:
    - location_key (INT): Natural key (same as LocationID)
    - borough (STRING): NYC borough name
    - zone_name (STRING): Zone name
    - service_zone (STRING): Service zone type
    - effective_start_date (DATE): When this version became active
    - effective_end_date (DATE): When superseded (NULL = current)
    - is_current (BOOLEAN): Flag for current record
    - row_hash (STRING): Hash of tracked attributes
    
    Returns:
        SCD2Stats with merge statistics
    """
    logger.info("Building dim_location (SCD Type 2)...")
    
    assert_table_exists(spark, RAW_ZONE_TABLE)
    
    source_df = spark.sql(f"""
        SELECT
            LocationID AS location_key,
            Borough AS borough,
            Zone AS zone_name,
            service_zone
        FROM {RAW_ZONE_TABLE}
    """)
    
    unknown_record = spark.createDataFrame(
        [(-1, "Unknown", "Unknown", "Unknown")],
        ["location_key", "borough", "zone_name", "service_zone"]
    )
    source_df = source_df.union(unknown_record)
    
    tracked_columns = ["borough", "zone_name", "service_zone"]
    
    create_table_sql = f"""
        CREATE TABLE {DIM_LOCATION_TABLE} (
            location_key INT,
            borough STRING,
            zone_name STRING,
            service_zone STRING,
            effective_start_date DATE,
            effective_end_date DATE,
            is_current BOOLEAN,
            row_hash STRING
        ) USING iceberg
    """
    
    stats = merge_scd2_dimension(
        spark=spark,
        source_df=source_df,
        table_name=DIM_LOCATION_TABLE,
        natural_key="location_key",
        tracked_columns=tracked_columns,
        create_table_sql=create_table_sql,
    )
    
    logger.info(f"dim_location: {stats.total_current} current rows "
                f"(inserted={stats.inserted}, updated={stats.updated}, unchanged={stats.unchanged})")
    return stats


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
        day_of_week = current_date.isoweekday() % 7 + 1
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


def build_dim_vendor(spark: SparkSession) -> SCD2Stats:
    """
    Build dim_vendor - vendor dimension from static mapping using SCD Type 2.
    
    Schema:
    - vendor_key (INT): Natural key
    - vendor_name (STRING): Vendor name
    - effective_start_date (DATE): When this version became active
    - effective_end_date (DATE): When superseded (NULL = current)
    - is_current (BOOLEAN): Flag for current record
    - row_hash (STRING): Hash of tracked attributes
    
    Returns:
        SCD2Stats with merge statistics
    """
    logger.info("Building dim_vendor (SCD Type 2)...")
    
    vendor_list = [(k, v) for k, v in VENDORS.items()]
    
    schema = StructType([
        StructField("vendor_key", IntegerType(), False),
        StructField("vendor_name", StringType(), False),
    ])
    
    source_df = spark.createDataFrame(vendor_list, schema)
    
    tracked_columns = ["vendor_name"]
    
    create_table_sql = f"""
        CREATE TABLE {DIM_VENDOR_TABLE} (
            vendor_key INT,
            vendor_name STRING,
            effective_start_date DATE,
            effective_end_date DATE,
            is_current BOOLEAN,
            row_hash STRING
        ) USING iceberg
    """
    
    stats = merge_scd2_dimension(
        spark=spark,
        source_df=source_df,
        table_name=DIM_VENDOR_TABLE,
        natural_key="vendor_key",
        tracked_columns=tracked_columns,
        create_table_sql=create_table_sql,
    )
    
    logger.info(f"dim_vendor: {stats.total_current} current rows "
                f"(inserted={stats.inserted}, updated={stats.updated}, unchanged={stats.unchanged})")
    return stats


def build_dim_rate_code(spark: SparkSession) -> SCD2Stats:
    """
    Build dim_rate_code - rate code dimension from static mapping using SCD Type 2.
    
    Schema:
    - rate_code_key (INT): Natural key
    - rate_code_name (STRING): Rate code description
    - effective_start_date (DATE): When this version became active
    - effective_end_date (DATE): When superseded (NULL = current)
    - is_current (BOOLEAN): Flag for current record
    - row_hash (STRING): Hash of tracked attributes
    
    Returns:
        SCD2Stats with merge statistics
    """
    logger.info("Building dim_rate_code (SCD Type 2)...")
    
    rate_code_list = [(k, v) for k, v in RATE_CODES.items()]
    
    schema = StructType([
        StructField("rate_code_key", IntegerType(), False),
        StructField("rate_code_name", StringType(), False),
    ])
    
    source_df = spark.createDataFrame(rate_code_list, schema)
    
    tracked_columns = ["rate_code_name"]
    
    create_table_sql = f"""
        CREATE TABLE {DIM_RATE_CODE_TABLE} (
            rate_code_key INT,
            rate_code_name STRING,
            effective_start_date DATE,
            effective_end_date DATE,
            is_current BOOLEAN,
            row_hash STRING
        ) USING iceberg
    """
    
    stats = merge_scd2_dimension(
        spark=spark,
        source_df=source_df,
        table_name=DIM_RATE_CODE_TABLE,
        natural_key="rate_code_key",
        tracked_columns=tracked_columns,
        create_table_sql=create_table_sql,
    )
    
    logger.info(f"dim_rate_code: {stats.total_current} current rows "
                f"(inserted={stats.inserted}, updated={stats.updated}, unchanged={stats.unchanged})")
    return stats


def build_dim_payment_type(spark: SparkSession) -> SCD2Stats:
    """
    Build dim_payment_type - payment type dimension from static mapping using SCD Type 2.
    
    Schema:
    - payment_type_key (INT): Natural key
    - payment_type_name (STRING): Payment type description
    - effective_start_date (DATE): When this version became active
    - effective_end_date (DATE): When superseded (NULL = current)
    - is_current (BOOLEAN): Flag for current record
    - row_hash (STRING): Hash of tracked attributes
    
    Returns:
        SCD2Stats with merge statistics
    """
    logger.info("Building dim_payment_type (SCD Type 2)...")
    
    payment_type_list = [(k, v) for k, v in PAYMENT_TYPES.items()]
    
    schema = StructType([
        StructField("payment_type_key", IntegerType(), False),
        StructField("payment_type_name", StringType(), False),
    ])
    
    source_df = spark.createDataFrame(payment_type_list, schema)
    
    tracked_columns = ["payment_type_name"]
    
    create_table_sql = f"""
        CREATE TABLE {DIM_PAYMENT_TYPE_TABLE} (
            payment_type_key INT,
            payment_type_name STRING,
            effective_start_date DATE,
            effective_end_date DATE,
            is_current BOOLEAN,
            row_hash STRING
        ) USING iceberg
    """
    
    stats = merge_scd2_dimension(
        spark=spark,
        source_df=source_df,
        table_name=DIM_PAYMENT_TYPE_TABLE,
        natural_key="payment_type_key",
        tracked_columns=tracked_columns,
        create_table_sql=create_table_sql,
    )
    
    logger.info(f"dim_payment_type: {stats.total_current} current rows "
                f"(inserted={stats.inserted}, updated={stats.updated}, unchanged={stats.unchanged})")
    return stats


def build_fact_trip(spark: SparkSession) -> MergeStats:
    """
    Build fact_trip - transaction fact table at trip grain using MERGE.
    
    Uses MERGE to prevent duplicate records when re-running the job.
    The trip_key is computed as a hash of natural keys for deduplication.
    
    Applies data quality filters:
    - Excludes NULL timestamps
    - Excludes negative duration trips
    - Excludes negative distances
    - Excludes negative total amounts
    
    Includes transformations:
    - Calculate trip_duration_minutes
    - Extract date/time keys
    - Handle unknown dimension values with -1
    
    Returns:
        MergeStats with merge statistics
    """
    logger.info("Building fact_trip (MERGE)...")
    
    assert_table_exists(spark, RAW_TRIP_TABLE)
    logger.info(f"Reading from Iceberg table: {RAW_TRIP_TABLE}")
    raw_df = spark.table(RAW_TRIP_TABLE)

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
    
    stats = merge_fact_table(
        spark=spark,
        source_df=fact_df,
        table_name=FACT_TRIP_TABLE,
        merge_key="trip_key",
        create_table_sql=None,
        partition_col="pickup_datetime",
    )
    
    logger.info(f"fact_trip: {stats.total:,} total rows "
                f"(inserted={stats.inserted:,}, updated={stats.updated:,})")
    return stats


def log_data_quality_summary(spark: SparkSession) -> None:
    """Log summary statistics about data quality filtering."""
    logger.info("=" * 60)
    logger.info("Data Quality Summary")
    logger.info("=" * 60)
    
    raw_count = spark.sql(f"SELECT COUNT(*) FROM {RAW_TRIP_TABLE}").collect()[0][0]
    fact_count = spark.sql(f"SELECT COUNT(*) FROM {FACT_TRIP_TABLE}").collect()[0][0]
    
    logger.info(f"Raw trip records: {raw_count:,}")
    logger.info(f"Fact table records: {fact_count:,}")
    
    if raw_count > fact_count:
        filtered_count = raw_count - fact_count
        logger.info(f"Filtered records: {filtered_count:,} ({100*filtered_count/raw_count:.2f}%)")
    else:
        logger.info("Note: Fact table may contain records from previous runs (incremental)")


def log_dimensional_model_summary(spark: SparkSession) -> None:
    """Log summary of all dimensional model tables including SCD Type 2 statistics."""
    logger.info("=" * 60)
    logger.info("Dimensional Model Summary")
    logger.info("=" * 60)
    
    scd2_tables = [
        ("dim_location", DIM_LOCATION_TABLE),
        ("dim_vendor", DIM_VENDOR_TABLE),
        ("dim_rate_code", DIM_RATE_CODE_TABLE),
        ("dim_payment_type", DIM_PAYMENT_TYPE_TABLE),
    ]
    
    logger.info("SCD Type 2 Dimensions:")
    for name, full_name in scd2_tables:
        total = spark.sql(f"SELECT COUNT(*) FROM {full_name}").collect()[0][0]
        current = spark.sql(
            f"SELECT COUNT(*) FROM {full_name} WHERE is_current = true"
        ).collect()[0][0]
        historical = total - current
        logger.info(f"  {name}: {total:,} total ({current:,} current, {historical:,} historical)")
    
    static_tables = [
        ("dim_date", DIM_DATE_TABLE),
        ("dim_time", DIM_TIME_TABLE),
    ]
    
    logger.info("Static Dimensions:")
    for name, full_name in static_tables:
        count = spark.sql(f"SELECT COUNT(*) FROM {full_name}").collect()[0][0]
        logger.info(f"  {name}: {count:,} rows")
    
    logger.info("Fact Tables:")
    fact_count = spark.sql(f"SELECT COUNT(*) FROM {FACT_TRIP_TABLE}").collect()[0][0]
    logger.info(f"  fact_trip: {fact_count:,} rows")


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
    logger.info("Using SCD Type 2 for dimensions, MERGE for facts")
    
    spark = create_spark_session(args.raw_warehouse, args.dimensional_warehouse)
    spark.conf.set("spark.sql.parquet.enableVectorizedReader", "false")
    spark.conf.set("spark.sql.iceberg.vectorization.enabled", "false")
    logger.info("Disabled vectorized readers for Parquet and Iceberg")
    
    try:
        create_database(spark)

        logger.info("-" * 60)
        logger.info("Building Dimension Tables (SCD Type 2)")
        logger.info("-" * 60)
        
        dim_location_stats = build_dim_location(spark)
        dim_vendor_stats = build_dim_vendor(spark)
        dim_rate_code_stats = build_dim_rate_code(spark)
        dim_payment_type_stats = build_dim_payment_type(spark)
        
        build_dim_date(spark)
        build_dim_time(spark)

        logger.info("-" * 60)
        logger.info("Building Fact Table (MERGE)")
        logger.info("-" * 60)
        
        fact_trip_stats = build_fact_trip(spark)

        log_data_quality_summary(spark)
        log_dimensional_model_summary(spark)
        
        logger.info("=" * 60)
        logger.info("Merge Operation Summary")
        logger.info("=" * 60)
        total_dim_inserts = (dim_location_stats.inserted + dim_vendor_stats.inserted + 
                            dim_rate_code_stats.inserted + dim_payment_type_stats.inserted)
        total_dim_updates = (dim_location_stats.updated + dim_vendor_stats.updated + 
                            dim_rate_code_stats.updated + dim_payment_type_stats.updated)
        logger.info(f"Dimension tables: {total_dim_inserts} new records, "
                   f"{total_dim_updates} version updates")
        logger.info(f"Fact table: {fact_trip_stats.inserted:,} inserted, "
                   f"{fact_trip_stats.updated:,} updated")
        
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
