"""
Pytest fixtures for NYC Taxi Pipeline job tests.

Provides shared test fixtures including SparkSession and sample test data.
"""

import os
import sys
import tempfile
import shutil
from datetime import datetime

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, 
    DoubleType, TimestampType, LongType
)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


@pytest.fixture(scope="session")
def spark_session():
    """
    Create a SparkSession for testing.
    
    Uses local mode with minimal configuration for fast test execution.
    Session is shared across all tests for efficiency.
    """
    spark = SparkSession.builder \
        .appName("TestSession") \
        .master("local[1]") \
        .config("spark.sql.shuffle.partitions", "1") \
        .config("spark.default.parallelism", "1") \
        .config("spark.ui.enabled", "false") \
        .config("spark.sql.warehouse.dir", tempfile.mkdtemp()) \
        .getOrCreate()
    
    yield spark
    
    spark.stop()


@pytest.fixture
def temp_dir():
    """
    Create a temporary directory for test files.
    
    Automatically cleaned up after the test.
    """
    tmp = tempfile.mkdtemp()
    yield tmp
    shutil.rmtree(tmp, ignore_errors=True)


@pytest.fixture
def sample_taxi_zone_data():
    """
    Sample taxi zone lookup data for testing.
    
    Returns a list of tuples matching the taxi zone schema.
    """
    return [
        (1, "EWR", "Newark Airport", "EWR"),
        (2, "Queens", "Jamaica Bay", "Boro Zone"),
        (3, "Bronx", "Allerton/Pelham Gardens", "Boro Zone"),
        (132, "Queens", "JFK Airport", "Airports"),
        (265, "Unknown", "Unknown", "N/A"),
    ]


@pytest.fixture
def sample_taxi_zone_df(spark_session, sample_taxi_zone_data):
    """
    Create a sample taxi zone DataFrame for testing.
    """
    schema = StructType([
        StructField("LocationID", IntegerType(), True),
        StructField("Borough", StringType(), True),
        StructField("Zone", StringType(), True),
        StructField("service_zone", StringType(), True),
    ])
    
    return spark_session.createDataFrame(sample_taxi_zone_data, schema)


@pytest.fixture
def sample_trip_data():
    """
    Sample trip data for testing.
    
    Returns a list of tuples matching the trip data schema.
    """
    return [
        # Valid trip
        (
            1,  # VendorID
            datetime(2024, 1, 15, 8, 30, 0),  # tpep_pickup_datetime
            datetime(2024, 1, 15, 8, 45, 0),  # tpep_dropoff_datetime
            2,  # passenger_count
            3.5,  # trip_distance
            1,  # RatecodeID
            "N",  # store_and_fwd_flag
            132,  # PULocationID
            265,  # DOLocationID
            1,  # payment_type
            15.00,  # fare_amount
            1.00,  # extra
            0.50,  # mta_tax
            3.00,  # tip_amount
            0.00,  # tolls_amount
            0.30,  # improvement_surcharge
            19.80,  # total_amount
            2.50,  # congestion_surcharge
            1.25,  # Airport_fee
        ),
        # Trip with null location (should coalesce to -1)
        (
            2,
            datetime(2024, 1, 15, 12, 0, 0),
            datetime(2024, 1, 15, 12, 30, 0),
            1,
            5.0,
            1,
            "Y",
            None,  # NULL PULocationID
            None,  # NULL DOLocationID
            2,
            20.00,
            0.00,
            0.50,
            0.00,
            0.00,
            0.30,
            20.80,
            0.00,
            0.00,
        ),
        # Invalid trip - negative distance (should be filtered)
        (
            1,
            datetime(2024, 1, 15, 14, 0, 0),
            datetime(2024, 1, 15, 14, 15, 0),
            1,
            -1.0,  # Negative distance
            1,
            "N",
            1,
            2,
            1,
            10.00,
            0.00,
            0.50,
            2.00,
            0.00,
            0.30,
            12.80,
            0.00,
            0.00,
        ),
        # Invalid trip - dropoff before pickup (should be filtered)
        (
            1,
            datetime(2024, 1, 15, 16, 0, 0),
            datetime(2024, 1, 15, 15, 0, 0),  # Before pickup
            1,
            2.0,
            1,
            "N",
            1,
            2,
            1,
            10.00,
            0.00,
            0.50,
            2.00,
            0.00,
            0.30,
            12.80,
            0.00,
            0.00,
        ),
    ]


@pytest.fixture
def sample_trip_df(spark_session, sample_trip_data):
    """
    Create a sample trip data DataFrame for testing.
    """
    schema = StructType([
        StructField("VendorID", IntegerType(), True),
        StructField("tpep_pickup_datetime", TimestampType(), True),
        StructField("tpep_dropoff_datetime", TimestampType(), True),
        StructField("passenger_count", IntegerType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("RatecodeID", IntegerType(), True),
        StructField("store_and_fwd_flag", StringType(), True),
        StructField("PULocationID", IntegerType(), True),
        StructField("DOLocationID", IntegerType(), True),
        StructField("payment_type", IntegerType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("extra", DoubleType(), True),
        StructField("mta_tax", DoubleType(), True),
        StructField("tip_amount", DoubleType(), True),
        StructField("tolls_amount", DoubleType(), True),
        StructField("improvement_surcharge", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("Airport_fee", DoubleType(), True),
    ])
    
    return spark_session.createDataFrame(sample_trip_data, schema)


@pytest.fixture
def env_local(monkeypatch):
    """Set ENVIRONMENT to local."""
    monkeypatch.setenv("ENVIRONMENT", "local")


@pytest.fixture
def env_dev(monkeypatch):
    """Set ENVIRONMENT to dev with project ID."""
    monkeypatch.setenv("ENVIRONMENT", "dev")
    monkeypatch.setenv("GCP_PROJECT_ID", "test-project-123")


@pytest.fixture
def env_staging(monkeypatch):
    """Set ENVIRONMENT to staging with project ID."""
    monkeypatch.setenv("ENVIRONMENT", "staging")
    monkeypatch.setenv("GCP_PROJECT_ID", "test-project-123")


@pytest.fixture
def env_prod(monkeypatch):
    """Set ENVIRONMENT to prod with project ID."""
    monkeypatch.setenv("ENVIRONMENT", "prod")
    monkeypatch.setenv("GCP_PROJECT_ID", "test-project-123")
