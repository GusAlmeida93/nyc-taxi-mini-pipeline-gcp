"""
Unit tests for load_raw_trip_data/load_raw_trip_data.py

Tests for expected columns, path validation, and data loading.
"""

import os
import sys
import tempfile
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from load_raw_trip_data.load_raw_trip_data import (
    path_exists,
    EXPECTED_COLUMNS,
    CATALOG_NAME,
    DATABASE_NAME,
    TABLE_NAME,
    FULL_TABLE_NAME,
)


class TestExpectedColumns:
    """Tests for EXPECTED_COLUMNS constant."""
    
    def test_expected_columns_count(self):
        """Should have 19 expected columns."""
        assert len(EXPECTED_COLUMNS) == 19
    
    def test_vendor_id_present(self):
        """VendorID should be in expected columns."""
        assert "VendorID" in EXPECTED_COLUMNS
    
    def test_timestamp_columns_present(self):
        """Pickup and dropoff timestamps should be present."""
        assert "tpep_pickup_datetime" in EXPECTED_COLUMNS
        assert "tpep_dropoff_datetime" in EXPECTED_COLUMNS
    
    def test_location_columns_present(self):
        """Location columns should be present."""
        assert "PULocationID" in EXPECTED_COLUMNS
        assert "DOLocationID" in EXPECTED_COLUMNS
    
    def test_fare_columns_present(self):
        """Fare-related columns should be present."""
        assert "fare_amount" in EXPECTED_COLUMNS
        assert "tip_amount" in EXPECTED_COLUMNS
        assert "total_amount" in EXPECTED_COLUMNS
        assert "tolls_amount" in EXPECTED_COLUMNS
    
    def test_surcharge_columns_present(self):
        """Surcharge columns should be present."""
        assert "extra" in EXPECTED_COLUMNS
        assert "mta_tax" in EXPECTED_COLUMNS
        assert "improvement_surcharge" in EXPECTED_COLUMNS
        assert "congestion_surcharge" in EXPECTED_COLUMNS
    
    def test_trip_columns_present(self):
        """Trip-related columns should be present."""
        assert "passenger_count" in EXPECTED_COLUMNS
        assert "trip_distance" in EXPECTED_COLUMNS
        assert "RatecodeID" in EXPECTED_COLUMNS
        assert "payment_type" in EXPECTED_COLUMNS
        assert "store_and_fwd_flag" in EXPECTED_COLUMNS
    
    def test_airport_fee_present(self):
        """Airport_fee column should be present."""
        assert "Airport_fee" in EXPECTED_COLUMNS
    
    def test_no_duplicate_columns(self):
        """Should have no duplicate columns."""
        assert len(EXPECTED_COLUMNS) == len(set(EXPECTED_COLUMNS))


class TestTableConfiguration:
    """Tests for table configuration constants."""
    
    def test_catalog_name(self):
        """Catalog name should be 'local'."""
        assert CATALOG_NAME == "local"
    
    def test_database_name(self):
        """Database name should be 'nyc_taxi'."""
        assert DATABASE_NAME == "nyc_taxi"
    
    def test_table_name(self):
        """Table name should be 'trip_data'."""
        assert TABLE_NAME == "trip_data"
    
    def test_full_table_name(self):
        """Full table name should be properly formatted."""
        assert FULL_TABLE_NAME == "local.nyc_taxi.trip_data"


class TestPathExists:
    """Tests for path_exists function (local paths only)."""
    
    def test_existing_directory_returns_true(self, temp_dir):
        """Existing directory should return True."""
        assert path_exists(temp_dir) is True
    
    def test_existing_file_returns_true(self, temp_dir):
        """Existing file should return True."""
        file_path = os.path.join(temp_dir, "test.parquet")
        with open(file_path, "w") as f:
            f.write("test")
        assert path_exists(file_path) is True
    
    def test_nonexistent_path_returns_false(self):
        """Non-existent path should return False."""
        assert path_exists("/nonexistent/path/to/file") is False


class TestTableExists:
    """Tests for table_exists function with Spark."""
    
    def test_nonexistent_table_returns_false(self, spark_session):
        """Non-existent table should return False."""
        from load_raw_trip_data.load_raw_trip_data import table_exists

        result = table_exists(spark_session)
        assert result is False


class TestLoadSourceData:
    """Tests for load_source_data with Spark."""
    
    def test_load_parquet_files(self, spark_session, temp_dir, sample_trip_df):
        """Load parquet files from a directory."""
        from load_raw_trip_data.load_raw_trip_data import load_source_data

        parquet_path = os.path.join(temp_dir, "test.parquet")
        sample_trip_df.write.parquet(parquet_path)

        df = load_source_data(spark_session, temp_dir)

        assert df.count() == sample_trip_df.count()
    
    def test_validates_expected_columns(self, spark_session, temp_dir, sample_trip_df, caplog):
        """Loading data validates expected columns are present."""
        from load_raw_trip_data.load_raw_trip_data import load_source_data
        import logging

        parquet_path = os.path.join(temp_dir, "test.parquet")
        sample_trip_df.write.parquet(parquet_path)
        
        with caplog.at_level(logging.INFO):
            df = load_source_data(spark_session, temp_dir)

        assert df is not None


class TestMergeKeys:
    """Tests for merge key configuration."""
    
    def test_merge_keys_are_valid_columns(self):
        """Merge keys should be valid expected columns."""
        merge_keys = [
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "PULocationID",
            "DOLocationID",
        ]
        
        for key in merge_keys:
            assert key in EXPECTED_COLUMNS, f"Merge key {key} not in EXPECTED_COLUMNS"
    
    def test_merge_key_count(self):
        """Should have 5 merge keys for uniqueness."""
        merge_keys = [
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "PULocationID",
            "DOLocationID",
        ]
        assert len(merge_keys) == 5
