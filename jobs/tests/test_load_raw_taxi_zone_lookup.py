"""
Unit tests for load_raw_taxi_zone_lookup/load_raw_taxi_zone_lookup.py

Tests for path handling, schema validation, and data loading.
"""

import os
import sys
import tempfile
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pyspark.sql.types import IntegerType, StringType

from load_raw_taxi_zone_lookup.load_raw_taxi_zone_lookup import (
    construct_file_path,
    path_exists,
    file_exists,
    TAXI_ZONE_SCHEMA,
    CATALOG_NAME,
    DATABASE_NAME,
    TABLE_NAME,
    FULL_TABLE_NAME,
)


class TestConstructFilePath:
    """Tests for construct_file_path function."""
    
    def test_local_path_construction(self):
        """Local paths are joined using os.path.join."""
        result = construct_file_path("/data/landing", "taxi_zone_lookup.csv")
        expected = os.path.join("/data/landing", "taxi_zone_lookup.csv")
        assert result == expected
    
    def test_local_path_with_trailing_slash(self):
        """Local paths with trailing slash work correctly."""
        result = construct_file_path("/data/landing/", "taxi_zone_lookup.csv")
        assert result.endswith("taxi_zone_lookup.csv")
    
    def test_gcs_path_construction(self):
        """GCS paths are joined with / separator."""
        result = construct_file_path("gs://bucket/landing", "taxi_zone_lookup.csv")
        assert result == "gs://bucket/landing/taxi_zone_lookup.csv"
    
    def test_gcs_path_with_trailing_slash(self):
        """GCS paths with trailing slash don't double the separator."""
        result = construct_file_path("gs://bucket/landing/", "taxi_zone_lookup.csv")
        assert result == "gs://bucket/landing/taxi_zone_lookup.csv"
        assert "//" not in result.replace("gs://", "")
    
    def test_relative_local_path(self):
        """Relative local paths work correctly."""
        result = construct_file_path("data/landing", "file.csv")
        expected = os.path.join("data/landing", "file.csv")
        assert result == expected


class TestTaxiZoneSchema:
    """Tests for TAXI_ZONE_SCHEMA definition."""
    
    def test_schema_has_four_fields(self):
        """Schema should have exactly 4 fields."""
        assert len(TAXI_ZONE_SCHEMA.fields) == 4
    
    def test_location_id_field(self):
        """LocationID field should be IntegerType."""
        field = TAXI_ZONE_SCHEMA["LocationID"]
        assert field.dataType == IntegerType()
        assert field.name == "LocationID"
    
    def test_borough_field(self):
        """Borough field should be StringType."""
        field = TAXI_ZONE_SCHEMA["Borough"]
        assert field.dataType == StringType()
        assert field.name == "Borough"
    
    def test_zone_field(self):
        """Zone field should be StringType."""
        field = TAXI_ZONE_SCHEMA["Zone"]
        assert field.dataType == StringType()
        assert field.name == "Zone"
    
    def test_service_zone_field(self):
        """service_zone field should be StringType."""
        field = TAXI_ZONE_SCHEMA["service_zone"]
        assert field.dataType == StringType()
        assert field.name == "service_zone"
    
    def test_field_names(self):
        """Schema should have the expected field names."""
        field_names = [f.name for f in TAXI_ZONE_SCHEMA.fields]
        expected = ["LocationID", "Borough", "Zone", "service_zone"]
        assert field_names == expected


class TestTableConfiguration:
    """Tests for table configuration constants."""
    
    def test_catalog_name(self):
        """Catalog name should be 'local'."""
        assert CATALOG_NAME == "local"
    
    def test_database_name(self):
        """Database name should be 'nyc_taxi'."""
        assert DATABASE_NAME == "nyc_taxi"
    
    def test_table_name(self):
        """Table name should be 'taxi_zone_lookup'."""
        assert TABLE_NAME == "taxi_zone_lookup"
    
    def test_full_table_name(self):
        """Full table name should be properly formatted."""
        assert FULL_TABLE_NAME == "local.nyc_taxi.taxi_zone_lookup"


class TestPathExists:
    """Tests for path_exists function (local paths only)."""
    
    def test_existing_directory_returns_true(self, temp_dir):
        """Existing directory should return True."""
        assert path_exists(temp_dir) is True
    
    def test_existing_file_returns_true(self, temp_dir):
        """Existing file should return True."""
        file_path = os.path.join(temp_dir, "test.txt")
        with open(file_path, "w") as f:
            f.write("test")
        assert path_exists(file_path) is True
    
    def test_nonexistent_path_returns_false(self):
        """Non-existent path should return False."""
        assert path_exists("/nonexistent/path/to/file") is False
    
    def test_relative_path(self, temp_dir):
        """Relative paths should work correctly."""
        original_cwd = os.getcwd()
        try:
            os.chdir(temp_dir)
            os.makedirs("subdir", exist_ok=True)
            assert path_exists("subdir") is True
            assert path_exists("nonexistent") is False
        finally:
            os.chdir(original_cwd)


class TestFileExists:
    """Tests for file_exists function (local paths only)."""
    
    def test_existing_file_returns_true(self, temp_dir):
        """Existing file should return True."""
        file_path = os.path.join(temp_dir, "test.txt")
        with open(file_path, "w") as f:
            f.write("test")
        assert file_exists(file_path) is True
    
    def test_nonexistent_file_returns_false(self, temp_dir):
        """Non-existent file should return False."""
        file_path = os.path.join(temp_dir, "nonexistent.txt")
        assert file_exists(file_path) is False
    
    def test_directory_returns_true_for_local(self, temp_dir):
        """Directory should return True for local paths (os.path.exists)."""
        assert file_exists(temp_dir) is True


class TestLoadSourceData:
    """Tests for load_source_data function with Spark."""
    
    def test_load_valid_csv(self, spark_session, temp_dir):
        """Load a valid CSV file with correct schema."""
        from load_raw_taxi_zone_lookup.load_raw_taxi_zone_lookup import load_source_data
        
        csv_path = os.path.join(temp_dir, "taxi_zone_lookup.csv")
        with open(csv_path, "w") as f:
            f.write("LocationID,Borough,Zone,service_zone\n")
            f.write("1,Manhattan,Central Park,Yellow Zone\n")
            f.write("2,Brooklyn,Downtown,Boro Zone\n")

        df = load_source_data(spark_session, temp_dir)

        assert df.count() == 2
        assert df.columns == ["LocationID", "Borough", "Zone", "service_zone"]
        
        assert df.schema["LocationID"].dataType == IntegerType()
        assert df.schema["Borough"].dataType == StringType()
    
    def test_load_csv_enforces_schema(self, spark_session, temp_dir):
        """CSV loading enforces the expected schema."""
        from load_raw_taxi_zone_lookup.load_raw_taxi_zone_lookup import load_source_data
        
        csv_path = os.path.join(temp_dir, "taxi_zone_lookup.csv")
        with open(csv_path, "w") as f:
            f.write("LocationID,Borough,Zone,service_zone\n")
            f.write("not_an_int,Manhattan,Central Park,Yellow Zone\n")
        
        df = load_source_data(spark_session, temp_dir)

        row = df.collect()[0]
        assert row["LocationID"] is None


class TestTableExists:
    """Tests for table_exists function with Spark."""
    
    def test_nonexistent_table_returns_false(self, spark_session):
        """Non-existent table should return False."""
        from load_raw_taxi_zone_lookup.load_raw_taxi_zone_lookup import table_exists

        result = table_exists(spark_session)
        assert result is False
