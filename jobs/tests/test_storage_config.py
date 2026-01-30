"""
Unit tests for common/storage_config.py

Tests pure functions for storage path resolution and GCS path handling.
"""

import os
import sys
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.storage_config import (
    is_gcs_path,
    get_gcs_bucket_and_prefix,
    get_environment,
    get_storage_paths,
    validate_gcs_config,
    get_bigquery_dataset,
    get_bigquery_temp_bucket,
    Environment,
    StoragePaths,
)


class TestIsGcsPath:
    """Tests for is_gcs_path function."""
    
    def test_gcs_path_returns_true(self):
        """GCS paths starting with gs:// should return True."""
        assert is_gcs_path("gs://bucket-name/path/to/file") is True
        assert is_gcs_path("gs://my-bucket") is True
        assert is_gcs_path("gs://bucket/") is True
    
    def test_local_path_returns_false(self):
        """Local filesystem paths should return False."""
        assert is_gcs_path("/data/landing/trip-data") is False
        assert is_gcs_path("./relative/path") is False
        assert is_gcs_path("data/raw") is False
    
    def test_other_schemes_return_false(self):
        """Paths with other schemes should return False."""
        assert is_gcs_path("s3://bucket/path") is False
        assert is_gcs_path("hdfs://namenode/path") is False
        assert is_gcs_path("file:///local/path") is False


class TestGetGcsBucketAndPrefix:
    """Tests for get_gcs_bucket_and_prefix function."""
    
    def test_parse_bucket_only(self):
        """Parse GCS path with bucket only."""
        bucket, prefix = get_gcs_bucket_and_prefix("gs://my-bucket")
        assert bucket == "my-bucket"
        assert prefix == ""
    
    def test_parse_bucket_with_trailing_slash(self):
        """Parse GCS path with bucket and trailing slash."""
        bucket, prefix = get_gcs_bucket_and_prefix("gs://my-bucket/")
        assert bucket == "my-bucket"
        assert prefix == ""
    
    def test_parse_bucket_with_prefix(self):
        """Parse GCS path with bucket and prefix."""
        bucket, prefix = get_gcs_bucket_and_prefix("gs://my-bucket/path/to/data")
        assert bucket == "my-bucket"
        assert prefix == "path/to/data"
    
    def test_parse_bucket_with_single_level_prefix(self):
        """Parse GCS path with single-level prefix."""
        bucket, prefix = get_gcs_bucket_and_prefix("gs://my-bucket/folder")
        assert bucket == "my-bucket"
        assert prefix == "folder"
    
    def test_non_gcs_path_raises_error(self):
        """Non-GCS paths should raise ValueError."""
        with pytest.raises(ValueError, match="Not a GCS path"):
            get_gcs_bucket_and_prefix("/local/path")
        
        with pytest.raises(ValueError, match="Not a GCS path"):
            get_gcs_bucket_and_prefix("s3://bucket/path")


class TestGetEnvironment:
    """Tests for get_environment function."""
    
    def test_local_environment(self, monkeypatch):
        """ENVIRONMENT=local returns Environment.LOCAL."""
        monkeypatch.setenv("ENVIRONMENT", "local")
        assert get_environment() == Environment.LOCAL
    
    def test_dev_environment(self, monkeypatch):
        """ENVIRONMENT=dev returns Environment.DEV."""
        monkeypatch.setenv("ENVIRONMENT", "dev")
        assert get_environment() == Environment.DEV
    
    def test_staging_environment(self, monkeypatch):
        """ENVIRONMENT=staging returns Environment.STAGING."""
        monkeypatch.setenv("ENVIRONMENT", "staging")
        assert get_environment() == Environment.STAGING
    
    def test_prod_environment(self, monkeypatch):
        """ENVIRONMENT=prod returns Environment.PROD."""
        monkeypatch.setenv("ENVIRONMENT", "prod")
        assert get_environment() == Environment.PROD
    
    def test_case_insensitive(self, monkeypatch):
        """Environment values should be case-insensitive."""
        monkeypatch.setenv("ENVIRONMENT", "DEV")
        assert get_environment() == Environment.DEV
        
        monkeypatch.setenv("ENVIRONMENT", "Staging")
        assert get_environment() == Environment.STAGING
    
    def test_default_is_local(self, monkeypatch):
        """Default environment should be local when not set."""
        monkeypatch.delenv("ENVIRONMENT", raising=False)
        assert get_environment() == Environment.LOCAL
    
    def test_invalid_environment_raises_error(self, monkeypatch):
        """Invalid environment value should raise ValueError."""
        monkeypatch.setenv("ENVIRONMENT", "invalid")
        with pytest.raises(ValueError, match="Invalid ENVIRONMENT value"):
            get_environment()


class TestValidateGcsConfig:
    """Tests for validate_gcs_config function."""
    
    def test_valid_project_id(self, monkeypatch):
        """Valid GCP_PROJECT_ID is returned."""
        monkeypatch.setenv("GCP_PROJECT_ID", "my-project-123")
        assert validate_gcs_config() == "my-project-123"
    
    def test_missing_project_id_raises_error(self, monkeypatch):
        """Missing GCP_PROJECT_ID raises ValueError."""
        monkeypatch.delenv("GCP_PROJECT_ID", raising=False)
        with pytest.raises(ValueError, match="GCP_PROJECT_ID environment variable is required"):
            validate_gcs_config()
    
    def test_empty_project_id_raises_error(self, monkeypatch):
        """Empty GCP_PROJECT_ID raises ValueError."""
        monkeypatch.setenv("GCP_PROJECT_ID", "")
        with pytest.raises(ValueError, match="GCP_PROJECT_ID environment variable is required"):
            validate_gcs_config()
    
    def test_whitespace_project_id_raises_error(self, monkeypatch):
        """Whitespace-only GCP_PROJECT_ID raises ValueError."""
        monkeypatch.setenv("GCP_PROJECT_ID", "   ")
        with pytest.raises(ValueError, match="GCP_PROJECT_ID environment variable is required"):
            validate_gcs_config()


class TestGetStoragePaths:
    """Tests for get_storage_paths function."""
    
    def test_local_paths(self, env_local):
        """Local environment returns local filesystem paths."""
        paths = get_storage_paths()
        
        assert paths.landing_trip_data == "data/landing/trip-data"
        assert paths.landing_zone_lookup == "data/landing/taxi-zone-lookup"
        assert paths.raw_warehouse == "data/raw"
        assert paths.curated_warehouse == "data/dimensional"
    
    def test_dev_gcs_paths(self, env_dev):
        """Dev environment returns GCS paths with correct naming."""
        paths = get_storage_paths()
        
        assert paths.landing_trip_data == "gs://nyc-taxi-landing-dev-test-project-123/trip-data"
        assert paths.landing_zone_lookup == "gs://nyc-taxi-landing-dev-test-project-123/taxi-zone-lookup"
        assert paths.raw_warehouse == "gs://nyc-taxi-raw-dev-test-project-123"
        assert paths.curated_warehouse == "gs://nyc-taxi-curated-dev-test-project-123"
    
    def test_staging_gcs_paths(self, env_staging):
        """Staging environment returns GCS paths with correct naming."""
        paths = get_storage_paths()
        
        assert "staging" in paths.landing_trip_data
        assert "staging" in paths.raw_warehouse
        assert "staging" in paths.curated_warehouse
    
    def test_prod_gcs_paths(self, env_prod):
        """Prod environment returns GCS paths with correct naming."""
        paths = get_storage_paths()
        
        assert "prod" in paths.landing_trip_data
        assert "prod" in paths.raw_warehouse
        assert "prod" in paths.curated_warehouse
    
    def test_cloud_env_without_project_id_raises(self, monkeypatch):
        """Cloud environment without GCP_PROJECT_ID raises error."""
        monkeypatch.setenv("ENVIRONMENT", "dev")
        monkeypatch.delenv("GCP_PROJECT_ID", raising=False)
        
        with pytest.raises(ValueError, match="GCP_PROJECT_ID"):
            get_storage_paths()


class TestGetBigqueryDataset:
    """Tests for get_bigquery_dataset function."""
    
    def test_dev_dataset(self, env_dev):
        """Dev environment returns correct BigQuery dataset."""
        dataset = get_bigquery_dataset()
        assert dataset == "test-project-123.nyc_taxi_curated_dev"
    
    def test_staging_dataset(self, env_staging):
        """Staging environment returns correct BigQuery dataset."""
        dataset = get_bigquery_dataset()
        assert dataset == "test-project-123.nyc_taxi_curated_staging"
    
    def test_prod_dataset(self, env_prod):
        """Prod environment returns correct BigQuery dataset."""
        dataset = get_bigquery_dataset()
        assert dataset == "test-project-123.nyc_taxi_curated_prod"
    
    def test_local_raises_error(self, env_local):
        """Local environment raises ValueError for BigQuery."""
        with pytest.raises(ValueError, match="BigQuery is not available in local environment"):
            get_bigquery_dataset()


class TestGetBigqueryTempBucket:
    """Tests for get_bigquery_temp_bucket function."""
    
    def test_dev_bucket(self, env_dev):
        """Dev environment returns correct temp bucket."""
        bucket = get_bigquery_temp_bucket()
        assert bucket == "nyc-taxi-curated-dev-test-project-123"
    
    def test_staging_bucket(self, env_staging):
        """Staging environment returns correct temp bucket."""
        bucket = get_bigquery_temp_bucket()
        assert bucket == "nyc-taxi-curated-staging-test-project-123"
    
    def test_prod_bucket(self, env_prod):
        """Prod environment returns correct temp bucket."""
        bucket = get_bigquery_temp_bucket()
        assert bucket == "nyc-taxi-curated-prod-test-project-123"
    
    def test_local_raises_error(self, env_local):
        """Local environment raises ValueError for temp bucket."""
        with pytest.raises(ValueError, match="BigQuery temp bucket not available in local environment"):
            get_bigquery_temp_bucket()


class TestEnvironmentEnum:
    """Tests for Environment enum."""
    
    def test_all_environments_defined(self):
        """All expected environments are defined."""
        assert Environment.LOCAL.value == "local"
        assert Environment.DEV.value == "dev"
        assert Environment.STAGING.value == "staging"
        assert Environment.PROD.value == "prod"
    
    def test_environment_count(self):
        """Exactly 4 environments are defined."""
        assert len(Environment) == 4
