"""
Storage Configuration Module

Provides environment-aware storage path resolution for PySpark jobs.
Supports local filesystem for development and GCS buckets for dev/staging/prod.

Environment Variables:
    ENVIRONMENT: One of 'local', 'dev', 'staging', 'prod' (default: 'local')
    GCP_PROJECT_ID: Required when ENVIRONMENT != 'local'
"""

import os
import logging
from enum import Enum
from dataclasses import dataclass
from typing import Optional

logger = logging.getLogger(__name__)


class Environment(Enum):
    """Supported deployment environments."""
    LOCAL = "local"
    DEV = "dev"
    STAGING = "staging"
    PROD = "prod"


@dataclass
class StoragePaths:
    """Container for all storage paths used by the pipeline."""
    landing_trip_data: str
    landing_zone_lookup: str
    raw_warehouse: str
    curated_warehouse: str
    
    def __post_init__(self):
        """Log the configured paths after initialization."""
        logger.info(f"Storage paths configured:")
        logger.info(f"  Landing (trip-data): {self.landing_trip_data}")
        logger.info(f"  Landing (zone-lookup): {self.landing_zone_lookup}")
        logger.info(f"  Raw warehouse: {self.raw_warehouse}")
        logger.info(f"  Curated warehouse: {self.curated_warehouse}")


BUCKET_PREFIX = "nyc-taxi"


def get_environment() -> Environment:
    """
    Get the current environment from the ENVIRONMENT variable.
    
    Returns:
        Environment enum value
        
    Raises:
        ValueError: If ENVIRONMENT is not a valid value
    """
    env_str = os.getenv("ENVIRONMENT", "local").lower()
    
    try:
        return Environment(env_str)
    except ValueError:
        valid_values = [e.value for e in Environment]
        raise ValueError(
            f"Invalid ENVIRONMENT value: '{env_str}'. "
            f"Must be one of: {valid_values}"
        )


def validate_gcs_config() -> str:
    """
    Validate that required GCS configuration is present.
    
    Returns:
        GCP project ID
        
    Raises:
        ValueError: If GCP_PROJECT_ID is not set
    """
    project_id = os.getenv("GCP_PROJECT_ID", "").strip()
    
    if not project_id:
        raise ValueError(
            "GCP_PROJECT_ID environment variable is required "
            "when ENVIRONMENT is not 'local'"
        )
    
    return project_id


def get_storage_paths() -> StoragePaths:
    """
    Get storage paths based on the current environment.
    
    For local environment:
        - Uses local filesystem paths (data/landing/*, data/raw, data/dimensional)
    
    For dev/staging/prod environments:
        - Uses GCS bucket paths following Terraform naming convention
        - Requires GCP_PROJECT_ID environment variable
    
    Returns:
        StoragePaths with all configured paths
        
    Raises:
        ValueError: If environment is invalid or GCP_PROJECT_ID is missing for cloud envs
    """
    env = get_environment()
    
    logger.info(f"Configuring storage for environment: {env.value}")
    
    if env == Environment.LOCAL:
        return StoragePaths(
            landing_trip_data="data/landing/trip-data",
            landing_zone_lookup="data/landing/taxi-zone-lookup",
            raw_warehouse="data/raw",
            curated_warehouse="data/dimensional"
        )
    
    project_id = validate_gcs_config()
    env_name = env.value
    
    return StoragePaths(
        landing_trip_data=f"gs://{BUCKET_PREFIX}-landing-{env_name}-{project_id}/trip-data",
        landing_zone_lookup=f"gs://{BUCKET_PREFIX}-landing-{env_name}-{project_id}/taxi-zone-lookup",
        raw_warehouse=f"gs://{BUCKET_PREFIX}-raw-{env_name}-{project_id}",
        curated_warehouse=f"gs://{BUCKET_PREFIX}-curated-{env_name}-{project_id}"
    )


def is_gcs_path(path: str) -> bool:
    """
    Check if a path is a Google Cloud Storage path.
    
    Args:
        path: Path to check
        
    Returns:
        True if path starts with 'gs://', False otherwise
    """
    return path.startswith("gs://")


def get_gcs_bucket_and_prefix(gcs_path: str) -> tuple[str, str]:
    """
    Parse a GCS path into bucket name and prefix.
    
    Args:
        gcs_path: Full GCS path (e.g., 'gs://bucket-name/prefix/path')
        
    Returns:
        Tuple of (bucket_name, prefix)
        
    Raises:
        ValueError: If path is not a valid GCS path
    """
    if not is_gcs_path(gcs_path):
        raise ValueError(f"Not a GCS path: {gcs_path}")
    
    path_without_scheme = gcs_path[5:]

    parts = path_without_scheme.split("/", 1)
    bucket_name = parts[0]
    prefix = parts[1] if len(parts) > 1 else ""
    
    return bucket_name, prefix


def configure_spark_for_gcs(spark_builder):
    """
    Configure a SparkSession builder with GCS connector settings.
    
    Args:
        spark_builder: SparkSession.builder instance
        
    Returns:
        Configured SparkSession.builder
    """
    return spark_builder \
        .config("spark.hadoop.fs.gs.impl", 
                "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem") \
        .config("spark.hadoop.fs.AbstractFileSystem.gs.impl",
                "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS") \
        .config("spark.hadoop.fs.gs.auth.service.account.enable", "true")


BIGQUERY_DATASET_PREFIX = "nyc_taxi"


def get_bigquery_dataset() -> str:
    """
    Get the fully-qualified BigQuery dataset ID for the curated layer.
    
    Returns:
        BigQuery dataset ID in format 'project_id.nyc_taxi_curated_{environment}'
        
    Raises:
        ValueError: If environment is LOCAL (BigQuery not available locally)
        ValueError: If GCP_PROJECT_ID is not set
    """
    env = get_environment()
    
    if env == Environment.LOCAL:
        raise ValueError(
            "BigQuery is not available in local environment. "
            "Use YugabyteDB for local development."
        )
    
    project_id = validate_gcs_config()
    dataset_id = f"{BIGQUERY_DATASET_PREFIX}_curated_{env.value}"
    
    logger.info(f"BigQuery dataset configured: {project_id}.{dataset_id}")
    return f"{project_id}.{dataset_id}"


def get_bigquery_temp_bucket() -> str:
    """
    Get the GCS bucket to use for BigQuery temporary staging.
    
    The curated bucket is used for staging BigQuery writes.
    
    Returns:
        GCS bucket name (without gs:// prefix)
        
    Raises:
        ValueError: If environment is LOCAL
        ValueError: If GCP_PROJECT_ID is not set
    """
    env = get_environment()
    
    if env == Environment.LOCAL:
        raise ValueError(
            "BigQuery temp bucket not available in local environment."
        )
    
    project_id = validate_gcs_config()
    bucket_name = f"{BUCKET_PREFIX}-curated-{env.value}-{project_id}"
    
    logger.info(f"BigQuery temp bucket configured: {bucket_name}")
    return bucket_name
