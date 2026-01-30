"""
NYC Taxi Zone Lookup Data Ingestion PySpark Job

This job downloads the NYC taxi zone lookup reference data from the TLC public
dataset and saves it to local filesystem or Google Cloud Storage based on
the ENVIRONMENT variable.

Data Source: https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv

Environment Variables:
    ENVIRONMENT: One of 'local', 'dev', 'staging', 'prod' (default: 'local')
    GCP_PROJECT_ID: Required when ENVIRONMENT != 'local'
"""

import logging
import os
import sys
import tempfile

import requests
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common.storage_config import (
    get_storage_paths,
    is_gcs_path,
    get_environment,
    get_gcs_bucket_and_prefix,
    Environment,
    configure_spark_for_gcs,
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

TAXI_ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"

TAXI_ZONE_SCHEMA = StructType([
    StructField("LocationID", IntegerType(), True),
    StructField("Borough", StringType(), True),
    StructField("Zone", StringType(), True),
    StructField("service_zone", StringType(), True),
])


def get_gcs_client():
    """
    Get a Google Cloud Storage client.
    
    Returns:
        google.cloud.storage.Client instance
    """
    from google.cloud import storage
    return storage.Client()


def download_to_local(url: str, output_path: str) -> bool:
    """
    Download a file from a URL and save it to local filesystem.
    
    Args:
        url: URL to download from
        output_path: Local path to save the file
        
    Returns:
        True if download successful, False otherwise
    """
    try:
        logger.info(f"Downloading from: {url}")
        response = requests.get(url, stream=True, timeout=60)
        response.raise_for_status()
        
        with open(output_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        
        file_size_kb = os.path.getsize(output_path) / 1024
        logger.info(f"Successfully downloaded: {output_path} ({file_size_kb:.2f} KB)")
        return True
        
    except requests.exceptions.HTTPError as e:
        if e.response.status_code == 404:
            logger.warning(f"Data not found for URL: {url}")
        else:
            logger.error(f"HTTP error downloading {url}: {e}")
        return False
    except requests.exceptions.RequestException as e:
        logger.error(f"Error downloading {url}: {e}")
        return False


def upload_to_gcs(local_path: str, gcs_path: str) -> bool:
    """
    Upload a local file to Google Cloud Storage.
    
    Args:
        local_path: Path to the local file
        gcs_path: Full GCS path (gs://bucket/path/to/file)
        
    Returns:
        True if upload successful, False otherwise
    """
    try:
        bucket_name, blob_path = get_gcs_bucket_and_prefix(gcs_path)
        
        client = get_gcs_client()
        bucket = client.bucket(bucket_name)
        blob = bucket.blob(blob_path)
        
        logger.info(f"Uploading to GCS: {gcs_path}")
        blob.upload_from_filename(local_path)
        
        blob.reload()
        file_size_kb = blob.size / 1024
        logger.info(f"Successfully uploaded to GCS: {gcs_path} ({file_size_kb:.2f} KB)")
        return True
        
    except Exception as e:
        logger.error(f"Error uploading to GCS {gcs_path}: {e}")
        return False


def delete_gcs_file(gcs_path: str) -> None:
    """
    Delete a file from Google Cloud Storage.
    
    Args:
        gcs_path: Full GCS path (gs://bucket/path/to/file)
    """
    try:
        bucket_name, blob_path = get_gcs_bucket_and_prefix(gcs_path)
        
        client = get_gcs_client()
        bucket = client.bucket(bucket_name)
        blob = bucket.blob(blob_path)
        
        if blob.exists():
            blob.delete()
            logger.info(f"Deleted GCS file: {gcs_path}")
    except Exception as e:
        logger.warning(f"Failed to delete GCS file {gcs_path}: {e}")


def download_csv_file(url: str, output_path: str) -> bool:
    """
    Download a CSV file from a URL and save it locally or to GCS.
    
    Args:
        url: URL to download from
        output_path: Path to save the file (local path or gs:// path)
        
    Returns:
        True if download successful, False otherwise
    """
    if is_gcs_path(output_path):
        with tempfile.NamedTemporaryFile(suffix='.csv', delete=False) as tmp_file:
            tmp_path = tmp_file.name
        
        try:
            if download_to_local(url, tmp_path):
                return upload_to_gcs(tmp_path, output_path)
            return False
        finally:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
    else:
        return download_to_local(url, output_path)


def ensure_output_directory(output_path: str) -> None:
    """
    Ensure the output directory exists.
    For local paths, creates the directory.
    For GCS paths, the bucket should already exist (created by Terraform).
    
    Args:
        output_path: Output directory path (local or GCS)
    """
    if is_gcs_path(output_path):
        bucket_name, _ = get_gcs_bucket_and_prefix(output_path)
        try:
            client = get_gcs_client()
            bucket = client.bucket(bucket_name)
            if not bucket.exists():
                raise ValueError(f"GCS bucket does not exist: {bucket_name}")
            logger.info(f"Verified GCS bucket exists: {bucket_name}")
        except Exception as e:
            logger.error(f"Cannot access GCS bucket {bucket_name}: {e}")
            raise
    else:
        os.makedirs(output_path, exist_ok=True)
        logger.info(f"Ensured local directory exists: {output_path}")


def construct_file_path(output_path: str, filename: str) -> str:
    """
    Construct the full file path from output directory and filename.
    
    Args:
        output_path: Base output path (local or GCS)
        filename: File name
        
    Returns:
        Full file path
    """
    if is_gcs_path(output_path):
        # For GCS, use forward slash
        return f"{output_path.rstrip('/')}/{filename}"
    else:
        return os.path.join(output_path, filename)


def remove_file(file_path: str) -> None:
    """
    Remove a file from local filesystem or GCS.
    
    Args:
        file_path: Path to the file (local or GCS)
    """
    if is_gcs_path(file_path):
        delete_gcs_file(file_path)
    elif os.path.exists(file_path):
        os.remove(file_path)


def create_spark_session() -> SparkSession:
    """
    Create a SparkSession configured for the current environment.
    
    Returns:
        Configured SparkSession
    """
    env = get_environment()
    builder = SparkSession.builder.appName("NYC Taxi Zone Lookup Ingestion")
    
    if env != Environment.LOCAL:
        builder = configure_spark_for_gcs(builder)
    
    return builder.getOrCreate()


def main():
    """Main entry point for the ingestion job."""
    storage_paths = get_storage_paths()
    output_path = os.environ.get('OUTPUT_PATH', storage_paths.landing_zone_lookup)
    
    env = get_environment()
    logger.info("=" * 50)
    logger.info("NYC Taxi Zone Lookup Ingestion")
    logger.info("=" * 50)
    logger.info(f"Environment: {env.value}")
    logger.info(f"Output path: {output_path}")
    
    ensure_output_directory(output_path)

    filename = "taxi_zone_lookup.csv"
    file_path = construct_file_path(output_path, filename)
    
    logger.info(f"Starting taxi zone lookup ingestion")
    logger.info(f"Full file path: {file_path}")
    
    spark = create_spark_session()
    
    try:
        if download_csv_file(TAXI_ZONE_LOOKUP_URL, file_path):
            try:
                df = spark.read.option("header", "true").schema(TAXI_ZONE_SCHEMA).csv(file_path)

                actual_columns = set(df.columns)
                expected_columns = set([field.name for field in TAXI_ZONE_SCHEMA.fields])
                
                missing_columns = expected_columns - actual_columns
                if missing_columns:
                    logger.warning(f"Missing columns in {filename}: {missing_columns}")
                
                extra_columns = actual_columns - expected_columns
                if extra_columns:
                    logger.info(f"Extra columns in {filename} (ignored): {extra_columns}")
                
                row_count = df.count()
                column_count = len(df.columns)
                logger.info(f"Validated {filename}: {row_count:,} rows, {column_count} columns")
                logger.info(f"Columns: {df.columns}")
                logger.info(f"Schema validation passed for {filename}")
                
                logger.info("=" * 50)
                logger.info("Ingestion Summary")
                logger.info("=" * 50)
                logger.info(f"Successfully downloaded and validated: {filename}")
                
            except Exception as e:
                logger.error(f"Failed to validate CSV file {filename}: {e}")
                remove_file(file_path)
                sys.exit(1)
        else:
            logger.error("Failed to download taxi zone lookup file")
            sys.exit(1)
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
