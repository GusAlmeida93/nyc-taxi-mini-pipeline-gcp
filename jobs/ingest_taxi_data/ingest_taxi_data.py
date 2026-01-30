"""
NYC Yellow Taxi Data Ingestion PySpark Job

This job downloads NYC yellow taxi trip data from the TLC public dataset
and saves the parquet files to local filesystem or Google Cloud Storage
based on the ENVIRONMENT variable.

Data Source: https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet

Environment Variables:
    ENVIRONMENT: One of 'local', 'dev', 'staging', 'prod' (default: 'local')
    GCP_PROJECT_ID: Required when ENVIRONMENT != 'local'
"""

import argparse
import logging
import os
import re
import sys
import tempfile
from datetime import datetime
from typing import List

import requests
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, LongType, DoubleType, StringType, TimestampType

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

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{date}.parquet"

YELLOW_TAXI_SCHEMA = StructType([
    StructField("VendorID", LongType(), True),
    StructField("tpep_pickup_datetime", TimestampType(), True),
    StructField("tpep_dropoff_datetime", TimestampType(), True),
    StructField("passenger_count", LongType(), True),
    StructField("trip_distance", DoubleType(), True),
    StructField("RatecodeID", LongType(), True),
    StructField("store_and_fwd_flag", StringType(), True),
    StructField("PULocationID", LongType(), True),
    StructField("DOLocationID", LongType(), True),
    StructField("payment_type", LongType(), True),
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


def validate_date_format(date_str: str) -> bool:
    """
    Validate that the date string matches YYYY-MM format.
    
    Args:
        date_str: Date string to validate
        
    Returns:
        True if valid, False otherwise
    """
    pattern = r'^\d{4}-(0[1-9]|1[0-2])$'
    return bool(re.match(pattern, date_str))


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
        response = requests.get(url, stream=True, timeout=300)
        response.raise_for_status()
        
        with open(output_path, 'wb') as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        
        file_size_mb = os.path.getsize(output_path) / (1024 * 1024)
        logger.info(f"Successfully downloaded: {output_path} ({file_size_mb:.2f} MB)")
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
        file_size_mb = blob.size / (1024 * 1024)
        logger.info(f"Successfully uploaded to GCS: {gcs_path} ({file_size_mb:.2f} MB)")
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


def download_parquet_file(url: str, output_path: str) -> bool:
    """
    Download a parquet file from a URL and save it locally or to GCS.
    
    Args:
        url: URL to download from
        output_path: Path to save the file (local path or gs:// path)
        
    Returns:
        True if download successful, False otherwise
    """
    if is_gcs_path(output_path):
        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as tmp_file:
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


def ingest_taxi_data(spark: SparkSession, dates: List[str], output_path: str) -> dict:
    """
    Download NYC taxi data for specified dates.
    
    Args:
        spark: SparkSession instance
        dates: List of dates in 'YYYY-MM' format (e.g., ['2024-01', '2024-02'])
        output_path: Path to store parquet files (local or GCS)
        
    Returns:
        Dictionary with 'success' and 'failed' lists of dates
    """
    ensure_output_directory(output_path)
    
    results = {'success': [], 'failed': []}
    
    for date in dates:
        if not validate_date_format(date):
            logger.error(f"Invalid date format: {date}. Expected YYYY-MM format.")
            results['failed'].append(date)
            continue
        
        url = BASE_URL.format(date=date)
        filename = f"yellow_tripdata_{date}.parquet"
        file_path = construct_file_path(output_path, filename)
        
        if download_parquet_file(url, file_path):
            try:
                df = spark.read.schema(YELLOW_TAXI_SCHEMA).parquet(file_path)

                actual_columns = set(df.columns)
                expected_columns = set([field.name for field in YELLOW_TAXI_SCHEMA.fields])
                
                missing_columns = expected_columns - actual_columns
                if missing_columns:
                    logger.warning(f"Missing columns in {filename}: {missing_columns}")
                
                extra_columns = actual_columns - expected_columns
                if extra_columns:
                    logger.info(f"Extra columns in {filename} (ignored): {extra_columns}")
                
                row_count = df.count()
                logger.info(f"Validated {filename}: {row_count:,} rows, {len(df.columns)} columns")
                logger.info(f"Schema validation passed for {filename}")
                results['success'].append(date)
                
            except Exception as e:
                logger.error(f"Failed to validate parquet file {filename}: {e}")
                remove_file(file_path)
                results['failed'].append(date)
        else:
            results['failed'].append(date)
    
    return results


def generate_date_range(start_date: str, end_date: str) -> List[str]:
    """
    Generate a list of dates in YYYY-MM format between start and end dates.
    
    Args:
        start_date: Start date in YYYY-MM format
        end_date: End date in YYYY-MM format
        
    Returns:
        List of dates in YYYY-MM format
    """
    dates = []
    start = datetime.strptime(start_date, "%Y-%m")
    end = datetime.strptime(end_date, "%Y-%m")
    
    current = start
    while current <= end:
        dates.append(current.strftime("%Y-%m"))
        if current.month == 12:
            current = current.replace(year=current.year + 1, month=1)
        else:
            current = current.replace(month=current.month + 1)
    
    return dates


def parse_args() -> argparse.Namespace:
    """Parse command line arguments."""
    storage_paths = get_storage_paths()
    default_output_path = storage_paths.landing_trip_data
    
    parser = argparse.ArgumentParser(
        description='Ingest NYC Yellow Taxi trip data from TLC public dataset'
    )
    
    parser.add_argument(
        '--dates',
        type=str,
        help='Comma-separated list of dates in YYYY-MM format (e.g., "2024-01,2024-02,2024-03")'
    )
    
    parser.add_argument(
        '--start-date',
        type=str,
        help='Start date for date range in YYYY-MM format'
    )
    
    parser.add_argument(
        '--end-date',
        type=str,
        help='End date for date range in YYYY-MM format'
    )
    
    parser.add_argument(
        '--output-path',
        type=str,
        default=default_output_path,
        help=f'Output directory path (default: {default_output_path})'
    )
    
    return parser.parse_args()


def create_spark_session() -> SparkSession:
    """
    Create a SparkSession configured for the current environment.
    
    Returns:
        Configured SparkSession
    """
    env = get_environment()
    builder = SparkSession.builder.appName("NYC Taxi Data Ingestion")
    
    if env != Environment.LOCAL:
        builder = configure_spark_for_gcs(builder)
    
    return builder.getOrCreate()


def main():
    """Main entry point for the ingestion job."""
    args = parse_args()
    
    env = get_environment()
    logger.info("=" * 50)
    logger.info("NYC Yellow Taxi Data Ingestion")
    logger.info("=" * 50)
    logger.info(f"Environment: {env.value}")
    logger.info(f"Output path: {args.output_path}")
    
    if args.dates:
        dates = [d.strip() for d in args.dates.split(',')]
    elif args.start_date and args.end_date:
        if not validate_date_format(args.start_date):
            logger.error(f"Invalid start date format: {args.start_date}")
            sys.exit(1)
        if not validate_date_format(args.end_date):
            logger.error(f"Invalid end date format: {args.end_date}")
            sys.exit(1)
        dates = generate_date_range(args.start_date, args.end_date)
    else:
        logger.error("Either --dates or both --start-date and --end-date must be provided")
        sys.exit(1)
    
    logger.info(f"Processing {len(dates)} date(s): {dates}")
    
    spark = create_spark_session()
    
    try:
        results = ingest_taxi_data(spark, dates, args.output_path)

        logger.info("=" * 50)
        logger.info("Ingestion Summary")
        logger.info("=" * 50)
        logger.info(f"Successfully processed: {len(results['success'])} files")
        logger.info(f"Failed: {len(results['failed'])} files")
        
        if results['failed']:
            logger.warning(f"Failed dates: {results['failed']}")
            sys.exit(1)
        
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
