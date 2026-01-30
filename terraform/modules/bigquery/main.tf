# -----------------------------------------------------------------------------
# Local variables
# -----------------------------------------------------------------------------
locals {
  common_labels = merge(var.labels, {
    environment = var.environment
    managed_by  = "terraform"
  })
}

# -----------------------------------------------------------------------------
# Landing Dataset
# -----------------------------------------------------------------------------
resource "google_bigquery_dataset" "landing" {
  dataset_id    = "${var.dataset_prefix}_landing_${var.environment}"
  project       = var.project_id
  location      = var.region
  friendly_name = "Landing Dataset (${var.environment})"
  description   = "Raw ingested data from external sources"

  labels = merge(local.common_labels, {
    layer = "landing"
  })
}

# -----------------------------------------------------------------------------
# Raw Dataset
# -----------------------------------------------------------------------------
resource "google_bigquery_dataset" "raw" {
  dataset_id    = "${var.dataset_prefix}_raw_${var.environment}"
  project       = var.project_id
  location      = var.region
  friendly_name = "Raw Dataset (${var.environment})"
  description   = "Iceberg tables in raw layer"

  labels = merge(local.common_labels, {
    layer = "raw"
  })
}

# -----------------------------------------------------------------------------
# Curated Dataset
# -----------------------------------------------------------------------------
resource "google_bigquery_dataset" "curated" {
  dataset_id    = "${var.dataset_prefix}_curated_${var.environment}"
  project       = var.project_id
  location      = var.region
  friendly_name = "Curated Dataset (${var.environment})"
  description   = "Dimensional model tables"

  labels = merge(local.common_labels, {
    layer = "curated"
  })
}

# -----------------------------------------------------------------------------
# BigLake Connection for Iceberg tables
# -----------------------------------------------------------------------------
resource "google_bigquery_connection" "biglake_connection" {
  connection_id = "biglake-${var.environment}"
  project       = var.project_id
  location      = var.region
  friendly_name = "BigLake Connection (${var.environment})"
  description   = "Connection for BigLake Iceberg tables"

  cloud_resource {}
}

# -----------------------------------------------------------------------------
# Grant BigLake connection service account access to buckets
# -----------------------------------------------------------------------------
resource "google_storage_bucket_iam_member" "biglake_raw_access" {
  bucket = var.raw_bucket_name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_bigquery_connection.biglake_connection.cloud_resource[0].service_account_id}"
}

resource "google_storage_bucket_iam_member" "biglake_curated_access" {
  bucket = var.curated_bucket_name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_bigquery_connection.biglake_connection.cloud_resource[0].service_account_id}"
}

resource "google_storage_bucket_iam_member" "biglake_landing_access" {
  bucket = var.landing_bucket_name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_bigquery_connection.biglake_connection.cloud_resource[0].service_account_id}"
}

# -----------------------------------------------------------------------------
# Dataset IAM - Grant DataProc service account access
# -----------------------------------------------------------------------------
resource "google_bigquery_dataset_iam_member" "landing_dataproc_access" {
  dataset_id = google_bigquery_dataset.landing.dataset_id
  project    = var.project_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${var.dataproc_service_account_email}"
}

resource "google_bigquery_dataset_iam_member" "raw_dataproc_access" {
  dataset_id = google_bigquery_dataset.raw.dataset_id
  project    = var.project_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${var.dataproc_service_account_email}"
}

resource "google_bigquery_dataset_iam_member" "curated_dataproc_access" {
  dataset_id = google_bigquery_dataset.curated.dataset_id
  project    = var.project_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${var.dataproc_service_account_email}"
}
