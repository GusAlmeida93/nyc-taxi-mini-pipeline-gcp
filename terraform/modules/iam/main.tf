# -----------------------------------------------------------------------------
# Composer Service Account
# -----------------------------------------------------------------------------
resource "google_service_account" "composer" {
  account_id   = "composer-sa-${var.environment}"
  project      = var.project_id
  display_name = "Cloud Composer Service Account (${var.environment})"
  description  = "Service account for Cloud Composer environment"
}

# Composer Worker role
resource "google_project_iam_member" "composer_worker" {
  project = var.project_id
  role    = "roles/composer.worker"
  member  = "serviceAccount:${google_service_account.composer.email}"
}

# Composer can manage GCS
resource "google_project_iam_member" "composer_storage_admin" {
  project = var.project_id
  role    = "roles/storage.objectAdmin"
  member  = "serviceAccount:${google_service_account.composer.email}"
}

# Composer can submit DataProc jobs
resource "google_project_iam_member" "composer_dataproc_editor" {
  project = var.project_id
  role    = "roles/dataproc.editor"
  member  = "serviceAccount:${google_service_account.composer.email}"
}

# Composer can use BigQuery
resource "google_project_iam_member" "composer_bigquery_user" {
  project = var.project_id
  role    = "roles/bigquery.user"
  member  = "serviceAccount:${google_service_account.composer.email}"
}

# Composer can act as DataProc service account
resource "google_service_account_iam_member" "composer_can_act_as_dataproc" {
  service_account_id = google_service_account.dataproc.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.composer.email}"
}

# -----------------------------------------------------------------------------
# DataProc Service Account
# -----------------------------------------------------------------------------
resource "google_service_account" "dataproc" {
  account_id   = "dataproc-sa-${var.environment}"
  project      = var.project_id
  display_name = "DataProc Service Account (${var.environment})"
  description  = "Service account for DataProc clusters"
}

# DataProc Worker role
resource "google_project_iam_member" "dataproc_worker" {
  project = var.project_id
  role    = "roles/dataproc.worker"
  member  = "serviceAccount:${google_service_account.dataproc.email}"
}

# DataProc can manage GCS
resource "google_project_iam_member" "dataproc_storage_admin" {
  project = var.project_id
  role    = "roles/storage.objectAdmin"
  member  = "serviceAccount:${google_service_account.dataproc.email}"
}

# DataProc can use BigQuery
resource "google_project_iam_member" "dataproc_bigquery_user" {
  project = var.project_id
  role    = "roles/bigquery.user"
  member  = "serviceAccount:${google_service_account.dataproc.email}"
}

# DataProc can edit BigQuery data
resource "google_project_iam_member" "dataproc_bigquery_data_editor" {
  project = var.project_id
  role    = "roles/bigquery.dataEditor"
  member  = "serviceAccount:${google_service_account.dataproc.email}"
}

# DataProc can create BigQuery jobs
resource "google_project_iam_member" "dataproc_bigquery_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.dataproc.email}"
}

# DataProc can use BigLake connections
resource "google_project_iam_member" "dataproc_biglake_admin" {
  project = var.project_id
  role    = "roles/bigquery.connectionAdmin"
  member  = "serviceAccount:${google_service_account.dataproc.email}"
}

# -----------------------------------------------------------------------------
# Data Pipeline Service Account (general purpose)
# -----------------------------------------------------------------------------
resource "google_service_account" "data_pipeline" {
  account_id   = "data-pipeline-sa-${var.environment}"
  project      = var.project_id
  display_name = "Data Pipeline Service Account (${var.environment})"
  description  = "Service account for general data pipeline operations"
}

# Data pipeline can manage GCS objects
resource "google_project_iam_member" "data_pipeline_storage_object_admin" {
  project = var.project_id
  role    = "roles/storage.objectAdmin"
  member  = "serviceAccount:${google_service_account.data_pipeline.email}"
}

# Data pipeline can use BigQuery
resource "google_project_iam_member" "data_pipeline_bigquery_user" {
  project = var.project_id
  role    = "roles/bigquery.user"
  member  = "serviceAccount:${google_service_account.data_pipeline.email}"
}

# Data pipeline can create BigQuery jobs
resource "google_project_iam_member" "data_pipeline_bigquery_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.data_pipeline.email}"
}

# -----------------------------------------------------------------------------
# Bucket-level IAM for DataProc service account
# -----------------------------------------------------------------------------
resource "google_storage_bucket_iam_member" "dataproc_bucket_access" {
  for_each = toset(var.bucket_names)

  bucket = each.value
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.dataproc.email}"
}

# -----------------------------------------------------------------------------
# Bucket-level IAM for Composer service account
# -----------------------------------------------------------------------------
resource "google_storage_bucket_iam_member" "composer_bucket_access" {
  for_each = toset(var.bucket_names)

  bucket = each.value
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.composer.email}"
}
