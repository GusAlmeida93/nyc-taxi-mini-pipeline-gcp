output "composer_environment_name" {
  description = "Name of the Composer environment"
  value       = google_composer_environment.composer.name
}

output "composer_environment_id" {
  description = "ID of the Composer environment"
  value       = google_composer_environment.composer.id
}

output "airflow_uri" {
  description = "URI of the Airflow web interface"
  value       = google_composer_environment.composer.config[0].airflow_uri
}

output "dag_gcs_prefix" {
  description = "GCS prefix for DAGs folder"
  value       = google_composer_environment.composer.config[0].dag_gcs_prefix
}

output "gke_cluster" {
  description = "GKE cluster running the Composer environment"
  value       = google_composer_environment.composer.config[0].gke_cluster
}

output "composer_bucket_name" {
  description = "Name of the Composer GCS bucket"
  value       = google_storage_bucket.composer_bucket.name
}

output "composer_bucket_url" {
  description = "URL of the Composer GCS bucket"
  value       = google_storage_bucket.composer_bucket.url
}
