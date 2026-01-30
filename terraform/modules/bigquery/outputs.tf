output "landing_dataset_id" {
  description = "ID of the landing dataset"
  value       = google_bigquery_dataset.landing.dataset_id
}

output "raw_dataset_id" {
  description = "ID of the raw dataset"
  value       = google_bigquery_dataset.raw.dataset_id
}

output "curated_dataset_id" {
  description = "ID of the curated dataset"
  value       = google_bigquery_dataset.curated.dataset_id
}

output "biglake_connection_id" {
  description = "ID of the BigLake connection"
  value       = google_bigquery_connection.biglake_connection.connection_id
}

output "biglake_connection_name" {
  description = "Full name of the BigLake connection"
  value       = google_bigquery_connection.biglake_connection.name
}

output "biglake_service_account_id" {
  description = "Service account ID for BigLake connection"
  value       = google_bigquery_connection.biglake_connection.cloud_resource[0].service_account_id
}

output "dataset_ids" {
  description = "Map of all dataset IDs"
  value = {
    landing = google_bigquery_dataset.landing.dataset_id
    raw     = google_bigquery_dataset.raw.dataset_id
    curated = google_bigquery_dataset.curated.dataset_id
  }
}
