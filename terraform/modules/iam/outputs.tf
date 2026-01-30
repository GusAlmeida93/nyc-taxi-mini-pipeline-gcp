output "composer_service_account_email" {
  description = "Email of the Composer service account"
  value       = google_service_account.composer.email
}

output "composer_service_account_name" {
  description = "Full name of the Composer service account"
  value       = google_service_account.composer.name
}

output "dataproc_service_account_email" {
  description = "Email of the DataProc service account"
  value       = google_service_account.dataproc.email
}

output "dataproc_service_account_name" {
  description = "Full name of the DataProc service account"
  value       = google_service_account.dataproc.name
}

output "data_pipeline_service_account_email" {
  description = "Email of the data pipeline service account"
  value       = google_service_account.data_pipeline.email
}

output "data_pipeline_service_account_name" {
  description = "Full name of the data pipeline service account"
  value       = google_service_account.data_pipeline.name
}

output "service_accounts" {
  description = "Map of all service account emails"
  value = {
    composer      = google_service_account.composer.email
    dataproc      = google_service_account.dataproc.email
    data_pipeline = google_service_account.data_pipeline.email
  }
}
