output "landing_bucket_name" {
  description = "Name of the landing bucket"
  value       = google_storage_bucket.landing.name
}

output "landing_bucket_url" {
  description = "URL of the landing bucket"
  value       = google_storage_bucket.landing.url
}

output "raw_bucket_name" {
  description = "Name of the raw bucket"
  value       = google_storage_bucket.raw.name
}

output "raw_bucket_url" {
  description = "URL of the raw bucket"
  value       = google_storage_bucket.raw.url
}

output "curated_bucket_name" {
  description = "Name of the curated bucket"
  value       = google_storage_bucket.curated.name
}

output "curated_bucket_url" {
  description = "URL of the curated bucket"
  value       = google_storage_bucket.curated.url
}

output "dataproc_staging_bucket_name" {
  description = "Name of the DataProc staging bucket"
  value       = google_storage_bucket.dataproc_staging.name
}

output "dataproc_temp_bucket_name" {
  description = "Name of the DataProc temp bucket"
  value       = google_storage_bucket.dataproc_temp.name
}

output "all_bucket_names" {
  description = "List of all bucket names"
  value = [
    google_storage_bucket.landing.name,
    google_storage_bucket.raw.name,
    google_storage_bucket.curated.name,
    google_storage_bucket.dataproc_staging.name,
    google_storage_bucket.dataproc_temp.name
  ]
}
