# -----------------------------------------------------------------------------
# Networking Outputs
# -----------------------------------------------------------------------------
output "vpc_name" {
  description = "Name of the VPC"
  value       = module.networking.vpc_name
}

output "subnet_name" {
  description = "Name of the private subnet"
  value       = module.networking.subnet_name
}

# -----------------------------------------------------------------------------
# Storage Outputs
# -----------------------------------------------------------------------------
output "landing_bucket" {
  description = "Name of the landing bucket"
  value       = module.storage.landing_bucket_name
}

output "raw_bucket" {
  description = "Name of the raw bucket"
  value       = module.storage.raw_bucket_name
}

output "curated_bucket" {
  description = "Name of the curated bucket"
  value       = module.storage.curated_bucket_name
}

# -----------------------------------------------------------------------------
# BigQuery Outputs
# -----------------------------------------------------------------------------
output "bigquery_datasets" {
  description = "BigQuery dataset IDs"
  value       = module.bigquery.dataset_ids
}

output "biglake_connection" {
  description = "BigLake connection name"
  value       = module.bigquery.biglake_connection_name
}

# -----------------------------------------------------------------------------
# Composer Outputs
# -----------------------------------------------------------------------------
output "composer_environment" {
  description = "Composer environment name"
  value       = module.composer.composer_environment_name
}

output "airflow_uri" {
  description = "Airflow web UI URI"
  value       = module.composer.airflow_uri
}

output "dag_bucket" {
  description = "GCS bucket for DAGs"
  value       = module.composer.dag_gcs_prefix
}

# -----------------------------------------------------------------------------
# DataProc Outputs
# -----------------------------------------------------------------------------
output "dataproc_workflow_template" {
  description = "DataProc workflow template name"
  value       = module.dataproc.workflow_template_name
}

output "dataproc_autoscaling_policy" {
  description = "DataProc autoscaling policy ID (prod only)"
  value       = module.dataproc.autoscaling_policy_id
}

# -----------------------------------------------------------------------------
# IAM Outputs
# -----------------------------------------------------------------------------
output "service_accounts" {
  description = "Service account emails"
  value       = module.iam.service_accounts
}
