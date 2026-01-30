variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "GCP region"
  type        = string
}

variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
}

variable "dataset_prefix" {
  description = "Prefix for dataset names"
  type        = string
  default     = "nyc_taxi"
}

variable "landing_bucket_name" {
  description = "Name of the landing GCS bucket"
  type        = string
}

variable "raw_bucket_name" {
  description = "Name of the raw GCS bucket"
  type        = string
}

variable "curated_bucket_name" {
  description = "Name of the curated GCS bucket"
  type        = string
}

variable "dataproc_service_account_email" {
  description = "Email of the DataProc service account for BigLake access"
  type        = string
}

variable "labels" {
  description = "Labels to apply to all datasets"
  type        = map(string)
  default     = {}
}
