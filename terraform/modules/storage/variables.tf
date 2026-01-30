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

variable "bucket_prefix" {
  description = "Prefix for bucket names"
  type        = string
  default     = "nyc-taxi"
}

variable "landing_retention_days" {
  description = "Number of days to retain objects in landing bucket"
  type        = number
  default     = 90
}

variable "enable_versioning" {
  description = "Enable versioning for raw and curated buckets"
  type        = bool
  default     = true
}

variable "labels" {
  description = "Labels to apply to all buckets"
  type        = map(string)
  default     = {}
}
