variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
}

variable "bucket_names" {
  description = "List of bucket names to grant access to"
  type        = list(string)
  default     = []
}
