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

variable "network_id" {
  description = "VPC network ID"
  type        = string
}

variable "subnet_id" {
  description = "Subnet ID"
  type        = string
}

variable "service_account_email" {
  description = "Service account email for DataProc"
  type        = string
}

variable "staging_bucket" {
  description = "GCS bucket for DataProc staging"
  type        = string
}

variable "temp_bucket" {
  description = "GCS bucket for DataProc temp files"
  type        = string
}

variable "raw_bucket" {
  description = "GCS bucket for raw data layer"
  type        = string
}

variable "curated_bucket" {
  description = "GCS bucket for curated data layer"
  type        = string
}

variable "dataproc_config" {
  description = "DataProc cluster configuration"
  type = object({
    master_machine_type     = string
    master_boot_disk_size   = optional(number, 100)
    worker_machine_type     = string
    worker_boot_disk_size   = optional(number, 100)
    num_workers             = number
    num_preemptible_workers = optional(number, 0)
    autoscaling_enabled     = optional(bool, false)
    autoscaling_min_workers = optional(number, 2)
    autoscaling_max_workers = optional(number, 10)
  })
  default = {
    master_machine_type     = "n2-standard-2"
    master_boot_disk_size   = 100
    worker_machine_type     = "n2-standard-2"
    worker_boot_disk_size   = 100
    num_workers             = 2
    num_preemptible_workers = 0
    autoscaling_enabled     = false
    autoscaling_min_workers = 2
    autoscaling_max_workers = 10
  }
}

variable "image_version" {
  description = "DataProc image version"
  type        = string
  default     = "2.2-debian12"
}

variable "labels" {
  description = "Labels to apply to DataProc resources"
  type        = map(string)
  default     = {}
}
