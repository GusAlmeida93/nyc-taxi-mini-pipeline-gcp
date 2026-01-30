variable "project_id" {
  description = "GCP project ID"
  type        = string
}

variable "region" {
  description = "GCP region"
  type        = string
  default     = "us-east1"
}

variable "environment" {
  description = "Environment name"
  type        = string
  default     = "staging"
}

variable "composer_config" {
  description = "Composer environment configuration"
  type = object({
    environment_size  = string
    scheduler_cpu     = number
    scheduler_memory  = number
    scheduler_count   = optional(number, 1)
    worker_cpu        = number
    worker_memory     = number
    worker_min        = number
    worker_max        = number
    web_server_cpu    = optional(number, 0.5)
    web_server_memory = optional(number, 2)
  })
  default = {
    environment_size  = "ENVIRONMENT_SIZE_MEDIUM"
    scheduler_cpu     = 1
    scheduler_memory  = 4
    scheduler_count   = 1
    worker_cpu        = 1
    worker_memory     = 4
    worker_min        = 2
    worker_max        = 6
    web_server_cpu    = 1
    web_server_memory = 4
  }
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
    master_machine_type     = "n2-standard-4"
    master_boot_disk_size   = 100
    worker_machine_type     = "n2-standard-4"
    worker_boot_disk_size   = 100
    num_workers             = 3
    num_preemptible_workers = 0
    autoscaling_enabled     = false
    autoscaling_min_workers = 2
    autoscaling_max_workers = 10
  }
}

variable "labels" {
  description = "Labels to apply to all resources"
  type        = map(string)
  default     = {}
}
