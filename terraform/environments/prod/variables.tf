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
  default     = "prod"
}

variable "composer_config" {
  description = "Composer environment configuration"
  type = object({
    environment_size  = string
    scheduler_cpu     = number
    scheduler_memory  = number
    scheduler_count   = optional(number, 2)
    worker_cpu        = number
    worker_memory     = number
    worker_min        = number
    worker_max        = number
    web_server_cpu    = optional(number, 2)
    web_server_memory = optional(number, 4)
  })
  default = {
    environment_size  = "ENVIRONMENT_SIZE_LARGE"
    scheduler_cpu     = 2
    scheduler_memory  = 8
    scheduler_count   = 2
    worker_cpu        = 2
    worker_memory     = 8
    worker_min        = 3
    worker_max        = 10
    web_server_cpu    = 2
    web_server_memory = 4
  }
}

variable "dataproc_config" {
  description = "DataProc cluster configuration"
  type = object({
    master_machine_type     = string
    master_boot_disk_size   = optional(number, 200)
    worker_machine_type     = string
    worker_boot_disk_size   = optional(number, 200)
    num_workers             = number
    num_preemptible_workers = optional(number, 0)
    autoscaling_enabled     = optional(bool, true)
    autoscaling_min_workers = optional(number, 3)
    autoscaling_max_workers = optional(number, 20)
  })
  default = {
    master_machine_type     = "n2-standard-4"
    master_boot_disk_size   = 200
    worker_machine_type     = "n2-standard-8"
    worker_boot_disk_size   = 200
    num_workers             = 5
    num_preemptible_workers = 2
    autoscaling_enabled     = true
    autoscaling_min_workers = 3
    autoscaling_max_workers = 20
  }
}

variable "labels" {
  description = "Labels to apply to all resources"
  type        = map(string)
  default     = {}
}
