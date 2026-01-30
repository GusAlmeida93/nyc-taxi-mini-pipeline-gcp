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

variable "name" {
  description = "Name of the Composer environment"
  type        = string
  default     = "data-platform-composer"
}

variable "network_id" {
  description = "VPC network ID"
  type        = string
}

variable "subnet_id" {
  description = "Subnet ID"
  type        = string
}

variable "pods_range_name" {
  description = "Name of the secondary range for pods"
  type        = string
}

variable "services_range_name" {
  description = "Name of the secondary range for services"
  type        = string
}

variable "service_account_email" {
  description = "Service account email for Composer"
  type        = string
}

variable "composer_config" {
  description = "Composer environment configuration"
  type = object({
    environment_size = string
    scheduler_cpu    = number
    scheduler_memory = number
    scheduler_count  = optional(number, 1)
    worker_cpu       = number
    worker_memory    = number
    worker_min       = number
    worker_max       = number
    web_server_cpu   = optional(number, 0.5)
    web_server_memory = optional(number, 2)
  })
  default = {
    environment_size = "ENVIRONMENT_SIZE_SMALL"
    scheduler_cpu    = 0.5
    scheduler_memory = 2
    scheduler_count  = 1
    worker_cpu       = 0.5
    worker_memory    = 2
    worker_min       = 1
    worker_max       = 3
    web_server_cpu   = 0.5
    web_server_memory = 2
  }
}

variable "pypi_packages" {
  description = "Additional PyPI packages to install"
  type        = map(string)
  default = {
    "apache-airflow-providers-google" = ""
    "apache-airflow-providers-http"   = ""
  }
}

variable "env_variables" {
  description = "Environment variables for Airflow"
  type        = map(string)
  default     = {}
}

variable "labels" {
  description = "Labels to apply to the Composer environment"
  type        = map(string)
  default     = {}
}
