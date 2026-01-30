# -----------------------------------------------------------------------------
# Local variables
# -----------------------------------------------------------------------------
locals {
  common_labels = merge(var.labels, {
    environment = var.environment
    managed_by  = "terraform"
  })

  default_env_variables = {
    ENVIRONMENT = var.environment
  }

  env_variables = merge(local.default_env_variables, var.env_variables)
}

# -----------------------------------------------------------------------------
# Cloud Composer 3 Environment
# -----------------------------------------------------------------------------
resource "google_composer_environment" "composer" {
  name    = "${var.name}-${var.environment}"
  project = var.project_id
  region  = var.region
  labels  = local.common_labels

  config {
    software_config {
      image_version = "composer-3-airflow-2"

      pypi_packages = var.pypi_packages

      env_variables = local.env_variables

      airflow_config_overrides = {
        core-dags_are_paused_at_creation = "True"
        core-max_active_runs_per_dag     = "1"
        webserver-dag_default_view       = "graph"
      }
    }

    workloads_config {
      scheduler {
        cpu        = var.composer_config.scheduler_cpu
        memory_gb  = var.composer_config.scheduler_memory
        storage_gb = 1
        count      = var.composer_config.scheduler_count
      }

      web_server {
        cpu        = var.composer_config.web_server_cpu
        memory_gb  = var.composer_config.web_server_memory
        storage_gb = 1
      }

      worker {
        cpu        = var.composer_config.worker_cpu
        memory_gb  = var.composer_config.worker_memory
        storage_gb = 1
        min_count  = var.composer_config.worker_min
        max_count  = var.composer_config.worker_max
      }
    }

    environment_size = var.composer_config.environment_size

    node_config {
      network         = var.network_id
      subnetwork      = var.subnet_id
      service_account = var.service_account_email

      ip_allocation_policy {
        cluster_secondary_range_name  = var.pods_range_name
        services_secondary_range_name = var.services_range_name
      }
    }

    private_environment_config {
      enable_private_endpoint              = false
      cloud_sql_ipv4_cidr_block            = "10.20.0.0/24"
      master_ipv4_cidr_block               = "10.21.0.0/28"
      cloud_composer_network_ipv4_cidr_block = "10.22.0.0/24"
    }

    resilience_mode = "STANDARD_RESILIENCE"

    recovery_config {
      scheduled_snapshots_config {
        enabled                    = true
        time_zone                  = "UTC"
        snapshot_creation_schedule = "0 4 * * *"
        snapshot_location          = var.region
      }
    }

    maintenance_window {
      start_time = "2025-01-01T04:00:00Z"
      end_time   = "2025-01-01T08:00:00Z"
      recurrence = "FREQ=WEEKLY;BYDAY=SU"
    }
  }

  storage_config {
    bucket = google_storage_bucket.composer_bucket.name
  }

  timeouts {
    create = "90m"
    update = "90m"
    delete = "30m"
  }
}

# -----------------------------------------------------------------------------
# Composer GCS Bucket (for DAGs and plugins)
# -----------------------------------------------------------------------------
resource "google_storage_bucket" "composer_bucket" {
  name          = "${var.name}-bucket-${var.environment}-${var.project_id}"
  project       = var.project_id
  location      = var.region
  storage_class = "STANDARD"

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = true
  }

  labels = merge(local.common_labels, {
    purpose = "composer"
  })
}

# -----------------------------------------------------------------------------
# Grant Composer service account access to the bucket
# -----------------------------------------------------------------------------
resource "google_storage_bucket_iam_member" "composer_bucket_access" {
  bucket = google_storage_bucket.composer_bucket.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${var.service_account_email}"
}
