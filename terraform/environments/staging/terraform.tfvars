# -----------------------------------------------------------------------------
# Staging Environment Configuration
# -----------------------------------------------------------------------------
# Update project_id with your actual GCP project ID

project_id  = "your-gcp-project-staging"
region      = "us-east1"
environment = "staging"

# Composer Configuration (medium for staging)
composer_config = {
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

# DataProc Configuration (medium for staging)
dataproc_config = {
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

# Labels
labels = {
  project     = "nyc-taxi-pipeline"
  environment = "staging"
  team        = "data-engineering"
}
