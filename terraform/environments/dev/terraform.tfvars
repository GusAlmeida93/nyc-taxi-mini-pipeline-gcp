# -----------------------------------------------------------------------------
# Dev Environment Configuration
# -----------------------------------------------------------------------------
# Update project_id with your actual GCP project ID

project_id  = "your-gcp-project-dev"
region      = "us-east1"
environment = "dev"

# Composer Configuration (small for dev)
composer_config = {
  environment_size  = "ENVIRONMENT_SIZE_SMALL"
  scheduler_cpu     = 0.5
  scheduler_memory  = 2
  scheduler_count   = 1
  worker_cpu        = 0.5
  worker_memory     = 2
  worker_min        = 1
  worker_max        = 3
  web_server_cpu    = 0.5
  web_server_memory = 2
}

# DataProc Configuration (minimal for dev)
dataproc_config = {
  master_machine_type     = "n2-standard-2"
  master_boot_disk_size   = 100
  worker_machine_type     = "n2-standard-2"
  worker_boot_disk_size   = 100
  num_workers             = 2
  num_preemptible_workers = 0
  autoscaling_enabled     = false
  autoscaling_min_workers = 2
  autoscaling_max_workers = 5
}

# Labels
labels = {
  project     = "nyc-taxi-pipeline"
  environment = "dev"
  team        = "data-engineering"
}
