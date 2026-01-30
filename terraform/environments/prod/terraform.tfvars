# -----------------------------------------------------------------------------
# Production Environment Configuration
# -----------------------------------------------------------------------------
# Update project_id with your actual GCP project ID

project_id  = "your-gcp-project-prod"
region      = "us-east1"
environment = "prod"

# Composer Configuration (large for production)
composer_config = {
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

# DataProc Configuration (production with autoscaling)
dataproc_config = {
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

# Labels
labels = {
  project     = "nyc-taxi-pipeline"
  environment = "prod"
  team        = "data-engineering"
  cost_center = "data-platform"
}
