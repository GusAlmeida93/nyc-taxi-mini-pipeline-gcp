# -----------------------------------------------------------------------------
# Terraform Configuration
# -----------------------------------------------------------------------------
terraform {
  required_version = ">= 1.5.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 5.0"
    }
    google-beta = {
      source  = "hashicorp/google-beta"
      version = "~> 5.0"
    }
  }

  # GCS backend for remote state storage
  # The bucket and prefix are configured via -backend-config flags in CI/CD
  # to allow dynamic project ID injection
  backend "gcs" {
    # These values are overridden by -backend-config in GitHub Actions:
    # -backend-config="bucket=${PROJECT_ID}-terraform-state"
    # -backend-config="prefix=nyc-taxi-pipeline/prod"
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

provider "google-beta" {
  project = var.project_id
  region  = var.region
}

# -----------------------------------------------------------------------------
# Enable Required APIs
# -----------------------------------------------------------------------------
resource "google_project_service" "required_apis" {
  for_each = toset([
    "compute.googleapis.com",
    "container.googleapis.com",
    "composer.googleapis.com",
    "dataproc.googleapis.com",
    "bigquery.googleapis.com",
    "bigqueryconnection.googleapis.com",
    "storage.googleapis.com",
    "servicenetworking.googleapis.com",
    "iam.googleapis.com",
    "cloudresourcemanager.googleapis.com",
  ])

  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

# -----------------------------------------------------------------------------
# Networking Module
# -----------------------------------------------------------------------------
module "networking" {
  source = "../../modules/networking"

  project_id  = var.project_id
  region      = var.region
  environment = var.environment

  depends_on = [google_project_service.required_apis]
}

# -----------------------------------------------------------------------------
# IAM Module
# -----------------------------------------------------------------------------
module "iam" {
  source = "../../modules/iam"

  project_id   = var.project_id
  environment  = var.environment
  bucket_names = module.storage.all_bucket_names

  depends_on = [google_project_service.required_apis]
}

# -----------------------------------------------------------------------------
# Storage Module
# -----------------------------------------------------------------------------
module "storage" {
  source = "../../modules/storage"

  project_id             = var.project_id
  region                 = var.region
  environment            = var.environment
  labels                 = var.labels
  landing_retention_days = 180  # Longer retention for prod

  depends_on = [google_project_service.required_apis]
}

# -----------------------------------------------------------------------------
# BigQuery Module
# -----------------------------------------------------------------------------
module "bigquery" {
  source = "../../modules/bigquery"

  project_id   = var.project_id
  region       = var.region
  environment  = var.environment
  labels       = var.labels

  landing_bucket_name            = module.storage.landing_bucket_name
  raw_bucket_name                = module.storage.raw_bucket_name
  curated_bucket_name            = module.storage.curated_bucket_name
  dataproc_service_account_email = module.iam.dataproc_service_account_email

  depends_on = [module.storage, module.iam]
}

# -----------------------------------------------------------------------------
# Cloud Composer Module
# -----------------------------------------------------------------------------
module "composer" {
  source = "../../modules/composer"

  project_id            = var.project_id
  region                = var.region
  environment           = var.environment
  network_id            = module.networking.vpc_id
  subnet_id             = module.networking.subnet_id
  pods_range_name       = module.networking.pods_range_name
  services_range_name   = module.networking.services_range_name
  service_account_email = module.iam.composer_service_account_email
  composer_config       = var.composer_config
  labels                = var.labels

  env_variables = {
    ENVIRONMENT        = var.environment
    GCP_PROJECT_ID     = var.project_id
    GCP_REGION         = var.region
    LANDING_BUCKET     = module.storage.landing_bucket_name
    RAW_BUCKET         = module.storage.raw_bucket_name
    CURATED_BUCKET     = module.storage.curated_bucket_name
    BQ_DATASET_RAW     = module.bigquery.raw_dataset_id
    BQ_DATASET_CURATED = module.bigquery.curated_dataset_id
    DATAPROC_SERVICE_ACCOUNT = module.iam.dataproc_service_account_email
  }

  depends_on = [module.networking, module.iam, module.storage]
}

# -----------------------------------------------------------------------------
# DataProc Module
# -----------------------------------------------------------------------------
module "dataproc" {
  source = "../../modules/dataproc"

  project_id            = var.project_id
  region                = var.region
  environment           = var.environment
  network_id            = module.networking.vpc_id
  subnet_id             = module.networking.subnet_id
  service_account_email = module.iam.dataproc_service_account_email
  staging_bucket        = module.storage.dataproc_staging_bucket_name
  temp_bucket           = module.storage.dataproc_temp_bucket_name
  raw_bucket            = module.storage.raw_bucket_name
  curated_bucket        = module.storage.curated_bucket_name
  dataproc_config       = var.dataproc_config
  labels                = var.labels

  depends_on = [module.networking, module.iam, module.storage]
}
