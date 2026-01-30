# -----------------------------------------------------------------------------
# Local variables
# -----------------------------------------------------------------------------
locals {
  common_labels = merge(var.labels, {
    environment = var.environment
    managed_by  = "terraform"
  })
}

# -----------------------------------------------------------------------------
# Landing Bucket - Raw ingested files
# -----------------------------------------------------------------------------
resource "google_storage_bucket" "landing" {
  name          = "${var.bucket_prefix}-landing-${var.environment}-${var.project_id}"
  project       = var.project_id
  location      = var.region
  storage_class = "STANDARD"

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = false
  }

  lifecycle_rule {
    condition {
      age = var.landing_retention_days
    }
    action {
      type = "Delete"
    }
  }

  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  labels = merge(local.common_labels, {
    layer = "landing"
  })
}

# -----------------------------------------------------------------------------
# Raw Bucket - Iceberg tables (raw layer)
# -----------------------------------------------------------------------------
resource "google_storage_bucket" "raw" {
  name          = "${var.bucket_prefix}-raw-${var.environment}-${var.project_id}"
  project       = var.project_id
  location      = var.region
  storage_class = "STANDARD"

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = var.enable_versioning
  }

  # Keep noncurrent versions for 30 days
  lifecycle_rule {
    condition {
      num_newer_versions = 3
      with_state         = "ARCHIVED"
    }
    action {
      type = "Delete"
    }
  }

  lifecycle_rule {
    condition {
      days_since_noncurrent_time = 30
    }
    action {
      type = "Delete"
    }
  }

  labels = merge(local.common_labels, {
    layer = "raw"
  })
}

# -----------------------------------------------------------------------------
# Curated Bucket - Iceberg tables (dimensional model)
# -----------------------------------------------------------------------------
resource "google_storage_bucket" "curated" {
  name          = "${var.bucket_prefix}-curated-${var.environment}-${var.project_id}"
  project       = var.project_id
  location      = var.region
  storage_class = "STANDARD"

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = var.enable_versioning
  }

  # Keep noncurrent versions for 30 days
  lifecycle_rule {
    condition {
      num_newer_versions = 3
      with_state         = "ARCHIVED"
    }
    action {
      type = "Delete"
    }
  }

  lifecycle_rule {
    condition {
      days_since_noncurrent_time = 30
    }
    action {
      type = "Delete"
    }
  }

  labels = merge(local.common_labels, {
    layer = "curated"
  })
}

# -----------------------------------------------------------------------------
# Staging Bucket for DataProc jobs
# -----------------------------------------------------------------------------
resource "google_storage_bucket" "dataproc_staging" {
  name          = "${var.bucket_prefix}-dataproc-staging-${var.environment}-${var.project_id}"
  project       = var.project_id
  location      = var.region
  storage_class = "STANDARD"

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = false
  }

  # Clean up staging files after 7 days
  lifecycle_rule {
    condition {
      age = 7
    }
    action {
      type = "Delete"
    }
  }

  labels = merge(local.common_labels, {
    layer = "staging"
    purpose = "dataproc"
  })
}

# -----------------------------------------------------------------------------
# Temp Bucket for DataProc jobs
# -----------------------------------------------------------------------------
resource "google_storage_bucket" "dataproc_temp" {
  name          = "${var.bucket_prefix}-dataproc-temp-${var.environment}-${var.project_id}"
  project       = var.project_id
  location      = var.region
  storage_class = "STANDARD"

  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = false
  }

  # Clean up temp files after 3 days
  lifecycle_rule {
    condition {
      age = 3
    }
    action {
      type = "Delete"
    }
  }

  labels = merge(local.common_labels, {
    layer = "temp"
    purpose = "dataproc"
  })
}
