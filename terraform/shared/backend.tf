# -----------------------------------------------------------------------------
# Terraform Backend Configuration
# -----------------------------------------------------------------------------
# This file provides the backend configuration template.
# Each environment should include this and specify the prefix.
#
# Before using, create a GCS bucket for state:
#   gsutil mb -l us-east1 gs://YOUR_PROJECT_ID-terraform-state
#   gsutil versioning set on gs://YOUR_PROJECT_ID-terraform-state
#
# Usage in environment main.tf:
#   terraform {
#     backend "gcs" {
#       bucket = "YOUR_PROJECT_ID-terraform-state"
#       prefix = "nyc-taxi-pipeline/dev"  # or staging, prod
#     }
#   }
# -----------------------------------------------------------------------------
