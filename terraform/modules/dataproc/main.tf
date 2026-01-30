# -----------------------------------------------------------------------------
# Local variables
# -----------------------------------------------------------------------------
locals {
  common_labels = merge(var.labels, {
    environment = var.environment
    managed_by  = "terraform"
  })

  # Iceberg and BigLake Spark configuration
  spark_properties = {
    # Iceberg catalog configuration
    "spark.sql.catalog.iceberg"                                = "org.apache.iceberg.spark.SparkCatalog"
    "spark.sql.catalog.iceberg.type"                           = "hadoop"
    "spark.sql.catalog.iceberg.warehouse"                      = "gs://${var.raw_bucket}/iceberg"
    "spark.sql.extensions"                                     = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    
    # BigLake catalog for curated layer
    "spark.sql.catalog.curated"                                = "org.apache.iceberg.spark.SparkCatalog"
    "spark.sql.catalog.curated.type"                           = "hadoop"
    "spark.sql.catalog.curated.warehouse"                      = "gs://${var.curated_bucket}/iceberg"
    
    # Spark configuration
    "spark.sql.parquet.compression.codec"                      = "snappy"
    "spark.sql.shuffle.partitions"                             = "auto"
    "spark.dynamicAllocation.enabled"                          = "true"
    "spark.dynamicAllocation.minExecutors"                     = "1"
    "spark.dynamicAllocation.maxExecutors"                     = "10"
    
    # GCS connector configuration
    "spark.hadoop.google.cloud.auth.service.account.enable"    = "true"
  }
}

# -----------------------------------------------------------------------------
# DataProc Workflow Template for PySpark Jobs
# -----------------------------------------------------------------------------
resource "google_dataproc_workflow_template" "pyspark_workflow" {
  name     = "pyspark-workflow-${var.environment}"
  project  = var.project_id
  location = var.region
  labels   = local.common_labels

  placement {
    managed_cluster {
      cluster_name = "pyspark-cluster-${var.environment}"
      labels       = local.common_labels

      config {
        staging_bucket = var.staging_bucket
        temp_bucket    = var.temp_bucket

        gce_cluster_config {
          zone             = "${var.region}-b"
          network          = var.network_id
          subnetwork       = var.subnet_id
          service_account  = var.service_account_email
          internal_ip_only = true

          service_account_scopes = [
            "https://www.googleapis.com/auth/cloud-platform"
          ]

          tags = ["dataproc", "allow-ssh"]

          shielded_instance_config {
            enable_secure_boot          = true
            enable_vtpm                 = true
            enable_integrity_monitoring = true
          }
        }

        master_config {
          num_instances = 1
          machine_type  = var.dataproc_config.master_machine_type

          disk_config {
            boot_disk_type    = "pd-standard"
            boot_disk_size_gb = var.dataproc_config.master_boot_disk_size
          }
        }

        worker_config {
          num_instances = var.dataproc_config.num_workers
          machine_type  = var.dataproc_config.worker_machine_type

          disk_config {
            boot_disk_type    = "pd-standard"
            boot_disk_size_gb = var.dataproc_config.worker_boot_disk_size
          }
        }

        dynamic "secondary_worker_config" {
          for_each = var.dataproc_config.num_preemptible_workers > 0 ? [1] : []
          content {
            num_instances = var.dataproc_config.num_preemptible_workers
            machine_type  = var.dataproc_config.worker_machine_type

            disk_config {
              boot_disk_type    = "pd-standard"
              boot_disk_size_gb = var.dataproc_config.worker_boot_disk_size
            }
          }
        }

        software_config {
          image_version = var.image_version

          properties = local.spark_properties

          optional_components = [
            "DOCKER",
            "JUPYTER"
          ]
        }

        initialization_actions {
          executable_file   = "gs://goog-dataproc-initialization-actions-${var.region}/connectors/connectors.sh"
          execution_timeout = "600s"
        }

        endpoint_config {
          enable_http_port_access = true
        }
      }
    }
  }

  # Placeholder job - actual jobs are submitted via Composer
  jobs {
    step_id = "placeholder-job"

    pyspark_job {
      main_python_file_uri = "gs://${var.staging_bucket}/jobs/placeholder.py"

      properties = local.spark_properties

      jar_file_uris = [
        "gs://spark-lib/biglake/biglake-catalog-iceberg1.2.0-0.1.0-with-dependencies.jar"
      ]
    }
  }
}

# -----------------------------------------------------------------------------
# Autoscaling Policy (optional, for prod environments)
# -----------------------------------------------------------------------------
resource "google_dataproc_autoscaling_policy" "autoscaling" {
  count = var.dataproc_config.autoscaling_enabled ? 1 : 0

  policy_id = "dataproc-autoscaling-${var.environment}"
  project   = var.project_id
  location  = var.region

  worker_config {
    min_instances = var.dataproc_config.autoscaling_min_workers
    max_instances = var.dataproc_config.autoscaling_max_workers
    weight        = 1
  }

  basic_algorithm {
    cooldown_period = "120s"

    yarn_config {
      graceful_decommission_timeout = "60s"
      scale_up_factor               = 0.5
      scale_down_factor             = 0.5
      scale_up_min_worker_fraction  = 0.0
      scale_down_min_worker_fraction = 0.0
    }
  }
}

# -----------------------------------------------------------------------------
# DataProc Cluster Template (for direct cluster creation via Composer)
# -----------------------------------------------------------------------------
resource "google_dataproc_cluster_iam_member" "composer_can_create_clusters" {
  count = 0  # Disabled, using workflow templates instead

  project = var.project_id
  region  = var.region
  cluster = ""
  role    = "roles/dataproc.editor"
  member  = ""
}
