output "workflow_template_id" {
  description = "ID of the DataProc workflow template"
  value       = google_dataproc_workflow_template.pyspark_workflow.id
}

output "workflow_template_name" {
  description = "Name of the DataProc workflow template"
  value       = google_dataproc_workflow_template.pyspark_workflow.name
}

output "autoscaling_policy_id" {
  description = "ID of the autoscaling policy (if enabled)"
  value       = var.dataproc_config.autoscaling_enabled ? google_dataproc_autoscaling_policy.autoscaling[0].id : null
}

output "spark_properties" {
  description = "Spark properties for Iceberg and BigLake"
  value       = local.spark_properties
}

output "cluster_config" {
  description = "DataProc cluster configuration summary"
  value = {
    master_machine_type = var.dataproc_config.master_machine_type
    worker_machine_type = var.dataproc_config.worker_machine_type
    num_workers         = var.dataproc_config.num_workers
    image_version       = var.image_version
  }
}
