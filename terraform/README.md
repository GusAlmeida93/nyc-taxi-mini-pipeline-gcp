# NYC Taxi Data Pipeline - Terraform Infrastructure

This Terraform configuration deploys a complete data engineering platform on Google Cloud Platform for the NYC Taxi data pipeline.

## Architecture

```mermaid
flowchart TB
    subgraph vpc [VPC Network]
        subgraph private [Private Subnet]
            Composer[Cloud Composer 3<br/>Airflow]
            DataProc[DataProc<br/>Ephemeral Clusters]
        end
        NAT[Cloud NAT]
        Router[Cloud Router]
    end
    
    subgraph storage [GCS Storage Layer]
        Landing[Landing Bucket<br/>Parquet]
        Raw[Raw Bucket<br/>Iceberg]
        Curated[Curated Bucket<br/>Iceberg]
    end
    
    subgraph bq [BigQuery]
        BQ_Landing[landing dataset]
        BQ_Raw[raw dataset]
        BQ_Curated[curated dataset]
        BigLake[BigLake Connection]
    end
    
    External[NYC TLC Data] --> Landing
    Composer -->|orchestrates| DataProc
    DataProc --> storage
    DataProc --> BigLake
    BigLake --> BQ_Raw
    BigLake --> BQ_Curated
    Landing -.->|external tables| BQ_Landing
    private --> NAT
    Router --> NAT
```

For detailed architecture diagrams, see [TERRAFORM_ARCHITECTURE.md](../docs/TERRAFORM_ARCHITECTURE.md).

## Components

| Component | Description |
|-----------|-------------|
| **Networking** | VPC, private subnet, Cloud NAT, firewall rules |
| **Storage** | GCS buckets for Landing, Raw, Curated, and DataProc staging |
| **BigQuery** | Datasets with BigLake connection for Iceberg tables |
| **Cloud Composer 3** | Managed Airflow for workflow orchestration |
| **DataProc** | Ephemeral Spark clusters for PySpark jobs |
| **IAM** | Service accounts with least-privilege permissions |

## Prerequisites

1. **Google Cloud SDK** installed and configured
2. **Terraform** >= 1.5.0
3. **GCP Project** with billing enabled
4. **Required permissions**: Project Owner or equivalent IAM roles

## Quick Start

### 1. Create Terraform State Bucket

```bash
# Set your project ID
export PROJECT_ID="your-gcp-project-id"

# Create state bucket
gsutil mb -l us-east1 gs://${PROJECT_ID}-terraform-state
gsutil versioning set on gs://${PROJECT_ID}-terraform-state
```

### 2. Configure Environment

```bash
cd terraform/environments/dev

# Update terraform.tfvars with your project ID
sed -i '' "s/your-gcp-project-dev/${PROJECT_ID}/g" terraform.tfvars

# Uncomment and configure backend in main.tf
# Replace YOUR_PROJECT_ID with your actual project ID
```

### 3. Initialize and Deploy

```bash
# Initialize Terraform
terraform init

# Review the plan
terraform plan

# Apply the configuration
terraform apply
```

### 4. Verify Deployment

```bash
# Get outputs
terraform output

# Access Airflow UI
echo "Airflow UI: $(terraform output -raw airflow_uri)"
```

## Directory Structure

```
terraform/
├── modules/
│   ├── networking/      # VPC, subnet, NAT, firewall
│   ├── storage/         # GCS buckets
│   ├── bigquery/        # Datasets, BigLake connection
│   ├── composer/        # Cloud Composer 3
│   ├── dataproc/        # Workflow templates
│   └── iam/             # Service accounts, roles
├── environments/
│   ├── dev/             # Development environment
│   ├── staging/         # Staging environment
│   └── prod/            # Production environment
└── shared/
    ├── backend.tf       # Backend configuration template
    └── providers.tf     # Provider configuration template
```

## Environment Configurations

| Environment | Composer Size | DataProc Workers | Autoscaling |
|-------------|---------------|------------------|-------------|
| **Dev** | Small | 2x n2-standard-2 | Disabled |
| **Staging** | Medium | 3x n2-standard-4 | Disabled |
| **Prod** | Large | 5x n2-standard-8 + 2 preemptible | Enabled |

## Customization

### Modify Composer Configuration

Edit `terraform.tfvars` in your environment:

```hcl
composer_config = {
  environment_size  = "ENVIRONMENT_SIZE_MEDIUM"
  scheduler_cpu     = 1
  scheduler_memory  = 4
  worker_cpu        = 1
  worker_memory     = 4
  worker_min        = 2
  worker_max        = 6
}
```

### Modify DataProc Configuration

```hcl
dataproc_config = {
  master_machine_type = "n2-standard-4"
  worker_machine_type = "n2-standard-4"
  num_workers         = 4
  autoscaling_enabled = true
}
```

### Add Custom Labels

```hcl
labels = {
  project     = "nyc-taxi-pipeline"
  environment = "dev"
  team        = "data-engineering"
  cost_center = "your-cost-center"
}
```

## Deploying to Multiple Environments

### Using Workspaces (Alternative)

```bash
# Create workspace
terraform workspace new staging

# Switch workspace
terraform workspace select staging

# Apply with environment-specific vars
terraform apply -var-file=staging.tfvars
```

### Using Separate Directories (Recommended)

```bash
# Deploy dev
cd terraform/environments/dev
terraform init && terraform apply

# Deploy staging
cd terraform/environments/staging
terraform init && terraform apply

# Deploy prod
cd terraform/environments/prod
terraform init && terraform apply
```

## Outputs

After deployment, the following outputs are available:

| Output | Description |
|--------|-------------|
| `vpc_name` | Name of the VPC network |
| `landing_bucket` | GCS bucket for landing zone |
| `raw_bucket` | GCS bucket for raw Iceberg tables |
| `curated_bucket` | GCS bucket for curated Iceberg tables |
| `bigquery_datasets` | Map of BigQuery dataset IDs |
| `biglake_connection` | BigLake connection for Iceberg |
| `composer_environment` | Composer environment name |
| `airflow_uri` | URL to access Airflow web UI |
| `dag_bucket` | GCS path for uploading DAGs |
| `dataproc_workflow_template` | DataProc workflow template name |
| `service_accounts` | Map of service account emails |

## Uploading DAGs to Composer

```bash
# Get DAG bucket path
DAG_BUCKET=$(terraform output -raw dag_bucket)

# Upload DAGs
gsutil cp your_dag.py ${DAG_BUCKET}/
```

## Submitting DataProc Jobs

Use the workflow template or submit jobs directly:

```bash
# Using workflow template
gcloud dataproc workflow-templates instantiate pyspark-workflow-dev \
  --region=us-east1

# Direct job submission (ephemeral cluster)
gcloud dataproc jobs submit pyspark \
  --cluster=pyspark-cluster-dev \
  --region=us-east1 \
  gs://your-bucket/jobs/your_job.py
```

## Security Considerations

- All resources use private IPs where possible
- Cloud NAT provides internet access without public IPs
- IAM follows least-privilege principle
- Service accounts have scoped permissions
- VPC firewall restricts traffic

## Costs Estimate

| Component | Dev (Monthly) | Staging (Monthly) | Prod (Monthly) |
|-----------|---------------|-------------------|----------------|
| Composer | ~$400-600 | ~$600-900 | ~$1200-1800 |
| DataProc | Per-job | Per-job | Per-job + preemptible |
| GCS | ~$10-50 | ~$50-100 | ~$100-500 |
| BigQuery | Per-query | Per-query | Per-query |
| Networking | ~$50 | ~$50 | ~$100 |

*Estimates vary based on usage patterns*

## Cleanup

To destroy all resources:

```bash
# Destroy environment
cd terraform/environments/dev
terraform destroy

# Remove state bucket (optional)
gsutil rm -r gs://${PROJECT_ID}-terraform-state
```

## Troubleshooting

### Composer Creation Timeout

Composer can take 30-60 minutes to create. If it times out:

```bash
# Increase timeout
terraform apply -target=module.composer
```

### Private Service Connection Errors

Ensure the Service Networking API is enabled:

```bash
gcloud services enable servicenetworking.googleapis.com
```

### DataProc Job Failures

Check if the service account has proper permissions:

```bash
gcloud projects get-iam-policy ${PROJECT_ID} \
  --filter="bindings.members:dataproc-sa-dev" \
  --format="table(bindings.role)"
```

## Contributing

1. Create a feature branch
2. Make changes to modules
3. Test in dev environment
4. Submit PR for review

## License

MIT License - See LICENSE file for details
