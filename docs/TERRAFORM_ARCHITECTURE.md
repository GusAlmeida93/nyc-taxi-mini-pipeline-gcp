# Terraform Infrastructure Architecture

This document provides detailed architecture diagrams for the NYC Taxi Data Pipeline GCP infrastructure.

## Table of Contents

1. [High-Level Architecture](#high-level-architecture)
2. [Network Topology](#network-topology)
3. [Data Flow](#data-flow)
4. [Module Dependencies](#module-dependencies)
5. [IAM Relationships](#iam-relationships)
6. [Environment Comparison](#environment-comparison)
7. [Resource Naming](#resource-naming)

---

## High-Level Architecture

The infrastructure deploys a complete data engineering platform on Google Cloud Platform:

```mermaid
flowchart TB
    subgraph internet [Internet]
        TLC[NYC TLC Data Source]
    end

    subgraph gcp [Google Cloud Platform]
        subgraph vpc [VPC Network: data-platform-vpc]
            subgraph private [Private Subnet: 10.0.0.0/20]
                Composer[Cloud Composer 3]
                DataProc[DataProc Ephemeral Clusters]
            end
            Router[Cloud Router]
            NAT[Cloud NAT]
        end

        subgraph storage [Cloud Storage]
            Landing[Landing Bucket]
            Raw[Raw Bucket]
            Curated[Curated Bucket]
            Staging[DataProc Staging]
            Temp[DataProc Temp]
        end

        subgraph analytics [BigQuery]
            BQ_Landing[landing dataset]
            BQ_Raw[raw dataset]
            BQ_Curated[curated dataset]
            BigLake[BigLake Connection]
        end

        subgraph iam [IAM]
            ComposerSA[composer-sa]
            DataProcSA[dataproc-sa]
            PipelineSA[data-pipeline-sa]
        end
    end

    TLC -->|HTTP| NAT
    NAT --> private
    Composer -->|submits jobs| DataProc
    DataProc -->|read/write| storage
    DataProc -->|query| BigLake
    BigLake --> analytics
    ComposerSA -->|runs| Composer
    DataProcSA -->|runs| DataProc
```

---

## Network Topology

### VPC and Subnet Configuration

```mermaid
flowchart TB
    subgraph vpc ["VPC: data-platform-vpc-{env}"]
        subgraph subnet ["Private Subnet: 10.0.0.0/20"]
            primary["Primary Range<br/>10.0.0.0/20<br/>4,096 IPs"]
            pods["Secondary: pods<br/>10.4.0.0/14<br/>262,144 IPs"]
            services["Secondary: services<br/>10.8.0.0/20<br/>4,096 IPs"]
        end
        
        subgraph routing [Routing]
            router["Cloud Router<br/>ASN 64514"]
            nat["Cloud NAT<br/>AUTO_ONLY"]
        end
        
        subgraph peering [Private Service Access]
            psa["Private Service Range<br/>/20 prefix"]
            svc_networking["Service Networking<br/>Connection"]
        end
    end
    
    subgraph external [External]
        internet[Internet]
        google_apis[Google APIs]
    end
    
    router --> nat
    nat -->|egress| internet
    subnet -->|Private Google Access| google_apis
    psa --> svc_networking
```

### Firewall Rules

```mermaid
flowchart LR
    subgraph rules [Firewall Rules]
        internal["allow-internal<br/>Priority: 1000"]
        iap["allow-iap-ssh<br/>Priority: 1000"]
        dataproc_fw["dataproc-internal<br/>Priority: 1000"]
        google_egress["allow-google-apis<br/>Priority: 1000<br/>EGRESS"]
    end
    
    subgraph sources [Sources]
        vpc_ranges["VPC Ranges<br/>10.0.0.0/20<br/>10.4.0.0/14<br/>10.8.0.0/20"]
        iap_range["IAP Range<br/>35.235.240.0/20"]
        dataproc_tag["Tag: dataproc"]
    end
    
    subgraph targets [Targets]
        all_instances[All Instances]
        ssh_tag["Tag: allow-ssh"]
        dataproc_target["Tag: dataproc"]
        restricted_apis["199.36.153.8/30<br/>restricted.googleapis.com"]
    end
    
    vpc_ranges --> internal --> all_instances
    iap_range --> iap --> ssh_tag
    dataproc_tag --> dataproc_fw --> dataproc_target
    all_instances --> google_egress --> restricted_apis
```

---

## Data Flow

### Pipeline Data Flow

```mermaid
flowchart LR
    subgraph sources [External Sources]
        tlc_trip["NYC TLC<br/>Trip Data"]
        tlc_zone["NYC TLC<br/>Zone Lookup"]
    end
    
    subgraph landing [Landing Zone]
        landing_trip["trip-data/<br/>*.parquet"]
        landing_zone["taxi-zone-lookup/<br/>*.csv"]
    end
    
    subgraph raw [Raw Zone - Iceberg]
        raw_trip["trip_data<br/>table"]
        raw_zone["taxi_zone_lookup<br/>table"]
    end
    
    subgraph curated [Curated Zone - Iceberg]
        fact["fact_trip"]
        dim_loc["dim_location"]
        dim_date["dim_date"]
        dim_time["dim_time"]
        dim_vendor["dim_vendor"]
        dim_rate["dim_rate_code"]
        dim_payment["dim_payment_type"]
    end
    
    subgraph bigquery [BigQuery via BigLake]
        bq_fact["fact_trip"]
        bq_dims["dimension tables"]
    end
    
    tlc_trip -->|"ingest_taxi_data"| landing_trip
    tlc_zone -->|"ingest_taxi_zone_lookup"| landing_zone
    landing_trip -->|"load_raw_trip_data"| raw_trip
    landing_zone -->|"load_raw_taxi_zone_lookup"| raw_zone
    raw_trip -->|"build_dimensional_model"| fact
    raw_trip --> dim_date
    raw_trip --> dim_time
    raw_trip --> dim_vendor
    raw_trip --> dim_rate
    raw_trip --> dim_payment
    raw_zone --> dim_loc
    fact -->|BigLake| bq_fact
    dim_loc -->|BigLake| bq_dims
```

### Job Orchestration

```mermaid
sequenceDiagram
    participant Composer as Cloud Composer
    participant DataProc as DataProc Cluster
    participant GCS as Cloud Storage
    participant BQ as BigQuery
    
    Composer->>DataProc: Create ephemeral cluster
    DataProc-->>Composer: Cluster ready
    
    Composer->>DataProc: Submit ingest job
    DataProc->>GCS: Write to Landing bucket
    DataProc-->>Composer: Job complete
    
    Composer->>DataProc: Submit load raw job
    DataProc->>GCS: Read from Landing
    DataProc->>GCS: Write Iceberg to Raw
    DataProc-->>Composer: Job complete
    
    Composer->>DataProc: Submit dimensional job
    DataProc->>GCS: Read from Raw
    DataProc->>GCS: Write Iceberg to Curated
    DataProc-->>Composer: Job complete
    
    Composer->>DataProc: Delete cluster
    
    Note over BQ,GCS: BigLake queries Iceberg tables directly
```

---

## Module Dependencies

### Terraform Module Graph

```mermaid
flowchart TD
    subgraph modules [Terraform Modules]
        networking["networking<br/>VPC, Subnet, NAT, Firewall"]
        iam["iam<br/>Service Accounts, Roles"]
        storage["storage<br/>GCS Buckets"]
        bigquery["bigquery<br/>Datasets, BigLake"]
        composer["composer<br/>Composer 3 Environment"]
        dataproc["dataproc<br/>Workflow Templates"]
    end
    
    subgraph apis [Required APIs]
        compute["compute.googleapis.com"]
        container["container.googleapis.com"]
        composer_api["composer.googleapis.com"]
        dataproc_api["dataproc.googleapis.com"]
        bq_api["bigquery.googleapis.com"]
        storage_api["storage.googleapis.com"]
    end
    
    apis --> networking
    apis --> iam
    apis --> storage
    
    networking --> composer
    networking --> dataproc
    iam --> composer
    iam --> dataproc
    iam --> storage
    iam --> bigquery
    storage --> bigquery
    storage --> dataproc
```

### Module Input/Output Flow

```mermaid
flowchart LR
    subgraph networking_out [networking outputs]
        vpc_id[vpc_id]
        subnet_id[subnet_id]
        pods_range[pods_range_name]
        services_range[services_range_name]
    end
    
    subgraph iam_out [iam outputs]
        composer_sa[composer_sa_email]
        dataproc_sa[dataproc_sa_email]
    end
    
    subgraph storage_out [storage outputs]
        bucket_names[bucket_names]
        staging_bucket[staging_bucket]
        temp_bucket[temp_bucket]
    end
    
    vpc_id --> composer_module[composer]
    vpc_id --> dataproc_module[dataproc]
    subnet_id --> composer_module
    subnet_id --> dataproc_module
    pods_range --> composer_module
    services_range --> composer_module
    
    composer_sa --> composer_module
    dataproc_sa --> dataproc_module
    
    bucket_names --> bigquery_module[bigquery]
    staging_bucket --> dataproc_module
    temp_bucket --> dataproc_module
```

---

## IAM Relationships

### Service Accounts and Roles

```mermaid
flowchart TB
    subgraph service_accounts [Service Accounts]
        composer_sa["composer-sa-{env}<br/>Cloud Composer"]
        dataproc_sa["dataproc-sa-{env}<br/>DataProc Clusters"]
        pipeline_sa["data-pipeline-sa-{env}<br/>Pipeline Operations"]
    end
    
    subgraph project_roles [Project-Level Roles]
        composer_worker["roles/composer.worker"]
        dataproc_worker["roles/dataproc.worker"]
        dataproc_editor["roles/dataproc.editor"]
        storage_admin["roles/storage.objectAdmin"]
        bq_user["roles/bigquery.user"]
        bq_editor["roles/bigquery.dataEditor"]
        bq_job["roles/bigquery.jobUser"]
        bq_conn["roles/bigquery.connectionAdmin"]
    end
    
    subgraph bucket_roles [Bucket-Level Roles]
        bucket_admin["roles/storage.objectAdmin<br/>on all buckets"]
    end
    
    composer_sa --> composer_worker
    composer_sa --> storage_admin
    composer_sa --> dataproc_editor
    composer_sa --> bq_user
    
    dataproc_sa --> dataproc_worker
    dataproc_sa --> storage_admin
    dataproc_sa --> bq_user
    dataproc_sa --> bq_editor
    dataproc_sa --> bq_job
    dataproc_sa --> bq_conn
    
    pipeline_sa --> storage_admin
    pipeline_sa --> bq_user
    pipeline_sa --> bq_job
    
    composer_sa --> bucket_admin
    dataproc_sa --> bucket_admin
```

### Service Account Impersonation

```mermaid
flowchart LR
    composer_sa["composer-sa"]
    dataproc_sa["dataproc-sa"]
    
    composer_sa -->|"iam.serviceAccountUser"| dataproc_sa
    
    note["Composer can submit jobs<br/>that run as DataProc SA"]
```

---

## Environment Comparison

### Resource Sizing by Environment

```mermaid
flowchart TB
    subgraph dev [Development]
        dev_composer["Composer<br/>SMALL<br/>1 scheduler<br/>1-3 workers"]
        dev_dataproc["DataProc<br/>1x n2-standard-2 master<br/>2x n2-standard-2 workers"]
    end
    
    subgraph staging [Staging]
        stg_composer["Composer<br/>MEDIUM<br/>1 scheduler<br/>2-6 workers"]
        stg_dataproc["DataProc<br/>1x n2-standard-4 master<br/>3x n2-standard-4 workers"]
    end
    
    subgraph prod [Production]
        prd_composer["Composer<br/>LARGE<br/>2 schedulers<br/>3-10 workers"]
        prd_dataproc["DataProc<br/>1x n2-standard-4 master<br/>5x n2-standard-8 workers<br/>+ 2 preemptible<br/>+ autoscaling"]
    end
```

### Configuration Comparison

| Component | Dev | Staging | Prod |
|-----------|-----|---------|------|
| **Composer Size** | SMALL | MEDIUM | LARGE |
| **Scheduler CPU/Memory** | 0.5 / 2GB | 1 / 4GB | 2 / 8GB |
| **Scheduler Count** | 1 | 1 | 2 |
| **Worker CPU/Memory** | 0.5 / 2GB | 1 / 4GB | 2 / 8GB |
| **Worker Min/Max** | 1 / 3 | 2 / 6 | 3 / 10 |
| **DataProc Master** | n2-standard-2 | n2-standard-4 | n2-standard-4 |
| **DataProc Workers** | 2x n2-standard-2 | 3x n2-standard-4 | 5x n2-standard-8 |
| **Preemptible Workers** | 0 | 0 | 2 |
| **Autoscaling** | Disabled | Disabled | Enabled (3-20) |
| **Landing Retention** | 90 days | 90 days | 180 days |

---

## Resource Naming

### Naming Convention

All resources follow a consistent naming pattern:

```
{resource-type}-{purpose}-{environment}-{project-id}
```

### Resource Names by Module

| Module | Resource Type | Name Pattern |
|--------|---------------|--------------|
| **networking** | VPC | `data-platform-vpc-{env}` |
| | Subnet | `data-platform-vpc-private-{env}` |
| | Router | `data-platform-vpc-router-{env}` |
| | NAT | `data-platform-vpc-nat-{env}` |
| **storage** | Landing Bucket | `nyc-taxi-landing-{env}-{project}` |
| | Raw Bucket | `nyc-taxi-raw-{env}-{project}` |
| | Curated Bucket | `nyc-taxi-curated-{env}-{project}` |
| | Staging Bucket | `nyc-taxi-dataproc-staging-{env}-{project}` |
| | Temp Bucket | `nyc-taxi-dataproc-temp-{env}-{project}` |
| **bigquery** | Landing Dataset | `nyc_taxi_landing_{env}` |
| | Raw Dataset | `nyc_taxi_raw_{env}` |
| | Curated Dataset | `nyc_taxi_curated_{env}` |
| | BigLake Connection | `biglake-{env}` |
| **composer** | Environment | `data-platform-composer-{env}` |
| | Bucket | `data-platform-composer-bucket-{env}-{project}` |
| **dataproc** | Workflow Template | `pyspark-workflow-{env}` |
| | Cluster (ephemeral) | `pyspark-cluster-{env}` |
| **iam** | Composer SA | `composer-sa-{env}` |
| | DataProc SA | `dataproc-sa-{env}` |
| | Pipeline SA | `data-pipeline-sa-{env}` |

---

## Deployment Order

When deploying from scratch, resources are created in this order:

```mermaid
flowchart TD
    A[Enable APIs] --> B[networking module]
    A --> C[iam module]
    A --> D[storage module]
    B --> E[composer module]
    B --> F[dataproc module]
    C --> E
    C --> F
    C --> D
    C --> G[bigquery module]
    D --> G
    D --> F
```

**Note**: The environment's `main.tf` handles these dependencies automatically through `depends_on` blocks.
