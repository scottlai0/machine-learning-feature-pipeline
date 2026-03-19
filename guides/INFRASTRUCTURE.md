# Infrastructure Guide

Complete guide to GCP infrastructure setup for the ML Feature Pipeline.

## Overview

This guide covers all GCP resources required for the ML feature pipeline, including recommended specifications, cost estimates, and configuration details.

## Required GCP Services

### 1. Vertex AI Feature Store

**Purpose**: Centralized feature storage with online and offline serving

**Specifications**:
- **Region**: `us-central1` (recommended for lowest latency)
- **Online Serving Nodes**: 1-3 nodes (start with 1, scale as needed)
- **Storage**: Automatically managed
- **Entity Types**: 2-5 (users, products, sessions, etc.)
- **Features per Entity**: 10-50 features

**Cost Estimate**:
- Online serving: ~$0.28/hour per node (~$200/month for 1 node)
- Storage: ~$0.30/GB/month
- Read requests: $0.35 per 1M requests

**Setup**:
```bash
# Automated setup
python scripts/setup_infrastructure.py

# Manual setup
gcloud ai feature-stores create ml-feature-store \
    --region=us-central1 \
    --online-store-fixed-node-count=1
```

### 2. BigQuery

**Purpose**: Data warehouse for raw data and computed features

**Datasets**:
- `feature_engineering_raw`: Raw operational data
- `feature_engineering`: Computed features
- `feature_monitoring`: Quality and drift metrics

**Specifications**:
- **Location**: `us-central1` (multi-region for production)
- **Partitioning**: By `feature_timestamp` (daily partitions)
- **Clustering**: By entity ID (e.g., `user_id`, `product_id`)
- **Table Expiration**: 90 days for raw data, 365 days for features

**Cost Estimate**:
- Storage: $0.02/GB/month (first 10 GB free)
- Queries: $5/TB processed
- Streaming inserts: $0.01 per 200 MB

**Recommended Table Schema**:
```sql
CREATE TABLE `project.feature_engineering.user_features` (
    user_id STRING NOT NULL,
    feature_timestamp TIMESTAMP NOT NULL,
    total_purchases_30d INT64,
    avg_order_value_30d FLOAT64,
    -- ... other features
    computed_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(feature_timestamp)
CLUSTER BY user_id;
```

### 3. Cloud Pub/Sub

**Purpose**: Message queue for streaming events

**Topics**:
- `feature-updates`: Real-time feature update events
- `feature-monitoring`: Monitoring alerts

**Subscriptions**:
- `feature-updates-sub`: Dataflow pipeline subscription

**Specifications**:
- **Message Retention**: 7 days
- **Acknowledgement Deadline**: 60 seconds
- **Max Delivery Attempts**: 5

**Cost Estimate**:
- Message ingestion: $40/TB
- Message delivery: $40/TB
- Storage: $0.27/GB/month

**Setup**:
```bash
# Create topic
gcloud pubsub topics create feature-updates

# Create subscription
gcloud pubsub subscriptions create feature-updates-sub \
    --topic=feature-updates \
    --ack-deadline=60
```

### 4. Cloud Dataflow

**Purpose**: Stream processing for real-time features

**Specifications**:
- **Worker Type**: `n1-standard-4` (4 vCPUs, 15 GB RAM)
- **Max Workers**: 10
- **Disk Size**: 100 GB per worker
- **Autoscaling**: Enabled (1-10 workers)

**Cost Estimate**:
- Compute: ~$0.20/hour per vCPU (~$576/month for 3 workers)
- Storage: ~$0.04/GB/month
- Streaming Engine: Additional 25% cost

**Setup**:
```bash
# Deploy streaming pipeline
python scripts/deploy_feature_pipeline.py --mode streaming
```

### 5. Cloud Scheduler

**Purpose**: Trigger batch feature computation jobs

**Jobs**:
- `daily-feature-computation`: Daily at 2 AM UTC
- `hourly-feature-monitoring`: Every hour

**Specifications**:
- **Schedule**: Cron format
- **Timezone**: UTC
- **Retry Config**: 3 attempts with exponential backoff

**Cost Estimate**:
- Free tier: 3 jobs/month
- Additional: $0.10/job/month

**Setup**:
```bash
# Create scheduler job
gcloud scheduler jobs create http daily-feature-computation \
    --location=us-central1 \
    --schedule="0 2 * * *" \
    --uri="https://us-central1-project.cloudfunctions.net/compute-features" \
    --http-method=POST
```

### 6. Cloud Storage

**Purpose**: Temporary storage for Dataflow and artifacts

**Buckets**:
- `ml-feature-pipeline-artifacts`: Pipeline artifacts
- `ml-feature-pipeline-temp`: Temporary Dataflow files

**Specifications**:
- **Storage Class**: Standard
- **Location**: `us-central1`
- **Lifecycle**: Delete temp files after 7 days

**Cost Estimate**:
- Storage: $0.02/GB/month
- Operations: $0.05 per 10,000 operations

**Setup**:
```bash
# Create bucket
gsutil mb -l us-central1 gs://ml-feature-pipeline-artifacts

# Set lifecycle policy
gsutil lifecycle set lifecycle.json gs://ml-feature-pipeline-temp
```

## Infrastructure as Code

### Terraform Configuration

```hcl
# main.tf
provider "google" {
  project = var.project_id
  region  = var.region
}

# Vertex AI Feature Store
resource "google_vertex_ai_featurestore" "ml_feature_store" {
  name   = "ml-feature-store"
  region = var.region
  
  online_serving_config {
    fixed_node_count = 1
  }
}

# BigQuery Dataset
resource "google_bigquery_dataset" "feature_engineering" {
  dataset_id = "feature_engineering"
  location   = var.region
}

# Pub/Sub Topic
resource "google_pubsub_topic" "feature_updates" {
  name = "feature-updates"
}

# Cloud Storage Bucket
resource "google_storage_bucket" "artifacts" {
  name     = "${var.project_id}-ml-feature-artifacts"
  location = var.region
}
```

## Service Accounts & Permissions

### Required Service Accounts

1. **Feature Pipeline Service Account**
   - Name: `feature-pipeline-sa@project.iam.gserviceaccount.com`
   - Roles:
     - `roles/aiplatform.user`
     - `roles/bigquery.dataEditor`
     - `roles/bigquery.jobUser`
     - `roles/pubsub.publisher`
     - `roles/pubsub.subscriber`
     - `roles/storage.objectAdmin`

2. **Dataflow Service Account**
   - Name: `dataflow-sa@project.iam.gserviceaccount.com`
   - Roles:
     - `roles/dataflow.worker`
     - `roles/bigquery.dataEditor`
     - `roles/pubsub.subscriber`
     - `roles/storage.objectAdmin`

### Setup Commands

```bash
# Create service account
gcloud iam service-accounts create feature-pipeline-sa \
    --display-name="Feature Pipeline Service Account"

# Grant roles
gcloud projects add-iam-policy-binding PROJECT_ID \
    --member="serviceAccount:feature-pipeline-sa@PROJECT_ID.iam.gserviceaccount.com" \
    --role="roles/aiplatform.user"

# Create and download key
gcloud iam service-accounts keys create key.json \
    --iam-account=feature-pipeline-sa@PROJECT_ID.iam.gserviceaccount.com
```

## Network Configuration

### VPC Setup (Optional for Production)

```bash
# Create VPC
gcloud compute networks create ml-feature-vpc \
    --subnet-mode=custom

# Create subnet
gcloud compute networks subnets create ml-feature-subnet \
    --network=ml-feature-vpc \
    --region=us-central1 \
    --range=10.0.0.0/24

# Create firewall rules
gcloud compute firewall-rules create allow-internal \
    --network=ml-feature-vpc \
    --allow=tcp,udp,icmp \
    --source-ranges=10.0.0.0/24
```

## Monitoring & Alerting

### Cloud Monitoring Setup

```bash
# Create alert policy for Feature Store latency
gcloud alpha monitoring policies create \
    --notification-channels=CHANNEL_ID \
    --display-name="Feature Store High Latency" \
    --condition-display-name="Latency > 100ms" \
    --condition-threshold-value=100 \
    --condition-threshold-duration=60s
```

### Recommended Metrics to Monitor

1. **Feature Store**:
   - Online serving latency (p50, p95, p99)
   - Read/write throughput
   - Error rate

2. **BigQuery**:
   - Query execution time
   - Bytes processed
   - Slot utilization

3. **Dataflow**:
   - System lag
   - Data freshness
   - Worker CPU/memory utilization

4. **Feature Quality**:
   - Feature completeness
   - Drift score
   - Validation failures

## Cost Optimization

### Recommendations

1. **Use Committed Use Discounts**:
   - 1-year commitment: 25% discount
   - 3-year commitment: 52% discount

2. **Optimize BigQuery**:
   - Partition tables by date
   - Cluster by frequently filtered columns
   - Use materialized views for common queries
   - Set table expiration policies

3. **Right-size Dataflow**:
   - Start with autoscaling (1-10 workers)
   - Monitor and adjust based on lag
   - Use preemptible workers for non-critical jobs

4. **Feature Store**:
   - Start with 1 online serving node
   - Scale up only if latency > 100ms
   - Use offline serving for training data

### Monthly Cost Estimate

| Service | Configuration | Monthly Cost |
|---------|--------------|--------------|
| Vertex AI Feature Store | 1 node, 10GB storage | $220 |
| BigQuery | 100GB storage, 1TB queries | $7 |
| Cloud Dataflow | 3 workers, 24/7 | $1,728 |
| Cloud Pub/Sub | 100GB/month | $8 |
| Cloud Storage | 50GB | $1 |
| Cloud Scheduler | 2 jobs | Free |
| **Total** | | **~$1,964/month** |

**Note**: Costs vary based on usage. Use [GCP Pricing Calculator](https://cloud.google.com/products/calculator) for accurate estimates.

## Disaster Recovery

### Backup Strategy

1. **BigQuery**:
   - Automatic 7-day time travel
   - Export critical tables to Cloud Storage weekly
   - Cross-region replication for production

2. **Feature Store**:
   - Export features to BigQuery daily
   - Maintain feature definitions in version control
   - Document feature computation logic

3. **Configuration**:
   - Store all configs in Git
   - Use Infrastructure as Code (Terraform)
   - Maintain runbooks for recovery

### Recovery Procedures

```bash
# Restore BigQuery table from snapshot
bq cp project:dataset.table@1234567890000 project:dataset.table_restored

# Rebuild Feature Store from BigQuery
python scripts/setup_infrastructure.py
python scripts/backfill_features.py --start-date 2026-01-01 --end-date 2026-03-19
```

## Security Best Practices

1. **Use VPC Service Controls** for data exfiltration protection
2. **Enable Cloud Audit Logs** for all services
3. **Rotate service account keys** every 90 days
4. **Use Secret Manager** for sensitive credentials
5. **Enable encryption at rest** (default in GCP)
6. **Implement least privilege** access control

## Scaling Considerations

### Horizontal Scaling

- **Feature Store**: Add online serving nodes (up to 10)
- **Dataflow**: Increase max workers (up to 100)
- **BigQuery**: Automatically scales

### Vertical Scaling

- **Dataflow Workers**: Upgrade to `n1-highmem-4` for memory-intensive jobs
- **Feature Store**: Use regional Feature Store for global access

## Next Steps

1. Review [QUICKSTART.md](QUICKSTART.md) for setup instructions
2. Configure monitoring and alerting
3. Set up CI/CD for automated deployments
4. Implement disaster recovery procedures
5. Optimize costs based on actual usage

---

**Questions?** See [Troubleshooting](QUICKSTART.md#-troubleshooting) or contact the data engineering team.
