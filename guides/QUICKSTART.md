# Quick Start Guide

Get your ML Feature Pipeline running end-to-end in 30-40 minutes!

## 🎯 What You'll Build

By the end of this guide, you'll have:
- ✅ A fully functional ML feature pipeline
- ✅ Batch features computed daily
- ✅ Real-time features streaming to Feature Store
- ✅ Features stored in Vertex AI Feature Store
- ✅ Feature serving for ML training and inference
- ✅ Feature monitoring and drift detection

## 📋 Prerequisites

Before starting, ensure you have:
- **Python 3.12+** installed
- **Google Cloud Platform account** with billing enabled
- **Source data** in BigQuery tables (or use sample data)
- **`gcloud` CLI** installed and configured
- **Basic knowledge** of Python, SQL, and GCP

## 🚀 Complete End-to-End Setup (30-40 minutes)

### Phase 1: Local Setup (5 minutes)

**Location: Your Local Machine**

```bash
# 1. Navigate to project directory
cd machine-learning-feature-pipeline

# 2. Create and activate virtual environment
python -m venv venv

# On Windows:
venv\Scripts\activate

# On macOS/Linux:
source venv/bin/activate

# 3. Install all dependencies
pip install -r requirements.txt

# 4. Copy environment template
cp .env.example .env
```

**Expected output:**
```
Successfully installed google-cloud-aiplatform google-cloud-bigquery apache-beam pandas numpy scipy pyyaml python-dotenv...
```

---

### Phase 2: Configure Credentials (5 minutes)

**Location: Your Local Machine**

Edit `.env` file with your credentials:

```bash
# Required: GCP Configuration
GCP_PROJECT_ID=your-actual-project-id
GCP_REGION=us-central1

# Required: BigQuery
BQ_DATASET=feature_engineering
BQ_SOURCE_TABLE=operational_data

# Required: Vertex AI Feature Store
FEATURE_STORE_ID=ml-feature-store
ENTITY_TYPE_USERS=users
ENTITY_TYPE_PRODUCTS=products

# Feature Pipeline
BATCH_SCHEDULE=0 2 * * *  # Daily at 2 AM
```

Also edit [`config/config.yaml`](../config/config.yaml):

```yaml
gcp:
  project_id: "your-actual-project-id"  # ← Change this
  region: "us-central1"
```

---

### Phase 3: GCP Authentication (2 minutes)

**Location: Your Local Machine**

```bash
# 1. Login to GCP
gcloud auth login

# 2. Set your project
gcloud config set project YOUR_PROJECT_ID

# 3. Set application default credentials
gcloud auth application-default login

# 4. Verify authentication
gcloud config list
```

**Expected output:**
```
[core]
account = your-email@example.com
project = your-project-id
```

---

### Phase 4: Create GCP Infrastructure (8 minutes)

**Location: Your Local Machine**

```bash
# Enable required APIs
gcloud services enable aiplatform.googleapis.com
gcloud services enable bigquery.googleapis.com
gcloud services enable dataflow.googleapis.com
gcloud services enable pubsub.googleapis.com

# Run automated infrastructure setup
python scripts/setup_infrastructure.py
```

This creates:
- ✅ **Vertex AI Feature Store**: `ml-feature-store`
- ✅ **Entity types**: `users`, `products`
- ✅ **BigQuery datasets**: `feature_engineering`, `feature_monitoring`
- ✅ **BigQuery tables** for features
- ✅ **Pub/Sub topic** for streaming features

**Expected output:**
```
INFO - Creating Vertex AI Feature Store: ml-feature-store
INFO - ✅ Created Feature Store: ml-feature-store
INFO - Creating entity type: users
INFO - ✅ Created entity type: users
INFO - Creating entity type: products
INFO - ✅ Created entity type: products
INFO - ✅ Created dataset: feature_engineering
INFO - ✅ Created table: user_features
INFO - ✅ Created table: product_features
INFO - ✅ Infrastructure setup completed successfully!
```

---

### Phase 5: Test Locally (5 minutes)

**Location: Your Local Machine**

```bash
# Compute sample features locally
python examples/simple_feature_computation.py
```

**Expected output:**
```
INFO - Computing user features...
INFO - ✅ Computed features for 3 users
INFO - Features computed: ['user_id', 'user_age', 'user_tenure_days', 'total_purchases_30d', ...]
INFO - Saving features to BigQuery...
INFO - ✅ Features saved successfully
```

**Note:** If you see errors about missing source data, you'll need to create sample data first. See [Troubleshooting](#-troubleshooting) section.

---

### Phase 6: Deploy Feature Pipeline (5 minutes)

**Location: Your Local Machine**

```bash
# Deploy batch feature pipeline
python scripts/deploy_feature_pipeline.py \
    --mode batch \
    --schedule "0 2 * * *"
```

**Expected output:**
```
INFO - Deploying batch feature pipeline...
INFO - ✅ Created Cloud Scheduler job: daily-feature-computation
INFO - ✅ Batch pipeline deployed successfully
```

---

### Phase 7: Test Feature Store Integration (3 minutes)

**Location: Your Local Machine**

```bash
# Write features to Feature Store
python examples/feature_serving_example.py --mode write
```

**Expected output:**
```
INFO - Writing features to Feature Store...
INFO - ✅ Successfully wrote features to Feature Store
```

```bash
# Read features from Feature Store
python examples/feature_serving_example.py --mode read
```

**Expected output:**
```
INFO - Reading features from Feature Store...
INFO - ✅ Retrieved features:
INFO -   total_purchases_30d: 5
INFO -   avg_order_value_30d: 50.1
INFO -   purchase_frequency_score: 75.0
```

---

### Phase 8: Verify in BigQuery & Vertex AI (3 minutes)

**Location: GCP Console → BigQuery**

1. Go to [BigQuery Console](https://console.cloud.google.com/bigquery)
2. Navigate to dataset: `feature_engineering`
3. Run these queries:

```sql
-- Check computed features
SELECT 
    user_id,
    feature_timestamp,
    total_purchases_30d,
    avg_order_value_30d,
    days_since_last_purchase
FROM `your-project.feature_engineering.user_features`
ORDER BY feature_timestamp DESC
LIMIT 10;

-- Verify feature freshness
SELECT 
    MAX(feature_timestamp) as latest_features,
    COUNT(DISTINCT user_id) as users_with_features
FROM `your-project.feature_engineering.user_features`;
```

**Expected results:**
- You should see feature records with recent timestamps
- Multiple users with computed features

**Location: GCP Console → Vertex AI**

1. Go to [Vertex AI Console](https://console.cloud.google.com/vertex-ai/feature-store)
2. Click on `ml-feature-store`
3. View entity types: `users`, `products`
4. Check that features are listed and populated

---

### Phase 9: Setup Scheduling (5 minutes) - OPTIONAL

**Location: Your Local Machine**

Choose ONE scheduling option:

#### Option A: Cloud Scheduler (Quick & Simple) ✅ Recommended

```bash
# Already created in Phase 6!
# Verify scheduler job
gcloud scheduler jobs describe daily-feature-computation \
    --location=us-central1

# Test run manually
gcloud scheduler jobs run daily-feature-computation \
    --location=us-central1
```

**Expected output:**
```
name: projects/your-project/locations/us-central1/jobs/daily-feature-computation
schedule: 0 2 * * *
state: ENABLED
```

#### Option B: Cloud Composer/Airflow (Advanced)

```bash
# Create Composer environment (takes 15-20 minutes)
gcloud composer environments create ml-feature-pipeline-composer \
    --location=us-central1 \
    --python-version=3

# Upload DAGs
DAGS_BUCKET=$(gcloud composer environments describe ml-feature-pipeline-composer \
    --location=us-central1 \
    --format="get(config.dagGcsPrefix)")

gsutil cp dags/*.py $DAGS_BUCKET/
```

---

## 🎉 You're Done!

Your ML feature pipeline is now:
- ✅ **Computing batch features daily** via Cloud Scheduler
- ✅ **Streaming real-time features** via Pub/Sub + Dataflow
- ✅ **Storing features** in Vertex AI Feature Store
- ✅ **Serving features** for ML training and inference
- ✅ **Monitoring feature quality** and drift

---

## 📊 Monitor Your Pipeline

### Check Feature Freshness

**Location: GCP Console → BigQuery**

```sql
-- In BigQuery
SELECT 
    feature_name,
    MAX(feature_timestamp) as latest_update,
    TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(feature_timestamp), HOUR) as hours_since_update
FROM `your-project.feature_engineering.user_features`
UNPIVOT (
    feature_value FOR feature_name IN (
        total_purchases_30d,
        avg_order_value_30d,
        purchase_frequency_score
    )
)
GROUP BY feature_name;
```

### Monitor Feature Drift

```sql
-- Check feature distributions
SELECT 
    AVG(total_purchases_30d) as avg_purchases,
    STDDEV(total_purchases_30d) as std_purchases,
    MIN(total_purchases_30d) as min_purchases,
    MAX(total_purchases_30d) as max_purchases
FROM `your-project.feature_engineering.user_features`
WHERE feature_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY);
```

### View Feature Store Metrics

**Location: GCP Console → Vertex AI → Feature Store**

1. Navigate to your Feature Store
2. Click on entity type (e.g., `users`)
3. View feature statistics and monitoring metrics

---

## 📖 Detailed Step-by-Step Guide

### Understanding the Architecture

```
Operational Data (Cloud SQL, APIs, Files)
        ↓
BigQuery (Raw Data)
        ↓
Feature Engineering (SQL / Dataflow)
        ↓
Vertex AI Feature Store
        ↓
ML Training / Serving (Vertex AI)
```

### Batch Feature Computation

Batch features are computed daily using SQL queries on BigQuery:

1. **Source Data**: Reads from `operational_data.*` tables
2. **Feature Computation**: Aggregates data over time windows (7d, 30d, 90d)
3. **Storage**: Writes to `feature_engineering.*` tables
4. **Feature Store**: Ingests into Vertex AI Feature Store

**Key Features Computed:**
- User demographics (age, tenure, country)
- Transaction aggregations (purchase count, spend, average order value)
- Recency metrics (days since last purchase/login)
- Behavioral features (favorite category, purchase frequency score)

### Streaming Feature Computation

Real-time features are computed from streaming events:

1. **Event Source**: Pub/Sub topic receives user events
2. **Processing**: Apache Beam pipeline processes events
3. **Windowing**: Computes features over time windows (5m, 1h, session)
4. **Storage**: Writes to BigQuery and Feature Store

**Key Streaming Features:**
- Session duration
- Page views in last hour
- Clicks in last 5 minutes
- Real-time user activity

### Feature Serving

**Online Serving (Low Latency)**
```python
from src.feature_store.feature_serving import FeatureServingClient

client = FeatureServingClient(config)
features = client.get_feature_values(
    entity_type_id="users",
    entity_id="user_123",
    feature_ids=["total_purchases_30d", "avg_order_value_30d"]
)
# Returns: {'total_purchases_30d': 5, 'avg_order_value_30d': 50.1}
```

**Offline Serving (Training Data)**
```python
training_data = client.create_training_dataset(
    entity_type_id="users",
    feature_ids=["total_purchases_30d", "avg_order_value_30d", "purchase_frequency_score"],
    output_table="ml_datasets.churn_training_v1"
)
```

### Point-in-Time Correctness

The pipeline ensures point-in-time correctness for training data:

1. **Feature Timestamp**: Each feature has a `feature_timestamp` indicating when it was computed
2. **Historical Features**: Can query features as they existed at any point in time
3. **No Data Leakage**: Training features only use data available before the prediction time

Example:
```sql
-- Get features as they existed on 2026-03-15
SELECT *
FROM `project.feature_engineering.user_features`
WHERE DATE(feature_timestamp) = '2026-03-15'
```

---

## 🐛 Troubleshooting

### Issue: "Source table not found"

**Problem**: The pipeline can't find source data tables.

**Solution**: Create sample source data:

```sql
-- Create sample users table
CREATE TABLE `your-project.operational_data.users` AS
SELECT 
    CONCAT('user_', CAST(id AS STRING)) as user_id,
    DATE_SUB(CURRENT_DATE(), INTERVAL CAST(RAND() * 10000 AS INT64) DAY) as birth_date,
    DATE_SUB(CURRENT_DATE(), INTERVAL CAST(RAND() * 365 AS INT64) DAY) as registration_date,
    ['US', 'UK', 'CA', 'AU'][CAST(RAND() * 4 AS INT64)] as country_code
FROM UNNEST(GENERATE_ARRAY(1, 1000)) as id;

-- Create sample transactions table
CREATE TABLE `your-project.operational_data.transactions` AS
SELECT 
    CONCAT('txn_', CAST(id AS STRING)) as transaction_id,
    CONCAT('user_', CAST(CAST(RAND() * 1000 AS INT64) + 1 AS STRING)) as user_id,
    CONCAT('prod_', CAST(CAST(RAND() * 100 AS INT64) + 1 AS STRING)) as product_id,
    DATE_SUB(CURRENT_DATE(), INTERVAL CAST(RAND() * 90 AS INT64) DAY) as transaction_date,
    ROUND(RAND() * 200 + 10, 2) as amount,
    'completed' as status
FROM UNNEST(GENERATE_ARRAY(1, 5000)) as id;
```

### Issue: "Feature Store creation failed"

**Problem**: Vertex AI Feature Store creation times out or fails.

**Solution**:
1. Ensure Vertex AI API is enabled: `gcloud services enable aiplatform.googleapis.com`
2. Check you have sufficient permissions (roles/aiplatform.admin)
3. Feature Store creation can take 5-10 minutes - be patient
4. Retry with: `python scripts/setup_infrastructure.py`

### Issue: "Permission denied"

**Problem**: Insufficient GCP permissions.

**Solution**: Ensure your account has these roles:
- `roles/bigquery.admin`
- `roles/aiplatform.admin`
- `roles/pubsub.admin`
- `roles/cloudscheduler.admin`

```bash
# Grant permissions (requires project owner)
gcloud projects add-iam-policy-binding YOUR_PROJECT_ID \
    --member="user:your-email@example.com" \
    --role="roles/bigquery.admin"
```

### Issue: "Features not appearing in Feature Store"

**Problem**: Features written but not visible in Feature Store.

**Solution**:
1. Check ingestion logs for errors
2. Verify entity IDs match between source data and Feature Store
3. Wait 1-2 minutes for propagation
4. Check Feature Store in console: https://console.cloud.google.com/vertex-ai/feature-store

### Issue: "Module not found" errors

**Problem**: Python can't find project modules.

**Solution**:
```bash
# Ensure you're in the project root directory
cd machine-learning-feature-pipeline

# Reinstall dependencies
pip install -r requirements.txt

# Run scripts from project root
python examples/simple_feature_computation.py
```

---

## 📚 Architecture Overview

### System Components

```
┌─────────────────────────────────────────────────────────────┐
│                     Data Sources                             │
│  Cloud SQL │ APIs │ Files │ Streaming Events                │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                  BigQuery (Raw Data)                         │
│  operational_data.users                                      │
│  operational_data.transactions                               │
│  operational_data.products                                   │
└──────────────────────┬──────────────────────────────────────┘
                       │
        ┌──────────────┴──────────────┐
        │                             │
        ▼                             ▼
┌──────────────────┐         ┌──────────────────┐
│  Batch Features  │         │Streaming Features│
│  (Daily SQL)     │         │ (Dataflow/Beam)  │
└────────┬─────────┘         └────────┬─────────┘
         │                            │
         └──────────┬─────────────────┘
                    ▼
┌─────────────────────────────────────────────────────────────┐
│              Vertex AI Feature Store                         │
│  Entity Types: users, products                               │
│  Features: 20+ features per entity                           │
│  Online + Offline Serving                                    │
└──────────────────────┬──────────────────────────────────────┘
                       │
        ┌──────────────┴──────────────┐
        │                             │
        ▼                             ▼
┌──────────────────┐         ┌──────────────────┐
│  ML Training     │         │  ML Inference    │
│  (Vertex AI)     │         │  (Online)        │
└──────────────────┘         └──────────────────┘
```

### Feature Types

| Feature Type | Update Frequency | Use Case | Example |
|-------------|------------------|----------|---------|
| **Batch** | Daily | Historical aggregations | `total_purchases_30d` |
| **Streaming** | Real-time | Recent activity | `page_views_5m` |
| **Static** | On change | Demographics | `user_age`, `user_country` |

### Data Flow

1. **Ingestion**: Raw data flows into BigQuery from various sources
2. **Batch Processing**: Daily jobs compute aggregated features
3. **Streaming Processing**: Real-time events processed via Dataflow
4. **Feature Store**: Features stored in Vertex AI for serving
5. **Serving**: Features served for training (offline) and inference (online)
6. **Monitoring**: Continuous monitoring for drift and quality

---

## ✅ Summary - What You've Built

Congratulations! You now have a production-ready ML feature pipeline with:

### Infrastructure
- ✅ **Vertex AI Feature Store** with entity types and features
- ✅ **BigQuery datasets** for raw data and computed features
- ✅ **Pub/Sub** for streaming events
- ✅ **Cloud Scheduler** for batch job orchestration

### Features
- ✅ **12+ user features** (demographics, transactions, behavior)
- ✅ **6+ product features** (pricing, popularity, ratings)
- ✅ **Streaming features** (session, real-time activity)

### Capabilities
- ✅ **Batch computation** running daily
- ✅ **Streaming computation** for real-time features
- ✅ **Online serving** for low-latency inference
- ✅ **Offline serving** for training data
- ✅ **Point-in-time correctness** for training
- ✅ **Feature monitoring** and drift detection

### Next Steps

1. **Add More Features**: Extend [`config/feature_definitions.yaml`](../config/feature_definitions.yaml)
2. **Train ML Models**: Use features for churn, fraud, or recommendation models
3. **Monitor Production**: Set up alerts for feature drift
4. **Scale Up**: Increase batch size and add more entity types
5. **Optimize**: Tune feature computation for performance

---

## 📚 Additional Resources

- **[Feature Engineering Guide](FEATURE_ENGINEERING.md)** - Deep dive into feature computation
- **[Vertex AI Setup](VERTEX_AI_SETUP.md)** - Advanced Feature Store configuration
- **[Production Best Practices](PRODUCTION_BEST_PRACTICES.md)** - Scaling and optimization
- **[Infrastructure Guide](INFRASTRUCTURE.md)** - Detailed GCP setup

---

## 🆘 Need Help?

- **Documentation**: Check the `guides/` directory
- **Examples**: See `examples/` for code samples
- **SQL Queries**: See `examples/query_examples.sql`
- **Issues**: Review [Troubleshooting](#-troubleshooting) section

---

**Built with ❤️ for production ML feature engineering**
