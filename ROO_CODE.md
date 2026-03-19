# ML Feature Pipeline - AI Assistant Context

## Project Overview

This is a **production-ready ML feature engineering pipeline** for Google Cloud Platform that demonstrates end-to-end feature computation, storage, and serving using Vertex AI Feature Store.

**Purpose**: Enable data engineers and ML engineers to build scalable, maintainable feature pipelines that support both batch and streaming feature computation with proper monitoring and validation.

## Key Capabilities

### 1. Batch Feature Computation
- Daily scheduled feature aggregation from BigQuery
- Point-in-time correct features for training data
- Configurable time windows (7d, 30d, 90d)
- Efficient SQL-based computation

### 2. Streaming Feature Computation
- Real-time feature updates via Apache Beam/Dataflow
- Session-based and windowed aggregations
- Pub/Sub event ingestion
- Low-latency feature updates

### 3. Feature Store Integration
- Vertex AI Feature Store for centralized feature management
- Online serving (low-latency for inference)
- Offline serving (batch for training)
- Feature versioning and lineage

### 4. Feature Quality & Monitoring
- Automated feature validation (schema, values, distributions)
- Drift detection using statistical tests (KS test, Chi-squared)
- Feature freshness monitoring
- Quality metrics tracking

### 5. Training-Serving Consistency
- Same feature computation logic for training and serving
- Point-in-time correctness prevents data leakage
- Reusable feature transforms
- Feature validation at ingestion

## Architecture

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
│  operational_data.user_events                                │
└──────────────────────┬──────────────────────────────────────┘
                       │
        ┌──────────────┴──────────────┐
        │                             │
        ▼                             ▼
┌──────────────────┐         ┌──────────────────┐
│  Batch Features  │         │Streaming Features│
│  (Daily SQL)     │         │ (Dataflow/Beam)  │
│                  │         │                  │
│ • User features  │         │ • Session data   │
│ • Product        │         │ • Real-time      │
│   features       │         │   activity       │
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
│                  │         │                  │
│ • Churn          │         │ • Real-time      │
│ • Fraud          │         │   predictions    │
│ • Recommendations│         │ • Low latency    │
└──────────────────┘         └──────────────────┘
```

## Project Structure

```
machine-learning-feature-pipeline/
├── config/                    # Configuration files
│   ├── config.yaml           # Main pipeline configuration
│   ├── feature_definitions.yaml  # Feature specifications
│   └── schemas/              # JSON schemas for validation
│
├── src/                      # Source code
│   ├── feature_engineering/  # Feature computation
│   │   ├── batch_features.py        # Batch processing
│   │   ├── streaming_features.py    # Stream processing
│   │   └── feature_transforms.py    # Reusable transforms
│   │
│   ├── feature_store/        # Vertex AI integration
│   │   ├── feature_store_client.py  # CRUD operations
│   │   └── feature_serving.py       # Online/offline serving
│   │
│   ├── validation/           # Quality & monitoring
│   │   ├── feature_validator.py     # Quality checks
│   │   └── drift_detector.py        # Drift detection
│   │
│   └── utils/                # Utilities
│       ├── config_loader.py         # Configuration management
│       ├── gcp_helpers.py           # GCP operations
│       └── logger.py                # Structured logging
│
├── scripts/                  # Deployment & setup
│   ├── setup_infrastructure.py      # Create GCP resources
│   ├── deploy_feature_pipeline.py   # Deploy pipeline
│   └── backfill_features.py         # Historical backfill
│
├── dags/                     # Airflow DAGs
│   ├── batch_feature_dag.py         # Batch orchestration
│   └── monitoring_dag.py            # Monitoring jobs
│
├── examples/                 # Example scripts
│   ├── simple_feature_computation.py
│   ├── feature_serving_example.py
│   └── query_examples.sql
│
└── guides/                   # Documentation
    ├── QUICKSTART.md         # ⭐ 30-min setup guide
    ├── INFRASTRUCTURE.md     # GCP setup details
    ├── FEATURE_ENGINEERING.md
    ├── VERTEX_AI_SETUP.md
    └── PRODUCTION_BEST_PRACTICES.md
```

## Core Components

### 1. Feature Engineering ([`src/feature_engineering/`](src/feature_engineering/))

**Batch Features** ([`batch_features.py`](src/feature_engineering/batch_features.py))
- Computes features from BigQuery using SQL
- Supports point-in-time correctness
- Handles user, product, and interaction features
- Methods:
  - `compute_user_features()` - User-level aggregations
  - `compute_product_features()` - Product-level features
  - `save_features_to_bigquery()` - Persist to BigQuery
  - `backfill_features()` - Historical feature computation

**Streaming Features** ([`streaming_features.py`](src/feature_engineering/streaming_features.py))
- Apache Beam pipeline for real-time processing
- Session-based and windowed aggregations
- Pub/Sub event ingestion
- Methods:
  - `run_streaming_pipeline()` - Start Dataflow job
  - `SessionFeatureAggregator` - Session features
  - `WindowFeatureAggregator` - Windowed features

**Feature Transforms** ([`feature_transforms.py`](src/feature_engineering/feature_transforms.py))
- Reusable transformation functions
- Ensures training-serving consistency
- Methods:
  - `days_since()` - Recency calculations
  - `bucketize()` - Discretization
  - `normalize()` - Scaling
  - `create_time_features()` - Temporal features

### 2. Feature Store ([`src/feature_store/`](src/feature_store/))

**Feature Store Client** ([`feature_store_client.py`](src/feature_store/feature_store_client.py))
- Manages Vertex AI Feature Store resources
- Methods:
  - `create_feature_store()` - Initialize Feature Store
  - `create_entity_type()` - Create entity types
  - `create_feature()` - Define features
  - `ingest_features()` - Write features
  - `batch_ingest_from_bigquery()` - Bulk ingestion

**Feature Serving** ([`feature_serving.py`](src/feature_store/feature_serving.py))
- Serves features for training and inference
- Methods:
  - `read_online_features()` - Low-latency serving
  - `read_offline_features()` - Batch serving
  - `create_training_dataset()` - Point-in-time correct data
  - `get_feature_values()` - Single entity lookup

### 3. Validation ([`src/validation/`](src/validation/))

**Feature Validator** ([`feature_validator.py`](src/validation/feature_validator.py))
- Validates feature quality
- Methods:
  - `validate_features()` - Comprehensive validation
  - `validate_schema()` - Schema checks
  - `validate_values()` - Value range checks
  - `validate_freshness()` - Timeliness checks

**Drift Detector** ([`drift_detector.py`](src/validation/drift_detector.py))
- Detects distribution drift
- Methods:
  - `detect_drift()` - Statistical drift detection
  - `calculate_psi()` - Population Stability Index
  - `monitor_feature_drift()` - Automated monitoring

## Feature Definitions

Features are defined in [`config/feature_definitions.yaml`](config/feature_definitions.yaml):

### User Features
- **Demographics**: `user_age`, `user_tenure_days`, `user_country`
- **Transactions (30d)**: `total_purchases_30d`, `total_spend_30d`, `avg_order_value_30d`
- **Transactions (7d)**: `total_purchases_7d`, `total_spend_7d`
- **Recency**: `days_since_last_purchase`, `days_since_last_login`
- **Behavioral**: `favorite_category`, `purchase_frequency_score`

### Product Features
- **Attributes**: `product_price`, `product_category`
- **Popularity**: `product_popularity_30d`, `product_revenue_30d`
- **Quality**: `product_avg_rating`, `product_review_count`

### Streaming Features
- **Session**: `session_duration_minutes`, `page_views`, `clicks`
- **Real-time**: `user_page_views_1h`, `user_clicks_5m`

## Use Cases

### 1. Churn Prediction
**Features**: `user_tenure_days`, `total_purchases_30d`, `days_since_last_purchase`, `purchase_frequency_score`

**Model**: Binary classification (churned vs. active)

**Training**:
```python
training_data = serving_client.create_training_dataset(
    entity_type_id="users",
    feature_ids=["user_tenure_days", "total_purchases_30d", "days_since_last_purchase"],
    output_table="ml_datasets.churn_training_v1"
)
```

### 2. Fraud Detection
**Features**: `total_purchases_7d`, `total_spend_7d`, `user_country`, `session_duration_minutes`

**Model**: Anomaly detection or binary classification

### 3. Product Recommendations
**Features**: `favorite_category`, `user_product_view_count_30d`, `product_popularity_30d`, `product_avg_rating`

**Model**: Collaborative filtering or ranking

## Configuration

### Main Configuration ([`config/config.yaml`](config/config.yaml))
```yaml
gcp:
  project_id: "your-project-id"
  region: "us-central1"

bigquery:
  dataset_features: "feature_engineering"
  
vertex_ai:
  feature_store_id: "ml-feature-store"
  
feature_engineering:
  batch:
    schedule: "0 2 * * *"
    lookback_days: 90
```

### Environment Variables ([`.env`](.env.example))
```bash
GCP_PROJECT_ID=your-project-id
FEATURE_STORE_ID=ml-feature-store
BQ_DATASET=feature_engineering
```

## Common Workflows

### 1. Setup New Environment
```bash
# Install dependencies
pip install -r requirements.txt

# Configure credentials
cp .env.example .env
# Edit .env with your values

# Create infrastructure
python scripts/setup_infrastructure.py
```

### 2. Compute Features Locally
```python
from src.feature_engineering.batch_features import BatchFeatureComputer
from src.utils.config_loader import ConfigLoader

config = ConfigLoader()
computer = BatchFeatureComputer(config)

# Compute user features
features = computer.compute_user_features(lookback_days=30)

# Save to BigQuery
computer.save_features_to_bigquery(features, "user_features")
```

### 3. Serve Features for Inference
```python
from src.feature_store.feature_serving import FeatureServingClient

client = FeatureServingClient(config)

# Get features for a user
features = client.get_feature_values(
    entity_type_id="users",
    entity_id="user_123",
    feature_ids=["total_purchases_30d", "avg_order_value_30d"]
)
```

### 4. Monitor Feature Drift
```python
from src.validation.drift_detector import DriftDetector

detector = DriftDetector(config)

# Detect drift
drift_results = detector.detect_drift_from_bigquery(entity_type="users")

if drift_results['has_drift']:
    print(f"Drift detected in: {drift_results['drifted_features']}")
```

## Testing

### Unit Tests
```bash
pytest tests/test_feature_engineering.py
pytest tests/test_feature_store.py
```

### Integration Tests
```bash
# Test full pipeline
python examples/simple_feature_computation.py
python examples/feature_serving_example.py
```

## Deployment

### Batch Pipeline
```bash
python scripts/deploy_feature_pipeline.py --mode batch --schedule "0 2 * * *"
```

### Streaming Pipeline
```bash
python scripts/deploy_feature_pipeline.py --mode streaming
```

## Monitoring & Observability

### Feature Freshness
```sql
SELECT 
    MAX(feature_timestamp) as latest_features,
    TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(feature_timestamp), HOUR) as hours_old
FROM `project.feature_engineering.user_features`;
```

### Feature Quality
- **Completeness**: % of non-null values
- **Validity**: Values within expected ranges
- **Consistency**: Logical relationships maintained
- **Freshness**: Features updated within SLA

### Drift Detection
- **KS Test**: Kolmogorov-Smirnov for continuous distributions
- **Chi-Squared**: For categorical/binned distributions
- **PSI**: Population Stability Index

## Best Practices

### 1. Feature Design
- ✅ Use descriptive names with time windows (e.g., `total_purchases_30d`)
- ✅ Document feature computation logic
- ✅ Version features when logic changes
- ✅ Test features before production deployment

### 2. Point-in-Time Correctness
- ✅ Always use `feature_timestamp` for training data
- ✅ Ensure features only use data available before prediction time
- ✅ Validate no data leakage in training datasets

### 3. Performance
- ✅ Use partitioned tables in BigQuery
- ✅ Batch feature ingestion (1000+ records at a time)
- ✅ Cache frequently accessed features
- ✅ Monitor Feature Store latency

### 4. Monitoring
- ✅ Set up alerts for feature drift
- ✅ Monitor feature freshness daily
- ✅ Track feature quality metrics
- ✅ Log all feature computation errors

## Troubleshooting

### Common Issues

**Issue**: Feature Store creation fails
- **Solution**: Ensure Vertex AI API is enabled and you have `roles/aiplatform.admin`

**Issue**: Features not appearing in Feature Store
- **Solution**: Check entity IDs match, wait 1-2 minutes for propagation

**Issue**: Drift detected
- **Solution**: Investigate source data changes, retrain models if needed

**Issue**: Slow feature serving
- **Solution**: Enable online serving, increase Feature Store nodes

## Quick Reference

### Key Files
- **Setup**: [`scripts/setup_infrastructure.py`](scripts/setup_infrastructure.py)
- **Batch Features**: [`src/feature_engineering/batch_features.py`](src/feature_engineering/batch_features.py)
- **Feature Serving**: [`src/feature_store/feature_serving.py`](src/feature_store/feature_serving.py)
- **Configuration**: [`config/config.yaml`](config/config.yaml)
- **Quick Start**: [`guides/QUICKSTART.md`](guides/QUICKSTART.md)

### Key Commands
```bash
# Setup
python scripts/setup_infrastructure.py

# Compute features
python examples/simple_feature_computation.py

# Deploy
python scripts/deploy_feature_pipeline.py --mode batch

# Backfill
python scripts/backfill_features.py --start-date 2026-01-01 --end-date 2026-03-01
```

## Resources

- **[Quick Start Guide](guides/QUICKSTART.md)** - 30-minute setup
- **[Vertex AI Feature Store Docs](https://cloud.google.com/vertex-ai/docs/featurestore)**
- **[Apache Beam Documentation](https://beam.apache.org/documentation/)**
- **[BigQuery Best Practices](https://cloud.google.com/bigquery/docs/best-practices)**

---

**For new users**: Start with [`guides/QUICKSTART.md`](guides/QUICKSTART.md) to get the pipeline running in 30-40 minutes!
