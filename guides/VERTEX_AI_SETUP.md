# Vertex AI Feature Store Setup Guide

Complete guide to setting up and configuring Vertex AI Feature Store for the ML Feature Pipeline.

## 📋 Table of Contents

- [Overview](#overview)
- [Prerequisites](#prerequisites)
- [Feature Store Setup](#feature-store-setup)
- [Entity Types Configuration](#entity-types-configuration)
- [Feature Definitions](#feature-definitions)
- [Feature Ingestion](#feature-ingestion)
- [Online Serving](#online-serving)
- [Offline Serving](#offline-serving)
- [Monitoring](#monitoring)
- [Best Practices](#best-practices)
- [Troubleshooting](#troubleshooting)

## Overview

Vertex AI Feature Store is a fully managed service for storing, serving, and managing ML features with:
- **Online serving**: Low-latency feature retrieval for real-time predictions
- **Offline serving**: Batch feature retrieval for model training
- **Point-in-time correctness**: Prevents data leakage in training data
- **Feature versioning**: Track feature changes over time
- **Monitoring**: Built-in feature drift detection

### Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                  Feature Computation                         │
│  Batch (BigQuery) │ Streaming (Dataflow)                    │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│              Vertex AI Feature Store                         │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  Featurestore: ml_features                          │    │
│  │  ├─ Entity Type: users                              │    │
│  │  │  ├─ Feature: days_since_last_purchase            │    │
│  │  │  ├─ Feature: total_purchases_30d                 │    │
│  │  │  └─ Feature: avg_purchase_amount                 │    │
│  │  │                                                   │    │
│  │  └─ Entity Type: products                           │    │
│  │     ├─ Feature: popularity_score                    │    │
│  │     ├─ Feature: avg_rating                          │    │
│  │     └─ Feature: stock_level                         │    │
│  └─────────────────────────────────────────────────────┘    │
└──────────────────────┬──────────────────────────────────────┘
                       │
         ┌─────────────┴─────────────┐
         │                           │
         ▼                           ▼
┌──────────────────┐         ┌──────────────────┐
│  Online Serving  │         │ Offline Serving  │
│  (Predictions)   │         │  (Training)      │
│  < 10ms latency  │         │  Batch queries   │
└──────────────────┘         └──────────────────┘
```

## Prerequisites

### GCP Setup

```bash
# Enable required APIs
gcloud services enable aiplatform.googleapis.com
gcloud services enable bigquery.googleapis.com
gcloud services enable storage.googleapis.com

# Set project and region
export PROJECT_ID="your-project-id"
export REGION="us-central1"
gcloud config set project $PROJECT_ID
```

### IAM Permissions

Required roles:
- **Vertex AI Feature Store Admin** - Create and manage Feature Store
- **BigQuery Data Editor** - Read source data
- **Storage Admin** - Manage staging buckets

```bash
# Grant permissions to service account
gcloud projects add-iam-policy-binding $PROJECT_ID \
    --member="serviceAccount:YOUR_SERVICE_ACCOUNT@$PROJECT_ID.iam.gserviceaccount.com" \
    --role="roles/aiplatform.featurestoreAdmin"

gcloud projects add-iam-policy-binding $PROJECT_ID \
    --member="serviceAccount:YOUR_SERVICE_ACCOUNT@$PROJECT_ID.iam.gserviceaccount.com" \
    --role="roles/bigquery.dataEditor"
```

### Python Dependencies

```bash
pip install google-cloud-aiplatform
pip install google-cloud-bigquery
pip install pandas
```

## Feature Store Setup

### Option 1: Using Python SDK

```python
# scripts/setup_infrastructure.py

from google.cloud import aiplatform
from src.feature_store.feature_store_client import FeatureStoreClient

# Initialize Vertex AI
aiplatform.init(
    project="your-project-id",
    location="us-central1"
)

# Create Feature Store
client = FeatureStoreClient()

featurestore = client.create_feature_store(
    featurestore_id="ml_features",
    online_serving_config={
        "fixed_node_count": 1  # Start with 1 node
    },
    labels={
        "environment": "production",
        "team": "ml-platform"
    }
)

print(f"Created Feature Store: {featurestore.name}")
```

### Option 2: Using gcloud CLI

```bash
# Create Feature Store
gcloud ai feature-stores create ml_features \
    --region=us-central1 \
    --online-serving-config-fixed-node-count=1 \
    --labels=environment=production,team=ml-platform

# Verify creation
gcloud ai feature-stores describe ml_features \
    --region=us-central1
```

### Feature Store Configuration

```python
# config/config.yaml

vertex_ai:
  project_id: "your-project-id"
  location: "us-central1"
  
  feature_store:
    id: "ml_features"
    
    # Online serving configuration
    online_serving:
      fixed_node_count: 1  # Scale up for production
      
    # Monitoring configuration
    monitoring:
      snapshot_analysis:
        disabled: false
        monitoring_interval_days: 1
```

## Entity Types Configuration

Entity types represent the entities for which you're computing features (users, products, etc.).

### Create User Entity Type

```python
# Create entity type for users
user_entity_type = client.create_entity_type(
    featurestore_id="ml_features",
    entity_type_id="users",
    description="User entity with behavioral features",
    labels={
        "entity": "user",
        "version": "v1"
    }
)

print(f"Created Entity Type: {user_entity_type.name}")
```

### Create Product Entity Type

```python
# Create entity type for products
product_entity_type = client.create_entity_type(
    featurestore_id="ml_features",
    entity_type_id="products",
    description="Product entity with popularity and inventory features",
    labels={
        "entity": "product",
        "version": "v1"
    }
)
```

### Using gcloud CLI

```bash
# Create user entity type
gcloud ai entity-types create users \
    --feature-store=ml_features \
    --region=us-central1 \
    --description="User entity with behavioral features"

# Create product entity type
gcloud ai entity-types create products \
    --feature-store=ml_features \
    --region=us-central1 \
    --description="Product entity with popularity features"
```

## Feature Definitions

Define individual features within entity types.

### User Features

```python
# config/feature_definitions.yaml

entity_types:
  users:
    features:
      # Recency features
      - name: days_since_last_purchase
        value_type: INT64
        description: "Days since last purchase"
        labels:
          category: "recency"
          
      - name: days_since_last_login
        value_type: INT64
        description: "Days since last login"
        labels:
          category: "recency"
      
      # Frequency features
      - name: total_purchases_30d
        value_type: INT64
        description: "Total purchases in last 30 days"
        labels:
          category: "frequency"
          
      - name: login_count_7d
        value_type: INT64
        description: "Number of logins in last 7 days"
        labels:
          category: "frequency"
      
      # Monetary features
      - name: total_spend_30d
        value_type: DOUBLE
        description: "Total spend in last 30 days"
        labels:
          category: "monetary"
          
      - name: avg_purchase_amount
        value_type: DOUBLE
        description: "Average purchase amount"
        labels:
          category: "monetary"
      
      # Engagement features
      - name: engagement_score
        value_type: DOUBLE
        description: "User engagement score (0-100)"
        labels:
          category: "engagement"
```

### Create Features Programmatically

```python
# src/feature_store/feature_store_client.py

def create_user_features(self):
    """Create all user features."""
    
    features = [
        {
            "feature_id": "days_since_last_purchase",
            "value_type": "INT64",
            "description": "Days since last purchase"
        },
        {
            "feature_id": "total_purchases_30d",
            "value_type": "INT64",
            "description": "Total purchases in last 30 days"
        },
        {
            "feature_id": "total_spend_30d",
            "value_type": "DOUBLE",
            "description": "Total spend in last 30 days"
        },
        {
            "feature_id": "avg_purchase_amount",
            "value_type": "DOUBLE",
            "description": "Average purchase amount"
        },
        {
            "feature_id": "engagement_score",
            "value_type": "DOUBLE",
            "description": "User engagement score (0-100)"
        }
    ]
    
    for feature_config in features:
        feature = self.create_feature(
            featurestore_id="ml_features",
            entity_type_id="users",
            **feature_config
        )
        print(f"Created feature: {feature.name}")
```

### Product Features

```python
def create_product_features(self):
    """Create all product features."""
    
    features = [
        {
            "feature_id": "popularity_score",
            "value_type": "DOUBLE",
            "description": "Product popularity score"
        },
        {
            "feature_id": "avg_rating",
            "value_type": "DOUBLE",
            "description": "Average customer rating"
        },
        {
            "feature_id": "total_sales_30d",
            "value_type": "INT64",
            "description": "Total sales in last 30 days"
        },
        {
            "feature_id": "stock_level",
            "value_type": "INT64",
            "description": "Current stock level"
        },
        {
            "feature_id": "price",
            "value_type": "DOUBLE",
            "description": "Current price"
        }
    ]
    
    for feature_config in features:
        feature = self.create_feature(
            featurestore_id="ml_features",
            entity_type_id="products",
            **feature_config
        )
        print(f"Created feature: {feature.name}")
```

## Feature Ingestion

### Batch Ingestion from BigQuery

```python
# src/feature_store/feature_store_client.py

def batch_ingest_from_bigquery(
    self,
    entity_type_id: str,
    source_table: str,
    entity_id_field: str = "entity_id",
    feature_time_field: str = "feature_timestamp"
):
    """
    Ingest features from BigQuery table.
    
    Args:
        entity_type_id: Entity type (e.g., "users")
        source_table: BigQuery table (project.dataset.table)
        entity_id_field: Column name for entity ID
        feature_time_field: Column name for feature timestamp
    """
    from google.cloud.aiplatform_v1 import FeaturestoreServiceClient
    from google.cloud.aiplatform_v1.types import ImportFeatureValuesRequest
    
    client = FeaturestoreServiceClient()
    
    # Configure import
    import_config = ImportFeatureValuesRequest(
        entity_type=f"projects/{self.project_id}/locations/{self.location}/featurestores/ml_features/entityTypes/{entity_type_id}",
        bigquery_source={
            "input_uri": f"bq://{source_table}"
        },
        entity_id_field=entity_id_field,
        feature_time_field=feature_time_field,
        worker_count=10  # Parallel workers
    )
    
    # Start import
    operation = client.import_feature_values(request=import_config)
    
    print(f"Importing features from {source_table}...")
    result = operation.result()  # Wait for completion
    
    print(f"Imported {result.imported_entity_count} entities")
    print(f"Imported {result.imported_feature_value_count} feature values")
    
    return result
```

### Streaming Ingestion

```python
def stream_ingest_features(
    self,
    entity_type_id: str,
    entity_id: str,
    features: Dict[str, Any],
    feature_time: datetime = None
):
    """
    Stream individual feature values.
    
    Args:
        entity_type_id: Entity type
        entity_id: Entity identifier
        features: Dictionary of feature values
        feature_time: Feature timestamp (defaults to now)
    """
    from google.cloud.aiplatform_v1 import FeaturestoreOnlineServingServiceClient
    from google.cloud.aiplatform_v1.types import WriteFeatureValuesRequest
    from google.protobuf.timestamp_pb2 import Timestamp
    
    client = FeaturestoreOnlineServingServiceClient()
    
    # Prepare feature values
    feature_time = feature_time or datetime.now()
    timestamp = Timestamp()
    timestamp.FromDatetime(feature_time)
    
    payloads = []
    for feature_id, value in features.items():
        payloads.append({
            "feature_id": feature_id,
            "value": value
        })
    
    # Write features
    request = WriteFeatureValuesRequest(
        entity_type=f"projects/{self.project_id}/locations/{self.location}/featurestores/ml_features/entityTypes/{entity_type_id}",
        payloads=[{
            "entity_id": entity_id,
            "feature_values": payloads
        }]
    )
    
    response = client.write_feature_values(request=request)
    return response
```

### Example: Daily Batch Ingestion

```python
# scripts/deploy_feature_pipeline.py

from src.feature_engineering.batch_features import BatchFeatureComputer
from src.feature_store.feature_store_client import FeatureStoreClient

# Compute features
computer = BatchFeatureComputer()
user_features = computer.compute_user_features(as_of_date="2024-01-15")

# Save to BigQuery staging table
computer.save_features_to_bigquery(
    features=user_features,
    table="ml_features.user_features_staging"
)

# Ingest to Feature Store
client = FeatureStoreClient()
client.batch_ingest_from_bigquery(
    entity_type_id="users",
    source_table="your-project.ml_features.user_features_staging",
    entity_id_field="user_id",
    feature_time_field="feature_timestamp"
)
```

## Online Serving

Low-latency feature retrieval for real-time predictions.

### Read Features for Single Entity

```python
# src/feature_store/feature_serving.py

def read_online_features(
    self,
    entity_type_id: str,
    entity_id: str,
    feature_ids: List[str]
) -> Dict[str, Any]:
    """
    Read features for online serving.
    
    Args:
        entity_type_id: Entity type
        entity_id: Entity identifier
        feature_ids: List of feature IDs to retrieve
        
    Returns:
        Dictionary of feature values
    """
    from google.cloud.aiplatform_v1 import FeaturestoreOnlineServingServiceClient
    from google.cloud.aiplatform_v1.types import ReadFeatureValuesRequest
    
    client = FeaturestoreOnlineServingServiceClient()
    
    request = ReadFeatureValuesRequest(
        entity_type=f"projects/{self.project_id}/locations/{self.location}/featurestores/ml_features/entityTypes/{entity_type_id}",
        entity_id=entity_id,
        feature_selector={
            "id_matcher": {
                "ids": feature_ids
            }
        }
    )
    
    response = client.read_feature_values(request=request)
    
    # Parse response
    features = {}
    for feature_value in response.entity_view.data:
        features[feature_value.feature_id] = feature_value.value
    
    return features
```

### Batch Online Read

```python
def batch_read_online_features(
    self,
    entity_type_id: str,
    entity_ids: List[str],
    feature_ids: List[str]
) -> Dict[str, Dict[str, Any]]:
    """
    Read features for multiple entities.
    
    Args:
        entity_type_id: Entity type
        entity_ids: List of entity identifiers
        feature_ids: List of feature IDs
        
    Returns:
        Dictionary mapping entity_id to features
    """
    from google.cloud.aiplatform_v1 import FeaturestoreOnlineServingServiceClient
    from google.cloud.aiplatform_v1.types import StreamingReadFeatureValuesRequest
    
    client = FeaturestoreOnlineServingServiceClient()
    
    request = StreamingReadFeatureValuesRequest(
        entity_type=f"projects/{self.project_id}/locations/{self.location}/featurestores/ml_features/entityTypes/{entity_type_id}",
        entity_ids=entity_ids,
        feature_selector={
            "id_matcher": {
                "ids": feature_ids
            }
        }
    )
    
    # Stream responses
    results = {}
    for response in client.streaming_read_feature_values(request=request):
        entity_id = response.entity_view.entity_id
        features = {}
        for feature_value in response.entity_view.data:
            features[feature_value.feature_id] = feature_value.value
        results[entity_id] = features
    
    return results
```

### Example: Real-time Prediction

```python
# Example: Get features for prediction
from src.feature_store.feature_serving import FeatureServing

serving = FeatureServing()

# Get user features
user_features = serving.read_online_features(
    entity_type_id="users",
    entity_id="user_12345",
    feature_ids=[
        "days_since_last_purchase",
        "total_purchases_30d",
        "avg_purchase_amount",
        "engagement_score"
    ]
)

# Get product features
product_features = serving.read_online_features(
    entity_type_id="products",
    entity_id="product_67890",
    feature_ids=[
        "popularity_score",
        "avg_rating",
        "stock_level"
    ]
)

# Combine features for prediction
prediction_features = {**user_features, **product_features}

# Make prediction
prediction = model.predict(prediction_features)
```

## Offline Serving

Batch feature retrieval for model training with point-in-time correctness.

### Create Training Dataset

```python
def create_training_dataset(
    self,
    entity_type_id: str,
    entity_ids: List[str],
    feature_ids: List[str],
    start_time: datetime,
    end_time: datetime,
    output_table: str
):
    """
    Create point-in-time correct training dataset.
    
    Args:
        entity_type_id: Entity type
        entity_ids: List of entity IDs
        feature_ids: List of features
        start_time: Start of time range
        end_time: End of time range
        output_table: BigQuery output table
    """
    from google.cloud.aiplatform_v1 import FeaturestoreServiceClient
    from google.cloud.aiplatform_v1.types import BatchReadFeatureValuesRequest
    from google.protobuf.timestamp_pb2 import Timestamp
    
    client = FeaturestoreServiceClient()
    
    # Convert timestamps
    start_ts = Timestamp()
    start_ts.FromDatetime(start_time)
    end_ts = Timestamp()
    end_ts.FromDatetime(end_time)
    
    request = BatchReadFeatureValuesRequest(
        featurestore=f"projects/{self.project_id}/locations/{self.location}/featurestores/ml_features",
        destination={
            "bigquery_destination": {
                "output_uri": f"bq://{output_table}"
            }
        },
        entity_type_specs=[{
            "entity_type_id": entity_type_id,
            "feature_selector": {
                "id_matcher": {
                    "ids": feature_ids
                }
            }
        }],
        start_time=start_ts,
        end_time=end_ts
    )
    
    operation = client.batch_read_feature_values(request=request)
    
    print(f"Creating training dataset in {output_table}...")
    result = operation.result()
    
    return result
```

## Monitoring

### Feature Drift Detection

```python
# src/validation/drift_detector.py

def detect_feature_drift(
    featurestore_id: str,
    entity_type_id: str,
    feature_id: str,
    baseline_start: datetime,
    baseline_end: datetime,
    current_start: datetime,
    current_end: datetime
) -> Dict[str, Any]:
    """
    Detect feature drift using statistical tests.
    
    Returns:
        Drift detection results
    """
    from scipy.stats import ks_2samp
    
    # Get baseline distribution
    baseline_values = get_feature_values(
        featurestore_id, entity_type_id, feature_id,
        baseline_start, baseline_end
    )
    
    # Get current distribution
    current_values = get_feature_values(
        featurestore_id, entity_type_id, feature_id,
        current_start, current_end
    )
    
    # Kolmogorov-Smirnov test
    statistic, p_value = ks_2samp(baseline_values, current_values)
    
    return {
        "feature_id": feature_id,
        "drift_detected": p_value < 0.05,
        "p_value": p_value,
        "ks_statistic": statistic,
        "baseline_mean": np.mean(baseline_values),
        "current_mean": np.mean(current_values),
        "mean_shift": np.mean(current_values) - np.mean(baseline_values)
    }
```

## Best Practices

### 1. Feature Naming Convention

```python
# Good naming
features = {
    "days_since_last_purchase",  # Clear, descriptive
    "total_purchases_30d",  # Includes time window
    "avg_purchase_amount_usd",  # Includes unit
}

# Bad naming
features = {
    "feature1",  # Not descriptive
    "purchases",  # Ambiguous
    "amount",  # Missing context
}
```

### 2. Feature Versioning

```python
# Version features in entity type labels
entity_type = client.create_entity_type(
    entity_type_id="users_v2",  # Version in ID
    labels={
        "version": "v2",
        "created_date": "2024-01-15"
    }
)
```

### 3. Monitoring Setup

```python
# Enable monitoring
featurestore = client.create_feature_store(
    featurestore_id="ml_features",
    online_serving_config={
        "fixed_node_count": 1
    },
    monitoring_config={
        "snapshot_analysis": {
            "disabled": False,
            "monitoring_interval_days": 1
        }
    }
)
```

### 4. Cost Optimization

```bash
# Start with minimal nodes
--online-serving-config-fixed-node-count=1

# Scale up based on QPS requirements
# 1 node ≈ 1000 QPS
# 10 nodes ≈ 10,000 QPS
```

## Troubleshooting

### Features Not Appearing

**Check ingestion status:**
```python
# List import operations
operations = client.list_operations(
    filter='resource_type="EntityType"'
)

for op in operations:
    print(f"Operation: {op.name}")
    print(f"Status: {op.done}")
    if op.error:
        print(f"Error: {op.error}")
```

### Slow Online Serving

**Solutions:**
1. Increase node count
2. Reduce number of features per request
3. Use batch read for multiple entities
4. Enable caching

### High Costs

**Cost reduction strategies:**
1. Use offline serving for batch predictions
2. Reduce online serving node count during off-hours
3. Delete unused entity types
4. Set feature TTL to reduce storage

## Resources

- [Vertex AI Feature Store Documentation](https://cloud.google.com/vertex-ai/docs/featurestore)
- [Feature Store Pricing](https://cloud.google.com/vertex-ai/pricing#feature-store)
- [Best Practices](https://cloud.google.com/vertex-ai/docs/featurestore/best-practices)

---

**Next Steps:**
- See [FEATURE_ENGINEERING.md](FEATURE_ENGINEERING.md) for feature design patterns
- See [PRODUCTION_BEST_PRACTICES.md](PRODUCTION_BEST_PRACTICES.md) for scaling strategies
- See [QUICKSTART.md](QUICKSTART.md) for hands-on setup
