# Production Best Practices for ML Feature Pipeline

Complete guide to deploying, scaling, and maintaining ML feature pipelines in production.

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture Patterns](#architecture-patterns)
- [Scalability](#scalability)
- [Reliability](#reliability)
- [Monitoring](#monitoring)
- [Cost Optimization](#cost-optimization)
- [Security](#security)
- [Data Quality](#data-quality)
- [Performance](#performance)
- [Operational Excellence](#operational-excellence)

## Overview

Production ML feature pipelines require careful attention to:
- **Scalability**: Handle growing data volumes and feature requests
- **Reliability**: Ensure consistent feature availability
- **Performance**: Meet latency SLAs for online serving
- **Cost**: Optimize infrastructure and compute costs
- **Quality**: Maintain feature accuracy and freshness

## Architecture Patterns

### Lambda Architecture

Combine batch and streaming for comprehensive feature coverage:

```
┌─────────────────────────────────────────────────────────┐
│                    Data Sources                          │
└──────────────────┬──────────────────────────────────────┘
                   │
         ┌─────────┴─────────┐
         │                   │
         ▼                   ▼
┌──────────────────┐  ┌──────────────────┐
│  Batch Layer     │  │ Speed Layer      │
│  (Daily/Hourly)  │  │ (Real-time)      │
│                  │  │                  │
│  • Historical    │  │ • Recent events  │
│  • Aggregations  │  │ • Session data   │
│  • Complex SQL   │  │ • Streaming      │
└────────┬─────────┘  └────────┬─────────┘
         │                     │
         └──────────┬──────────┘
                    ▼
         ┌─────────────────────┐
         │   Serving Layer     │
         │  (Feature Store)    │
         │                     │
         │  • Merge batch +    │
         │    streaming        │
         │  • Online serving   │
         │  • Offline serving  │
         └─────────────────────┘
```

**Implementation:**

```python
# Batch features (daily)
def compute_batch_features(date: str):
    """Compute historical aggregations."""
    return {
        'total_purchases_lifetime': compute_lifetime_purchases(date),
        'avg_purchase_amount_90d': compute_avg_90d(date),
        'customer_segment': compute_segment(date)
    }

# Streaming features (real-time)
def compute_streaming_features(event: Dict):
    """Compute real-time features."""
    return {
        'events_last_hour': count_recent_events(event['user_id'], hours=1),
        'current_session_duration': get_session_duration(event['session_id']),
        'items_in_cart': get_cart_count(event['user_id'])
    }

# Merge at serving time
def get_features_for_prediction(user_id: str):
    """Combine batch and streaming features."""
    batch = get_batch_features(user_id)
    streaming = get_streaming_features(user_id)
    return {**batch, **streaming}
```

### Kappa Architecture

Streaming-only architecture for simpler operations:

```
Events → Streaming Pipeline → Feature Store → Serving
         (Dataflow/Beam)      (Vertex AI)
```

**When to use:**
- All features can be computed from streams
- Don't need complex historical aggregations
- Prefer operational simplicity

## Scalability

### Horizontal Scaling

**Batch Processing:**

```python
# Use Dataflow for large-scale batch processing
from apache_beam.options.pipeline_options import PipelineOptions

options = PipelineOptions([
    '--runner=DataflowRunner',
    '--project=your-project',
    '--region=us-central1',
    '--num_workers=10',  # Start with 10 workers
    '--max_num_workers=100',  # Auto-scale to 100
    '--machine_type=n1-standard-4',
    '--disk_size_gb=100'
])

# Process features in parallel
with beam.Pipeline(options=options) as p:
    (p
     | 'Read' >> beam.io.ReadFromBigQuery(query=feature_query)
     | 'ComputeFeatures' >> beam.ParDo(ComputeFeaturesFn())
     | 'Write' >> beam.io.WriteToBigQuery(output_table)
    )
```

**Online Serving:**

```python
# Scale Feature Store nodes based on QPS
# 1 node ≈ 1,000 QPS
# 10 nodes ≈ 10,000 QPS

# Update node count
from google.cloud import aiplatform

featurestore = aiplatform.Featurestore('ml_features')
featurestore.update(
    online_serving_config={
        'fixed_node_count': 10  # Scale to 10 nodes
    }
)
```

### Vertical Scaling

**Optimize Query Performance:**

```sql
-- Use partitioning and clustering
CREATE TABLE ml_features.user_features
PARTITION BY DATE(feature_timestamp)
CLUSTER BY user_id, feature_category
AS
SELECT
    user_id,
    feature_timestamp,
    feature_category,
    feature_value
FROM source_table;

-- Use materialized views for expensive aggregations
CREATE MATERIALIZED VIEW ml_features.user_aggregations AS
SELECT
    user_id,
    COUNT(*) as event_count,
    AVG(purchase_amount) as avg_purchase
FROM events
GROUP BY user_id;
```

### Caching Strategy

```python
from functools import lru_cache
from datetime import datetime, timedelta

class FeatureCache:
    """Cache frequently accessed features."""
    
    def __init__(self, ttl_seconds: int = 300):
        self.ttl_seconds = ttl_seconds
        self.cache = {}
    
    def get(self, key: str):
        """Get cached feature."""
        if key in self.cache:
            value, timestamp = self.cache[key]
            if datetime.now() - timestamp < timedelta(seconds=self.ttl_seconds):
                return value
        return None
    
    def set(self, key: str, value: Any):
        """Cache feature value."""
        self.cache[key] = (value, datetime.now())
    
    def get_or_compute(self, key: str, compute_fn: Callable):
        """Get from cache or compute."""
        cached = self.get(key)
        if cached is not None:
            return cached
        
        value = compute_fn()
        self.set(key, value)
        return value

# Usage
cache = FeatureCache(ttl_seconds=300)  # 5-minute TTL

def get_user_features(user_id: str):
    return cache.get_or_compute(
        f"user_features_{user_id}",
        lambda: compute_user_features(user_id)
    )
```

## Reliability

### Retry Logic

```python
from tenacity import retry, stop_after_attempt, wait_exponential

@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=4, max=10)
)
def ingest_features_with_retry(features: Dict):
    """Ingest features with automatic retry."""
    try:
        client.ingest_features(features)
    except Exception as e:
        logger.error(f"Feature ingestion failed: {e}")
        raise
```

### Circuit Breaker

```python
class CircuitBreaker:
    """Prevent cascading failures."""
    
    def __init__(self, failure_threshold: int = 5, timeout: int = 60):
        self.failure_threshold = failure_threshold
        self.timeout = timeout
        self.failures = 0
        self.last_failure_time = None
        self.state = 'CLOSED'  # CLOSED, OPEN, HALF_OPEN
    
    def call(self, func: Callable, *args, **kwargs):
        """Execute function with circuit breaker."""
        if self.state == 'OPEN':
            if datetime.now() - self.last_failure_time > timedelta(seconds=self.timeout):
                self.state = 'HALF_OPEN'
            else:
                raise Exception("Circuit breaker is OPEN")
        
        try:
            result = func(*args, **kwargs)
            if self.state == 'HALF_OPEN':
                self.state = 'CLOSED'
                self.failures = 0
            return result
        except Exception as e:
            self.failures += 1
            self.last_failure_time = datetime.now()
            
            if self.failures >= self.failure_threshold:
                self.state = 'OPEN'
            
            raise

# Usage
breaker = CircuitBreaker(failure_threshold=5, timeout=60)

def get_features_safe(user_id: str):
    return breaker.call(get_features_from_store, user_id)
```

### Fallback Strategies

```python
def get_features_with_fallback(user_id: str) -> Dict:
    """Get features with multiple fallback options."""
    
    # Try online serving (fastest)
    try:
        return get_online_features(user_id)
    except Exception as e:
        logger.warning(f"Online serving failed: {e}")
    
    # Fallback to cache
    try:
        cached = get_cached_features(user_id)
        if cached:
            return cached
    except Exception as e:
        logger.warning(f"Cache lookup failed: {e}")
    
    # Fallback to BigQuery (slower but reliable)
    try:
        return get_features_from_bigquery(user_id)
    except Exception as e:
        logger.error(f"BigQuery fallback failed: {e}")
    
    # Final fallback to default values
    return get_default_features(user_id)
```

## Monitoring

### Feature Freshness

```python
def monitor_feature_freshness():
    """Monitor how fresh features are."""
    
    query = """
    SELECT
        feature_id,
        MAX(feature_timestamp) as latest_timestamp,
        TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(feature_timestamp), MINUTE) as staleness_minutes
    FROM ml_features.user_features
    GROUP BY feature_id
    HAVING staleness_minutes > 60  -- Alert if > 1 hour old
    """
    
    stale_features = execute_query(query)
    
    for feature in stale_features:
        alert(
            f"Feature {feature['feature_id']} is stale",
            f"Last updated {feature['staleness_minutes']} minutes ago"
        )
```

### Feature Quality Metrics

```python
def compute_quality_metrics(features: pd.DataFrame) -> Dict:
    """Compute feature quality metrics."""
    
    metrics = {}
    
    for column in features.columns:
        metrics[column] = {
            # Completeness
            'null_rate': features[column].isnull().mean(),
            'fill_rate': 1 - features[column].isnull().mean(),
            
            # Validity
            'unique_count': features[column].nunique(),
            'cardinality': features[column].nunique() / len(features),
            
            # Distribution
            'mean': features[column].mean() if pd.api.types.is_numeric_dtype(features[column]) else None,
            'std': features[column].std() if pd.api.types.is_numeric_dtype(features[column]) else None,
            'min': features[column].min() if pd.api.types.is_numeric_dtype(features[column]) else None,
            'max': features[column].max() if pd.api.types.is_numeric_dtype(features[column]) else None,
        }
    
    return metrics
```

### SLA Monitoring

```python
import time
from dataclasses import dataclass

@dataclass
class SLAMetrics:
    """Track SLA compliance."""
    p50_latency_ms: float
    p95_latency_ms: float
    p99_latency_ms: float
    error_rate: float
    availability: float

def monitor_serving_sla(duration_minutes: int = 60):
    """Monitor feature serving SLA."""
    
    latencies = []
    errors = 0
    total_requests = 0
    
    start_time = time.time()
    
    while time.time() - start_time < duration_minutes * 60:
        try:
            start = time.time()
            get_features('test_user')
            latency = (time.time() - start) * 1000  # ms
            latencies.append(latency)
            total_requests += 1
        except Exception:
            errors += 1
            total_requests += 1
        
        time.sleep(1)
    
    # Compute SLA metrics
    latencies.sort()
    metrics = SLAMetrics(
        p50_latency_ms=latencies[int(len(latencies) * 0.50)],
        p95_latency_ms=latencies[int(len(latencies) * 0.95)],
        p99_latency_ms=latencies[int(len(latencies) * 0.99)],
        error_rate=errors / total_requests,
        availability=1 - (errors / total_requests)
    )
    
    # Check SLA compliance
    if metrics.p99_latency_ms > 100:  # 100ms SLA
        alert("P99 latency SLA violated", f"Current: {metrics.p99_latency_ms}ms")
    
    if metrics.availability < 0.999:  # 99.9% availability SLA
        alert("Availability SLA violated", f"Current: {metrics.availability * 100}%")
    
    return metrics
```

## Cost Optimization

### Compute Costs

```python
# Use preemptible VMs for batch processing
options = PipelineOptions([
    '--runner=DataflowRunner',
    '--use_public_ips=false',  # Save on egress costs
    '--worker_machine_type=n1-standard-4',
    '--use_preemptible_workers=true',  # 80% cost savings
    '--max_num_workers=50',
    '--autoscaling_algorithm=THROUGHPUT_BASED'
])
```

### Storage Costs

```sql
-- Set table expiration
ALTER TABLE ml_features.user_features
SET OPTIONS (
    expiration_timestamp=TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 90 DAY)
);

-- Use partitioning to reduce query costs
CREATE TABLE ml_features.user_features
PARTITION BY DATE(feature_timestamp)
OPTIONS (
    partition_expiration_days=90,  -- Auto-delete old partitions
    require_partition_filter=true  -- Force partition filtering
);
```

### Feature Store Costs

```python
# Scale down during off-hours
import schedule

def scale_feature_store(node_count: int):
    """Adjust Feature Store capacity."""
    featurestore.update(
        online_serving_config={'fixed_node_count': node_count}
    )

# Schedule scaling
schedule.every().day.at("08:00").do(scale_feature_store, node_count=10)  # Scale up
schedule.every().day.at("20:00").do(scale_feature_store, node_count=2)   # Scale down
```

### Query Optimization

```sql
-- Use clustering to reduce scan costs
CREATE TABLE ml_features.user_features
PARTITION BY DATE(feature_timestamp)
CLUSTER BY user_id  -- Cluster by most common filter
AS SELECT * FROM source;

-- Use approximate aggregations for large datasets
SELECT
    user_id,
    APPROX_COUNT_DISTINCT(product_id) as unique_products,  -- Faster than COUNT(DISTINCT)
    APPROX_QUANTILES(purchase_amount, 100)[OFFSET(50)] as median_purchase  -- Approximate median
FROM purchases
GROUP BY user_id;
```

## Security

### Access Control

```python
# Use service accounts with minimal permissions
from google.oauth2 import service_account

credentials = service_account.Credentials.from_service_account_file(
    'path/to/service-account-key.json',
    scopes=['https://www.googleapis.com/auth/cloud-platform']
)

# Initialize clients with credentials
client = aiplatform.gapic.FeaturestoreServiceClient(credentials=credentials)
```

### Data Encryption

```python
# Enable encryption at rest
featurestore = client.create_feature_store(
    featurestore_id='ml_features',
    encryption_spec={
        'kms_key_name': 'projects/PROJECT/locations/LOCATION/keyRings/RING/cryptoKeys/KEY'
    }
)
```

### PII Handling

```python
import hashlib

def anonymize_user_id(user_id: str) -> str:
    """Hash user IDs for privacy."""
    return hashlib.sha256(user_id.encode()).hexdigest()

def mask_sensitive_features(features: Dict) -> Dict:
    """Remove or mask PII from features."""
    sensitive_fields = ['email', 'phone', 'ssn']
    
    return {
        k: '***MASKED***' if k in sensitive_fields else v
        for k, v in features.items()
    }
```

## Data Quality

### Automated Validation

```python
from src.validation.feature_validator import FeatureValidator

validator = FeatureValidator()

def validate_and_ingest(features: Dict):
    """Validate before ingesting."""
    
    # Run validation
    validation_result = validator.validate_features(features)
    
    if not validation_result['valid']:
        logger.error(f"Validation failed: {validation_result['errors']}")
        
        # Log to dead letter queue
        log_to_dlq(features, validation_result['errors'])
        
        # Alert on validation failures
        if validation_result['error_rate'] > 0.05:  # > 5% error rate
            alert("High feature validation error rate", validation_result)
        
        return False
    
    # Ingest valid features
    client.ingest_features(features)
    return True
```

### Schema Evolution

```python
def handle_schema_evolution(new_features: Dict, schema_version: str):
    """Handle schema changes gracefully."""
    
    # Load expected schema
    expected_schema = load_schema(schema_version)
    
    # Check for new fields
    new_fields = set(new_features.keys()) - set(expected_schema.keys())
    if new_fields:
        logger.info(f"New fields detected: {new_fields}")
        # Auto-register new features
        for field in new_fields:
            register_new_feature(field, infer_type(new_features[field]))
    
    # Check for missing fields
    missing_fields = set(expected_schema.keys()) - set(new_features.keys())
    if missing_fields:
        logger.warning(f"Missing fields: {missing_fields}")
        # Fill with defaults
        for field in missing_fields:
            new_features[field] = get_default_value(field)
    
    return new_features
```

## Performance

### Batch Size Optimization

```python
def optimal_batch_size(total_records: int, memory_gb: int) -> int:
    """Calculate optimal batch size."""
    
    # Estimate memory per record (bytes)
    bytes_per_record = 1024  # 1KB per record
    
    # Available memory (leave 20% buffer)
    available_memory = memory_gb * 1024 * 1024 * 1024 * 0.8
    
    # Calculate batch size
    batch_size = int(available_memory / bytes_per_record)
    
    # Cap at reasonable limits
    return min(batch_size, 10000)  # Max 10K per batch
```

### Parallel Processing

```python
from concurrent.futures import ThreadPoolExecutor, as_completed

def compute_features_parallel(user_ids: List[str], max_workers: int = 10):
    """Compute features in parallel."""
    
    results = {}
    
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        # Submit all tasks
        future_to_user = {
            executor.submit(compute_user_features, user_id): user_id
            for user_id in user_ids
        }
        
        # Collect results
        for future in as_completed(future_to_user):
            user_id = future_to_user[future]
            try:
                results[user_id] = future.result()
            except Exception as e:
                logger.error(f"Failed to compute features for {user_id}: {e}")
    
    return results
```

## Operational Excellence

### Deployment Pipeline

```yaml
# .github/workflows/deploy-features.yml
name: Deploy Feature Pipeline

on:
  push:
    branches: [main]

jobs:
  deploy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v2
      
      - name: Setup Python
        uses: actions/setup-python@v2
        with:
          python-version: '3.12'
      
      - name: Run Tests
        run: |
          pip install -r requirements.txt
          pytest tests/
      
      - name: Deploy to Production
        run: |
          python scripts/deploy_feature_pipeline.py --env production
```

### Runbooks

Create runbooks for common scenarios:

**Runbook: Feature Freshness Alert**
```markdown
## Symptom
Features are stale (> 1 hour old)

## Investigation
1. Check batch job status
2. Check Dataflow pipeline
3. Check BigQuery ingestion logs

## Resolution
1. Restart failed batch job
2. Backfill missing data
3. Verify Feature Store ingestion

## Prevention
- Add monitoring for job failures
- Implement automatic retries
- Set up alerting for pipeline delays
```

### Documentation

```python
# Document features in code
FEATURE_CATALOG = {
    'days_since_last_purchase': {
        'description': 'Number of days since user last made a purchase',
        'type': 'INT64',
        'source': 'BigQuery: purchases table',
        'update_frequency': 'Daily',
        'owner': 'ml-platform-team',
        'sla': '< 24 hours staleness',
        'dependencies': ['purchases table'],
        'consumers': ['churn_model', 'recommendation_model']
    }
}
```

## Checklist

### Pre-Production
- [ ] Load testing completed
- [ ] Failover tested
- [ ] Monitoring configured
- [ ] Alerts set up
- [ ] Runbooks created
- [ ] Cost estimates reviewed
- [ ] Security review completed
- [ ] Documentation updated

### Production
- [ ] Gradual rollout plan
- [ ] Rollback procedure
- [ ] On-call rotation
- [ ] Incident response plan
- [ ] Performance baselines
- [ ] SLA definitions
- [ ] Regular reviews scheduled

## Resources

- [Google Cloud Best Practices](https://cloud.google.com/architecture/framework)
- [ML Ops Best Practices](https://cloud.google.com/architecture/mlops-continuous-delivery-and-automation-pipelines-in-machine-learning)
- [Feature Store Best Practices](https://cloud.google.com/vertex-ai/docs/featurestore/best-practices)

---

**Next Steps:**
- See [FEATURE_ENGINEERING.md](FEATURE_ENGINEERING.md) for feature design
- See [VERTEX_AI_SETUP.md](VERTEX_AI_SETUP.md) for Feature Store setup
- See [QUICKSTART.md](QUICKSTART.md) for hands-on implementation
