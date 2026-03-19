# Feature Engineering Guide

Complete guide to designing, implementing, and managing features for machine learning in the ML Feature Pipeline.

## 📋 Table of Contents

- [Overview](#overview)
- [Feature Design Principles](#feature-design-principles)
- [Feature Types](#feature-types)
- [Batch Features](#batch-features)
- [Streaming Features](#streaming-features)
- [Feature Transforms](#feature-transforms)
- [Point-in-Time Correctness](#point-in-time-correctness)
- [Feature Quality](#feature-quality)
- [Best Practices](#best-practices)
- [Common Patterns](#common-patterns)

## Overview

Feature engineering is the process of transforming raw data into features that better represent the underlying problem to predictive models, resulting in improved model accuracy.

### Why Feature Engineering Matters

**Impact on Model Performance:**
- Good features can improve model accuracy by 10-50%
- Often more impactful than algorithm choice
- Reduces training time and complexity
- Improves model interpretability

**Business Value:**
- Faster time to production
- More reliable predictions
- Better understanding of business drivers
- Easier model maintenance

## Feature Design Principles

### 1. Relevance

Features should be relevant to the prediction task:

```python
# Good: Relevant for churn prediction
features = {
    'days_since_last_login': 45,
    'total_purchases_30d': 0,
    'support_tickets_7d': 3
}

# Bad: Not relevant for churn
features = {
    'user_favorite_color': 'blue',
    'account_creation_hour': 14
}
```

### 2. Availability

Features must be available at prediction time:

```python
# Good: Available at prediction time
features = {
    'user_age_days': 365,
    'avg_session_duration_30d': 15.5
}

# Bad: Future information (data leakage)
features = {
    'will_churn_next_month': True,  # This is the label!
    'purchases_next_week': 2  # Future data
}
```

### 3. Stability

Features should be stable and not change unexpectedly:

```python
# Good: Stable aggregations
features = {
    'avg_purchase_amount_90d': 45.50,
    'purchase_frequency_30d': 0.5
}

# Bad: Unstable features
features = {
    'current_time_of_day': 14,  # Changes constantly
    'random_number': 0.7234  # Non-deterministic
}
```

### 4. Interpretability

Features should be understandable:

```python
# Good: Clear meaning
features = {
    'days_since_last_purchase': 30,
    'total_spend_lifetime': 1250.00
}

# Bad: Unclear meaning
features = {
    'feature_x': 0.7234,
    'embedding_dim_42': -1.23
}
```

## Feature Types

### 1. Numerical Features

**Continuous Values:**
```python
features = {
    'age': 35,
    'account_balance': 1250.50,
    'avg_session_duration_minutes': 15.5
}
```

**Discrete Values:**
```python
features = {
    'num_purchases': 12,
    'num_logins_7d': 5,
    'num_support_tickets': 2
}
```

### 2. Categorical Features

**Low Cardinality:**
```python
features = {
    'country': 'US',
    'subscription_tier': 'premium',
    'device_type': 'mobile'
}
```

**High Cardinality:**
```python
# Use hashing or embeddings
features = {
    'product_id_hash': hash('product_12345') % 1000,
    'user_id_embedding': [0.1, -0.3, 0.5, ...]
}
```

### 3. Temporal Features

**Recency:**
```python
features = {
    'days_since_last_login': 5,
    'days_since_first_purchase': 365,
    'hours_since_last_activity': 12
}
```

**Frequency:**
```python
features = {
    'purchases_per_day_30d': 0.5,
    'logins_per_week_90d': 3.2,
    'events_per_hour_24h': 5.0
}
```

**Seasonality:**
```python
features = {
    'day_of_week': 3,  # Wednesday
    'hour_of_day': 14,
    'is_weekend': False,
    'is_holiday': False
}
```

### 4. Aggregation Features

**Statistical Aggregations:**
```python
features = {
    'avg_purchase_amount_30d': 45.50,
    'max_purchase_amount_90d': 150.00,
    'std_purchase_amount_30d': 12.30,
    'total_spend_lifetime': 1250.00
}
```

**Count Aggregations:**
```python
features = {
    'num_unique_products_30d': 5,
    'num_categories_visited_7d': 3,
    'num_sessions_30d': 15
}
```

### 5. Ratio Features

```python
features = {
    'purchase_to_view_ratio': 0.15,  # 15% conversion
    'mobile_to_desktop_ratio': 2.0,  # 2x more mobile
    'refund_rate_30d': 0.05  # 5% refund rate
}
```

## Batch Features

Batch features are computed periodically (daily, hourly) from historical data.

### User Features

```python
# src/feature_engineering/batch_features.py

def compute_user_features(user_id: str, as_of_date: str) -> Dict[str, Any]:
    """
    Compute user-level features.
    
    Args:
        user_id: User identifier
        as_of_date: Point-in-time date (YYYY-MM-DD)
        
    Returns:
        Dictionary of user features
    """
    query = f"""
    WITH user_activity AS (
        SELECT
            user_id,
            -- Recency features
            DATE_DIFF('{as_of_date}', MAX(event_date), DAY) as days_since_last_activity,
            DATE_DIFF('{as_of_date}', MIN(event_date), DAY) as account_age_days,
            
            -- Frequency features (30 days)
            COUNT(DISTINCT event_date) as active_days_30d,
            COUNT(*) as total_events_30d,
            COUNT(*) / 30.0 as avg_events_per_day_30d,
            
            -- Monetary features
            SUM(CASE WHEN event_type = 'purchase' THEN amount ELSE 0 END) as total_spend_30d,
            AVG(CASE WHEN event_type = 'purchase' THEN amount ELSE NULL END) as avg_purchase_amount_30d,
            
            -- Engagement features
            AVG(session_duration_minutes) as avg_session_duration_30d,
            COUNT(DISTINCT session_id) as num_sessions_30d
            
        FROM user_events
        WHERE user_id = '{user_id}'
          AND event_date BETWEEN DATE_SUB('{as_of_date}', INTERVAL 30 DAY) AND '{as_of_date}'
        GROUP BY user_id
    )
    SELECT * FROM user_activity
    """
    
    return execute_query(query)
```

### Product Features

```python
def compute_product_features(product_id: str, as_of_date: str) -> Dict[str, Any]:
    """
    Compute product-level features.
    
    Args:
        product_id: Product identifier
        as_of_date: Point-in-time date
        
    Returns:
        Dictionary of product features
    """
    query = f"""
    SELECT
        product_id,
        
        -- Popularity features
        COUNT(DISTINCT user_id) as unique_buyers_30d,
        COUNT(*) as total_purchases_30d,
        SUM(quantity) as total_quantity_sold_30d,
        
        -- Price features
        AVG(price) as avg_price_30d,
        STDDEV(price) as price_volatility_30d,
        
        -- Rating features
        AVG(rating) as avg_rating_30d,
        COUNT(CASE WHEN rating >= 4 THEN 1 END) / COUNT(*) as positive_rating_ratio,
        
        -- Inventory features
        AVG(stock_level) as avg_stock_level_30d,
        SUM(CASE WHEN stock_level = 0 THEN 1 ELSE 0 END) as days_out_of_stock_30d
        
    FROM product_events
    WHERE product_id = '{product_id}'
      AND event_date BETWEEN DATE_SUB('{as_of_date}', INTERVAL 30 DAY) AND '{as_of_date}'
    GROUP BY product_id
    """
    
    return execute_query(query)
```

### Interaction Features

```python
def compute_interaction_features(user_id: str, product_id: str, as_of_date: str) -> Dict[str, Any]:
    """
    Compute user-product interaction features.
    
    Args:
        user_id: User identifier
        product_id: Product identifier
        as_of_date: Point-in-time date
        
    Returns:
        Dictionary of interaction features
    """
    query = f"""
    SELECT
        -- View features
        COUNT(CASE WHEN event_type = 'view' THEN 1 END) as num_views_30d,
        MAX(CASE WHEN event_type = 'view' THEN event_date END) as last_view_date,
        
        -- Purchase features
        COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) as num_purchases_30d,
        SUM(CASE WHEN event_type = 'purchase' THEN amount ELSE 0 END) as total_spent_30d,
        
        -- Engagement features
        COUNT(CASE WHEN event_type = 'add_to_cart' THEN 1 END) as num_add_to_cart_30d,
        COUNT(CASE WHEN event_type = 'wishlist' THEN 1 END) as num_wishlist_30d,
        
        -- Conversion features
        SAFE_DIVIDE(
            COUNT(CASE WHEN event_type = 'purchase' THEN 1 END),
            COUNT(CASE WHEN event_type = 'view' THEN 1 END)
        ) as view_to_purchase_ratio
        
    FROM user_product_events
    WHERE user_id = '{user_id}'
      AND product_id = '{product_id}'
      AND event_date BETWEEN DATE_SUB('{as_of_date}', INTERVAL 30 DAY) AND '{as_of_date}'
    """
    
    return execute_query(query)
```

## Streaming Features

Streaming features are computed in real-time from event streams.

### Session Features

```python
# src/feature_engineering/streaming_features.py

class SessionFeatureAggregator(beam.DoFn):
    """
    Aggregate features within user sessions.
    """
    
    def process(self, element):
        """
        Compute session-level features.
        
        Args:
            element: (user_id, events) tuple
            
        Yields:
            Session features
        """
        user_id, events = element
        
        # Sort events by timestamp
        sorted_events = sorted(events, key=lambda x: x['timestamp'])
        
        # Compute session features
        features = {
            'user_id': user_id,
            'session_duration_seconds': (
                sorted_events[-1]['timestamp'] - sorted_events[0]['timestamp']
            ).total_seconds(),
            'num_events': len(events),
            'num_page_views': sum(1 for e in events if e['type'] == 'page_view'),
            'num_clicks': sum(1 for e in events if e['type'] == 'click'),
            'num_purchases': sum(1 for e in events if e['type'] == 'purchase'),
            'total_purchase_amount': sum(
                e.get('amount', 0) for e in events if e['type'] == 'purchase'
            ),
            'bounce': len(events) == 1,
            'converted': any(e['type'] == 'purchase' for e in events)
        }
        
        yield features
```

### Windowed Features

```python
class WindowFeatureAggregator(beam.DoFn):
    """
    Aggregate features in time windows.
    """
    
    def process(self, element, window=beam.DoFn.WindowParam):
        """
        Compute windowed features.
        
        Args:
            element: (user_id, events) tuple
            window: Beam window
            
        Yields:
            Windowed features
        """
        user_id, events = element
        
        features = {
            'user_id': user_id,
            'window_start': window.start.to_utc_datetime(),
            'window_end': window.end.to_utc_datetime(),
            
            # Event counts
            'events_in_window': len(events),
            'unique_event_types': len(set(e['type'] for e in events)),
            
            # Engagement metrics
            'avg_time_between_events': self._avg_time_between(events),
            'event_rate_per_minute': len(events) / (
                (window.end - window.start).total_seconds() / 60
            ),
            
            # Conversion metrics
            'conversion_rate': sum(1 for e in events if e['type'] == 'purchase') / len(events)
        }
        
        yield features
    
    def _avg_time_between(self, events):
        """Calculate average time between events."""
        if len(events) < 2:
            return 0
        
        sorted_events = sorted(events, key=lambda x: x['timestamp'])
        time_diffs = [
            (sorted_events[i+1]['timestamp'] - sorted_events[i]['timestamp']).total_seconds()
            for i in range(len(sorted_events) - 1)
        ]
        return sum(time_diffs) / len(time_diffs)
```

## Feature Transforms

Reusable transformation functions ensure consistency between training and serving.

### Numerical Transforms

```python
# src/feature_engineering/feature_transforms.py

def normalize(value: float, mean: float, std: float) -> float:
    """
    Z-score normalization.
    
    Args:
        value: Input value
        mean: Mean of distribution
        std: Standard deviation
        
    Returns:
        Normalized value
    """
    if std == 0:
        return 0.0
    return (value - mean) / std


def min_max_scale(value: float, min_val: float, max_val: float) -> float:
    """
    Min-max scaling to [0, 1].
    
    Args:
        value: Input value
        min_val: Minimum value
        max_val: Maximum value
        
    Returns:
        Scaled value
    """
    if max_val == min_val:
        return 0.0
    return (value - min_val) / (max_val - min_val)


def log_transform(value: float, offset: float = 1.0) -> float:
    """
    Log transformation for skewed distributions.
    
    Args:
        value: Input value
        offset: Offset to handle zeros
        
    Returns:
        Log-transformed value
    """
    import math
    return math.log(value + offset)


def bucketize(value: float, boundaries: List[float]) -> int:
    """
    Discretize continuous values into buckets.
    
    Args:
        value: Input value
        boundaries: Bucket boundaries
        
    Returns:
        Bucket index
    """
    for i, boundary in enumerate(boundaries):
        if value < boundary:
            return i
    return len(boundaries)
```

### Temporal Transforms

```python
def days_since(date: datetime, reference_date: datetime) -> int:
    """
    Calculate days since a reference date.
    
    Args:
        date: Event date
        reference_date: Reference date
        
    Returns:
        Number of days
    """
    return (reference_date - date).days


def create_time_features(timestamp: datetime) -> Dict[str, Any]:
    """
    Extract temporal features from timestamp.
    
    Args:
        timestamp: Input timestamp
        
    Returns:
        Dictionary of time features
    """
    return {
        'hour_of_day': timestamp.hour,
        'day_of_week': timestamp.weekday(),
        'day_of_month': timestamp.day,
        'month': timestamp.month,
        'quarter': (timestamp.month - 1) // 3 + 1,
        'is_weekend': timestamp.weekday() >= 5,
        'is_business_hours': 9 <= timestamp.hour < 17,
        'is_morning': 6 <= timestamp.hour < 12,
        'is_afternoon': 12 <= timestamp.hour < 18,
        'is_evening': 18 <= timestamp.hour < 22
    }
```

### Categorical Transforms

```python
def one_hot_encode(value: str, categories: List[str]) -> Dict[str, int]:
    """
    One-hot encode categorical value.
    
    Args:
        value: Category value
        categories: List of all categories
        
    Returns:
        One-hot encoded dictionary
    """
    return {f'category_{cat}': int(value == cat) for cat in categories}


def hash_encode(value: str, num_buckets: int) -> int:
    """
    Hash encoding for high-cardinality categories.
    
    Args:
        value: Category value
        num_buckets: Number of hash buckets
        
    Returns:
        Hash bucket index
    """
    return hash(value) % num_buckets
```

## Point-in-Time Correctness

Ensuring features don't include future information (data leakage).

### The Problem

```python
# BAD: Data leakage - using future data
query = """
SELECT
    user_id,
    AVG(purchase_amount) as avg_purchase  -- Includes future purchases!
FROM purchases
WHERE user_id = 'user123'
GROUP BY user_id
"""
```

### The Solution

```python
# GOOD: Point-in-time correct
query = """
SELECT
    user_id,
    AVG(purchase_amount) as avg_purchase_30d
FROM purchases
WHERE user_id = 'user123'
  AND purchase_date < '{prediction_date}'  -- Only past data
  AND purchase_date >= DATE_SUB('{prediction_date}', INTERVAL 30 DAY)
GROUP BY user_id
"""
```

### Implementation

```python
def compute_features_point_in_time(
    entity_id: str,
    as_of_timestamp: datetime,
    lookback_days: int = 30
) -> Dict[str, Any]:
    """
    Compute features with point-in-time correctness.
    
    Args:
        entity_id: Entity identifier
        as_of_timestamp: Point-in-time for feature computation
        lookback_days: Number of days to look back
        
    Returns:
        Features computed only from past data
    """
    start_date = as_of_timestamp - timedelta(days=lookback_days)
    
    query = f"""
    SELECT
        entity_id,
        COUNT(*) as event_count,
        AVG(value) as avg_value
    FROM events
    WHERE entity_id = '{entity_id}'
      AND event_timestamp >= '{start_date}'
      AND event_timestamp < '{as_of_timestamp}'  -- Strictly before prediction time
    GROUP BY entity_id
    """
    
    return execute_query(query)
```

## Feature Quality

### Validation Checks

```python
def validate_feature_quality(features: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate feature quality.
    
    Args:
        features: Feature dictionary
        
    Returns:
        Validation results
    """
    issues = []
    
    # Check for missing values
    missing = [k for k, v in features.items() if v is None]
    if missing:
        issues.append(f"Missing values: {missing}")
    
    # Check for infinite values
    infinite = [k for k, v in features.items() if isinstance(v, float) and math.isinf(v)]
    if infinite:
        issues.append(f"Infinite values: {infinite}")
    
    # Check for NaN values
    nan = [k for k, v in features.items() if isinstance(v, float) and math.isnan(v)]
    if nan:
        issues.append(f"NaN values: {nan}")
    
    # Check value ranges
    for key, value in features.items():
        if isinstance(value, (int, float)):
            if value < 0 and not key.endswith('_diff'):
                issues.append(f"{key} has negative value: {value}")
    
    return {
        'valid': len(issues) == 0,
        'issues': issues
    }
```

## Best Practices

### 1. Start Simple

```python
# Start with basic features
features_v1 = {
    'days_since_last_purchase': 30,
    'total_purchases': 5,
    'avg_purchase_amount': 45.50
}

# Add complexity gradually
features_v2 = {
    **features_v1,
    'purchase_trend_30d': 0.15,  # Increasing
    'purchase_seasonality': 'high',
    'customer_segment': 'high_value'
}
```

### 2. Document Features

```python
FEATURE_DEFINITIONS = {
    'days_since_last_purchase': {
        'description': 'Number of days since last purchase',
        'type': 'numerical',
        'range': [0, 365],
        'null_handling': 'Use 999 for never purchased'
    },
    'total_purchases_30d': {
        'description': 'Total number of purchases in last 30 days',
        'type': 'numerical',
        'range': [0, None],
        'null_handling': 'Use 0 for no purchases'
    }
}
```

### 3. Version Features

```python
features = {
    'feature_version': 'v2.1',
    'computed_at': '2024-01-15T10:30:00Z',
    'days_since_last_purchase_v2': 30,  # Version in name
    'total_purchases_30d_v2': 5
}
```

### 4. Monitor Feature Drift

```python
def detect_feature_drift(
    current_features: pd.DataFrame,
    reference_features: pd.DataFrame,
    threshold: float = 0.05
) -> Dict[str, bool]:
    """
    Detect feature distribution drift.
    
    Args:
        current_features: Current feature values
        reference_features: Reference (training) feature values
        threshold: P-value threshold for drift detection
        
    Returns:
        Dictionary of drift flags per feature
    """
    from scipy.stats import ks_2samp
    
    drift_detected = {}
    
    for column in current_features.columns:
        statistic, p_value = ks_2samp(
            current_features[column],
            reference_features[column]
        )
        drift_detected[column] = p_value < threshold
    
    return drift_detected
```

## Common Patterns

### RFM Features (Recency, Frequency, Monetary)

```python
def compute_rfm_features(user_id: str, as_of_date: str) -> Dict[str, Any]:
    """
    Compute RFM features for customer segmentation.
    """
    return {
        'recency_days': days_since_last_purchase(user_id, as_of_date),
        'frequency_30d': count_purchases_30d(user_id, as_of_date),
        'monetary_value_30d': sum_purchase_amount_30d(user_id, as_of_date)
    }
```

### Engagement Score

```python
def compute_engagement_score(user_id: str) -> float:
    """
    Compute user engagement score (0-100).
    """
    weights = {
        'login_frequency': 0.3,
        'session_duration': 0.2,
        'feature_usage': 0.3,
        'content_creation': 0.2
    }
    
    scores = {
        'login_frequency': normalize_score(get_login_frequency(user_id)),
        'session_duration': normalize_score(get_avg_session_duration(user_id)),
        'feature_usage': normalize_score(get_feature_usage_count(user_id)),
        'content_creation': normalize_score(get_content_count(user_id))
    }
    
    return sum(scores[k] * weights[k] for k in weights) * 100
```

## Resources

- [Feature Engineering for Machine Learning](https://www.oreilly.com/library/view/feature-engineering-for/9781491953235/)
- [Google Cloud Feature Store](https://cloud.google.com/vertex-ai/docs/featurestore)
- [Feast Feature Store](https://feast.dev/)

---

**Next Steps:**
- See [VERTEX_AI_SETUP.md](VERTEX_AI_SETUP.md) for Feature Store configuration
- See [PRODUCTION_BEST_PRACTICES.md](PRODUCTION_BEST_PRACTICES.md) for scaling strategies
- See [QUICKSTART.md](QUICKSTART.md) for hands-on implementation
