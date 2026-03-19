# ML Feature Pipeline

A production-ready machine learning feature engineering pipeline for Google Cloud Platform with Vertex AI Feature Store integration.

[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/downloads/)
[![GCP](https://img.shields.io/badge/GCP-Vertex%20AI-orange.svg)](https://cloud.google.com/vertex-ai)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

## 🎯 Overview

This pipeline demonstrates production-ready ML feature engineering with:

- **Batch Feature Computation**: Daily scheduled feature aggregation from BigQuery
- **Streaming Features**: Real-time feature computation via Apache Beam/Dataflow
- **Vertex AI Feature Store**: Centralized feature storage with online/offline serving
- **Point-in-Time Correctness**: Ensures no data leakage in training datasets
- **Feature Monitoring**: Automated drift detection and quality validation
- **Training-Serving Consistency**: Same feature logic for training and inference

## 🏗️ Architecture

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

## 🚀 Quick Start

Get up and running in 30-40 minutes! See the **[Quick Start Guide](guides/QUICKSTART.md)** for detailed instructions.

### Prerequisites

- Python 3.12+
- Google Cloud Platform account with billing enabled
- `gcloud` CLI installed and configured

### Installation

```bash
# Clone the repository
cd machine-learning-feature-pipeline

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Configure environment
cp .env.example .env
# Edit .env with your GCP project details
```

### Setup Infrastructure

```bash
# Authenticate with GCP
gcloud auth login
gcloud auth application-default login

# Enable required APIs
gcloud services enable aiplatform.googleapis.com bigquery.googleapis.com

# Create infrastructure
python scripts/setup_infrastructure.py
```

### Run Example

```bash
# Compute sample features
python examples/simple_feature_computation.py

# Test Feature Store integration
python examples/feature_serving_example.py
```

## 📊 Features

### User Features (Batch)
- **Demographics**: age, tenure, country
- **Transaction Aggregations**: purchase count, total spend, average order value (7d, 30d, 90d windows)
- **Recency**: days since last purchase, days since last login
- **Behavioral**: favorite category, purchase frequency score

### Product Features (Batch)
- **Attributes**: price, category
- **Popularity**: purchase count, revenue (30d window)
- **Quality**: average rating, review count

### Streaming Features (Real-time)
- **Session**: session duration, page views, clicks
- **Activity**: recent interactions (5m, 1h windows)

## 📁 Project Structure

```
machine-learning-feature-pipeline/
├── README.md                          # This file
├── ROO_CODE.md                        # AI assistant context
├── requirements.txt                   # Python dependencies
├── setup.py                           # Package setup
├── .env.example                       # Environment template
├── .gitignore                         # Git ignore rules
├── config/
│   ├── config.yaml                    # Main configuration
│   ├── feature_definitions.yaml       # Feature specifications
│   └── schemas/                       # JSON schemas
├── src/
│   ├── feature_engineering/           # Feature computation
│   │   ├── batch_features.py          # Batch processing
│   │   ├── streaming_features.py      # Stream processing
│   │   └── feature_transforms.py      # Reusable transforms
│   ├── feature_store/                 # Vertex AI integration
│   │   ├── feature_store_client.py    # Feature Store ops
│   │   └── feature_serving.py         # Online/offline serving
│   ├── validation/                    # Quality & monitoring
│   │   ├── feature_validator.py       # Quality checks
│   │   └── drift_detector.py          # Drift detection
│   └── utils/                         # Utilities
│       ├── config_loader.py           # Configuration
│       ├── gcp_helpers.py             # GCP operations
│       └── logger.py                  # Logging
├── scripts/
│   ├── setup_infrastructure.py        # Create GCP resources
│   ├── deploy_feature_pipeline.py     # Deploy pipeline
│   └── backfill_features.py           # Historical backfill
├── dags/
│   ├── batch_feature_dag.py           # Airflow DAG
│   └── monitoring_dag.py              # Monitoring DAG
├── examples/
│   ├── simple_feature_computation.py  # Basic example
│   ├── feature_serving_example.py     # Serving example
│   └── query_examples.sql             # SQL queries
├── guides/
│   ├── QUICKSTART.md                  # ⭐ Start here!
│   ├── INFRASTRUCTURE.md              # GCP setup details
│   ├── FEATURE_ENGINEERING.md         # Feature design
│   ├── VERTEX_AI_SETUP.md             # Feature Store setup
│   └── PRODUCTION_BEST_PRACTICES.md   # Production tips
└── tests/
    ├── test_feature_engineering.py    # Unit tests
    └── test_feature_store.py          # Integration tests
```

## 🎓 Use Cases

This pipeline supports multiple ML use cases:

### 1. Churn Prediction
Features: `user_tenure_days`, `total_purchases_30d`, `days_since_last_purchase`, `purchase_frequency_score`

### 2. Fraud Detection
Features: `total_purchases_7d`, `total_spend_7d`, `user_country`, `session_duration_minutes`

### 3. Product Recommendations
Features: `favorite_category`, `user_product_view_count_30d`, `product_popularity_30d`, `product_avg_rating`

## 📖 Documentation

- **[Quick Start Guide](guides/QUICKSTART.md)** - Get started in 30 minutes
- **[Feature Engineering Guide](guides/FEATURE_ENGINEERING.md)** - Feature design patterns
- **[Infrastructure Guide](guides/INFRASTRUCTURE.md)** - GCP resource setup
- **[Vertex AI Setup](guides/VERTEX_AI_SETUP.md)** - Feature Store configuration
- **[Production Best Practices](guides/PRODUCTION_BEST_PRACTICES.md)** - Scaling and optimization

## 🔧 Configuration

### Environment Variables

Copy [`.env.example`](.env.example) to `.env` and configure:

```bash
GCP_PROJECT_ID=your-project-id
GCP_REGION=us-central1
FEATURE_STORE_ID=ml-feature-store
BQ_DATASET=feature_engineering
```

### Feature Definitions

Define features in [`config/feature_definitions.yaml`](config/feature_definitions.yaml):

```yaml
user_features:
  - name: "total_purchases_30d"
    description: "Total purchases in last 30 days"
    value_type: "INT64"
    entity_type: "users"
    update_frequency: "daily"
    window: "30d"
```

## 🧪 Testing

```bash
# Run unit tests
pytest tests/

# Run with coverage
pytest --cov=src tests/

# Run specific test
pytest tests/test_feature_engineering.py
```

## 🚀 Deployment

### Deploy Batch Pipeline

```bash
python scripts/deploy_feature_pipeline.py --mode batch --schedule "0 2 * * *"
```

### Deploy Streaming Pipeline

```bash
python scripts/deploy_feature_pipeline.py --mode streaming
```

### Backfill Historical Features

```bash
python scripts/backfill_features.py \
    --start-date 2026-01-01 \
    --end-date 2026-03-01 \
    --entity-type users
```

## 📊 Monitoring

### Feature Freshness

```sql
SELECT 
    MAX(feature_timestamp) as latest_features,
    TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(feature_timestamp), HOUR) as hours_old
FROM `project.feature_engineering.user_features`;
```

### Feature Drift

```python
from src.validation.drift_detector import DriftDetector

detector = DriftDetector(config)
drift_results = detector.detect_drift_from_bigquery(entity_type="users")

if drift_results['has_drift']:
    print(f"Drift detected in: {drift_results['drifted_features']}")
```

## 🤝 Contributing

Contributions are welcome! Please:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## 📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🙏 Acknowledgments

- Built with [Vertex AI Feature Store](https://cloud.google.com/vertex-ai/docs/featurestore)
- Powered by [Apache Beam](https://beam.apache.org/)
- Inspired by production ML systems at scale

## 📧 Contact

- **Team**: Data Engineering Team
- **Email**: data-team@example.com
- **Documentation**: See `guides/` directory

---

**Ready to build production ML features?** Start with the [Quick Start Guide](guides/QUICKSTART.md)!
