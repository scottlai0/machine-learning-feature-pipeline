"""
Airflow DAG for batch feature computation.

Runs daily to compute and ingest features into Vertex AI Feature Store.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

# Default arguments
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email': ['data-team@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# DAG definition
dag = DAG(
    'ml_feature_batch_computation',
    default_args=default_args,
    description='Daily batch feature computation for ML',
    schedule_interval='0 2 * * *',  # Daily at 2 AM UTC
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['ml', 'features', 'batch'],
)


def compute_user_features(**context):
    """Compute user features."""
    import sys
    from pathlib import Path
    
    # Add project root to path
    project_root = Path(__file__).parent.parent
    sys.path.insert(0, str(project_root))
    
    from src.utils.config_loader import ConfigLoader
    from src.feature_engineering.batch_features import BatchFeatureComputer
    
    config = ConfigLoader()
    computer = BatchFeatureComputer(config)
    
    # Compute features
    features = computer.compute_user_features(lookback_days=90)
    
    # Save to BigQuery
    computer.save_features_to_bigquery(features, "user_features")
    
    return f"Computed {len(features)} user feature records"


def compute_product_features(**context):
    """Compute product features."""
    import sys
    from pathlib import Path
    
    project_root = Path(__file__).parent.parent
    sys.path.insert(0, str(project_root))
    
    from src.utils.config_loader import ConfigLoader
    from src.feature_engineering.batch_features import BatchFeatureComputer
    
    config = ConfigLoader()
    computer = BatchFeatureComputer(config)
    
    # Compute features
    features = computer.compute_product_features()
    
    # Save to BigQuery
    computer.save_features_to_bigquery(features, "product_features")
    
    return f"Computed {len(features)} product feature records"


def ingest_to_feature_store(**context):
    """Ingest features to Vertex AI Feature Store."""
    import sys
    from pathlib import Path
    
    project_root = Path(__file__).parent.parent
    sys.path.insert(0, str(project_root))
    
    from src.utils.config_loader import ConfigLoader
    from src.feature_store.feature_store_client import FeatureStoreClient
    
    config = ConfigLoader()
    fs_client = FeatureStoreClient(config)
    
    project_id = config.get_required("gcp.project_id")
    dataset = config.get_required("bigquery.dataset_features")
    
    # Ingest user features
    fs_client.batch_ingest_from_bigquery(
        entity_type_id="users",
        bigquery_source_uri=f"bq://{project_id}.{dataset}.user_features",
        entity_id_field="user_id",
        feature_time_field="feature_timestamp"
    )
    
    # Ingest product features
    fs_client.batch_ingest_from_bigquery(
        entity_type_id="products",
        bigquery_source_uri=f"bq://{project_id}.{dataset}.product_features",
        entity_id_field="product_id",
        feature_time_field="feature_timestamp"
    )
    
    return "Features ingested to Feature Store"


def validate_features(**context):
    """Validate computed features."""
    import sys
    from pathlib import Path
    
    project_root = Path(__file__).parent.parent
    sys.path.insert(0, str(project_root))
    
    from src.utils.config_loader import ConfigLoader
    from src.utils.gcp_helpers import GCPHelpers
    from src.validation.feature_validator import FeatureValidator
    
    config = ConfigLoader()
    gcp = GCPHelpers(config)
    validator = FeatureValidator(config)
    
    # Query latest features
    query = f"""
    SELECT *
    FROM `{config.get('gcp.project_id')}.{config.get('bigquery.dataset_features')}.user_features`
    WHERE DATE(feature_timestamp) = CURRENT_DATE()
    """
    
    features_df = gcp.query_bigquery(query)
    
    # Validate
    validation_results = validator.validate_features(features_df)
    
    # Save validation report
    validator.save_validation_report(validation_results)
    
    if not validation_results['is_valid']:
        raise ValueError(f"Feature validation failed: {validation_results}")
    
    return "Feature validation passed"


# Task definitions
compute_user_features_task = PythonOperator(
    task_id='compute_user_features',
    python_callable=compute_user_features,
    dag=dag,
)

compute_product_features_task = PythonOperator(
    task_id='compute_product_features',
    python_callable=compute_product_features,
    dag=dag,
)

validate_features_task = PythonOperator(
    task_id='validate_features',
    python_callable=validate_features,
    dag=dag,
)

ingest_to_feature_store_task = PythonOperator(
    task_id='ingest_to_feature_store',
    python_callable=ingest_to_feature_store,
    dag=dag,
)

# Task dependencies
[compute_user_features_task, compute_product_features_task] >> validate_features_task >> ingest_to_feature_store_task
