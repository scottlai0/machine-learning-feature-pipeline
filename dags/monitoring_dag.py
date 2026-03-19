"""
Airflow DAG for feature monitoring.

Runs hourly to monitor feature quality and detect drift.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email': ['data-team@example.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'ml_feature_monitoring',
    default_args=default_args,
    description='Hourly feature quality monitoring and drift detection',
    schedule_interval='0 * * * *',  # Hourly
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['ml', 'features', 'monitoring'],
)


def monitor_feature_drift(**context):
    """Monitor feature drift."""
    import sys
    from pathlib import Path
    
    project_root = Path(__file__).parent.parent
    sys.path.insert(0, str(project_root))
    
    from src.utils.config_loader import ConfigLoader
    from src.validation.drift_detector import DriftDetector
    
    config = ConfigLoader()
    detector = DriftDetector(config)
    
    # Detect drift for users
    drift_results = detector.monitor_feature_drift(
        entity_type="users",
        alert_on_drift=True
    )
    
    if drift_results['has_drift']:
        return f"⚠️ Drift detected in {len(drift_results['drifted_features'])} features"
    
    return "✅ No drift detected"


monitor_drift_task = PythonOperator(
    task_id='monitor_feature_drift',
    python_callable=monitor_feature_drift,
    dag=dag,
)
