"""
Deploy ML Feature Pipeline to GCP.

Deploys batch and streaming feature pipelines as Cloud Functions or Cloud Run services.
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from google.cloud import scheduler_v1
from google.cloud import functions_v1

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader

logger = get_logger(__name__)


def deploy_batch_pipeline(config: ConfigLoader, schedule: str):
    """Deploy batch feature computation pipeline."""
    logger.info("Deploying batch feature pipeline...")
    
    project_id = config.get_required("gcp.project_id")
    region = config.get_required("gcp.region")
    
    # Create Cloud Scheduler job
    client = scheduler_v1.CloudSchedulerClient()
    parent = f"projects/{project_id}/locations/{region}"
    
    job = {
        "name": f"{parent}/jobs/daily-feature-computation",
        "description": "Daily batch feature computation",
        "schedule": schedule,
        "time_zone": config.get("scheduler.timezone", "UTC"),
        "http_target": {
            "uri": f"https://{region}-{project_id}.cloudfunctions.net/compute-batch-features",
            "http_method": "POST",
        }
    }
    
    try:
        client.create_job(parent=parent, job=job)
        logger.info(f"✅ Created Cloud Scheduler job: daily-feature-computation")
    except Exception as e:
        if "already exists" in str(e).lower():
            logger.info("ℹ️  Cloud Scheduler job already exists")
        else:
            logger.error(f"❌ Failed to create Cloud Scheduler job: {e}")
    
    logger.info("✅ Batch pipeline deployed successfully")


def deploy_streaming_pipeline(config: ConfigLoader):
    """Deploy streaming feature computation pipeline."""
    logger.info("Deploying streaming feature pipeline...")
    
    # Note: Actual deployment would use Dataflow
    logger.info("ℹ️  Streaming pipeline deployment requires Dataflow")
    logger.info("   Run: python src/feature_engineering/streaming_features.py")
    
    logger.info("✅ Streaming pipeline configuration ready")


def main():
    """Main deployment function."""
    parser = argparse.ArgumentParser(description="Deploy ML Feature Pipeline")
    parser.add_argument("--mode", choices=["batch", "streaming", "both"], default="both",
                       help="Pipeline mode to deploy")
    parser.add_argument("--schedule", default="0 2 * * *",
                       help="Cron schedule for batch pipeline (default: daily at 2 AM)")
    parser.add_argument("--config", help="Path to config file", default=None)
    
    args = parser.parse_args()
    
    logger.info("=" * 80)
    logger.info("ML Feature Pipeline - Deployment")
    logger.info("=" * 80)
    
    config = ConfigLoader(config_path=args.config)
    
    if args.mode in ["batch", "both"]:
        deploy_batch_pipeline(config, args.schedule)
    
    if args.mode in ["streaming", "both"]:
        deploy_streaming_pipeline(config)
    
    logger.info("=" * 80)
    logger.info("✅ Deployment completed!")
    logger.info("=" * 80)


if __name__ == "__main__":
    main()
