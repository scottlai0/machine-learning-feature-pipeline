"""
Simple example of computing features locally.

This example demonstrates how to compute batch features for a small set of users.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader
from src.feature_engineering.batch_features import BatchFeatureComputer

logger = get_logger(__name__)


def main():
    """Compute features for sample users."""
    logger.info("=" * 80)
    logger.info("Simple Feature Computation Example")
    logger.info("=" * 80)
    
    # Load configuration
    config = ConfigLoader()
    
    # Initialize feature computer
    computer = BatchFeatureComputer(config)
    
    # Compute features for sample users
    logger.info("Computing user features...")
    
    # Example: Compute features for specific users
    sample_user_ids = ["user_001", "user_002", "user_003"]
    
    try:
        user_features = computer.compute_user_features(
            lookback_days=30,
            user_ids=sample_user_ids
        )
        
        logger.info(f"✅ Computed features for {len(user_features)} users")
        logger.info(f"Features computed: {list(user_features.columns)}")
        logger.info("")
        logger.info("Sample feature values:")
        logger.info(user_features.head().to_string())
        
        # Save to BigQuery
        logger.info("")
        logger.info("Saving features to BigQuery...")
        computer.save_features_to_bigquery(user_features, "user_features")
        logger.info("✅ Features saved successfully")
        
    except Exception as e:
        logger.error(f"❌ Feature computation failed: {e}")
        logger.info("")
        logger.info("Note: This example requires:")
        logger.info("1. Valid GCP credentials")
        logger.info("2. Source data in BigQuery (operational_data.users, operational_data.transactions)")
        logger.info("3. Proper configuration in config/config.yaml")
    
    logger.info("=" * 80)


if __name__ == "__main__":
    main()
