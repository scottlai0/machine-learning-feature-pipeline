"""
Example of reading and writing features to/from Feature Store.

Demonstrates online and offline feature serving.
"""

import sys
from pathlib import Path
import argparse
import pandas as pd
from datetime import datetime

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader
from src.feature_store.feature_store_client import FeatureStoreClient
from src.feature_store.feature_serving import FeatureServingClient

logger = get_logger(__name__)


def write_features_example(config: ConfigLoader):
    """Example: Write features to Feature Store."""
    logger.info("Writing features to Feature Store...")
    
    # Create sample features
    sample_features = pd.DataFrame({
        'user_id': ['user_001', 'user_002', 'user_003'],
        'total_purchases_30d': [5, 12, 3],
        'total_spend_30d': [250.50, 580.25, 125.00],
        'avg_order_value_30d': [50.10, 48.35, 41.67],
        'days_since_last_purchase': [3, 1, 15],
        'purchase_frequency_score': [75.0, 100.0, 50.0],
        'feature_timestamp': [datetime.utcnow()] * 3
    })
    
    # Write to Feature Store
    fs_client = FeatureStoreClient(config)
    
    try:
        fs_client.ingest_features(
            features_df=sample_features,
            entity_type_id="users",
            entity_id_field="user_id"
        )
        logger.info("✅ Successfully wrote features to Feature Store")
    except Exception as e:
        logger.error(f"❌ Failed to write features: {e}")


def read_features_example(config: ConfigLoader):
    """Example: Read features from Feature Store."""
    logger.info("Reading features from Feature Store...")
    
    serving_client = FeatureServingClient(config)
    
    try:
        # Online serving (for inference)
        features = serving_client.get_feature_values(
            entity_type_id="users",
            entity_id="user_001",
            feature_ids=["total_purchases_30d", "avg_order_value_30d", "purchase_frequency_score"]
        )
        
        logger.info("✅ Retrieved features:")
        for feature_name, value in features.items():
            logger.info(f"  {feature_name}: {value}")
        
    except Exception as e:
        logger.error(f"❌ Failed to read features: {e}")


def main():
    """Main example function."""
    parser = argparse.ArgumentParser(description="Feature Store serving example")
    parser.add_argument("--mode", choices=["read", "write", "both"], default="both",
                       help="Operation mode")
    
    args = parser.parse_args()
    
    logger.info("=" * 80)
    logger.info("Feature Store Serving Example")
    logger.info("=" * 80)
    
    config = ConfigLoader()
    
    if args.mode in ["write", "both"]:
        write_features_example(config)
        logger.info("")
    
    if args.mode in ["read", "both"]:
        read_features_example(config)
    
    logger.info("=" * 80)


if __name__ == "__main__":
    main()
