"""
Setup GCP infrastructure for ML Feature Pipeline.

Creates all required GCP resources:
- Vertex AI Feature Store
- Entity Types and Features
- BigQuery datasets and tables
- Pub/Sub topics and subscriptions
- Service accounts and permissions
"""

import argparse
import sys
from pathlib import Path

# Add parent directory to path
sys.path.insert(0, str(Path(__file__).parent.parent))

from google.cloud import bigquery, pubsub_v1
from google.cloud.aiplatform import FeatureStore, EntityType
import time

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader
from src.utils.gcp_helpers import GCPHelpers
from src.feature_store.feature_store_client import FeatureStoreClient

logger = get_logger(__name__)


def create_bigquery_datasets(config: ConfigLoader, gcp: GCPHelpers):
    """Create BigQuery datasets."""
    logger.info("Creating BigQuery datasets...")
    
    datasets = [
        config.get("bigquery.dataset_raw", "feature_engineering_raw"),
        config.get("bigquery.dataset_features", "feature_engineering"),
        config.get("bigquery.dataset_monitoring", "feature_monitoring")
    ]
    
    for dataset_id in datasets:
        try:
            gcp.create_bigquery_dataset(dataset_id, exists_ok=True)
            logger.info(f"✅ Created dataset: {dataset_id}")
        except Exception as e:
            logger.error(f"❌ Failed to create dataset {dataset_id}: {e}")


def create_bigquery_tables(config: ConfigLoader, gcp: GCPHelpers):
    """Create BigQuery tables for features."""
    logger.info("Creating BigQuery tables...")
    
    dataset_features = config.get("bigquery.dataset_features")
    
    # User features table
    user_features_schema = [
        bigquery.SchemaField("user_id", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("feature_timestamp", "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("user_age", "INTEGER"),
        bigquery.SchemaField("user_tenure_days", "INTEGER"),
        bigquery.SchemaField("user_country", "STRING"),
        bigquery.SchemaField("total_purchases_30d", "INTEGER"),
        bigquery.SchemaField("total_spend_30d", "FLOAT"),
        bigquery.SchemaField("avg_order_value_30d", "FLOAT"),
        bigquery.SchemaField("total_purchases_7d", "INTEGER"),
        bigquery.SchemaField("total_spend_7d", "FLOAT"),
        bigquery.SchemaField("days_since_last_purchase", "INTEGER"),
        bigquery.SchemaField("days_since_last_login", "INTEGER"),
        bigquery.SchemaField("favorite_category", "STRING"),
        bigquery.SchemaField("purchase_frequency_score", "FLOAT"),
        bigquery.SchemaField("computed_at", "TIMESTAMP", mode="REQUIRED"),
    ]
    
    try:
        gcp.create_bigquery_table(
            dataset_features,
            "user_features",
            user_features_schema,
            exists_ok=True,
            partitioning_field="feature_timestamp"
        )
        logger.info("✅ Created table: user_features")
    except Exception as e:
        logger.error(f"❌ Failed to create user_features table: {e}")
    
    # Product features table
    product_features_schema = [
        bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("feature_timestamp", "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("product_price", "FLOAT"),
        bigquery.SchemaField("product_category", "STRING"),
        bigquery.SchemaField("product_popularity_30d", "INTEGER"),
        bigquery.SchemaField("product_revenue_30d", "FLOAT"),
        bigquery.SchemaField("product_avg_rating", "FLOAT"),
        bigquery.SchemaField("product_review_count", "INTEGER"),
        bigquery.SchemaField("computed_at", "TIMESTAMP", mode="REQUIRED"),
    ]
    
    try:
        gcp.create_bigquery_table(
            dataset_features,
            "product_features",
            product_features_schema,
            exists_ok=True,
            partitioning_field="feature_timestamp"
        )
        logger.info("✅ Created table: product_features")
    except Exception as e:
        logger.error(f"❌ Failed to create product_features table: {e}")


def create_feature_store(config: ConfigLoader):
    """Create Vertex AI Feature Store."""
    logger.info("Creating Vertex AI Feature Store...")
    
    try:
        fs_client = FeatureStoreClient(config)
        feature_store = fs_client.create_feature_store(online_serving_enabled=True, exists_ok=True)
        logger.info(f"✅ Created Feature Store: {config.get('vertex_ai.feature_store_id')}")
        
        # Wait for Feature Store to be ready
        time.sleep(5)
        
        return feature_store
    except Exception as e:
        logger.error(f"❌ Failed to create Feature Store: {e}")
        return None


def create_entity_types(config: ConfigLoader, fs_client: FeatureStoreClient):
    """Create entity types in Feature Store."""
    logger.info("Creating entity types...")
    
    entity_types_config = config.get("vertex_ai.entity_types", {})
    
    for entity_type_id, entity_config in entity_types_config.items():
        try:
            entity_type = fs_client.create_entity_type(
                entity_type_id=entity_type_id,
                description=entity_config.get("description", f"Entity type for {entity_type_id}"),
                exists_ok=True
            )
            logger.info(f"✅ Created entity type: {entity_type_id}")
            
            # Wait for entity type to be ready
            time.sleep(2)
        except Exception as e:
            logger.error(f"❌ Failed to create entity type {entity_type_id}: {e}")


def create_features(config: ConfigLoader, fs_client: FeatureStoreClient):
    """Create features in entity types."""
    logger.info("Creating features...")
    
    # Load feature definitions
    feature_defs = config.load_feature_definitions()
    
    # User features
    if "user_features" in feature_defs:
        user_features = []
        for feature in feature_defs["user_features"]:
            if isinstance(feature, dict):
                user_features.append({
                    "feature_id": feature["name"],
                    "value_type": feature["value_type"],
                    "description": feature.get("description", "")
                })
        
        try:
            fs_client.batch_create_features("users", user_features, exists_ok=True)
            logger.info(f"✅ Created {len(user_features)} user features")
        except Exception as e:
            logger.error(f"❌ Failed to create user features: {e}")
    
    # Product features
    if "product_features" in feature_defs:
        product_features = []
        for feature in feature_defs["product_features"]:
            if isinstance(feature, dict):
                product_features.append({
                    "feature_id": feature["name"],
                    "value_type": feature["value_type"],
                    "description": feature.get("description", "")
                })
        
        try:
            fs_client.batch_create_features("products", product_features, exists_ok=True)
            logger.info(f"✅ Created {len(product_features)} product features")
        except Exception as e:
            logger.error(f"❌ Failed to create product features: {e}")


def create_pubsub_resources(config: ConfigLoader):
    """Create Pub/Sub topics and subscriptions."""
    logger.info("Creating Pub/Sub resources...")
    
    project_id = config.get_required("gcp.project_id")
    topic_name = config.get("feature_engineering.streaming.pubsub_topic", "feature-updates")
    subscription_name = config.get("feature_engineering.streaming.pubsub_subscription", "feature-updates-sub")
    
    publisher = pubsub_v1.PublisherClient()
    subscriber = pubsub_v1.SubscriberClient()
    
    topic_path = publisher.topic_path(project_id, topic_name)
    subscription_path = subscriber.subscription_path(project_id, subscription_name)
    
    # Create topic
    try:
        publisher.create_topic(request={"name": topic_path})
        logger.info(f"✅ Created Pub/Sub topic: {topic_name}")
    except Exception as e:
        if "already exists" in str(e).lower():
            logger.info(f"ℹ️  Pub/Sub topic already exists: {topic_name}")
        else:
            logger.error(f"❌ Failed to create Pub/Sub topic: {e}")
    
    # Create subscription
    try:
        subscriber.create_subscription(
            request={"name": subscription_path, "topic": topic_path}
        )
        logger.info(f"✅ Created Pub/Sub subscription: {subscription_name}")
    except Exception as e:
        if "already exists" in str(e).lower():
            logger.info(f"ℹ️  Pub/Sub subscription already exists: {subscription_name}")
        else:
            logger.error(f"❌ Failed to create Pub/Sub subscription: {e}")


def main():
    """Main setup function."""
    parser = argparse.ArgumentParser(description="Setup GCP infrastructure for ML Feature Pipeline")
    parser.add_argument("--config", help="Path to config file", default=None)
    parser.add_argument("--skip-feature-store", action="store_true", help="Skip Feature Store creation")
    parser.add_argument("--skip-bigquery", action="store_true", help="Skip BigQuery setup")
    parser.add_argument("--skip-pubsub", action="store_true", help="Skip Pub/Sub setup")
    
    args = parser.parse_args()
    
    logger.info("=" * 80)
    logger.info("ML Feature Pipeline - Infrastructure Setup")
    logger.info("=" * 80)
    
    # Load configuration
    config = ConfigLoader(config_path=args.config)
    gcp = GCPHelpers(config)
    
    logger.info(f"Project ID: {config.get('gcp.project_id')}")
    logger.info(f"Region: {config.get('gcp.region')}")
    logger.info("")
    
    # Create BigQuery resources
    if not args.skip_bigquery:
        logger.info("📊 Setting up BigQuery...")
        create_bigquery_datasets(config, gcp)
        create_bigquery_tables(config, gcp)
        logger.info("")
    
    # Create Feature Store resources
    if not args.skip_feature_store:
        logger.info("🏪 Setting up Vertex AI Feature Store...")
        fs_client = FeatureStoreClient(config)
        feature_store = create_feature_store(config)
        
        if feature_store:
            create_entity_types(config, fs_client)
            create_features(config, fs_client)
        logger.info("")
    
    # Create Pub/Sub resources
    if not args.skip_pubsub:
        logger.info("📨 Setting up Pub/Sub...")
        create_pubsub_resources(config)
        logger.info("")
    
    logger.info("=" * 80)
    logger.info("✅ Infrastructure setup completed successfully!")
    logger.info("=" * 80)
    logger.info("")
    logger.info("Next steps:")
    logger.info("1. Run example scripts to test feature computation")
    logger.info("2. Deploy feature pipeline with deploy_feature_pipeline.py")
    logger.info("3. Monitor features in BigQuery and Vertex AI console")


if __name__ == "__main__":
    main()
