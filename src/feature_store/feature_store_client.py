"""
Vertex AI Feature Store client.

Handles operations for creating and managing Feature Store resources.
"""

from typing import Dict, List, Optional, Any
from google.cloud import aiplatform
from google.cloud.aiplatform import Feature, FeatureStore, EntityType
import pandas as pd
from datetime import datetime

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader

logger = get_logger(__name__)


class FeatureStoreClient:
    """
    Client for Vertex AI Feature Store operations.
    
    Handles creation, ingestion, and management of Feature Store resources.
    
    Example:
        >>> config = ConfigLoader()
        >>> client = FeatureStoreClient(config)
        >>> client.create_feature_store()
        >>> client.create_entity_type("users")
        >>> client.ingest_features(features_df, "users")
    """
    
    def __init__(self, config: ConfigLoader):
        """
        Initialize Feature Store client.
        
        Args:
            config: Configuration loader instance
        """
        self.config = config
        self.project_id = config.get_required("gcp.project_id")
        self.region = config.get_required("gcp.region")
        self.feature_store_id = config.get_required("vertex_ai.feature_store_id")
        
        # Initialize Vertex AI
        aiplatform.init(project=self.project_id, location=self.region)
        
        logger.info(f"Initialized Feature Store client for {self.feature_store_id}")
    
    def create_feature_store(
        self,
        online_serving_enabled: bool = True,
        exists_ok: bool = True
    ) -> FeatureStore:
        """
        Create Vertex AI Feature Store.
        
        Args:
            online_serving_enabled: Enable online serving
            exists_ok: Don't raise error if Feature Store exists
            
        Returns:
            Created FeatureStore instance
        """
        logger.info(f"Creating Feature Store: {self.feature_store_id}")
        
        try:
            # Check if Feature Store already exists
            try:
                feature_store = FeatureStore(
                    feature_store_name=self.feature_store_id,
                    project=self.project_id,
                    location=self.region
                )
                logger.info(f"Feature Store {self.feature_store_id} already exists")
                return feature_store
            except Exception:
                pass
            
            # Create new Feature Store
            feature_store = FeatureStore.create(
                feature_store_id=self.feature_store_id,
                online_store_fixed_node_count=1 if online_serving_enabled else 0,
                project=self.project_id,
                location=self.region,
                sync=True
            )
            
            logger.info(f"Successfully created Feature Store: {self.feature_store_id}")
            return feature_store
            
        except Exception as e:
            if exists_ok and "already exists" in str(e).lower():
                logger.info(f"Feature Store {self.feature_store_id} already exists")
                return self.get_feature_store()
            else:
                logger.error(f"Failed to create Feature Store: {e}")
                raise
    
    def get_feature_store(self) -> FeatureStore:
        """
        Get existing Feature Store.
        
        Returns:
            FeatureStore instance
        """
        try:
            feature_store = FeatureStore(
                feature_store_name=self.feature_store_id,
                project=self.project_id,
                location=self.region
            )
            return feature_store
        except Exception as e:
            logger.error(f"Failed to get Feature Store {self.feature_store_id}: {e}")
            raise
    
    def create_entity_type(
        self,
        entity_type_id: str,
        description: Optional[str] = None,
        exists_ok: bool = True
    ) -> EntityType:
        """
        Create entity type in Feature Store.
        
        Args:
            entity_type_id: Entity type ID (e.g., 'users', 'products')
            description: Entity type description
            exists_ok: Don't raise error if entity type exists
            
        Returns:
            Created EntityType instance
        """
        logger.info(f"Creating entity type: {entity_type_id}")
        
        try:
            feature_store = self.get_feature_store()
            
            # Check if entity type already exists
            try:
                entity_type = feature_store.get_entity_type(entity_type_id)
                logger.info(f"Entity type {entity_type_id} already exists")
                return entity_type
            except Exception:
                pass
            
            # Create new entity type
            entity_type = feature_store.create_entity_type(
                entity_type_id=entity_type_id,
                description=description or f"Entity type for {entity_type_id}",
                sync=True
            )
            
            logger.info(f"Successfully created entity type: {entity_type_id}")
            return entity_type
            
        except Exception as e:
            if exists_ok and "already exists" in str(e).lower():
                logger.info(f"Entity type {entity_type_id} already exists")
                return self.get_entity_type(entity_type_id)
            else:
                logger.error(f"Failed to create entity type {entity_type_id}: {e}")
                raise
    
    def get_entity_type(self, entity_type_id: str) -> EntityType:
        """
        Get existing entity type.
        
        Args:
            entity_type_id: Entity type ID
            
        Returns:
            EntityType instance
        """
        try:
            feature_store = self.get_feature_store()
            entity_type = feature_store.get_entity_type(entity_type_id)
            return entity_type
        except Exception as e:
            logger.error(f"Failed to get entity type {entity_type_id}: {e}")
            raise
    
    def create_feature(
        self,
        entity_type_id: str,
        feature_id: str,
        value_type: str,
        description: Optional[str] = None,
        exists_ok: bool = True
    ) -> Feature:
        """
        Create feature in entity type.
        
        Args:
            entity_type_id: Entity type ID
            feature_id: Feature ID
            value_type: Feature value type (BOOL, DOUBLE, INT64, STRING, etc.)
            description: Feature description
            exists_ok: Don't raise error if feature exists
            
        Returns:
            Created Feature instance
        """
        logger.info(f"Creating feature: {entity_type_id}.{feature_id}")
        
        try:
            entity_type = self.get_entity_type(entity_type_id)
            
            # Check if feature already exists
            try:
                feature = entity_type.get_feature(feature_id)
                logger.info(f"Feature {feature_id} already exists")
                return feature
            except Exception:
                pass
            
            # Create new feature
            feature = entity_type.create_feature(
                feature_id=feature_id,
                value_type=value_type,
                description=description or f"Feature {feature_id}",
                sync=True
            )
            
            logger.info(f"Successfully created feature: {entity_type_id}.{feature_id}")
            return feature
            
        except Exception as e:
            if exists_ok and "already exists" in str(e).lower():
                logger.info(f"Feature {feature_id} already exists")
                return self.get_entity_type(entity_type_id).get_feature(feature_id)
            else:
                logger.error(f"Failed to create feature {feature_id}: {e}")
                raise
    
    def batch_create_features(
        self,
        entity_type_id: str,
        features: List[Dict[str, str]],
        exists_ok: bool = True
    ) -> List[Feature]:
        """
        Create multiple features in batch.
        
        Args:
            entity_type_id: Entity type ID
            features: List of feature definitions with 'feature_id', 'value_type', 'description'
            exists_ok: Don't raise error if features exist
            
        Returns:
            List of created Feature instances
        """
        logger.info(f"Creating {len(features)} features for entity type {entity_type_id}")
        
        created_features = []
        
        for feature_def in features:
            try:
                feature = self.create_feature(
                    entity_type_id=entity_type_id,
                    feature_id=feature_def['feature_id'],
                    value_type=feature_def['value_type'],
                    description=feature_def.get('description'),
                    exists_ok=exists_ok
                )
                created_features.append(feature)
            except Exception as e:
                logger.error(f"Failed to create feature {feature_def['feature_id']}: {e}")
                if not exists_ok:
                    raise
        
        logger.info(f"Successfully created {len(created_features)} features")
        return created_features
    
    def ingest_features(
        self,
        features_df: pd.DataFrame,
        entity_type_id: str,
        entity_id_field: str = "entity_id",
        feature_time_field: str = "feature_timestamp",
        batch_size: int = 1000
    ):
        """
        Ingest features into Feature Store.
        
        Args:
            features_df: DataFrame with features
            entity_type_id: Entity type ID
            entity_id_field: Column name for entity ID
            feature_time_field: Column name for feature timestamp
            batch_size: Batch size for ingestion
        """
        logger.info(f"Ingesting {len(features_df)} feature records to {entity_type_id}")
        
        try:
            entity_type = self.get_entity_type(entity_type_id)
            
            # Prepare data for ingestion
            # Convert DataFrame to required format
            feature_ids = [col for col in features_df.columns 
                          if col not in [entity_id_field, feature_time_field, 'computed_at']]
            
            # Batch ingestion
            for i in range(0, len(features_df), batch_size):
                batch_df = features_df.iloc[i:i+batch_size]
                
                logger.info(f"Ingesting batch {i//batch_size + 1} ({len(batch_df)} records)")
                
                # Import features using batch import
                entity_type.ingest_from_df(
                    feature_ids=feature_ids,
                    feature_time=feature_time_field,
                    df_source=batch_df,
                    entity_id_field=entity_id_field
                )
            
            logger.info(f"Successfully ingested features to {entity_type_id}")
            
        except Exception as e:
            logger.error(f"Failed to ingest features: {e}")
            raise
    
    def batch_ingest_from_bigquery(
        self,
        entity_type_id: str,
        bigquery_source_uri: str,
        entity_id_field: str = "entity_id",
        feature_time_field: str = "feature_timestamp",
        feature_ids: Optional[List[str]] = None
    ):
        """
        Batch ingest features from BigQuery.
        
        Args:
            entity_type_id: Entity type ID
            bigquery_source_uri: BigQuery source URI (e.g., 'bq://project.dataset.table')
            entity_id_field: Column name for entity ID
            feature_time_field: Column name for feature timestamp
            feature_ids: List of feature IDs to ingest (None = all)
        """
        logger.info(f"Batch ingesting features from BigQuery to {entity_type_id}")
        
        try:
            entity_type = self.get_entity_type(entity_type_id)
            
            # Start batch ingestion job
            entity_type.ingest_from_bq(
                feature_ids=feature_ids or [],
                feature_time=feature_time_field,
                bq_source_uri=bigquery_source_uri,
                entity_id_field=entity_id_field,
                sync=True
            )
            
            logger.info(f"Successfully completed batch ingestion from BigQuery")
            
        except Exception as e:
            logger.error(f"Failed to batch ingest from BigQuery: {e}")
            raise
    
    def list_features(self, entity_type_id: str) -> List[Feature]:
        """
        List all features in an entity type.
        
        Args:
            entity_type_id: Entity type ID
            
        Returns:
            List of Feature instances
        """
        try:
            entity_type = self.get_entity_type(entity_type_id)
            features = entity_type.list_features()
            
            logger.info(f"Found {len(features)} features in {entity_type_id}")
            return features
            
        except Exception as e:
            logger.error(f"Failed to list features: {e}")
            raise
    
    def delete_feature(self, entity_type_id: str, feature_id: str):
        """
        Delete a feature.
        
        Args:
            entity_type_id: Entity type ID
            feature_id: Feature ID to delete
        """
        logger.info(f"Deleting feature: {entity_type_id}.{feature_id}")
        
        try:
            entity_type = self.get_entity_type(entity_type_id)
            feature = entity_type.get_feature(feature_id)
            feature.delete(sync=True)
            
            logger.info(f"Successfully deleted feature: {feature_id}")
            
        except Exception as e:
            logger.error(f"Failed to delete feature {feature_id}: {e}")
            raise
