"""
Feature serving client for online and offline feature retrieval.

Handles reading features from Vertex AI Feature Store for ML training and inference.
"""

from typing import Dict, List, Optional, Any, Union
from google.cloud import aiplatform
from google.cloud.aiplatform import FeatureStore, EntityType
import pandas as pd
from datetime import datetime

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader

logger = get_logger(__name__)


class FeatureServingClient:
    """
    Client for serving features from Vertex AI Feature Store.
    
    Supports both online (low-latency) and offline (batch) feature retrieval.
    
    Example:
        >>> config = ConfigLoader()
        >>> client = FeatureServingClient(config)
        >>> 
        >>> # Online serving (for inference)
        >>> features = client.read_online_features(
        ...     entity_type_id="users",
        ...     entity_ids=["user_123"],
        ...     feature_ids=["total_purchases_30d", "avg_order_value_30d"]
        ... )
        >>> 
        >>> # Offline serving (for training)
        >>> training_data = client.read_offline_features(
        ...     entity_type_id="users",
        ...     entity_ids=["user_123", "user_456"],
        ...     feature_ids=["total_purchases_30d", "avg_order_value_30d"],
        ...     feature_timestamp=datetime(2026, 3, 15)
        ... )
    """
    
    def __init__(self, config: ConfigLoader):
        """
        Initialize feature serving client.
        
        Args:
            config: Configuration loader instance
        """
        self.config = config
        self.project_id = config.get_required("gcp.project_id")
        self.region = config.get_required("gcp.region")
        self.feature_store_id = config.get_required("vertex_ai.feature_store_id")
        
        # Initialize Vertex AI
        aiplatform.init(project=self.project_id, location=self.region)
        
        logger.info(f"Initialized Feature Serving client for {self.feature_store_id}")
    
    def read_online_features(
        self,
        entity_type_id: str,
        entity_ids: List[str],
        feature_ids: Optional[List[str]] = None
    ) -> pd.DataFrame:
        """
        Read features for online serving (low-latency).
        
        Returns the latest feature values for the specified entities.
        
        Args:
            entity_type_id: Entity type ID (e.g., 'users')
            entity_ids: List of entity IDs to retrieve features for
            feature_ids: List of feature IDs to retrieve (None = all features)
            
        Returns:
            DataFrame with entity IDs and feature values
            
        Example:
            >>> features = client.read_online_features(
            ...     entity_type_id="users",
            ...     entity_ids=["user_123", "user_456"],
            ...     feature_ids=["total_purchases_30d", "avg_order_value_30d"]
            ... )
        """
        logger.info(f"Reading online features for {len(entity_ids)} entities from {entity_type_id}")
        
        try:
            feature_store = FeatureStore(
                feature_store_name=self.feature_store_id,
                project=self.project_id,
                location=self.region
            )
            
            entity_type = feature_store.get_entity_type(entity_type_id)
            
            # Read features
            feature_values = entity_type.read(
                entity_ids=entity_ids,
                feature_ids=feature_ids
            )
            
            # Convert to DataFrame
            df = pd.DataFrame(feature_values)
            
            logger.info(f"Retrieved {len(df)} feature records with {len(df.columns)} features")
            return df
            
        except Exception as e:
            logger.error(f"Failed to read online features: {e}")
            raise
    
    def read_offline_features(
        self,
        entity_type_id: str,
        entity_ids: Optional[List[str]] = None,
        feature_ids: Optional[List[str]] = None,
        feature_timestamp: Optional[datetime] = None,
        output_destination: Optional[str] = None
    ) -> Union[pd.DataFrame, str]:
        """
        Read features for offline serving (batch, point-in-time correct).
        
        Returns historical feature values at a specific point in time.
        Useful for creating training datasets.
        
        Args:
            entity_type_id: Entity type ID
            entity_ids: List of entity IDs (None = all entities)
            feature_ids: List of feature IDs (None = all features)
            feature_timestamp: Point-in-time timestamp for features
            output_destination: BigQuery destination for results (e.g., 'project.dataset.table')
            
        Returns:
            DataFrame with features or BigQuery destination URI
            
        Example:
            >>> training_data = client.read_offline_features(
            ...     entity_type_id="users",
            ...     entity_ids=["user_123", "user_456"],
            ...     feature_ids=["total_purchases_30d", "avg_order_value_30d"],
            ...     feature_timestamp=datetime(2026, 3, 15)
            ... )
        """
        logger.info(f"Reading offline features from {entity_type_id}")
        
        try:
            feature_store = FeatureStore(
                feature_store_name=self.feature_store_id,
                project=self.project_id,
                location=self.region
            )
            
            entity_type = feature_store.get_entity_type(entity_type_id)
            
            # Prepare entity DataFrame
            if entity_ids:
                entity_df = pd.DataFrame({
                    'entity_id': entity_ids,
                    'timestamp': [feature_timestamp or datetime.utcnow()] * len(entity_ids)
                })
            else:
                # If no entity IDs specified, need to query from BigQuery
                logger.warning("No entity IDs specified. This may retrieve all entities.")
                entity_df = None
            
            # Batch read features
            if output_destination:
                # Write to BigQuery
                entity_type.batch_serve_to_bq(
                    bq_destination_output_uri=f"bq://{output_destination}",
                    serving_feature_ids=feature_ids or [],
                    read_instances_uri=entity_df,
                    sync=True
                )
                logger.info(f"Offline features written to BigQuery: {output_destination}")
                return output_destination
            else:
                # Return as DataFrame
                # Note: For large datasets, consider using BigQuery destination
                feature_values = entity_type.batch_serve_to_df(
                    serving_feature_ids=feature_ids or [],
                    read_instances=entity_df
                )
                
                logger.info(f"Retrieved {len(feature_values)} offline feature records")
                return feature_values
            
        except Exception as e:
            logger.error(f"Failed to read offline features: {e}")
            raise
    
    def get_feature_values(
        self,
        entity_type_id: str,
        entity_id: str,
        feature_ids: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """
        Get feature values for a single entity (convenience method).
        
        Args:
            entity_type_id: Entity type ID
            entity_id: Single entity ID
            feature_ids: List of feature IDs (None = all features)
            
        Returns:
            Dictionary with feature values
            
        Example:
            >>> features = client.get_feature_values(
            ...     entity_type_id="users",
            ...     entity_id="user_123",
            ...     feature_ids=["total_purchases_30d", "avg_order_value_30d"]
            ... )
            >>> print(features)
            {'total_purchases_30d': 5, 'avg_order_value_30d': 50.25}
        """
        df = self.read_online_features(
            entity_type_id=entity_type_id,
            entity_ids=[entity_id],
            feature_ids=feature_ids
        )
        
        if len(df) == 0:
            logger.warning(f"No features found for entity {entity_id}")
            return {}
        
        # Convert first row to dictionary
        features = df.iloc[0].to_dict()
        
        # Remove entity_id from features
        features.pop('entity_id', None)
        
        return features
    
    def batch_get_features(
        self,
        entity_type_id: str,
        entity_ids: List[str],
        feature_ids: Optional[List[str]] = None
    ) -> Dict[str, Dict[str, Any]]:
        """
        Get feature values for multiple entities.
        
        Args:
            entity_type_id: Entity type ID
            entity_ids: List of entity IDs
            feature_ids: List of feature IDs (None = all features)
            
        Returns:
            Dictionary mapping entity IDs to feature dictionaries
            
        Example:
            >>> features = client.batch_get_features(
            ...     entity_type_id="users",
            ...     entity_ids=["user_123", "user_456"],
            ...     feature_ids=["total_purchases_30d"]
            ... )
            >>> print(features)
            {
                'user_123': {'total_purchases_30d': 5},
                'user_456': {'total_purchases_30d': 12}
            }
        """
        df = self.read_online_features(
            entity_type_id=entity_type_id,
            entity_ids=entity_ids,
            feature_ids=feature_ids
        )
        
        # Convert to dictionary
        result = {}
        for _, row in df.iterrows():
            entity_id = row['entity_id']
            features = row.drop('entity_id').to_dict()
            result[entity_id] = features
        
        return result
    
    def create_training_dataset(
        self,
        entity_type_id: str,
        feature_ids: List[str],
        entity_ids: Optional[List[str]] = None,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        output_table: Optional[str] = None
    ) -> pd.DataFrame:
        """
        Create point-in-time correct training dataset.
        
        Args:
            entity_type_id: Entity type ID
            feature_ids: List of feature IDs to include
            entity_ids: List of entity IDs (None = all)
            start_date: Start date for training data
            end_date: End date for training data
            output_table: BigQuery table to write results (e.g., 'project.dataset.table')
            
        Returns:
            Training dataset DataFrame
        """
        logger.info(f"Creating training dataset for {entity_type_id}")
        
        # Use end_date as feature timestamp for point-in-time correctness
        feature_timestamp = end_date or datetime.utcnow()
        
        training_data = self.read_offline_features(
            entity_type_id=entity_type_id,
            entity_ids=entity_ids,
            feature_ids=feature_ids,
            feature_timestamp=feature_timestamp,
            output_destination=output_table
        )
        
        logger.info(f"Created training dataset with {len(training_data) if isinstance(training_data, pd.DataFrame) else 'N/A'} records")
        
        return training_data
    
    def get_feature_statistics(
        self,
        entity_type_id: str,
        feature_id: str
    ) -> Dict[str, Any]:
        """
        Get statistics for a feature.
        
        Args:
            entity_type_id: Entity type ID
            feature_id: Feature ID
            
        Returns:
            Dictionary with feature statistics
        """
        logger.info(f"Getting statistics for feature: {entity_type_id}.{feature_id}")
        
        try:
            feature_store = FeatureStore(
                feature_store_name=self.feature_store_id,
                project=self.project_id,
                location=self.region
            )
            
            entity_type = feature_store.get_entity_type(entity_type_id)
            feature = entity_type.get_feature(feature_id)
            
            # Get feature metadata
            stats = {
                'feature_id': feature_id,
                'value_type': feature.value_type,
                'description': feature.description,
                'create_time': feature.create_time,
                'update_time': feature.update_time
            }
            
            logger.info(f"Retrieved statistics for {feature_id}")
            return stats
            
        except Exception as e:
            logger.error(f"Failed to get feature statistics: {e}")
            raise
    
    def list_available_features(
        self,
        entity_type_id: str
    ) -> List[Dict[str, Any]]:
        """
        List all available features for an entity type.
        
        Args:
            entity_type_id: Entity type ID
            
        Returns:
            List of feature metadata dictionaries
        """
        logger.info(f"Listing available features for {entity_type_id}")
        
        try:
            feature_store = FeatureStore(
                feature_store_name=self.feature_store_id,
                project=self.project_id,
                location=self.region
            )
            
            entity_type = feature_store.get_entity_type(entity_type_id)
            features = entity_type.list_features()
            
            feature_list = []
            for feature in features:
                feature_list.append({
                    'feature_id': feature.name.split('/')[-1],
                    'value_type': feature.value_type,
                    'description': feature.description
                })
            
            logger.info(f"Found {len(feature_list)} features")
            return feature_list
            
        except Exception as e:
            logger.error(f"Failed to list features: {e}")
            raise
