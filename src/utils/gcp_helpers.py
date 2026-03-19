"""
GCP helper utilities for ML Feature Pipeline.

Provides helper functions for interacting with Google Cloud Platform services.
"""

from typing import Any, Dict, List, Optional
from google.cloud import bigquery, storage
from google.cloud.aiplatform import Feature, FeatureStore, EntityType
from google.api_core import retry
import pandas as pd

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader

logger = get_logger(__name__)


class GCPHelpers:
    """
    Helper class for GCP operations.
    
    Example:
        >>> config = ConfigLoader()
        >>> gcp = GCPHelpers(config)
        >>> df = gcp.query_bigquery("SELECT * FROM dataset.table LIMIT 10")
    """
    
    def __init__(self, config: ConfigLoader):
        """
        Initialize GCP helpers.
        
        Args:
            config: Configuration loader instance
        """
        self.config = config
        self.project_id = config.get_required("gcp.project_id")
        self.region = config.get_required("gcp.region")
        
        # Initialize clients lazily
        self._bq_client = None
        self._storage_client = None
    
    @property
    def bq_client(self) -> bigquery.Client:
        """Get BigQuery client (lazy initialization)."""
        if self._bq_client is None:
            self._bq_client = bigquery.Client(project=self.project_id)
            logger.info(f"Initialized BigQuery client for project: {self.project_id}")
        return self._bq_client
    
    @property
    def storage_client(self) -> storage.Client:
        """Get Cloud Storage client (lazy initialization)."""
        if self._storage_client is None:
            self._storage_client = storage.Client(project=self.project_id)
            logger.info(f"Initialized Cloud Storage client for project: {self.project_id}")
        return self._storage_client
    
    def query_bigquery(
        self,
        query: str,
        params: Optional[List[bigquery.ScalarQueryParameter]] = None,
        to_dataframe: bool = True
    ) -> Any:
        """
        Execute BigQuery query.
        
        Args:
            query: SQL query to execute
            params: Query parameters for parameterized queries
            to_dataframe: Whether to return results as pandas DataFrame
            
        Returns:
            Query results as DataFrame or RowIterator
            
        Example:
            >>> query = "SELECT * FROM `project.dataset.table` WHERE date = @date"
            >>> params = [bigquery.ScalarQueryParameter("date", "DATE", "2026-03-19")]
            >>> df = gcp.query_bigquery(query, params)
        """
        job_config = bigquery.QueryJobConfig()
        if params:
            job_config.query_parameters = params
        
        logger.info(f"Executing BigQuery query: {query[:100]}...")
        
        try:
            query_job = self.bq_client.query(query, job_config=job_config)
            results = query_job.result()
            
            if to_dataframe:
                df = results.to_dataframe()
                logger.info(f"Query returned {len(df)} rows")
                return df
            else:
                return results
        except Exception as e:
            logger.error(f"BigQuery query failed: {e}")
            raise
    
    def create_bigquery_dataset(
        self,
        dataset_id: str,
        location: Optional[str] = None,
        exists_ok: bool = True
    ) -> bigquery.Dataset:
        """
        Create BigQuery dataset.
        
        Args:
            dataset_id: Dataset ID
            location: Dataset location (default: from config)
            exists_ok: Don't raise error if dataset exists
            
        Returns:
            Created dataset
        """
        location = location or self.region
        dataset_ref = f"{self.project_id}.{dataset_id}"
        
        dataset = bigquery.Dataset(dataset_ref)
        dataset.location = location
        
        try:
            dataset = self.bq_client.create_dataset(dataset, exists_ok=exists_ok)
            logger.info(f"Created BigQuery dataset: {dataset_ref}")
            return dataset
        except Exception as e:
            logger.error(f"Failed to create dataset {dataset_ref}: {e}")
            raise
    
    def create_bigquery_table(
        self,
        dataset_id: str,
        table_id: str,
        schema: List[bigquery.SchemaField],
        exists_ok: bool = True,
        partitioning_field: Optional[str] = None
    ) -> bigquery.Table:
        """
        Create BigQuery table.
        
        Args:
            dataset_id: Dataset ID
            table_id: Table ID
            schema: Table schema
            exists_ok: Don't raise error if table exists
            partitioning_field: Field to partition by (typically a DATE/TIMESTAMP field)
            
        Returns:
            Created table
        """
        table_ref = f"{self.project_id}.{dataset_id}.{table_id}"
        table = bigquery.Table(table_ref, schema=schema)
        
        # Add partitioning if specified
        if partitioning_field:
            table.time_partitioning = bigquery.TimePartitioning(
                field=partitioning_field,
                type_=bigquery.TimePartitioningType.DAY
            )
        
        try:
            table = self.bq_client.create_table(table, exists_ok=exists_ok)
            logger.info(f"Created BigQuery table: {table_ref}")
            return table
        except Exception as e:
            logger.error(f"Failed to create table {table_ref}: {e}")
            raise
    
    def load_dataframe_to_bigquery(
        self,
        df: pd.DataFrame,
        dataset_id: str,
        table_id: str,
        write_disposition: str = "WRITE_APPEND"
    ) -> bigquery.LoadJob:
        """
        Load pandas DataFrame to BigQuery.
        
        Args:
            df: DataFrame to load
            dataset_id: Target dataset ID
            table_id: Target table ID
            write_disposition: Write disposition (WRITE_APPEND, WRITE_TRUNCATE, WRITE_EMPTY)
            
        Returns:
            Load job
        """
        table_ref = f"{self.project_id}.{dataset_id}.{table_id}"
        
        job_config = bigquery.LoadJobConfig(
            write_disposition=write_disposition,
            autodetect=True
        )
        
        logger.info(f"Loading {len(df)} rows to {table_ref}")
        
        try:
            job = self.bq_client.load_table_from_dataframe(
                df, table_ref, job_config=job_config
            )
            job.result()  # Wait for job to complete
            logger.info(f"Successfully loaded data to {table_ref}")
            return job
        except Exception as e:
            logger.error(f"Failed to load data to {table_ref}: {e}")
            raise
    
    def upload_to_gcs(
        self,
        bucket_name: str,
        blob_name: str,
        data: Any,
        content_type: str = "application/octet-stream"
    ) -> str:
        """
        Upload data to Google Cloud Storage.
        
        Args:
            bucket_name: GCS bucket name
            blob_name: Blob name (path in bucket)
            data: Data to upload (bytes, string, or file-like object)
            content_type: Content type
            
        Returns:
            GCS URI of uploaded file
        """
        bucket = self.storage_client.bucket(bucket_name)
        blob = bucket.blob(blob_name)
        
        logger.info(f"Uploading to gs://{bucket_name}/{blob_name}")
        
        try:
            if isinstance(data, str):
                blob.upload_from_string(data, content_type=content_type)
            elif isinstance(data, bytes):
                blob.upload_from_string(data, content_type=content_type)
            else:
                blob.upload_from_file(data, content_type=content_type)
            
            gcs_uri = f"gs://{bucket_name}/{blob_name}"
            logger.info(f"Successfully uploaded to {gcs_uri}")
            return gcs_uri
        except Exception as e:
            logger.error(f"Failed to upload to GCS: {e}")
            raise
    
    def download_from_gcs(
        self,
        bucket_name: str,
        blob_name: str,
        destination_path: Optional[str] = None
    ) -> Any:
        """
        Download data from Google Cloud Storage.
        
        Args:
            bucket_name: GCS bucket name
            blob_name: Blob name (path in bucket)
            destination_path: Local file path to save to (if None, returns bytes)
            
        Returns:
            Downloaded data as bytes (if destination_path is None)
        """
        bucket = self.storage_client.bucket(bucket_name)
        blob = bucket.blob(blob_name)
        
        logger.info(f"Downloading from gs://{bucket_name}/{blob_name}")
        
        try:
            if destination_path:
                blob.download_to_filename(destination_path)
                logger.info(f"Downloaded to {destination_path}")
                return destination_path
            else:
                data = blob.download_as_bytes()
                logger.info(f"Downloaded {len(data)} bytes")
                return data
        except Exception as e:
            logger.error(f"Failed to download from GCS: {e}")
            raise
    
    def get_feature_store(self, feature_store_id: str) -> FeatureStore:
        """
        Get Vertex AI Feature Store.
        
        Args:
            feature_store_id: Feature Store ID
            
        Returns:
            FeatureStore instance
        """
        try:
            feature_store = FeatureStore(
                feature_store_name=feature_store_id,
                project=self.project_id,
                location=self.region
            )
            logger.info(f"Retrieved Feature Store: {feature_store_id}")
            return feature_store
        except Exception as e:
            logger.error(f"Failed to get Feature Store {feature_store_id}: {e}")
            raise
    
    def get_entity_type(
        self,
        feature_store_id: str,
        entity_type_id: str
    ) -> EntityType:
        """
        Get Vertex AI Entity Type.
        
        Args:
            feature_store_id: Feature Store ID
            entity_type_id: Entity Type ID
            
        Returns:
            EntityType instance
        """
        try:
            entity_type = EntityType(
                entity_type_name=entity_type_id,
                featurestore_id=feature_store_id,
                project=self.project_id,
                location=self.region
            )
            logger.info(f"Retrieved Entity Type: {entity_type_id}")
            return entity_type
        except Exception as e:
            logger.error(f"Failed to get Entity Type {entity_type_id}: {e}")
            raise
    
    def table_exists(self, dataset_id: str, table_id: str) -> bool:
        """
        Check if BigQuery table exists.
        
        Args:
            dataset_id: Dataset ID
            table_id: Table ID
            
        Returns:
            True if table exists
        """
        table_ref = f"{self.project_id}.{dataset_id}.{table_id}"
        
        try:
            self.bq_client.get_table(table_ref)
            return True
        except Exception:
            return False
    
    def dataset_exists(self, dataset_id: str) -> bool:
        """
        Check if BigQuery dataset exists.
        
        Args:
            dataset_id: Dataset ID
            
        Returns:
            True if dataset exists
        """
        dataset_ref = f"{self.project_id}.{dataset_id}"
        
        try:
            self.bq_client.get_dataset(dataset_ref)
            return True
        except Exception:
            return False
