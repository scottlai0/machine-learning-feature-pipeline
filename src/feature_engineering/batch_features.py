"""
Batch feature computation module.

Computes features in batch mode (daily/scheduled) from BigQuery data sources.
"""

from typing import Dict, List, Optional, Any
import pandas as pd
from datetime import datetime, timedelta
from google.cloud import bigquery

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader
from src.utils.gcp_helpers import GCPHelpers
from src.feature_engineering.feature_transforms import FeatureTransforms

logger = get_logger(__name__)


class BatchFeatureComputer:
    """
    Batch feature computation engine.
    
    Computes features from BigQuery tables on a scheduled basis.
    Ensures point-in-time correctness for training data.
    
    Example:
        >>> config = ConfigLoader()
        >>> computer = BatchFeatureComputer(config)
        >>> user_features = computer.compute_user_features(lookback_days=30)
        >>> computer.save_features_to_bigquery(user_features, "user_features")
    """
    
    def __init__(self, config: ConfigLoader):
        """
        Initialize batch feature computer.
        
        Args:
            config: Configuration loader instance
        """
        self.config = config
        self.gcp = GCPHelpers(config)
        self.transforms = FeatureTransforms()
        
        self.project_id = config.get_required("gcp.project_id")
        self.dataset_features = config.get_required("bigquery.dataset_features")
        
        # Load feature definitions
        self.feature_definitions = config.load_feature_definitions()
    
    def compute_user_features(
        self,
        lookback_days: int = 90,
        user_ids: Optional[List[str]] = None,
        feature_timestamp: Optional[datetime] = None
    ) -> pd.DataFrame:
        """
        Compute user-level features.
        
        Args:
            lookback_days: Number of days to look back for feature computation
            user_ids: Specific user IDs to compute features for (None = all users)
            feature_timestamp: Timestamp for point-in-time correctness
            
        Returns:
            DataFrame with user features
        """
        if feature_timestamp is None:
            feature_timestamp = datetime.utcnow()
        
        logger.info(f"Computing user features with lookback={lookback_days} days")
        
        # Get user demographic features
        user_demo = self._compute_user_demographics(user_ids, feature_timestamp)
        
        # Get transaction-based features
        user_transactions_30d = self._compute_user_transaction_features(
            user_ids, feature_timestamp, window_days=30
        )
        user_transactions_7d = self._compute_user_transaction_features(
            user_ids, feature_timestamp, window_days=7
        )
        
        # Get recency features
        user_recency = self._compute_user_recency_features(user_ids, feature_timestamp)
        
        # Get behavioral features
        user_behavior = self._compute_user_behavioral_features(
            user_ids, feature_timestamp, window_days=90
        )
        
        # Merge all features
        user_features = user_demo
        
        for df in [user_transactions_30d, user_transactions_7d, user_recency, user_behavior]:
            if df is not None and not df.empty:
                user_features = user_features.merge(df, on='user_id', how='left')
        
        # Add metadata
        user_features['feature_timestamp'] = feature_timestamp
        user_features['computed_at'] = datetime.utcnow()
        
        logger.info(f"Computed {len(user_features)} user feature records with {len(user_features.columns)} features")
        
        return user_features
    
    def _compute_user_demographics(
        self,
        user_ids: Optional[List[str]],
        feature_timestamp: datetime
    ) -> pd.DataFrame:
        """Compute user demographic features."""
        query = f"""
        SELECT
            user_id,
            DATE_DIFF(CURRENT_DATE(), birth_date, YEAR) AS user_age,
            DATE_DIFF(CURRENT_DATE(), registration_date, DAY) AS user_tenure_days,
            country_code AS user_country
        FROM `{self.project_id}.{self.config.get('bigquery.source_tables.users', 'operational_data.users')}`
        WHERE registration_date <= @feature_timestamp
        """
        
        if user_ids:
            query += " AND user_id IN UNNEST(@user_ids)"
        
        params = [
            bigquery.ScalarQueryParameter("feature_timestamp", "TIMESTAMP", feature_timestamp)
        ]
        
        if user_ids:
            params.append(bigquery.ArrayQueryParameter("user_ids", "STRING", user_ids))
        
        df = self.gcp.query_bigquery(query, params)
        logger.info(f"Computed demographic features for {len(df)} users")
        
        return df
    
    def _compute_user_transaction_features(
        self,
        user_ids: Optional[List[str]],
        feature_timestamp: datetime,
        window_days: int = 30
    ) -> pd.DataFrame:
        """Compute transaction-based features for a time window."""
        query = f"""
        SELECT
            user_id,
            COUNT(DISTINCT transaction_id) AS total_purchases_{window_days}d,
            SUM(amount) AS total_spend_{window_days}d,
            AVG(amount) AS avg_order_value_{window_days}d
        FROM `{self.project_id}.{self.config.get('bigquery.source_tables.transactions', 'operational_data.transactions')}`
        WHERE transaction_date >= DATE_SUB(DATE(@feature_timestamp), INTERVAL {window_days} DAY)
            AND transaction_date < DATE(@feature_timestamp)
            AND status = 'completed'
        """
        
        if user_ids:
            query += " AND user_id IN UNNEST(@user_ids)"
        
        query += " GROUP BY user_id"
        
        params = [
            bigquery.ScalarQueryParameter("feature_timestamp", "TIMESTAMP", feature_timestamp)
        ]
        
        if user_ids:
            params.append(bigquery.ArrayQueryParameter("user_ids", "STRING", user_ids))
        
        df = self.gcp.query_bigquery(query, params)
        logger.info(f"Computed {window_days}d transaction features for {len(df)} users")
        
        return df
    
    def _compute_user_recency_features(
        self,
        user_ids: Optional[List[str]],
        feature_timestamp: datetime
    ) -> pd.DataFrame:
        """Compute recency features (days since last event)."""
        query = f"""
        WITH last_purchase AS (
            SELECT
                user_id,
                MAX(transaction_date) AS last_purchase_date
            FROM `{self.project_id}.{self.config.get('bigquery.source_tables.transactions', 'operational_data.transactions')}`
            WHERE transaction_date < DATE(@feature_timestamp)
                AND status = 'completed'
            {"AND user_id IN UNNEST(@user_ids)" if user_ids else ""}
            GROUP BY user_id
        ),
        last_login AS (
            SELECT
                user_id,
                MAX(DATE(event_timestamp)) AS last_login_date
            FROM `{self.project_id}.{self.config.get('bigquery.source_tables.events', 'operational_data.user_events')}`
            WHERE DATE(event_timestamp) < DATE(@feature_timestamp)
                AND event_type = 'login'
            {"AND user_id IN UNNEST(@user_ids)" if user_ids else ""}
            GROUP BY user_id
        )
        SELECT
            COALESCE(lp.user_id, ll.user_id) AS user_id,
            DATE_DIFF(DATE(@feature_timestamp), lp.last_purchase_date, DAY) AS days_since_last_purchase,
            DATE_DIFF(DATE(@feature_timestamp), ll.last_login_date, DAY) AS days_since_last_login
        FROM last_purchase lp
        FULL OUTER JOIN last_login ll ON lp.user_id = ll.user_id
        """
        
        params = [
            bigquery.ScalarQueryParameter("feature_timestamp", "TIMESTAMP", feature_timestamp)
        ]
        
        if user_ids:
            params.append(bigquery.ArrayQueryParameter("user_ids", "STRING", user_ids))
        
        df = self.gcp.query_bigquery(query, params)
        logger.info(f"Computed recency features for {len(df)} users")
        
        return df
    
    def _compute_user_behavioral_features(
        self,
        user_ids: Optional[List[str]],
        feature_timestamp: datetime,
        window_days: int = 90
    ) -> pd.DataFrame:
        """Compute behavioral features."""
        query = f"""
        WITH user_purchases AS (
            SELECT
                t.user_id,
                p.category,
                COUNT(*) AS purchase_count
            FROM `{self.project_id}.{self.config.get('bigquery.source_tables.transactions', 'operational_data.transactions')}` t
            JOIN `{self.project_id}.{self.config.get('bigquery.source_tables.products', 'operational_data.products')}` p
                ON t.product_id = p.product_id
            WHERE t.transaction_date >= DATE_SUB(DATE(@feature_timestamp), INTERVAL {window_days} DAY)
                AND t.transaction_date < DATE(@feature_timestamp)
                AND t.status = 'completed'
            {"AND t.user_id IN UNNEST(@user_ids)" if user_ids else ""}
            GROUP BY t.user_id, p.category
        ),
        favorite_categories AS (
            SELECT
                user_id,
                ARRAY_AGG(category ORDER BY purchase_count DESC LIMIT 1)[OFFSET(0)] AS favorite_category
            FROM user_purchases
            GROUP BY user_id
        ),
        purchase_frequency AS (
            SELECT
                user_id,
                COUNT(DISTINCT transaction_id) AS total_purchases,
                CASE
                    WHEN COUNT(DISTINCT transaction_id) >= 20 THEN 100.0
                    WHEN COUNT(DISTINCT transaction_id) >= 10 THEN 75.0
                    WHEN COUNT(DISTINCT transaction_id) >= 5 THEN 50.0
                    WHEN COUNT(DISTINCT transaction_id) >= 1 THEN 25.0
                    ELSE 0.0
                END AS purchase_frequency_score
            FROM `{self.project_id}.{self.config.get('bigquery.source_tables.transactions', 'operational_data.transactions')}`
            WHERE transaction_date >= DATE_SUB(DATE(@feature_timestamp), INTERVAL {window_days} DAY)
                AND transaction_date < DATE(@feature_timestamp)
                AND status = 'completed'
            {"AND user_id IN UNNEST(@user_ids)" if user_ids else ""}
            GROUP BY user_id
        )
        SELECT
            pf.user_id,
            fc.favorite_category,
            pf.purchase_frequency_score
        FROM purchase_frequency pf
        LEFT JOIN favorite_categories fc ON pf.user_id = fc.user_id
        """
        
        params = [
            bigquery.ScalarQueryParameter("feature_timestamp", "TIMESTAMP", feature_timestamp)
        ]
        
        if user_ids:
            params.append(bigquery.ArrayQueryParameter("user_ids", "STRING", user_ids))
        
        df = self.gcp.query_bigquery(query, params)
        logger.info(f"Computed behavioral features for {len(df)} users")
        
        return df
    
    def compute_product_features(
        self,
        product_ids: Optional[List[str]] = None,
        feature_timestamp: Optional[datetime] = None
    ) -> pd.DataFrame:
        """
        Compute product-level features.
        
        Args:
            product_ids: Specific product IDs to compute features for
            feature_timestamp: Timestamp for point-in-time correctness
            
        Returns:
            DataFrame with product features
        """
        if feature_timestamp is None:
            feature_timestamp = datetime.utcnow()
        
        logger.info("Computing product features")
        
        query = f"""
        WITH product_base AS (
            SELECT
                product_id,
                price AS product_price,
                category AS product_category
            FROM `{self.project_id}.{self.config.get('bigquery.source_tables.products', 'operational_data.products')}`
            {"WHERE product_id IN UNNEST(@product_ids)" if product_ids else ""}
        ),
        product_popularity AS (
            SELECT
                product_id,
                COUNT(DISTINCT transaction_id) AS product_popularity_30d,
                SUM(amount) AS product_revenue_30d
            FROM `{self.project_id}.{self.config.get('bigquery.source_tables.transactions', 'operational_data.transactions')}`
            WHERE transaction_date >= DATE_SUB(DATE(@feature_timestamp), INTERVAL 30 DAY)
                AND transaction_date < DATE(@feature_timestamp)
                AND status = 'completed'
            {"AND product_id IN UNNEST(@product_ids)" if product_ids else ""}
            GROUP BY product_id
        ),
        product_reviews AS (
            SELECT
                product_id,
                AVG(rating) AS product_avg_rating,
                COUNT(*) AS product_review_count
            FROM `{self.project_id}.operational_data.product_reviews`
            WHERE review_date < DATE(@feature_timestamp)
            {"AND product_id IN UNNEST(@product_ids)" if product_ids else ""}
            GROUP BY product_id
        )
        SELECT
            pb.*,
            COALESCE(pp.product_popularity_30d, 0) AS product_popularity_30d,
            COALESCE(pp.product_revenue_30d, 0.0) AS product_revenue_30d,
            pr.product_avg_rating,
            COALESCE(pr.product_review_count, 0) AS product_review_count
        FROM product_base pb
        LEFT JOIN product_popularity pp ON pb.product_id = pp.product_id
        LEFT JOIN product_reviews pr ON pb.product_id = pr.product_id
        """
        
        params = [
            bigquery.ScalarQueryParameter("feature_timestamp", "TIMESTAMP", feature_timestamp)
        ]
        
        if product_ids:
            params.append(bigquery.ArrayQueryParameter("product_ids", "STRING", product_ids))
        
        df = self.gcp.query_bigquery(query, params)
        
        # Add metadata
        df['feature_timestamp'] = feature_timestamp
        df['computed_at'] = datetime.utcnow()
        
        logger.info(f"Computed {len(df)} product feature records")
        
        return df
    
    def save_features_to_bigquery(
        self,
        features_df: pd.DataFrame,
        table_name: str,
        write_disposition: str = "WRITE_APPEND"
    ):
        """
        Save computed features to BigQuery.
        
        Args:
            features_df: DataFrame with features
            table_name: Target table name
            write_disposition: Write disposition (WRITE_APPEND, WRITE_TRUNCATE)
        """
        logger.info(f"Saving {len(features_df)} feature records to {self.dataset_features}.{table_name}")
        
        self.gcp.load_dataframe_to_bigquery(
            features_df,
            self.dataset_features,
            table_name,
            write_disposition=write_disposition
        )
        
        logger.info(f"Successfully saved features to {self.dataset_features}.{table_name}")
    
    def backfill_features(
        self,
        start_date: datetime,
        end_date: datetime,
        entity_type: str = "users",
        batch_size: int = 1000
    ):
        """
        Backfill historical features for training data.
        
        Args:
            start_date: Start date for backfill
            end_date: End date for backfill
            entity_type: Entity type ('users' or 'products')
            batch_size: Batch size for processing
        """
        logger.info(f"Starting feature backfill from {start_date} to {end_date}")
        
        current_date = start_date
        
        while current_date <= end_date:
            logger.info(f"Computing features for {current_date}")
            
            if entity_type == "users":
                features = self.compute_user_features(feature_timestamp=current_date)
                table_name = "user_features_historical"
            elif entity_type == "products":
                features = self.compute_product_features(feature_timestamp=current_date)
                table_name = "product_features_historical"
            else:
                raise ValueError(f"Unknown entity type: {entity_type}")
            
            self.save_features_to_bigquery(features, table_name)
            
            current_date += timedelta(days=1)
        
        logger.info("Feature backfill completed")
