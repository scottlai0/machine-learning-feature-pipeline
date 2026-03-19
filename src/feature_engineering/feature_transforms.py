"""
Reusable feature transformation functions.

Provides common feature transformations that can be used in both batch and streaming pipelines.
"""

from typing import Any, Dict, List, Optional
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

from src.utils.logger import get_logger

logger = get_logger(__name__)


class FeatureTransforms:
    """
    Reusable feature transformation functions.
    
    These transformations ensure consistency between training and serving.
    
    Example:
        >>> transforms = FeatureTransforms()
        >>> df['days_since_event'] = transforms.days_since(df['event_date'])
        >>> df['age_bucket'] = transforms.bucketize(df['age'], [0, 18, 35, 50, 65, 100])
    """
    
    @staticmethod
    def days_since(date_column: pd.Series, reference_date: Optional[datetime] = None) -> pd.Series:
        """
        Calculate days since a date.
        
        Args:
            date_column: Column with dates
            reference_date: Reference date (default: current date)
            
        Returns:
            Series with days since date
        """
        if reference_date is None:
            reference_date = pd.Timestamp.now()
        
        return (reference_date - pd.to_datetime(date_column)).dt.days
    
    @staticmethod
    def bucketize(
        value_column: pd.Series,
        bins: List[float],
        labels: Optional[List[str]] = None
    ) -> pd.Series:
        """
        Bucketize continuous values into discrete bins.
        
        Args:
            value_column: Column with continuous values
            bins: Bin edges
            labels: Labels for bins (default: auto-generated)
            
        Returns:
            Series with bucket labels
            
        Example:
            >>> ages = pd.Series([15, 25, 45, 70])
            >>> buckets = FeatureTransforms.bucketize(ages, [0, 18, 35, 50, 65, 100])
        """
        if labels is None:
            labels = [f"bin_{i}" for i in range(len(bins) - 1)]
        
        return pd.cut(value_column, bins=bins, labels=labels, include_lowest=True)
    
    @staticmethod
    def normalize(value_column: pd.Series, method: str = "minmax") -> pd.Series:
        """
        Normalize values.
        
        Args:
            value_column: Column with values to normalize
            method: Normalization method ('minmax' or 'zscore')
            
        Returns:
            Normalized series
        """
        if method == "minmax":
            min_val = value_column.min()
            max_val = value_column.max()
            if max_val == min_val:
                return pd.Series(0.5, index=value_column.index)
            return (value_column - min_val) / (max_val - min_val)
        
        elif method == "zscore":
            mean = value_column.mean()
            std = value_column.std()
            if std == 0:
                return pd.Series(0, index=value_column.index)
            return (value_column - mean) / std
        
        else:
            raise ValueError(f"Unknown normalization method: {method}")
    
    @staticmethod
    def clip_outliers(
        value_column: pd.Series,
        lower_percentile: float = 1,
        upper_percentile: float = 99
    ) -> pd.Series:
        """
        Clip outliers based on percentiles.
        
        Args:
            value_column: Column with values
            lower_percentile: Lower percentile threshold
            upper_percentile: Upper percentile threshold
            
        Returns:
            Series with clipped values
        """
        lower = value_column.quantile(lower_percentile / 100)
        upper = value_column.quantile(upper_percentile / 100)
        return value_column.clip(lower=lower, upper=upper)
    
    @staticmethod
    def fill_missing(
        value_column: pd.Series,
        strategy: str = "median",
        fill_value: Any = None
    ) -> pd.Series:
        """
        Fill missing values.
        
        Args:
            value_column: Column with missing values
            strategy: Fill strategy ('median', 'mean', 'mode', 'constant')
            fill_value: Value to use for 'constant' strategy
            
        Returns:
            Series with filled values
        """
        if strategy == "median":
            return value_column.fillna(value_column.median())
        elif strategy == "mean":
            return value_column.fillna(value_column.mean())
        elif strategy == "mode":
            return value_column.fillna(value_column.mode()[0] if len(value_column.mode()) > 0 else 0)
        elif strategy == "constant":
            return value_column.fillna(fill_value)
        else:
            raise ValueError(f"Unknown fill strategy: {strategy}")
    
    @staticmethod
    def one_hot_encode(
        category_column: pd.Series,
        prefix: Optional[str] = None,
        max_categories: Optional[int] = None
    ) -> pd.DataFrame:
        """
        One-hot encode categorical variable.
        
        Args:
            category_column: Column with categorical values
            prefix: Prefix for encoded column names
            max_categories: Maximum number of categories (others grouped as 'other')
            
        Returns:
            DataFrame with one-hot encoded columns
        """
        if max_categories:
            top_categories = category_column.value_counts().head(max_categories).index
            category_column = category_column.apply(
                lambda x: x if x in top_categories else 'other'
            )
        
        return pd.get_dummies(category_column, prefix=prefix)
    
    @staticmethod
    def create_interaction_features(
        df: pd.DataFrame,
        feature_pairs: List[tuple]
    ) -> pd.DataFrame:
        """
        Create interaction features from feature pairs.
        
        Args:
            df: DataFrame with features
            feature_pairs: List of feature pairs to interact
            
        Returns:
            DataFrame with interaction features
            
        Example:
            >>> pairs = [('age', 'income'), ('tenure', 'purchases')]
            >>> interactions = FeatureTransforms.create_interaction_features(df, pairs)
        """
        result = df.copy()
        
        for feat1, feat2 in feature_pairs:
            if feat1 in df.columns and feat2 in df.columns:
                interaction_name = f"{feat1}_x_{feat2}"
                result[interaction_name] = df[feat1] * df[feat2]
                logger.debug(f"Created interaction feature: {interaction_name}")
        
        return result
    
    @staticmethod
    def create_ratio_features(
        df: pd.DataFrame,
        numerator_col: str,
        denominator_col: str,
        feature_name: Optional[str] = None
    ) -> pd.Series:
        """
        Create ratio feature.
        
        Args:
            df: DataFrame with features
            numerator_col: Numerator column
            denominator_col: Denominator column
            feature_name: Name for ratio feature
            
        Returns:
            Series with ratio values
        """
        if feature_name is None:
            feature_name = f"{numerator_col}_per_{denominator_col}"
        
        # Avoid division by zero
        denominator = df[denominator_col].replace(0, np.nan)
        ratio = df[numerator_col] / denominator
        
        return ratio.fillna(0)
    
    @staticmethod
    def create_time_features(timestamp_column: pd.Series) -> pd.DataFrame:
        """
        Extract time-based features from timestamp.
        
        Args:
            timestamp_column: Column with timestamps
            
        Returns:
            DataFrame with time features
        """
        ts = pd.to_datetime(timestamp_column)
        
        return pd.DataFrame({
            'hour': ts.dt.hour,
            'day_of_week': ts.dt.dayofweek,
            'day_of_month': ts.dt.day,
            'month': ts.dt.month,
            'quarter': ts.dt.quarter,
            'is_weekend': ts.dt.dayofweek.isin([5, 6]).astype(int),
            'is_month_start': ts.dt.is_month_start.astype(int),
            'is_month_end': ts.dt.is_month_end.astype(int)
        })
    
    @staticmethod
    def create_recency_features(
        df: pd.DataFrame,
        entity_col: str,
        timestamp_col: str,
        event_type_col: Optional[str] = None
    ) -> pd.DataFrame:
        """
        Create recency features (days since last event).
        
        Args:
            df: DataFrame with events
            entity_col: Entity identifier column
            timestamp_col: Timestamp column
            event_type_col: Optional event type column
            
        Returns:
            DataFrame with recency features
        """
        df = df.copy()
        df[timestamp_col] = pd.to_datetime(df[timestamp_col])
        
        # Overall recency
        recency = df.groupby(entity_col)[timestamp_col].max().reset_index()
        recency['days_since_last_event'] = (
            pd.Timestamp.now() - recency[timestamp_col]
        ).dt.days
        
        result = recency[[entity_col, 'days_since_last_event']]
        
        # Event-specific recency
        if event_type_col:
            for event_type in df[event_type_col].unique():
                event_df = df[df[event_type_col] == event_type]
                event_recency = event_df.groupby(entity_col)[timestamp_col].max().reset_index()
                event_recency[f'days_since_{event_type}'] = (
                    pd.Timestamp.now() - event_recency[timestamp_col]
                ).dt.days
                
                result = result.merge(
                    event_recency[[entity_col, f'days_since_{event_type}']],
                    on=entity_col,
                    how='left'
                )
        
        return result
    
    @staticmethod
    def create_frequency_features(
        df: pd.DataFrame,
        entity_col: str,
        window_days: int = 30
    ) -> pd.DataFrame:
        """
        Create frequency features (event counts in time window).
        
        Args:
            df: DataFrame with events
            entity_col: Entity identifier column
            window_days: Time window in days
            
        Returns:
            DataFrame with frequency features
        """
        frequency = df.groupby(entity_col).size().reset_index(name=f'event_count_{window_days}d')
        return frequency
    
    @staticmethod
    def create_monetary_features(
        df: pd.DataFrame,
        entity_col: str,
        amount_col: str,
        window_days: int = 30
    ) -> pd.DataFrame:
        """
        Create monetary features (sum, mean, etc.).
        
        Args:
            df: DataFrame with transactions
            entity_col: Entity identifier column
            amount_col: Amount column
            window_days: Time window in days
            
        Returns:
            DataFrame with monetary features
        """
        monetary = df.groupby(entity_col)[amount_col].agg([
            ('total_amount', 'sum'),
            ('avg_amount', 'mean'),
            ('min_amount', 'min'),
            ('max_amount', 'max'),
            ('std_amount', 'std')
        ]).reset_index()
        
        # Rename columns with window suffix
        for col in monetary.columns:
            if col != entity_col:
                monetary.rename(columns={col: f"{col}_{window_days}d"}, inplace=True)
        
        return monetary
