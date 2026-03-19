"""
Unit tests for feature engineering modules.
"""

import pytest
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

from src.feature_engineering.feature_transforms import FeatureTransforms


class TestFeatureTransforms:
    """Test feature transformation functions."""
    
    def test_days_since(self):
        """Test days_since calculation."""
        transforms = FeatureTransforms()
        
        # Create test data
        dates = pd.Series([
            datetime.now() - timedelta(days=5),
            datetime.now() - timedelta(days=10),
            datetime.now() - timedelta(days=15)
        ])
        
        result = transforms.days_since(dates)
        
        assert len(result) == 3
        assert result.iloc[0] >= 4 and result.iloc[0] <= 6  # ~5 days
        assert result.iloc[1] >= 9 and result.iloc[1] <= 11  # ~10 days
    
    def test_bucketize(self):
        """Test bucketization."""
        transforms = FeatureTransforms()
        
        ages = pd.Series([15, 25, 45, 70])
        bins = [0, 18, 35, 50, 65, 100]
        
        result = transforms.bucketize(ages, bins)
        
        assert len(result) == 4
        assert result.iloc[0] == 'bin_0'  # 15 in [0, 18)
        assert result.iloc[1] == 'bin_1'  # 25 in [18, 35)
    
    def test_normalize_minmax(self):
        """Test min-max normalization."""
        transforms = FeatureTransforms()
        
        values = pd.Series([10, 20, 30, 40, 50])
        
        result = transforms.normalize(values, method="minmax")
        
        assert result.min() == 0.0
        assert result.max() == 1.0
        assert abs(result.iloc[2] - 0.5) < 0.01  # Middle value should be ~0.5
    
    def test_normalize_zscore(self):
        """Test z-score normalization."""
        transforms = FeatureTransforms()
        
        values = pd.Series([10, 20, 30, 40, 50])
        
        result = transforms.normalize(values, method="zscore")
        
        assert abs(result.mean()) < 0.01  # Mean should be ~0
        assert abs(result.std() - 1.0) < 0.01  # Std should be ~1
    
    def test_clip_outliers(self):
        """Test outlier clipping."""
        transforms = FeatureTransforms()
        
        values = pd.Series([1, 2, 3, 4, 5, 100])  # 100 is outlier
        
        result = transforms.clip_outliers(values, lower_percentile=10, upper_percentile=90)
        
        assert result.max() < 100  # Outlier should be clipped
    
    def test_fill_missing(self):
        """Test missing value filling."""
        transforms = FeatureTransforms()
        
        values = pd.Series([1, 2, np.nan, 4, 5])
        
        # Test median fill
        result = transforms.fill_missing(values, strategy="median")
        assert result.isna().sum() == 0
        assert result.iloc[2] == 3.0  # Median of [1,2,4,5]
        
        # Test constant fill
        result = transforms.fill_missing(values, strategy="constant", fill_value=0)
        assert result.iloc[2] == 0
    
    def test_create_time_features(self):
        """Test time feature extraction."""
        transforms = FeatureTransforms()
        
        timestamps = pd.Series([
            datetime(2026, 3, 15, 14, 30),  # Saturday afternoon
            datetime(2026, 3, 17, 9, 0)     # Monday morning
        ])
        
        result = transforms.create_time_features(timestamps)
        
        assert 'hour' in result.columns
        assert 'day_of_week' in result.columns
        assert 'is_weekend' in result.columns
        
        assert result['hour'].iloc[0] == 14
        assert result['is_weekend'].iloc[0] == 1  # Saturday
        assert result['is_weekend'].iloc[1] == 0  # Monday
    
    def test_create_ratio_features(self):
        """Test ratio feature creation."""
        transforms = FeatureTransforms()
        
        df = pd.DataFrame({
            'total_spend': [100, 200, 300],
            'num_purchases': [5, 10, 15]
        })
        
        result = transforms.create_ratio_features(
            df,
            numerator_col='total_spend',
            denominator_col='num_purchases'
        )
        
        assert len(result) == 3
        assert result.iloc[0] == 20.0  # 100/5
        assert result.iloc[1] == 20.0  # 200/10


class TestFeatureTransformsEdgeCases:
    """Test edge cases in feature transforms."""
    
    def test_normalize_constant_values(self):
        """Test normalization with constant values."""
        transforms = FeatureTransforms()
        
        values = pd.Series([5, 5, 5, 5])
        
        result = transforms.normalize(values, method="minmax")
        
        # Should return 0.5 for all values
        assert all(result == 0.5)
    
    def test_ratio_with_zero_denominator(self):
        """Test ratio calculation with zero denominator."""
        transforms = FeatureTransforms()
        
        df = pd.DataFrame({
            'numerator': [100, 200],
            'denominator': [0, 10]
        })
        
        result = transforms.create_ratio_features(
            df,
            numerator_col='numerator',
            denominator_col='denominator'
        )
        
        assert result.iloc[0] == 0  # Should handle division by zero
        assert result.iloc[1] == 20.0


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
