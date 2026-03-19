"""
Integration tests for Feature Store operations.

Note: These tests require actual GCP credentials and resources.
Run with: pytest tests/test_feature_store.py -v
"""

import pytest
import pandas as pd
from datetime import datetime

# Mark all tests in this module as integration tests
pytestmark = pytest.mark.integration


@pytest.fixture
def config():
    """Load configuration for tests."""
    from src.utils.config_loader import ConfigLoader
    return ConfigLoader()


@pytest.fixture
def sample_features():
    """Create sample feature data for testing."""
    return pd.DataFrame({
        'user_id': ['test_user_001', 'test_user_002'],
        'total_purchases_30d': [5, 12],
        'avg_order_value_30d': [50.10, 48.35],
        'purchase_frequency_score': [75.0, 100.0],
        'feature_timestamp': [datetime.utcnow()] * 2
    })


class TestFeatureStoreClient:
    """Test Feature Store client operations."""
    
    def test_get_feature_store(self, config):
        """Test getting Feature Store instance."""
        from src.feature_store.feature_store_client import FeatureStoreClient
        
        client = FeatureStoreClient(config)
        
        # This should not raise an error if Feature Store exists
        feature_store = client.get_feature_store()
        assert feature_store is not None
    
    def test_get_entity_type(self, config):
        """Test getting entity type."""
        from src.feature_store.feature_store_client import FeatureStoreClient
        
        client = FeatureStoreClient(config)
        
        # This should not raise an error if entity type exists
        entity_type = client.get_entity_type("users")
        assert entity_type is not None
    
    def test_list_features(self, config):
        """Test listing features."""
        from src.feature_store.feature_store_client import FeatureStoreClient
        
        client = FeatureStoreClient(config)
        
        features = client.list_features("users")
        assert len(features) > 0


class TestFeatureServing:
    """Test feature serving operations."""
    
    def test_list_available_features(self, config):
        """Test listing available features."""
        from src.feature_store.feature_serving import FeatureServingClient
        
        client = FeatureServingClient(config)
        
        features = client.list_available_features("users")
        assert len(features) > 0
        assert all('feature_id' in f for f in features)
    
    @pytest.mark.skip(reason="Requires actual feature data in Feature Store")
    def test_read_online_features(self, config):
        """Test reading online features."""
        from src.feature_store.feature_serving import FeatureServingClient
        
        client = FeatureServingClient(config)
        
        features = client.read_online_features(
            entity_type_id="users",
            entity_ids=["test_user_001"],
            feature_ids=["total_purchases_30d"]
        )
        
        assert len(features) > 0


if __name__ == "__main__":
    pytest.main([__file__, "-v", "-m", "not integration"])
