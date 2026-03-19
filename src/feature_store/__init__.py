"""Feature Store integration modules for Vertex AI Feature Store."""

from src.feature_store.feature_store_client import FeatureStoreClient
from src.feature_store.feature_serving import FeatureServingClient

__all__ = ["FeatureStoreClient", "FeatureServingClient"]
