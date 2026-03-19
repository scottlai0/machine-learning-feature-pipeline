"""
ML Feature Pipeline Package

A production-ready ML feature engineering pipeline for Google Cloud Platform.
Supports batch and streaming feature computation with Vertex AI Feature Store integration.
"""

__version__ = "1.0.0"
__author__ = "Data Engineering Team"

from src.utils.logger import get_logger

logger = get_logger(__name__)
