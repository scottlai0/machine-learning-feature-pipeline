"""
Configuration loader for ML Feature Pipeline.

Loads and validates configuration from YAML files and environment variables.
"""

import os
import yaml
from typing import Any, Dict, Optional
from pathlib import Path
from dotenv import load_dotenv

from src.utils.logger import get_logger

logger = get_logger(__name__)


class ConfigLoader:
    """
    Configuration loader with support for YAML files and environment variables.
    
    Example:
        >>> config = ConfigLoader()
        >>> project_id = config.get("gcp.project_id")
        >>> feature_store_id = config.get("vertex_ai.feature_store_id")
    """
    
    def __init__(self, config_path: Optional[str] = None, env_file: Optional[str] = None):
        """
        Initialize configuration loader.
        
        Args:
            config_path: Path to config.yaml file (default: config/config.yaml)
            env_file: Path to .env file (default: .env)
        """
        self.config_path = config_path or self._get_default_config_path()
        self.env_file = env_file or ".env"
        
        # Load environment variables
        if os.path.exists(self.env_file):
            load_dotenv(self.env_file)
            logger.info(f"Loaded environment variables from {self.env_file}")
        
        # Load YAML configuration
        self.config = self._load_yaml_config()
        
        # Override with environment variables
        self._override_with_env_vars()
    
    def _get_default_config_path(self) -> str:
        """Get default config path relative to project root."""
        current_dir = Path(__file__).parent
        project_root = current_dir.parent.parent
        return str(project_root / "config" / "config.yaml")
    
    def _load_yaml_config(self) -> Dict[str, Any]:
        """
        Load configuration from YAML file.
        
        Returns:
            Configuration dictionary
        """
        if not os.path.exists(self.config_path):
            logger.warning(f"Config file not found: {self.config_path}. Using empty config.")
            return {}
        
        try:
            with open(self.config_path, 'r') as f:
                config = yaml.safe_load(f)
                logger.info(f"Loaded configuration from {self.config_path}")
                return config or {}
        except Exception as e:
            logger.error(f"Failed to load config from {self.config_path}: {e}")
            raise
    
    def _override_with_env_vars(self):
        """Override configuration with environment variables."""
        # GCP configuration
        if os.getenv("GCP_PROJECT_ID"):
            self.config.setdefault("gcp", {})["project_id"] = os.getenv("GCP_PROJECT_ID")
        
        if os.getenv("GCP_REGION"):
            self.config.setdefault("gcp", {})["region"] = os.getenv("GCP_REGION")
        
        # BigQuery configuration
        if os.getenv("BQ_DATASET"):
            self.config.setdefault("bigquery", {})["dataset_features"] = os.getenv("BQ_DATASET")
        
        # Vertex AI configuration
        if os.getenv("FEATURE_STORE_ID"):
            self.config.setdefault("vertex_ai", {})["feature_store_id"] = os.getenv("FEATURE_STORE_ID")
    
    def get(self, key: str, default: Any = None) -> Any:
        """
        Get configuration value using dot notation.
        
        Args:
            key: Configuration key in dot notation (e.g., "gcp.project_id")
            default: Default value if key not found
            
        Returns:
            Configuration value
            
        Example:
            >>> config = ConfigLoader()
            >>> project_id = config.get("gcp.project_id")
            >>> batch_size = config.get("feature_engineering.batch.batch_size", 1000)
        """
        keys = key.split(".")
        value = self.config
        
        for k in keys:
            if isinstance(value, dict):
                value = value.get(k)
            else:
                return default
            
            if value is None:
                return default
        
        return value
    
    def get_required(self, key: str) -> Any:
        """
        Get required configuration value. Raises error if not found.
        
        Args:
            key: Configuration key in dot notation
            
        Returns:
            Configuration value
            
        Raises:
            ValueError: If configuration key not found
        """
        value = self.get(key)
        if value is None:
            raise ValueError(f"Required configuration key not found: {key}")
        return value
    
    def get_all(self) -> Dict[str, Any]:
        """
        Get all configuration.
        
        Returns:
            Complete configuration dictionary
        """
        return self.config.copy()
    
    def load_feature_definitions(self, feature_def_path: Optional[str] = None) -> Dict[str, Any]:
        """
        Load feature definitions from YAML file.
        
        Args:
            feature_def_path: Path to feature_definitions.yaml
            
        Returns:
            Feature definitions dictionary
        """
        if not feature_def_path:
            current_dir = Path(__file__).parent
            project_root = current_dir.parent.parent
            feature_def_path = str(project_root / "config" / "feature_definitions.yaml")
        
        if not os.path.exists(feature_def_path):
            logger.warning(f"Feature definitions file not found: {feature_def_path}")
            return {}
        
        try:
            with open(feature_def_path, 'r') as f:
                feature_defs = yaml.safe_load(f)
                logger.info(f"Loaded feature definitions from {feature_def_path}")
                return feature_defs or {}
        except Exception as e:
            logger.error(f"Failed to load feature definitions from {feature_def_path}: {e}")
            raise
    
    def validate_config(self) -> bool:
        """
        Validate that required configuration keys are present.
        
        Returns:
            True if configuration is valid
            
        Raises:
            ValueError: If required configuration is missing
        """
        required_keys = [
            "gcp.project_id",
            "gcp.region",
            "bigquery.dataset_features",
            "vertex_ai.feature_store_id"
        ]
        
        missing_keys = []
        for key in required_keys:
            if self.get(key) is None:
                missing_keys.append(key)
        
        if missing_keys:
            raise ValueError(f"Missing required configuration keys: {', '.join(missing_keys)}")
        
        logger.info("Configuration validation passed")
        return True
