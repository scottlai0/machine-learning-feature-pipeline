"""
Feature validation module.

Validates feature quality including schema, values, and distributions.
"""

from typing import Dict, List, Optional, Any, Tuple
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader
from src.utils.gcp_helpers import GCPHelpers

logger = get_logger(__name__)


class FeatureValidator:
    """
    Feature quality validator.
    
    Validates features against schema, value ranges, and quality thresholds.
    
    Example:
        >>> config = ConfigLoader()
        >>> validator = FeatureValidator(config)
        >>> validation_results = validator.validate_features(features_df)
        >>> if validation_results['is_valid']:
        ...     print("Features are valid!")
    """
    
    def __init__(self, config: ConfigLoader):
        """
        Initialize feature validator.
        
        Args:
            config: Configuration loader instance
        """
        self.config = config
        self.gcp = GCPHelpers(config)
        
        # Load validation configuration
        self.schema_validation = config.get("validation.schema_validation", True)
        self.value_validation = config.get("validation.value_validation.enabled", True)
        self.null_threshold = config.get("validation.value_validation.null_threshold", 0.1)
        self.distribution_validation = config.get("validation.distribution_validation.enabled", True)
        self.freshness_validation = config.get("validation.freshness_validation.enabled", True)
        self.max_age_hours = config.get("validation.freshness_validation.max_age_hours", 48)
    
    def validate_features(
        self,
        features_df: pd.DataFrame,
        feature_definitions: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        Validate features comprehensively.
        
        Args:
            features_df: DataFrame with features to validate
            feature_definitions: Feature definitions (from config if None)
            
        Returns:
            Validation results dictionary
        """
        logger.info(f"Validating {len(features_df)} feature records")
        
        validation_results = {
            'is_valid': True,
            'timestamp': datetime.utcnow().isoformat(),
            'total_records': len(features_df),
            'checks': {}
        }
        
        # Schema validation
        if self.schema_validation:
            schema_result = self.validate_schema(features_df, feature_definitions)
            validation_results['checks']['schema'] = schema_result
            if not schema_result['passed']:
                validation_results['is_valid'] = False
        
        # Value validation
        if self.value_validation:
            value_result = self.validate_values(features_df)
            validation_results['checks']['values'] = value_result
            if not value_result['passed']:
                validation_results['is_valid'] = False
        
        # Distribution validation
        if self.distribution_validation:
            dist_result = self.validate_distributions(features_df)
            validation_results['checks']['distributions'] = dist_result
            if not dist_result['passed']:
                validation_results['is_valid'] = False
        
        # Freshness validation
        if self.freshness_validation and 'feature_timestamp' in features_df.columns:
            freshness_result = self.validate_freshness(features_df)
            validation_results['checks']['freshness'] = freshness_result
            if not freshness_result['passed']:
                validation_results['is_valid'] = False
        
        logger.info(f"Validation completed. Valid: {validation_results['is_valid']}")
        
        return validation_results
    
    def validate_schema(
        self,
        features_df: pd.DataFrame,
        feature_definitions: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        Validate feature schema.
        
        Args:
            features_df: DataFrame with features
            feature_definitions: Expected feature definitions
            
        Returns:
            Schema validation results
        """
        logger.info("Validating feature schema")
        
        result = {
            'passed': True,
            'missing_columns': [],
            'unexpected_columns': [],
            'type_mismatches': []
        }
        
        if feature_definitions is None:
            feature_definitions = self.config.load_feature_definitions()
        
        # Extract expected columns from feature definitions
        expected_columns = set()
        for feature_group in feature_definitions.values():
            if isinstance(feature_group, list):
                for feature in feature_group:
                    if isinstance(feature, dict) and 'name' in feature:
                        expected_columns.add(feature['name'])
        
        actual_columns = set(features_df.columns)
        
        # Check for missing columns
        missing = expected_columns - actual_columns - {'feature_timestamp', 'computed_at'}
        if missing:
            result['missing_columns'] = list(missing)
            result['passed'] = False
        
        # Check for unexpected columns
        unexpected = actual_columns - expected_columns - {'feature_timestamp', 'computed_at', 'entity_id', 'user_id', 'product_id'}
        if unexpected:
            result['unexpected_columns'] = list(unexpected)
            # Don't fail for unexpected columns, just warn
            logger.warning(f"Unexpected columns found: {unexpected}")
        
        return result
    
    def validate_values(self, features_df: pd.DataFrame) -> Dict[str, Any]:
        """
        Validate feature values.
        
        Args:
            features_df: DataFrame with features
            
        Returns:
            Value validation results
        """
        logger.info("Validating feature values")
        
        result = {
            'passed': True,
            'null_violations': [],
            'range_violations': [],
            'completeness_score': 0.0
        }
        
        # Check null values
        null_percentages = features_df.isnull().sum() / len(features_df)
        
        for column, null_pct in null_percentages.items():
            if column in ['feature_timestamp', 'computed_at', 'entity_id', 'user_id', 'product_id']:
                continue
            
            if null_pct > self.null_threshold:
                result['null_violations'].append({
                    'column': column,
                    'null_percentage': float(null_pct),
                    'threshold': self.null_threshold
                })
                result['passed'] = False
        
        # Calculate completeness score
        result['completeness_score'] = float(1 - null_percentages.mean())
        
        # Check for infinite values
        numeric_columns = features_df.select_dtypes(include=[np.number]).columns
        for column in numeric_columns:
            if column in ['feature_timestamp', 'computed_at']:
                continue
            
            inf_count = np.isinf(features_df[column]).sum()
            if inf_count > 0:
                result['range_violations'].append({
                    'column': column,
                    'issue': 'infinite_values',
                    'count': int(inf_count)
                })
                result['passed'] = False
        
        return result
    
    def validate_distributions(self, features_df: pd.DataFrame) -> Dict[str, Any]:
        """
        Validate feature distributions.
        
        Args:
            features_df: DataFrame with features
            
        Returns:
            Distribution validation results
        """
        logger.info("Validating feature distributions")
        
        result = {
            'passed': True,
            'distribution_stats': {}
        }
        
        numeric_columns = features_df.select_dtypes(include=[np.number]).columns
        
        for column in numeric_columns:
            if column in ['feature_timestamp', 'computed_at']:
                continue
            
            stats = {
                'mean': float(features_df[column].mean()),
                'std': float(features_df[column].std()),
                'min': float(features_df[column].min()),
                'max': float(features_df[column].max()),
                'median': float(features_df[column].median()),
                'q25': float(features_df[column].quantile(0.25)),
                'q75': float(features_df[column].quantile(0.75))
            }
            
            result['distribution_stats'][column] = stats
        
        return result
    
    def validate_freshness(self, features_df: pd.DataFrame) -> Dict[str, Any]:
        """
        Validate feature freshness.
        
        Args:
            features_df: DataFrame with features (must have 'feature_timestamp' column)
            
        Returns:
            Freshness validation results
        """
        logger.info("Validating feature freshness")
        
        result = {
            'passed': True,
            'oldest_feature': None,
            'newest_feature': None,
            'age_hours': None
        }
        
        if 'feature_timestamp' not in features_df.columns:
            result['passed'] = False
            result['error'] = "feature_timestamp column not found"
            return result
        
        # Convert to datetime
        timestamps = pd.to_datetime(features_df['feature_timestamp'])
        
        oldest = timestamps.min()
        newest = timestamps.max()
        
        result['oldest_feature'] = oldest.isoformat()
        result['newest_feature'] = newest.isoformat()
        
        # Check age of newest feature
        age = datetime.utcnow() - newest
        age_hours = age.total_seconds() / 3600
        
        result['age_hours'] = age_hours
        
        if age_hours > self.max_age_hours:
            result['passed'] = False
            result['error'] = f"Features are {age_hours:.1f} hours old (max: {self.max_age_hours})"
        
        return result
    
    def save_validation_report(
        self,
        validation_results: Dict[str, Any],
        report_path: Optional[str] = None
    ):
        """
        Save validation report to BigQuery.
        
        Args:
            validation_results: Validation results dictionary
            report_path: BigQuery table path (e.g., 'dataset.table')
        """
        if report_path is None:
            dataset = self.config.get("bigquery.dataset_monitoring", "feature_monitoring")
            report_path = f"{dataset}.validation_reports"
        
        # Convert to DataFrame
        report_df = pd.DataFrame([{
            'validation_timestamp': validation_results['timestamp'],
            'is_valid': validation_results['is_valid'],
            'total_records': validation_results['total_records'],
            'schema_passed': validation_results['checks'].get('schema', {}).get('passed', None),
            'values_passed': validation_results['checks'].get('values', {}).get('passed', None),
            'distributions_passed': validation_results['checks'].get('distributions', {}).get('passed', None),
            'freshness_passed': validation_results['checks'].get('freshness', {}).get('passed', None),
            'validation_details': str(validation_results)
        }])
        
        # Save to BigQuery
        dataset_id, table_id = report_path.split('.')
        self.gcp.load_dataframe_to_bigquery(
            report_df,
            dataset_id,
            table_id,
            write_disposition="WRITE_APPEND"
        )
        
        logger.info(f"Saved validation report to {report_path}")
