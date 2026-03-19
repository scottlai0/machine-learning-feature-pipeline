"""
Feature drift detection module.

Detects distribution drift in features over time using statistical tests.
"""

from typing import Dict, List, Optional, Any, Tuple
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from scipy import stats

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader
from src.utils.gcp_helpers import GCPHelpers

logger = get_logger(__name__)


class DriftDetector:
    """
    Feature drift detector.
    
    Detects distribution drift using statistical tests (KS test, Chi-squared test).
    
    Example:
        >>> config = ConfigLoader()
        >>> detector = DriftDetector(config)
        >>> drift_results = detector.detect_drift(
        ...     baseline_df=baseline_features,
        ...     current_df=current_features
        ... )
        >>> if drift_results['has_drift']:
        ...     print(f"Drift detected in {len(drift_results['drifted_features'])} features")
    """
    
    def __init__(self, config: ConfigLoader):
        """
        Initialize drift detector.
        
        Args:
            config: Configuration loader instance
        """
        self.config = config
        self.gcp = GCPHelpers(config)
        
        # Load drift detection configuration
        self.drift_threshold = config.get("monitoring.drift_detection.drift_threshold", 0.1)
        self.baseline_days = config.get("monitoring.drift_detection.baseline_days", 30)
        self.comparison_days = config.get("monitoring.drift_detection.comparison_days", 7)
        self.statistical_tests = config.get(
            "monitoring.drift_detection.statistical_tests",
            ["kolmogorov_smirnov", "chi_squared"]
        )
    
    def detect_drift(
        self,
        baseline_df: pd.DataFrame,
        current_df: pd.DataFrame,
        feature_columns: Optional[List[str]] = None
    ) -> Dict[str, Any]:
        """
        Detect drift between baseline and current feature distributions.
        
        Args:
            baseline_df: Baseline feature DataFrame
            current_df: Current feature DataFrame
            feature_columns: Columns to check for drift (None = all numeric columns)
            
        Returns:
            Drift detection results
        """
        logger.info(f"Detecting drift between {len(baseline_df)} baseline and {len(current_df)} current records")
        
        if feature_columns is None:
            # Use all numeric columns except metadata
            feature_columns = [
                col for col in baseline_df.select_dtypes(include=[np.number]).columns
                if col not in ['feature_timestamp', 'computed_at']
            ]
        
        drift_results = {
            'has_drift': False,
            'timestamp': datetime.utcnow().isoformat(),
            'baseline_records': len(baseline_df),
            'current_records': len(current_df),
            'drifted_features': [],
            'feature_drift_scores': {}
        }
        
        for feature in feature_columns:
            if feature not in baseline_df.columns or feature not in current_df.columns:
                logger.warning(f"Feature {feature} not found in both DataFrames")
                continue
            
            # Get feature values
            baseline_values = baseline_df[feature].dropna()
            current_values = current_df[feature].dropna()
            
            if len(baseline_values) == 0 or len(current_values) == 0:
                logger.warning(f"Feature {feature} has no valid values")
                continue
            
            # Detect drift using statistical tests
            drift_score, drift_detected = self._calculate_drift_score(
                baseline_values,
                current_values,
                feature
            )
            
            drift_results['feature_drift_scores'][feature] = {
                'drift_score': drift_score,
                'drift_detected': drift_detected,
                'baseline_mean': float(baseline_values.mean()),
                'current_mean': float(current_values.mean()),
                'baseline_std': float(baseline_values.std()),
                'current_std': float(current_values.std())
            }
            
            if drift_detected:
                drift_results['drifted_features'].append(feature)
                drift_results['has_drift'] = True
        
        logger.info(f"Drift detection completed. Drifted features: {len(drift_results['drifted_features'])}")
        
        return drift_results
    
    def _calculate_drift_score(
        self,
        baseline_values: pd.Series,
        current_values: pd.Series,
        feature_name: str
    ) -> Tuple[float, bool]:
        """
        Calculate drift score using statistical tests.
        
        Args:
            baseline_values: Baseline feature values
            current_values: Current feature values
            feature_name: Feature name
            
        Returns:
            Tuple of (drift_score, drift_detected)
        """
        drift_scores = []
        
        # Kolmogorov-Smirnov test (for continuous distributions)
        if "kolmogorov_smirnov" in self.statistical_tests:
            ks_statistic, ks_pvalue = stats.ks_2samp(baseline_values, current_values)
            drift_scores.append(ks_statistic)
            
            logger.debug(f"KS test for {feature_name}: statistic={ks_statistic:.4f}, p-value={ks_pvalue:.4f}")
        
        # Chi-squared test (for categorical/binned distributions)
        if "chi_squared" in self.statistical_tests:
            try:
                # Bin the data
                bins = np.histogram_bin_edges(
                    np.concatenate([baseline_values, current_values]),
                    bins='auto'
                )
                
                baseline_hist, _ = np.histogram(baseline_values, bins=bins)
                current_hist, _ = np.histogram(current_values, bins=bins)
                
                # Avoid division by zero
                baseline_hist = baseline_hist + 1
                current_hist = current_hist + 1
                
                chi2_statistic, chi2_pvalue = stats.chisquare(current_hist, baseline_hist)
                
                # Normalize chi-squared statistic
                normalized_chi2 = chi2_statistic / len(bins)
                drift_scores.append(min(normalized_chi2 / 10, 1.0))  # Cap at 1.0
                
                logger.debug(f"Chi-squared test for {feature_name}: statistic={chi2_statistic:.4f}, p-value={chi2_pvalue:.4f}")
            except Exception as e:
                logger.warning(f"Chi-squared test failed for {feature_name}: {e}")
        
        # Calculate average drift score
        drift_score = np.mean(drift_scores) if drift_scores else 0.0
        drift_detected = drift_score > self.drift_threshold
        
        return drift_score, drift_detected
    
    def detect_drift_from_bigquery(
        self,
        entity_type: str = "users",
        feature_table: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Detect drift by querying features from BigQuery.
        
        Args:
            entity_type: Entity type ('users' or 'products')
            feature_table: BigQuery table with features
            
        Returns:
            Drift detection results
        """
        if feature_table is None:
            dataset = self.config.get("bigquery.dataset_features")
            feature_table = f"{dataset}.{entity_type}_features"
        
        logger.info(f"Detecting drift from BigQuery table: {feature_table}")
        
        # Query baseline features
        baseline_query = f"""
        SELECT *
        FROM `{self.config.get('gcp.project_id')}.{feature_table}`
        WHERE DATE(feature_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL {self.baseline_days + self.comparison_days} DAY)
            AND DATE(feature_timestamp) < DATE_SUB(CURRENT_DATE(), INTERVAL {self.comparison_days} DAY)
        """
        
        baseline_df = self.gcp.query_bigquery(baseline_query)
        
        # Query current features
        current_query = f"""
        SELECT *
        FROM `{self.config.get('gcp.project_id')}.{feature_table}`
        WHERE DATE(feature_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL {self.comparison_days} DAY)
        """
        
        current_df = self.gcp.query_bigquery(current_query)
        
        # Detect drift
        drift_results = self.detect_drift(baseline_df, current_df)
        
        return drift_results
    
    def calculate_psi(
        self,
        baseline_values: pd.Series,
        current_values: pd.Series,
        bins: int = 10
    ) -> float:
        """
        Calculate Population Stability Index (PSI).
        
        PSI is a measure of how much a distribution has shifted.
        PSI < 0.1: No significant change
        0.1 <= PSI < 0.2: Moderate change
        PSI >= 0.2: Significant change
        
        Args:
            baseline_values: Baseline feature values
            current_values: Current feature values
            bins: Number of bins for discretization
            
        Returns:
            PSI score
        """
        # Create bins based on baseline distribution
        bin_edges = np.histogram_bin_edges(baseline_values, bins=bins)
        
        # Calculate distributions
        baseline_dist, _ = np.histogram(baseline_values, bins=bin_edges)
        current_dist, _ = np.histogram(current_values, bins=bin_edges)
        
        # Convert to proportions
        baseline_prop = baseline_dist / len(baseline_values)
        current_prop = current_dist / len(current_values)
        
        # Avoid division by zero
        baseline_prop = np.where(baseline_prop == 0, 0.0001, baseline_prop)
        current_prop = np.where(current_prop == 0, 0.0001, current_prop)
        
        # Calculate PSI
        psi = np.sum((current_prop - baseline_prop) * np.log(current_prop / baseline_prop))
        
        return float(psi)
    
    def save_drift_report(
        self,
        drift_results: Dict[str, Any],
        report_path: Optional[str] = None
    ):
        """
        Save drift detection report to BigQuery.
        
        Args:
            drift_results: Drift detection results
            report_path: BigQuery table path (e.g., 'dataset.table')
        """
        if report_path is None:
            dataset = self.config.get("bigquery.dataset_monitoring", "feature_monitoring")
            report_path = f"{dataset}.drift_reports"
        
        # Convert to DataFrame
        report_records = []
        
        for feature, drift_info in drift_results['feature_drift_scores'].items():
            report_records.append({
                'detection_timestamp': drift_results['timestamp'],
                'feature_name': feature,
                'drift_score': drift_info['drift_score'],
                'drift_detected': drift_info['drift_detected'],
                'baseline_mean': drift_info['baseline_mean'],
                'current_mean': drift_info['current_mean'],
                'baseline_std': drift_info['baseline_std'],
                'current_std': drift_info['current_std'],
                'baseline_records': drift_results['baseline_records'],
                'current_records': drift_results['current_records']
            })
        
        report_df = pd.DataFrame(report_records)
        
        # Save to BigQuery
        dataset_id, table_id = report_path.split('.')
        self.gcp.load_dataframe_to_bigquery(
            report_df,
            dataset_id,
            table_id,
            write_disposition="WRITE_APPEND"
        )
        
        logger.info(f"Saved drift report to {report_path}")
    
    def monitor_feature_drift(
        self,
        entity_type: str = "users",
        alert_on_drift: bool = True
    ) -> Dict[str, Any]:
        """
        Monitor feature drift and optionally send alerts.
        
        Args:
            entity_type: Entity type to monitor
            alert_on_drift: Whether to send alerts if drift detected
            
        Returns:
            Drift monitoring results
        """
        logger.info(f"Monitoring feature drift for {entity_type}")
        
        # Detect drift
        drift_results = self.detect_drift_from_bigquery(entity_type=entity_type)
        
        # Save report
        self.save_drift_report(drift_results)
        
        # Send alerts if drift detected
        if alert_on_drift and drift_results['has_drift']:
            self._send_drift_alert(drift_results, entity_type)
        
        return drift_results
    
    def _send_drift_alert(self, drift_results: Dict[str, Any], entity_type: str):
        """
        Send drift alert (placeholder for actual alerting implementation).
        
        Args:
            drift_results: Drift detection results
            entity_type: Entity type
        """
        logger.warning(
            f"DRIFT ALERT: Detected drift in {len(drift_results['drifted_features'])} features "
            f"for entity type '{entity_type}'. "
            f"Drifted features: {', '.join(drift_results['drifted_features'][:5])}"
        )
        
        # TODO: Implement actual alerting (email, Slack, PagerDuty, etc.)
        # Example:
        # - Send email to data-team@example.com
        # - Post to Slack channel
        # - Create incident in PagerDuty
