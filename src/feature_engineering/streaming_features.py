"""
Streaming feature computation module.

Computes features in real-time from streaming data sources (Pub/Sub).
Uses Apache Beam for stream processing.
"""

from typing import Dict, List, Optional, Any
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms import window
from datetime import datetime
import json

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader
from src.feature_engineering.feature_transforms import FeatureTransforms

logger = get_logger(__name__)


class StreamingFeatureComputer:
    """
    Streaming feature computation engine.
    
    Processes real-time events from Pub/Sub and computes streaming features.
    
    Example:
        >>> config = ConfigLoader()
        >>> computer = StreamingFeatureComputer(config)
        >>> computer.run_streaming_pipeline()
    """
    
    def __init__(self, config: ConfigLoader):
        """
        Initialize streaming feature computer.
        
        Args:
            config: Configuration loader instance
        """
        self.config = config
        self.transforms = FeatureTransforms()
        
        self.project_id = config.get_required("gcp.project_id")
        self.pubsub_topic = config.get("feature_engineering.streaming.pubsub_topic")
        self.pubsub_subscription = config.get("feature_engineering.streaming.pubsub_subscription")
        self.window_size = config.get("feature_engineering.streaming.window_size_seconds", 300)
    
    def run_streaming_pipeline(self, pipeline_options: Optional[PipelineOptions] = None):
        """
        Run streaming feature computation pipeline.
        
        Args:
            pipeline_options: Apache Beam pipeline options
        """
        if pipeline_options is None:
            pipeline_options = PipelineOptions([
                f'--project={self.project_id}',
                '--runner=DataflowRunner',
                '--streaming',
                f'--temp_location={self.config.get("dataflow.temp_location")}',
                f'--staging_location={self.config.get("dataflow.staging_location")}',
            ])
        
        logger.info("Starting streaming feature pipeline")
        
        with beam.Pipeline(options=pipeline_options) as pipeline:
            # Read from Pub/Sub
            events = (
                pipeline
                | 'Read from Pub/Sub' >> beam.io.ReadFromPubSub(
                    subscription=f'projects/{self.project_id}/subscriptions/{self.pubsub_subscription}'
                )
                | 'Parse JSON' >> beam.Map(self._parse_event)
                | 'Filter Valid Events' >> beam.Filter(lambda x: x is not None)
            )
            
            # Compute session features
            session_features = (
                events
                | 'Extract Session Key' >> beam.Map(lambda x: (x['user_id'], x))
                | 'Session Window' >> beam.WindowInto(
                    window.Sessions(gap_size=30 * 60)  # 30-minute session gap
                )
                | 'Compute Session Features' >> beam.CombinePerKey(SessionFeatureAggregator())
                | 'Format Session Features' >> beam.Map(self._format_session_features)
            )
            
            # Compute windowed aggregations (5-minute windows)
            windowed_features = (
                events
                | 'Extract User Key' >> beam.Map(lambda x: (x['user_id'], x))
                | 'Fixed Window' >> beam.WindowInto(
                    window.FixedWindows(self.window_size)
                )
                | 'Compute Window Features' >> beam.CombinePerKey(WindowFeatureAggregator())
                | 'Format Window Features' >> beam.Map(self._format_window_features)
            )
            
            # Write session features to BigQuery
            session_features | 'Write Session Features' >> beam.io.WriteToBigQuery(
                table=f'{self.project_id}:{self.config.get("bigquery.dataset_features")}.streaming_session_features',
                schema=self._get_session_feature_schema(),
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
            )
            
            # Write windowed features to BigQuery
            windowed_features | 'Write Window Features' >> beam.io.WriteToBigQuery(
                table=f'{self.project_id}:{self.config.get("bigquery.dataset_features")}.streaming_window_features',
                schema=self._get_window_feature_schema(),
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
                create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED
            )
        
        logger.info("Streaming feature pipeline completed")
    
    def _parse_event(self, message: bytes) -> Optional[Dict[str, Any]]:
        """Parse Pub/Sub message to event dictionary."""
        try:
            event = json.loads(message.decode('utf-8'))
            
            # Validate required fields
            required_fields = ['user_id', 'event_type', 'event_timestamp']
            if not all(field in event for field in required_fields):
                logger.warning(f"Event missing required fields: {event}")
                return None
            
            return event
        except Exception as e:
            logger.error(f"Failed to parse event: {e}")
            return None
    
    def _format_session_features(self, kv: tuple) -> Dict[str, Any]:
        """Format session features for BigQuery."""
        user_id, features = kv
        
        return {
            'user_id': user_id,
            'session_start': features['session_start'],
            'session_end': features['session_end'],
            'session_duration_minutes': features['session_duration_minutes'],
            'page_views': features['page_views'],
            'clicks': features['clicks'],
            'events_count': features['events_count'],
            'computed_at': datetime.utcnow().isoformat()
        }
    
    def _format_window_features(self, kv: tuple) -> Dict[str, Any]:
        """Format windowed features for BigQuery."""
        user_id, features = kv
        
        return {
            'user_id': user_id,
            'window_start': features['window_start'],
            'window_end': features['window_end'],
            'page_views_5m': features['page_views'],
            'clicks_5m': features['clicks'],
            'events_count_5m': features['events_count'],
            'unique_pages_5m': features['unique_pages'],
            'computed_at': datetime.utcnow().isoformat()
        }
    
    def _get_session_feature_schema(self) -> str:
        """Get BigQuery schema for session features."""
        return {
            'fields': [
                {'name': 'user_id', 'type': 'STRING', 'mode': 'REQUIRED'},
                {'name': 'session_start', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                {'name': 'session_end', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                {'name': 'session_duration_minutes', 'type': 'FLOAT', 'mode': 'REQUIRED'},
                {'name': 'page_views', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'clicks', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'events_count', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'computed_at', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
            ]
        }
    
    def _get_window_feature_schema(self) -> str:
        """Get BigQuery schema for windowed features."""
        return {
            'fields': [
                {'name': 'user_id', 'type': 'STRING', 'mode': 'REQUIRED'},
                {'name': 'window_start', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                {'name': 'window_end', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
                {'name': 'page_views_5m', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'clicks_5m', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'events_count_5m', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'unique_pages_5m', 'type': 'INTEGER', 'mode': 'REQUIRED'},
                {'name': 'computed_at', 'type': 'TIMESTAMP', 'mode': 'REQUIRED'},
            ]
        }


class SessionFeatureAggregator(beam.CombineFn):
    """Aggregator for session-level features."""
    
    def create_accumulator(self):
        """Create empty accumulator."""
        return {
            'session_start': None,
            'session_end': None,
            'page_views': 0,
            'clicks': 0,
            'events_count': 0,
            'events': []
        }
    
    def add_input(self, accumulator, event):
        """Add event to accumulator."""
        timestamp = datetime.fromisoformat(event['event_timestamp'].replace('Z', '+00:00'))
        
        if accumulator['session_start'] is None or timestamp < accumulator['session_start']:
            accumulator['session_start'] = timestamp
        
        if accumulator['session_end'] is None or timestamp > accumulator['session_end']:
            accumulator['session_end'] = timestamp
        
        if event['event_type'] == 'page_view':
            accumulator['page_views'] += 1
        elif event['event_type'] == 'click':
            accumulator['clicks'] += 1
        
        accumulator['events_count'] += 1
        accumulator['events'].append(event)
        
        return accumulator
    
    def merge_accumulators(self, accumulators):
        """Merge multiple accumulators."""
        merged = self.create_accumulator()
        
        for acc in accumulators:
            if acc['session_start']:
                if merged['session_start'] is None or acc['session_start'] < merged['session_start']:
                    merged['session_start'] = acc['session_start']
            
            if acc['session_end']:
                if merged['session_end'] is None or acc['session_end'] > merged['session_end']:
                    merged['session_end'] = acc['session_end']
            
            merged['page_views'] += acc['page_views']
            merged['clicks'] += acc['clicks']
            merged['events_count'] += acc['events_count']
            merged['events'].extend(acc['events'])
        
        return merged
    
    def extract_output(self, accumulator):
        """Extract final output from accumulator."""
        if accumulator['session_start'] and accumulator['session_end']:
            duration = (accumulator['session_end'] - accumulator['session_start']).total_seconds() / 60
        else:
            duration = 0
        
        return {
            'session_start': accumulator['session_start'].isoformat() if accumulator['session_start'] else None,
            'session_end': accumulator['session_end'].isoformat() if accumulator['session_end'] else None,
            'session_duration_minutes': duration,
            'page_views': accumulator['page_views'],
            'clicks': accumulator['clicks'],
            'events_count': accumulator['events_count']
        }


class WindowFeatureAggregator(beam.CombineFn):
    """Aggregator for windowed features."""
    
    def create_accumulator(self):
        """Create empty accumulator."""
        return {
            'window_start': None,
            'window_end': None,
            'page_views': 0,
            'clicks': 0,
            'events_count': 0,
            'unique_pages': set()
        }
    
    def add_input(self, accumulator, event):
        """Add event to accumulator."""
        timestamp = datetime.fromisoformat(event['event_timestamp'].replace('Z', '+00:00'))
        
        if accumulator['window_start'] is None or timestamp < accumulator['window_start']:
            accumulator['window_start'] = timestamp
        
        if accumulator['window_end'] is None or timestamp > accumulator['window_end']:
            accumulator['window_end'] = timestamp
        
        if event['event_type'] == 'page_view':
            accumulator['page_views'] += 1
            if 'page_url' in event:
                accumulator['unique_pages'].add(event['page_url'])
        elif event['event_type'] == 'click':
            accumulator['clicks'] += 1
        
        accumulator['events_count'] += 1
        
        return accumulator
    
    def merge_accumulators(self, accumulators):
        """Merge multiple accumulators."""
        merged = self.create_accumulator()
        
        for acc in accumulators:
            if acc['window_start']:
                if merged['window_start'] is None or acc['window_start'] < merged['window_start']:
                    merged['window_start'] = acc['window_start']
            
            if acc['window_end']:
                if merged['window_end'] is None or acc['window_end'] > merged['window_end']:
                    merged['window_end'] = acc['window_end']
            
            merged['page_views'] += acc['page_views']
            merged['clicks'] += acc['clicks']
            merged['events_count'] += acc['events_count']
            merged['unique_pages'].update(acc['unique_pages'])
        
        return merged
    
    def extract_output(self, accumulator):
        """Extract final output from accumulator."""
        return {
            'window_start': accumulator['window_start'].isoformat() if accumulator['window_start'] else None,
            'window_end': accumulator['window_end'].isoformat() if accumulator['window_end'] else None,
            'page_views': accumulator['page_views'],
            'clicks': accumulator['clicks'],
            'events_count': accumulator['events_count'],
            'unique_pages': len(accumulator['unique_pages'])
        }
