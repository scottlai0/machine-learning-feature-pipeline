"""
Logging utility for ML Feature Pipeline.

Provides structured logging with support for both local and Cloud Logging.
"""

import logging
import sys
from typing import Optional
from datetime import datetime
import json


class JSONFormatter(logging.Formatter):
    """Custom JSON formatter for structured logging."""
    
    def format(self, record: logging.LogRecord) -> str:
        """
        Format log record as JSON.
        
        Args:
            record: Log record to format
            
        Returns:
            JSON-formatted log string
        """
        log_data = {
            "timestamp": datetime.utcnow().isoformat() + "Z",
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "function": record.funcName,
            "line": record.lineno,
        }
        
        # Add exception info if present
        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)
        
        # Add extra fields
        if hasattr(record, "extra_fields"):
            log_data.update(record.extra_fields)
        
        return json.dumps(log_data)


def get_logger(
    name: str,
    level: str = "INFO",
    format_type: str = "json",
    log_to_cloud: bool = False
) -> logging.Logger:
    """
    Get a configured logger instance.
    
    Args:
        name: Logger name (typically __name__)
        level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        format_type: Format type ('json' or 'text')
        log_to_cloud: Whether to send logs to Google Cloud Logging
        
    Returns:
        Configured logger instance
        
    Example:
        >>> logger = get_logger(__name__)
        >>> logger.info("Processing features", extra={"extra_fields": {"user_count": 100}})
    """
    logger = logging.getLogger(name)
    
    # Avoid adding handlers multiple times
    if logger.handlers:
        return logger
    
    logger.setLevel(getattr(logging, level.upper()))
    
    # Console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(getattr(logging, level.upper()))
    
    if format_type == "json":
        formatter = JSONFormatter()
    else:
        formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        )
    
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    
    # Cloud Logging handler (if enabled)
    if log_to_cloud:
        try:
            from google.cloud import logging as cloud_logging
            
            client = cloud_logging.Client()
            cloud_handler = cloud_logging.handlers.CloudLoggingHandler(client)
            cloud_handler.setLevel(getattr(logging, level.upper()))
            logger.addHandler(cloud_handler)
        except ImportError:
            logger.warning("google-cloud-logging not installed. Skipping Cloud Logging.")
        except Exception as e:
            logger.warning(f"Failed to setup Cloud Logging: {e}")
    
    return logger


class LoggerAdapter(logging.LoggerAdapter):
    """
    Logger adapter that adds context to all log messages.
    
    Example:
        >>> logger = get_logger(__name__)
        >>> context_logger = LoggerAdapter(logger, {"pipeline": "batch_features"})
        >>> context_logger.info("Processing batch")
        # Logs: {"pipeline": "batch_features", "message": "Processing batch", ...}
    """
    
    def process(self, msg: str, kwargs: dict) -> tuple:
        """Add context to log message."""
        if "extra" not in kwargs:
            kwargs["extra"] = {}
        
        if "extra_fields" not in kwargs["extra"]:
            kwargs["extra"]["extra_fields"] = {}
        
        kwargs["extra"]["extra_fields"].update(self.extra)
        
        return msg, kwargs
