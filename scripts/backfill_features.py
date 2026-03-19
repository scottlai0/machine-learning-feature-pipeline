"""
Backfill historical features for training data.

Computes features for historical dates to create point-in-time correct training datasets.
"""

import argparse
import sys
from pathlib import Path
from datetime import datetime, timedelta

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.logger import get_logger
from src.utils.config_loader import ConfigLoader
from src.feature_engineering.batch_features import BatchFeatureComputer

logger = get_logger(__name__)


def main():
    """Main backfill function."""
    parser = argparse.ArgumentParser(description="Backfill historical features")
    parser.add_argument("--start-date", required=True, help="Start date (YYYY-MM-DD)")
    parser.add_argument("--end-date", required=True, help="End date (YYYY-MM-DD)")
    parser.add_argument("--entity-type", choices=["users", "products"], default="users",
                       help="Entity type to backfill")
    parser.add_argument("--config", help="Path to config file", default=None)
    
    args = parser.parse_args()
    
    logger.info("=" * 80)
    logger.info("ML Feature Pipeline - Historical Backfill")
    logger.info("=" * 80)
    
    # Parse dates
    start_date = datetime.strptime(args.start_date, "%Y-%m-%d")
    end_date = datetime.strptime(args.end_date, "%Y-%m-%d")
    
    logger.info(f"Backfilling {args.entity_type} features from {start_date.date()} to {end_date.date()}")
    
    # Load configuration
    config = ConfigLoader(config_path=args.config)
    computer = BatchFeatureComputer(config)
    
    # Run backfill
    computer.backfill_features(
        start_date=start_date,
        end_date=end_date,
        entity_type=args.entity_type
    )
    
    logger.info("=" * 80)
    logger.info("✅ Backfill completed!")
    logger.info("=" * 80)


if __name__ == "__main__":
    main()
