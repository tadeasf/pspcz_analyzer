#!/usr/bin/env python
"""Fill the Elasticsearch search index from the local cache.

The backend re-indexes a period after each pipeline run; this script does the
first fill, or periods outside AI_PERIODS_LIMIT. Needs ELASTIC_URL.

Usage:
    uv run python -m scripts.index_search --period 10
    uv run python -m scripts.index_search --all
"""

import argparse
import sys

from loguru import logger

from pspcz_analyzer.config import DEFAULT_PERIOD, ELASTIC_URL, PERIOD_ORGAN_IDS
from pspcz_analyzer.services.data_reader import DataReader
from pspcz_analyzer.services.search_index import index_period


def main() -> int:
    """Index the requested periods; exit code 1 when search is not configured."""
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--period", type=int, default=DEFAULT_PERIOD)
    group.add_argument("--all", action="store_true", help="every period, newest first")
    args = parser.parse_args()
    if not ELASTIC_URL:
        logger.error("ELASTIC_URL is not set")
        return 1
    periods = sorted(PERIOD_ORGAN_IDS, reverse=True) if args.all else [args.period]
    reader = DataReader()
    reader.initialize(periods[0])
    for period in periods:
        index_period(reader.get_period(period), reader.tisk_text)
        reader._periods.pop(period, None)  # one period in memory at a time
    return 0


if __name__ == "__main__":
    sys.exit(main())
