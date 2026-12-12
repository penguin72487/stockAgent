"""Canonical Parquet reader bootstrap for direct downloader CLI execution."""
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from stockagent.data.polars_io import read_parquet, read_parquet_schema, scan_parquet
from stockagent.data import parquet_io as parquet
from stockagent.data import polars_io as polars

__all__ = ['read_parquet', 'read_parquet_schema', 'scan_parquet', 'parquet', 'polars']
