"""Apply a reviewed source exclusion to exact option contract-days."""
from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path

import polars as pl

from downloader.artifact_io import sha256_file
from stockagent.data.polars_io import read_parquet


CONTRACT = 'tw_option_existing_source_research_scope_v1'
KEYS = ('date', 'product', 'series', 'strike', 'right')
KEY_SCHEMA = {'date': pl.Date, 'product': pl.String, 'series': pl.String,
              'strike': pl.Float32, 'right': pl.String}


def contract_day_keys(frame: pl.DataFrame) -> pl.DataFrame:
    """Read the same contract-day identity used by the official/FinMind audit."""
    if any(frame.schema.get(name) != dtype for name, dtype in KEY_SCHEMA.items()):
        raise ValueError('option research requires the audited contract-day key schema')
    keys = frame.select(*KEYS)
    if keys.filter(pl.any_horizontal(pl.all().is_null())
                   | (pl.col('product') == '')
                   | ~pl.col('series').str.contains(r'^\d{6}([WF][1-5])?$')
                   | ~pl.col('strike').is_finite() | (pl.col('strike') <= 0)
                   | ~pl.col('right').is_in(['C', 'P'])).height:
        raise ValueError('invalid option contract-day identities')
    return keys


def exclude_option_contract_days(frame: pl.DataFrame, exclusions: pl.DataFrame) -> pl.DataFrame:
    """Keep exact source rows outside the excluded date, expiry, strike and side."""
    contract_day_keys(frame)
    keys = contract_day_keys(exclusions)
    if keys.is_duplicated().any():
        raise ValueError('option research exclusions must have unique contract-day keys')
    return frame.join(keys, on=list(KEYS), how='anti', maintain_order='left')


def load_option_research_scope(manifest: Path, *, expected_sha256: str) -> tuple[pl.DataFrame, dict]:
    """Return the pinned exclusion keys used at the option research boundary."""
    raw = manifest.read_bytes()
    if sha256(raw).hexdigest() != expected_sha256:
        raise ValueError('option research scope differs from its approved manifest')
    doc = json.loads(raw)
    if doc.get('contract') != CONTRACT or doc.get('key_fields') != list(KEYS):
        raise ValueError('incompatible option research scope')
    pinned = doc['excluded_contract_days']
    path = Path(pinned['path'])
    if path.is_symlink() or sha256_file(path) != pinned['sha256']:
        raise ValueError('option research exclusion data changed')
    frame = read_parquet(path)
    keys = contract_day_keys(frame)
    if frame.height != pinned['rows'] or keys.is_duplicated().any():
        raise ValueError('option research exclusion count or identities differ')
    return keys, doc
