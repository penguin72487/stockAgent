from datetime import date

import polars as pl
import pytest

from downloader.artifact_io import atomic_write_json, sha256_file
from scripts.build_tw_futures_clock_research_scope import KEYS, UNKNOWN, reviewed_clock


def test_reviewed_clock_excludes_only_the_exact_unverified_contract_day(tmp_path):
    first, second = date(2016, 11, 7), date(2016, 11, 8)
    entries = pl.DataFrame({
        'date': [first, first, second, second],
        'physical_contract': ['TX:201611@g0', 'TX:201611@g1', 'TX:201611@g0', 'MTX:201611@g0'],
        'entry_quote': [None, 9200.0, 9190.0, None],
        'entry_volume': [0.0, 5.0, 2.0, 0.0],
        'status': [UNKNOWN, 'observed_minute', 'observed_minute', 'verified_no_window_trade'],
    })
    source, manifest = tmp_path / 'entries.parquet', tmp_path / 'manifest.json'
    entries.write_parquet(source)
    atomic_write_json(manifest, {'entries_sha256': sha256_file(source), 'rows': entries.height,
                                'coverage_gaps': 1, 'counts': {'observed_minute': 2}})
    digest = sha256_file(manifest)
    universe, _ = reviewed_clock(manifest, digest, entries.slice(0, 1).select(*KEYS))
    assert universe.equals(entries.slice(1, 2))
    assert universe['date'].n_unique() == 2
    with pytest.raises(ValueError, match='actual unverified clock keys'):
        reviewed_clock(manifest, digest, entries.slice(1, 1).select(*KEYS))
