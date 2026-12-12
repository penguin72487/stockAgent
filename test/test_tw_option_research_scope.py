from datetime import date

import polars as pl
import pytest

from downloader.artifact_io import atomic_write_json, sha256_file
from stockagent.data.tw_option_research_scope import (
    CONTRACT, KEYS, KEY_SCHEMA, exclude_option_contract_days, load_option_research_scope,
)


def test_research_exclusion_is_exact_on_date_series_strike_and_side():
    first, later = date(2020, 8, 19), date(2020, 8, 20)
    options = pl.DataFrame([
        (first, 'TXO', '202009', 12_000, 'C'),
        (later, 'TXO', '202009', 12_000, 'C'),
        (first, 'TXO', '202009W1', 12_000, 'C'),
        (first, 'TXO', '202009', 12_100, 'C'),
        (first, 'TXO', '202009', 12_000, 'P'),
        (first, 'TEO', '202009', 12_000, 'C'),
    ], schema=KEY_SCHEMA, orient='row').with_row_index('original_row')
    exclusions = options.head(1).select(*KEYS)
    assert exclude_option_contract_days(options, exclusions).equals(options.tail(5))
    with pytest.raises(ValueError, match='unique contract-day'):
        exclude_option_contract_days(options, pl.concat([exclusions, exclusions]))


def test_research_scope_loader_rejects_changed_policy_and_payload(tmp_path):
    keys = pl.DataFrame([(date(2020, 8, 19), 'TXO', '202009', 12_000, 'C')],
                        schema=KEY_SCHEMA, orient='row')
    source = tmp_path / 'excluded_contract_days.parquet'
    keys.write_parquet(source)
    manifest = tmp_path / 'manifest.json'
    atomic_write_json(manifest, {'contract': CONTRACT, 'key_fields': list(KEYS),
        'excluded_contract_days': {'rows': 1, 'path': str(source), 'sha256': sha256_file(source)}})
    digest = sha256_file(manifest)
    assert load_option_research_scope(manifest, expected_sha256=digest)[0].equals(keys)
    with pytest.raises(ValueError, match='approved manifest'):
        load_option_research_scope(manifest, expected_sha256='0' * 64)
    keys.with_columns(pl.lit('P').alias('right')).write_parquet(source)
    with pytest.raises(ValueError, match='exclusion data changed'):
        load_option_research_scope(manifest, expected_sha256=digest)
