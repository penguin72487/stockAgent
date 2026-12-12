import json

import polars as pl

from downloader.artifact_io import sha256_file
from scripts import audit_finmind_option_gap_refresh as module
from scripts.audit_finmind_option_gap_refresh import refresh_day


def test_current_object_repairs_only_keys_actually_read_back(tmp_path, monkeypatch):
    root = tmp_path.resolve()
    payload = root / 'current.parquet'
    pl.DataFrame({'option_id': ['TXO'], 'contract_date': ['202611.0'],
                  'ExercisePrice': [25000.0], 'PutCall': ['C']}).write_parquet(payload)
    receipt = root / 'receipts/TaiwanOptionTick/all/2026-11-13.json'
    receipt.parent.mkdir(parents=True)
    receipt.write_text(json.dumps({'dataset': 'TaiwanOptionTick', 'data_id': '',
        'partition': '2026-11-13', 'status': 'complete', 'rows': 1,
        'parquet_path': payload.name, 'parquet_size_bytes': payload.stat().st_size,
        'sha256': sha256_file(payload)}))
    expected = pl.DataFrame({'product': ['TXO', 'TXO'], 'series': ['202611', '202611'],
        'strike': [25000.0, 25100.0], 'right': ['C', 'P'], 'session': ['day', 'day']})
    expected = expected.with_columns(pl.col('strike').cast(pl.Float32))
    result = refresh_day('2026-11-13', {'receipt': 'a' * 64}, expected, root)
    assert result['receipt_generation_changed'] is True
    assert result['finmind_status'] == 'complete_payload_sha_verified'
    assert result['now_present_keys'] == result['still_missing_keys'] == 1
    def duplicate_scan(*args):
        raise AssertionError('identical source should reuse its verified readback')

    with monkeypatch.context() as patch:
        patch.setattr(module, 'audit_day', duplicate_scan)
        reused = refresh_day('2026-11-13', {'receipt': 'a' * 64}, expected, root, result)
        assert reused == {**result, 'verification_path': 'reused_verified_identical_generation'}
    raw = payload.read_bytes()
    payload.write_bytes(bytes([raw[0] ^ 1]) + raw[1:])
    result = refresh_day('2026-11-13', {'receipt': 'a' * 64}, expected, root, reused)
    assert result['finmind_status'] == 'complete_payload_sha_mismatch'
    assert result['now_present_keys'] is None
    assert result['still_missing_keys'] is None
    assert result['missing_key_evidence'] is None


def test_missing_current_source_never_counts_as_zero_remaining_gaps(tmp_path):
    expected = pl.DataFrame({'product': ['TXO'], 'series': ['202611'],
        'strike': [25000.0], 'right': ['C'], 'session': ['day']})
    result = refresh_day('2026-11-13', {'receipt': 'a' * 64}, expected, tmp_path.resolve())
    assert result['source_status'] == 'missing_receipt'
    assert result['previous_missing_keys'] == 1
    assert result['now_present_keys'] is result['still_missing_keys'] is None
