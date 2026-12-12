import os
from pathlib import Path

import pyarrow as pa
import pytest

from downloader import download_binance_perp_15m as binance
from stockagent.data import partitioned_parquet as parts
from stockagent.data.working_parquet import store_table


def write_base(path, extra=False):
    dates = ['2026-01-01 00:00:00', '2026-01-01 00:01:00']
    if extra:
        dates.append('2026-01-01 00:02:00')
    store_table(path, pa.table({'date': dates, 'close': [100.] * len(dates)}),
                partition_rows=2, source_identity={'example': True})


def run_base(path, proof):
    return binance.CandleBaseCoverage(path, binance._load_existing_info, proofs=proof).read()


def test_base_proof_survives_reader_restart_but_not_source_change(tmp_path, monkeypatch):
    path = tmp_path/'ASSET_features.parquet'
    write_base(path)
    original_hash = parts.stable_payload_hash
    hashed_members = []

    def observe_hash(path, signature):
        hashed_members.append(path)
        return original_hash(path, signature)

    monkeypatch.setattr(parts, 'stable_payload_hash', observe_hash)
    parts.clear_source_validation_cache()
    cold = binance.CandleBaseProofs(tmp_path)
    if cold.binding is None:
        pytest.skip('fixture filesystem has no eligible local mount identity')
    expected = run_base(path, cold)
    assert expected.rows == 2 and expected.error is None and len(hashed_members) == 1
    cold.save()
    parts.clear_source_validation_cache()
    hashed_members.clear()
    warm = binance.CandleBaseProofs(tmp_path)
    assert run_base(path, warm) == expected and warm.hits == 1 and not hashed_members
    # Neither a normal reader nor an explicit independent readback inherits
    # a digest that wasn't recalculated inside this process.
    with parts.ParquetSource(path) as source:
        member = source.members[0]
        assert source.read().num_rows == 2
    assert len(hashed_members) == 1
    with pytest.raises(ValueError, match='independent readback'):
        parts.ParquetSource(path, verify_cache=False, _member_witness=warm)

    advanced = binance.CandleBaseCoverage(path, binance._load_existing_info, proofs=warm)
    assert advanced.read() == expected
    write_base(path, extra=True)
    actual = advanced.read()
    assert actual.rows == 3 and actual.error is None
    assert warm.misses == 1

    before = member.stat()
    member.chmod(0o600)
    with member.open('r+b') as stream:
        stream.write(b'XX')
    member.chmod(0o444)
    os.utime(member, ns=(before.st_atime_ns, before.st_mtime_ns))
    corrupted = advanced.read()
    assert 'content proof mismatch' in corrupted.error


def test_boot_or_corrupt_proof_revalidates_full_base(tmp_path, monkeypatch):
    path = tmp_path/'ASSET_features.parquet'
    write_base(path)
    proof = binance.CandleBaseProofs(tmp_path)
    if proof.binding is None:
        pytest.skip('fixture filesystem has no eligible local mount identity')
    assert run_base(path, proof).error is None
    proof.save()
    before = proof.path.read_bytes()
    boot = list(proof.binding)
    boot[1] = 'different-kernel-boot'
    with monkeypatch.context() as changed:
        changed.setattr(binance.CandleBaseProofs, '_binding', lambda self: boot)
        after_boot = binance.CandleBaseProofs(tmp_path)
        assert run_base(path, after_boot).error is None and after_boot.hits == 0
    proof.path.write_bytes(before.replace(b'"sha256":"', b'"sha256":"bad-'))
    corrupt = binance.CandleBaseProofs(tmp_path)
    assert run_base(path, corrupt).error is None and corrupt.hits == 0


def test_bybit_inventory_inherits_failed_symbols_base_proof_through_writer_alias(tmp_path, monkeypatch):
    from downloader import download_bybit_perp_daily as bybit

    monkeypatch.chdir(tmp_path)
    physical = tmp_path / 'physical'
    physical.mkdir()
    alias = Path('writer')
    alias.symlink_to(physical, target_is_directory=True)
    source = alias / 'ASSET_features.parquet'
    write_base(source)
    cold = bybit.CandleBaseProofs(alias)
    if cold.binding is None:
        pytest.skip('fixture filesystem has no eligible local mount identity')
    coverage = bybit.CandleBaseCoverage(source, bybit._load_existing_candle_info,
                                       proofs=cold, require_contiguous=False)
    assert coverage.read().rows == 2
    failure = bybit.DownloadResult('crypto_bybit_perp', 'ASSET', 'ASSET', 'linear', 'failed', 0, None)
    result = bybit._stored_parquet_inventory(alias, current_codes={'ASSET'},
                                           locked_results=[failure], base_proofs=cold)
    assert result['stored_row_count'] == 2 and cold.hits == 1 and cold.misses == 1
    cold.save()
    warm = bybit.CandleBaseProofs(alias)
    result = bybit._stored_parquet_inventory(alias, current_codes={'ASSET'},
                                           locked_results=[failure], base_proofs=warm)
    assert result['stored_row_count'] == 2
    assert warm.hits == 1 and warm.misses == 0
