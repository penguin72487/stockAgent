from datetime import UTC, date, datetime, timedelta
import json

from downloader import download_finmind_complement as worker
from downloader.parquet_integrity import parquet_receipt_error
from stockagent.data.partitioned_parquet import ParquetSource, read_table


NOW = datetime(2026, 11, 11, tzinfo=UTC)


def observations(count):
    return [{'date': (date(2020, 1, 1) + timedelta(days=i)).isoformat(),
             'stock_id': 'AAPL', 'Close': -0.0 if i == 7 else i + .125,
             'Volume': None if i == 8 else i} for i in range(count)]


def test_equity_append_reuses_unchanged_work_parts_and_preserves_old_generation(tmp_path):
    task = worker.Task('USStockPrice', 'AAPL', 'history', 'id_history', 0, 'pending')
    old = worker._store(tmp_path, task, observations(1024), NOW)
    first = ParquetSource(tmp_path / old['parquet_path'])
    before = [(p.stat().st_ino, p.stat().st_mtime_ns) for p in first.members]
    current = worker._store(tmp_path, task, observations(1025), NOW + timedelta(minutes=1))
    second = ParquetSource(tmp_path / current['parquet_path'])
    assert first.members == second.members[:2]
    assert before == [(p.stat().st_ino, p.stat().st_mtime_ns) for p in first.members]
    assert current['reused_rows'] == 1024 and current['written_rows'] == 1
    assert current['new_payload_bytes'] < current['logical_payload_bytes']
    assert read_table(first.path).to_pylist() == observations(1024)
    assert read_table(second.path).to_pylist() == observations(1025)
    assert parquet_receipt_error(tmp_path, current) is None


def test_equity_correction_and_shrink_write_only_affected_parts(tmp_path):
    task = worker.Task('USStockPrice', 'AAPL', 'history', 'id_history', 0, 'pending')
    old = worker._store(tmp_path, task, observations(1025), NOW)
    first = ParquetSource(tmp_path / old['parquet_path'])
    corrected = observations(1025)
    corrected[0]['Close'] = -12.75
    current = worker._store(tmp_path, task, corrected, NOW + timedelta(minutes=1))
    second = ParquetSource(tmp_path / current['parquet_path'])
    assert second.members[1:] == first.members[1:]
    assert current['written_rows'] == 512 and current['reused_rows'] == 513
    assert read_table(second.path).to_pylist() == corrected
    shrunk = worker._store(tmp_path, task, corrected[:1024], NOW + timedelta(minutes=2))
    assert shrunk['written_rows'] == 0 and shrunk['reused_rows'] == 1024
    assert read_table(tmp_path / shrunk['parquet_path']).to_pylist() == corrected[:1024]
    assert read_table(first.path).to_pylist() == observations(1025)


def test_unchanged_equity_work_pointer_is_reused_and_member_tampering_is_not_cached(tmp_path):
    task = worker.Task('USStockPrice', 'AAPL', 'history', 'id_history', 0, 'pending')
    old = worker._store(tmp_path, task, observations(513), NOW)
    pointer = next((tmp_path / 'parquet/USStockPrice').glob('*/history/*.manifest.json'))
    before = pointer.stat()
    current = worker._store(tmp_path, task, observations(513), NOW + timedelta(minutes=1))
    assert current['parquet_path'] == old['parquet_path']
    assert pointer.stat().st_ino == before.st_ino and pointer.stat().st_mtime_ns == before.st_mtime_ns
    assert current['new_payload_bytes'] == 0
    assert parquet_receipt_error(tmp_path, current) is None
    source = ParquetSource(tmp_path / current['parquet_path'])
    member = source.members[-1]
    member.chmod(0o644)
    member.write_bytes(b'corrupt member, unchanged manifest')
    assert parquet_receipt_error(tmp_path, current) is not None


def test_new_history_endpoints_reuse_parts_and_keep_source_values(tmp_path):
    for dataset, identifier, field in (
        ('TaiwanStockBrokerDailyConcentration', '2330', 'top_buy_volume'),
        ('TaiwanStockDayTradingBorrowingFeeRate', '', 'InvestorBorrowedShares'),
    ):
        task = worker.Task(dataset, identifier, 'history', 'id_history', 2, 'pending')
        source = [{'date': r['date'], 'stock_id': '2330', field: r['Volume']} for r in observations(513)]
        first = worker._store(tmp_path, task, source[:512], NOW)
        last = worker._store(tmp_path, task, source, NOW + timedelta(minutes=1))
        assert last['storage_contract_version'] == 3 and last['reused_rows'] == 512
        assert last['written_rows'] == 1
        assert read_table(tmp_path / first['parquet_path']).to_pylist() == source[:512]
        assert read_table(tmp_path / last['parquet_path']).to_pylist() == source


def test_schema_growth_preserves_new_fields_and_prior_typed_history(tmp_path):
    task = worker.Task('USStockPrice', 'AAPL', 'history', 'id_history', 0, 'pending')
    source = observations(513)
    first = worker._store(tmp_path, task, source, NOW)
    changed = [{**row, 'provider_added_field': None if i else -1.25} for i, row in enumerate(source)]
    second = worker._store(tmp_path, task, changed, NOW + timedelta(minutes=1))
    assert first['storage_schema_sha256'] != second['storage_schema_sha256']
    assert read_table(tmp_path / first['parquet_path']).to_pylist() == source
    assert read_table(tmp_path / second['parquet_path']).to_pylist() == changed
    third = worker._store(tmp_path, task, changed, NOW + timedelta(minutes=2))
    assert third['new_payload_bytes'] == 0 and third['parquet_path'] == second['parquet_path']
    assert parquet_receipt_error(tmp_path, first) is None
    assert parquet_receipt_error(tmp_path, third) is None


def test_other_full_histories_use_the_same_incremental_writer(tmp_path):
    task = worker.Task(worker.LONG_INSTITUTIONAL, 'AAPL', 'history', 'id_history', 0, 'pending')
    rows = [{'date': r['date'], 'stock_id': 'AAPL', 'buy': r['Close']}
            for r in observations(1025)]
    old = worker._store(tmp_path, task, rows[:1024], NOW)
    new = worker._store(tmp_path, task, rows, NOW + timedelta(minutes=1))
    assert new['storage_contract_version'] == 3
    assert new['reused_rows'] == 1024 and new['written_rows'] == 1
    assert read_table(tmp_path / old['parquet_path']).to_pylist() == rows[:1024]
    assert read_table(tmp_path / new['parquet_path']).to_pylist() == rows


def test_us_minute_increment_can_write_without_mutating_the_readonly_baseline(tmp_path, monkeypatch):
    import errno
    from pathlib import Path
    import hashlib

    task = worker.Task('USStockPriceMinute', 'ARVN', '2026-10-27', 'id_day', 8, 'pending')
    identifier = hashlib.sha256(task.data_id.encode()).hexdigest()[:12]
    original = tmp_path / 'receipts' / task.dataset / identifier / f'{task.partition}.json'
    original.parent.mkdir(parents=True)
    prior = json.dumps({'rows': 1, 'proof': 'retained exact original receipt'}).encode()
    original.write_bytes(prior)
    native_mkdir = Path.mkdir

    def readonly(self, *args, **kwargs):
        if any(self.is_relative_to(tmp_path / kind / task.dataset)
               for kind in ('parquet', 'receipts', 'receipt_history')):
            raise OSError(errno.EROFS, 'read-only retained source')
        return native_mkdir(self, *args, **kwargs)

    monkeypatch.setattr(Path, 'mkdir', readonly)
    rows = [{'date': task.partition + ' 13:31:00', 'stock_id': 'ARVN', 'volume': 19,
             'open': -0.0, 'high': .25, 'low': -.25, 'close': None}]
    receipt = worker._store(tmp_path, task, rows, NOW)
    assert receipt['workspace_layout'] == 'finmind_retained_baseline_incremental_work_v1'
    assert receipt['receipt_path'].startswith('working_incremental_v1/receipts/')
    assert receipt['parquet_path'].startswith('working_incremental_v1/parquet/')
    assert original.read_bytes() == prior
    archives = list((tmp_path / 'working_incremental_v1/receipt_history').rglob('*.json'))
    assert [p.read_bytes() for p in archives] == [prior]
    assert read_table(tmp_path / receipt['parquet_path']).to_pylist() == rows
    assert parquet_receipt_error(tmp_path, receipt) is None
    import pytest
    with pytest.raises(worker.SourceError, match='unexpected_empty_after_nonempty'):
        worker._store(tmp_path, task, [], NOW)
    assert (tmp_path / receipt['receipt_path']).is_file()


def test_incremental_minute_work_cannot_redirect_to_another_source_root(tmp_path):
    import pytest
    target = tmp_path / 'outside'
    target.mkdir()
    root = tmp_path / 'owner'
    root.mkdir()
    (root / 'working_incremental_v1').symlink_to(target, target_is_directory=True)
    task = worker.Task('USStockPriceMinute', 'AAPL', '2026-11-10', 'id_day', 8, 'pending')
    with pytest.raises(worker.SourceError, match='incremental_workspace_identity_mismatch'):
        worker._working_root(root, task)
    assert not list(target.iterdir())


def test_manifest_integrity_memo_binds_every_part_and_survives_persistence(tmp_path, monkeypatch):
    from pathlib import Path
    from downloader import parquet_integrity as integrity
    from stockagent.data import partitioned_parquet as parts
    task = worker.Task('USStockPrice', 'AAPL', 'history', 'id_history', 0, 'pending')
    receipt = worker._store(tmp_path, task, observations(513), NOW)
    memo = {}
    assert integrity.parquet_receipt_error(tmp_path, receipt, verification_cache=memo) is None
    path = tmp_path / 'verification.json'
    assert integrity.write_verification_cache(path, memo)
    memo = integrity.read_verification_cache(path)
    native = parts.stable_payload_hash
    monkeypatch.setattr(parts, 'stable_payload_hash', lambda *_: (_ for _ in ()).throw(
        AssertionError('unchanged complete member inventory must reuse its same-day SHA proof')))
    assert integrity.parquet_receipt_error(tmp_path, receipt, verification_cache=memo) is None
    monkeypatch.setattr(parts, 'stable_payload_hash', native)
    entry = next(iter(memo.values()))
    omitted = entry['members'].pop()
    # A missing vector entry cannot disguise a corrupt historical member.
    member = Path(omitted[0]);member.chmod(0o644);member.write_bytes(b'corrupted part')
    assert integrity.parquet_receipt_error(tmp_path, receipt, verification_cache=memo) is not None
