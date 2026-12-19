"""Public contract tests. No private deployment, real market, or archive path required."""
from dataclasses import asdict, replace
import base64
from copy import deepcopy
from hashlib import sha256
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from downloader import ohlcv_hot_tail
from stockagent.data import parquet_lineage
from stockagent.data.tw_public_incremental import table_content_sha256
from tools.stockagent_history import HistoryPin, RestoredVersion, open_version


def digest(obj):
    return sha256(json.dumps(obj, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def fixture():
    name = '測試_features.parquet'
    table = pa.table({'date': pa.array(['2026-01-01 00:00:00', '2026-01-01 00:01:00'],
                                       type=pa.large_string()),
                     'close': pa.array([None, -0.0], type=pa.float64())},
                     metadata={b'origin': b'old'})
    output = pa.BufferOutputStream()
    pq.write_table(table.replace_schema_metadata(None), output, compression='zstd')
    data = output.getvalue().to_pybytes()
    typed = table_content_sha256(table)
    part = dict(key='0'*20, row_start=0, rows=2, values_sha256=typed, sha256=sha256(data).hexdigest(),
                path=name+'.manifest.json.parts/p_'+typed+'_'+'a'*32+'.parquet', bytes=len(data))
    info = dict(contract='provider_native_working_table_v1', root='data_okx', logical_name=name,
                working_layout='minute_hot_tail_v1', partition_rows=8192)
    doc = dict(contract='ordered_row_parts_parquet_v1', source_identity=info, partition_rows=8192,
               date_column=None, period='rows', rows=2, members=[part],
               schema=base64.b64encode(table.schema.serialize().to_pybytes()).decode())
    token = digest(doc)
    control = json.dumps(dict(doc, manifest_sha256=token), indent=2).encode()
    pin = HistoryPin('okx', 1, 'a'*64, token, sha256(control).hexdigest(),
                     digest(['okx', '1m/_hot_tail/' + name, 'utc_1m_tail']))
    restored = RestoredVersion(control, (data,), 'b'*64, 'c'*64)
    return pin, restored, table


def test_exact_tail_and_byte_lineage(monkeypatch):
    pin, restored, table = fixture()
    calls = []

    def load(asked):
        calls.append(asked)
        return restored

    def forbidden(*args, **kwargs):
        raise AssertionError('current pointer lookup is not a historical read')

    monkeypatch.setattr(ohlcv_hot_tail, 'logical_parts', forbidden)
    snapshot = open_version(pin, load)
    assert snapshot.table().equals(table, check_metadata=True)
    assert snapshot.table(columns=['close'], tail_rows=1).num_rows == 1
    assert snapshot.scan().collect().height == 2
    logical = ohlcv_hot_tail.read_logical_parquet(Path('unmounted'), pinned_parts=(snapshot,))
    assert logical.to_arrow().equals(table)
    assert calls == [pin]
    rec = snapshot.snapshot_record()
    assert HistoryPin.from_record(rec['pin']) == pin
    assert HistoryPin.from_lineage('okx', 1, pin.receipt, snapshot.identity) == pin
    assert digest(snapshot.identity) == rec['lineage_sha256']
    assert pin.generation != pin.control
    assert list(parquet_lineage.inventory_hashes(snapshot.identity, '1m/_hot_tail/測試_features.parquet').values()) == [
        pin.control, sha256(restored.parts[0]).hexdigest()]
    snapshot.identity['rows'] += 1
    with pytest.raises(ValueError):
        snapshot.table()


def test_explicit_base_and_tail_only():
    pin, restored, _ = fixture()
    snapshot = open_version(pin, lambda _: restored)

    class PinnedBase:
        path = 'synthetic:pinned-base'
        schema = snapshot.schema

        def table(self, **kwargs):
            return pa.table({'date': ['2025-12-31 23:59:00', '2026-01-01 00:00:00'],
                             'close': [3.0, 4.0]}, schema=self.schema)

    merged = ohlcv_hot_tail.read_logical_parquet(Path('unmounted'), pinned_parts=(PinnedBase(), snapshot))
    assert merged.height == 3 and merged['close'].to_list() == [3.0, 4.0, -0.0]


@pytest.mark.parametrize('field,value', [('control', '1'*64), ('generation', '1'*64),
                                          ('scope', '1'*64), ('market', 'binance')])
def test_mismatched_version(field, value):
    pin, restored, _ = fixture()
    with pytest.raises(ValueError):
        open_version(replace(pin, **{field: value}), lambda _: restored)


@pytest.mark.parametrize('bad', [b'', b'truncated', None])
def test_bad_member(bad):
    pin, restored, _ = fixture()
    with pytest.raises(ValueError):
        open_version(pin, lambda _: replace(restored, parts=(bad,)))


def test_no_fallback_or_path_selection():
    pin, restored, _ = fixture()
    for extra in (dict(path='/etc/passwd'), dict(latest=True), dict(ordinal=True), dict(market='bybit'),
                  dict(generation='../bad'), dict(receipt=''), dict(contract='current')):
        with pytest.raises(ValueError):
            HistoryPin.from_record({**asdict(pin), **extra})
    with pytest.raises(ValueError):
        HistoryPin.from_record({'market': 'okx'})

    def missing(_):
        raise FileNotFoundError('no accepted history')

    with pytest.raises(FileNotFoundError):
        open_version(pin, missing)
    with pytest.raises(ValueError):
        open_version(pin, lambda _: replace(restored, donor_generation=pin.generation))
    snapshot = open_version(pin, lambda _: restored)
    old = deepcopy(snapshot.identity)
    old['files'][1]['bytes'] += 1
    with pytest.raises(RuntimeError):
        open_version(pin, lambda _: restored, expected_lineage=old)
    with pytest.raises(ValueError):
        snapshot.table(columns=['unknown'])
    with pytest.raises(ValueError):
        snapshot.table(filters=[('date', '>=', '2026')])
    with pytest.raises(ValueError):
        snapshot.table(tail_rows=0)
