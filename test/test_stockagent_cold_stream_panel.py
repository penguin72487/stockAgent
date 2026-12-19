"""Synthetic locked inputs run through the native OHLCV and training panel converters."""
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pytest

from tools import stockagent_cold_stream_panel as adapter
from tools import stockagent_cold_history as cold
from tools import stockagent_cold_stream as stream


def source(hot=False):
    refs = object.__new__(stream.References)
    refs.pin = '1'*64
    refs.retained_pin = None
    symbol = 'BTCUSDTSWAP_features.parquet'
    entries, logs, opened = [], [], {}
    for i in range(2 if hot else 1):
        start = 2 if i else 0
        dates = [datetime(2025, 1, 1) + timedelta(minutes=start+n) for n in range(3)]
        values = [11., 12., 13.] if not i else [25., 26., 27.]
        table = pa.table(dict(date=dates, open=values, max=values, min=values, close=values, Trading_Volume=values,
                              adjclose=values, lifecycle_reset=[0., 0., 0.], unused=values))
        pin = cold.ColdPin('okx', i, '2'*64, str(i+3)*64, '5'*64, '6'*64)
        identity = {'logical_name':symbol, 'rows':3}
        record = dict(pin=stream.asdict(pin), lineage_sha256=cold.history._digest(identity),
                      references=refs.pin, primary_generation='7'*64, dictionary_sha256='8'*64,
                      retained_references=None)
        entries.append(dict(record=record, receipt_sha256=None))
        area = '1m/_hot_tail' if i else '1m'
        row = dict(folder=area+'/_working_incremental_v1/'+'f'*24+'/'+symbol+'.manifest.json.parts',
                   primary_generation='7'*64)

        def read(*, columns=None, tail_rows=None, raw=table, **unused):
            logs.append(columns)
            result = raw if columns is None else raw.select(columns)
            return result if tail_rows is None else result.slice(max(0, len(result)-tail_rows))

        opened[pin] = SimpleNamespace(pin=pin, identity=identity, _links=[], _row=row, schema=table.schema,
                                      path='sealed:'+pin.generation, table=read,
                                      snapshot_record=lambda rec=record:rec.copy(), audit={})
    refs.open_version = lambda pin, projection: opened[pin]
    return refs, entries, logs


def reader(refs, entries):
    lock = adapter.recipe('okx', [entries])
    return adapter.PanelReader(refs, lock, cold.digest(lock))


@pytest.mark.parametrize('hot', [False, True])
def test_builds_native_panel_without_latest(monkeypatch, hot):
    refs, entries, logs = source(hot)
    item = reader(refs, entries)
    monkeypatch.setattr(adapter.ohlcv, 'logical_parts', lambda *a: pytest.fail('latest lookup'))
    result = item.read_panel()
    n = 5 if hot else 3
    assert result.features.shape == (n, 1, 15)
    assert result.close_prices[:, 0].tolist() == ([11., 12., 25., 26., 27.] if hot else [11., 12., 13.])
    assert all('unused' not in cols and 'lifecycle_reset' in cols for cols in logs)
    assert len(logs) == len(entries)


def test_raw_live_tail_callback():
    refs, entries, logs = source()
    item = reader(refs, entries)
    path = Path('data_okx/1m/BTCUSDTSWAP_features.parquet')
    result = adapter.panel._load_symbol_arrays_pyarrow_tail(path, tail_rows=2, raw_tail_reader=item.raw_tail_reader)
    assert result.close_prices.tolist() == [12., 13.]
    with pytest.raises(ValueError):
        item.raw_tail_reader(path.with_name('other_features.parquet'), tail_rows=2)


@pytest.mark.parametrize('field', ['primary_generation', 'lineage_sha256', 'references', 'retained_references'])
def test_different_binding_is_not_read(field):
    refs, entries, logs = source()
    original = adapter.recipe('okx', [entries])
    entries[0]['record'][field] = 'f'*64
    with pytest.raises(ValueError):
        reader(refs, entries)
    with pytest.raises(ValueError):
        adapter.PanelReader(refs, original, 'a'*64)
    assert not logs


@pytest.mark.parametrize('error', ['duplicate', 'missing-evidence', 'foreign', 'swapped', 'tail-only', 'mutated'])
def test_rejects_untrusted_or_partial_input(error):
    refs, entries, logs = source(True)
    with pytest.raises(ValueError):
        if error == 'duplicate':
            lock = adapter.recipe('okx', [entries, entries])
            adapter.PanelReader(refs, lock, cold.digest(lock))
        if error == 'missing-evidence':
            entries[0]['receipt_sha256'] = '1'*64
            reader(refs, entries)
        if error == 'foreign':
            entries[0]['record']['pin']['market'] = 'binance'
            reader(refs, entries)
        if error == 'swapped':
            reader(refs, entries[::-1])
        if error == 'tail-only':
            reader(refs, entries[1:])
        if error == 'mutated':
            item = reader(refs, entries)
            item._doc['benchmark_name'] = 'different'
            item.read_panel()
    assert not logs


def test_final_dictionary_must_match():
    refs, entries, logs = source()
    item = reader(refs, entries)
    entries[0]['record']['dictionary_sha256'] = 'd'*64
    with pytest.raises(ValueError):
        item.read_panel()
    assert len(logs) == 1
