"""Exact-generation replay with the native in-memory cold archive fixture."""

from pathlib import Path

import pyarrow as pa
import pytest

from tools import stockagent_cold_history as cold
from tools import stockagent_cold_registry as registry
from tools import stockagent_cold_stream as stream
from test_stockagent_cold_history import fixture


def data(monkeypatch, *, missing=False):
    archive, pin, chunks, _, blobs = fixture(monkeypatch, prefix=True, mode='local')
    archive.selected_roots = archive.index['roots'] = {'okx': '/sample/data_okx'}
    row = archive.index['rows']['7']
    row['primary_folder'] = row['folder']
    row['primary_control_sha256'] = 'e'*64
    rec = next(b for _, b in archive._controls('okx', 7))
    doc, _, _ = cold.generation(rec, pin, row)
    first = doc['members'][0]
    label = '1m/_hot_tail/sample_features.parquet'
    token = row['primary_generation']
    generation = row['primary_folder']+'/generation_'+token+'.json'
    sig = [1, 2, first['bytes'], 3, 4]
    current = {generation: ('generation', row['primary_control_sha256'], 123, label, token, sig)}
    address = row['primary_folder']+'/'+first['path'].split('/')[-1]
    current[address] = ('member', first['sha256'], first['bytes'], label, 'c'*64 if missing else token, sig)
    with cold.Ranges('okx-0.pack', 0) as handle:
        source = cold.directory(handle, 'okx-0', archive.index['scope'])[0][7]
    source['donor'] = None
    counts = registry.Counter()
    part = registry._table(archive, row, 7, source, current, counts)
    assert counts['generations'] == 1 and counts['unresolved'] == int(missing)
    header = cold.history._digest(archive.index['batches']['okx-0'])
    base = dict(contract=registry.CONTRACT, packs={'okx-0': {'binding': header, 'index': 'index'}},
                scope=archive.index['scope'], atlas_scope=archive.index['atlas_scope'])
    index = dict(contract=registry.CONTRACT+'.pack', batch='okx-0', binding=header, rows={'7': part})
    monkeypatch.setattr(registry, 'document', lambda root, key: {'root':base, 'index':index}[key])
    monkeypatch.setattr(stream, '_sequential', lambda *args: (chunks[0], 0.0))
    monkeypatch.setattr(stream.Generation, '_path', lambda self, link: Path(__file__).resolve())
    monkeypatch.setattr(cold, 'stamp', lambda st: sig)
    return stream.References(archive, Path('.'), 'root'), pin, chunks, part


def test_assembled_and_projected(monkeypatch):
    refs, pin, chunks, _ = data(monkeypatch)
    assert list(refs.pins(7)) == [(pin, 1027, 0)]
    snap = refs.open_version(pin)
    with pytest.raises(ValueError):
        snap.verify()
    assert snap.table(columns=['date'], tail_rows=3).column(0).to_pylist() == [1024, 1025, 1026]
    assert snap.audit['sequential_reads'] == 1 and snap.audit['frames'] == 2
    assert snap.snapshot_record()['references'] == 'root'
    snap = refs.open_version(pin, expected_lineage=snap.identity)
    assert pa.Table.from_batches(list(snap.iter_batches(batch_size=128))).num_rows == 1027
    assert snap.audit['index_bytes'] == 0
    snap.verify()
    with pytest.raises((RuntimeError, ValueError)):
        refs.open_version(pin, expected_lineage={**snap.identity, 'rows': 1024})


def test_polars_stream(monkeypatch):
    import polars as pl

    refs, pin, _, _ = data(monkeypatch)
    snap = refs.open_version(pin)
    result = snap.scan().filter(pl.col('date') >= 1024).select('value').collect()
    assert result['value'].to_list() == [0, 1, 2]
    snap.verify()


def test_missing_protected(monkeypatch):
    refs, pin, _, _ = data(monkeypatch, missing=True)
    assert list(refs.pins(7))[0][2] == 1
    with pytest.raises(stream.MissingPrefix):
        refs.open_version(pin)


def test_unconsumed_is_not_verified(monkeypatch):
    refs, pin, _, _ = data(monkeypatch)
    snap = refs.open_version(pin)
    batches = snap.iter_tables()
    next(batches)
    batches.close()
    with pytest.raises(ValueError):
        snap.verify()


@pytest.mark.parametrize('failure', ['bytes', 'name', 'control', 'ordinal', 'lineage', 'stamp'])
def test_prefix_tamper(monkeypatch, failure):
    refs, pin, chunks, part = data(monkeypatch)
    if failure == 'bytes':
        monkeypatch.setattr(stream, '_sequential', lambda *a: (chunks[0][::-1], 0.0))
    if failure == 'name':
        part['files'][0][0] = '../other'
    if failure == 'control':
        part['versions'][0][1] = '0'*64
    if failure == 'ordinal':
        part['versions'][0][3] += 1
    if failure == 'stamp':
        monkeypatch.setattr(cold, 'stamp', lambda st: [0]*5)
    with pytest.raises(ValueError):
        snap = refs.open_version(pin)
        if failure == 'lineage':
            snap.identity['files'][0]['sha256'] = '0'*64
        snap.table()


def test_explicit_retention_is_checked_and_bound(monkeypatch):
    refs, pin, chunks, part = data(monkeypatch, missing=True)
    lookup = registry.document
    name, digest, size, absent = part['files'][0]
    assert absent is None
    signatures = {'7': {name: [digest, size, [1, 2, size, 3, 4]]}}
    held = dict(contract=registry.CONTRACT+'.retained', references='root', retirement_authority=False,
                packs={'okx-0': dict(index='retained-pack', map='index')})
    segment = dict(contract=registry.CONTRACT+'.retained.pack', parent='index', rows=signatures)

    def load(root, key):
        if key == 'retained':
            return held
        if key == 'retained-pack':
            return segment
        return lookup(root, key)

    monkeypatch.setattr(registry, 'document', load)
    fixed = stream.References(refs.archive, Path('.'), 'root', retained='retained')
    assert list(fixed.pins(7))[0][2] == 0
    snap = fixed.open_version(pin)
    assert snap.table().num_rows == 1027
    assert snap.audit['retained_bytes'] == size and snap.audit['retained_parts'] == 1
    assert snap.snapshot_record()['retained_references'] == 'retained'
    signatures['7'][name][0] = 'a'*64
    with pytest.raises(ValueError):
        fixed.open_version(pin)
    held['references'] = 'unrelated'
    with pytest.raises(ValueError):
        stream.References(refs.archive, Path('.'), 'root', retained='retained')


def test_incomplete_projection_cannot_close(monkeypatch):
    refs, pin, chunks, part = data(monkeypatch)
    snap = refs.open_version(pin)
    with pytest.raises(ValueError):
        snap.table(columns=['missing'])
    with pytest.raises(ValueError):
        snap.snapshot_record()
