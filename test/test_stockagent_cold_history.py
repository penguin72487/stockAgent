"""Synthetic cold-tail and complete-generation tests. No markets or user archives."""

from dataclasses import asdict, replace
import base64
import json
import struct
import zlib

import msgspec
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tools import stockagent_cold_history as cold
from tools import stockagent_cold_codec as codec


class Memory:
    def __init__(self, raw):
        self.raw = raw
        self.size = len(raw)
        self.bytes = self.calls = 0

    def __enter__(self):
        return self

    def __exit__(self, *unused):
        pass

    def read(self, position, size):
        assert position >= 0 and size > 0 and position+size <= self.size
        self.bytes += size
        self.calls += 1
        return self.raw[position:position+size]


def fixture(monkeypatch, *, prefix=True, mode='local', invalid_type=False):
    sha = cold.digest
    ordinal = 7
    market, batch, scope = 'okx', 'okx-0', sha(b'scope')
    symbol = 'sample_features.parquet'
    schema = pa.schema([('date', pa.int64()), ('value', pa.int64())])
    layout = dict(schema=sha(schema.serialize().to_pybytes())[:24],
                  layout='minute_hot_tail_v2', partition_rows=1024)
    namespace = sha(json.dumps(layout, sort_keys=True).encode())[:24]
    parent = symbol + '.manifest.json.parts'
    folder = '1m/_hot_tail/_working_incremental_v1/' + namespace + '/' + parent
    parts, members = [], []
    for i, count in enumerate([1024, 3] if prefix else [3]):
        table = pa.table({'date': range(1024*i, 1024*i+count), 'value': range(count)})
        sink = pa.BufferOutputStream()
        pq.write_table(table, sink, write_page_checksum=True)
        data = sink.getvalue().to_pybytes()
        typed = sha(b'false') if invalid_type else cold.table_content_sha256(table)
        leaf = 'p_' + typed + '_' + '1'*32 + '.parquet'
        members.append(dict(path=parent+'/'+leaf, values_sha256=typed, key=f'{i*1024:020d}', row_start=i*1024,
                            rows=count, bytes=len(data), sha256=sha(data)))
        parts.append(data)
    manifest = dict(contract=cold.ROW_PARTS_CONTRACT, rows=sum(m['rows'] for m in members), period='rows',
                    date_column=None, partition_rows=1024, members=members,
                    schema=base64.b64encode(schema.serialize().to_pybytes()).decode(),
                    source_identity=dict(contract='provider_native_working_table_v1', root='data_'+market,
                                         logical_name=symbol, working_layout='minute_hot_tail_v2', partition_rows=1024))
    gen = cold.history._digest(manifest)
    control = cold.canonical(dict(manifest, manifest_sha256=gen))
    header = [scope, ordinal, market, folder, []]
    data = msgspec.msgpack.encode([header, [['generation_'+gen+'.json', [0, 0, len(control)], control]]])
    body = pa.Codec('zstd', compression_level=3).compress(data, asbytes=True)
    sgz = b'SAGEN01\0'+struct.pack('>II', len(data), len(body))+bytes.fromhex(sha(data))+body
    row = dict(market=market, batch=batch, primary=8, primary_generation=sha(b'live'),
               folder=folder, grain=1024, atlas=sha(sgz), cohort=sha(b'cohort'))
    payload = cold.MAGIC
    m = dict(ordinal=ordinal, primary=row['primary'], primary_generation=row['primary_generation'],
             cohort=row['cohort'], atlas=row['atlas'], donor=None, members=[])
    donor = b'PAR1'+b'anchor'*100
    main_leaf = 'p_' + sha(donor) + '_' + '2'*32 + '.parquet'
    if mode == 'local':
        anchor = codec.encode(donor, b'')
        m['members'].append([main_leaf, sha(donor), len(donor), len(payload), len(anchor), cold.NONE])
        payload += anchor
    if mode == 'main':
        m['donor'] = [main_leaf, sha(donor), len(donor)]
    ref = {'local': 0, 'alone': cold.NONE, 'main': cold.PRIMARY}[mode]
    frame = codec.encode(parts[-1], donor if mode != 'alone' else b'')
    m['members'].append([leaf, sha(parts[-1]), len(parts[-1]), len(payload), len(frame), ref])
    payload += frame
    doc = cold.canonical(dict(scope=scope, batch=batch, market=market, encoder=cold.CODEC, tables=[m]))
    encoded = zlib.compress(doc)
    footer = encoded + cold.FOOTER.pack(len(encoded), len(doc), bytes.fromhex(sha(encoded)), cold.MAGIC)
    pack = payload + footer
    address = dict(signature=[1], index_sha256=sha(footer), receipt=sha(b'receipt'))
    index = dict(contract=cold.CONTRACT, scope=scope, atlas_scope=scope, rows={str(ordinal): row},
                 batches={batch: address})
    blobs = {'catalog': zlib.compress(cold.canonical(index)), 'table-00007.sgz': sgz, batch+'.pack': pack}
    monkeypatch.setattr(cold, 'Ranges', lambda path, *a, **kw: Memory(blobs[str(path)]))
    archive = cold.Archive('catalog', sha(blobs['catalog']), '.', '.')
    pin = archive.recipe(market, ordinal, gen, sha(control))
    return archive, pin, parts, donor, blobs


@pytest.mark.parametrize('mode', ['main', 'alone', 'local'])
def test_range_and_exact_version(monkeypatch, mode):
    archive, pin, parts, donor, _ = fixture(monkeypatch, mode=mode)
    assert cold.ColdPin.from_record(asdict(pin)) == pin
    monkeypatch.setattr(archive, '_primary', lambda *_: donor)
    piece = archive.read_tail(pin)
    assert piece.row_start == 1024 and not piece.complete and piece.data.num_rows == 3
    assert not hasattr(piece, 'path') and not hasattr(piece, 'table')
    assert archive.audit['frames'] == (2 if mode == 'local' else 1)
    with pytest.raises(ValueError, match='missing independently pinned'):
        archive.open_version(pin)
    with pytest.raises(ValueError):
        archive.open_version(pin, prefix=lambda *_: parts[-1])
    received = []

    def prefix(*args):
        received.append(args)
        return parts[0]

    snap = archive.open_version(pin, prefix=prefix)
    assert len(received) == 1 and received[0][0] == pin
    assert received[0][-2:] == (cold.digest(parts[0]), len(parts[0]))
    assert snap.rows == 1027 and snap.table(columns=['date'], tail_rows=3).column(0).to_pylist() == [1024, 1025, 1026]
    assert snap.snapshot_record()['pin'] == asdict(pin)
    snap.identity['files'][0]['bytes'] += 1
    with pytest.raises(ValueError):
        snap.verify()


@pytest.mark.parametrize('changed', ['generation', 'control', 'receipt', 'ordinal', 'market', 'scope'])
def test_no_latest_fallback(monkeypatch, changed):
    archive, pin, *_ = fixture(monkeypatch)
    value = {'ordinal': 8, 'market': 'binance'}.get(changed, '0'*64)
    with pytest.raises((KeyError, ValueError)):
        archive.read_tail(replace(pin, **{changed: value}))


@pytest.mark.parametrize('change', ['donor', 'dictionary', 'frame', 'index', 'seal', 'signature', 'atlas', 'typed'])
def test_integrity_checks(monkeypatch, change):
    archive, pin, parts, donor, blobs = fixture(monkeypatch, prefix=False, mode='main', invalid_type=change=='typed')
    monkeypatch.setattr(archive, '_primary', lambda *_: donor[::-1] if change == 'donor' else donor)
    if change in ('dictionary', 'frame', 'index', 'seal', 'atlas'):
        path = 'table-00007.sgz' if change == 'atlas' else 'okx-0.pack'
        index = {'dictionary': 27, 'frame': 75, 'index': -63, 'seal': -1, 'atlas': -1}[change]
        raw = bytearray(blobs[path])
        raw[index] ^= 1
        blobs[path] = bytes(raw)
    if change == 'signature':
        archive.index['batches']['okx-0']['index_sha256'] = '0'*64
    with pytest.raises(ValueError):
        archive.read_tail(pin)


def test_full_distinct_from_fragment(monkeypatch):
    archive, pin, *_ = fixture(monkeypatch, prefix=False)
    assert archive.read_tail(pin).complete
    snap = archive.open_version(pin)
    assert snap.rows == 3
    assert archive.open_version(pin, expected_lineage=snap.identity).rows == 3
    with pytest.raises((RuntimeError, ValueError)):
        archive.open_version(pin, expected_lineage={**snap.identity, 'rows': 7})
