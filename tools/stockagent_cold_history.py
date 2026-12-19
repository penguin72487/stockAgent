"""Pinned read-only SACOLD01 archive. A terminal fragment never impersonates a full table."""
from __future__ import annotations

import base64
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import struct
import zlib

import msgspec
import pyarrow as pa

from tools import stockagent_history as history
from tools.stockagent_cold_codec import decode
from stockagent.data import parquet_io, parquet_lineage
from stockagent.data.partitioned_parquet import ROW_PARTS_CONTRACT
from stockagent.data.tw_public_incremental import table_content_sha256

MAGIC = b'SACOLD01'
FOOTER = struct.Struct('>QQ32s8s')
CODEC = 'f4e2769cd7e68a4fe4380c13263dfbc469b17c411f709f8ca9968709866911b7'
NONE, PRIMARY = -1, -2
BATCH = re.compile(r'(binance|okx)-(0|[1-9][0-9]{0,2})')
CONTRACT = 'stockagent.history.cold-index.v1'
_KIND = 'stockagent.history.cold-tail.v1'
_HASH = history._HASH


def need(ok):
    history._require(ok, 'unverified or unsupported cold archive selection')


def digest(data):
    return sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def inflate(encoded, limit):
    d = zlib.decompressobj()
    raw = d.decompress(encoded, limit + 1)
    need(d.eof and not d.unconsumed_tail and not d.unused_data and 0 < len(raw) <= limit)
    return raw


def stamp(s):
    return [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns]


class Ranges:
    """Single descriptor per immutable file, fixed offsets and no pathname fallback."""
    def __init__(self, path, maximum, *, expected=None, readonly=False):
        self.path = Path(path)
        self.maximum, self.expected, self.readonly = maximum, expected, readonly
        self.bytes = self.calls = 0

    def __enter__(self):
        s = self.path.lstat()
        self.signature = stamp(s)
        self.size = s.st_size
        need(self.path.resolve(strict=True) == self.path and stat.S_ISREG(s.st_mode)
             and s.st_nlink == 1 and not s.st_mode & (0o222 if self.readonly else 0o022)
             and s.st_uid == os.geteuid() and 0 < self.size <= self.maximum
             and (self.expected is None or self.expected == self.signature))
        self.fd = os.open(self.path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC | os.O_NOFOLLOW)
        if stamp(os.fstat(self.fd)) != self.signature:
            os.close(self.fd)
            need(False)
        return self

    def read(self, offset, n):
        need(type(n) is int and type(offset) is int and 0 < n <= self.size and 0 <= offset <= self.size-n)
        data = os.pread(self.fd, n, offset)
        need(len(data) == n)
        self.calls += 1
        self.bytes += n
        return data

    def __exit__(self, *unused):
        try:
            need(stamp(os.fstat(self.fd)) == self.signature == stamp(self.path.lstat())
                 and self.path.resolve(strict=True) == self.path)
        finally:
            os.close(self.fd)


def fixed(path, key, maximum):
    with Ranges(path, maximum) as source:
        data = source.read(0, source.size)
        need(digest(data) == key)
    return data


def directory(source, key, scope, expected=None):
    """Validate the trailing compressed index, authenticated separately from member bytes."""
    need(BATCH.fullmatch(key))
    tail = source.read(source.size-FOOTER.size, FOOTER.size)
    n, raw_size, checksum, marker = FOOTER.unpack(tail)
    start = source.size-FOOTER.size-n
    need(marker == MAGIC == source.read(0, len(MAGIC)) and start > len(MAGIC)
         and 0 < n <= 8 << 20 and 0 < raw_size <= 16 << 20)
    encoded = source.read(start, n)
    fingerprint = digest(encoded + tail)
    need(sha256(encoded).digest() == checksum and (expected is None or expected == fingerprint))
    raw = inflate(encoded, raw_size)
    doc = json.loads(raw, object_pairs_hook=history._unique)
    need(len(raw) == raw_size and raw == canonical(doc) and doc['batch'] == key
         and doc['scope'] == scope and doc['market'] == key.split('-')[0] and doc['encoder'] == CODEC)
    tables = {}
    pos = len(MAGIC)
    for table in doc['tables']:
        i = table['ordinal']
        need(type(i) is int and 0 <= i < 9014 and i not in tables and table['members'])
        tables[i] = table
        names = set()
        for name, h, size, offset, length, ref in table['members']:
            need(history._FILE.fullmatch(name) and name not in names and _HASH.fullmatch(h)
                 and type(size) is int and 0 < size <= 32 << 20
                 and type(offset) is int and offset == pos and type(length) is int and 45 <= length <= size+45
                 and type(ref) is int and (ref == NONE or (ref == PRIMARY and table['donor'])
                 or (0 <= ref < len(table['members']) and table['members'][ref][5] == NONE)))
            names.add(name)
            pos += length
    need(pos == start)
    return tables, fingerprint


@dataclass(frozen=True)
class ColdPin:
    market: str
    ordinal: int
    receipt: str
    generation: str
    control: str
    scope: str
    contract: str = _KIND

    def __post_init__(self):
        need(self.contract == _KIND and self.market in ('binance', 'okx')
             and type(self.ordinal) is int and 0 <= self.ordinal < 9014
             and all(type(v) is str and _HASH.fullmatch(v)
                     for v in (self.receipt, self.generation, self.control, self.scope)))

    @classmethod
    def from_record(cls, record):
        need(type(record) is dict and set(record) == set(cls.__dataclass_fields__))
        return cls(**record)


@dataclass(frozen=True)
class TailSlice:
    pin: ColdPin
    row_start: int
    generation_rows: int
    data: pa.Table
    member_sha256: str

    @property
    def complete(self):
        return self.row_start == 0 and self.data.num_rows == self.generation_rows


def generation(raw, pin, row):
    need(type(raw) is bytes and 0 < len(raw) <= 4 << 20 and digest(raw) == pin.control)
    doc = json.loads(raw, object_pairs_hook=history._unique)
    need(doc.pop('manifest_sha256') == pin.generation == history._digest(doc))
    n, grain, source = doc['rows'], doc['partition_rows'], doc['source_identity']
    need(doc['contract'] == ROW_PARTS_CONTRACT and doc['period'] == 'rows' and doc['date_column'] is None
         and type(n) is int and n > 0 and type(grain) is int and grain in (1024, 65536)
         and grain == row['grain'] and type(doc['members']) is list
         and 0 < len(doc['members']) == (n+grain-1)//grain <= 4096 and n % grain)
    folder = PurePosixPath(row['folder'])
    name = folder.name.removesuffix('.manifest.json.parts')
    area = folder.parents[2].as_posix()
    need(area in ('daily', '1m', '1m/_hot_tail') and folder.parent.parent.name == '_working_incremental_v1'
         and folder.name == name + '.manifest.json.parts' and name.endswith('.parquet')
         and history._digest([pin.market, row['folder'], grain, row['atlas']]) == pin.scope)
    schema = pa.ipc.read_schema(pa.BufferReader(base64.b64decode(doc['schema'], validate=True)))
    need(0 < len(schema) == len(set(schema.names)))
    namespace = digest(schema.remove_metadata().serialize().to_pybytes())[:24]
    actor = dict(contract='provider_native_working_table_v1', root='data_'+pin.market, logical_name=name)
    if grain == 1024:
        need(area == '1m/_hot_tail')
        actor.update(working_layout='minute_hot_tail_v2', partition_rows=grain)
        layout = dict(schema=namespace, layout='minute_hot_tail_v2', partition_rows=grain)
        namespace = digest(json.dumps(layout, sort_keys=True).encode())[:24]
    migrated = (grain == 65536 and source.get('contract') == 'local_working_migration_v1'
                and source.get('provider') == pin.market and _HASH.fullmatch(source.get('migration_original_sha256', '')))
    need((actor == source or migrated) and folder.parent.name == namespace)
    prefix = '_working_incremental_v1/' + namespace
    rel = prefix + '/' + folder.name + '/'
    files = [dict(path=rel+'generation_'+pin.generation+'.json', bytes=len(raw), sha256=pin.control)]
    for i, item in enumerate(doc['members']):
        start = i*grain
        leaf = item['path'].removeprefix(folder.name + '/')
        part = history._FILE.fullmatch(leaf)
        need(part and item['path'] == folder.name+'/'+leaf and item['values_sha256'] == part[1]
             and _HASH.fullmatch(item['sha256']) and type(item['bytes']) is int and 0 < item['bytes'] <= 32 << 20
             and type(item['row_start']) is int and item['row_start'] == start and item['key'] == f'{start:020d}'
             and type(item['rows']) is int and item['rows'] == min(grain, n-start))
        files.append(dict(path=rel+leaf, bytes=item['bytes'], sha256=item['sha256']))
    lineage = dict(contract=parquet_lineage.CONTRACT, kind='partitioned', logical_name=name,
                   rows=n, storage_prefix=prefix, manifest_contract=ROW_PARTS_CONTRACT, files=files)
    parquet_lineage.inventory_hashes(lineage, area+'/'+name)
    return doc, schema, lineage


def typed(data, member, schema):
    need(type(data) is bytes and len(data) == member['bytes'] and digest(data) == member['sha256'])
    with parquet_io.ParquetFile(pa.BufferReader(data), page_checksum_verification=True,
                                thrift_string_size_limit=2 << 20, thrift_container_size_limit=1 << 18) as reader:
        md = reader.metadata
        need(md.num_rows == member['rows'] and 0 < md.num_row_groups <= 64
             and sum(md.row_group(i).total_byte_size for i in range(md.num_row_groups)) < 128 << 20
             and reader.schema_arrow.equals(schema.remove_metadata(), check_metadata=True))
        piece = reader.read(use_threads=False)
    need(table_content_sha256(piece) == member['values_sha256'])
    return piece.replace_schema_metadata(schema.metadata)


def select_frame(table, member, read, load_primary):
    """Decode only the requested frame and possibly one dictionary frame."""
    rows = table['members']
    leaf = member['path'].rsplit('/', 1)[1]
    matches = [m for m in rows if m[0] == leaf]
    need(len(matches) == 1)
    selected = matches[0]
    need(selected[1:3] == [member['sha256'], member['bytes']])

    def unpack(item, dictionary):
        return decode(read(item[3], item[4]), dictionary, item[2], item[1])

    ref = selected[5]
    need(type(ref) is int)
    dictionary = b''
    if ref == PRIMARY:
        name, key, count = table['donor']
        need(load_primary is not None and history._FILE.fullmatch(name)
             and type(count) is int and 0 < count <= 32 << 20)
        dictionary = load_primary(table['primary'], table['primary_generation'], name, key, count)
        need(type(dictionary) is bytes and len(dictionary) == count and digest(dictionary) == key)
    elif ref != NONE:
        need(0 <= ref < len(rows) and rows[ref][5] == NONE)
        dictionary = unpack(rows[ref], b'')
    return unpack(selected, dictionary), digest(dictionary)


class ColdVersion(history.FrozenTail):
    """Only a complete generation can enter the existing pinned_parts adapter."""
    def __init__(self, pin, lineage, parts, schema, dictionary, donor_generation):
        self.pin, self.identity = pin, lineage
        self._table = pa.concat_tables(parts).replace_schema_metadata(schema.metadata)
        self._lineage = history._digest(self.identity)
        self.dictionary_sha256, self.donor_generation = dictionary, donor_generation
        self._binding = self.pin, self._lineage, dictionary, donor_generation
        self.verify()

    def verify(self):
        need(self._binding == (self.pin, history._digest(self.identity), self.dictionary_sha256, self.donor_generation)
             and self._lineage == self._binding[1] and self.rows == self.identity['rows']
             and len(self.identity['files']) >= 2 and self.identity['files'][0]['sha256'] == self.pin.control
             and self.identity['files'][0]['path'].endswith('/generation_'+self.pin.generation+'.json'))


class Archive:
    """Roots are explicit. No directory walk, latest lookup or fallback to original tails."""
    def __init__(self, catalog, expected, pack_root, atlas_root, selected_roots=None):
        blob = fixed(catalog, expected, 16 << 20)
        self.index = json.loads(inflate(blob, 64 << 20), object_pairs_hook=history._unique)
        need(self.index['contract'] == CONTRACT)
        self.pack_root, self.atlas_root = Path(pack_root), Path(atlas_root)
        self.selected_roots = selected_roots or {}
        self.catalog_bytes = len(blob)
        self.audit = {}

    def _controls(self, market, ordinal):
        need(type(ordinal) is int and 0 <= ordinal < 9014 and market in ('binance', 'okx'))
        row = self.index['rows'][str(ordinal)]
        need(row['market'] == market)
        b = fixed(self.atlas_root/f'table-{ordinal:05d}.sgz', row['atlas'], 80 << 20)
        self.audit = dict(atlas_bytes=len(b), donor_bytes=0, prefix_bytes=0)
        need(b[:8] == b'SAGEN01\0')
        pos = 8
        while pos < len(b):
            need(pos+40 <= len(b))
            size, n = struct.unpack_from('>II', b, pos)
            need(0 < size <= 80 << 20 and 0 < n <= (80 << 20)+65536 and pos+40+n <= len(b))
            data = pa.Codec('zstd').decompress(memoryview(b)[pos+40:pos+40+n], size, asbytes=True)
            need(len(data) == size and sha256(data).digest() == b[pos+8:pos+40])
            header, records = msgspec.msgpack.decode(data)
            need(header[:4] == [self.index['atlas_scope'], ordinal, market, row['folder']])
            for name, sig, raw in records:
                if raw is not None:
                    need(len(raw) == sig[2] and re.fullmatch(r'generation_[a-f0-9]{64}\.json', name))
                    yield name[11:75], raw
            pos += 40+n

    def recipe(self, market, ordinal, generation_sha, control_sha):
        """Caller must already know the exact generation key and serialized control SHA."""
        row = self.index['rows'][str(ordinal)]
        need(market == row['market'])
        batch = self.index['batches'][row['batch']]
        scope = history._digest([market, row['folder'], row['grain'], row['atlas']])
        return ColdPin(market, ordinal, batch['receipt'], generation_sha, control_sha, scope)

    def _primary(self, row, ordinal, token, name, key, size):
        need(row['primary'] == ordinal and row['primary_generation'] == token and row.get('donor')
             and row['donor'][:3] == [name, key, size])
        root = Path(self.selected_roots[row['market']])
        path = root/row['primary_folder']/name
        need(path.is_relative_to(root) and '..' not in path.parts and root.name == 'data_'+row['market'])
        with Ranges(path, size, expected=row['donor'][3], readonly=True) as src:
            data = src.read(0, size)
        self.audit['donor_bytes'] += size
        return data

    def _read(self, pin, lineage, complete, prefix):
        need(type(pin) is ColdPin and self.recipe(pin.market, pin.ordinal, pin.generation, pin.control) == pin)
        row = self.index['rows'][str(pin.ordinal)]
        key = row['batch']
        batch = self.index['batches'][key]
        need(BATCH.fullmatch(key) and key.startswith(pin.market+'-') and pin.receipt == batch['receipt'])
        matches = [raw for g, raw in self._controls(pin.market, pin.ordinal) if g == pin.generation]
        need(len(matches) == 1)
        doc, schema, identity = generation(matches[0], pin, row)
        if lineage is not None:
            parquet_lineage.assert_receipt(identity, {'source': lineage})
        members = doc['members']
        if complete and len(members) > 1:
            history._require(callable(prefix), 'missing independently pinned generation prefix')
            need(sum(m['bytes'] for m in members) <= 256 << 20)
        with Ranges(self.pack_root/(key+'.pack'), 384 << 20, readonly=True, expected=batch['signature']) as src:
            tables, _ = directory(src, key, self.index['scope'], batch['index_sha256'])
            table = tables[pin.ordinal]
            need(table['atlas'] == row['atlas'] and table['primary'] == row['primary']
                 and table['primary_generation'] == row['primary_generation'] and table['cohort'] == row['cohort'])
            before = src.bytes
            self.audit.update(index_bytes=before, pack_bytes=src.size)
            data, dictionary = select_frame(table, members[-1], src.read, lambda *a: self._primary(row, *a))
            self.audit.update(frame_bytes=src.bytes-before, frames=src.calls-3, packed_read_bytes=src.bytes)
        last = typed(data, members[-1], schema)
        if not complete:
            return TailSlice(pin, members[-1]['row_start'], doc['rows'], last, members[-1]['sha256'])
        chunks = []
        for link in members[:-1]:
            raw = prefix(pin, link['path'], link['sha256'], link['bytes'])
            part = typed(raw, link, schema)
            self.audit['prefix_bytes'] += len(raw)
            chunks.append(part)
        return ColdVersion(pin, identity, [*chunks, last], schema, dictionary, row['primary_generation'])

    def read_tail(self, pin, *, expected_lineage=None):
        return self._read(pin, expected_lineage, False, None)

    def open_version(self, pin, *, expected_lineage=None, prefix=None):
        return self._read(pin, expected_lineage, True, prefix)
