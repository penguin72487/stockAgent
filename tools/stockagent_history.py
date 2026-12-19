"""Read one exact, sealed 1m tail for training preparation or research.

The caller supplies a trusted local provider and an immutable pin from its
recipe. No pathname resolution, current-head lookup, time selection, implicit
base, mutation, caching, or network access occurs in this adapter.
"""
from __future__ import annotations

import base64
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
from pathlib import PurePosixPath
import re
from typing import Callable

import pyarrow as pa

from stockagent.data import parquet_io, parquet_lineage
from stockagent.data.partitioned_parquet import ROW_PARTS_CONTRACT
from stockagent.data.tw_public_incremental import table_content_sha256

_HASH = re.compile(r'[0-9a-f]{64}')
_NAME = re.compile(r'[^/\\\x00-\x1f]{1,192}_features\.parquet')
_FILE = re.compile(r'p_([0-9a-f]{64})_[0-9a-f]{32}\.parquet')
_KIND = 'stockagent.history.utc-minute-tail.v1'


def _require(condition, reason):
    if not condition:
        raise ValueError(reason)


def _digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def _unique(items):
    obj = dict(items)
    _require(len(obj) == len(items), 'duplicate control field')
    return obj


def _scope(market, name):
    _require(type(name) is str and _NAME.fullmatch(name), 'unsupported logical table')
    return _digest([market, '1m/_hot_tail/' + name, 'utc_1m_tail'])


@dataclass(frozen=True)
class HistoryPin:
    market: str
    ordinal: int
    receipt: str
    generation: str
    control: str
    scope: str
    contract: str = _KIND

    def __post_init__(self):
        _require(self.contract == _KIND and self.market in ('binance', 'okx') and
                 type(self.ordinal) is int and self.ordinal >= 0, 'unsupported source or ordinal')
        _require(all(type(x) is str and _HASH.fullmatch(x)
                     for x in (self.receipt, self.generation, self.control, self.scope)), 'full SHA-256 required')

    @classmethod
    def from_record(cls, record):
        _require(type(record) is dict and set(record) == set(cls.__dataclass_fields__), 'incomplete pin')
        return cls(**record)

    @classmethod
    def from_lineage(cls, market, ordinal, receipt, identity):
        """Preserve the distinct generation key and byte SHA of a pinned historical control."""
        _require(identity.get('contract') == parquet_lineage.CONTRACT and identity.get('kind') == 'partitioned' and
                 identity.get('manifest_contract') == ROW_PARTS_CONTRACT, 'explicit generation lineage required')
        scope = _scope(market, identity['logical_name'])
        parquet_lineage.inventory_hashes(identity, '1m/_hot_tail/' + identity['logical_name'])
        control = identity['files'][0]
        match = re.fullmatch(r'generation_([0-9a-f]{64})\.json', PurePosixPath(control['path']).name)
        _require(match, 'a current pointer cannot select a historical generation')
        return cls(market, ordinal, receipt, match[1], control['sha256'], scope)


@dataclass(frozen=True)
class RestoredVersion:
    """Immutable transport output from the site's separately installed archive reader."""
    control: bytes
    parts: tuple[bytes, ...]
    dictionary_sha256: str
    donor_generation: str


def _decode(pin, restored):
    raw, payloads = restored.control, restored.parts
    _require(type(raw) is bytes and 0 < len(raw) <= 262144 and sha256(raw).hexdigest() == pin.control,
             'wrong control bytes')
    _require(_HASH.fullmatch(restored.dictionary_sha256) and _HASH.fullmatch(restored.donor_generation)
             and restored.donor_generation != pin.generation, 'donor or dictionary mismatch')
    doc = json.loads(raw, object_pairs_hook=_unique)
    _require(doc.pop('manifest_sha256') == pin.generation == _digest(doc), 'generation mismatch')
    n, grain = doc['rows'], doc['partition_rows']
    _require(doc['contract'] == ROW_PARTS_CONTRACT and doc['period'] == 'rows' and
             doc['date_column'] is None and type(n) is int and 0 < n <= 131072 and
             type(grain) is int and grain == 8192 and type(doc['members']) is list and
             type(payloads) is tuple and len(payloads) == len(doc['members']) == (n + grain - 1) // grain,
             'unsupported generation shape')
    name = doc['source_identity']['logical_name']
    _require(_scope(pin.market, name) == pin.scope and doc['source_identity'] == {
        'contract': 'provider_native_working_table_v1', 'root': 'data_' + pin.market, 'logical_name': name,
        'working_layout': 'minute_hot_tail_v1', 'partition_rows': grain}, 'wrong feed, layout or symbol')
    schema = pa.ipc.read_schema(pa.BufferReader(base64.b64decode(doc['schema'], validate=True)))
    _require(len(set(schema.names)) == len(schema) and 'date' in schema.names, 'ambiguous fields')
    key = sha256(schema.remove_metadata().serialize().to_pybytes()).hexdigest()[:24]
    layout = dict(schema=key, layout='minute_hot_tail_v1', partition_rows=grain)
    namespace = sha256(json.dumps(layout, sort_keys=True).encode()).hexdigest()[:24]
    prefix = '_working_incremental_v1/' + namespace
    parent = name + '.manifest.json.parts/'
    files = [dict(path=f'{prefix}/{parent}generation_{pin.generation}.json',
                  bytes=len(raw), sha256=pin.control)]
    chunks = []
    for i, (link, data) in enumerate(zip(doc['members'], payloads, strict=True)):
        start = i * grain
        rows = min(grain, n - start)
        key = link['path']
        part = _FILE.fullmatch(key.removeprefix(parent))
        _require(part and key == parent + part[0] and link['key'] == f'{start:020d}' and
                 type(link['row_start']) is int and link['row_start'] == start and type(link['rows']) is int and
                 link['rows'] == rows and type(data) is bytes and type(link['bytes']) is int and
                 len(data) == link['bytes'] and 0 < len(data) <= 16 << 20 and
                 sha256(data).hexdigest() == link['sha256'], 'wrong member identity, order or length')
        with parquet_io.ParquetFile(pa.BufferReader(data), page_checksum_verification=True,
                                    thrift_string_size_limit=2 << 20, thrift_container_size_limit=1 << 18) as reader:
            footer = reader.metadata
            _require(footer.num_rows == rows and 0 < footer.num_row_groups <= 64 and
                     sum(footer.row_group(j).total_byte_size for j in range(footer.num_row_groups)) < 96 << 20 and
                     reader.schema_arrow.equals(schema.remove_metadata(), check_metadata=True),
                     'member schema or row count changed')
            piece = reader.read(use_threads=False)
        _require(table_content_sha256(piece) == link['values_sha256'] == part[1], 'typed payload changed')
        chunks.append(piece)
        files.append(dict(path=prefix + '/' + key, bytes=len(data), sha256=link['sha256']))
    lineage = dict(contract=parquet_lineage.CONTRACT, kind='partitioned', logical_name=name, rows=n,
                   storage_prefix=prefix, manifest_contract=ROW_PARTS_CONTRACT, files=files)
    parquet_lineage.inventory_hashes(lineage, '1m/_hot_tail/' + name)
    return pa.concat_tables(chunks).replace_schema_metadata(schema.metadata), lineage


class FrozenTail:
    """In-memory snapshot for the mandatory pinned_parts branch of read_logical_parquet."""
    def __init__(self, pin, restored, expected_lineage=None):
        self.pin = pin
        self._table, self.identity = _decode(pin, restored)
        if expected_lineage is not None:
            parquet_lineage.assert_receipt(self.identity, {'source': expected_lineage})
        self._lineage = _digest(self.identity)
        self.dictionary_sha256 = restored.dictionary_sha256
        self.donor_generation = restored.donor_generation
        self._binding = self.pin, self._lineage, self.dictionary_sha256, self.donor_generation

    @property
    def schema(self):
        return self._table.schema

    @property
    def rows(self):
        return self._table.num_rows

    @property
    def path(self):
        # The pinned_parts API needs a label. A byte identity is never a live filesystem path.
        return 'frozen:' + self.pin.generation

    def verify(self):
        _require(self._binding == (self.pin, _digest(self.identity), self.dictionary_sha256, self.donor_generation)
                 and self._lineage == self._binding[1] and self.identity['rows'] == self.rows and
                 HistoryPin.from_lineage(self.pin.market, self.pin.ordinal, self.pin.receipt,
                                         self.identity) == self.pin, 'changed lineage')

    def table(self, *, columns=None, filters=None, tail_rows=None):
        self.verify()
        _require(filters is None, 'use scan() for explicit predicate evaluation')
        result = self._table
        if columns is not None:
            _require(isinstance(columns, (list, tuple)) and columns and
                     all(isinstance(k, str) and k in self.schema.names for k in columns) and
                     len(columns) == len(set(columns)), 'unknown or duplicate column')
            result = result.select(columns)
        if tail_rows is not None:
            _require(type(tail_rows) is int and tail_rows > 0, 'positive tail size required')
            result = result.slice(max(0, result.num_rows - tail_rows))
        return result

    def scan(self):
        import polars as pl
        return pl.from_arrow(self.table(), rechunk=False).lazy()

    def snapshot_record(self):
        self.verify()
        return dict(pin=asdict(self.pin), lineage_sha256=self._lineage,
                    dictionary_sha256=self.dictionary_sha256, donor_generation=self.donor_generation)


def open_version(pin: HistoryPin, provider: Callable[[HistoryPin], RestoredVersion], *,
                 expected_lineage=None) -> FrozenTail:
    """Restore a tail only. Supply a separately pinned base for a full market view."""
    _require(type(pin) is HistoryPin and callable(provider), 'sealed pin and provider required')
    if expected_lineage is not None:
        _require(HistoryPin.from_lineage(pin.market, pin.ordinal, pin.receipt, expected_lineage) == pin,
                 'source receipt selects another generation')
    return FrozenTail(pin, provider(pin), expected_lineage)
