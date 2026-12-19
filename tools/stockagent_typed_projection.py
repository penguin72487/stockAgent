"""Reuse a completed typed check only for exact Parquet content and a matching reader."""
from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
import json
from pathlib import Path
import sys

import numpy as np
import pyarrow as pa

from stockagent.data import tw_public_incremental
from tools import stockagent_cold_history as cold

CONTRACT = 'stockagent.cold.typed-proof.v1'
RECEIPT = 'stockagent.cold.full-verification.v1'


@lru_cache(maxsize=32)
def _digest_file(path, stamp):
    raw = path.read_bytes()
    if tuple(cold.stamp(path.stat())) != stamp:
        raise OSError('reader changed during identification')
    return cold.digest(raw)


def _source(module):
    path = Path(module.__file__)
    return _digest_file(path, tuple(cold.stamp(path.stat())))


_MODULES = (sys.modules[__name__], cold, cold.parquet_io, tw_public_incremental, cold.history)


def _dependencies():
    try:
        return tuple(_source(module) for module in _MODULES)
    except OSError:
        return None


_LOADED = _dependencies()


def engine():
    """No reusable authority when loaded verifier or reader sources have changed."""
    from tools import stockagent_cold_stream as stream

    try:
        reader = _source(stream)
    except OSError:
        return None
    if reader != stream._READER_SOURCE or _LOADED is None or _dependencies() != _LOADED:
        return None
    return cold.history._digest([CONTRACT, sys.implementation.cache_tag, sys.byteorder,
                                 np.__version__, pa.__version__, str(pa.cpp_build_info), reader, _LOADED])


def _key(member, schema):
    return cold.history._digest([member['sha256'], member['bytes'], member['rows'],
                                 member['values_sha256'], cold.digest(schema.serialize().to_pybytes())])


def issue(snapshot):
    """Only a completed full check under the same engine may issue evidence."""
    from tools.stockagent_cold_stream import Generation

    cold.need(type(snapshot) is Generation and snapshot._projection is None)
    record = snapshot.snapshot_record()
    identity = engine()
    cold.need(identity is not None and identity == snapshot.audit['engine']
              and snapshot.audit.get('reused_checks', 0) == 0)
    keys = sorted({_key(member, snapshot.schema) for member in snapshot._members})
    return cold.canonical(dict(contract=CONTRACT, source=cold.history._digest(record),
                               engine=identity, keys=keys))


def attest(snapshot):
    """Return (proof, receipt). Publish the receipt's digest through a trusted channel."""
    proof = issue(snapshot)
    receipt = cold.canonical(dict(contract=RECEIPT, snapshot=snapshot.snapshot_record(),
                                  engine=snapshot.audit['engine'], proof_sha256=cold.digest(proof)))
    return proof, receipt


def _document(raw, expected, contract, fields):
    cold.need(type(raw) is bytes and 0 < len(raw) <= 8 << 20 and cold.digest(raw) == expected)
    doc = json.loads(raw, object_pairs_hook=cold.history._unique)
    cold.need(type(doc) is dict and set(doc) == fields and doc['contract'] == contract
              and cold.canonical(doc) == raw and type(doc['engine']) is str and cold._HASH.fullmatch(doc['engine']))
    return doc


@dataclass(frozen=True, slots=True, init=False)
class TypedProof:
    """Only trust an externally pinned full-check digest or use from_receipt()."""
    pin: str
    engine: str
    source: str
    _keys: frozenset[str]

    def __init__(self, encoded, expected):
        doc = _document(encoded, expected, CONTRACT, {'contract', 'source', 'keys', 'engine'})
        cold.need(type(doc['source']) is str and cold._HASH.fullmatch(doc['source'])
                  and type(doc['keys']) is list and doc['keys']
                  and all(type(k) is str and cold._HASH.fullmatch(k) for k in doc['keys'])
                  and doc['keys'] == sorted(set(doc['keys'])))
        object.__setattr__(self, 'pin', expected)
        object.__setattr__(self, 'source', doc['source'])
        object.__setattr__(self, 'engine', doc['engine'])
        keys = doc['keys'] if doc['engine'] == engine() else ()
        object.__setattr__(self, '_keys', frozenset(keys))

    @classmethod
    def from_receipt(cls, receipt, trusted_sha256, encoded):
        """Verify the independent receipt, then bind proof, engine and full-check provenance."""
        doc = _document(receipt, trusted_sha256, RECEIPT, {'contract', 'snapshot', 'engine', 'proof_sha256'})
        proof = cls(encoded, doc['proof_sha256'])
        cold.need(type(doc['snapshot']) is dict and proof.source == cold.history._digest(doc['snapshot'])
                  and proof.engine == doc['engine'])
        return proof

    def read(self, raw, member, schema, columns, audit):
        if (not columns or len(columns) >= len(schema) or len(schema.names) != len(set(schema.names))
                or any('.' in f.name or pa.types.is_nested(f.type) for f in schema)
                or _key(member, schema) not in self._keys):
            return cold.typed(raw, member, schema)
        cold.need(type(raw) is bytes and len(raw) == member['bytes'] and cold.digest(raw) == member['sha256'])
        with cold.parquet_io.ParquetFile(pa.BufferReader(raw), page_checksum_verification=True,
                                         thrift_string_size_limit=2 << 20, thrift_container_size_limit=1 << 18) as r:
            md = r.metadata
            cold.need(md.num_rows == member['rows'] and 0 < md.num_row_groups <= 64
                      and sum(md.row_group(i).total_byte_size for i in range(md.num_row_groups)) < 128 << 20
                      and r.schema_arrow.equals(schema.remove_metadata(), check_metadata=True))
            piece = r.read(columns=list(columns), use_threads=False)
        expected = pa.schema([schema.field(name) for name in columns])
        cold.need(piece.num_rows == member['rows'] and piece.schema.equals(expected, check_metadata=True))
        audit['reused_checks'] = audit.get('reused_checks', 0) + 1
        audit['reused_encoded_bytes'] = audit.get('reused_encoded_bytes', 0) + len(raw)
        audit['proof_sha256'] = self.pin
        return piece.replace_schema_metadata(schema.metadata)
