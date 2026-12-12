"""Recreate a frozen Parquet prefix from a verified longer fixed release."""
from __future__ import annotations

import hashlib
import io
import struct

from stockagent.data_sync.desync_snapshots import SnapshotError

CONTRACT = 'stockagent.staged_parquet_prefix_recipe.v1'
MAX_PARQUET_BYTES = 256*1024**2
ROW_GROUP_SIZE = 1_048_576


def footer_start(data):
    if len(data) < 12 or data[:4] != b'PAR1' or data[-4:] != b'PAR1':
        raise SnapshotError('legacy recipe requires conventional Parquet framing')
    size = struct.unpack_from('<I', data, len(data)-8)[0]
    if not 0 < size <= len(data)-12:
        raise SnapshotError('legacy Parquet footer length differs')
    return len(data)-size-8


def donor_table(raw, columns):
    import pyarrow as pa
    import pyarrow.parquet as pq

    data = pq.ParquetFile(pa.BufferReader(raw))
    if any(name not in data.schema_arrow.names for name in columns):
        raise SnapshotError('Parquet prefix donor columns differ')
    return data.read(columns=columns, use_threads=False)


def encode(table, rows):
    import pyarrow.parquet as pq

    if type(rows) is not int or not 0 < rows <= table.num_rows:
        raise SnapshotError('Parquet prefix row count is outside the fixed donor')
    with io.BytesIO() as target:
        pq.write_table(table.slice(0,rows), target, compression='snappy',
                       row_group_size=ROW_GROUP_SIZE)
        data = target.getvalue()
    return data[:footer_start(data)]


def replay(table, footer, record, *, sink=None):
    if (len(footer)!=record['footer_bytes']
            or hashlib.sha256(footer).hexdigest()!=record['footer_sha256']):
        raise SnapshotError('preserved Parquet footer differs from the review')
    prefix = encode(table, record['rows'])
    digest = hashlib.sha256(prefix)
    digest.update(footer)
    total = len(prefix)+len(footer)
    if (digest.hexdigest(),total)!=(record['sha256'],record['bytes']):
        raise SnapshotError('reconstructed Parquet differs from original SHA-256 or length')
    if sink is not None:
        sink.write(prefix)
        sink.write(footer)
    return {'sha256':digest.hexdigest(),'bytes':total}
