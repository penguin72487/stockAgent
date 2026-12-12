"""Read an exact staged object range and its historical source-file prefix."""
from __future__ import annotations

import hashlib

from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError


KIND = 'file_range_recipe'
CONTRACT = 'stockagent.staged_exact_file_range.v1'
REPLAY_KEY = 'file_range_original_replay'
MAX_CARRIER_BYTES = 4 * 1024**3


def replay(carrier, record, *, sink=None, source_file=False):
    """Verify the entire carrier, the original range and its source prefix."""
    byte_count = record['carrier_bytes']
    if (type(byte_count) is not int or not 0 < byte_count <= MAX_CARRIER_BYTES
            or (len(carrier), hashlib.sha256(carrier).hexdigest()) !=
               (byte_count, record['carrier_sha256'])):
        raise SnapshotError('staged range carrier does not match the fixed file')
    start, count = record['offset'], record['bytes']
    if (type(start) is not int or type(count) is not int or start < 0 or count < 1
            or start + count > byte_count):
        raise SnapshotError('staged range escapes the fixed file')
    end = start + count
    prefix = memoryview(carrier)[:record.get('source_bytes',end)]
    span = memoryview(carrier)[start:end]
    if (hashlib.sha256(span).hexdigest() != record['sha256']
            or hashlib.sha256(prefix).hexdigest() != record['source_prefix_sha256']):
        raise SnapshotError('staged range or historical source prefix differs')
    data = prefix if source_file else span
    if sink is not None:
        sink.write(data)
    return {'sha256': record['source_prefix_sha256'] if source_file else record['sha256'],
            'bytes': len(data)}


def replay_blocks(blocks, records, *, sink=None, source_file=False):
    """Verify one carrier with several ranges in a single bounded read."""
    if not records or (sink is not None and len(records) != 1):
        raise SnapshotError('a source-file output selects one staged range')
    subjects = tuple(records)
    carrier = subjects[0]
    carrier_sha = hashlib.sha256()
    states = []
    for row in subjects:
        validate_record(row,row)
        if (row['carrier_path'],row['carrier_sha256'],row['carrier_bytes']) != (
                carrier['carrier_path'],carrier['carrier_sha256'],carrier['carrier_bytes']):
            raise SnapshotError('staged range records name different carrier files')
        end = row['offset'] + row['bytes']
        source_length = row.get('source_bytes',end)
        prefix_sha = None if source_length == carrier['carrier_bytes'] else hashlib.sha256()
        states.append((row,end,source_length,hashlib.sha256(),prefix_sha))
    pos = 0
    for block in blocks:
        carrier_sha.update(block)
        view = memoryview(block)
        for row,end,source_length,span_sha,prefix_sha in states:
            begin=max(row['offset']-pos,0)
            stop=min(end-pos,len(view))
            span=view[begin:stop] if begin < stop else view[:0]
            span_sha.update(span)
            prefix = view[:min(source_length-pos,len(view))] if pos < source_length else view[:0]
            if prefix_sha is not None:
                prefix_sha.update(prefix)
            if sink is not None:
                sink.write(prefix if source_file else span)
        pos += len(block)
    actual_carrier_sha = carrier_sha.hexdigest()
    if (pos,actual_carrier_sha) != (carrier['carrier_bytes'],carrier['carrier_sha256']):
        raise SnapshotError('staged range carrier does not match the fixed file')
    accepted = {}
    for row,_end,source_length,span_sha,prefix_sha in states:
        actual_prefix_sha = actual_carrier_sha if prefix_sha is None else prefix_sha.hexdigest()
        if (span_sha.hexdigest(),actual_prefix_sha) != (row['sha256'],row['source_prefix_sha256']):
            raise SnapshotError('staged range or historical source prefix differs')
        accepted[row['sha256']] = {
            'sha256': row['source_prefix_sha256'] if source_file else row['sha256'],
            'bytes': source_length if source_file else row['bytes'],
        }
    return accepted


def validate_record(record, original):
    start, count, carrier_count = record['offset'], record['bytes'], record['carrier_bytes']
    if any(type(value) is not int for value in (start,count,carrier_count)):
        raise SnapshotError('staged range record does not bind its original')
    source_length=record.get('source_bytes',start+count)
    if (type(source_length) is not int or start < 0 or count < 1
            or not start + count <= source_length <= carrier_count <= MAX_CARRIER_BYTES
            or (record['sha256'], count) != (original['sha256'],original['bytes'])):
        raise SnapshotError('staged range record does not bind its original')
    for key in ('carrier_path','member'):
        packed._safe_relative_path(record[key], 'staged range member')
    packed._validate_hash(record['carrier_sha256'],'staged range carrier SHA-256')
    packed._validate_hash(record['source_prefix_sha256'],'staged source prefix SHA-256')
