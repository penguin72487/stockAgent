import hashlib
import io

import pytest

from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.staged_file_range import replay, replay_blocks, validate_record
from stockagent.data_sync.packed_member_stream import stream_members
from stockagent.data_sync import packed_snapshots as packed


def record_for(carrier, start, count):
    return {
        'carrier_path': 'state/journals/twse_daily_ohlcv.jsonl',
        'member': 'range.json',
        'carrier_bytes': len(carrier),
        'carrier_sha256': hashlib.sha256(carrier).hexdigest(),
        'offset': start,
        'bytes': count,
        'sha256': hashlib.sha256(carrier[start:start + count]).hexdigest(),
        'source_prefix_sha256': hashlib.sha256(carrier[:start + count]).hexdigest(),
    }


def test_restore_range_and_source_prefix():
    prefix, suffix, newer = b'{"a":11}\n', b'{"a":12}\n', b'{"a":13}\n'
    carrier = prefix + suffix + newer
    record = record_for(carrier, len(prefix), len(suffix))
    validate_record(record, {'sha256': record['sha256'], 'bytes': len(suffix)})
    for source_file, expected in ((False, suffix), (True, prefix + suffix)):
        output = io.BytesIO()
        result = replay(carrier, record, sink=output, source_file=source_file)
        assert output.getvalue() == expected
        assert result == {'bytes': len(expected), 'sha256': hashlib.sha256(expected).hexdigest()}


@pytest.mark.parametrize(
    ('field', 'value', 'message'),
    [('offset', 999, 'escapes'), ('source_prefix_sha256', '0'*64, 'prefix'),
     ('sha256', '0'*64, 'prefix'), ('carrier_sha256', '0'*64, 'carrier')],
)
def test_rejects_a_divergent_witness_before_output(field, value, message):
    carrier = b'prefixsuffixnewer'
    record = record_for(carrier, len(b'prefix'), len(b'suffix'))
    record[field] = value
    output = io.BytesIO()
    with pytest.raises(SnapshotError, match=message):
        replay(carrier, record, sink=output)
    assert not output.getvalue()


def test_rejects_a_range_for_another_original():
    record = record_for(b'prefixsuffix', 6, 6)
    with pytest.raises(SnapshotError, match='does not bind'):
        validate_record(record, {'sha256': '0'*64, 'bytes': 6})


def test_streams_full_recovered_file_across_fragment_and_chunk_boundaries(tmp_path):
    source = tmp_path / 'source'
    cold = tmp_path / 'cold'
    source.mkdir()
    boundary = 8*1024**2
    carrier = b'abcd' * (boundary//4) + b'original-spanning-multiple-chunks'
    path = source / 'old.parquet'
    path.write_bytes(carrier)
    release = packed.publish_packed_snapshot(cold,'range-fixture',source,node_id='fixture',
                                             file_chunk_bytes=boundary,loose_file_threshold_bytes=1)
    record = record_for(carrier,boundary-6,17)
    record.update(carrier_path=path.name, source_bytes=len(carrier),
                  source_prefix_sha256=hashlib.sha256(carrier).hexdigest())
    output = io.BytesIO()
    result = {}
    def consume(name, blocks):
        assert name == path.name
        result.update(replay_blocks(blocks,[record],sink=output,source_file=True))
    stream_members(cold,release,names=[path.name],consume=consume,consume_blocks=True,
                   maximum_file_bytes=len(carrier), maximum_total_bytes=len(carrier))
    assert output.getvalue() == carrier
    assert result[record['sha256']] == {'sha256':record['carrier_sha256'],'bytes':len(carrier)}
    with pytest.raises(SnapshotError,match='did not consume'):
        stream_members(cold,release,names=[path.name],consume=lambda _name, blocks:next(blocks),
                       consume_blocks=True,maximum_file_bytes=len(carrier),maximum_total_bytes=len(carrier))
