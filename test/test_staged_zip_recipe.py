import gzip
import hashlib
import io
import stat
import zipfile

import pytest

from stockagent.data_sync import staged_zip_recipe as recipe
from stockagent.data_sync import staged_parquet_recipe as parquet_recipe, packed_snapshots as packed
from stockagent.data_sync.desync_snapshots import SnapshotError


def _write_zip(path, members):
    with zipfile.ZipFile(path, 'w') as archive:
        for name, raw, method in members:
            info = zipfile.ZipInfo(name)
            info.external_attr = (stat.S_IFREG | 0o640) << 16
            info.compress_type = method
            archive.writestr(info, raw, compresslevel=6)


def test_rebuild_exact_zip_with_a_decompressed_donor_and_inline_unique_member(tmp_path):
    old = tmp_path/'old.zip'
    donor = tmp_path/'donor.zip'
    framing = tmp_path/'recipe.gz'
    common = b'original research bytes\0'*8192
    unique = b'historical input that is absent from the donor'
    _write_zip(old, [('tree/same.blob', common, zipfile.ZIP_STORED),
                     ('tree/same.txt', common, zipfile.ZIP_DEFLATED),
                     ('tree/only-here.txt', unique, zipfile.ZIP_DEFLATED)])
    _write_zip(donor, [('other-folder/donor', common, zipfile.ZIP_DEFLATED)])
    digest = hashlib.sha256(common).hexdigest()
    unique_sha = hashlib.sha256(unique).hexdigest()
    with recipe.stable_archive(donor) as (reader, _):
        original = recipe._payload(reader, reader.infolist()[0], digest, len(common))
    source = old.read_bytes()
    expected_sha = hashlib.sha256(source).hexdigest()
    rows = [('tree/same.blob', len(common), digest, 0o640, zipfile.ZIP_STORED),
            ('tree/same.txt', len(common), digest, 0o640, zipfile.ZIP_DEFLATED),
            ('tree/only-here.txt', len(unique), unique_sha, 0o640, zipfile.ZIP_DEFLATED)]
    witnesses = {digest: original}
    proof = recipe.build(old, framing, rows, witnesses, expected_sha=expected_sha,
                         expected_bytes=len(source))
    assert proof['inline_members'] == 1
    with gzip.open(framing, 'rb') as encoded:
        assert recipe.read_recipe(encoded)['witnesses'] == {digest}
    with gzip.open(framing, 'rb') as encoded, io.BytesIO() as output:
        result = recipe.read_recipe(encoded, payloads=witnesses, sink=output)
        assert output.getvalue() == source
    assert (result['sha256'], result['bytes']) == (expected_sha, len(source))


def test_reject_replay_with_incorrect_original_sha(tmp_path):
    path = tmp_path/'legacy.zip'
    output = tmp_path/'legacy-recipe.gz'
    payload = b'content'
    _write_zip(path, [('file.txt', payload, zipfile.ZIP_STORED)])
    rows = [('file.txt', len(payload), hashlib.sha256(payload).hexdigest(),
             0o640, zipfile.ZIP_STORED)]
    with pytest.raises(SnapshotError, match='fixed SHA'):
        recipe.build(path, output, rows, {}, expected_sha='0'*64, expected_bytes=path.stat().st_size)


def test_parquet_prefix_uses_the_frozen_footer_and_matches_all_original_bytes():
    import pyarrow as pa
    import pyarrow.parquet as pq

    full=pa.table({'date':['2026-01-01','2026-01-02','2026-01-03'],
                   'close':[100.0,101.0,102.0]})
    with io.BytesIO() as written:
        pq.write_table(full.slice(0,2),written,compression='snappy',
                       row_group_size=parquet_recipe.ROW_GROUP_SIZE)
        original=written.getvalue()
    footer=original[parquet_recipe.footer_start(original):]
    proof={'footer_bytes':len(footer),'footer_sha256':hashlib.sha256(footer).hexdigest(),
           'rows':2,'sha256':hashlib.sha256(original).hexdigest(),'bytes':len(original)}
    with io.BytesIO() as restored:
        parquet_recipe.replay(full,footer,proof,sink=restored)
        assert restored.getvalue()==original
    changed=full.set_column(1,'close',pa.array([101.0,101.0,102.0]))
    with pytest.raises(SnapshotError,match='original SHA-256'):
        parquet_recipe.replay(changed,footer,proof)


def test_reviewed_metadata_ram_is_unavailable_to_an_ordinary_publisher(tmp_path):
    with pytest.raises(SnapshotError,match='restricted to reviewed private archives'):
        packed.publish_packed_snapshot(tmp_path/'cold','other',tmp_path/'source',
                                       reviewed_metadata_in_ram=True)


def test_zip_reuses_a_fixed_logical_member_from_a_blob_release(tmp_path):
    cold=tmp_path/'cold'
    source=tmp_path/'source'
    source.mkdir()
    original=b'unencoded member with an independent fixed file SHA'
    (source/'fixed.txt').write_bytes(original)
    release=packed.publish_packed_snapshot(cold,'fixture',source,node_id='fixture',
                                           loose_file_threshold_bytes=1)
    assert release.manifest['archive']['objects'][0]['kind']=='blob'
    sha=hashlib.sha256(original).hexdigest()
    witnesses={sha:{'member':'fixed.txt','size':len(original)}}
    assert recipe.collect_fixed_members(cold,release,witnesses)[sha].original==original
    mismatched={'0'*64:{'member':'fixed.txt','size':len(original)}}
    with pytest.raises(SnapshotError,match='fixed ZIP witness original differs'):
        recipe.collect_fixed_members(cold,release,mismatched)
