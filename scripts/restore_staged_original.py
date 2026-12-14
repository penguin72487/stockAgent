"""Restore or checksum a reviewed staged original through fixed D storage."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import tempfile

from scripts import staged_source_lineage as lineage
from scripts.staged_local_evidence import PRODUCTION
from stockagent.data_sync import packed_snapshots as packed
from stockagent.data_sync import staged_zip_recipe as recipe
from stockagent.data_sync import staged_parquet_recipe as parquet_recipe
from stockagent.data_sync import staged_file_range
from stockagent.data_sync.cold_primary import _check_d_primary_mount
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_member_stream import stream_members


def _read(root, release, names):
    loaded={}
    stream_members(root,release,names=names,consume=lambda name,raw:loaded.setdefault(name,raw),
                   maximum_file_bytes=256*1024**2,maximum_total_bytes=512*1024**2)
    return loaded


def _zip_replay(cold, envelope, record, reviewed, verification, originals, output, native, *,
                fixed_window_bytes=None):
    chosen=record['recipe']
    if fixed_window_bytes is not None:
        from stockagent.data_sync.staged_zip_window import fixed_zip_owner, read_catalog, replay_fixed_zip
        with fixed_zip_owner(cold):
            loaded=_read(cold,envelope,[chosen,'witnesses.json.gz'])
    else:
        loaded=_read(cold,envelope,[chosen,'witnesses.json.gz'])
    if hashlib.sha256(loaded[chosen]).hexdigest()!=record['recipe_sha256']:
        raise SnapshotError('cold ZIP recipe differs from the reviewed framing')
    with gzip.GzipFile(fileobj=io.BytesIO(loaded['witnesses.json.gz'])) as stream:
        witness_catalog=read_catalog(stream) if fixed_window_bytes is not None else json.load(stream)
    donor=reviewed['donor']
    if (witness_catalog['contract']!=recipe.CONTRACT or any(
          witness_catalog['D_release'].get(key)!=donor[key] for key in
          ('authority','dataset','snapshot_id','manifest_sha256','inventory_sha256'))):
        raise SnapshotError('cold ZIP witness catalog differs from its donor pin')
    if fixed_window_bytes is not None:
        if (donor.get('layout') != recipe.FIXED_MEMBERS_LAYOUT
                or witness_catalog.get('layout') != recipe.FIXED_MEMBERS_LAYOUT):
            raise SnapshotError('windowed replay requires reviewed fixed ZIP members')
        authority=Path(donor['authority'])
        with fixed_zip_owner(authority) as check_owner:
            released=recipe.check_witnesses(reviewed,verification,originals)
            check_owner()
            result=replay_fixed_zip(authority,released,witness_catalog['witnesses'],loaded[chosen],
                approved_objects=frozenset(donor['generations']),
                window_bytes=fixed_window_bytes,expected_bytes=record['bytes'],sink=output)
            check_owner()
            recipe.check_witnesses(reviewed,verification,originals)
            return result
    with gzip.GzipFile(fileobj=io.BytesIO(loaded[chosen])) as stream:
        referenced=recipe.read_recipe(stream)['witnesses']
    selected={sha:witness_catalog['witnesses'][sha] for sha in referenced}
    authority=Path(donor['authority'])
    with packed._try_publication_lock(authority/'.local-state/locks/publish-retention-global.lock',shared=True):
        released=recipe.check_witnesses(reviewed,verification,originals)
        if donor.get('layout')==recipe.FIXED_MEMBERS_LAYOUT:
            if witness_catalog.get('layout')!=recipe.FIXED_MEMBERS_LAYOUT:
                raise SnapshotError('cold ZIP witness layout differs from its donor')
            payloads=recipe.collect_fixed_members(authority,released,selected)
        else:
            payloads,_=recipe.collect_payloads(authority,released,selected,native=native)
        with gzip.GzipFile(fileobj=io.BytesIO(loaded[chosen])) as stream:
            return recipe.read_recipe(stream,payloads=payloads,sink=output)


def _parquet_replay(cold, envelope, record, reviewed, verification, originals, output):
    footer=_read(cold,envelope,[record['member']])[record['member']]
    authority=Path(reviewed['donor']['authority'])
    release=recipe.check_witnesses(reviewed,verification,originals)
    name=record['D_path']
    data=_read(authority,release,[name])[name]
    if (len(data),hashlib.sha256(data).hexdigest())!=(record['D_file_bytes'],record['D_file_sha256']):
        raise SnapshotError('Parquet replay input differs from the reviewed donor')
    table=parquet_recipe.donor_table(data,record['columns'])
    return parquet_recipe.replay(table,footer,record,sink=output)


def _range_replay(cold, envelope, record, reviewed, verification, originals, output, source_file):
    receipt = _read(cold,envelope,[record['member']])[record['member']]
    if json.loads(receipt) != record:
        raise SnapshotError('cold range recipe differs from its reviewed source')
    authority = Path(reviewed['donor']['authority'])
    with packed._try_publication_lock(authority/'.local-state/locks/publish-retention-global.lock',shared=True):
        release = recipe.check_witnesses(reviewed,verification,originals)
        name = record['carrier_path']
        accepted = {}
        def consume(_name, blocks):
            accepted.update(staged_file_range.replay_blocks(
                blocks,[record],sink=output,source_file=source_file))
        stream_members(authority,release,names=[name],consume=consume,consume_blocks=True,
                       maximum_file_bytes=staged_file_range.MAX_CARRIER_BYTES,
                       maximum_total_bytes=record['carrier_bytes'])
        return accepted[record['sha256']]


def restore(original_sha, destination=None, *, native=True, source_file=False, fixed_window_bytes=None):
    if fixed_window_bytes is not None and (type(fixed_window_bytes) is not int
            or not 0 < fixed_window_bytes <= 256*1024**2):
        raise SnapshotError('invalid fixed ZIP window')
    original_sha=packed._validate_hash(original_sha,'staged original SHA-256')
    root=PRODUCTION
    cold=lineage.COLD
    _check_d_primary_mount(cold.parent.parent)
    tombstone=lineage.document(root/'retired-originals-v1'/f'{original_sha}.json')
    identity=packed._validate_hash(tombstone['preservation_identity_sha256'],'staged preservation identity')
    stage=root/'source-preservation-v1'/identity
    if not lineage.validate_retired(root,tombstone,cold=cold):
        raise SnapshotError('object lacks a verified retirement and restoration receipt')
    plan=lineage.document(stage/'plan.json')
    archived=lineage.document(stage/'archive.json')
    reviewed=plan['reviewed_content']
    record=reviewed['records'][original_sha]
    archive=packed.resolve_packed_pin(cold,Path(archived['pin_path']),expected_dataset=archived['dataset'])
    verification=lineage.document(stage/'readback.json')
    originals=plan['objects']
    if fixed_window_bytes is not None and reviewed['kind'] != 'zip_recipe':
        raise SnapshotError('windowed replay requires a ZIP recipe')
    if source_file and reviewed['kind'] != staged_file_range.KIND:
        raise SnapshotError('this reviewed original has no historical source prefix contract')

    def replay(output):
        kind=reviewed['kind']
        if kind=='zip_recipe':
            result=_zip_replay(cold,archive,record,reviewed,verification,originals,output,native,
                               fixed_window_bytes=fixed_window_bytes)
        elif kind=='parquet_recipe':
            result=_parquet_replay(cold,archive,record,reviewed,verification,originals,output)
        elif kind=='byte_archive':
            member=record['member']
            raw=_read(cold,archive,[member])[member]
            result={'sha256':hashlib.sha256(raw).hexdigest(),'bytes':len(raw)}
            if output is not None:
                output.write(raw)
        elif kind==staged_file_range.KIND:
            result=_range_replay(cold,archive,record,reviewed,verification,originals,output,source_file)
        else:
            raise SnapshotError('unknown reviewed original reconstruction')
        expected=(record['source_prefix_sha256'],record.get('source_bytes',record['offset']+record['bytes'])) if source_file else (
            original_sha,record['bytes'])
        if (result['sha256'],result['bytes'])!=expected:
            raise SnapshotError('reconstructed original SHA or length differs')
        return {'sha256':result['sha256'],'bytes':result['bytes'],'archive_snapshot':archived['snapshot_id']}

    if destination is None:
        return replay(None)
    target=Path(destination).absolute()
    if target.is_symlink() or target.parent.resolve(strict=True)!=target.parent:
        raise SnapshotError('restore destination is redirected')
    handle=tempfile.NamedTemporaryFile(dir=target.parent,prefix='.restore-staged-original-',delete=False)
    try:
        with handle:
            result=replay(handle)
            handle.flush()
            os.fsync(handle.fileno())
        os.link(handle.name,target,follow_symlinks=False)
        packed._fsync_directory(target.parent)
        return result
    finally:
        Path(handle.name).unlink()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('sha256')
    parser.add_argument('--output',type=Path,help='omit to verify without writing the original')
    parser.add_argument('--portable',action='store_true',help='use ordinary fixed D reads')
    parser.add_argument('--source-file',action='store_true',help='restore the historical source prefix of a range')
    parser.add_argument('--fixed-window-mib',type=int,metavar='MiB',
        help='opt in for fixed-member ZIPs only, 1 to 256 MiB of decoded donors per window')
    args=parser.parse_args()
    window=None if args.fixed_window_mib is None else args.fixed_window_mib*1024**2
    print(json.dumps(restore(args.sha256,args.output,native=not args.portable,source_file=args.source_file,
                             fixed_window_bytes=window),sort_keys=True))


if __name__=='__main__':
    main()
