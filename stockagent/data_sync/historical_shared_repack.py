"""Exact historical inventories sharing immutable content with fixed versions.

Preparation uses the original stream builder and E checkpoint. Publication,
research protection and retirement remain owned by stream_repack. No extracted
source tree, replacement observations or independent NAS acceptance is created.
"""
from __future__ import annotations

from collections import defaultdict
from contextlib import closing
import json
import os
from pathlib import Path
import time
import uuid

from stockagent.data_sync import packed_snapshots as p
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json

CONTRACT = 'stockagent.historical_shared_content.v1'
FORMAT = 'historical-shared-v1'
MAX_CONTENTS = 500_000
MAX_DONORS = 64


def fixed_donors(cold: Path, dataset: str, stage: Path, retention: Path, winner,
                 source_sha: str, requested, pin_root: Path):
    """Select once under the dataset/publication owners; never chase latest.

    Already shared histories contribute their small unique-content packs. Full
    historical encodings are deliberately excluded so they can actually retire.
    """
    from stockagent.data_sync import stream_repack as s
    record=stage/'shared-donors.json'
    if record.exists() or record.is_symlink():
        if record.is_symlink() or not record.is_file() or record.stat().st_size > 65536:
            raise SnapshotError('historical donor selection redirected or oversized')
        value=json.loads(record.read_bytes())
        if (not isinstance(value,dict) or value.get('contract') != CONTRACT+'.donors'
                or value.get('identity_sha256') != s._identity(value)
                or value.get('dataset') != dataset or value.get('source_manifest_sha256') != source_sha
                or not isinstance(value.get('donors'),list) or not 1 <= len(value['donors']) <= MAX_DONORS):
            raise SnapshotError('historical fixed donor selection differs')
        result=[]
        for row in value['donors']:
            donor=p.resolve_packed_snapshot_id(cold,dataset,row['snapshot_id'],require_objects=True)
            if donor.manifest_sha256 != row['manifest_sha256']:
                raise SnapshotError('historical fixed donor generation differs')
            result.append(donor)
        return result
    if requested == 'auto':
        result=[]
        for path in sorted((retention/'research-pins').glob('*/source-history.pin.json')):
            raw=json.loads(path.read_bytes())
            if raw.get('dataset') != dataset:
                continue
            donor=p.resolve_packed_pin(cold,path,expected_dataset=dataset)
            if (donor.manifest_sha256 != source_sha and
                    donor.manifest.get('metadata',{}).get('historical_shared_contract') == CONTRACT):
                result.append(donor)
        result.append(winner)
    else:
        result=[p.resolve_packed_snapshot_id(cold,dataset,item,require_objects=True) for item in requested]
    result=list({row.manifest_sha256:row for row in result}.values())
    if not 1 <= len(result) <= MAX_DONORS:
        raise SnapshotError('historical fixed donor count outside bound')
    value={'contract':CONTRACT+'.donors','dataset':dataset,'source_manifest_sha256':source_sha,
           'donors':[{'snapshot_id':row.manifest['snapshot_id'],'manifest_sha256':row.manifest_sha256}
                     for row in result]}
    value['identity_sha256']=s._identity(value)
    # Do not seal a selection which is not yet protected. A crash after the
    # record but before donor pinning could otherwise leave a permanently
    # unresumable donor after an unrelated ordinary-history retirement.
    for donor in result:
        s._repack_pin(pin_root,dataset,donor.manifest_sha256,donor.manifest['snapshot_id'],stage,scoped=True)
    atomic_write_json(record,value,durable=True)
    return result


def clear_donor_pins(pin_root: Path, dataset: str, stage: Path) -> None:
    """Close only this committed stage's exact scoped pins, including a crash tail."""
    from stockagent.data_sync import stream_repack as s
    suffix=s._repack_pin_name('0'*64,stage,scoped=True)[64:]
    paths=list((pin_root/'.stream-repack-pins'/dataset).glob('*'+suffix))
    if len(paths)>4096:
        raise SnapshotError('historical donor pin namespace exceeds its bound')
    for path in paths:
        if path.is_symlink() or not path.is_file() or path.stat().st_size>16384:
            raise SnapshotError('historical donor pin member is redirected or oversized')
        value=json.loads(path.read_bytes())
        if not isinstance(value,dict) or value.get('stage')!=str(stage):
            continue
        sha=value.get('manifest_sha256')
        p._validate_hash(sha,'historical donor pin SHA')
        if path.name==s._repack_pin_name(sha,stage,scoped=True):
            if value.get('contract')!=s.CONTRACT+'.source-pin' or value.get('dataset')!=dataset:
                raise SnapshotError('historical donor pin binding differs')
            s._clear_repack_pin((path,value))


def validate_prepared(stage: Path, value: dict) -> None:
    from stockagent.data_sync import stream_repack as s
    record = stage/'shared-content.json'
    if record.is_symlink() or not record.is_file() or record.stat().st_size > 32*1024**2:
        raise SnapshotError('historical shared-content record missing or redirected')
    candidate = json.loads(record.read_bytes())
    if (not isinstance(candidate, dict) or candidate.get('contract') != CONTRACT
            or candidate.get('identity_sha256') != s._identity(candidate)
            or candidate.get('identity_sha256') != value.get('shared_content_identity_sha256')
            or candidate.get('dataset') != value.get('dataset')
            or candidate.get('old_manifest_sha256') != value.get('old_manifest_sha256')
            or candidate.get('archive') != value.get('archive')
            or candidate.get('packages') != value.get('packages')
            or candidate.get('inventory') != value.get('inventory')
            or candidate.get('files') != value.get('files')
            or candidate.get('logical_bytes') != value.get('logical_bytes')
            or value.get('source_member_sha_streamed') is not False
            or value.get('unique_content_sha_streamed') is not True):
        raise SnapshotError('historical shared-content prepared binding differs')


def prepare(cold: Path, original, donors, stage: Path, *, native=False,
            guard=lambda: None, progress=None) -> dict:
    """Keep original portable rows, substituting only equal-content storage.

    The caller holds the fixed dataset owner and durable source/donor pins.
    Every inventory is validated before reuse; new unique content is hashed
    while streaming. Complete installed-content verification precedes pin swap.
    """
    from stockagent.data_sync import stream_repack as s
    if not 1 <= len(donors) <= MAX_DONORS:
        raise SnapshotError('historical shared donor count outside bound')
    manifest = original.manifest
    contents, descriptors = {}, {}
    bindings = []
    for donor in donors:
        guard()
        dm = donor.manifest
        if (dm['dataset'] != manifest['dataset'] or dm['source']['snapshot_root_name'] !=
                manifest['source']['snapshot_root_name']):
            raise SnapshotError('historical shared donor belongs to another source')
        with p._open_inventory(cold, dm, validate=True) as rows:
            for row in rows:
                if row['kind'] != 'file':
                    continue
                key = (row['sha256'], row['size'])
                if key not in contents:
                    if len(contents) >= MAX_CONTENTS:
                        raise SnapshotError('historical shared content bound exceeded')
                    contents[key] = dict(row['storage'])
        for item in dm['archive']['objects']:
            previous = descriptors.setdefault(item['sha256'], item)
            if (previous['kind'], previous['bytes'], previous['relpath']) != (
                    item['kind'], item['bytes'], item['relpath']):
                raise SnapshotError('historical donor object identity differs')
        bindings.append({'manifest_sha256':donor.manifest_sha256,
                         'snapshot_id':dm['snapshot_id']})
        if progress:
            progress({'stage':'indexing_shared_content','items_completed':len(bindings),
                      'items_total':len(donors)})
    selected = {}
    with p._open_inventory(cold, manifest, validate=True) as rows:
        for row in rows:
            if row['kind'] == 'file':
                key = (row['sha256'], row['size'])
                if key not in contents and key not in selected:
                    if len(contents)+len(selected) >= MAX_CONTENTS:
                        raise SnapshotError('historical shared source content bound exceeded')
                    selected[key] = row['path']
        checkpoint = s._Checkpoint(stage, manifest['dataset'], original.manifest_sha256)
        try:
            s._reset_unfinished(stage, ['shared-donors.json',
                                      *(item['name'] for item in checkpoint.packages)],
                                permitted_metadata={'shared-donors.json','shared-content.json'})
            wanted = set(selected.values())
            builder = s._PackBuilder(stage, None, checkpoint=checkpoint, progress=progress,
                                     large_member_deflate_workers=s._large_member_worker_budget(stage))
            try:
                s._stream_inputs(cold, manifest, rows, builder.consume, native=native,
                    completed=lambda path: path not in wanted or checkpoint.lookup(path) is not None)
                packages = builder.close()
            except BaseException:
                builder.abort()
                raise
            for key, path in selected.items():
                digest = checkpoint.lookup(path)
                if digest is None:
                    raise SnapshotError('historical unique content was not streamed')
                contents[key] = {'kind':'pack','member':path,'object_sha256':digest}
            unique_counts = {item['sha256']:(item['file_count'],item['logical_bytes']) for item in packages}
            for item in packages:
                descriptors[item['sha256']] = {'bucket':0,'kind':'pack','sha256':item['sha256'],
                    'relpath':p._object_relpath('packs',item['sha256'],'.zip').as_posix(),
                    'bytes':item['bytes'],'file_count':item['file_count'],'logical_bytes':item['logical_bytes']}
            usage = defaultdict(lambda:[0,0])
            physical = defaultdict(dict)
            counts = dict(files=0,logical_bytes=0,reused_files=0,reused_logical_bytes=0)
            def output_rows():
                for row in rows:
                    if p._entry_from_record(row).inventory_row()!=row:
                        raise SnapshotError('historical sharing cannot discard unknown inventory fields')
                    if row['kind'] != 'file':
                        yield p._entry_from_record(row)
                        continue
                    key = (row['sha256'],row['size'])
                    storage = contents[key]
                    counts['files'] += 1; counts['logical_bytes'] += row['size']
                    if key not in selected:
                        counts['reused_files'] += 1; counts['reused_logical_bytes'] += row['size']
                    extents = defaultdict(int)
                    for digest,size in p._storage_extents(storage,row['size']):
                        extents[digest] += size
                    for digest,size in extents.items():
                        usage[digest][0] += 1; usage[digest][1] += size
                    if storage['kind'] == 'pack':
                        physical[storage['object_sha256']][storage['member']] = row['size']
                    yield p._entry_from_record({**row,'storage':storage})
            tmp = stage/('inventory-'+uuid.uuid4().hex+'.partial')
            digest = p._write_inventory(tmp, output_rows())
            inventory = stage/('inventory-'+digest+'.jsonl.gz')
            if inventory.exists():
                if inventory.is_symlink() or p.sha256_file(inventory) != digest:
                    raise SnapshotError('existing historical shared inventory differs')
                tmp.unlink()
            else:
                os.rename(tmp,inventory)
            objects = []
            for sha,(files,size) in sorted(usage.items()):
                item = dict(descriptors[sha])
                stored_files = item.get('stored_file_count',item['file_count'])
                stored_size = item.get('stored_logical_bytes',item['logical_bytes'])
                item.update(file_count=files,logical_bytes=size)
                if item['kind'] == 'pack':
                    item.update(stored_file_count=stored_files,stored_logical_bytes=stored_size)
                    if (len(physical[sha]),sum(physical[sha].values())) != (stored_files,stored_size):
                        item['member_selection'] = 'subset'
                objects.append(item)
            objects.sort(key=lambda item:(item['kind'],item['sha256']))
            for item in packages:
                item['stored_file_count'],item['stored_logical_bytes'] = unique_counts[item['sha256']]
                item['file_count'],item['logical_bytes'] = usage[item['sha256']]
            inv = {'sha256':digest,'name':inventory.name,'bytes':inventory.stat().st_size,
                   'E_signature':s._signature(inventory)}
            archive = {**manifest['archive'],'format':p.ALIAS_ARCHIVE_FORMAT,
                'alias_policy':'incremental-shared-v1','objects':objects,'object_count':len(objects),
                'inventory':{'sha256':digest,'bytes':inv['bytes'],'format':p.INVENTORY_FORMAT,
                    'relpath':p._object_relpath('inventories',digest,'.jsonl.gz').as_posix()},
                'stored_bytes':sum(item['bytes'] for item in objects)+inv['bytes'],
                'base_snapshot_id':manifest['snapshot_id'],'reused_files':counts['reused_files'],
                'changed_files':counts['files']-counts['reused_files'],
                'new_object_count':len(packages)+1,
                'new_stored_bytes':sum(item['bytes'] for item in packages)+inv['bytes']}
            proposal = {**manifest,'schema_version':p.ALIAS_SNAPSHOT_SCHEMA_VERSION,'archive':archive}
            from stockagent.data_sync.packed_alias_v3 import validate_inventory
            with closing(p._iter_inventory(stage,{'archive':{'inventory':{
                    'relpath':inv['name'],'sha256':digest,'bytes':inv['bytes']}}})) as output:
                validate_inventory(proposal, output, retain_object_members=False)
            if any(counts[key] != manifest['source'][key] for key in ('files','logical_bytes')):
                raise SnapshotError('historical shared source counts differ')
            candidate = {'contract':CONTRACT,'dataset':manifest['dataset'],
                'old_manifest_sha256':original.manifest_sha256,'donors':bindings,**counts,
                'new_unique_files':len(selected),'new_unique_logical_bytes':sum(key[1] for key in selected),
                'archive':archive,'packages':packages,'inventory':inv,
                'original_source':manifest['source'],'observed_at_epoch':time.time()}
            candidate['identity_sha256'] = s._identity(candidate)
            atomic_write_json(stage/'shared-content.json',candidate,durable=True)
        finally:
            checkpoint.close()
    checkpoint_path = stage/'checkpoint.sqlite'
    value = {'contract':s.CONTRACT+'.prepared','dataset':manifest['dataset'],
        'old_manifest_sha256':original.manifest_sha256,'old_snapshot_id':manifest['snapshot_id'],
        'packages':packages,'inventory':inv,'files':counts['files'],'logical_bytes':counts['logical_bytes'],
        'packed_format':FORMAT,'archive':archive,'source_member_sha_streamed':False,
        'unique_content_sha_streamed':True,'destination_independent_readback':False,
        'raw_extraction_tree_created':False,'shared_content_identity_sha256':candidate['identity_sha256'],
        'resume_index':{'name':checkpoint_path.name,'bytes':checkpoint_path.stat().st_size,
                        'E_signature':s._signature(checkpoint_path)}}
    value['identity_sha256'] = s._identity(value)
    atomic_write_json(stage/'prepared.json',value,durable=True)
    return value


def verify_installed(cold: Path, resolved, stage: Path, *, guard=lambda:None, progress=None, native=False) -> dict:
    """Stream every selected original value; no uncompressed tree is written."""
    from stockagent.data_sync import stream_repack as s
    from stockagent.data_sync.packed_alias_v3 import verify_inventory
    path = stage/'shared-readback.json'
    started=time.monotonic()
    refs = [resolved.manifest['archive']['inventory'],*resolved.manifest['archive']['objects']]
    signatures = {item['sha256']:s._signature(p._read_object_path(cold,item['relpath'])) for item in refs}
    if path.exists() and not path.is_symlink():
        old = json.loads(path.read_bytes())
        if (old.get('contract') == CONTRACT+'.readback' and old.get('identity_sha256') == s._identity(old)
                and old.get('manifest_sha256') == resolved.manifest_sha256
                and old.get('object_signatures') == signatures):
            return old
    def report(event):
        guard()
        if progress:
            if event.get('stage') == 'verify-cold-members':
                progress({**event,'stage':'verifying_shared_original_values',
                    'files_verified':event.get('completed_items'),'files_total':event.get('total_items'),
                    'logical_bytes_verified':event.get('completed_bytes'),'logical_bytes_total':event.get('total_bytes')})
                return
            if event.get('stage') not in {'verify-cold-objects'}:
                progress({'stage':'validating_shared_inventory','items_completed':event.get('completed_items'),
                          'items_total':event.get('total_items')})
    if progress:
        progress({'stage':'verifying_shared_original_values','files_verified':0,
            'files_total':resolved.manifest['source']['files'],'logical_bytes_verified':0,
            'logical_bytes_total':resolved.manifest['source']['logical_bytes']})
    with p._open_inventory(cold,resolved.manifest,validate=True) as rows:
        result = verify_inventory(cold,resolved,rows,reconstruct_all=True,progress=report,
            native_pack_reads=native,native_blob_reads=native,native_chunk_reads=native)
    if signatures != {item['sha256']:s._signature(p._read_object_path(cold,item['relpath'])) for item in refs}:
        raise SnapshotError('historical shared objects changed during verification')
    if progress:
        progress({'stage':'verifying_shared_original_values','files_verified':resolved.manifest['source']['files'],
            'files_total':resolved.manifest['source']['files'],
            'logical_bytes_verified':resolved.manifest['source']['logical_bytes'],
            'logical_bytes_total':resolved.manifest['source']['logical_bytes']})
    value = {'contract':CONTRACT+'.readback','manifest_sha256':resolved.manifest_sha256,
             'source':resolved.manifest['source'],'object_signatures':signatures,'result':result,
             'raw_extraction_tree_created':False,'NAS_accepted':False,'observed_at_epoch':time.time()}
    value.update(elapsed_seconds=round(time.monotonic()-started,3),native_sequential_pack_reads=native)
    value['identity_sha256'] = s._identity(value)
    atomic_write_json(path,value,durable=True)
    return value
