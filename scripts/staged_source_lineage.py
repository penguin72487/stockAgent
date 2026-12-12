"""Preserve staged raw objects with closed owner lineage, without inventing paths.

Called by the original staged-attribution owner. A closed retirement plan proves
dataset membership, not the missing original manifest or training readiness.
Known raw blobs are archived unchanged with that evidence through the canonical
private packed publisher. Unknown objects never enter this path.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import time

from stockagent.data_sync import packed_snapshots as p, repack_retirement as retirement, stream_repack as stream
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json
from stockagent.data_sync.packed_backup import signature
from stockagent.data_sync.packed_member_stream import read_stable_bytes
from stockagent.data_sync.staged_file_range import KIND as FILE_RANGE_RECIPE

CONTRACT = 'stockagent.staged_source_lineage_preservation.v1'
COLD = Path('/srv/stockagent-packed/.local-state/private-history')
MAX_JOURNALS = 8192
CODE_SHA = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
REVIEWED = 'stockagent.staged_content_review.v1'


def document(path,limit=32*1024**2):
    value=json.loads(read_stable_bytes(path,maximum=limit))
    if not isinstance(value,dict):
        raise SnapshotError('lineage evidence is not an object')
    return value


def lineage(root: Path, objects: dict, *, peer_matches=None, source_manifests=None,
            progress=lambda _event:None) -> dict:
    """Use the original committed plan, never a prefix or a loose SHA mention."""
    base=root.parent/'stream-source-repack-v1'
    paths=sorted(base.glob('*/*/private-*history-retirement-*.json'))
    if len(paths)>MAX_JOURNALS:
        raise SnapshotError('closed lineage journal namespace exceeds its bound')
    cache_path=root/'closed-owner-lineage-cache-v1.json'
    previous=document(cache_path) if cache_path.exists() else {}
    old=(previous.get('journals',{}) if previous.get('implementation_sha256')==CODE_SHA
         and previous.get('identity_sha256')==stream._identity(previous) else {})
    cached={};matches={};errors=[]
    targets={row['relative']:sha for sha,row in objects.items()}
    target_identity=stream._identity({'objects':sorted((sha,row['bytes'],row['relative']) for sha,row in objects.items())})
    for index,path in enumerate(paths):
        try:
            if path.parent.parent.parent!=base or path.parent.parent.name not in stream.PRIVATE_REPACK_DATASETS:
                raise SnapshotError('lineage journal source namespace differs')
            before=stream._signature(path)
            header=document(path)
            sidecar=header.get('plan_ref')
            if not isinstance(sidecar,str) or sidecar!='retirement-plan-'+str(header.get('plan_sha256'))+'.json':
                raise SnapshotError('closed lineage sidecar binding differs')
            side=path.parent/sidecar
            stamp=[before,stream._signature(side)]
            prior=old.get(str(path),{})
            if prior.get('signature')==stamp and prior.get('targets')==target_identity:
                records=prior['records']
            else:
                value=retirement.load_journal(path);plan=value['plan']
                if (value.get('contract')!='stockagent.private_stream_repack_history.v1'
                        or value.get('state')!='completed' or value.get('dataset')!=path.parent.parent.name
                        or value.get('plan_sha256')!=stream._identity(plan)
                        or set(value.get('removed',[]))!={row['relative'] for row in plan['items']}
                        or value.get('pending') is not None):
                    raise SnapshotError('closed lineage transaction is not complete and bound')
                records=[]
                for version in plan['versions']:
                    if version['relative']!=f"manifests/{value['dataset']}/{version['snapshot_id']}.json":
                        raise SnapshotError('closed lineage version namespace differs')
                    p._validate_hash(version['sha256'],'lineage original manifest SHA')
                    for relative in set(version['refs']) & targets.keys():
                        sha=targets[relative]
                        if not relative.endswith('.blob'):
                            continue  # No inferred ZIP member/path recovery.
                        records.append({'sha256':sha,'bytes':objects[sha]['bytes'],'relative':relative,
                            'dataset':value['dataset'],'source_snapshot_id':version['snapshot_id'],
                            'source_manifest_sha256':version['sha256'],'original_manifest_available':False,
                            'journal_path':str(path),'journal_sha256':hashlib.sha256(path.read_bytes()).hexdigest(),
                            'plan_sha256':value['plan_sha256'],'evidence_kind':'closed_owner_history'})
                if stamp!=[stream._signature(path),stream._signature(side)]:
                    raise SnapshotError('closed lineage transaction changed while reading')
            cached[str(path)]={'signature':stamp,'targets':target_identity,'records':records}
            for row in records:
                matches.setdefault(row['sha256'],[]).append(row)
        except (OSError,ValueError,TypeError,KeyError,SnapshotError) as error:
            errors.append({'source':hashlib.sha256(str(path).encode()).hexdigest(),'error_type':type(error).__name__})
        progress({'stage':'closed_owner_lineage_scan','completed_items':index+1,'total_items':len(paths)})
    value={'implementation_sha256':CODE_SHA,'journals':cached}
    value['identity_sha256']=stream._identity(value)
    atomic_write_json(cache_path,value,durable=True)
    try:
        from scripts.staged_local_evidence import scan
        local = scan(root, objects, progress=progress)
        for sha, records in local['matches'].items():
            matches.setdefault(sha, []).extend(records)
        errors.extend(local['errors'])
    except (OSError, ValueError, TypeError, KeyError, SnapshotError) as error:
        errors.append({'source': 'local_closed_transactions', 'error_type': type(error).__name__})
    for sha,rows in (peer_matches or {}).items():
        if sha not in objects:
            continue
        for row in rows:
            if row.get('evidence_kind')!='peer_fixed_manifest':
                raise SnapshotError('peer lineage needs a validated fixed manifest')
            matches.setdefault(sha,[]).append({'sha256':sha,'bytes':objects[sha]['bytes'],
                'relative':objects[sha]['relative'],'dataset':row['dataset'],
                'source_snapshot_id':row['snapshot_id'],'source_manifest_sha256':row['manifest_sha256'],
                'original_manifest_available':True,'evidence_kind':'peer_fixed_manifest',
                'peer_receipt_identity_sha256':row['peer_receipt_identity_sha256'],
                'nas_snapshot_id':row['nas_snapshot_id']})
    result={'contract':CONTRACT+'.lineage','matches':matches,'source_manifests':source_manifests or {},
            'journal_count':len(paths),'errors':errors,
            'objects':len(matches),'bytes':sum(objects[sha]['bytes'] for sha in matches),'observed_at_epoch':time.time()}
    result['identity_sha256']=stream._identity(result)
    atomic_write_json(root/'closed-owner-lineage-v1.json',result,durable=True)
    return result


def _marker(state: Path):
    from stockagent.data_sync.packed_retention import RESEARCH_PIN_CONTRACT,RESEARCH_PIN_MARKER
    state.mkdir(mode=0o700,parents=True,exist_ok=True)
    if state.is_symlink() or state.resolve(strict=True)!=state:
        raise SnapshotError('preservation protection root redirected')
    value={'contract':RESEARCH_PIN_CONTRACT,'schema_version':1}
    marker=state/RESEARCH_PIN_MARKER;parent=state/'research-pins'
    if marker.exists():
        if document(marker)!=value:raise SnapshotError('preservation protection marker differs')
    elif parent.exists() and any(parent.iterdir()):
        raise SnapshotError('preservation protection root lacks its marker')
    else:
        atomic_write_json(marker,value,durable=True)
    parent.mkdir(mode=0o700,exist_ok=True)
    if parent.is_symlink() or parent.resolve(strict=True)!=parent:
        raise SnapshotError('preservation research pin root redirected')


def _verify(cold: Path,stage: Path,resolved,guard,progress):
    refs=[resolved.manifest['archive']['inventory'],*resolved.manifest['archive']['objects']]
    stamps={row['sha256']:stream._signature(p._read_object_path(cold,row['relpath'])) for row in refs}
    path=stage/'readback.json'
    if path.exists():
        value=document(path)
        if (value.get('contract')==CONTRACT+'.readback'
                and value.get('manifest_sha256')==resolved.manifest_sha256 and value.get('object_signatures')==stamps
                and value.get('identity_sha256')==stream._identity(value)):
            return value
    result=p.verify_packed_snapshot(cold,resolved,reconstruct_all=True,
        d_primary_native_pack_reads=cold==COLD,progress=lambda event:(guard(),progress(event)))
    if stamps!={row['sha256']:stream._signature(p._read_object_path(cold,row['relpath'])) for row in refs}:
        raise SnapshotError('preserved source archive changed during readback')
    value={'contract':CONTRACT+'.readback','manifest_sha256':resolved.manifest_sha256,
           'object_signatures':stamps,'result':result,'NAS_accepted':False,'raw_tree_restored':False}
    value['identity_sha256']=stream._identity(value)
    atomic_write_json(path,value,durable=True)
    return value


def validate_retired(root: Path,row: dict,*,cold=COLD,verified_archives: set | None = None) -> dict | None:
    """Validate an exact tombstone, not the absence of an E name."""
    path=root/'retired-originals-v1'/(row['sha256']+'.json')
    if not path.exists() and not path.is_symlink():return None
    value=document(path)
    if (value.get('contract')!=CONTRACT+'.retired' or value.get('identity_sha256')!=stream._identity(value)
            or any(value.get(key)!=row[key] for key in ('sha256','bytes','relative'))
            or value.get('state') not in {'unlink_pending','retired'}):
        raise SnapshotError('staged original retirement binding differs')
    identity=p._validate_hash(value.get('preservation_identity_sha256'),'preservation identity')
    stage=root/'source-preservation-v1'/identity
    archive=document(stage/'archive.json')
    plan=document(stage/'plan.json')
    original=next((item for item in plan.get('objects',[]) if item.get('sha256')==row['sha256']),None)
    if (archive.get('identity_sha256')!=stream._identity(archive)
            or archive.get('contract')!=CONTRACT+'.archive' or str(cold)!=archive.get('cold_root')
            or archive.get('preservation_identity_sha256')!=value['preservation_identity_sha256']
            or stream._identity(plan)!=value['preservation_identity_sha256']
            or original is None or any(original.get(k)!=value.get(k) for k in ('sha256','bytes','relative','E_signature'))
            or value['sha256'] not in archive['objects']):
        raise SnapshotError('staged original archive identity differs')
    verify=document(stage/'readback.json')
    proof=(str(root),str(cold),identity,archive['identity_sha256'],verify.get('identity_sha256'),
           tuple(signature(Path(archive['pin_path']))))
    reviewed=plan.get('reviewed_content')
    expected_files=len(archive['objects'])+1
    if reviewed is not None:
        if (not isinstance(reviewed,dict)
                or reviewed.get('contract')!=REVIEWED
                or reviewed.get('kind') not in {'zip_recipe','parquet_recipe','byte_archive',FILE_RANGE_RECIPE}
                or not isinstance(reviewed.get('records'),dict)
                or reviewed['records'].keys()!=set(archive['objects'])
                or not isinstance(reviewed['records'].get(row['sha256']),dict)
                or reviewed['records'].get(row['sha256'],{}).get('bytes')!=row['bytes']):
            raise SnapshotError('staged reviewed source does not bind its original objects')
        if reviewed['kind']=='zip_recipe':
            expected_files+=1  # replay manifest, witness index, and one recipe per original ZIP
    if (verify.get('contract')!=CONTRACT+'.readback' or verify.get('identity_sha256')!=stream._identity(verify)
            or verify.get('manifest_sha256')!=archive['manifest_sha256']
            or verify.get('result',{}).get('independently_reconstructed_files')!=expected_files):
        raise SnapshotError('staged original lacks complete original-byte readback')
    # The caller supplies a new set for this one metadata observation / held
    # dataset-owner interval. Pins and immutable generation checks are shared
    # by the archive, not repeated for each of its original members.
    if verified_archives is not None and proof in verified_archives:
        return value
    resolved=p.resolve_packed_pin(cold,Path(archive['pin_path']),expected_dataset=archive['dataset'])
    if (resolved.manifest_sha256!=archive['manifest_sha256']
            or resolved.manifest.get('metadata',{}).get('preservation_identity_sha256')!=stream._identity(plan)):
        raise SnapshotError('staged original preservation pin differs')
    if verify['result'].get('independently_reconstructed_bytes')!=resolved.manifest['source']['logical_bytes']:
        raise SnapshotError('staged original lacks complete original-byte readback')
    refs=[resolved.manifest['archive']['inventory'],*resolved.manifest['archive']['objects']]
    if set(verify['object_signatures']) != {item['sha256'] for item in refs}:
        raise SnapshotError('staged original archive object set differs')
    if any(not stream._signature_matches(p._read_object_path(cold, item['relpath']),
                                         verify['object_signatures'][item['sha256']]) for item in refs):
        from stockagent.data_sync.staged_zip_recipe import StagedRecoveryGenerationChanged

        raise StagedRecoveryGenerationChanged('staged original archive object generation differs')
    if reviewed is not None and reviewed['kind'] in {'zip_recipe','parquet_recipe',FILE_RANGE_RECIPE}:
        from stockagent.data_sync.staged_zip_recipe import check_witnesses
        check_witnesses(reviewed, verify, plan['objects'])
    if verified_archives is not None:verified_archives.add(proof)
    return value


def preserved_original_bytes(root: Path, row: dict, *, cold=COLD, maximum=256*1024**2) -> bytes:
    """Read a bounded original metadata object after its exact E retirement.

    Financial payloads and opaque ZIP contents are not decoded for source
    discovery. This keeps a preserved compressed inventory usable by the
    original attribution consumer without recreating a retired E name.
    """
    from stockagent.data_sync.packed_member_stream import stream_members
    if not row.get('E_retired') or not row['relative'].endswith('.jsonl.gz') or not 0 < row['bytes'] <= maximum:
        raise SnapshotError('preserved inventory is outside the bounded metadata reader')
    proof = validate_retired(root, row, cold=cold)
    stage = root/'source-preservation-v1'/proof['preservation_identity_sha256']
    archive = document(stage/'archive.json')
    resolved = p.resolve_packed_pin(cold, Path(archive['pin_path']), expected_dataset=archive['dataset'])
    observed = []
    stream_members(cold, resolved, names=(row['relative'],), consume=lambda _name, raw: observed.append(raw),
                   maximum_file_bytes=maximum, maximum_total_bytes=maximum)
    if (len(observed) != 1 or len(observed[0]) != row['bytes']
            or hashlib.sha256(observed[0]).hexdigest() != row['sha256']):
        raise SnapshotError('preserved inventory differs from its original object')
    return observed[0]


def preserve(root: Path,objects: dict,evidence: dict,*,cold=COLD,
             retention=Path('/var/lib/stockagent-packed-retention'),guard=lambda:None,
             progress=lambda _event:None,apply=False) -> dict:
    """Serialize D installation and admit its real E/D byte requirement."""
    if not apply:
        return _preserve_owned(root,objects,evidence,cold=cold,retention=retention,
                               guard=guard,progress=progress,apply=False)
    required=sum(objects[sha]['bytes'] for sha in evidence['matches']
                 if sha in objects and not objects[sha].get('E_retired'))
    if not required:
        return _preserve_owned(root,objects,evidence,cold=cold,retention=retention,
                               guard=guard,progress=progress,apply=True)
    with p._try_publication_lock(root.parent/'cold-install-write-owner.lock'):
        guard()
        if cold==COLD:
            from stockagent.data_sync import workspace_volume
            from stockagent.data_sync.cold_primary import _check_d_primary_mount
            _check_d_primary_mount(cold.parent.parent)
            workspace_volume.admit(required_bytes=required*2+16*1024**2)
        cold.mkdir(parents=True,exist_ok=True)
        space=os.statvfs(cold)
        reserve=32*1024**3 if cold==COLD else 0
        if space.f_bavail*space.f_frsize<required*2+16*1024**2+reserve:
            raise SnapshotError('preservation archive lacks physical cold headroom')
        return _preserve_owned(root,objects,evidence,cold=cold,retention=retention,
                               guard=guard,progress=progress,apply=True)


def retire_preserved_originals(root, objects, plan, *, cold, dataset, guard):
    """Commit the original staged owner journal after fixed cold readback."""
    from stockagent.data_sync.materialized_cache import process_references_many

    identity=stream._identity(plan)
    owner=plan['source_dataset']
    target=root/'retired-originals-v1'
    target.mkdir(mode=0o700,exist_ok=True)
    if target.is_symlink() or target.resolve(strict=True)!=target:
        raise SnapshotError('staged retirement receipt root redirected')
    ids=[row['sha256'] for row in plan['objects']]
    with p._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock',shared=True), \
            p._try_publication_lock(cold/'.local-state/locks'/('publish-'+dataset+'.lock')):
        locked_archives=set()
        paths=[objects[sha]['path'] for sha in ids if not objects[sha].get('E_retired')]
        if process_references_many(paths,immutable_regular_paths=True):
            raise SnapshotError('staged originals still have active process references')
        for sha in ids:
            guard();row=objects[sha];path=row['path']
            record=target/(sha+'.json')
            if row.get('E_retired'):
                prior=validate_retired(root,row,cold=cold,verified_archives=locked_archives)
                if prior['state']=='unlink_pending':
                    prior['state']='retired';prior['identity_sha256']=stream._identity(prior)
                    atomic_write_json(record,prior,durable=True)
                continue
            stamp=list(signature(path))
            if stamp!=row['E_signature'] or path.stat().st_nlink!=1:
                raise SnapshotError('staged original changed before retirement')
            value={'contract':CONTRACT+'.retired','state':'unlink_pending',
                **{k:row[k] for k in ('sha256','bytes','relative','E_signature')},
                'preservation_identity_sha256':identity,'source_dataset':owner,
                'allocated_bytes':path.stat().st_blocks*512,'observed_at_epoch':time.time()}
            value['identity_sha256']=stream._identity(value)
            if record.exists():
                prior=validate_retired(root,row,cold=cold,verified_archives=locked_archives)
                if prior['state']!='unlink_pending' or prior['preservation_identity_sha256']!=identity:
                    raise SnapshotError('staged original belongs to another retirement')
            atomic_write_json(record,value,durable=True)
            validate_retired(root,row,cold=cold,verified_archives=locked_archives)
            path.unlink();p._fsync_directory(path.parent)
            value['state']='retired';value['identity_sha256']=stream._identity(value)
            atomic_write_json(record,value,durable=True)
        return sum(validate_retired(root,objects[sha],cold=cold,
                    verified_archives=locked_archives)['allocated_bytes'] for sha in ids)


def _preserve_owned(root: Path,objects: dict,evidence: dict,*,cold,retention,guard,progress,apply) -> dict:
    """Archive proven raw blobs by dataset, then retire exact E names only."""
    from stockagent.data_sync.offhost_backup import copy_verified_bytes
    grouped={}
    for sha,records in evidence['matches'].items():
        owners={r['dataset'] for r in records}
        if len(owners)==1 and sha in objects:
            grouped.setdefault(next(iter(owners)),{})[sha]=records
    operations=[];claimed=set();completed=[]
    plans=sorted((root/'source-preservation-v1').glob('*/plan.json'))
    if len(plans)>8192:raise SnapshotError('preservation operation namespace exceeds its bound')
    for path in plans:
        fixed=document(path);identity=stream._identity(fixed)
        if fixed.get('contract')!=CONTRACT+'.plan' or path.parent.name!=identity:
            raise SnapshotError('existing preservation plan identity differs')
        owner=fixed['source_dataset'];names={row['sha256'] for row in fixed['objects']}
        if not names or len(names)!=len(fixed['objects']) or names & claimed:
            raise SnapshotError('preservation plans duplicate original objects')
        reviewed=fixed.get('reviewed_content')
        if isinstance(reviewed,dict) and reviewed.get('contract')==REVIEWED:
            # A reviewed transaction carries its own fixed D proof. It cannot
            # depend on a future discovery of a missing historical manifest.
            claimed.update(names)
            if names<=objects.keys() and all(objects[sha].get('E_retired') for sha in names):
                checked=set()
                retired=[validate_retired(root,objects[sha],cold=cold,verified_archives=checked)
                         for sha in names]
                archive=document(path.parent/'archive.json')
                fixed_release=p.resolve_packed_pin(cold,Path(archive['pin_path']),
                                                   expected_dataset=archive['dataset'])
                payloads=fixed_release.manifest['archive']
                completed.append({'state':'retired','source_dataset':owner,'objects':len(names),
                    'bytes':sum(objects[sha]['bytes'] for sha in names),'identity_sha256':identity,
                    'reclaimed_allocated_bytes':sum(row['allocated_bytes'] for row in retired),
                    'archive_stored_bytes':sum(row['bytes'] for row in [payloads['inventory'],*payloads['objects']]),
                    'archive_payload_objects':len(payloads['objects'])})
            continue
        if not names<=grouped.get(owner,{}).keys():
            raise SnapshotError('existing preservation source is no longer confirmed')
        for row in fixed['objects']:
            if any(row[k]!=objects[row['sha256']][k] for k in ('sha256','bytes','relative','E_signature')):
                raise SnapshotError('existing preservation source generation differs')
        operations.append((owner,{sha:fixed['lineage'][sha] for sha in names},fixed))
        claimed.update(names)
    for owner,records in sorted(grouped.items()):
        pending={sha:rows for sha,rows in records.items() if sha not in claimed}
        if pending:operations.append((owner,pending,None))
    for owner,records,fixed in operations:
        guard()
        plan=fixed or {'contract':CONTRACT+'.plan','source_dataset':owner,
              'objects':[{k:objects[sha][k] for k in ('sha256','bytes','relative','E_signature')} for sha in sorted(records)],
              'lineage':{sha:records[sha] for sha in sorted(records)},
              'source_manifests':{sha:body for sha,body in evidence.get('source_manifests',{}).items()
                  if sha in {row['source_manifest_sha256'] for rows in records.values() for row in rows}}}
        identity=stream._identity(plan)
        if not apply:
            completed.append({'state':'planned','source_dataset':owner,'objects':len(records),'identity_sha256':identity})
            continue
        stage=root/'source-preservation-v1'/identity
        source=stage/'source';source.mkdir(mode=0o700,parents=True,exist_ok=True)
        for directory in (root,stage,source):
            if directory.is_symlink() or directory.resolve(strict=True)!=directory:
                raise SnapshotError('staged source preservation workspace redirected')
        atomic_write_json(stage/'plan.json',plan,durable=True)
        observed_archives=set()
        for index,sha in enumerate(sorted(records)):
            row=objects[sha];path=row['path'];guard()
            if row.get('E_retired'):
                validate_retired(root,row,cold=cold,verified_archives=observed_archives)
                continue
            if list(signature(path))!=row['E_signature']:
                raise SnapshotError('staged original changed before preservation')
            target=source/row['relative']
            if target.exists():
                if target.is_symlink() or target.stat().st_size!=row['bytes'] or p.sha256_file(target)!=sha:
                    raise SnapshotError('preservation working original differs')
            else:
                target.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
                copy_verified_bytes(path,target,expected_sha256=sha,expected_bytes=row['bytes'])
            progress({'stage':'preserving_confirmed_originals','completed_items':index+1,'total_items':len(records)})
        atomic_write_json(source/'provenance.json',plan,durable=True)
        dataset=p.validate_slug('retained-objects-'+owner,'preservation dataset')
        archive_path=stage/'archive.json'
        if archive_path.exists():
            archive=document(archive_path)
            resolved=p.resolve_packed_pin(cold,Path(archive['pin_path']),expected_dataset=dataset)
            if archive.get('identity_sha256')!=stream._identity(archive) or archive.get('manifest_sha256')!=resolved.manifest_sha256:
                raise SnapshotError('preserved original commit differs')
        else:
            try:resolved=p.resolve_latest_packed(cold,dataset,require_objects=True)
            except SnapshotError:resolved=None
            if resolved is None or resolved.manifest.get('metadata',{}).get('preservation_identity_sha256')!=identity:
                resolved=p.publish_packed_snapshot(cold,dataset,source,pack_layout=p.SOURCE_DATASET_PACK_LAYOUT,
                    pack_target_bytes=0,loose_file_threshold_bytes=2**63-1,large_file_layout=p.WHOLE_LARGE_FILE_LAYOUT,
                    metadata={'source_mode':CONTRACT,'preservation_identity_sha256':identity,
                              'source_dataset':owner,'original_manifest_reconstruction':'pending',
                              'public_publish_allowed':False},source_guard=guard,defer_scan=False,
                    compression_level=0 if any(objects[sha]['relative'].endswith('.zip') for sha in records)
                                      else p.DEFAULT_COMPRESSION_LEVEL)
            _marker(retention)
            pin=retention/'research-pins'/('staged-originals-'+identity)/'source.pin.json'
            pin.parent.mkdir(mode=0o700,exist_ok=True)
            if pin.exists():
                if p.resolve_packed_pin(cold,pin).manifest_sha256!=resolved.manifest_sha256:
                    raise SnapshotError('preservation pin already binds another version')
            else:p.write_packed_pin(pin,resolved,exclusive=True)
            archive={'contract':CONTRACT+'.archive','dataset':dataset,'cold_root':str(cold),
                'preservation_identity_sha256':identity,'manifest_sha256':resolved.manifest_sha256,
                'snapshot_id':resolved.manifest['snapshot_id'],'objects':sorted(records),'pin_path':str(pin)}
            archive['identity_sha256']=stream._identity(archive)
            atomic_write_json(archive_path,archive,durable=True)
        _verify(cold,stage,resolved,guard,progress)
        reclaimed=retire_preserved_originals(root,objects,plan,cold=cold,dataset=dataset,guard=guard)
        # The exact working copies are disposable only after the D readback.
        for row in plan['objects']:
            path=source/row['relative']
            if not os.path.lexists(path):continue
            if path.is_symlink() or not path.is_file() or p.sha256_file(path)!=row['sha256']:
                raise SnapshotError('preservation working copy changed before cleanup')
            path.unlink()
        completed.append({'state':'retired','source_dataset':owner,'objects':len(records),
                          'bytes':sum(objects[sha]['bytes'] for sha in records),'identity_sha256':identity,
                          'reclaimed_allocated_bytes':reclaimed,
                          'archive_stored_bytes':sum(row['bytes'] for row in
                              [resolved.manifest['archive']['inventory'],*resolved.manifest['archive']['objects']]),
                          'archive_payload_objects':len(resolved.manifest['archive']['objects'])})
    result={'contract':CONTRACT,'groups':completed,'observed_at_epoch':time.time(),
            'original_manifest_reconstruction':False,'NAS_accepted':False}
    result['identity_sha256']=stream._identity(result)
    atomic_write_json(root/'closed-owner-preservation-status-v1.json',result,durable=True)
    return result
