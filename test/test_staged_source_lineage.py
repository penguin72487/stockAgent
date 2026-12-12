"""Exact original-byte preservation, not reconstruction of missing manifests."""
import gzip
import hashlib
import io
import json
import zipfile

import pytest

from scripts import staged_source_lineage as lineage
from scripts import attribute_staged_cold_objects as attribution
from scripts import stage_d_cold_relocation as staging
from scripts import retire_staged_cold_objects as retired
from stockagent.data_sync import packed_snapshots as p, repack_retirement as r, stream_repack as s
from stockagent.data_sync.backup_stream import _private_catalog_generation
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_backup import signature


def case(tmp_path, monkeypatch, *, both_known=False, first_data=None, first_suffix='blob'):
    monkeypatch.setattr(p, '_notify_packed_publication', lambda *_a, **_kw: None)
    root=tmp_path/'migration/d-cold-object-staging-v1';root.mkdir(parents=True)
    original=tmp_path/'original';p.initialize_packed_layout(original,node_id='fixture')
    rows=[]
    for number, data in enumerate((first_data if first_data is not None else b'original raw values', b'unknown keep this')):
        suffix = first_suffix if number == 0 else 'blob'
        directory = {'blob': 'blobs', 'zip': 'packs', 'jsonl.gz': 'inventories'}[suffix]
        sha=hashlib.sha256(data).hexdigest();relative=f'objects/{directory}/{sha[:2]}/{sha}.{suffix}'
        path=original/relative;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(data)
        rows.append({'relative':relative,'sha256':sha,'bytes':len(data),'signature':list(signature(path)),
                     'role':'unreferenced_cold_object'})
    catalog=tmp_path/'catalog.json';catalog.write_text(json.dumps({'files':rows,'metadata_errors':[]}));catalog.chmod(0o600)
    obs=tmp_path/'observation.json';obs.write_text(json.dumps({'contract':'stockagent.backup_catalog_observation.v1',
        'catalog_identity_sha256':'a'*64,'catalog_generation':_private_catalog_generation(catalog)}))
    plan=staging.select(catalog,obs,None,1024);key=plan['identity_sha256'];destination=root/(key+'.payload')
    result=staging.stage_fast(plan,cold=original,destination=destination)
    for suffix,value in (('plan',plan),('result',result),('handoff',{
        'contract':retired.CONTRACT,'state':'D_names_removed_E_copy_retained',
        'plan_identity_sha256':key,'destination':str(destination),
        'removed':[{'relative':row['relative'],'bytes':row['bytes']} for row in plan['objects']]})):
        (root/(key+'.'+suffix+'.json')).write_text(json.dumps(value))
    target=rows[0]
    journal_root=root.parent/'stream-source-repack-v1/local-tw-public'/('b'*64);journal_root.mkdir(parents=True)
    referenced=rows if both_known else [target]
    history_plan={'items':[{'relative':row['relative']} for row in referenced],
        'versions':[{'snapshot_id':'original-source','relative':'manifests/local-tw-public/original-source.json',
                     'sha256':'c'*64,'refs':[row['relative'] for row in referenced]}]}
    digest=s._identity(history_plan);journal=journal_root/('private-history-retirement-'+digest+'.json')
    r.save_journal(journal,{'contract':'stockagent.private_stream_repack_history.v1','state':'completed',
        'dataset':'local-tw-public','plan':history_plan,'plan_sha256':digest,
        'removed':[row['relative'] for row in referenced],'pending':None})
    objects,deferred=attribution.collect(root);assert not deferred
    return root,objects,lineage.lineage(root,objects),tmp_path/'private',tmp_path/'retention',target,journal


def test_only_closed_exact_history_refs_supply_lineage(tmp_path,monkeypatch):
    root,objects,evidence,cold,retention,target,journal=case(tmp_path,monkeypatch)
    assert evidence['objects']==1 and list(evidence['matches'])==[target['sha256']]
    assert not evidence['matches'][target['sha256']][0]['original_manifest_available']
    value=json.loads(journal.read_text());value['state']='running';journal.write_text(json.dumps(value))
    assert lineage.lineage(root,objects)['objects']==0
    assert all(row['path'].exists() for row in objects.values())


def test_raw_bytes_preserved_and_unknown_retained_with_stable_original_census(tmp_path,monkeypatch):
    root,objects,evidence,cold,retention,target,_journal=case(tmp_path,monkeypatch)
    dry=lineage.preserve(root,objects,evidence,cold=cold,retention=retention)
    assert dry['groups'][0]['state']=='planned' and not cold.exists()
    first=lineage.preserve(root,objects,evidence,cold=cold,retention=retention,apply=True)
    assert first['groups'][0]['objects']==1 and first['NAS_accepted'] is False
    assert not objects[target['sha256']]['path'].exists()
    unknown=next(row for sha,row in objects.items() if sha!=target['sha256'])
    assert unknown['path'].read_bytes()==b'unknown keep this'
    current,deferred=attribution.collect(root,preservation_cold=cold)
    assert not deferred and current[target['sha256']]['E_retired']
    assert {sha:row['E_signature'] for sha,row in current.items()}=={sha:row['E_signature'] for sha,row in objects.items()}
    second=lineage.preserve(root,current,lineage.lineage(root,current),cold=cold,retention=retention,apply=True)
    assert second['groups'][0]['identity_sha256']==first['groups'][0]['identity_sha256']
    assert len(list((cold/'manifests').glob('*/*.json')))==1
    proof=lineage.validate_retired(root,current[target['sha256']],cold=cold)
    assert proof['state']=='retired'
    stage=root/'source-preservation-v1'/proof['preservation_identity_sha256']
    assert json.loads((stage/'readback.json').read_text())['result']['independently_reconstructed_files']==2
    assert not list((stage/'source').rglob('*.blob'))
    # Existing staging and result-recovery callers share the same exact
    # successor, so their exclusion census cannot deadlock on removed E names.
    monkeypatch.setattr(lineage,'COLD',cold)
    assert staging.staged_names(root)==frozenset(row['relative'] for row in objects.values())


def test_missing_original_without_archive_proof_is_not_a_completed_handoff(tmp_path,monkeypatch):
    root,objects,_evidence,cold,_retention,target,_journal=case(tmp_path,monkeypatch)
    objects[target['sha256']]['path'].unlink()
    current,deferred=attribution.collect(root,preservation_cold=cold)
    assert not current and len(deferred)==1


def test_readback_failure_and_process_reference_both_preserve_E_original(tmp_path,monkeypatch):
    root,objects,evidence,cold,retention,target,_journal=case(tmp_path,monkeypatch)
    verify=p.verify_packed_snapshot
    def fail(*_a,**_kw):raise SnapshotError('readback failed')
    monkeypatch.setattr(p,'verify_packed_snapshot',fail)
    with pytest.raises(SnapshotError,match='readback failed'):
        lineage.preserve(root,objects,evidence,cold=cold,retention=retention,apply=True)
    assert objects[target['sha256']]['path'].exists()
    monkeypatch.setattr(p,'verify_packed_snapshot',verify)
    from stockagent.data_sync import materialized_cache
    monkeypatch.setattr(materialized_cache,'process_references_many',lambda *_a,**_kw:['pid/descriptor'])
    with pytest.raises(SnapshotError,match='process references'):
        lineage.preserve(root,objects,evidence,cold=cold,retention=retention,apply=True)
    assert objects[target['sha256']]['path'].exists()


def test_changed_archive_never_authorizes_missing_E_handoff(tmp_path,monkeypatch):
    root,objects,evidence,cold,retention,target,_journal=case(tmp_path,monkeypatch)
    lineage.preserve(root,objects,evidence,cold=cold,retention=retention,apply=True)
    resolved=p.resolve_latest_packed(cold,'retained-objects-local-tw-public')
    archive=cold/resolved.manifest['archive']['objects'][0]['relpath']
    archive.write_bytes(archive.read_bytes()+b'changed')
    with pytest.raises(SnapshotError,match='size mismatch|generation differs'):
        lineage.validate_retired(root,objects[target['sha256']],cold=cold)
    assert attribution.collect(root,preservation_cold=cold)[1]


def test_stale_replay_donor_only_excludes_its_staged_names_from_automatic_discovery(tmp_path, monkeypatch):
    from stockagent.data_sync.staged_zip_recipe import StagedRecoveryGenerationChanged

    root, objects, *_ = case(tmp_path, monkeypatch)

    def stale_donor(*_args):
        raise StagedRecoveryGenerationChanged('staged replay donor object generation differs')

    monkeypatch.setattr(retired, 'closed_E_handoff', stale_donor)
    with pytest.raises(StagedRecoveryGenerationChanged):
        staging.staged_names(root)
    deferred = []
    assert staging.staged_names(root, deferred=deferred) == frozenset(row['relative'] for row in objects.values())
    assert deferred == [{'plan_identity_sha256': next(root.glob('*.plan.json')).name.removesuffix('.plan.json'),
                         'reason': 'staged replay donor object generation differs'}]


def test_interruption_after_unlink_resumes_from_exact_pending_tombstone(tmp_path,monkeypatch):
    root,objects,evidence,cold,retention,target,_journal=case(tmp_path,monkeypatch)
    write=lineage.atomic_write_json
    def interrupt(path,value,**kwargs):
        if value.get('contract')==lineage.CONTRACT+'.retired' and value.get('state')=='retired':
            raise OSError('interrupted after unlink')
        return write(path,value,**kwargs)
    monkeypatch.setattr(lineage,'atomic_write_json',interrupt)
    with pytest.raises(OSError,match='interrupted after unlink'):
        lineage.preserve(root,objects,evidence,cold=cold,retention=retention,apply=True)
    assert not objects[target['sha256']]['path'].exists()
    current,deferred=attribution.collect(root,preservation_cold=cold)
    assert not deferred and current[target['sha256']]['E_retired']
    monkeypatch.setattr(lineage,'atomic_write_json',write)
    result=lineage.preserve(root,current,lineage.lineage(root,current),cold=cold,retention=retention,apply=True)
    assert result['groups'][0]['state']=='retired'
    assert lineage.validate_retired(root,current[target['sha256']],cold=cold)['state']=='retired'
    assert len(list((cold/'manifests').glob('*/*.json')))==1


def test_new_source_evidence_does_not_duplicate_previously_retired_originals(tmp_path,monkeypatch):
    root,objects,evidence,cold,retention,target,_journal=case(tmp_path,monkeypatch)
    first=lineage.preserve(root,objects,evidence,cold=cold,retention=retention,apply=True)
    current,deferred=attribution.collect(root,preservation_cold=cold);assert not deferred
    other=next(sha for sha in current if sha!=target['sha256'])
    added={**evidence['matches'][target['sha256']][0],
           'sha256':other,'bytes':current[other]['bytes'],'relative':current[other]['relative']}
    evidence['matches'][other]=[added]
    result=lineage.preserve(root,current,evidence,cold=cold,retention=retention,apply=True)
    assert len(result['groups'])==2 and sum(g['objects'] for g in result['groups'])==2
    assert result['groups'][0]['identity_sha256']==first['groups'][0]['identity_sha256']
    plans=[json.loads(path.read_text()) for path in (root/'source-preservation-v1').glob('*/plan.json')]
    assert len(plans)==2 and all(len(plan['objects'])==1 for plan in plans)
    resumed,errors=attribution.collect(root,preservation_cold=cold)
    assert not errors and all(row.get('E_retired') for row in resumed.values())


def test_archive_validation_is_shared_only_within_one_observation(tmp_path,monkeypatch):
    root,objects,evidence,cold,retention,_target,_journal=case(tmp_path,monkeypatch,both_known=True)
    lineage.preserve(root,objects,evidence,cold=cold,retention=retention,apply=True)
    resolve=p.resolve_packed_pin;calls=[]
    def counted(*args,**kwargs):
        calls.append(1);return resolve(*args,**kwargs)
    monkeypatch.setattr(p,'resolve_packed_pin',counted)
    current,deferred=attribution.collect(root,preservation_cold=cold)
    assert len(current)==2 and not deferred and len(calls)==1
    archive=p.resolve_latest_packed(cold,'retained-objects-local-tw-public').manifest['archive']['objects'][0]
    path=cold/archive['relpath'];path.write_bytes(path.read_bytes()+b'changed later')
    current,deferred=attribution.collect(root,preservation_cold=cold)
    assert not current and deferred  # The next observation never reuses the old proof.


@pytest.mark.parametrize('kind', ['zip', 'jsonl.gz'])
def test_preserved_opaque_metadata_remains_usable_without_recreating_E_original(kind, tmp_path, monkeypatch):
    if kind == 'zip':
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, 'w') as archive:
            archive.writestr('data_source/observation', b'opaque original value')
        raw = buffer.getvalue()
    else:
        raw = gzip.compress((json.dumps({'kind': 'directory', 'path': 'data_source'})+'\n').encode())
    root, objects, _evidence, cold, retention, target, _journal = case(
        tmp_path, monkeypatch, first_data=raw, first_suffix=kind)
    # Supply the same full original-manifest cursor required in production.
    stage = root.parent/'stream-source-repack-v1/local-tw-public'/('d'*64)
    stage.mkdir(parents=True)
    manifest = 'manifests/local-tw-public/original-exact-metadata.json'
    stamp = [1, 2, 0o100600, 3, 4, 5, 1]
    plan = {'versions': [{'snapshot_id': 'original-exact-metadata', 'sha256': 'e'*64,
        'relative': manifest, 'signature': stamp, 'refs': [target['relative']]}],
        'items': [{'kind': 'manifest', 'relative': manifest, 'signature': stamp},
                  {'kind': 'object', 'relative': target['relative'], 'bytes': len(raw)}]}
    digest = s._identity(plan)
    r.save_journal(stage/('history-retirement-'+digest+'.json'), {
        'contract': 'stockagent.superseded_repack_history.v1', 'state': 'completed',
        'dataset': 'local-tw-public', 'plan': plan, 'plan_sha256': digest,
        'removed': [row['relative'] for row in plan['items']], 'pending': None})
    evidence = lineage.lineage(root, objects)
    assert target['sha256'] in evidence['matches']
    lineage.preserve(root, objects, evidence, cold=cold, retention=retention, apply=True)
    current, errors = attribution.collect(root, preservation_cold=cold)
    assert not errors and current[target['sha256']]['E_retired']
    assert not objects[target['sha256']]['path'].exists()
    result = attribution.attribute(current, preservation_root=root, preservation_cold=cold)
    assert not result['inventory_errors'] and not result['archive_errors']
    if kind == 'jsonl.gz':
        assert lineage.preserved_original_bytes(root, current[target['sha256']], cold=cold) == raw
        assert result['inventories'][0]['rows'] == 1
    else:
        assert result['archive_name_census'][0]['preserved_name_census_skipped'] is True
    assert not objects[target['sha256']]['path'].exists()
