import hashlib
import json
import shutil

import pytest

from scripts import attribute_staged_manifest_sources as lookup
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync import packed_snapshots as p


def case(tmp_path, monkeypatch):
    monkeypatch.setattr(p, '_notify_packed_publication', lambda *_a, **_k: None)
    cold, transport, source, stage = (tmp_path/name for name in ('cold','transport','source','stage'))
    for path in (transport, source, stage):
        path.mkdir()
    (source/'value').write_bytes(b'raw financial values')
    fixed = p.publish_packed_snapshot(cold, 'fixture', source, node_id='test')
    item = fixed.manifest['archive']['objects'][0]
    objects = {item['sha256']:{'relative':item['relpath'],'bytes':item['bytes'],'E_signature':[1,2,3]}}
    primary = {'contract':'stockagent.staged_cold_orphan_attribution.v1','state':'metadata_attributed',
               'payloads_read':False,'complete_dataset_reconstructed':False,'deletion_authorized':False,
               'matches':[],'deferred_batches':[]}
    primary['input_identity_sha256'] = lookup.identity({'objects':sorted((sha,row['bytes'],row['E_signature']) for sha,row in objects.items()), 'deferred':[]})
    request = {'contract':lookup.LOOKUP_CONTRACT,'primary_input_identity_sha256':primary['input_identity_sha256'],
               'paired_producer_device_id':'producer','paired_receiver_device_id':'receiver','repository_id':'repository',
               'objects':[{'sha256':sha,'bytes':r['bytes'],'relative':r['relative']} for sha,r in sorted(objects.items())],
               'deletion_authorized':False}
    request['identity_sha256']=lookup.identity(request)
    (stage/'orphan-source-lookup-request-v1.json').write_text(json.dumps(request))
    relative = 'cold/'+fixed.manifest_path.relative_to(cold).as_posix()
    raw = fixed.manifest_path.read_bytes()
    env = {'contract':lookup.ENVELOPE,'files':[{'relative':relative,'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}]}
    env['identity_sha256'] = lookup.identity(env)
    batch = transport/('batch-'+env['identity_sha256']);(batch/relative).parent.mkdir(parents=True)
    (batch/relative).write_bytes(raw)
    (batch/'READY').write_text(env['identity_sha256']+'\n')
    (batch/'backup-envelope.json').write_text(json.dumps(env))
    return cold, transport, stage, objects, primary, fixed, batch, relative


def test_missing_local_manifest_can_be_attributed_to_closed_transport(tmp_path, monkeypatch):
    cold, transport, stage, objects, primary, fixed, _batch, _relative = case(tmp_path, monkeypatch)
    fixed.manifest_path.unlink()
    result = lookup.refresh(stage, objects, primary, cold=cold, transport=transport)
    assert result['additional_source_mapped_objects'] == 1
    assert result['source_unresolved_objects'] == 0
    assert result['records'][0]['sources'][0]['manifest_sha256'] == fixed.manifest_sha256
    assert result['records'][0]['sources'][0]['dataset'] == 'fixture'
    assert not result['deletion_authorized'] and not result['complete_dataset_reconstructed']
    again = lookup.refresh(stage, objects, primary, cold=cold, transport=transport)
    assert again['records'] == result['records']


def test_lookup_rolls_to_new_generation_without_overwriting_original(tmp_path, monkeypatch):
    from scripts import attribute_staged_recovery_index as recovery

    _, _, stage, objects, primary, *_ = case(tmp_path, monkeypatch)
    original = stage/'orphan-source-lookup-request-v1.json'
    original_bytes = original.read_bytes()
    first = json.loads(original_bytes)
    binding = {key: first[key] for key in ('paired_producer_device_id', 'paired_receiver_device_id', 'repository_id')}
    binding['identity_sha256'] = lookup.identity(binding)
    anchor = tmp_path/'pairing.json'
    anchor.write_text(json.dumps(binding))
    monkeypatch.setattr(recovery, 'RECEIPT', anchor)
    monkeypatch.setattr(recovery, 'RECEIPT_ID', binding['identity_sha256'])
    replacement = {**primary, 'input_identity_sha256': '2'*64}

    later = lookup.source_request(stage, objects, set(objects), replacement)
    assert later['objects'] == [] and later['identity_sha256'] != first['identity_sha256']
    assert lookup.source_request(stage, objects, set(objects), replacement) == later
    assert lookup.source_request(stage, objects, set(), primary) == first
    assert original.read_bytes() == original_bytes
    rolled, = stage.glob('orphan-source-lookup-request-v1-*.json')
    bad = {key: value for key, value in later.items() if key != 'identity_sha256'}
    bad['objects'] = first['objects']
    bad['identity_sha256'] = lookup.identity(bad)
    rolled.write_text(json.dumps(bad))
    with pytest.raises(SnapshotError, match='generation identity differs'):
        lookup.source_request(stage, objects, set(objects), replacement)


def test_changed_closed_manifest_is_not_attributed_and_arrival_is_retried(tmp_path, monkeypatch):
    cold, transport, stage, objects, primary, fixed, batch, relative = case(tmp_path, monkeypatch)
    raw = (batch/relative).read_bytes(); fixed.manifest_path.unlink(); (batch/relative).unlink()
    result = lookup.refresh(stage, objects, primary, cold=cold, transport=transport)
    assert result['source_unresolved_objects'] == 1 and result['source_files_not_local'] == 1
    (batch/relative).write_bytes(raw+b' ')
    assert lookup.refresh(stage, objects, primary, cold=cold, transport=transport)['source_unresolved_objects'] == 1
    (batch/relative).write_bytes(raw)
    assert lookup.refresh(stage, objects, primary, cold=cold, transport=transport)['source_unresolved_objects'] == 0


def test_exact_length_and_unredirected_source_required(tmp_path, monkeypatch):
    cold, transport, stage, objects, primary, fixed, batch, relative = case(tmp_path, monkeypatch)
    target = batch/relative
    raw = target.read_bytes();target.unlink();target.symlink_to(fixed.manifest_path)
    fixed.manifest_path.unlink()
    assert lookup.refresh(stage, objects, primary, cold=cold, transport=transport)['source_unresolved_objects'] == 1


def test_private_manifest_namespace_and_closed_owner_lineage_are_distinct_proofs(tmp_path,monkeypatch):
    cold,transport,stage,objects,primary,fixed,batch,relative=case(tmp_path,monkeypatch)
    private=cold/'.local-state/private-history/manifests'/fixed.manifest['dataset']/fixed.manifest_path.name
    private.parent.mkdir(parents=True);private.write_bytes(fixed.manifest_path.read_bytes())
    fixed.manifest_path.unlink();(batch/relative).unlink()
    result=lookup.refresh(stage,objects,primary,cold=cold,transport=transport)
    assert result['manifest_mapped_objects']==1 and result['source_unresolved_objects']==0
    private.unlink()
    from scripts.staged_source_lineage import CONTRACT
    sha=next(iter(objects));row=objects[sha]
    evidence={'contract':CONTRACT+'.lineage','matches':{sha:[{
        'sha256':sha,'bytes':row['bytes'],'relative':row['relative'],'dataset':'local-tw-public',
        'source_manifest_sha256':'d'*64,'original_manifest_available':False,'evidence_kind':'closed_owner_history'}]}}
    evidence['identity_sha256']=lookup.identity(evidence)
    (stage/'closed-owner-lineage-v1.json').write_text(json.dumps(evidence))
    result=lookup.refresh(stage,objects,primary,cold=cold,transport=transport)
    assert result['manifest_mapped_objects']==0 and result['lineage_mapped_objects']==1
    assert result['source_unresolved_objects']==0 and not result['complete_dataset_reconstructed']


def test_minute_peer_check_reuses_only_a_negative_local_search_with_its_original_clock(tmp_path,monkeypatch):
    cold,transport,stage,objects,primary,fixed,batch,relative=case(tmp_path,monkeypatch)
    fixed.manifest_path.unlink();(batch/relative).unlink()
    first=lookup.refresh(stage,objects,primary,cold=cold,transport=transport,local_scan_interval_seconds=600)
    parser=lookup.peer_sources;calls=[]
    def counted(*args,**kwargs):
        calls.append(1);return parser(*args,**kwargs)
    monkeypatch.setattr(lookup,'peer_sources',counted)
    second=lookup.refresh(stage,objects,primary,cold=cold,transport=transport,local_scan_interval_seconds=600)
    assert len(calls)==1 and second['local_scan_reused']
    assert second['local_full_scan_epoch']==first['local_full_scan_epoch']
    assert second['source_unresolved_objects']==1 and second['deletion_authorized'] is False
    forced=lookup.refresh(stage,objects,primary,cold=cold,transport=transport)
    assert not forced['local_scan_reused'] and forced['local_full_scan_epoch']>=second['local_full_scan_epoch']


def test_local_only_continuation_never_reads_peer_replies_and_does_not_reuse_mixed_scope(tmp_path, monkeypatch):
    cold, transport, stage, objects, primary, fixed, batch, relative = case(tmp_path, monkeypatch)
    fixed.manifest_path.unlink(); (batch/relative).unlink()
    mixed = lookup.refresh(stage, objects, primary, cold=cold, transport=transport,
                           local_scan_interval_seconds=600)
    monkeypatch.setattr(lookup, 'peer_sources', lambda *_a, **_k: pytest.fail('local-only read a peer reply'))
    local = lookup.refresh(stage, objects, primary, cold=cold, transport=transport,
                           local_scan_interval_seconds=600, local_only=True)
    assert local['lookup_scope'] == 'local_only' and not local['local_scan_reused']
    assert local['local_full_scan_epoch'] >= mixed['local_full_scan_epoch']
    assert local['source_unresolved_objects'] == 1 and local['peer_replies_validated'] == 0
    status = json.loads((stage/'orphan-source-reply-status-v1.json').read_text())
    assert status['state'] == 'deferred_local_only'
    again = lookup.refresh(stage, objects, primary, cold=cold, transport=transport,
                           local_scan_interval_seconds=600, local_only=True)
    assert again['local_scan_reused'] and again['local_full_scan_epoch'] == local['local_full_scan_epoch']


def test_peer_reply_requires_exact_query_pair_and_manifest_content(tmp_path, monkeypatch):
    import base64
    cold, transport, stage, objects, primary, fixed, batch, relative = case(tmp_path, monkeypatch)
    request=json.loads((stage/'orphan-source-lookup-request-v1.json').read_text())
    receipts=tmp_path/'receipts';receipts.mkdir()
    sha=next(iter(objects)); row=request['objects'][0]
    reply={'contract':lookup.REPLY_CONTRACT,'request_identity_sha256':request['identity_sha256'],
           **{k:request[k] for k in ('paired_producer_device_id','paired_receiver_device_id','repository_id')},
           'not_NAS_or_recovery_ACK':True,'deletion_authorized':False,
           'manifests':[{'manifest_sha256':fixed.manifest_sha256,'raw_base64':base64.b64encode(fixed.manifest_path.read_bytes()).decode(),
                         'nas_snapshot_id':'a'*64}],
           'source_records':[{**row,'state':'matched','manifest_sha256':fixed.manifest_sha256}]}
    def save(value):
        value={**value};value.pop('identity_sha256',None);value['identity_sha256']=lookup.identity(value)
        for pth in receipts.iterdir():pth.unlink()
        (receipts/('lab203-staged-object-sources-v1-'+value['identity_sha256']+'.json')).write_text(json.dumps(value))
    save(reply)
    observations=[]
    documents={}
    matches, errors=lookup.peer_sources(request,receipts=receipts,observations=observations,manifest_documents=documents)
    assert sha in matches and not errors
    assert documents[fixed.manifest_sha256]['raw_base64']==reply['manifests'][0]['raw_base64']
    assert observations[0]['matched_objects']==1 and observations[0]['unresolved_objects']==0
    bad=receipts/('lab203-staged-object-sources-v1-'+'f'*64+'.json')
    bad.write_text('[]')
    matches,errors=lookup.peer_sources(request,receipts=receipts)
    assert sha in matches and len(errors)==1  # An unrelated malformed reply cannot block the valid one.
    bad.unlink()
    # The original observer consumes a later reply without rewriting its query.
    parser=lookup.peer_sources
    monkeypatch.setattr(lookup,'peer_sources',lambda request,**kwargs:parser(request,receipts=receipts,**kwargs))
    fixed.manifest_path.unlink();(batch/relative).unlink()
    imported=lookup.refresh(stage,objects,primary,cold=cold,transport=transport)
    assert imported['peer_manifest_matched_objects']==1 and imported['source_unresolved_objects']==0
    assert imported['current_NAS_readback'] is False and imported['deletion_authorized'] is False
    monkeypatch.setattr(lookup,'peer_sources',parser)
    save({**reply,'paired_receiver_device_id':'wrong'})
    assert not lookup.peer_sources(request,receipts=receipts)[0]
    save({**reply,'source_records':[{**row,'bytes':row['bytes']+1,'state':'matched','manifest_sha256':fixed.manifest_sha256}]})
    assert not lookup.peer_sources(request,receipts=receipts)[0]
