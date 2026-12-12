import pytest
import os
import json

from scripts.retire_stream_repacked_release import packing_evidence
from stockagent.data_sync.desync_snapshots import SnapshotError


def ordinary_completion_fixture(tmp_path, monkeypatch, *, private=False, exact_repair=False):
    from stockagent.data_sync import packed_snapshots as p, stream_repack as s
    from stockagent.data_sync import ordinary_archive, private_repack_history as history
    source, cold, stage = (tmp_path/name for name in ('source', 'cold', 'stage'))
    source.mkdir();(source/'original.txt').write_bytes(b'original unmodified source')
    monkeypatch.setattr(p, '_notify_packed_publication', lambda *_a, **_kw: None)
    old = p.publish_packed_snapshot(cold, 'fixture', source, node_id='test')
    s.repack(cold, stage, 'fixture', old.manifest_sha256, node_id='test')
    current = p.resolve_latest_packed(cold, 'fixture')
    state = tmp_path/'ordinary'
    anchor = (stage.parent/('d'*64)/'missing-anchor-repair'/current.manifest_sha256 if exact_repair
              else state/('private' if private else 'public')/'fixture'/current.manifest_sha256)
    anchor.mkdir(parents=True)
    hot, retention = tmp_path/'hot', tmp_path/'retention'
    hot.mkdir();retention.mkdir()
    _, receipt = ordinary_archive.validate_current_inventory(cold, 'fixture', anchor)
    done = history.retire(cold, anchor, receipt, public_index=None, materialized=hot,
        retention_state=retention, current_head_only=True, exact_value_coverage=exact_repair,
        apply=True, process_check=lambda _p: [])
    assert done['state'] == 'completed' and not old.manifest_path.exists()
    return cold, stage, state, old, current, source, next(anchor.glob('*history-retirement-*.json'))


@pytest.mark.parametrize('private', [False, True])
def test_completed_ordinary_retirement_reconciles_exact_source_without_more_deletion(tmp_path, monkeypatch, private):
    from scripts.retire_stream_repacked_release import completed_ordinary_retirement
    cold, stage, state, old, current, source, journal = ordinary_completion_fixture(tmp_path, monkeypatch, private=private)
    before = {str(p): p.stat().st_size for p in cold.rglob('*') if p.is_file()}
    original_journal = journal.read_bytes()
    proof = completed_ordinary_retirement(cold, stage, 'fixture', old.manifest_sha256,
                                         private=private, state_root=state)
    assert proof['completion_scope'] == 'exact_old_manifest_only' and proof['new_deletions'] is False
    assert proof['authority'] == ('private' if private else 'public')
    assert completed_ordinary_retirement(cold, stage, 'fixture', old.manifest_sha256,
        private=private, state_root=state, cached=proof) == proof
    assert before == {str(p): p.stat().st_size for p in cold.rglob('*') if p.is_file()}
    assert journal.read_bytes() == original_journal and current.manifest_path.exists()
    assert (source/'original.txt').read_bytes() == b'original unmodified source'


@pytest.mark.parametrize('defect', ['unproven', 'wrong_sha', 'wrong_dataset', 'uncommitted',
    'plan_hash', 'removed_cursor', 'signature', 'unknown_fence', 'restored_manifest', 'restored_head',
    'redirected_journal', 'cached_identity', 'changed_cached_receipt', 'cached_path', 'pending', 'oversized_sidecar'])
def test_absence_or_invalid_ordinary_proof_never_becomes_completion(tmp_path, monkeypatch, defect):
    from scripts.retire_stream_repacked_release import completed_ordinary_retirement
    from stockagent.data_sync import repack_retirement as r, stream_repack as s
    cold, stage, state, old, current, _source, path = ordinary_completion_fixture(tmp_path, monkeypatch)
    proof = completed_ordinary_retirement(cold, stage, 'fixture', old.manifest_sha256, state_root=state)
    journal = r.load_journal(path)
    if defect == 'unproven': path.unlink()
    elif defect == 'wrong_sha': journal['plan']['versions'][0]['sha256'] = 'f'*64
    elif defect == 'wrong_dataset': journal['dataset'] = 'other'
    elif defect == 'uncommitted': journal['state'] = 'removing'
    elif defect == 'plan_hash': journal['plan']['items'][0]['bytes'] += 1
    elif defect == 'removed_cursor': journal['removed'] = []
    elif defect == 'signature': journal['plan']['versions'][0]['signature'][1] += 1
    elif defect == 'unknown_fence': journal['retention_fence'] = 'future-contract'
    elif defect == 'restored_manifest': old.manifest_path.write_text('restored; must not unlink')
    elif defect == 'restored_head': old.head_path.write_text(json.dumps({'dataset': 'fixture',
        'manifest_sha256': old.manifest_sha256, 'snapshot_id': old.manifest['snapshot_id']}))
    elif defect == 'redirected_journal':
        saved = tmp_path/'outside.json';path.rename(saved);path.symlink_to(saved)
    elif defect == 'cached_identity': proof['old_manifest_sha256'] = 'f'*64
    elif defect == 'cached_path': proof['journal_name'] = '../../outside.json'
    elif defect == 'pending': journal['pending'] = ['uncommitted-name']
    elif defect == 'oversized_sidecar':
        header = json.loads(path.read_text())
        with (path.parent/header['plan_ref']).open('r+b') as f:
            f.truncate(64*1024**2+1)
    elif defect == 'changed_cached_receipt': journal['completed_at_epoch'] += 1
    if defect in {'wrong_sha', 'signature'}:
        journal['plan_sha256'] = s._identity(journal['plan'])
        path.unlink();path = path.parent/('ordinary-history-retirement-'+journal['plan_sha256']+'.json')
        journal['_plan_prepared'] = False
    if defect not in {'unproven','restored_manifest','restored_head','redirected_journal','cached_identity','cached_path','oversized_sidecar'}:
        if defect == 'removed_cursor':
            # Keep the canonical compact writer's committed count consistent
            # with this deliberately incomplete test cursor.
            journal['state'] = 'completed'
        if defect == 'plan_hash':
            path.write_text(json.dumps(journal))
        else:
            r.save_journal(path, journal)
    try:
        found = completed_ordinary_retirement(cold, stage, 'fixture', old.manifest_sha256,
            state_root=state, cached=proof if defect in {'cached_identity','cached_path','changed_cached_receipt'} else None)
    except (OSError, ValueError, SnapshotError):
        found = None
    assert found is None
    assert current.manifest_path.exists()


@pytest.mark.parametrize('defect', [None, 'untrusted_coverage', 'incomplete_cursor', 'restored_manifest'])
def test_completed_exact_repair_closes_an_old_direct_queue_item(tmp_path, monkeypatch, defect):
    from scripts.retire_stream_repacked_release import completed_ordinary_retirement

    cold, stage, state, old, current, _source, journal = ordinary_completion_fixture(
        tmp_path, monkeypatch, exact_repair=True)
    if defect == 'restored_manifest':
        old.manifest_path.write_text('restored; must not unlink')
    elif defect:
        body = json.loads(journal.read_text())
        if defect == 'incomplete_cursor':
            body['removed_count'] -= 1
        else:
            body['coverage_contract'] = 'untrusted'
        journal.write_text(json.dumps(body))
        with pytest.raises(SnapshotError):
            completed_ordinary_retirement(cold, stage, 'fixture', old.manifest_sha256, state_root=state)
        return
    proof = completed_ordinary_retirement(cold, stage, 'fixture', old.manifest_sha256, state_root=state)
    assert current.manifest_path.exists()
    if defect:
        assert proof is None and old.manifest_path.exists()
    else:
        assert proof['anchor_manifest_sha256'] == current.manifest_sha256
        assert proof['repair_source_manifest_sha256'] == 'd'*64 and proof['new_deletions'] is False
        assert completed_ordinary_retirement(cold, stage, 'fixture', old.manifest_sha256,
            state_root=state, cached=proof) == proof


def test_retirement_receipt_distinguishes_unique_content_from_all_original_occurrences():
    standard = packing_evidence({})
    assert standard['old_source_member_hashes_checked_while_packing'] is True
    alias = packing_evidence({'packed_format': 'content-alias-v3',
                              'unique_content_sha_streamed': True, 'all_original_occurrences_reread': False})
    assert alias == {'old_source_member_hashes_checked_while_packing': False,
                     'unique_content_sha_streamed': True, 'all_original_occurrences_reread': False}


def test_historical_shared_receipt_requires_complete_readback_and_no_head_switch():
    from stockagent.data_sync.historical_repack import RECEIPT_STATE
    receipt={'packed_format':'historical-shared-v1','state':RECEIPT_STATE,'moving_head_updated':False,
             'private':False,'source_mode':'D_streamed_to_E_dataset_pack',
             'shared_content':{'identity_sha256':'a'*64},'streaming_D_readback':'b'*64}
    assert packing_evidence(receipt)['shared_original_values_stream_readback']
    for key,value in [('streaming_D_readback',None),('moving_head_updated',True),('private',True)]:
        with pytest.raises(SnapshotError):
            packing_evidence({**receipt,key:value})


@pytest.mark.parametrize('receipt', [
    {'packed_format': 'content-alias-v3', 'all_original_occurrences_reread': False},
    {'packed_format': 'content-alias-v3', 'unique_content_sha_streamed': True,
     'all_original_occurrences_reread': True},
    {'packed_format': 'unknown'},
])
def test_retirement_rejects_an_unverified_or_unknown_hash_scope(receipt):
    with pytest.raises(SnapshotError):
        packing_evidence(receipt)


def test_regular_retirement_metadata_batch_keeps_open_hardlink_alias_protected(tmp_path, monkeypatch):
    from scripts.retire_stream_repacked_release import immutable_process_references
    from test_materialized_cache import _reference_process
    parent=tmp_path/'objects';parent.mkdir()
    original=parent/'fixed';original.write_bytes(b'immutable source')
    alias=tmp_path/'reader-alias';os.link(original,alias)
    _reference_process(tmp_path,monkeypatch,maps_text='',alias=alias)
    evidence=immutable_process_references([original])
    assert any(f'fd=7:{alias}' in row for row in evidence)


def test_retirement_allocation_does_not_count_E_object_retirement_as_D_reclamation():
    from scripts.retire_stream_repacked_release import allocation_totals
    items=[{'kind':'object','allocated_bytes':8192},
           {'kind':'object','allocated_bytes':16384,'placement':{'authority':'private'}},
           {'kind':'manifest','allocated_bytes':4096}]
    assert allocation_totals(items)=={'estimated_allocated_bytes_reclaimed':8192,
        'estimated_E_allocated_bytes_reclaimed':16384}
    assert allocation_totals([])=={'estimated_allocated_bytes_reclaimed':0,
        'estimated_E_allocated_bytes_reclaimed':0}
