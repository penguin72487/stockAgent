"""A missing old anchor cannot discard unique values or bypass live pins."""
import copy
import json

import pytest

from stockagent.data_sync import packed_snapshots as p, private_handoff_retirement as direct
from stockagent.data_sync import private_repack_history as history, stream_repack as s
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.ordinary_archive import validate_current_inventory
from test_stream_repack import _fixture


def scenario(tmp_path, monkeypatch, *, retire_original=True):
    source, cold, _, first = _fixture(tmp_path, monkeypatch)
    (source/'alpha/a.txt').write_bytes(b'new current raw value')
    original = p.publish_packed_snapshot(cold, 'fixture', source, node_id='test')
    stage = tmp_path/'workspace/migration/stream-source-repack-v1/fixture'/original.manifest_sha256
    monkeypatch.setattr(s, 'PRIVATE_REPACK_ROOT', cold)
    monkeypatch.setattr(s, 'PRIVATE_REPACK_DATASETS', frozenset({'fixture'}))
    monkeypatch.setattr(p, '_check_native_pack_read_authority', lambda *_a: None)
    result = s.repack(cold, stage, 'fixture', original.manifest_sha256, node_id='test')
    receipt = {'contract': 'stockagent.source_local_exact_repack.v1', 'private': True,
        'state': 'new_D_head_committed_from_exact_E_source', 'dataset': 'fixture',
        'source_mode': 'D_streamed_to_E_dataset_pack', 'old_manifest_sha256': original.manifest_sha256,
        'new_manifest_sha256': result['new_manifest_sha256'], 'new_snapshot_id': result['snapshot_id']}
    index = tmp_path/'public-index.json'
    body = {'manifests': {}}
    body['identity_sha256'] = s._identity(body)
    index.write_text(json.dumps(body))
    hot, retention = tmp_path/'hot', tmp_path/'retention'
    hot.mkdir()
    retention.mkdir()
    options = {'public_index': index, 'materialized': hot, 'retention_state': retention,
               'process_check': lambda _paths: []}
    if retire_original:
        direct.retire(cold, stage, receipt, apply=True, **options)
    receipt['old_release_removed'] = retire_original
    anchor = p.resolve_latest_packed(cold, 'fixture')
    duplicate = copy.deepcopy(anchor.manifest)
    duplicate['snapshot_id'] = 'fixture-duplicate-values'
    duplicate_path = cold/'manifests/fixture/fixture-duplicate-values.json'
    p.write_immutable_json(duplicate_path, duplicate)
    (source/'extra.txt').write_bytes(b'new unique current observation')
    current = p.publish_packed_snapshot(cold, 'fixture', source, node_id='test')
    anchor.manifest_path.unlink()  # Simulated historical absence, never a recovery witness.
    return source, cold, stage, first, current, duplicate_path, receipt, options


@pytest.mark.parametrize('closed_temporary_view', [False, True])
def test_pending_original_needs_its_own_committed_exact_retirement(tmp_path, monkeypatch, closed_temporary_view):
    from stockagent.data_sync import temporary_e_authority as temporary

    _, cold, stage, _first, _current, _duplicate, receipt, options = scenario(
        tmp_path, monkeypatch, retire_original=False)
    original_id = s._prepared_metadata(stage, 'fixture', receipt['old_manifest_sha256'])['old_snapshot_id']
    original = cold/'manifests/fixture'/(original_id+'.json')
    if closed_temporary_view:
        path = stage/temporary.RETIREMENT_RECEIPT
        proof = {'contract':temporary.CONTRACT+'.retirement','state':'retired','local_only':True,
                 **{key:receipt[key] for key in ('dataset','old_manifest_sha256','new_manifest_sha256')}}
        path.write_text(json.dumps({**proof,'new_manifest_sha256':'a'*64}))
        with pytest.raises(SnapshotError,match='temporary E authority retirement receipt differs'):
            history.repair_missing_anchor(cold, stage, receipt, pending_original=True, apply=True, **options)
        assert original.exists()
        path.write_text(json.dumps(proof))
    done = history.repair_missing_anchor(cold, stage, receipt, pending_original=True, apply=True, **options)
    assert not original.exists() and receipt['old_release_removed'] is False
    assert done['missing_anchor_repair']['original_release_removed'] is True
    # The committed exact cursor, rather than absence or the caller's mutable
    # receipt, makes an interruption before receipt publication recoverable.
    again = history.repair_missing_anchor(cold, stage, receipt, pending_original=True, apply=True, **options)
    assert again['missing_anchor_repair']['original_release_removed'] is True


@pytest.mark.parametrize('blocker', ['unique', 'pin', 'missing_without_proof'])
def test_pending_original_is_never_falsely_marked_removed(tmp_path, monkeypatch, blocker):
    source, cold, stage, _first, _current, _duplicate, receipt, options = scenario(
        tmp_path, monkeypatch, retire_original=False)
    original_id = s._prepared_metadata(stage, 'fixture', receipt['old_manifest_sha256'])['old_snapshot_id']
    original = cold/'manifests/fixture'/(original_id+'.json')
    if blocker == 'missing_without_proof':
        original.unlink()
        with pytest.raises(SnapshotError, match='no exact completed retirement'):
            history.repair_missing_anchor(cold, stage, receipt, pending_original=True, apply=True, **options)
        return
    if blocker == 'unique':
        (source/'alpha/a.txt').write_bytes(b'newer value differs from original')
        p.publish_packed_snapshot(cold, 'fixture', source, node_id='test')
    else:
        p.write_packed_pin(options['materialized']/'original.pin.json',
                           p.resolve_packed_snapshot_id(cold, 'fixture', original_id))
    result = history.repair_missing_anchor(cold, stage, receipt, pending_original=True, apply=True, **options)
    assert original.exists() and result['missing_anchor_repair']['original_release_removed'] is False


def test_missing_anchor_repair_removes_only_exact_duplicates_and_preserves_raw_history(tmp_path, monkeypatch):
    _, cold, stage, first, current, duplicate, receipt, options = scenario(tmp_path, monkeypatch)
    original = copy.deepcopy(receipt)
    dry = history.repair_missing_anchor(cold, stage, receipt, **options)
    assert dry['state'] == 'planned' and dry['contract'] == history.EXACT_CONTRACT
    assert duplicate.exists() and first.manifest_path.exists()
    done = history.repair_missing_anchor(cold, stage, receipt, apply=True, **options)
    assert done['state'] == 'completed' and done['versions_removed'] == 1
    assert not duplicate.exists() and first.manifest_path.exists()
    assert done['missing_anchor_repair']['original_anchor_recovered'] is False
    assert p.resolve_latest_packed(cold, 'fixture').manifest_sha256 == current.manifest_sha256
    restored = p.fetch_packed_snapshot(cold, tmp_path/'old-restored', first)
    assert (restored/'alpha/a.txt').read_bytes() == b'first value'
    assert receipt == original
    again = history.repair_missing_anchor(cold, stage, receipt, apply=True, **options)
    assert again['state'] == 'retained_unique_history'
    assert again['coverage_protected_versions'] == 1


def test_exact_coverage_does_not_reuse_an_ordinary_path_only_comparison(tmp_path, monkeypatch):
    _, cold, stage, first, _, _, receipt, options = scenario(tmp_path, monkeypatch)
    exact_stage = stage/'independent-current-check'
    exact_stage.mkdir()
    selected, validated = validate_current_inventory(cold, 'fixture', exact_stage)
    # Cache the default policy first without deleting anything. Exact value
    # coverage must select a different binding and protect the changed row.
    history.retire(cold, exact_stage, validated, current_head_only=True, **options)
    result = history.retire(cold, exact_stage, validated, current_head_only=True,
                           exact_value_coverage=True, apply=True, **options)
    assert first.manifest_path.exists() and result['coverage_protected_versions'] == 1
    assert result['contract'] == history.EXACT_CONTRACT


@pytest.mark.parametrize('blocker', ['pin', 'process', 'unfinished', 'restored_anchor', 'unbound_install'])
def test_repair_preserves_originals_when_a_required_gate_is_not_met(tmp_path, monkeypatch, blocker):
    _, cold, stage, first, current, duplicate, receipt, options = scenario(tmp_path, monkeypatch)
    if blocker == 'pin':
        fixed = p.resolve_packed_snapshot_id(cold, 'fixture', 'fixture-duplicate-values')
        p.write_packed_pin(options['materialized']/'study.pin.json', fixed)
        done = history.repair_missing_anchor(cold, stage, receipt, apply=True, **options)
        assert done['state'] == 'retained_unique_history' and duplicate.exists()
        return
    if blocker == 'process':
        options['process_check'] = lambda _paths: ['active reader']
    elif blocker == 'unfinished':
        original = stage/'private-D-retirement.json'
        value = direct.r.load_journal(original)
        value['state'] = 'removing'
        direct.r.save_journal(original, value)
    elif blocker == 'restored_anchor':
        returned = copy.deepcopy(current.manifest)
        returned['snapshot_id'] = receipt['new_snapshot_id']
        p.write_immutable_json(cold/'manifests/fixture'/(receipt['new_snapshot_id']+'.json'), returned)
    else:
        value = json.loads((stage/'install.json').read_bytes())
        value['prepared_sha256'] = '0'*64
        (stage/'install.json').write_text(json.dumps(value))
    with pytest.raises(SnapshotError):
        history.repair_missing_anchor(cold, stage, receipt, apply=True, **options)
    assert duplicate.exists() and first.manifest_path.exists()


@pytest.mark.parametrize('change', ['bytes', 'mode', 'missing', 'empty_directory'])
def test_exact_historical_values_and_portable_metadata_survive(change, tmp_path, monkeypatch):
    source = tmp_path/'source'
    source.mkdir()
    (source/'value').write_bytes(b'negative and sparse raw observations')
    (source/'empty').mkdir()
    cold, stage, hot, state = (tmp_path/name for name in ('cold', 'control', 'hot', 'retention'))
    stage.mkdir(); hot.mkdir(); state.mkdir()
    monkeypatch.setattr(p, '_notify_packed_publication', lambda *_a, **_k: None)
    old = p.publish_packed_snapshot(cold, 'fixture', source, node_id='test')
    if change == 'bytes':
        (source/'value').write_bytes(b'different and revised raw observations')
    elif change == 'mode':
        (source/'value').chmod(0o400)
    elif change == 'missing':
        (source/'value').unlink()
    else:
        (source/'empty').rmdir()
    p.publish_packed_snapshot(cold, 'fixture', source, node_id='test')
    _, receipt = validate_current_inventory(cold, 'fixture', stage)
    result = history.retire(cold, stage, receipt, public_index=None, materialized=hot,
        retention_state=state, current_head_only=True, exact_value_coverage=True, apply=True,
        process_check=lambda _paths: [])
    assert result['state'] == 'retained_unique_history' and old.manifest_path.exists()
