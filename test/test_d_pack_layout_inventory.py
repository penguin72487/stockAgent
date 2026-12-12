import json
from contextlib import contextmanager
from pathlib import Path

import pytest

from stockagent.data_sync import d_pack_layout_inventory as inventory
from stockagent.data_sync import packed_snapshots as packed, stream_repack


@pytest.mark.parametrize('confirmed', [False, True])
def test_current_increment_reuses_bounded_original_layout_proof(tmp_path, monkeypatch, confirmed):
    from stockagent.data_sync import repack_generation_evidence as original
    manifest = {'archive': {'new_pack_layout': 'source-dataset-v1', 'reused_files': 12}}
    calls = []
    def prove(root, name, selected, **kwargs):
        calls.append((root, name, selected, kwargs))
        return confirmed
    monkeypatch.setattr(original, 'source_layout_confirmed', prove)
    assert not inventory._direct_layout(tmp_path, tmp_path/'E', 'fixture', manifest)
    assert calls == []  # No lineage replay for every retained historical row.
    assert inventory._direct_layout(tmp_path, tmp_path/'E', 'fixture', manifest,
                                    include_inherited=True) is confirmed
    assert calls == [(tmp_path, 'fixture', manifest, {'workspace': tmp_path/'E'})]


def test_current_layout_uses_the_canonical_bounded_proof_beyond_eight_generations(tmp_path, monkeypatch):
    from stockagent.data_sync.repack_generation_evidence import source_layout_confirmed
    import copy
    cold, source = tmp_path/'cold', tmp_path/'source'
    source.mkdir(); (source/'value').write_text('unchanged source')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    seed = packed.publish_packed_snapshot(cold, 'fixture', source, node_id='test', pack_layout='source-dataset-v1')
    manifest = seed.manifest
    for index in range(12):
        previous = manifest['snapshot_id']
        manifest = copy.deepcopy(manifest)
        manifest['snapshot_id'] = f'fixture-increment-{index}'
        manifest['archive'].update(reused_files=1, base_snapshot_id=previous)
        packed._validate_manifest(manifest)
        (cold/'manifests/fixture'/(manifest['snapshot_id']+'.json')).write_bytes(packed._canonical_json_bytes(manifest))
    assert not source_layout_confirmed(cold, 'fixture', manifest, limit=8)
    assert inventory._direct_layout(cold, tmp_path/'E', 'fixture', manifest, include_inherited=True)
    assert not inventory._direct_layout(cold, tmp_path/'E', 'fixture', manifest, include_inherited=False)


def test_current_increment_never_accepts_a_layout_declaration_without_its_base(tmp_path):
    manifest = {'archive': {'new_pack_layout': 'source-dataset-v1', 'reused_files': 12,
                           'objects': [{'sha256': 'a'*64}], 'base_snapshot_id': 'missing'},
                'source': {'selection': {}}}
    assert not inventory._direct_layout(tmp_path, tmp_path/'E', 'fixture', manifest,
                                        include_inherited=True)


def test_dataset_inventory_distinguishes_current_layout_from_retained_history_without_io():
    objects = [
        {'authority':'public','relative':'new','bytes':100,'datasets':['yahoo-market'],'current_reference':True},
        {'authority':'public','relative':'old','bytes':70,'datasets':['yahoo-market'],'current_reference':False},
        {'authority':'private','relative':'missing','bytes':20,'datasets':['local-tw-minute'],'current_reference':True}]
    observed={'manifests':[
        {'authority':'public','dataset':'yahoo-market','layout':'new','current':True},
        {'authority':'public','dataset':'yahoo-market','layout':'old','current':False},
        {'authority':'private','dataset':'local-tw-minute','layout':'old','current':True}],
        'objects':objects,'errors':[{'authority':'private','dataset':'local-taifex-public-history'}]}
    measured={'objects':[{**row,'state':state} for row,state in zip(objects,('present','placed_on_E','missing'))]}
    rows=inventory.dataset_inventory(observed,measured)
    by_name={row['dataset']:row for row in rows}
    yahoo=by_name['yahoo-market']
    assert yahoo['current_layout']=='new' and yahoo['old_versions']==1
    assert yahoo['D_reference_bytes']==100 and yahoo['E_reference_bytes']==70
    assert by_name['local-tw-minute']['current_missing_names']==1
    assert by_name['local-taifex-public-history']['current_layout']=='unobserved'
    assert by_name['local-taifex-public-history']['old_versions'] is None
    public=inventory.public_dataset_groups(rows)
    assert sum(row['datasets'] for row in public)==3
    assert sum(row['current_new_datasets'] for row in public)==1
    assert sum(row['unobserved_datasets'] for row in public)==1


def test_public_dataset_groups_hide_fixed_research_identity_and_reject_private_paths():
    row={'authority':'private','dataset':'completed-tw-forward-'+'a'*64,
         'current_layout':'new',**dict.fromkeys(inventory.DATASET_COUNTERS,0)}
    result=inventory.public_dataset_groups([row])
    assert len(result)==1 and result[0]['id']=='tw-forward-research'
    assert row['dataset'] not in json.dumps(result)
    legacy={**row,'dataset':'legacy-markets-tw_index_futures_day-e99c9e311151'}
    result=inventory.public_dataset_groups([legacy])
    assert result[0]['id']=='other-cold-dataset' and legacy['dataset'] not in json.dumps(result)
    assert inventory.public_dataset_groups([{**row,'dataset':'/private/sensitive'}])==[]


def test_original_observer_rebuilds_layout_when_classifier_changes(tmp_path,monkeypatch):
    import time
    from scripts.observe_d_backup_inventory import observe_layout
    from stockagent.data_sync import workspace_volume
    monkeypatch.setattr(workspace_volume,'check',lambda:None)
    measured=inventory.object_presence(tmp_path,[])
    calls=[]
    monkeypatch.setattr(inventory,'collect',lambda *_a,**_k:
        calls.append(True) or {'objects':[],'dataset_count':0,'errors':[],
                              'observed_at_utc':measured['observed_at_utc']})
    monkeypatch.setattr(inventory,'object_presence',lambda *_a,**_k:{**measured,'objects':[]})
    monkeypatch.setattr(inventory,'_cache_validator_identity',lambda:'a'*64)
    output=tmp_path/'layout.json'
    assert observe_layout(output,workspace=tmp_path/'workspace',now=time.time())=='completed'
    assert observe_layout(output,workspace=tmp_path/'workspace',now=time.time()+1)=='current'
    monkeypatch.setattr(inventory,'_cache_validator_identity',lambda:'b'*64)
    assert observe_layout(output,workspace=tmp_path/'workspace',now=time.time()+2)=='completed'
    assert len(calls)==2


def test_closed_publication_refreshes_census_but_history_edits_do_not(tmp_path, monkeypatch):
    import time
    from scripts.observe_d_backup_inventory import observe_layout, repack_publication_identity
    from stockagent.data_sync import workspace_volume
    workspace = tmp_path/'workspace'; workspace.mkdir()
    receipts = workspace/'migration/source-local-exact-repack/fixture'; receipts.mkdir(parents=True)
    monkeypatch.setattr(workspace_volume, 'check', lambda: None)
    measured = inventory.object_presence(tmp_path, [])
    calls = []
    monkeypatch.setattr(inventory, 'collect', lambda *_a, **_kw: calls.append(True) or
        {'objects': [], 'dataset_count': 1, 'errors': [], 'observed_at_utc': measured['observed_at_utc']})
    monkeypatch.setattr(inventory, 'object_presence', lambda *_a, **_kw: {**measured, 'objects': []})
    output = tmp_path/'layout.json'; now = time.time()
    assert observe_layout(output, workspace=workspace, now=now) == 'completed'
    first = repack_publication_identity(workspace)
    publication = receipts/('a'*64+'.json'); publication.write_text('{}')
    assert repack_publication_identity(workspace) != first
    assert observe_layout(output, workspace=workspace, now=now+60) == 'current'  # Debounce a publishing burst.
    assert observe_layout(output, workspace=workspace, now=now+301) == 'completed'
    identity = repack_publication_identity(workspace)
    publication.write_text('{"history_sweep_next_epoch":9999999999}')
    (receipts.parent/'queue-status.json').write_text('{"heartbeat":1}')
    assert repack_publication_identity(workspace) == identity
    assert observe_layout(output, workspace=workspace, now=now+302) == 'current'
    assert len(calls) == 2


def test_a_publication_during_census_does_not_validate_its_old_observation(tmp_path, monkeypatch):
    from scripts.observe_d_backup_inventory import observe_layout
    from stockagent.data_sync import workspace_volume
    workspace = tmp_path/'workspace'; workspace.mkdir()
    receipts = workspace/'migration/source-local-exact-repack/fixture'; receipts.mkdir(parents=True)
    monkeypatch.setattr(workspace_volume, 'check', lambda: None)
    measured = inventory.object_presence(tmp_path, [])
    def collect(*_args, **_kwargs):
        (receipts/('b'*64+'.json')).write_text('{}')
        return {'objects': [], 'dataset_count': 1, 'errors': [], 'observed_at_utc': measured['observed_at_utc']}
    monkeypatch.setattr(inventory, 'collect', collect)
    monkeypatch.setattr(inventory, 'object_presence', lambda *_a, **_kw: {**measured, 'objects': []})
    output = tmp_path/'layout.json'
    assert observe_layout(output, workspace=workspace) == 'completed'
    assert json.loads(output.read_text())['source_publication_identity'] is None


def test_public_layout_has_only_aggregate_counts_and_preserves_the_observed_clock(tmp_path):
    import time
    measured=inventory.object_presence(tmp_path,[])
    measured.update(dataset_count=3,incomplete_datasets=1,private_path='/private/secret')
    public=inventory.public_status(measured,now=time.time())
    assert public['incomplete_datasets']==1 and not public['stale']
    assert public['observed_at_utc']==measured['observed_at_utc']
    assert 'private' not in json.dumps(public) and not public['retirement_authorized']
    measured['groups']['old_only']['present_names']=-1
    assert inventory.public_status(measured,now=time.time()) is None


def test_original_observer_caches_layout_without_repeating_the_disk_census(tmp_path,monkeypatch):
    import time
    from scripts.observe_d_backup_inventory import observe_layout
    from stockagent.data_sync import workspace_volume
    measured=inventory.object_presence(tmp_path,[])
    monkeypatch.setattr(workspace_volume,'check',lambda:None)
    calls=[]
    def collect(*_a,**_kw):
        calls.append('metadata');return {'objects':[],'dataset_count':2,'errors':[{}],
            'observed_at_utc':measured['observed_at_utc']}
    monkeypatch.setattr(inventory,'collect',collect)
    monkeypatch.setattr(inventory,'object_presence',lambda *_a,**_kw:{**measured,'objects':[]})
    output=tmp_path/'layout.json'
    assert observe_layout(output,workspace=tmp_path/'workspace',now=time.time())=='completed'
    assert observe_layout(output,workspace=tmp_path/'workspace',now=time.time()+60)=='current'
    assert calls==['metadata']
    assert json.loads(output.read_text())['incomplete_datasets']==1
    assert observe_layout(output,workspace=tmp_path/'workspace',now=time.time()+301)=='completed'
    assert calls==['metadata','metadata']
    output.write_text('{damaged cache')
    assert observe_layout(output,workspace=tmp_path/'workspace',now=time.time()+120)=='completed'
    assert calls==['metadata','metadata','metadata']


def test_observer_never_rebinds_old_work_to_a_classifier_changed_during_collection(tmp_path, monkeypatch):
    import time
    from scripts.observe_d_backup_inventory import observe_layout
    from stockagent.data_sync import workspace_volume
    measured = inventory.object_presence(tmp_path, [])
    version, calls = ['before'], []
    monkeypatch.setattr(workspace_volume, 'check', lambda: None)
    monkeypatch.setattr(inventory, '_cache_validator_identity', lambda: version[0])
    def collect(*_a, **_kw):
        calls.append(version[0]); version[0] = 'after'
        return {'objects': [], 'dataset_count': 0, 'errors': [], 'observed_at_utc': measured['observed_at_utc']}
    monkeypatch.setattr(inventory, 'collect', collect)
    monkeypatch.setattr(inventory, 'object_presence', lambda *_a, **_kw: {**measured, 'objects': []})
    output = tmp_path/'layout.json'; now = time.time()
    assert observe_layout(output, workspace=tmp_path/'workspace', force=True, now=now) == 'completed'
    assert json.loads(output.read_text())['classifier_identity_sha256'] == 'before'
    assert observe_layout(output, workspace=tmp_path/'workspace', now=now+60) == 'completed'
    assert json.loads(output.read_text())['classifier_identity_sha256'] == 'after'
    assert observe_layout(output, workspace=tmp_path/'workspace', now=now+120) == 'current'
    assert calls == ['before', 'after']


def test_protected_layout_census_keeps_its_last_fixed_snapshot(tmp_path,monkeypatch):
    from scripts.observe_d_backup_inventory import observe_layout
    measured=inventory.object_presence(tmp_path,[])
    output=tmp_path/'layout.json';output.write_text(json.dumps(measured))
    before=output.read_bytes()
    def protected():
        raise RuntimeError('trading priority')
    with pytest.raises(RuntimeError,match='trading priority'):
        observe_layout(output,force=True,guard=protected)
    assert output.read_bytes()==before


def test_layout_comparison_leaves_global_retirement_free_and_rejects_a_racing_generation(tmp_path):
    source, cold, workspace = (tmp_path/name for name in ('source', 'cold', 'workspace'))
    source.mkdir()
    workspace.mkdir()
    (source/'value.txt').write_bytes(b'original')
    fixed = packed.publish_packed_snapshot(cold, 'fixture', source, node_id='penguin')
    def changed(root, _name, _manifest):
        with packed._try_publication_lock(root/'.local-state/locks/publish-retention-global.lock'):
            fixed.manifest_path.unlink()
        return False
    result = inventory.collect(cold, workspace, workers=1, layout_check=changed)
    assert not result['complete'] and result['manifest_count'] == 0
    assert 'namespace changed' in result['errors'][0]['reason']


def test_live_inventory_separates_old_and_new_without_payload_reads(tmp_path, monkeypatch):
    source, cold, workspace = (tmp_path/name for name in ('source', 'cold', 'workspace'))
    source.mkdir(); workspace.mkdir()
    (source/'value.txt').write_bytes(b'original values\n'*20)
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    old = packed.publish_packed_snapshot(cold, 'fixture', source, node_id='penguin')
    stream_repack.repack(cold, workspace/'build', 'fixture', old.manifest_sha256)
    new = packed.resolve_latest_packed(cold, 'fixture')
    private = cold/'.local-state/private-history'
    other = packed.publish_packed_snapshot(private, 'private-fixture', source, node_id='penguin')
    def no_payload(*_a, **_kw):
        pytest.fail('layout classification must not read an inventory or payload')
    monkeypatch.setattr(packed, '_iter_inventory', no_payload)
    monkeypatch.setattr(packed, '_open_inventory', no_payload)
    result = inventory.collect(cold, workspace, workers=2,
        layout_check=lambda _r, _n, m: m['archive'].get('new_pack_layout') == 'source-dataset-v1')
    assert result['complete'] and result['manifest_count'] == 3
    assert not result['payloads_read'] and not result['object_presence_checked']
    assert not result['retirement_authorized'] and not result['allocated_bytes_checked']
    assert result['groups']['new_only']['reference_bytes'] == sum(x['bytes'] for x in new.manifest['archive']['objects'])
    assert result['groups']['old_only']['reference_bytes'] == sum(x['bytes'] for x in old.manifest['archive']['objects']) + sum(x['bytes'] for x in other.manifest['archive']['objects'])
    rows = {(x['authority'], x['snapshot_id']): x for x in result['manifests']}
    assert rows['public', old.manifest['snapshot_id']]['current'] is False
    assert rows['public', new.manifest['snapshot_id']]['current'] is True
    assert rows['private', other.manifest['snapshot_id']]['layout'] == 'old'
    assert sum(x['reference_bytes'] for x in result['groups'].values()) == result['referenced_name_bytes']
    assert old.manifest_path.is_file() and other.manifest_path.is_file()


def test_busy_dataset_yields_an_explicit_partial_inventory(tmp_path, monkeypatch):
    source, cold, workspace = (tmp_path/name for name in ('source', 'cold', 'workspace'))
    source.mkdir(); workspace.mkdir(); (source/'value').write_text('data')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    old = packed.publish_packed_snapshot(cold, 'fixture', source, node_id='penguin')
    with packed._try_publication_lock(cold/'.local-state/locks/publish-fixture.lock'):
        result = inventory.collect(cold, workspace, layout_check=lambda *_a: False,
                                   authority_wait_seconds=30, authority_retry_passes=2)
    assert not result['complete'] and result['manifest_count'] == 0
    assert result['errors'][0]['error_type'] == 'PackedPublicationBusy'
    assert packed.resolve_latest_packed(cold, 'fixture').manifest_sha256 == old.manifest_sha256


@pytest.mark.parametrize('exhausted', [False, True])
def test_busy_dataset_retries_without_rescanning_other_datasets_or_holding_global_owner(tmp_path, monkeypatch, exhausted):
    source, cold, workspace = (tmp_path/name for name in ('source', 'cold', 'workspace'))
    source.mkdir(); workspace.mkdir(); (source/'value').write_text('data')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    for name in ('first', 'second'):
        packed.publish_packed_snapshot(cold, name, source, node_id='test')
    original, attempts, active_global = packed._try_publication_lock, [], [0]
    @contextmanager
    def lock(path, **options):
        is_global = path.name == 'publish-retention-global.lock'
        if path.name.startswith('publish-') and not is_global:
            attempts.append(path.name)
        if path.name == 'publish-first.lock' and (exhausted or attempts.count(path.name) == 1):
            raise packed.PackedPublicationBusy('temporary dataset publisher')
        if is_global:
            assert active_global[0] == 0
        with original(path, **options):
            active_global[0] += int(is_global)
            try:
                yield
            finally:
                active_global[0] -= int(is_global)
    monkeypatch.setattr(packed, '_try_publication_lock', lock)
    events = []
    result = inventory.collect(cold, workspace, workers=1, authority_retry_passes=2,
        layout_check=lambda *_a: False, progress=events.append)
    assert active_global[0] == 0 and attempts.count('publish-second.lock') == 1
    assert attempts.count('publish-first.lock') == (3 if exhausted else 2)
    assert result['complete'] is not exhausted
    assert result['manifest_count'] == (1 if exhausted else 2)
    assert len(result['errors']) == int(exhausted)
    assert [event['datasets_completed'] for event in events if not event.get('waiting_owner')] == [1, 2]


def test_encoded_footprint_counts_shared_payloads_and_inventory_once_across_authorities():
    from stockagent.data_sync.archive_footprint import EncodedFootprint, public_footprint
    def row(authority, day, current, objects):
        return {'authority': authority, 'dataset': 'source', 'current': current,
                'snapshot_id': f'source-202611{day:02d}T163000000000000Z-l0-test-abcd',
                'objects': [{'sha256': key*64, 'bytes': size} for key, size in objects],
                'inventory': {'sha256': 'c'*64, 'bytes': 10}, 'files': 2, 'logical_bytes': 200}
    ledger = EncodedFootprint()
    ledger.observe_namespace([row('private', 15, False, [('b', 50)]),
                              row('private', 16, True, [('a', 100)])])
    ledger.observe_namespace([row('public', 16, True, [('a', 100)])])
    stamp = '2026-11-18T11:00:00+00:00'
    value = ledger.summary(observed_at=stamp, incomplete=0)
    assert (value['current_encoded_bytes'], value['retained_encoded_bytes'], value['shared_reference_bytes']) == (110, 160, 120)
    assert value['first_retained_reference_by_day'] == {'2026-11-16': 60, '2026-11-17': 100}
    dto = public_footprint(value, observed_at=stamp, incomplete=0)
    assert dto['last_seven_full_days_first_reference_bytes'] == 160 and 'private' not in str(dto)
    assert public_footprint(dict(value, history_only_encoded_bytes=12), observed_at=stamp, incomplete=0) is None
    assert public_footprint(value, observed_at=stamp, incomplete=1) is None
    with pytest.raises(ValueError, match='length conflict'):
        ledger.observe_namespace([{**row('private', 14, True, [('a', 17)]), 'dataset': 'conflict'}])


def test_daily_merge_counts_each_qualified_publication_once_on_its_taipei_day(tmp_path):
    from datetime import UTC, datetime
    from scripts.report_local_storage_capacity import original_daily_merges

    op = tmp_path/'run'
    history = op/'freshness-history'/'feed'
    history.mkdir(parents=True)
    published = datetime(2026, 11, 15, 16, 30, tzinfo=UTC).timestamp()
    refresh = {'contract': 'stockagent.whole_root_refresh.v1', 'source_freshness_checked': True,
               'previous_manifest_sha256': 'a'*64, 'requested_at_epoch': published - 2}
    row = {'state': 'verified', 'new_payload_bytes': 31, 'manifest_sha256': 'b'*64,
           'snapshot_id': 'feed-20261115T163000000000000Z-l0-test-abcd',
           'freshness_completed_at_epoch': published + 4, 'freshness_refresh': refresh}
    old = {'contract': 'stockagent.whole_root_refresh_previous.v1', 'dataset': 'feed', 'previous': row}
    (history/'1.json').write_text(json.dumps(old))
    no_change = {**row, 'freshness_refresh': {**refresh, 'previous_manifest_sha256': 'b'*64}}
    (op/'progress.json').write_text(json.dumps({'datasets': {
        'feed': row, 'checked': no_change,
        'stale': {**row, 'freshness_refresh': {**refresh, 'requested_at_epoch': published + 2}},
        'partial': {**row, 'manifest_sha256': None}, 'no_base': {**row, 'freshness_refresh': {}}}}))
    assert original_daily_merges(tmp_path) == {'2026-11-16': {'observed_new_encoded_bytes': 31,
        'changed_manifests': 1, 'sources': 'checked|feed', 'distinct_sources': 2, 'unchanged_refreshes': 1}}


def test_tier_budget_preserves_physical_deficit_and_unknown_content():
    from scripts.report_local_storage_capacity import tier_budget
    volumes = {'D': {'total_bytes': 100, 'available_bytes': 6}, 'E_ext4': {'available_bytes': 11},
               'E_host': {'available_bytes': 200}}
    footprint = {'incomplete_datasets': 0, 'current_encoded_bytes': 70, 'retained_encoded_bytes': 97}
    result = tier_budget(footprint, volumes, cold_reserve=9, workspace_target=20)
    assert result['D_capacity_minus_one_copy_and_reserve_bytes'] == -6
    assert result['D_available_above_reserve_bytes'] == 0 and result['E_shortfall_to_target_bytes'] == 9
    assert result['all_source_content_minimum_bytes'] is None
    partial = tier_budget({**footprint, 'incomplete_datasets': 1}, volumes, cold_reserve=9, workspace_target=None)
    assert 'all_retained_one_copy_bytes' not in partial and partial['E_shortfall_to_target_bytes'] is None


def test_partial_census_keeps_the_dated_last_complete_budget_and_the_actual_partial_counts(tmp_path):
    from stockagent.data_sync.archive_footprint import EncodedFootprint, public_footprint
    from scripts.observe_d_backup_inventory import attach_complete_budget, write_private
    from scripts.report_local_storage_capacity import tier_budget
    model = EncodedFootprint()
    model.observe_namespace([{'authority': 'public', 'dataset': 'feed', 'current': True,
        'snapshot_id': 'feed-20261115T163000000000000Z-l0-test-abcd', 'files': 2, 'logical_bytes': 100,
        'objects': [{'sha256': 'a'*64, 'bytes': 70}], 'inventory': {'sha256': 'b'*64, 'bytes': 4}}])
    earlier, later = '2026-11-18T12:20:00+00:00', '2026-11-18T13:00:00+00:00'
    full = model.summary(observed_at=earlier, incomplete=0)
    partial = EncodedFootprint().summary(observed_at=later, incomplete=1)
    volumes = {'D': {'total_bytes': 130, 'available_bytes': 20}, 'E_ext4': {'available_bytes': 5}}
    out = tmp_path/'d_pack_layout.json'
    raw = {'layout_observed_at_utc': later, 'incomplete_datasets': 1, 'encoded_footprint': partial}
    write_private(out, raw)
    write_private(tmp_path/'last_complete_archive_footprint.json', full)
    attach_complete_budget(out, raw)
    assert json.loads(out.read_bytes())['layout_observed_at_utc'] == later
    wall = out.stat().st_mtime_ns
    attach_complete_budget(out, raw)
    assert out.stat().st_mtime_ns == wall
    dto = public_footprint(partial, observed_at=later, incomplete=1)
    assert dto['retained_encoded_bytes'] == 0 and dto['previous_complete']['retained_encoded_bytes'] == 74
    budget = tier_budget(partial, volumes, cold_reserve=12, workspace_target=8)
    assert budget['basis'] == 'previous_complete_census' and budget['archive_observed_at_utc'] == earlier
    assert budget['D_capacity_minus_one_copy_and_reserve_bytes'] == 44
    partial['previous_complete'] = {**full, 'observed_at_utc': '2026-11-19T00:00:00+00:00'}
    assert 'previous_complete' not in public_footprint(partial, observed_at=later, incomplete=1)


def test_capacity_directory_rollup_reuses_original_allocation_and_marks_partial_subtrees(tmp_path):
    from scripts.report_local_storage_capacity import directory_inventory
    common = {'contract': 'stockagent.wsl_allocated_space_census.v1', 'created_at_utc': 'fixed'}
    (tmp_path/'plan.json').write_text(json.dumps({**common, 'roots': [
        {'directory': True, 'path': '/scope/input'}, {'directory': False, 'path': '/scope/file'}],
        'expanded_directories': [{'path': '/scope'}]}))
    assert directory_inventory(tmp_path, {Path('/scope')}) == []
    (tmp_path/'result.json').write_text(json.dumps({**common, 'state': 'partial', 'observed_at_utc': 'later',
        'directory_totals': {'/scope': 100, '/scope/file': 20, '/scope/input': 80},
        'unresolved_roots': ['/scope/input/gone']}))
    row, = directory_inventory(tmp_path, {Path('/scope')})
    assert (row['directory'], row['allocated_bytes'], row['unresolved_root_below']) == ('/scope/input', 80, True)


def test_capacity_history_baseline_retries_movement_and_reappearance(tmp_path):
    from stockagent.data_sync.archive_footprint import EncodedFootprint, record_complete_census
    path = tmp_path/'counts.sqlite'
    def record(day, content, *, incomplete=0):
        f = EncodedFootprint()
        f.content = {k*64: v for k,v in content.items()}
        stamp = f'2026-11-{day:02d}T11:00:00+00:00'
        return record_complete_census(path, f, {'observed_at_utc':stamp,'incomplete_datasets':incomplete,
                                                 'retained_encoded_bytes':sum(content.values())})
    assert record(11, {'a':10}) is None
    assert record(12, {'b':12}, incomplete=1) is None
    delta = record(13, {'a':10,'b':12})
    assert delta['first_observed_bytes'] == delta['net_retained_bytes'] == 12
    assert delta == record(13, {'a':10,'b':12})
    assert record(14, {'b':12})['net_retained_bytes'] == -10
    assert record(15, {'a':10,'b':12})['first_observed_bytes'] == 0
    with pytest.raises(ValueError, match='length conflict'):
        record(16, {'a':11})
    assert record(16, {'a':10,'b':12})['net_retained_bytes'] == 0


def test_cached_footprint_uses_dated_local_evidence_and_rejects_changed_namespace(tmp_path, monkeypatch):
    import gzip, time
    from datetime import datetime
    from stockagent.data_sync.archive_footprint import EncodedFootprint
    cold, workspace, src = (tmp_path/name for name in ('cold','workspace','source'))
    src.mkdir(); workspace.mkdir(); (src/'value').write_bytes(b'raw')
    monkeypatch.setattr(packed,'_notify_packed_publication',lambda *_a,**_kw: None)
    packed.publish_packed_snapshot(cold,'first',src,node_id='test')
    cache = workspace/'verify/d-pack-layout-metadata-v1'
    measured = EncodedFootprint()
    observed = inventory.collect(cold, workspace, cache_root=cache, observe_namespace=measured.observe_namespace)
    layout = inventory.object_presence(cold, observed['objects'])
    layout.update(dataset_count=1,incomplete_datasets=0,dataset_inventory=inventory.dataset_inventory(observed,layout))
    row = inventory.cached_encoded_footprint(layout,cache,cold,now=time.time())
    assert row['current_encoded_bytes'] == sum(measured.content.values())
    assert datetime.fromisoformat(row['observed_at_utc']).timestamp() <= time.time()
    assert row['basis'] == 'individual_namespace_receipts'
    file = cache/'public-first.json.gz'
    data = json.loads(gzip.decompress(file.read_bytes()))
    data['binding']['dataset'] = 'different'
    data.pop('identity_sha256')
    data['identity_sha256'] = inventory._digest(data)
    file.write_bytes(gzip.compress(json.dumps(data).encode()))
    with pytest.raises(inventory.SnapshotError, match='different source'):
        inventory.cached_encoded_footprint(layout,cache,cold,now=time.time())


def test_public_daily_capacity_distinguishes_signed_volume_growth_and_source_bytes():
    from datetime import datetime, UTC
    from stockagent.data_sync.archive_footprint import public_daily_activity
    stamp = datetime(2026,11,18,8,tzinfo=UTC)
    values = {'mean_bytes':-5,'peak_bytes':1,'calendar_days':7,'days_with_records':6,'private_path':'hidden'}
    payload = {'contract':'stockagent.source_storage_activity.v1','as_of_day':'2026-11-18',
        'observed_at_utc':stamp.isoformat(),'metrics':{'D_net_volume_bytes':values,
        'shioaji_last_modified_file_bytes':values,'private_path':values}}
    result = public_daily_activity(payload,now=stamp.timestamp())
    assert set(result['metrics']) == {'D_net_volume_bytes'}
    assert 'hidden' not in str(result) and result['metrics']['D_net_volume_bytes']['mean_bytes'] == -5


def test_one_global_blocker_does_not_spend_a_full_wait_per_namespace(tmp_path, monkeypatch):
    cold, workspace, source = (tmp_path/name for name in ('cold','workspace','source'))
    source.mkdir(); workspace.mkdir(); (source/'value').write_text('data')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    for i in range(12):
        packed.publish_packed_snapshot(cold, f'test-{i:02d}', source, node_id='test')
    original, calls = packed._try_publication_lock, []
    @contextmanager
    def busy(path, **opts):
        if path.name == 'publish-retention-global.lock':
            calls.append(path)
            if len(calls) > 1:
                raise packed.PackedPublicationBusy('private original owner')
        with original(path, **opts):
            yield
    monkeypatch.setattr(packed, '_try_publication_lock', busy)
    with pytest.raises(packed.PackedPublicationBusy):
        inventory.collect(cold, workspace, workers=1, authority_retry_passes=2, layout_check=lambda *_:False)
    assert len(calls) == 4  # preflight then three bounded passes, independent of N


def test_remaining_work_separates_authorized_disposition_quarantine_and_missing_sources():
    fixtures = [('testing', 'old', True, True, False), ('quarantine', 'old', False, False, True),
                ('missing', 'old', True, False, False), ('working', 'old', True, False, False),
                ('new', 'new', True, False, False)]
    observed = {'objects': [], 'errors': [], 'manifests': [
        {'authority': 'public', 'dataset': name, 'layout': layout, 'current': current,
         'testing_disposition': testing, 'quarantine_history': quarantine}
        for name, layout, current, testing, quarantine in fixtures]}
    for name in ('testing', 'missing'):
        observed['objects'].append({'authority': 'public', 'relative': name, 'bytes': 100,
            'datasets': [name], 'current_reference': True})
    measured = {'objects': [{**row, 'state': 'missing'} for row in observed['objects']]}
    rows = inventory.dataset_inventory(observed, measured)
    reasons = {row['dataset']: row['remaining_reason'] for row in rows}
    assert reasons == {'testing': 'authorized_testing_record', 'quarantine': 'quarantine_history',
                       'missing': 'source_objects_missing', 'working': 'layout_pending', 'new': None}
    result = inventory.public_remaining_summary(rows)
    assert sum(row['datasets'] for row in result) == 4
    assert all(row['completion_at_utc'] is None for row in result)
    assert {row['reason'] for row in result if row['eta_state'] == 'not_applicable'} == {
        'authorized_testing_record', 'quarantine_history'}
    assert 'private/path/key' not in json.dumps(inventory.public_remaining_summary(
        [{'remaining_reason': 'private/path/key'}, {'remaining_reason': 'source_objects_missing',
                                                  'dataset': 'private/path/key'}]))


def test_transient_global_owner_does_not_restart_completed_dataset_work(tmp_path, monkeypatch):
    cold, workspace, source = (tmp_path/name for name in ('cold', 'workspace', 'source'))
    source.mkdir(); workspace.mkdir(); (source/'value').write_text('data')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    for name in ('first', 'second'):
        packed.publish_packed_snapshot(cold, name, source, node_id='test')
    original = packed._try_publication_lock
    global_calls = 0
    @contextmanager
    def temporary_owner(path, **options):
        nonlocal global_calls
        if path.name == 'publish-retention-global.lock':
            global_calls += 1
            if global_calls == 3:  # Preflight and first dataset succeeded.
                raise packed.PackedPublicationBusy('temporary publication')
        with original(path, **options):
            yield
    monkeypatch.setattr(packed, '_try_publication_lock', temporary_owner)
    monkeypatch.setattr(inventory.time, 'sleep', lambda _seconds: None)
    completed = []
    result = inventory.collect(cold, workspace, workers=1, authority_wait_seconds=1,
        layout_check=lambda *_a: False, progress=lambda value: completed.append(value['datasets_completed']))
    assert result['complete'] and result['dataset_count'] == result['manifest_count'] == 2
    assert completed == [1, 2] and global_calls == 4


@pytest.mark.parametrize('exhausted', [False, True])
def test_deferred_global_jobs_preserve_completed_rows_and_do_not_retry_source_errors(tmp_path, monkeypatch, exhausted):
    cold, workspace, source = (tmp_path/name for name in ('cold', 'workspace', 'source'))
    source.mkdir(); workspace.mkdir(); (source/'value').write_text('data')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    for name in ('first', 'second'):
        packed.publish_packed_snapshot(cold, name, source, node_id='test')
    original, global_calls, events = packed._try_publication_lock, 0, []
    @contextmanager
    def temporary_owner(path, **options):
        nonlocal global_calls
        if path.name == 'publish-retention-global.lock':
            global_calls += 1
            if global_calls >= 3 and (exhausted or global_calls == 3):
                raise packed.PackedPublicationBusy('temporary publication')
        with original(path, **options):
            yield
    monkeypatch.setattr(packed, '_try_publication_lock', temporary_owner)
    if exhausted:
        with pytest.raises(packed.PackedPublicationBusy):
            inventory.collect(cold, workspace, workers=1, authority_retry_passes=1,
                              layout_check=lambda *_a: False, progress=events.append)
        assert [x['datasets_completed'] for x in events if not x.get('waiting_owner')] == [1]
    else:
        result = inventory.collect(cold, workspace, workers=1, authority_retry_passes=1,
                                   layout_check=lambda *_a: False, progress=events.append)
        assert result['complete'] and result['manifest_count'] == 2
        assert [x['datasets_completed'] for x in events if not x.get('waiting_owner')] == [1, 2]
    assert global_calls == 4
    waiting = [event for event in events if event.get('waiting_owner')]
    assert len(waiting) == 1 and waiting[0]['datasets_completed'] in (0, 1)


def test_global_owner_wait_is_bounded_and_holds_no_partial_owner(tmp_path, monkeypatch):
    clock, waits, guarded = [0.0], [], []
    @contextmanager
    def busy(*_a, **_kw):
        raise packed.PackedPublicationBusy('still busy')
        yield
    def sleep(seconds):
        waits.append(seconds)
        clock[0] += seconds
    monkeypatch.setattr(packed, '_try_publication_lock', busy)
    monkeypatch.setattr(inventory.time, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(inventory.time, 'sleep', sleep)
    with pytest.raises(packed.PackedPublicationBusy, match='still busy'):
        with inventory._authority_read(tmp_path, wait_seconds=.5, guard=lambda: guarded.append(clock[0])):
            pytest.fail('busy owner cannot authorize a scan')
    assert waits == [.25, .25] and guarded == [0, .25, .5]


def test_bounded_preflight_does_not_enumerate_busy_namespace(tmp_path, monkeypatch):
    cold, workspace = tmp_path/'cold', tmp_path/'workspace'
    packed.initialize_packed_layout(cold, node_id='test'); workspace.mkdir()
    clock, waits = [0.0], []
    original_scandir = inventory.os.scandir
    def checked_scandir(path):
        assert Path(path) != cold/'manifests', 'a busy authority was enumerated'
        return original_scandir(path)
    def sleep(seconds):
        waits.append(seconds)
        clock[0] += seconds
    monkeypatch.setattr(inventory.time, 'monotonic', lambda: clock[0])
    monkeypatch.setattr(inventory.time, 'sleep', sleep)
    monkeypatch.setattr(inventory.os, 'scandir', checked_scandir)
    with packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock'):
        with pytest.raises(packed.PackedPublicationBusy):
            inventory.collect(cold, workspace, authority_wait_seconds=.5)
    assert waits == [.25, .25]


def test_trade_priority_interrupts_a_short_global_owner_wait(tmp_path, monkeypatch):
    calls = 0
    @contextmanager
    def busy(*_a, **_kw):
        raise packed.PackedPublicationBusy('busy')
        yield
    def guard():
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError('trading priority')
    monkeypatch.setattr(packed, '_try_publication_lock', busy)
    monkeypatch.setattr(inventory.time, 'sleep', lambda _seconds: None)
    with pytest.raises(RuntimeError, match='trading priority'):
        with inventory._authority_read(tmp_path, wait_seconds=30, guard=guard):
            pytest.fail('trading priority cannot authorize a scan')


@pytest.mark.parametrize('seconds', [-1, 61, float('nan'), float('inf'), True, '30'])
def test_global_owner_wait_rejects_unbounded_or_ambiguous_values(tmp_path, seconds):
    with pytest.raises(inventory.SnapshotError, match='authority wait must be bounded'):
        inventory.collect(tmp_path, tmp_path, authority_wait_seconds=seconds)


def test_busy_authority_cancels_queued_probes_instead_of_reporting_every_dataset_unknown(tmp_path, monkeypatch):
    cold, workspace = tmp_path/'cold', tmp_path/'workspace'
    packed.initialize_packed_layout(cold, node_id='test')
    workspace.mkdir()
    for index in range(40):
        (cold/'manifests'/f'dataset-{index:03d}').mkdir()
    original = packed._try_publication_lock
    calls = []
    def counted(path, **kwargs):
        calls.append(path)
        return original(path, **kwargs)
    original_scandir = inventory.os.scandir
    def no_busy_namespace_walk(path):
        assert Path(path) != cold/'manifests', 'a busy authority was still enumerated'
        return original_scandir(path)
    with original(cold/'.local-state/locks/publish-retention-global.lock'):
        monkeypatch.setattr(packed, '_try_publication_lock', counted)
        monkeypatch.setattr(inventory.os, 'scandir', no_busy_namespace_walk)
        with pytest.raises(packed.PackedPublicationBusy, match='publish-retention-global'):
            inventory.collect(cold, workspace, layout_check=lambda *_a: False)
    assert 0 < len(calls) <= 8  # At most the original two jobs per worker.


def test_original_observer_keeps_last_snapshot_and_clock_when_global_owner_is_busy(tmp_path, monkeypatch):
    from scripts.observe_d_backup_inventory import observe_layout
    from stockagent.data_sync import workspace_volume
    cold, workspace = tmp_path/'cold', tmp_path/'workspace'
    packed.initialize_packed_layout(cold, node_id='test'); workspace.mkdir()
    (cold/'manifests/fixture').mkdir()
    measured = inventory.object_presence(cold, [])
    output = tmp_path/'layout.json'; output.write_text(json.dumps(measured)); before = output.read_bytes()
    monkeypatch.setattr(workspace_volume, 'check', lambda: None)
    with packed._try_publication_lock(cold/'.local-state/locks/publish-retention-global.lock'):
        with pytest.raises(packed.PackedPublicationBusy):
            observe_layout(output, cold=cold, workspace=workspace, force=True, authority_wait_seconds=0)
    assert output.read_bytes() == before
    progress = json.loads(output.with_name('layout_progress.json').read_text())
    assert progress['state'] == 'waiting_owner'
    assert progress['error_type'] == 'PackedPublicationBusy'
    assert json.loads(output.read_text())['observed_at_utc'] == measured['observed_at_utc']


def test_retirement_admission_wait_occurs_before_read_owners_and_keeps_inner_trade_guard(tmp_path, monkeypatch):
    cold, workspace, source = (tmp_path/name for name in ('cold', 'workspace', 'source'))
    source.mkdir(); workspace.mkdir(); (source/'value').write_text('data')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    for name in ('first', 'second'):
        packed.publish_packed_snapshot(cold, name, source, node_id='test')
    original, active, admissions, guarded = packed._try_publication_lock, 0, 0, []
    @contextmanager
    def observed(path, **options):
        nonlocal active
        with original(path, **options):
            active += 1
            try:
                yield
            finally:
                active -= 1
    def admit():
        nonlocal admissions
        assert active == 0, 'do not wait for retirement while holding a read owner'
        admissions += 1
        if admissions == 3:
            raise packed.PackedPublicationBusy('retirement turn reserved')
    monkeypatch.setattr(packed, '_try_publication_lock', observed)
    result = inventory.collect(cold, workspace, workers=1, authority_retry_passes=1,
        layout_check=lambda *_a: False, admission_guard=admit, guard=lambda: guarded.append(active))
    assert result['complete'] and result['manifest_count'] == 2 and admissions == 4
    assert any(guarded) and 0 in guarded


def test_observer_progress_does_not_discard_admitted_work_when_retirement_reserves_a_turn(tmp_path, monkeypatch):
    from scripts.observe_d_backup_inventory import observe_layout
    from stockagent.data_sync import retirement_turn, workspace_volume
    cold, workspace = tmp_path/'cold', tmp_path/'workspace'
    packed.initialize_packed_layout(cold, node_id='test')
    turn = workspace/'migration/source-local-exact-repack'; turn.mkdir(parents=True)
    monkeypatch.setattr(workspace_volume, 'check', lambda: None)
    measured = inventory.object_presence(cold, [])
    def collect(*_a, **options):
        options['admission_guard']()
        with retirement_turn.reservation(turn):
            options['progress']({'datasets_completed': 1, 'datasets_total': 1})
        return {'objects': [], 'dataset_count': 1, 'errors': [], 'observed_at_utc': measured['observed_at_utc']}
    monkeypatch.setattr(inventory, 'collect', collect)
    output = tmp_path/'layout.json'
    assert observe_layout(output, cold=cold, workspace=workspace, force=True) == 'completed'
    assert json.loads(output.read_text())['incomplete_datasets'] == 0


def test_observer_retirement_reservation_still_blocks_new_admission_and_preserves_snapshot(tmp_path, monkeypatch):
    from scripts.observe_d_backup_inventory import observe_layout
    from stockagent.data_sync import retirement_turn, workspace_volume
    cold, workspace = tmp_path/'cold', tmp_path/'workspace'
    packed.initialize_packed_layout(cold, node_id='test')
    turn = workspace/'migration/source-local-exact-repack'; turn.mkdir(parents=True)
    monkeypatch.setattr(workspace_volume, 'check', lambda: None)
    output = tmp_path/'layout.json'
    output.write_text(json.dumps(inventory.object_presence(cold, []))); before = output.read_bytes()
    with retirement_turn.reservation(turn):
        with pytest.raises(packed.PackedPublicationBusy):
            observe_layout(output, cold=cold, workspace=workspace, force=True, authority_wait_seconds=0)
    assert output.read_bytes() == before
    assert json.loads(output.with_name('layout_progress.json').read_text())['state'] == 'waiting_owner'


def test_a_changed_head_manifest_is_not_counted_as_a_valid_dataset(tmp_path, monkeypatch):
    source, cold, workspace = (tmp_path/name for name in ('source', 'cold', 'workspace'))
    source.mkdir(); workspace.mkdir(); (source/'value').write_text('data')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    old = packed.publish_packed_snapshot(cold, 'fixture', source, node_id='penguin')
    value = json.loads(old.manifest_path.read_text())
    value['metadata'] = {**value.get('metadata', {}), 'unexpected': True}
    old.manifest_path.write_bytes(packed._canonical_json_bytes(value))
    result = inventory.collect(cold, workspace, layout_check=lambda *_a: True)
    assert not result['complete'] and result['referenced_name_bytes'] == 0
    assert result['errors'][0]['reason'] == 'layout inventory head SHA differs'


def test_presence_distinguishes_retired_names_and_counts_hardlinks_once(tmp_path):
    import os
    cold = tmp_path/'cold'
    cold.mkdir()
    old, new = cold/'old', cold/'new'
    old.write_bytes(b'data')
    os.link(old, new)
    (cold/'changed').write_bytes(b'changed length')
    rows = [{'authority': 'public', 'relative': name, 'sha256': 'a'*64,
             'bytes': 4, 'layout_group': kind} for name, kind in
            [('old', 'old_only'), ('new', 'new_only'), ('missing', 'old_only'), ('changed', 'old_only')]]
    result = inventory.object_presence(cold, rows)
    assert result['groups']['old_only'] == {'present_names': 1, 'present_name_bytes': 4,
        'missing_names': 1, 'missing_reference_bytes': 4, 'other_names': 1,
        'placed_on_E_names': 0, 'placed_on_E_name_bytes': 0}
    assert result['present_unique_inodes'] == 1
    assert result['present_allocated_bytes_hardlinks_once'] == old.stat().st_blocks*512
    assert result['shared_group_allocated_bytes'] == old.stat().st_blocks*512
    assert not result['payloads_read'] and not result['payload_SHA_verified']
    assert not result['retirement_authorized']


def test_presence_refuses_redirected_parents_and_ambiguous_inputs(tmp_path):
    cold = tmp_path/'cold'
    cold.mkdir()
    external = tmp_path/'external'
    external.mkdir()
    (external/'value').write_bytes(b'data')
    (cold/'redirected').symlink_to(external, target_is_directory=True)
    row = {'authority': 'public', 'relative': 'redirected/value', 'sha256': 'a'*64,
           'bytes': 4, 'layout_group': 'new_only'}
    assert inventory.object_presence(cold, [row])['objects'][0]['state'] == 'redirected'
    with pytest.raises(Exception, match='duplicate'):
        inventory.object_presence(cold, [row, row])
    with pytest.raises(Exception, match='relative|unsafe|path'):
        inventory.object_presence(cold, [{**row, 'relative': '../external/value'}])


def test_enrolled_E_object_is_neither_D_usage_nor_missing_data(tmp_path, monkeypatch):
    cold, workspace = tmp_path/'cold', tmp_path/'E'
    cold.mkdir(); workspace.mkdir()
    (cold/'objects').mkdir()
    archived = workspace/'preserved'
    archived.write_bytes(b'data')
    monkeypatch.setattr(packed, '_read_object_path', lambda *_a, **_kw: archived)
    row = {'authority': 'public', 'relative': 'objects/moved', 'sha256': 'a'*64,
           'bytes': 4, 'layout_group': 'new_only'}
    result = inventory.object_presence(cold, [row])
    assert result['objects'][0]['state'] == 'placed_on_E'
    assert result['groups']['new_only']['missing_names'] == 0
    assert result['groups']['new_only']['present_names'] == 0
    assert result['groups']['new_only']['placed_on_E_name_bytes'] == 4
    assert result['present_allocated_bytes_hardlinks_once'] == 0
    assert result['placed_E_allocated_bytes_hardlinks_once'] == archived.stat().st_blocks*512


def test_census_reuses_per_dataset_metadata_after_an_interrupted_attempt(tmp_path,monkeypatch):
    source,cold,workspace=(tmp_path/name for name in ('source','cold','workspace'))
    source.mkdir();workspace.mkdir();(source/'value').write_text('raw source')
    monkeypatch.setattr(packed,'_notify_packed_publication',lambda *_a,**_kw:None)
    for name in ['one','two']:
        packed.publish_packed_snapshot(cold,name,source,node_id='test')
    cache=workspace/'verify/layout-cache'
    def interrupted(_row):
        raise RuntimeError('bounded interruption')
    with pytest.raises(RuntimeError,match='bounded interruption'):
        inventory.collect(cold,workspace,cache_root=cache,progress=interrupted,workers=1)
    assert list(cache.glob('*.json.gz'))
    result=inventory.collect(cold,workspace,cache_root=cache,workers=1)
    assert result['complete'] and result['dataset_count']==2 and result['metadata_cache_hits']>=1
    monkeypatch.setattr(inventory,'_read',lambda *_a:pytest.fail('unchanged D metadata parsed again'))
    cached=inventory.collect(cold,workspace,cache_root=cache,workers=1)
    assert cached['metadata_cache_hits']==2 and cached['groups']==result['groups']


def test_scheduler_edits_keep_layout_cache_but_proof_edits_invalidate_it(tmp_path, monkeypatch):
    from scripts import run_source_local_repack_queue as queue
    from stockagent.data_sync import repack_generation_evidence as evidence
    source, cold, workspace = (tmp_path/name for name in ('source', 'cold', 'workspace'))
    source.mkdir(); workspace.mkdir(); (source/'value').write_text('raw source')
    monkeypatch.setattr(packed, '_notify_packed_publication', lambda *_a, **_kw: None)
    packed.publish_packed_snapshot(cold, 'one', source, node_id='test')
    scheduler, proof = tmp_path/'queue.py', tmp_path/'proof.py'
    scheduler.write_text('original scheduling policy')
    proof.write_bytes(Path(evidence.__file__).read_bytes())
    monkeypatch.setattr(queue, '__file__', str(scheduler))
    monkeypatch.setattr(evidence, '__file__', str(proof))
    cache = workspace/'verify/layout-cache'
    initial = inventory.collect(cold, workspace, cache_root=cache)
    assert initial['metadata_cache_hits'] == 0
    assert inventory.collect(cold, workspace, cache_root=cache)['metadata_cache_hits'] == 1
    scheduler.write_text('changed retry, fairness and provider policy')
    same = inventory.collect(cold, workspace, cache_root=cache)
    assert same['metadata_cache_hits'] == 1 and same['groups'] == initial['groups']
    proof.write_text(proof.read_text()+'\n# changed immutable layout proof\n')
    changed = inventory.collect(cold, workspace, cache_root=cache)
    assert changed['metadata_cache_hits'] == 0 and changed['groups'] == initial['groups']


@pytest.mark.parametrize('change',['manifest','head','validator','cache_damage'])
def test_metadata_census_cache_rechecks_source_and_code_generations(tmp_path,monkeypatch,change):
    import os
    source,cold,workspace=(tmp_path/name for name in ('source','cold','workspace'))
    source.mkdir();workspace.mkdir();(source/'value').write_text('raw source')
    monkeypatch.setattr(packed,'_notify_packed_publication',lambda *_a,**_kw:None)
    release=packed.publish_packed_snapshot(cold,'one',source,node_id='test')
    cache=workspace/'verify/layout-cache'
    assert inventory.collect(cold,workspace,cache_root=cache)['metadata_cache_hits']==0
    assert inventory.collect(cold,workspace,cache_root=cache)['metadata_cache_hits']==1
    if change in {'manifest','head'}:
        path=release.manifest_path if change=='manifest' else next((cold/'heads/one').glob('*.json'))
        stat=path.stat();os.utime(path,ns=(stat.st_atime_ns,stat.st_mtime_ns+1))
    elif change=='validator':
        monkeypatch.setattr(inventory,'_cache_validator_identity',lambda:'f'*64)
    else:
        next(cache.glob('*.json.gz')).write_bytes(b'corrupt disposable metadata cache')
    refreshed=inventory.collect(cold,workspace,cache_root=cache)
    assert refreshed['metadata_cache_hits']==0 and refreshed['complete']


def test_bounded_metadata_pool_does_not_submit_the_entire_backlog():
    from contextlib import closing
    submitted=[]
    def jobs():
        for number in range(1000):
            submitted.append(number)
            yield number
    with closing(inventory._bounded_map(lambda number:number,jobs(),workers=2,prefix='fixture')) as rows:
        assert next(rows)==0
    assert len(submitted)==4


def test_one_slow_dataset_does_not_idle_the_other_metadata_workers():
    from contextlib import closing
    from threading import Event
    release=Event()
    def observe(number):
        if number==0:
            assert release.wait(2), 'ordered wait blocked unrelated datasets'
        return number
    with closing(inventory._bounded_map(observe,range(10),workers=2,prefix='fixture',ordered=False)) as rows:
        try:
            assert next(rows)!=0
        finally:
            release.set()


def test_presence_worker_checks_priority_before_metadata_io(tmp_path):
    def protected():
        raise RuntimeError('priority stopped')
    row={'authority':'public','relative':'never-read','sha256':'a'*64,'bytes':1,'layout_group':'old_only'}
    with pytest.raises(RuntimeError,match='priority stopped'):
        inventory.object_presence(tmp_path,[row],guard=protected)


def test_layout_phase_progress_does_not_renew_the_completed_inventory_or_leak_paths():
    import time
    from datetime import datetime,timezone
    now=time.time()
    value={'contract':inventory.CONTRACT+'.progress','state':'waiting_priority','phase':'presence',
        'observed_at_utc':datetime.fromtimestamp(now,timezone.utc).isoformat(),
        'work_not_before_utc':datetime.fromtimestamp(now+3600,timezone.utc).isoformat(),
        'completed_items':10,'total_items':100,'private_path':'/private/source'}
    public=inventory.public_progress(value,now=now)
    assert public['state']=='waiting_priority' and public['completed_items']==10
    assert public['completion_at_utc'] is None and not public['retirement_authorized']
    assert 'private' not in json.dumps(public)
    assert inventory.public_progress(value,now=now+3601)['state']=='waiting_retry'
    value['state']='presence'
    assert inventory.public_progress(value,now=now+181)['state']=='stale'
