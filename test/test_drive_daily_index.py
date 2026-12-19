"""Private Drive metadata and incrementality, using native synthetic pack publications."""

from contextlib import nullcontext
from hashlib import sha256
import json
from types import SimpleNamespace

import pytest

from stockagent.data_sync import (
    dataset_migration, drive_daily_index as daily, drive_direct_packs as direct,
    drive_migration_spool as spool, local_migration_window, materialized_cache, packed_snapshots as packed,
)
from stockagent.data_sync.desync_snapshots import SnapshotError, atomic_write_json


class PrivateDrive:
    folder = 'test:private'
    pinned_root = True
    generation = 'fixture-generation'
    remote = 'test:'

    def __init__(self):
        self.cloud = {}
        self.listings = 0

    def upload_batch_member(self, path, remote, sealed, **options):
        data = path.read_bytes()
        digest = sha256(data).hexdigest()
        assert remote not in self.cloud
        assert (digest, len(data)) == (sealed['sha256'], sealed['bytes'])
        self.cloud[remote] = {'Path': remote.removeprefix(self.folder + '/'), 'Size': len(data),
                              'Hashes': {'SHA-256': digest}, 'ID': 'fixture-' + digest}
        return self.cloud[remote]['ID']

    def _run(self, *args, **kwargs):
        assert args[:2] == ('lsjson', self.remote)
        assert '--hash' in args and '--drive-skip-shortcuts' in args
        self.listings += 1
        return json.dumps(list(self.cloud.values()))


@pytest.fixture
def scenario(tmp_path, monkeypatch):
    cold, state, out, source, catalog = [tmp_path/name for name in ('cold', 'state', 'out', 'src', 'catalog')]
    source.mkdir()
    out.mkdir()
    monkeypatch.setattr(dataset_migration, '_source_workspace_write', lambda *_: nullcontext())
    monkeypatch.setattr(materialized_cache, 'process_references_many', lambda _: [])
    # The tiny ordinary pack uses the same native head and receipt format.
    monkeypatch.setattr(direct, '_new_source_layout', lambda _: True)
    datasets = {'datasets': [{'dataset': 'historical', 'publish': True},
                             {'dataset': 'private', 'publish': False}]}
    atomic_write_json(catalog, datasets)
    drive = PrivateDrive()
    history = []

    def publish(value):
        (source/'daily.csv').write_text(value)
        selected = packed.publish_packed_snapshot(cold, 'historical', source, node_id='test')
        key = selected.manifest_sha256
        direct.advance(cold, state, drive, datasets, dict, list(history),
                       scope='synthetic', staging=tmp_path/'staging', force_scan=True)
        history.append({'dataset': 'historical', 'snapshot_id': selected.manifest['snapshot_id'],
                        'manifest_sha256': key})
        return key

    def check(recheck=lambda: None):
        return daily.reconcile(cold, state, catalog, out, drive, recheck=recheck)

    return SimpleNamespace(publish=publish, check=check, drive=drive, state=state, catalog=catalog,
                           datasets=datasets, current=out/'current.json')


def test_incremental_success_and_failure_resume(scenario):
    s = scenario
    first = s.publish('first')
    a = s.check()
    assert a['verified'] == a['promoted'] == a['eligible'] == 1
    assert a['retained'] == 0 and a['new_objects'] > 0 and a['excluded_subsets'] == 2
    unchanged = s.current.stat().st_ino
    b = s.check()
    assert b['stage'] == 'caught_up' and b['promoted'] == b['new_objects'] == 0
    assert b['reused_objects'] == b['verified_objects'] and s.current.stat().st_ino == unchanged
    second = s.publish('first\nsecond')
    target = f"{s.drive.folder}/packed-versions/historical/{second}.json"
    saved = s.drive.cloud.pop(target)
    c = s.check()
    assert c['stage'] == 'waiting_evidence' and c['pending'] == 1
    assert daily.previous(s.current)['heads']['historical'] == first
    s.drive.cloud[target] = saved
    count = len(s.drive.cloud)
    d = s.check()
    assert d['verified_history'] == d['retained'] == d['promoted'] == 1
    assert d['verified_bytes'] == daily.read_queue(s.state)['unique_bytes']
    assert d['verified_objects'] == d['reused_objects'] + d['new_objects']
    assert daily.previous(s.current)['heads'] == {'historical': second}
    assert set(daily.previous(s.current)['versions']) == {first, second}
    assert s.drive.listings == 4 and len(s.drive.cloud) == count


@pytest.mark.parametrize('field,value', [('Size', -2), ('Hashes', {'SHA-256': '0' * 64}),
                                         ('ID', 'changed'), ('IsDir', True), ('duplicate', True)])
def test_unbound_carrier_rejected(scenario, field, value):
    s = scenario
    s.publish('one')
    item = next(row for row in s.drive.cloud.values() if row['Path'].startswith('packed-blocks/'))
    if field == 'duplicate':
        s.drive.cloud['duplicate'] = item
    else:
        item[field] = value
    assert s.check()['verified'] == 0 and not s.current.exists()


def test_exclusions_and_race(scenario, monkeypatch):
    s = scenario
    first = s.publish('one')
    monkeypatch.setattr(daily, 'EXCLUDED', {first})
    assert s.check()['pending'] == 1 and not s.current.exists()
    monkeypatch.setattr(daily, 'EXCLUDED', set())
    def revoke():
        s.datasets['datasets'][0]['publish'] = False
        atomic_write_json(s.catalog, s.datasets)
    with pytest.raises(SnapshotError):
        s.check(revoke)
    assert s.check()['verified'] == 0 and not s.current.exists()


def test_stale_head_and_missing_transfer(scenario, monkeypatch):
    s = scenario
    key = s.publish('one')
    proof = s.state/'completed'/(key+'.json')
    saved = proof.read_bytes()
    proof.unlink()
    assert s.check()['stage'] == 'waiting_transfer' and not s.current.exists()
    proof.write_bytes(saved)
    monkeypatch.setattr(daily, 'committed', lambda *_: '0'*64)
    assert s.check()['promoted'] == 0
    assert daily.previous(s.current)['heads'] == {}


def test_enrollment_checks_scope_root_and_mode(tmp_path, monkeypatch):
    active = tmp_path/'oauth-dedicated/active.json'
    active.parent.mkdir()
    drive = PrivateDrive()
    account = {'folder_id': 'owner', 'credential_identity': drive.generation}
    atomic_write_json(active, account)
    monkeypatch.setattr(daily, 'ROOT_SHA256', sha256(b'owner').hexdigest())
    mode = {'mode': 'incremental_only', 'request_sha256': 'request'}
    receipt = {}
    monkeypatch.setattr(local_migration_window, '_private_document', lambda _: (receipt, None))
    assert not daily.enrolled(tmp_path, drive, mode, 'request')
    receipt.update(contract=daily.CONTRACT+'.enrolled', request_sha256='request',
                   destination_sha256=daily.ROOT_SHA256, generation='checked')
    assert daily.enrolled(tmp_path, drive, mode, 'request')
    for invalid in ({'mode':'scheduled'}, {'mode':'continuous'}, {'drive_return_only':True},
                    {'request_sha256':'other'}):
        assert not daily.enrolled(tmp_path, drive, {**mode, **invalid}, 'request')
    for invalid in ({'folder_id': 'other'}, {'credential_identity': 'other'}):
        atomic_write_json(active, {**account, **invalid})
        with pytest.raises(SnapshotError):
            daily.enrolled(tmp_path, drive, mode, 'request')
    drive.pinned_root = False
    with pytest.raises(SnapshotError):
        daily.check_destination(drive, account)

def test_owner_continues_public_lane_only_after_verified_enrollment(tmp_path, monkeypatch):
    from scripts import run_drive_migration_spool as owner

    state = tmp_path/'state'
    catalog = tmp_path/'configs/data_sync/packed_datasets.json'
    atomic_write_json(catalog, {'datasets': [{'dataset': 'public', 'publish': True}]})
    atomic_write_json(catalog.with_name('backup_stream.json'), {})
    atomic_write_json(state/'cold-handoff.json', {})
    atomic_write_json(state/'oauth-dedicated/active.json',
                      {'folder_id': 'owner', 'credential_identity': PrivateDrive.generation})
    mode = {'mode': 'continuous', 'request_sha256': 'same'}
    policy = {'request_sha256': 'same', 'direct_verified_packs': True}
    monkeypatch.setattr(owner, 'ROOT', tmp_path)
    monkeypatch.setattr(owner, 'STATE', state)
    monkeypatch.setattr(owner, 'CATALOG', catalog)
    monkeypatch.setattr(owner, 'COLD', tmp_path/'cold')
    monkeypatch.setattr(owner, 'HISTORY_POLICY', state/'cold-handoff.json')
    monkeypatch.setattr(owner, 'history_policy', lambda: policy)
    monkeypatch.setattr(owner, 'cold_guard', lambda: None)
    monkeypatch.setattr(owner, 'transport', PrivateDrive)
    monkeypatch.setattr(owner.drive_oauth_cutover, 'handoff_wait', lambda _: False)
    monkeypatch.setattr(local_migration_window, 'policy', lambda: mode)
    monkeypatch.setattr(daily, 'ROOT_SHA256', sha256(b'owner').hexdigest())
    enrolled = {}
    monkeypatch.setattr(local_migration_window, '_private_document', lambda _: (enrolled, None))
    calls = []
    monkeypatch.setattr(direct, 'advance', lambda *args, **opts: calls.append(args[1]))
    base = tmp_path/'incoming'
    assert owner.direct_pack_pass(base)
    mode['mode'] = 'incremental_only'
    assert not owner.direct_pack_pass(base)
    enrolled.update(contract=daily.CONTRACT+'.enrolled', request_sha256='same',
                    destination_sha256=daily.ROOT_SHA256, generation='checked')
    assert owner.direct_pack_pass(base)
    mode['drive_return_only'] = True
    assert not owner.direct_pack_pass(base)
    mode.pop('drive_return_only')
    policy['direct_verified_packs'] = False
    assert not owner.direct_pack_pass(base)
    policy['direct_verified_packs'] = True
    mode['mode'] = 'scheduled'
    assert not owner.direct_pack_pass(base)
    assert calls == [state/'direct-packs', state/'direct-packs']


def test_private_controls_and_tamper_detection(scenario, tmp_path):
    s = scenario
    s.publish('one')
    s.check()
    assert s.current.stat().st_mode & 0o777 == 0o600
    daily.write_private(tmp_path/'private.json', {'fixed': True})
    assert (tmp_path/'private.json').stat().st_mode & 0o777 == 0o600
    data = spool.document(s.current)
    data['heads'].clear()
    atomic_write_json(s.current, data)
    with pytest.raises(SnapshotError):
        s.check()


def test_only_sealed_index_signals_and_signal_loss_never_requeues(scenario, monkeypatch):
    s = scenario
    key = s.publish('one')
    marker = s.state/'completed-version.signal'
    stamp = spool.document(marker)
    receipt = spool.document(s.state/'completed'/(key+'.json'))
    assert stamp['manifest_sha256'] == key and stamp['index_sha256'] == receipt['sha256']
    write = direct.atomic_write_json

    def signal_loss(path, document, **kwargs):
        if path == marker:
            raise OSError('missed notification')
        return write(path, document, **kwargs)

    monkeypatch.setattr(direct, 'atomic_write_json', signal_loss)
    second = s.publish('one plus two')
    assert (s.state/'completed'/(second+'.json')).is_file()
    assert spool.document(marker) == stamp
    assert s.check()['stage'] == 'caught_up'
