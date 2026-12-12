from datetime import UTC, datetime, timedelta
import json
import pytest

from scripts import run_tej_large_axis_capture_wait as mod


@pytest.mark.parametrize('state', ['expired', 'live', 'claimed', 'other_priority'])
def test_restart_can_retain_only_expired_unclaimed_intent(tmp_path, state):
    task_id, priority_id = 'a' * 24, 'b' * 64
    claims = tmp_path / 'claimed'
    claims.mkdir()
    intent = tmp_path / (task_id + '.json')
    expiry = datetime.now(UTC) + timedelta(minutes=2 if state == 'live' else -2)
    intent.write_text(json.dumps({'contract': mod.INTENT, 'task_id': task_id,
        'priority_request_id': 'c' * 64 if state == 'other_priority' else priority_id,
        'created_at_utc': (expiry - timedelta(minutes=12)).isoformat(),
        'expires_at_utc': expiry.isoformat(), 'market_data_query_authorized': False,
        'provider_queries_by_registration': 0}))
    original = intent.read_bytes()
    if state == 'claimed':
        (claims / (task_id + '-' + 'd' * 32 + '.json')).write_bytes(original)
    if state == 'other_priority':
        with pytest.raises(ValueError, match='exact large-axis request'):
            mod.retain_expired_unclaimed_intent(intent, task_id, priority_id)
    else:
        retained = mod.retain_expired_unclaimed_intent(intent, task_id, priority_id)
        if state == 'expired':
            assert retained.read_bytes() == original
            assert not intent.exists()
            assert mod.retain_expired_unclaimed_intent(intent, task_id, priority_id) is None
            return
        assert retained is None
    assert intent.read_bytes() == original


@pytest.mark.parametrize('fault',[None,'same_count','claimed','wrong_request','old_clock',
                                  'future_clock','missing_scope','query_submitted'])
def test_changed_live_sample_retires_only_the_exact_unclaimed_stale_count(tmp_path,fault):
    root=tmp_path/'owner';task='a'*24;attempt=task+'-'+'b'*32
    (root/'raw').mkdir(parents=True)
    folder=root/'large_axis_capture_intents';(folder/'claimed').mkdir(parents=True)
    now=datetime.now(UTC)
    intent=dict(task_id=task,type='Option (ALL)',smart_id='TEJ Derivatives',table='Option',
        prepared_request_sha256='c'*64,expected_count=511591,created_at_utc=(now-timedelta(seconds=2)).isoformat())
    path=folder/(task+'.json');path.write_text(json.dumps(intent));old=path.read_bytes()
    armed=dict(attempt=attempt,sha256=mod.sha256_file(path))
    sample={k:intent[k] for k in ('task_id','type','smart_id','table','prepared_request_sha256')}
    sample.update(contract='large_company_axis_diagnostic_only_v1',query_attempt_id=attempt,
        available_count=511591 if fault=='same_count' else 514643,observed_at_utc=now.isoformat(),
        source_scope_proof=dict(binding_readback_verified=True,vendor_notices_absent=True),
        market_data_query_submitted=False,full_axis_admitted=False)
    if fault=='wrong_request':sample['prepared_request_sha256']='d'*64
    elif fault=='old_clock':sample['observed_at_utc']=(now-timedelta(days=1)).isoformat()
    elif fault=='future_clock':sample['observed_at_utc']=(now+timedelta(days=1)).isoformat()
    elif fault=='missing_scope':sample['source_scope_proof']={}
    elif fault=='query_submitted':sample['market_data_query_submitted']=True
    elif fault=='claimed':(folder/'claimed'/(attempt+'.json')).write_bytes(old)
    current=root/'raw'/(attempt+'.json.company-axis-sample.json');current.write_text(json.dumps(sample))
    if fault in {'same_count','claimed'}:
        assert mod.retire_unclaimed_changed_sample(root,task,armed,path) is None
        assert path.read_bytes()==old
    elif fault:
        with pytest.raises(ValueError,match='exact newer native'):
            mod.retire_unclaimed_changed_sample(root,task,armed,path)
        assert path.read_bytes()==old
    else:
        latest,retained=mod.retire_unclaimed_changed_sample(root,task,armed,path)
        assert latest==current and retained.read_bytes()==old and not path.exists()


def test_new_menu_count_keeps_the_identical_prepared_source_request(tmp_path):
    root = tmp_path / 'owner'; (root / 'raw').mkdir(parents=True)
    task = 'a' * 24
    def sample(suffix, observed, request='b' * 64, count=511591):
        path = root / 'raw' / (task + '-' + suffix * 32 + '.json.company-axis-sample.json')
        path.write_text(json.dumps({'task_id': task, 'contract': 'large_company_axis_diagnostic_only_v1',
            'type': 'Option (ALL)', 'smart_id': 'TEJ Derivatives', 'table': 'Option',
            'prepared_request_sha256': request, 'observed_at_utc': observed, 'available_count': count}))
        return path
    original = sample('1', '2026-10-28T01:00:00+00:00')
    original_bytes = original.read_bytes()
    fresh = sample('2', '2026-10-29T01:00:00+00:00', count=512000)
    sample('3', '2026-10-30T01:00:00+00:00', request='c' * 64)
    assert mod.latest_same_request_sample(root, original) == fresh
    assert original.read_bytes() == original_bytes
    sample('4', '2099-10-29T01:00:00+00:00')
    with pytest.raises(ValueError, match='clock'):
        mod.latest_same_request_sample(root, original)


def test_waiter_arms_only_exact_live_pinned_owner_and_audits(tmp_path, monkeypatch):
    root = tmp_path / 'owner'
    for directory in ('raw', 'requests', 'large_axis_capture_intents/claimed'):
        (root / directory).mkdir(parents=True)
    task = 'a' * 24
    attempt = task + '-' + 'b' * 32
    sample = root / 'raw' / (task + '-' + 'c' * 32 + '.json.company-axis-sample.json')
    sample.write_text('{}')
    (root / 'requests' / (attempt + '.json')).write_text('{}')
    old_claim = root / 'large_axis_capture_intents/claimed' / (task + '-' + 'e' * 32 + '.json')
    old_claim.write_text('retained earlier attempt')
    (root / 'worker_status.json').write_text(json.dumps({'state': 'running', 'kind': 'discover',
                                                        'task_id': task, 'bridge_attempt_id': attempt}))
    monkeypatch.setattr(mod, 'owner_alive', lambda worker: True)
    monkeypatch.setattr(mod.DesktopBridge, 'bound_script_release',
                        lambda *args: (None, mod.sha256_file(mod.REPO / 'scripts/tej_smart_wizard_bridge.ps1')))
    calls = []

    def registration(owner, old_sample, priority):
        calls.append((owner, old_sample, priority))
        intent = owner / 'large_axis_capture_intents' / (task + '.json')
        intent.write_text('{"safe":true}')
        return {'intent_sha256': mod.sha256_file(intent),
                'expires_at_utc': (datetime.now(UTC) + timedelta(minutes=1)).isoformat()}

    def wait_for_claim(_):
        intent = root / 'large_axis_capture_intents' / (task + '.json')
        if intent.exists():
            intent.rename(root / 'large_axis_capture_intents/claimed' / (attempt + '.json'))
            (root / 'raw' / (attempt + '.json.company-axis.snapshot.json')).write_text('{}')

    monkeypatch.setattr(mod, 'register', registration)
    monkeypatch.setattr(mod.time, 'sleep', wait_for_claim)
    monkeypatch.setattr(mod, 'audit', lambda *args: {'source_proof': {'count': 150001},
                                                    'training_input_admitted': False})
    output = tmp_path / 'readback.json'
    assert mod.wait(root, sample, 'd' * 64, output, 1) == 0
    assert len(calls) == 1
    assert json.loads(output.read_text())['training_input_admitted'] is False
    assert old_claim.read_text() == 'retained earlier attempt'


def test_waiter_will_not_arm_a_different_release(tmp_path, monkeypatch):
    root = tmp_path / 'owner'
    for directory in ('raw', 'requests'):
        (root / directory).mkdir(parents=True)
    task = 'a' * 24
    attempt = task + '-' + 'b' * 32
    sample = root / 'raw' / (task + '-' + 'c' * 32 + '.json.company-axis-sample.json')
    sample.write_text('{}')
    (root / 'worker_status.json').write_text(json.dumps({'state': 'running', 'kind': 'discover',
                                                        'task_id': task, 'bridge_attempt_id': attempt}))
    monkeypatch.setattr(mod, 'owner_alive', lambda worker: True)
    monkeypatch.setattr(mod.DesktopBridge, 'bound_script_release', lambda *args: (None, 'f' * 64))
    calls = []
    monkeypatch.setattr(mod, 'register', lambda *args: calls.append(args))
    monkeypatch.setattr(mod.time, 'sleep', lambda _: None)
    assert mod.wait(root, sample, 'd' * 64, tmp_path / 'out.json', 0.000001) == 75
    assert not calls


def test_large_waiter_retries_only_after_attested_unsent_failure(tmp_path, monkeypatch):
    root = tmp_path / 'owner'
    for directory in ('raw', 'requests', 'large_axis_capture_intents/claimed'):
        (root / directory).mkdir(parents=True)
    task = 'a' * 24
    first, second = task + '-' + 'b' * 32, task + '-' + 'c' * 32
    sample = root / 'raw' / (task + '-' + 'd' * 32 + '.json.company-axis-sample.json')
    sample.write_text('{}')
    native = {'task_id': task, 'action': 'plan', 'type': 'option',
              'smart_id': 'source', 'table': 'history'}
    for attempt in (first, second):
        (root / 'requests' / (attempt + '.json')).write_text(json.dumps(native))
    worker = root / 'worker_status.json'

    def set_worker(attempt):
        worker.write_text(json.dumps({'state': 'running', 'kind': 'discover',
                                      'task_id': task, 'bridge_attempt_id': attempt}))

    set_worker(first)
    monkeypatch.setattr(mod, 'owner_alive', lambda _: True)
    bridge_sha = mod.sha256_file(mod.REPO / 'scripts/tej_smart_wizard_bridge.ps1')
    monkeypatch.setattr(mod.DesktopBridge, 'bound_script_release', lambda *a: (None, bridge_sha))
    calls = []

    def register(*args):
        attempt = json.loads(worker.read_text())['bridge_attempt_id']
        calls.append(attempt)
        intent = {'contract': 'tej_large_company_axis_capture_once_v1',
                  **{k: native[k] for k in ('task_id', 'type', 'smart_id', 'table')},
                  'prepared_request_sha256': mod.sha256_file(root / 'requests' / (attempt + '.json')),
                  'bridge_script_sha256': bridge_sha, 'market_data_query_authorized': False,
                  'provider_queries_by_registration': 0,
                  'created_at_utc': '2026-10-29T00:00:00Z' if attempt == first else '2026-10-29T00:01:00Z'}
        claim = root / 'large_axis_capture_intents/claimed' / (attempt + '.json')
        claim.write_text(json.dumps(intent))
        if attempt == first:
            outcome = {**native, 'contract_version': 4, 'provider': 'tej_smart_wizard',
                       'market_data_query_submission_possible': False,
                       'error_code': 'metadata_preparation_failed_before_preview'}
            (root / 'raw' / (attempt + '.json.outcome.json')).write_text(json.dumps(outcome))
        else:
            (root / 'raw' / (attempt + '.json.company-axis.snapshot.json')).write_text('{}')
        return {'intent_sha256': mod.sha256_file(claim),
                'expires_at_utc': (datetime.now(UTC) + timedelta(minutes=1)).isoformat()}

    monkeypatch.setattr(mod, 'register', register)
    monkeypatch.setattr(mod, 'audit', lambda *a: {'source_proof': {'count': 150001},
                                                  'training_input_admitted': False})
    monkeypatch.setattr(mod.time, 'sleep', lambda _: set_worker(second))
    output = tmp_path / 'readback.json'
    assert mod.wait(root, sample, 'e' * 64, output, 0.01) == 0
    assert calls == [first, second]
    assert (root / 'large_axis_capture_intents/claimed' / (first + '.json')).is_file()
    assert json.loads(output.read_text())['training_input_admitted'] is False
