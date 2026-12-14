import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from scripts import snapshot_finmind_quota as sampler


@pytest.mark.parametrize('reason,inflight,age,state,issues', [
    ('capacity_sample_expired', True, 1, 'waiting', []),
    ('capacity_sample_expired', True, 1200, 'needs_attention', ['owner_evidence_stale']),
    ('physical_backing_reserve', True, 1, 'needs_attention', ['disk_guard']),
    ('capacity_probe_failed', False, 1, 'needs_attention', ['disk_guard']),
])
def test_health_distinguishes_capacity_sampling_from_reserve(tmp_path, reason, inflight, age, state, issues):
    from scripts.check_finmind_health import inspect

    now = datetime(2026, 12, 7, tzinfo=UTC)
    owner = tmp_path / 'sponsor'
    owner.mkdir()
    (owner / 'status.json').write_text(json.dumps({
        'state': 'disk_guard', 'observed_at_utc': (now - timedelta(seconds=age)).isoformat(),
        'capacity_admission': {'reason': reason, 'probe_inflight': inflight},
    }))
    units = {'sponsor.service': {'LoadState': 'loaded', 'ActiveState': 'active'}}
    report = inspect(tmp_path, audit_path=tmp_path / 'audit.json', now=now, units=units)
    health = report['services']['sponsor.service']
    assert health['state'] == state
    assert health['reasons'] == issues
    assert health['evidence']['capacity_reason'] == reason


@pytest.mark.parametrize('message,code', [
    ('priority_override_query_grain_unverified', 'priority_override_query_grain_unverified'),
    ('private-test-token https://private.example/raw', 'eta_snapshot_failed'),
])
def test_estimator_failure_has_separate_sanitized_health_and_keeps_old_evidence(tmp_path, monkeypatch, capsys,
                                                                            message, code):
    previous = b'{"previous":"evidence"}'
    (tmp_path / 'eta_status.json').write_bytes(previous)

    def fail(_root):
        raise ValueError(message)

    monkeypatch.setattr(sampler, 'snapshot_finmind_estimate', fail)
    assert sampler.sample_local_eta(tmp_path) is None
    health = json.loads((tmp_path / 'eta_refresh_status.json').read_text())
    assert health['state'] == 'failed'
    assert health['error_code'] == code
    assert health['exception_type'] == 'ValueError'
    assert health['elapsed_seconds'] >= 0
    assert 'private-test-token' not in json.dumps(health) + capsys.readouterr().out
    assert (tmp_path / 'eta_status.json').read_bytes() == previous


def test_success_replaces_failure_health_and_bootstraps_without_existing_estimate(tmp_path, monkeypatch):
    (tmp_path / 'eta_refresh_status.json').write_text('{"state":"failed"}')
    estimate = {'state': 'conditional', 'observed_at_utc': '2026-10-01T08:00:00+00:00'}
    monkeypatch.setattr(sampler, 'snapshot_finmind_estimate', lambda _root: estimate)
    assert sampler.sample_local_eta(tmp_path) == estimate
    health = json.loads((tmp_path / 'eta_refresh_status.json').read_text())
    assert health['state'] == 'ok' and health['error_code'] is None
    assert health['estimate_observed_at_utc'] == estimate['observed_at_utc']


def test_normal_sampler_still_refreshes_eta_if_previous_file_missing(monkeypatch, tmp_path):
    calls = []
    monkeypatch.setattr(sampler, '__file__', str(tmp_path / 'scripts' / 'snapshot_finmind_quota.py'))
    monkeypatch.setattr(sampler, 'load_env_file', lambda *_a, **_kw: None)
    monkeypatch.setattr(sampler, 'verified_account', lambda *_a, **_kw: {
        'tier': 'Sponsor', 'provider_used_in_hour': 100, 'official_requests_per_hour': 6000})
    monkeypatch.setattr(sampler, 'sample_local_eta', lambda root: calls.append(root) or {'state': 'current'})
    monkeypatch.setattr('scripts.check_finmind_health.sample', lambda *_a, **_kw: {})
    monkeypatch.setenv('FINMIND_TOKEN', 'private-test-token')
    monkeypatch.setattr('sys.argv', ['snapshot_finmind_quota'])
    assert sampler.main() == 0
    assert calls == [tmp_path / 'data_finmind']


def test_dispatch_failure_does_not_suppress_eta_and_next_quota_sample_recovers(tmp_path, monkeypatch):
    account = {'tier': 'Free', 'official_requests_per_hour': 600, 'provider_used_in_hour': 10}
    monkeypatch.setattr(sampler, 'verified_account', lambda *_a, **_kw: account)
    monkeypatch.setattr('scripts.check_finmind_health.sample', lambda *_a, **_kw: {})
    calls = []
    def fail(*_args):
        raise RuntimeError('private exception')
    monkeypatch.setattr(sampler, 'sample_local_dispatch', fail)
    monkeypatch.setattr(sampler, 'sample_local_eta', lambda root: calls.append(root) or {'state': 'current'})
    assert sampler.sample_cycle(tmp_path, token='test', audit_path=tmp_path / 'unused') == 1
    assert calls == [tmp_path]
    status = tmp_path / 'quota_refresh_status.json'
    assert json.loads(status.read_bytes())['failures'] == ['dispatch_sample_failed']
    assert 'private exception' not in status.read_text()
    monkeypatch.setattr(sampler, 'sample_local_dispatch', lambda *_a: {})
    assert sampler.sample_cycle(tmp_path, token='test', audit_path=tmp_path / 'unused') == 0
    assert json.loads(status.read_bytes())['state'] == 'ok'


def test_slow_inventory_has_its_own_clock_while_quota_ticks_each_minute(tmp_path):
    now = datetime(2026, 12, 2, tzinfo=UTC)
    (tmp_path / 'eta_status.json').write_text('{}')
    status = tmp_path / 'eta_refresh_status.json'
    status.write_text(json.dumps({'state': 'ok', 'attempt_started_at_utc': now.isoformat()}))
    assert not sampler._eta_due(tmp_path, now + timedelta(seconds=60))
    assert sampler._eta_due(tmp_path, now + timedelta(seconds=120))
    status.write_text(json.dumps({'state': 'failed', 'attempt_started_at_utc': now.isoformat()}))
    assert sampler._eta_due(tmp_path, now + timedelta(seconds=60))


@pytest.mark.parametrize('failure,expected', [(TimeoutError, 2), (sampler.requests.ConnectionError, 2),
    (sampler.requests.exceptions.SSLError, 1), (sampler.requests.HTTPError, 1), (RuntimeError, 1)])
def test_quota_sample_retries_only_transient_failures_without_an_extra_dispatch(tmp_path, monkeypatch, failure, expected):
    calls, dispatch = [], []
    def probe(*_, **kwargs):
        calls.append(kwargs['lock_timeout'])
        if len(calls) == 1:
            raise failure('private')
        return {'tier': 'SponsorPro', 'provider_used_in_hour': 12, 'official_requests_per_hour': 20000}
    monkeypatch.setattr(sampler, 'verified_account', probe)
    monkeypatch.setattr(sampler.time, 'sleep', lambda _: None)
    monkeypatch.setattr(sampler, 'sample_local_dispatch', lambda *args: dispatch.append(True))
    monkeypatch.setattr('scripts.check_finmind_health.sample', lambda *_a, **_kw: {})
    assert sampler.sample_cycle(tmp_path, token='fixture', audit_path=tmp_path/'audit', include_eta=False) == 2-expected
    assert calls == [10, 4][:expected] and len(dispatch) == expected-1
    assert 'private' not in (tmp_path/'quota_refresh_status.json').read_text()


def test_scheduled_quota_and_eta_do_not_duplicate_work_or_provider_calls(tmp_path, monkeypatch):
    monkeypatch.setattr(sampler, '__file__', str(tmp_path / 'scripts' / 'snapshot_finmind_quota.py'))
    root = tmp_path / 'data_finmind'
    root.mkdir()
    calls = []
    monkeypatch.setattr(sampler, 'load_env_file', lambda *_a, **_kw: calls.append('env'))
    monkeypatch.setattr(sampler, 'verified_account', lambda *_a, **_kw: calls.append('account') or {
        'tier': 'Sponsor', 'provider_used_in_hour': 30, 'official_requests_per_hour': 6000})
    monkeypatch.setattr(sampler, 'sample_local_dispatch', lambda *_: calls.append('dispatch'))
    monkeypatch.setattr('scripts.check_finmind_health.sample', lambda *_a, **_kw: calls.append('health'))
    monkeypatch.setattr(sampler, 'sample_local_eta', lambda *_: calls.append('eta'))
    monkeypatch.setattr('sys.argv', ['snapshot_finmind_quota', '--quota-only'])
    assert sampler.main() == 0
    assert calls == ['env', 'account', 'dispatch', 'health']
    monkeypatch.setattr('sys.argv', ['snapshot_finmind_quota', '--eta-if-due'])
    assert sampler.main() == 1
    assert calls.pop() == 'eta'
    assert json.loads((root / 'quota_refresh_status.json').read_bytes())['state'] == 'ok'
    (root / 'eta_status.json').write_text('{}')
    (root / 'eta_refresh_status.json').write_text(json.dumps({
        'state': 'ok', 'attempt_started_at_utc': datetime.now(UTC).isoformat()}))
    assert sampler.main() == 0
    assert calls == ['env', 'account', 'dispatch', 'health']
