from datetime import datetime, date
import json
import os

import pytest

from scripts import run_bounded_storage_maintenance as bounded
from scripts.run_bounded_storage_maintenance import TAIPEI, allowed_seconds


@pytest.fixture(autouse=True)
def isolate_runtime_window_policy(tmp_path,monkeypatch):
    monkeypatch.setattr(bounded,'WINDOW_OVERRIDE',tmp_path/'no-user-window-override.json')


def local(value):
    return datetime.fromisoformat(value).replace(tzinfo=TAIPEI)


def _override_record(tmp_path,monkeypatch):
    path=tmp_path/'window-override.json'
    value={'contract':bounded.WINDOW_OVERRIDE_CONTRACT,'owner':bounded.OFFLINE_OWNER,
           'enabled':True,'boot_id':bounded.Path('/proc/sys/kernel/random/boot_id').read_text().strip()}
    path.write_text(json.dumps(value));path.chmod(0o600)
    monkeypatch.setattr(bounded,'WINDOW_OVERRIDE',path)
    return path,value


@pytest.mark.skipif(os.geteuid()!=0,reason='root-owned runtime authorization')
def test_user_override_is_exact_owner_and_revocable_in_the_running_guard(tmp_path,monkeypatch):
    path,_=_override_record(tmp_path,monkeypatch)
    monkeypatch.setenv(bounded.GUARD_ENV,'1')
    monkeypatch.setattr(bounded,'session_requires_protection',lambda _:True)
    assert bounded.window_override(bounded.OFFLINE_OWNER) is not None
    assert bounded.window_override('scripts/run_source_local_repack_queue.py') is None
    selected=bounded.TradingPriorityGuard(owner=bounded.OFFLINE_OWNER)
    selected.check(local('2026-11-16T10:30:00'))
    with pytest.raises(bounded.SnapshotError,match='priority window'):
        bounded.TradingPriorityGuard().check(local('2026-11-16T10:30:00'))
    path.unlink()
    with pytest.raises(bounded.SnapshotError,match='priority window'):
        selected.check(local('2026-11-16T10:30:00'))


@pytest.mark.skipif(os.geteuid()!=0,reason='root-owned runtime authorization')
@pytest.mark.parametrize('change',['content','replace','permissions','hardlink','symlink','missing'])
def test_cached_policy_revokes_on_each_live_generation_change(tmp_path,monkeypatch,change):
    path,value=_override_record(tmp_path,monkeypatch)
    monkeypatch.setenv(bounded.GUARD_ENV,'1')
    monkeypatch.setattr(bounded,'session_requires_protection',lambda _:True)
    calls=[];original=bounded.window_override
    def read(owner):
        calls.append(owner);return original(owner)
    monkeypatch.setattr(bounded,'window_override',read)
    selected=bounded.TradingPriorityGuard(owner=bounded.OFFLINE_OWNER)
    for _ in range(100):selected.check(local('2026-11-16T10:30:00'))
    assert calls==[bounded.OFFLINE_OWNER]
    if change=='content':
        info=path.stat();path.write_text(json.dumps({**value,'enabled':False}))
        os.utime(path,ns=(info.st_atime_ns,info.st_mtime_ns))
    elif change=='replace':
        replacement=tmp_path/'new';replacement.write_text(json.dumps({**value,'boot_id':'other-boot'}))
        replacement.chmod(0o600);replacement.replace(path)
    elif change=='permissions':path.chmod(0o644)
    elif change=='hardlink':os.link(path,tmp_path/'shared')
    elif change=='symlink':
        target=tmp_path/'target';path.replace(target);path.symlink_to(target)
    else:path.unlink()
    with pytest.raises(bounded.SnapshotError,match='priority window'):
        selected.check(local('2026-11-16T10:30:00'))


@pytest.mark.skipif(os.geteuid()!=0,reason='root-owned runtime authorization')
def test_policy_changed_during_validation_cannot_enter_cached_fast_path(tmp_path,monkeypatch):
    path,value=_override_record(tmp_path,monkeypatch)
    monkeypatch.setenv(bounded.GUARD_ENV,'1')
    monkeypatch.setattr(bounded,'session_requires_protection',lambda _:True)
    original=bounded.window_override
    def race(owner):
        allowed=original(owner)
        path.write_text(json.dumps({**value,'enabled':False}))
        return allowed
    monkeypatch.setattr(bounded,'window_override',race)
    selected=bounded.TradingPriorityGuard(owner=bounded.OFFLINE_OWNER)
    with pytest.raises(bounded.SnapshotError,match='priority window'):
        selected.check(local('2026-11-16T10:30:00'))


@pytest.mark.skipif(os.geteuid()!=0,reason='root-owned runtime authorization')
@pytest.mark.parametrize('change',[{'contract':'unknown'},{'boot_id':'old-boot'},
    {'owner':'scripts/other.py'},{'enabled':False},{'enabled':1}])
def test_wrong_runtime_override_does_not_relax_the_window(tmp_path,monkeypatch,change):
    path,value=_override_record(tmp_path,monkeypatch)
    path.write_text(json.dumps({**value,**change}))
    assert bounded.window_override(bounded.OFFLINE_OWNER) is None


@pytest.mark.skipif(os.geteuid()!=0,reason='root-owned runtime authorization')
def test_redirected_shared_or_broadly_writable_runtime_override_is_not_accepted(tmp_path,monkeypatch):
    path,value=_override_record(tmp_path,monkeypatch)
    path.chmod(0o644)
    assert bounded.window_override(bounded.OFFLINE_OWNER) is None
    path.chmod(0o600);alias=tmp_path/'alias';os.link(path,alias)
    assert bounded.window_override(bounded.OFFLINE_OWNER) is None
    alias.unlink();path.unlink();alias.write_text(json.dumps(value));alias.chmod(0o600)
    path.symlink_to(alias)
    assert bounded.window_override(bounded.OFFLINE_OWNER) is None


@pytest.mark.skipif(os.geteuid()!=0,reason='root-owned runtime authorization')
def test_authorized_wrapper_keeps_time_bound_and_all_child_guards(tmp_path,monkeypatch):
    _override_record(tmp_path,monkeypatch)
    monkeypatch.setenv(bounded.GUARD_ENV,'0')
    monkeypatch.setattr(bounded.sys,'argv',['wrapper',bounded.OFFLINE_OWNER])
    monkeypatch.setattr(bounded,'allowed_seconds',lambda _:0)
    captured=[]
    def capture(path,args):
        captured.extend([path,args]);raise RuntimeError('captured override exec')
    monkeypatch.setattr(bounded.os,'execv',capture)
    with pytest.raises(RuntimeError,match='captured override exec'):bounded.main()
    assert captured[0]=='/usr/bin/timeout' and '28800s' in captured[1]
    assert bounded.os.environ[bounded.GUARD_ENV]=='1'


@pytest.mark.skipif(os.geteuid()!=0,reason='root-owned runtime authorization')
@pytest.mark.parametrize('maximum,expected',[(86400,86400),(172800,172800),
    (0,28800),(True,28800),(172801,28800),(1.5,28800),('86400',28800)])
def test_long_runtime_is_bounded_and_limited_to_the_original_authorized_owner(tmp_path,monkeypatch,maximum,expected):
    path,value=_override_record(tmp_path,monkeypatch)
    path.write_text(json.dumps({**value,'maximum_runtime_seconds':maximum}))
    monkeypatch.setattr(bounded.sys,'argv',['wrapper',bounded.OFFLINE_OWNER])
    captured=[]
    def capture(path,args):
        captured.extend(args);raise RuntimeError('captured long owner')
    monkeypatch.setattr(bounded.os,'execv',capture)
    with pytest.raises(RuntimeError,match='captured long owner'):bounded.main()
    assert f'{expected}s' in captured and '--signal=TERM' in captured
    monkeypatch.setattr(bounded.sys,'argv',['wrapper','scripts/run_packed_object_placement.py'])
    monkeypatch.setattr(bounded,'allowed_seconds',lambda _:123)
    captured.clear()
    with pytest.raises(RuntimeError,match='captured long owner'):bounded.main()
    assert '123s' in captured and f'{expected}s' not in captured


def test_authorized_forecast_uses_work_time_without_a_market_pause():
    assert bounded.maintenance_work_completion(local('2026-11-16T10:30:00'),1800,
        ignore_trading_window=True)==local('2026-11-16T11:00:00')


def test_outside_priority_window_never_reads_override_or_calendar(monkeypatch):
    monkeypatch.setenv(bounded.GUARD_ENV,'1')
    monkeypatch.setattr(bounded,'window_override',lambda _owner:pytest.fail('unnecessary policy file read'))
    monkeypatch.setattr(bounded,'session_requires_protection',lambda _day:pytest.fail('unnecessary calendar read'))
    guard=bounded.TradingPriorityGuard(owner=bounded.OFFLINE_OWNER)
    for stamp in ('2026-11-16T07:59:59','2026-11-16T13:30:00','2026-11-16T23:59:59'):
        guard.check(local(stamp))


def test_weekend_work_uses_eight_hours_without_artificial_two_hour_restart():
    assert allowed_seconds(local('2026-11-07T13:00:00'), session_on=lambda day: day.weekday() < 5) == 8*3600


def test_overnight_work_stops_before_the_next_trading_session():
    assert allowed_seconds(local('2026-11-09T05:30:00'), session_on=lambda day: day.weekday() < 5) == 9000
    assert allowed_seconds(local('2026-11-09T07:59:50'), session_on=lambda day: day.weekday() < 5) == 10
    assert allowed_seconds(local('2026-11-09T08:00:00'), session_on=lambda day: day.weekday() < 5) == 0
    assert allowed_seconds(local('2026-11-09T13:30:00'), session_on=lambda day: day.weekday() < 5) == 8*3600


def test_completion_forecast_includes_actual_maintenance_pause_and_holidays():
    regular=lambda day:day.weekday()<5
    assert bounded.maintenance_work_completion(local('2026-11-09T07:45:00'),30*60,session_on=regular)==local('2026-11-09T13:45:00')
    assert bounded.maintenance_work_completion(local('2026-11-09T07:45:00'),10*60,session_on=regular)==local('2026-11-09T07:55:00')
    assert bounded.maintenance_work_completion(local('2026-11-09T09:00:00'),30*60,session_on=regular)==local('2026-11-09T14:00:00')
    assert bounded.maintenance_work_completion(local('2026-11-07T07:45:00'),30*60,session_on=regular)==local('2026-11-07T08:15:00')
    assert bounded.maintenance_work_completion(local('2026-11-07T07:45:00'),30*60,session_on=lambda _:True)==local('2026-11-07T13:45:00')


def test_placement_admission_matches_its_existing_eight_oclock_runtime_cutoff():
    template=(bounded.ROOT/'deploy/systemd/stockagent-packed-object-placement.service.in').read_text()
    assert '--minimum-runway-minutes 20 --protected-until 13:30' in template
    assert bounded.PRIORITY_START.hour==8 and bounded.PRIORITY_START.minute==0


def test_verified_holiday_can_continue_and_next_session_is_bounded():
    session = lambda day: day.weekday() < 5 and day != date(2026, 11, 9)
    assert allowed_seconds(local('2026-11-09T08:30:00'), session_on=session) == 8*3600
    assert allowed_seconds(local('2026-11-09T23:00:00'), session_on=session) == 8*3600


def test_naive_clock_and_invalid_bound_fail_closed():
    with pytest.raises(ValueError):
        allowed_seconds(datetime(2026, 11, 9, 8))
    with pytest.raises(ValueError):
        allowed_seconds(local('2026-11-09T07:00:00'), maximum=0)


def test_default_session_uses_official_calendar_guard(monkeypatch):
    from types import SimpleNamespace
    from stockagent.live import market_status
    calls = []
    def decision(day, **options):
        calls.append((day, options))
        return SimpleNamespace(status='scheduled_open')
    monkeypatch.setattr(market_status, 'tw_stock_day_decision', decision)
    assert allowed_seconds(local('2026-11-09T07:59:00')) == 60
    assert calls[0][1]['parquet_root'] == bounded.ROOT/'data_tw_public'


def test_wrapper_executes_only_the_existing_owner_with_a_bounded_process_group(monkeypatch):
    seen = []
    monkeypatch.setenv(bounded.GUARD_ENV, '0')
    monkeypatch.setattr(bounded.sys, 'argv', ['wrapper', 'scripts/run_source_local_repack_queue.py'])
    monkeypatch.setattr(bounded, 'allowed_seconds', lambda _now: 123)
    def capture(path, args):
        seen.append((path, args))
        raise RuntimeError('captured exec')
    monkeypatch.setattr(bounded.os, 'execv', capture)
    with pytest.raises(RuntimeError, match='captured exec'):
        bounded.main()
    assert seen[0][0] == '/usr/bin/timeout'
    assert seen[0][1][-1] == 'scripts/run_source_local_repack_queue.py'
    assert '--kill-after=30s' in seen[0][1] and '123s' in seen[0][1]
    assert bounded.os.environ[bounded.GUARD_ENV] == '1'


def test_unenrolled_owner_is_rejected(monkeypatch):
    monkeypatch.setattr(bounded.sys, 'argv', ['wrapper', 'scripts/other.py'])
    with pytest.raises(ValueError, match='not enrolled'):
        bounded.main()


def test_placement_owner_allows_only_its_reviewed_apply_argument(monkeypatch):
    monkeypatch.setenv(bounded.GUARD_ENV, '0')
    monkeypatch.setattr(bounded, 'allowed_seconds', lambda _now: 123)
    monkeypatch.setattr(bounded.sys, 'argv', ['wrapper', 'scripts/run_packed_object_placement.py', '--apply'])
    def capture(_path, args):
        assert args[-2:] == ['scripts/run_packed_object_placement.py', '--apply']
        raise RuntimeError('captured placement exec')
    monkeypatch.setattr(bounded.os, 'execv', capture)
    with pytest.raises(RuntimeError, match='captured placement'):
        bounded.main()
    monkeypatch.setattr(bounded.sys, 'argv', ['wrapper', 'scripts/run_packed_object_placement.py', '--dataset', 'other'])
    with pytest.raises(ValueError):
        bounded.main()


def test_running_worker_yields_after_host_resume_in_a_trading_window(monkeypatch):
    monkeypatch.setenv(bounded.GUARD_ENV, '1')
    monkeypatch.setattr(bounded, 'session_requires_protection', lambda day: day.weekday() < 5)
    guard = bounded.TradingPriorityGuard()
    guard.check(local('2026-11-09T07:59:59'))
    with pytest.raises(bounded.SnapshotError, match='day-trade priority window'):
        guard.check(local('2026-11-09T08:00:00'))
    guard.check(local('2026-11-09T13:30:00'))
    guard.check(local('2026-11-07T09:00:00'))


def test_holiday_continues_but_unavailable_calendar_fails_closed(monkeypatch):
    from types import SimpleNamespace
    from stockagent.live import market_status
    monkeypatch.setenv(bounded.GUARD_ENV, '1')
    monkeypatch.setattr(market_status, 'tw_stock_day_decision', lambda *_args, **_kwargs: SimpleNamespace(status='closed'))
    bounded.TradingPriorityGuard().check(local('2026-11-09T09:00:00'))
    def unavailable(*_args, **_kwargs):
        raise OSError('calendar unavailable')
    monkeypatch.setattr(market_status, 'tw_stock_day_decision', unavailable)
    with pytest.raises(bounded.SnapshotError, match='day-trade priority window'):
        bounded.TradingPriorityGuard().check(local('2026-11-09T09:00:00'))


def test_exceptional_weekend_session_is_protected(monkeypatch):
    monkeypatch.setenv(bounded.GUARD_ENV, '1')
    monkeypatch.setattr(bounded, 'session_requires_protection', lambda _day: True)
    with pytest.raises(bounded.SnapshotError, match='day-trade priority window'):
        bounded.TradingPriorityGuard().check(local('2026-11-07T09:00:00'))
    assert allowed_seconds(local('2026-11-07T07:55:00'), session_on=lambda _day: True) == 300
