from contextlib import closing
import json
from pathlib import Path
from threading import Event
from datetime import UTC, datetime, timedelta

import pytest

from downloader.tej_history import connect
from downloader.tej_scheduler import CONTRACT, WatchPolicy, watch_queue


def test_due_priority_inventory_does_not_block_next_source_task(queue,monkeypatch):
    from downloader.artifact_io import atomic_write_json
    from downloader.tej_value_priority import CONTRACT as VALUE_CONTRACT
    root,config=queue
    policy=json.loads((Path(__file__).parents[1]/'configs/tej_value_priority.json').read_text())
    atomic_write_json(root/'value_priority.json',{'contract':VALUE_CONTRACT,'policy':policy,
        'next_refresh_at_utc':(datetime.now(UTC)-timedelta(seconds=1)).isoformat()})
    entered=Event();release=Event();calls=[]
    def build(*args):
        entered.set();release.wait(5)
        return {},[],[]
    monkeypatch.setattr('downloader.tej_value_priority.build_ranking',build)
    def run(*args):
        assert entered.wait(2) and not release.is_set()
        calls.append('source')
        return 'completed_task'
    try:
        watch_queue(root,None,config,stop=InstantWait(),runner=run,max_cycles=1,emit=emit)
        assert calls==['source']
    finally:
        release.set()


@pytest.mark.parametrize('duration,expected',[(30,0),(2,0),(.5,1.5)])
def test_start_interval_counts_complete_query_time_without_fixed_finish_sleep(queue,monkeypatch,duration,expected):
    root,config=queue;config={**config,'query_interval_contract':'minimum_query_start_interval_v1'}
    readings=iter([100,100+duration])
    from types import SimpleNamespace
    monkeypatch.setattr('downloader.tej_scheduler.time',SimpleNamespace(monotonic=lambda:next(readings)))
    stop=InstantWait()
    watch_queue(root,None,config,stop=stop,runner=lambda *_:'completed_task',max_cycles=1,emit=emit)
    assert sum(stop.waits)==expected
    assert json.loads((root/'scheduler_status.json').read_text())['query_interval_contract']==config['query_interval_contract']


@pytest.mark.parametrize('state', ['api_scope_repartitioned', 'selector_scope_repartitioned'])
@pytest.mark.parametrize('contract', ['minimum_completion_gap_v1', 'minimum_query_start_interval_v1'])
def test_local_scope_partition_does_not_pay_a_source_query_gap(queue, monkeypatch, state, contract):
    from types import SimpleNamespace
    root, config = queue
    config = {**config, 'query_interval_contract': contract}
    readings = iter([100, 100.1])
    monkeypatch.setattr('downloader.tej_scheduler.time', SimpleNamespace(monotonic=lambda: next(readings)))
    stop = InstantWait()
    watch_queue(root, None, config, stop=stop, runner=lambda *_: state, max_cycles=1, emit=emit)
    assert stop.waits == []
    status = json.loads((root/'scheduler_status.json').read_text())
    assert status['cycles'] == 1 and status['completed_tasks'] == 0


@pytest.mark.parametrize('contract,expected', [
    ('minimum_completion_gap_v1', [2, 2]),
    ('minimum_query_start_interval_v1', [1.5, 1.5]),
])
def test_local_partitions_preserve_both_real_source_query_gaps(queue, monkeypatch, contract, expected):
    from types import SimpleNamespace
    root, config = queue
    config = {**config, 'query_interval_contract': contract}
    # A sub-interval real query, two local transitions, then another real query.
    # The local work neither resets nor forgives either required query gap.
    readings = iter([100, 100.5, 102, 102.1, 102.1, 102.2, 102.2, 102.7])
    monkeypatch.setattr('downloader.tej_scheduler.time', SimpleNamespace(monotonic=lambda: next(readings)))
    replies = iter(['completed_task', 'selector_scope_repartitioned', 'api_scope_repartitioned', 'completed_task'])
    stop = InstantWait()
    watch_queue(root, None, config, stop=stop, runner=lambda *_: next(replies), max_cycles=4, emit=emit)
    assert stop.waits == expected
    assert json.loads((root/'scheduler_status.json').read_text())['completed_tasks'] == 2


@pytest.mark.parametrize('local_state', ['finite_admission_rejected_before_query', 'selector_scope_repartitioned'])
def test_batch_owner_continues_after_local_isolation_without_a_provider_query_gap(
        queue, tmp_path, monkeypatch, capsys, local_state):
    from downloader import download_tej_history as cli
    root, config = queue
    config_path, session_path = tmp_path/'config.json', tmp_path/'session.json'
    config_path.write_text(json.dumps(config))
    session_path.write_text('{}')
    calls, sleeps, finished = [], [], []
    states = iter([local_state, 'completed_task', 'idle'])
    monkeypatch.setattr(cli, 'refresh_axis_profiles', lambda *_: None)
    monkeypatch.setattr(cli, 'configure_runtime_policy', lambda *_: None)
    monkeypatch.setattr(cli, 'DesktopBridge', lambda *_: object())
    monkeypatch.setattr(cli, 'mark_worker_wait', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(cli, 'mark_batch_finished', lambda *_args, **kwargs: finished.append(kwargs))
    monkeypatch.setattr(cli.time, 'sleep', sleeps.append)

    def run_one(*_args, **_kwargs):
        state = next(states)
        if state == 'completed_task':
            calls.append('source_request')
        return state

    monkeypatch.setattr(cli, 'run_one', run_one)
    assert cli.main(['run', '--root', str(root), '--config', str(config_path),
                     '--session', str(session_path), '--download-only', '--max-tasks', '3']) == 0
    states_seen = [json.loads(line)['state'] for line in capsys.readouterr().out.splitlines()]
    assert states_seen == [local_state, 'completed_task', 'idle']
    assert calls == ['source_request'] and sleeps == [2]
    assert finished[-1]['reason'] == 'no_ready_tasks_in_selected_mode'


@pytest.mark.parametrize('field,value',[('query_interval_contract','unreviewed'),
    ('minimum_export_interval_seconds',True),('minimum_export_interval_seconds',float('nan')),
    ('minimum_export_interval_seconds',-2)])
def test_invalid_limiter_is_rejected_before_source_actions(queue,field,value):
    from downloader.tej_history import configure_runtime_policy
    root,config=queue
    with pytest.raises(ValueError):configure_runtime_policy(root,{**config,field:value})


def test_proved_table_quarantine_does_not_pause_unrelated_worker(queue):
    root,config=queue;add_task(root,error='source_validation_failed_deferred')
    stop=InstantWait()
    watch_queue(root,None,config,stop=stop,runner=lambda *_:'completed_task',max_cycles=1,emit=emit)
    assert stop.waits==[2]


class InstantWait(Event):
    def __init__(self, *, limit=100):
        super().__init__()
        self.waits = []
        self.limit = limit

    def wait(self, timeout=None):
        self.waits.append(timeout)
        if len(self.waits) >= self.limit:
            self.set()
        return self.is_set()


@pytest.fixture
def queue(tmp_path):
    root = tmp_path / "data_tej"
    with closing(connect(root)) as con, con:
        con.execute("INSERT INTO meta VALUES ('config','{}')")
    config = {"automation": {"enabled": True}, "minimum_export_interval_seconds": 2}
    return root, config


def emit(*args, **kwargs):
    pass


def add_task(root, *, state="blocked", error="unknown_outcome_no_auto_retry"):
    with closing(connect(root)) as con, con:
        con.execute("INSERT INTO tasks(task_id,table_id,kind,phase,priority,request_json,state,last_error_code) "
                    "VALUES ('task','table','download','P1',100,'{}',?,?)", (state, error))


def test_watch_continues_without_finite_batch_cap_and_releases_lock(queue):
    root, config = queue
    stop = InstantWait()
    calls = []

    def runner(root, bridge):
        calls.append(1)
        return "completed_task"

    assert watch_queue(root, None, config, stop=stop, runner=runner, max_cycles=4, emit=emit) == 0
    assert len(calls) == 4 and stop.waits == [2] * 4
    status = json.loads((root / "scheduler_status.json").read_text())
    assert status["contract"] == CONTRACT and status["continuous"] is True
    assert status["state"] == "stopped" and status["completed_tasks"] == 4
    assert status["unknown_outcome_auto_retry"] is False
    assert status["query_deadline_renewed_by_heartbeat"] is False
    from datetime import UTC,datetime
    from downloader.tej_scheduler import RETRY_WAKE_CONTRACT
    from stockagent.live.tej_dashboard import _scheduler_public
    assert status['retry_wake_contract']==RETRY_WAKE_CONTRACT
    public=_scheduler_public(root,datetime.now(UTC))
    assert public['continuous'] is True and public['completed_tasks']==4
    from downloader.dataset_lock import exclusive_dataset_lock
    with exclusive_dataset_lock(root / ".download.lock", provider="test", timeout_seconds=0):
        pass


def test_safe_input_retry_is_waited_and_then_actually_runs(queue):
    root, config = queue
    stop = InstantWait()
    replies = iter(["prequery_retry_scheduled", "completed_task", "idle"])
    assert watch_queue(root, None, config, stop=stop, runner=lambda *_: next(replies), max_cycles=3, emit=emit) == 0
    assert stop.waits == [5, 2, 30, 30]
    assert json.loads((root / "scheduler_status.json").read_text())["completed_tasks"] == 1


@pytest.mark.parametrize('task_due,window_due,error,owner,expected',[
    (-100,7,'source_company_labels_absent_fragment','task',7),
    (9,7,'source_company_labels_absent_fragment','task',9),
    (3,7,None,'other',3),
    (-100,7,'prequery_failure_deferred','task',7),
    (3,7,'prequery_failure_deferred','other',60),
])
def test_idle_wake_matches_effective_shared_retry_admission(queue,task_due,window_due,error,owner,expected):
    from datetime import UTC,datetime,timedelta
    from downloader.tej_scheduler import queue_wait
    from downloader.tej_history import _ready_task
    root,_=queue;now=datetime(2026,10,23,tzinfo=UTC)
    add_task(root,state='pending',error=error)
    with closing(connect(root)) as con,con:
        con.execute('UPDATE tasks SET next_attempt_at_utc=?',((now+timedelta(seconds=task_due)).isoformat(),))
        con.execute('INSERT INTO desktop_retry_windows VALUES(?,?,?,?,?,?,?)',
            ('table',owner,'retained-attempt',12,(now+timedelta(seconds=window_due)).isoformat(),
             'source_company_labels_absent_fragment' if error in (None,'source_company_labels_absent_fragment') else error,
             'retained-original-audit.json'))
        assert _ready_task(con,now.isoformat(),None,{}) is None
        if expected<60:
            assert _ready_task(con,(now+timedelta(seconds=expected)).isoformat(),None,{})['task_id']=='task'
        before=list(con.iterdump())
    assert queue_wait(root,now,60)==expected
    with closing(connect(root)) as con:
        assert list(con.iterdump())==before


def test_quarantined_table_does_not_hide_next_healthy_retry_wake(queue):
    from datetime import UTC,datetime,timedelta
    from downloader.tej_scheduler import queue_wait
    root,_=queue;now=datetime(2026,10,23,tzinfo=UTC)
    add_task(root,state='pending',error=None)
    with closing(connect(root)) as con,con:
        con.execute('UPDATE tasks SET next_attempt_at_utc=?',((now+timedelta(seconds=1)).isoformat(),))
        con.execute("INSERT INTO tasks(task_id,table_id,kind,phase,priority,request_json,state,last_error_code) "
            "VALUES('quarantine','table','download','P1',100,'{}','blocked','source_validation_failed_deferred')")
        con.execute("INSERT INTO tasks(task_id,table_id,kind,phase,priority,request_json,next_attempt_at_utc) "
            "VALUES('healthy','healthy','download','P1',200,'{}',?)",((now+timedelta(seconds=7)).isoformat(),))
    assert queue_wait(root,now,60)==7


def test_foreground_availability_is_waited_without_spin_or_unknown_retry(queue):
    root, config = queue
    replies = iter(['desktop_unavailable', 'completed_task'])
    stop = InstantWait()
    watch_queue(root, None, config, stop=stop, runner=lambda *_: next(replies), max_cycles=2, emit=emit)
    assert stop.waits == [30,30,2]
    assert json.loads((root/'scheduler_status.json').read_text())['completed_tasks'] == 1


def test_restored_interactive_relay_wakes_wait_without_another_source_probe(queue, monkeypatch):
    from downloader.tej_startup import CONTRACT as STARTUP_CONTRACT
    root, config = queue
    config['automation']['desktop_startup'] = dict(enabled=True,contract=STARTUP_CONTRACT,
        authorization_basis='explicit_user_request_automatic_tej_restart_after_boot',
        owned_workbook_windows='%LOCALAPPDATA%\\StockAgent\\TEJSmartWizard\\StockAgent-TEJ-Acquisition.xlsx')
    readiness=iter([False,True,True])
    monkeypatch.setattr('downloader.tej_startup.desktop_ready',lambda *a,**k:next(readiness))
    stop=InstantWait();calls=[]
    watch_queue(root,None,config,stop=stop,runner=lambda *_:calls.append('source') or 'completed_task',max_cycles=1,emit=emit)
    assert calls==['source'] and stop.waits==[5,2]
    assert json.loads((root/'scheduler_status.json').read_text())['completed_tasks']==1


def test_repaired_desktop_wakes_recovery_locally_within_five_seconds(queue,monkeypatch):
    from downloader.tej_startup import CONTRACT as STARTUP_CONTRACT
    from downloader.artifact_io import atomic_write_json
    root,config = queue
    config['automation']['desktop_startup'] = dict(enabled=True,contract=STARTUP_CONTRACT,
        authorization_basis='explicit_user_request_automatic_tej_restart_after_boot',
        owned_workbook_windows='%LOCALAPPDATA%\\StockAgent\\TEJSmartWizard\\StockAgent-TEJ-Acquisition.xlsx')
    add_task(root,error='unknown_outcome_no_auto_retry')
    atomic_write_json(root/'desktop_session.json',{'test_identity':1})
    atomic_write_json(root/'desktop_startup_status.json',{'private_evidence_sha256':'old'})
    monkeypatch.setattr('downloader.tej_scheduler.recover_complete_local_response',lambda *_:False)
    monkeypatch.setattr('downloader.tej_scheduler.recover_retained_desktop_response',lambda *_:False)
    monkeypatch.setattr('downloader.tej_startup.desktop_ready',lambda *a,**k:True)
    calls = []

    class RepairDuringWait(InstantWait):
        def wait(self,timeout=None):
            result = super().wait(timeout)
            if len(self.waits) == 1:
                atomic_write_json(root/'desktop_startup_status.json',{'private_evidence_sha256':'repaired'})
                with closing(connect(root)) as con,con:
                    con.execute("DELETE FROM tasks WHERE last_error_code='unknown_outcome_no_auto_retry'")
            return result

    stop = RepairDuringWait()
    watch_queue(root,None,config,stop=stop,runner=lambda *_:calls.append('source') or 'completed_task',
                max_cycles=1,emit=emit)
    assert calls == ['source'] and stop.waits == [5,2]


def test_blocked_owned_desktop_allows_inspection_but_not_replay_or_new_query(queue, monkeypatch):
    from downloader.tej_startup import CONTRACT as STARTUP_CONTRACT
    root, config = queue
    config['automation']['desktop_startup'] = dict(enabled=True, contract=STARTUP_CONTRACT,
        authorization_basis='explicit_user_request_automatic_tej_restart_after_boot',
        owned_workbook_windows='%LOCALAPPDATA%\\StockAgent\\TEJSmartWizard\\StockAgent-TEJ-Acquisition.xlsx')
    add_task(root)
    calls = []
    monkeypatch.setattr('downloader.tej_startup.desktop_ready', lambda *a, **k: False)
    monkeypatch.setattr('downloader.tej_scheduler.desktop_reconciliation_transport_ready', lambda *_: True)
    monkeypatch.setattr('downloader.tej_scheduler.recover_complete_local_response', lambda *_: False)
    monkeypatch.setattr('downloader.tej_scheduler.recover_retained_desktop_response',
                        lambda *_: calls.append('inspect') or False)
    monkeypatch.setattr('downloader.tej_scheduler.replay_authorized_unknown',
                        lambda *_: pytest.fail('An unready desktop cannot replay'))
    watch_queue(root, None, config, stop=InstantWait(limit=1), max_cycles=1, emit=emit,
                runner=lambda *_: pytest.fail('An unready desktop cannot start a query'))
    assert calls == ['inspect']


def test_metadata_contention_waits_locally_and_never_resets_unknown_source_action(queue):
    import sqlite3
    root,config=queue;calls=[]
    def runner(*_):
        calls.append(1)
        if len(calls)==1:raise sqlite3.OperationalError('database is locked')
        return 'completed_task'
    stop=InstantWait()
    watch_queue(root,None,config,stop=stop,runner=runner,max_cycles=1,emit=emit)
    assert calls==[1,1] and stop.waits==[5,2]
    assert json.loads((root/'scheduler_status.json').read_text())['completed_tasks']==1


def test_metadata_corruption_is_not_treated_as_retryable_contention(queue):
    import sqlite3
    root,config=queue
    def corrupted(*_):raise sqlite3.OperationalError('database disk image is malformed')
    with pytest.raises(sqlite3.OperationalError):
        watch_queue(root,None,config,stop=InstantWait(),runner=corrupted,emit=emit)


def test_shutdown_finishes_current_bounded_task_before_leaving_queue(queue):
    root, config = queue
    stop = Event()
    def runner(*_):
        stop.set()
        return 'completed_task'
    watch_queue(root, None, config, stop=stop, runner=runner, emit=emit)
    status = json.loads((root/'scheduler_status.json').read_text())
    assert status['state'] == 'stopped' and status['completed_tasks'] == 1


def test_explicit_private_pins_are_reloaded_only_at_safe_task_boundary(queue):
    root, config = queue
    from types import SimpleNamespace
    bridge = SimpleNamespace(session={})
    pins = {'TejProcessId':42,'ExpectedWindow':123,'ExpectedTitle':'TEJ Smart Wizard (Version 4.1.1.7) -- Book2',
            'ExpectedWorkbook':'Book2','ExpectedExcelWindow':90}
    path = root/'desktop_session.json';path.write_text(json.dumps(pins))
    calls = []
    watch_queue(root, bridge, config, stop=InstantWait(), session_path=path,
                runner=lambda *_: calls.append(bridge.session.copy()) or 'completed_task', max_cycles=1, emit=emit)
    assert calls == [pins]


@pytest.mark.parametrize("error", ["unknown_outcome_no_auto_retry", "source_validation_failed", "local_storage_failed",
    "date_input_prequery_needs_review", "list_selection_prequery_needs_review", "query_activation_prequery_needs_review",
    "source_capacity_requires_review"])
def test_restart_retains_durable_safety_pause_and_never_calls_provider(queue, error):
    root, config = queue
    add_task(root, error=error)
    stop = InstantWait(limit=4)
    calls = []
    watch_queue(root, None, config, stop=stop, runner=lambda *_: calls.append(1), emit=emit)
    assert calls == []
    with closing(connect(root)) as con:
        row = con.execute("SELECT state,last_error_code FROM tasks").fetchone()
        assert tuple(row) == ("blocked", error)
    status = json.loads((root / "scheduler_status.json").read_text())
    assert status["completed_tasks"] == 0 and status["paused_reason"]


def test_running_query_is_not_reset_by_restart(queue):
    root, config = queue
    add_task(root, state="running", error=None)
    stop = InstantWait(limit=2)
    watch_queue(root, None, config, stop=stop, runner=lambda *_: pytest.fail("must not resend"), emit=emit)
    with closing(connect(root)) as con:
        assert con.execute("SELECT state FROM tasks").fetchone()[0] == "running"


def test_interface_barrier_is_never_cleared_by_supervision(queue):
    root, config = queue
    with closing(connect(root)) as con, con:
        con.execute("INSERT INTO meta VALUES ('desktop_interface_recovery_required','{}')")
    watch_queue(root, None, config, stop=InstantWait(limit=2), runner=lambda *_: pytest.fail("must not query"), emit=emit)
    with closing(connect(root)) as con:
        assert con.execute("SELECT 1 FROM meta WHERE key='desktop_interface_recovery_required'").fetchone()


def test_month_axis_replan_barrier_survives_restart_without_repeating_metadata_or_preview(queue):
    root, config = queue
    with closing(connect(root)) as con, con:
        con.execute("INSERT INTO meta VALUES ('source_period_replan_required','exact_completed_task')")
    watch_queue(root,None,config,stop=InstantWait(limit=2),runner=lambda *_:pytest.fail('must not query'),emit=emit)
    status=json.loads((root/'scheduler_status.json').read_text())
    assert status['paused_reason']=='source_period_replan_required' and status['completed_tasks']==0


def test_metadata_only_failed_table_does_not_block_other_work(queue):
    root, config = queue
    add_task(root, error="vendor_metadata_allocation_failed_deferred")
    calls = []
    watch_queue(root, None, config, stop=InstantWait(), runner=lambda *_: calls.append(1) or "completed_task", max_cycles=2, emit=emit)
    assert len(calls) == 2


def test_storage_wait_uses_sleep_not_a_repeating_query(queue):
    root, config = queue
    calls = []
    watch_queue(root, None, config, stop=InstantWait(), runner=lambda *_: calls.append(1) or "local_disk_headroom_low", max_cycles=2, emit=emit)
    assert len(calls) == 2
    assert json.loads((root / "scheduler_status.json").read_text())["completed_tasks"] == 0


@pytest.mark.parametrize("field,value", [("idle_poll_seconds", 0), ("blocked_poll_seconds", float("nan")),
    ("heartbeat_seconds", True), ("heartbeat_seconds", 301)])
def test_invalid_automation_intervals_cannot_spin_or_run(queue, field, value):
    _, config = queue
    config["automation"][field] = value
    with pytest.raises(ValueError):
        WatchPolicy.from_config(config)


def test_automation_requires_explicit_enable():
    with pytest.raises(ValueError):
        WatchPolicy.from_config({})


def test_service_has_graceful_stop_low_background_priority_and_no_cpu_quota():
    repo = Path(__file__).resolve().parents[1]
    unit = (repo / "deploy/systemd/stockagent-tej-history.service.in").read_text()
    assert "Restart=on-failure" in unit and "TimeoutStopSec=1900s" in unit
    assert "KillMode=mixed" in unit and "Nice=10" in unit and "CPUQuota" not in unit
    script = (repo / "scripts/run_tej_history.sh").read_text()
    assert "resolve_fintech_python" in script and "runtime_env.sh" in script and "WSL_INTEROP" in script
    assert "download_tej_history watch" in script
