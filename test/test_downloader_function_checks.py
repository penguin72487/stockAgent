from datetime import UTC, date, datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sqlite3
import sys
from types import SimpleNamespace

import pytest

from scripts import check_downloader_functions as audit


def test_audit_inventory_lists_nested_callables_and_options(tmp_path):
    path = tmp_path / "owner.py"
    path.write_text("class Owner:\n    def run(self, parser):\n        parser.add_argument('--incremental')\n")
    assert [row["name"] for row in audit.function_rows(path, tmp_path)] == ["Owner", "Owner.run", "--incremental"]
    for suffix, source, name in [("sh", "fetch() {\n  :\n}\n", "fetch"), ("ps1", "function Get-Data { }", "Get-Data")]:
        path = tmp_path / ("owner." + suffix)
        path.write_text(source)
        assert [row["name"] for row in audit.function_rows(path, tmp_path)] == [name]


def test_stale_or_missing_evidence_cannot_pass(tmp_path):
    now = datetime.now(UTC)
    snapshot = {"sources": [{"id": "source", "in_active_scope": True}], "generated_at_utc": now.isoformat(),
                "summary": {"active_data_endpoints": 1, "registered_items": 1}}
    assert set(audit.snapshot_checks(snapshot, now, 300).values()) == {"passed"}
    assert audit.snapshot_checks(snapshot, now + timedelta(minutes=6), 300)["snapshot_clock"] == "unverified"
    snapshot["record_inventory_progress"] = {"state": "retained_observer_unavailable"}
    snapshot["bar_inventory"] = {"collection": {"freshness": {"fresh": False}}}
    retained_checks = audit.snapshot_checks(snapshot, now, 300)
    assert retained_checks["snapshot_clock"] == "passed"
    assert retained_checks["record_inventory_observation"] == "deferred"
    assert retained_checks["registry_observation"] == "unverified"
    assert retained_checks["bar_inventory_observation"] == "unverified"
    snapshot["sources"] *= 2
    assert audit.snapshot_checks(snapshot, now, 300)["duplicate_endpoint_ids"] == "failed"
    assert audit.snapshot_checks({}, now, 300)["source_registry"] == "failed"
    assert all(row["state"] == "unverified" for row in audit.capability_results(audit.test_results(tmp_path / "absent")))
    path = tmp_path / "tests.xml"
    path.write_text('<testsuite><testcase classname="test.test_finmind_free"><failure/></testcase></testsuite>')
    assert any(row["state"] == "failed" for row in audit.capability_results(audit.test_results(path)))


def test_provider_quota_health_needs_its_own_fresh_numeric_sample():
    now = datetime.now(UTC)
    rows = [
        {"provider": "finlab", "stage": "帳戶配額", "observed_at_utc": now.isoformat(),
         "evidence": {"limit_mb": 5000.0, "used_mb": 120.314, "remaining_mb": 4879.686}},
        {"provider": "finmind", "stage": "帳戶配額", "observed_at_utc": now.isoformat(),
         "evidence": {"official_requests_per_hour": 20000, "provider_used_in_hour": 0}},
    ]
    assert audit.provider_quota_checks(rows, now) == {
        "finlab_current_account_quota": "passed", "finmind_current_account_quota": "passed"}
    rows[1]["evidence"]["provider_used_in_hour"] = None
    assert audit.provider_quota_checks(rows, now)["finmind_current_account_quota"] == "unverified"
    assert audit.provider_quota_checks(rows, now + timedelta(minutes=4))["finlab_current_account_quota"] == "unverified"


def test_workspace_audit_distinguishes_volume_failure_from_alias_failure(monkeypatch, tmp_path):
    from contextlib import nullcontext
    from stockagent.data_sync import provider_workspace, workspace_source_handoff, workspace_volume
    from stockagent.data_sync.desync_snapshots import SnapshotError

    def wrong_volume():
        raise SnapshotError("uuid mismatch")

    monkeypatch.setattr(workspace_volume, "check", wrong_volume)
    monkeypatch.setattr(workspace_source_handoff, "registered_names",
                        lambda: pytest.fail("alias check ran before mount identity"))
    assert audit.workspace_checks() == (
        {"workspace_mount": "failed", "workspace_source_aliases": "unverified"}, [], "uuid mismatch")

    source, destination = tmp_path/"alias", tmp_path/"real"
    monkeypatch.setattr(workspace_volume, "check", lambda: None)
    monkeypatch.setattr(workspace_source_handoff, "registered_names", lambda: ["source"])
    monkeypatch.setattr(workspace_source_handoff, "selected_source", lambda _: nullcontext())
    monkeypatch.setattr(workspace_source_handoff, "_scope", lambda: SimpleNamespace(source=source))
    monkeypatch.setattr(workspace_source_handoff, "read_journal",
                        lambda: {"state": "active", "destination": str(destination)})
    monkeypatch.setattr(provider_workspace, "exact_mount", lambda *_: False)
    assert audit.workspace_checks() == (
        {"workspace_mount": "passed", "workspace_source_aliases": "failed"},
        [{"source": "source", "state": "failed", "reason": "alias_missing_or_changed"}], None)
    monkeypatch.setattr(provider_workspace, "exact_mount", lambda seen, real: (seen, real) == (source, destination))
    assert audit.workspace_checks()[0]["workspace_source_aliases"] == "passed"


def test_crypto_lock_audit_reports_exact_inode_and_owning_unit(tmp_path, monkeypatch):
    from io import StringIO

    lock = tmp_path/"data_binance/1m/.download.lock"
    lock.parent.mkdir(parents=True)
    lock.touch()
    info = lock.stat()
    device = f"{os.major(info.st_dev):x}:{os.minor(info.st_dev):x}"
    table = (f"1: FLOCK ADVISORY WRITE 456 {device}:{info.st_ino + 1} 0 EOF\n"
             f"2: FLOCK ADVISORY WRITE 321 {device}:{info.st_ino} 0 EOF\n")
    original_open = Path.open
    monkeypatch.setattr(Path, "open",
                        lambda p, *a, **k: StringIO(table) if p == Path("/proc/locks") else original_open(p, *a, **k))
    monkeypatch.setattr(Path, "read_text",
                        lambda p: "0::/system.slice/stockagent-storage-lifecycle.service\n"
                        if p == Path("/proc/321/cgroup") else pytest.fail("unexpected lock owner"))
    assert audit.crypto_lock_owners(tmp_path) == [{
        "path": "data_binance/1m/.download.lock", "state": "held", "owner_pid": 321,
        "owner_unit": "stockagent-storage-lifecycle.service",
    }]


def test_dotenv_preflight_detects_direct_and_aliased_shell_reads(tmp_path):
    script = tmp_path / 'launcher.sh'
    script.write_text('ENV_FILE="${OWNER_ENV:-$repo/.env}"\n'
                      'printf "%s" source "$ENV_FILE"\n'
                      'if test -r "$ENV_FILE"; then source "$ENV_FILE"; fi\n'
                      '. "${FUTURES_ENV:-$repo/.env.futures}"\n'
                      'stockagent_service_env "$ENV_FILE" shioaji\n'
                      'source scripts/runtime_env.sh\n')
    assert [(row['reason'], row['line']) for row in audit.shell_checks(script, tmp_path)] == [
        ('dotenv_executed_as_shell', 3), ('dotenv_executed_as_shell', 4)]


def test_owner_check_exposes_dependency_missed_timer_and_current_retry():
    unit = {'LoadState': 'loaded', 'ActiveState': 'inactive', 'SubState': 'dead', 'Result': 'success'}
    timer = {'LoadState': 'loaded', 'ActiveState': 'active', 'LastTriggerUSec': '2026-12-05T12:29:53+00:00'}
    assert audit.owner_service_check(unit, timer) == ('unverified', 'timer_trigger_without_later_owner_run')
    assert audit.owner_service_check({**unit, 'ExecMainExitTimestamp': '2026-12-05T14:27:20+00:00'}, timer) == (
        'observed', 'timer_active')
    assert audit.owner_service_check({**unit, 'ActiveState': 'activating', 'SubState': 'auto-restart'}, timer) == (
        'failed', 'service_restarting')
    assert audit.owner_service_check({**unit, 'ActiveState': 'failed', 'ExecMainStatus': '75'}, timer) == (
        'deferred', 'temporary_owner_admission')


def test_persisted_timer_stamp_does_not_prove_a_current_dependency_failure():
    service = {'LoadState': 'loaded', 'ActiveState': 'inactive', 'SubState': 'dead',
               'ExecMainStartTimestampMonotonic': '0', 'ExecMainExitTimestampMonotonic': '0'}
    timer = {'LoadState': 'loaded', 'ActiveState': 'active', 'SubState': 'waiting',
             'LastTriggerUSec': '2026-12-05T12:29:53+00:00', 'LastTriggerUSecMonotonic': '0'}
    assert audit.owner_service_check(service, timer) == (
        'unverified', 'persisted_timer_stamp_without_current_run')
    assert audit.owner_service_check(service, timer, 10_000) == ('failed', 'start_job_dependency_failure')
    service['ExecMainStartTimestampMonotonic'] = '12000'
    assert audit.owner_service_check(service, timer, 10_000) == ('observed', 'timer_active')
    timer['LastTriggerUSecMonotonic'] = '13000'
    assert audit.owner_service_check(service, timer) == ('unverified', 'timer_trigger_without_later_owner_run')
    timer['LastTriggerUSecMonotonic'] = '13ms'
    assert audit.owner_service_check(service, timer) == ('unverified', 'timer_trigger_without_later_owner_run')
    service['ExecMainExitTimestamp'] = '2026-12-05T14:27:20+00:00'
    assert audit.owner_service_check(service, timer) == ('observed', 'timer_active')
    assert audit.owner_service_check({**service, 'ActiveState': 'activating'}, timer) == (
        'unverified', 'service_starting')


def test_queued_start_waiting_on_dependencies_reports_previous_failure_separately():
    unit = {'LoadState': 'loaded', 'ActiveState': 'failed', 'SubState': 'failed',
            'Result': 'exit-code', 'ExecMainStatus': '1'}
    assert audit.owner_service_check(unit) == ('failed', 'service_failed')
    assert audit.owner_service_check({**unit, 'Job': '1108883'}) == ('unverified', 'waiting_on_queued_job')


def test_dependency_observation_filters_prior_systemd_userspace(monkeypatch):
    relevant = 'stockagent-current.service'
    lines = [{'UNIT': relevant, '__MONOTONIC_TIMESTAMP': str(stamp)} for stamp in (10, 18, 6)]
    lines.append({'UNIT': 'stockagent-prior.service', '__MONOTONIC_TIMESTAMP': '9'})

    def output(command, **_):
        if command[0] == 'systemctl':
            return '10\n'
        assert '_PID=1' in command and 'JOB_RESULT=dependency' in command
        return '\n'.join(map(json.dumps, lines))

    monkeypatch.setattr(audit.subprocess, 'check_output', output)
    assert audit.dependency_failures({relevant, 'stockagent-prior.service'}) == {relevant: 18}


def test_successful_systemd_exit_does_not_hide_a_current_bybit_source_deferral():
    receipt = {'state': 'deferred_source_lease_budget', 'started_at_utc': '2026-12-05T15:00:58.27+00:00'}
    assert audit.bybit_refresh_receipt_check(receipt, '2026-12-05T15:00:58+00:00') == (
        'deferred', 'deferred_source_lease_budget')
    assert audit.bybit_refresh_receipt_check(receipt, '2026-12-05T15:05:00+00:00') is None


def test_openbb_checkpoint_deferral_matches_actual_service_invocation():
    start = '2026-12-05T15:51:29+00:00'
    attempt = {'event': 'openbb_l1_compaction_attempt', 'mode': 'compact',
               'started_at_utc': '2026-12-05T15:51:31.7+00:00', 'finished_at_utc': '2026-12-05T15:51:31.8+00:00',
               'state': 'deferred', 'reason': 'archive_busy', 'exit_code': 0}
    assert audit.openbb_compaction_receipt_check(attempt, start) == ('deferred', 'compaction_archive_busy')
    assert audit.openbb_compaction_receipt_check(attempt, '2026-12-05T16:22:04+00:00') == (
        'unverified', 'no_current_compaction_receipt')
    assert audit.openbb_compaction_receipt_check({**attempt, 'state': 'completed_with_failures'}, start) == (
        'failed', 'compaction_completed_with_failures')
    assert audit.openbb_compaction_receipt_check({**attempt, 'mode': 'audit'}, start) == (
        'unverified', 'no_current_compaction_receipt')


def test_mixed_generations_in_exercised_source_or_fixture_require_new_run():
    old = {"downloader/a.py": 1, "scripts/unrelated.py": 1, "test/test_a.py": 1, "scripts/runner.sh": 1}
    new = dict.fromkeys(old, 2)
    assert audit.changed_test_inputs(old, new, {"downloader/a.py"}) == [
        "downloader/a.py", "scripts/runner.sh", "test/test_a.py"]


def test_registered_settings_are_literal_and_owner_scoped(tmp_path):
    from scripts.registered_refresh_settings import settings
    for name in ("scripts/run_registered_data_refresh.sh", "downloader/run_daily_all_markets.sh"):
        path = tmp_path / name
        path.parent.mkdir()
        path.write_text('WORKERS="${WORKERS:-8}"\nOUTPUT="${OUTPUT:-default}"\n')
    marker = tmp_path / "executed"
    (tmp_path / ".env").write_text(
        f"JUDICIAL_OPEN_DATA_USER = test\nWORKERS = 3\nOUTPUT = '$(touch {marker})'\nSECRET_KEY=example\n")
    assert settings(tmp_path) == {"WORKERS": "3", "OUTPUT": f"$(touch {marker})"}
    assert not marker.exists()


@pytest.mark.parametrize("parallel", ["0", "1"])
@pytest.mark.parametrize(("body", "hard"), [
    ("record_failure inside 75; return 0", 0),
    ("record_failure inside 75; return 1", 1),
    ("record_failure inside 2; return 0", 1),
    ("return 75", 0),
])
def test_group_preserves_earlier_and_later_failures_in_both_modes(parallel, body, hard):
    shell = 'source downloader/run_daily_all_markets.sh\nlog() { :; }\n'
    shell += f'work() {{ {body}; }}\nDAILY_PARALLEL_GROUPS={parallel}\n'
    shell += 'run_parallel_groups fixture work\n(( ${#FAILED_STEPS[@]} > 0 )) && [[ "$HARD_FAILURE" == "$1" ]]'
    subprocess.run(["bash", "-c", shell, "test", str(hard)], cwd=audit.ROOT,
                   env={**os.environ, "PYTHON_BIN": sys.executable, "FAIL_FAST": "0"}, check=True)


def test_typed_capacity_stops_before_bybit_provider_and_preserves_old_summary(tmp_path, monkeypatch, capsys):
    from downloader import download_bybit_funding_history as funding
    from downloader.common import run_source_cli
    from stockagent.data import working_parquet as storage
    prior = tmp_path / "download_summary.json"
    prior.write_bytes(b'{"symbol_count":404}')
    def defer(_root):
        raise storage.SourceWorkingCapacityDeferred({"state": "deferred", "reason": "physical_backing_reserve", "secret": "omit"})
    monkeypatch.setattr(storage, "require_source_acquisition_capacity", defer)
    monkeypatch.setattr(funding, "BybitClient", lambda *args: pytest.fail("provider called while deferred"))
    args = SimpleNamespace(output_dir=str(tmp_path), start_date="2020-01-01")
    assert run_source_cli(lambda: funding._run_with_workspace_guard(args)) == 75
    assert json.loads(capsys.readouterr().out)["admission"] == {"state": "deferred", "reason": "physical_backing_reserve"}
    assert prior.read_bytes() == b'{"symbol_count":404}'
    with pytest.raises(ValueError):
        run_source_cli(lambda: int("malformed"))


def test_twse_maintenance_identified_by_official_body_and_other_html_still_fails():
    from downloader.tw_research_official_reports import settlement_defaults, SettlementMaintenance
    raw = "<html><head><title>網站維護中 - 臺灣證券交易所</title></head><body>維護</body></html>".encode()
    span = (date(2026, 11, 28), date(2026, 11, 30))
    with pytest.raises(SettlementMaintenance, match=hashlib.sha256(raw).hexdigest()):
        settlement_defaults(raw, "twse", *span)
    with pytest.raises(ValueError) as error:
        settlement_defaults(b"<html><title>unknown</title></html>", "twse", *span)
    assert not isinstance(error.value, SettlementMaintenance)


def test_fixed_historical_axis_proof_does_not_expire_with_the_workers_heartbeat():
    from stockagent.live.data_monitor_dashboard import _recovery_phase_row
    start = datetime(2026, 11, 30, tzinfo=UTC)
    args = ("tej:option-axis-verification", "group:tej-research", "axis", "TEJ")
    row = _recovery_phase_row(*args, "current", "accepted", start, start + timedelta(days=2),
                              {"ratio": 1.0}, {"state": "complete"})
    assert row["freshness"]["state"] == "not_applicable"
    assert row["latest_at_utc"].startswith("2026-11-30")
    pending = _recovery_phase_row(*args, "waiting", "pending", start, start + timedelta(days=2),
                                  {"ratio": .5}, {"state": "unknown"})
    assert pending["freshness"]["state"] == "stale"


@pytest.mark.parametrize("sponsor", [False, True])
def test_finmind_expiry_and_renewal_restore_only_entitlement_denials_once(sponsor):
    from downloader.finmind_account import reconcile_queue_entitlement, USER_INFO_URL
    held = "blocked" if sponsor else "not_entitled"
    with sqlite3.connect(":memory:") as connection:
        connection.execute("CREATE TABLE tasks (state TEXT,error_code TEXT,next_attempt_at_utc TEXT,receipt_path TEXT)")
        connection.executemany("INSERT INTO tasks VALUES (?,?,NULL,?)", [
            (held, "not_entitled", "previous-sha"), ("complete", None, "complete-sha"),
            ("invalid_request", "provider_bad_request", None), ("deprecated_query_shape", "not_entitled", None)])
        now = datetime.now(UTC)
        def observe(tier, minute, official=True):
            return reconcile_queue_entitlement(connection, {
                "tier": tier, "source": USER_INFO_URL if official else "",
                "observed_at_utc": (now + timedelta(minutes=minute)).isoformat()}, sponsor=sponsor)
        assert observe("Free", 0) == 0
        assert observe("SponsorPro", 1, False) == 0
        assert observe("SponsorPro", 2) == 1
        assert connection.execute("SELECT state,receipt_path FROM tasks ORDER BY rowid").fetchall() == [
            ("pending", "previous-sha"), ("complete", "complete-sha"), ("invalid_request", None), ("deprecated_query_shape", None)]
        connection.execute("UPDATE tasks SET state=?,error_code='not_entitled' WHERE state='pending'", (held,))
        assert observe("SponsorPro", 3) == 0
        assert observe("Free", 1) == 0  # delayed observation cannot roll back the known plan
        assert observe("Free", 4) == 0
        assert observe("SponsorPro", 5) == 1
        assert connection.execute("SELECT tier FROM finmind_queue_entitlements ORDER BY id").fetchall() == [
            ("Free",), ("SponsorPro",), ("Free",), ("SponsorPro",)]


def test_sponsor_daemon_waits_for_renewal_while_one_shot_reports_denial(tmp_path, monkeypatch):
    from downloader import download_finmind_sponsor as sponsor
    root = tmp_path / "sponsor"
    stamp = datetime.now(UTC)
    monkeypatch.setattr(sponsor, "run_once", lambda *a, **kw: {"state": "not_entitled", "observed_at_utc": stamp.isoformat()})
    assert sponsor.main(["--root", str(root)]) == 2
    def wait(_root, result, delay, *, wake_if):
        assert result["state"] == "not_entitled" and delay > 0
        assert not wake_if()
        (tmp_path / "account_status.json").write_text(json.dumps({
            "tier": "SponsorPro", "observed_at_utc": (stamp + timedelta(seconds=1)).isoformat()}))
        assert wake_if()
        raise KeyboardInterrupt
    monkeypatch.setattr(sponsor, "wait_for_next_cycle", wait)
    assert sponsor.main(["--root", str(root), "--loop"]) == 130


def test_yahoo_declines_storage_before_symbol_precheck(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from downloader import download_yahoo_ohlcv as yahoo
    from downloader.common import run_source_cli
    from stockagent.data.working_parquet import SourceWorkingCapacityDeferred
    monkeypatch.setattr(yahoo, '_resolve_asset_output_dir', lambda *_: tmp_path)
    def refused(root):
        assert root == tmp_path
        raise SourceWorkingCapacityDeferred({'state':'deferred','volume':'E'})
    monkeypatch.setattr(yahoo, 'require_source_acquisition_capacity', refused)
    monkeypatch.setattr(yahoo, '_asset_output_is_bootstrap_empty', lambda *_: pytest.fail('started the symbol scan'))
    assert run_source_cli(lambda:yahoo._run_one_asset('us_stocks', SimpleNamespace())) == 75


def test_only_real_writer_contention_is_deferred():
    from downloader.common import run_source_cli
    from downloader.dataset_lock import DatasetLockPathChanged, DatasetLockTimeout
    def raise_error(error):
        raise error
    assert run_source_cli(lambda: raise_error(DatasetLockTimeout("busy"))) == 75
    with pytest.raises(DatasetLockPathChanged):
        run_source_cli(lambda: raise_error(DatasetLockPathChanged("replaced")))


@pytest.mark.parametrize("kind", ["capacity", "mount_probe"])
def test_midrun_local_failure_drains_pool_without_fabricating_per_symbol_results(kind):
    from downloader.common import run_parallel_tasks, run_source_cli
    from stockagent.data.working_parquet import SourceWorkingCapacityDeferred
    from stockagent.data_sync.workspace_volume import WorkspaceMountProbeTimeout
    visited = []
    finished = []
    def download(item):
        visited.append(item)
        if item == 2:
            if kind == "capacity":
                raise SourceWorkingCapacityDeferred({"state": "deferred"})
            raise WorkspaceMountProbeTimeout("findmnt", 15)
        return item
    result = run_source_cli(lambda: run_parallel_tasks(
        range(404), download, max_workers=1, desc="local fixture",
        on_error=lambda *_: pytest.fail("local deferral incorrectly counted as a symbol failure"),
        on_deferred=lambda: finished.append("deferred")))
    assert result == 75 and visited == [0, 1, 2] and finished == ["deferred"]


def test_completed_concurrent_sibling_is_recorded_before_final_deferral(monkeypatch):
    from concurrent.futures import Future
    from threading import Barrier, Event
    from downloader.common import run_parallel_tasks
    from stockagent.data.working_parquet import SourceWorkingCapacityDeferred

    started, drain = Barrier(2), Event()
    cancel = Future.cancel

    def signal_drain(future):
        drain.set()
        return cancel(future)

    def download(item):
        assert item < 2
        started.wait(timeout=5)
        if item == 0:
            raise SourceWorkingCapacityDeferred({"state": "deferred"})
        assert drain.wait(timeout=5)
        return item

    monkeypatch.setattr(Future, "cancel", signal_drain)
    observed = []
    with pytest.raises(SourceWorkingCapacityDeferred):
        run_parallel_tasks(range(5), download, max_workers=2, desc="fixture",
                           on_result=observed.append, on_deferred=lambda: observed.append("deferred"))
    assert observed == [1, "deferred"]


def test_deferred_full_minute_pass_rotates_whole_catalog_through_preflight(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from downloader.common import run_parallel_tasks
    from stockagent.data import working_parquet as working
    records = [SimpleNamespace(code=code) for code in "ABCDE"]
    calls = []
    def worker(record):
        calls.append(record.code)
        if record.code == "B":
            raise working.SourceWorkingCapacityDeferred({"reason": "namespace_lock_busy"})
        return record.code

    options = dict(max_workers=1, desc="minute", minute_capacity_report=tmp_path, resume_full_minute_pass=True)
    with pytest.raises(working.SourceWorkingCapacityDeferred):
        run_parallel_tasks(records, worker, **options)
    assert calls == ["A", "B"]
    monkeypatch.setattr(working, "admit_registered_source", lambda *_: {"state": "deferred"})
    with pytest.raises(working.SourceWorkingCapacityDeferred):
        working.require_source_acquisition_capacity(tmp_path)
    assert json.loads((tmp_path/"acquisition_capacity.json").read_bytes())["provider_calls"] == 0
    order = lambda record: record.code
    assert run_parallel_tasks(records, order, **options) == list("CDEAB")
    assert run_parallel_tasks(records[3:], order, **options) == list("DE")
    (tmp_path/"download_summary.json").write_text(json.dumps({
        "provider_scope_is_complete": True, "ended_at_utc": datetime.now(UTC).isoformat()}))
    assert run_parallel_tasks(records, order, **options) == list("ABCDE")


def test_capacity_wait_retains_completed_units_without_extrapolating_a_finish_time(tmp_path):
    from downloader.common import PersistentProgress
    from downloader.download_binance_perp_15m import _PipelineProgress
    now = datetime.now(UTC)
    standard_path, binance_path = tmp_path / "progress.json", tmp_path / "binance.json"
    regular = PersistentProgress(standard_path, label="market", total=4, unit="symbol", basis="fixture", started_at=now)
    venue = _PipelineProgress(binance_path, started_at=now, total_units=4)
    for writer, path in ((regular, standard_path), (venue, binance_path)):
        writer.update("candles", "updated")
        writer.finish(state="source_deferred")
        status = json.loads(path.read_text())
        assert (status["current"], status["total"], status["phase"]) == (1, 4, "waiting_for_admission")
        assert status["remaining_seconds"] is None and status["estimated_complete_at_utc"] is None


@pytest.mark.parametrize("owner", ["sponsor", "complement"])
def test_expired_token_is_retryable_and_does_not_poison_other_keys(tmp_path, owner):
    from contextlib import closing
    from downloader import download_finmind_complement as complement, download_finmind_sponsor as sponsor
    now = datetime.now(UTC)
    task = complement.Task("TaiwanOptionDaily", "", "2026-11-30", "day", 0, "pending")
    other = "2026-12-01"
    with closing(complement._db(tmp_path / "queue.sqlite3")) as db:
        complement._add_tasks(db, [(task.dataset, "", day, "day", 0) for day in (task.partition, other)])
        error = complement.SourceError("invalid_token", retry_after=60)
        fail = sponsor._fail if owner == "sponsor" else complement._save_failure
        fail(db, task, error, now)
        assert db.execute("SELECT partition,state,error_code FROM tasks ORDER BY partition").fetchall() == [
            (task.partition, "failed", "invalid_token"), (other, "pending", None)]


def test_idle_finmind_service_keeps_its_schedule_and_delegated_history_its_real_owner(tmp_path):
    from stockagent.live import data_monitor_dashboard as monitor
    now = datetime.now(UTC)
    path = tmp_path / "sponsor/status.json"
    path.parent.mkdir()
    path.write_text(json.dumps({"state": "current_queue", "tier": "SponsorPro", "observed_at_utc": now.isoformat()}))
    rows = {row["id"]: row for row in monitor._finmind_sponsor_sources(tmp_path, now=now, service={"active": True})}
    price = rows["finmind:sponsor:TaiwanStockPrice"]
    assert price["automation_eligible"] and monitor._profile_for_row(price)["service_keys"] == ("finmind_sponsor",)
    alias = rows["finmind:sponsor:TaiwanOptionFinalSettlementPrice"]
    assert alias["registry_alias"] and not alias["automation_eligible"]
    assert monitor._profile_for_row(alias)["service_keys"] == ("finmind_complement",)
