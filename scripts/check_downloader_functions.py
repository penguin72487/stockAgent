#!/usr/bin/env python3
"""Inventory downloader entry points and check software, current owners and actual local data.

The check never starts a collector or consumes provider quota. Each invocation has
its own evidence directory. Exit 1 means a failed check, 2 means evidence is
incomplete or a registered active endpoint is blocked, 0 means the checks passed.
"""
from __future__ import annotations

import argparse
import ast
from collections import Counter
from contextlib import closing
import csv
from datetime import UTC, datetime
import json
import math
import os
from pathlib import Path
import re
import shlex
import sqlite3
import stat
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json, sha256_file
from scripts import audit_downloader_contracts as audit
from scripts import export_data_acquisition_inventory as inventory


# Each named suite exercises a behavior through its normal entry points or a
# controlled provider response. These results are separate from today's source evidence.
CAPABILITIES = {
    "登錄、憑證與執行者": "data_credentials_audit acquisition_policy downloader_contract_audit",
    "發布時鐘、追新與保留額度": "tw_public_publication_schedule finmind_scheduling finlab_release_gate",
    "共享限流、重試與故障隔離": "downloader_rate_limits finmind_retry_policy bybit_client_retry downloader_function_checks",
    "傳輸、寫入、完整性與恢復": (
        "downloader_shared_primitives working_parquet partitioned_parquet downloader_integrity_repair "
        "workspace_volume service_storage_layout boot_recovery_audit source_event_recovery"
    ),
    "排程傳遞、收據與進度": "registered_runtime_logs write_downloader_step_receipt downloader_common_progress downloader_status",
    "FinLab 一般表、分鐘、逐筆與估時": "finlab_history finlab_intraday finlab_tick_eta finlab_transport finlab_workload",
    "FinMind 免費、補缺、Sponsor 與批次": "finmind_free finmind_complement finmind_sponsor finmind_json_pipeline",
    "TEJ 試用 API、Smart Wizard 與復原": (
        "tej_api_trial tej_smart_wizard_export tej_self_healing tej_scheduler tej_dashboard_gateway"
    ),
    "永豐歷史、串流與盤後回補": "shioaji_historical_market_data shioaji_tw_minute_kbars shioaji_us_history shioaji_sdk_maintenance shioaji_schedule",
    "台股官方檔、ETF、分頁與解析": "tw_public_official_catalogs tw_public_data_downloader tw_research_etf_holdings",
    "期交所目錄、行情與結算": "taifex_public_history taifex_openapi_catalog taifex_futures_final_settlement_history tw_futures_portfolio_daily",
    "交易所行情、歸屬、資金費率與訓練輸出": (
        "binance_perp_15m bybit_historical_instrument_selection crypto_perpetual_daily "
        "crypto_exchange_scope crypto_training_inventory refresh_crypto_training_dataset "
        "materialize_ohlcv_daily materialize_ohlcv_lock materialize_ohlcv_refresh_contract"
    ),
    "Yahoo、外匯、宏觀與公開資料": "downloader_yahoo_state frankfurter_head_coverage fred_crypto_macro_vintages public_economic_history free_public_context keyed_public_catalogs",
    "OpenBB、Coin Metrics、Dune 與 ETF 發行商": "openbb_archive_downloader openbb_public_priority coinmetrics_community crypto_dune_etf_history",
    "新聞發現、去重、全文與來源協調": "news_fulltext news_provider_cooperation",
    "發布、查詢與面板一致性": (
        "publish_data_releases data_monitor_api_contract data_monitor_dashboard data_monitor_inventory "
        "bar_inventory incremental_date_groups"
    ),
    "開機還原與來源索引": (
        "boot_recovery_audit monitor_source_daemon monitor_source_event_workflow monitor_record_events source_event_bootstrap "
        "source_event_mounts service_storage_layout"
    ),
}

PROVIDER_SCOPES = ("shioaji", "finlab", "finmind")
PROVIDER_SHARED_SUITES = {
    "acquisition_policy", "downloader_rate_limits", "downloader_function_checks",
    "working_parquet", "tw_public_publication_schedule", "acquisition_capacity_sampler",
}


def provider_matches(label, providers):
    return any(name in str(label).casefold() for name in providers)


def related_suites(root):
    """Include the maintained tests that directly import any registered collector."""
    collectors = [p for p in audit.discover_python_entrypoints(root)
                  if p.parent == root / "downloader" or p.name.startswith(("download_", "fetch_", "stage_tw_etf_", "stage_yuanta_etf_"))]
    modules = {p.relative_to(root).with_suffix("").as_posix().replace("/", ".") for p in collectors}
    modules.update(p.stem for p in collectors if p.stem.startswith(("download_", "fetch_", "stage_")))
    suites = {suite for names in CAPABILITIES.values() for suite in names.split()}
    for path in sorted((root / "test").glob("test_*.py")):
        tree = ast.parse(path.read_bytes(), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                names = [node.module or "", *(f"{node.module}.{n.name}" for n in node.names)]
            elif isinstance(node, ast.Import):
                names = [n.name for n in node.names]
            else:
                continue
            if modules.intersection(names):
                suites.add(path.stem[5:])
                break
    return suites


def pytest_configure(config):
    """Optional pytest plugin. Record observed Python calls without tracing every line."""
    destination = os.environ.get("STOCKAGENT_DOWNLOADER_CALL_REPORT")
    monitor = getattr(sys, "monitoring", None)
    if not destination or monitor is None:
        return
    tool_id = next((n for n in range(6) if monitor.get_tool(n) is None), None)
    if tool_id is None:
        return
    calls = set()
    prefix = str(ROOT) + os.sep
    def started(code, offset):
        if code.co_filename.startswith(prefix):
            calls.add((code.co_filename[len(prefix):], code.co_qualname.replace(".<locals>.", ".")))
        return monitor.DISABLE
    monitor.use_tool_id(tool_id, "downloader_function_inventory")
    monitor.register_callback(tool_id, monitor.events.PY_START, started)
    monitor.set_events(tool_id, monitor.events.PY_START)
    def finish():
        monitor.set_events(tool_id, 0)
        monitor.register_callback(tool_id, monitor.events.PY_START, None)
        monitor.free_tool_id(tool_id)
        atomic_write_json(Path(destination), sorted(calls))
    config.add_cleanup(finish)

MARKET_SAMPLES = {
    "Binance 日線": "data_binance/daily/BTCUSDT_features.parquet",
    "Bybit 日線": "data_bybit/daily/BTCUSDT_features.parquet",
    "Bybit 資金費率": "data_bybit/funding/BTCUSDT_funding.parquet",
    "Bybit FETUSDT 增量費率": "data_bybit/funding/FETUSDT_funding.parquet",
    "OKX 日線": "data_okx/daily/BTCUSDTSWAP_features.parquet",
    "Frankfurter": "data_forex_frankfurter/EURUSD_features.parquet",
    "Coin Metrics": "data_coinmetrics_community/assets/btc_features.parquet",
    "TWSE 違約交割": "data_tw_public/twse_settlement_default_history.parquet",
    "TPEx 違約交割": "data_tw_public/tpex_settlement_default_history.parquet",
    "TPEx 定期定額": "data_tw_public/tpex_recurring_investment_rank.parquet",
    "TAIFEX": "data_taifex_public_history/normalized/institutional_futures.parquet",
    "ETF 發行商": "data_crypto_etf/normalized/issuer_daily_fund_metrics.parquet",
    "Yahoo 日線": "data_yahoo/us_stocks/AAPL_features.parquet",
}

ADDITIONAL_OWNERS = {
    "workspace_mount": ("stockagent-e-workspace-mount.service", None),
    "workspace_source_handoff": ("stockagent-workspace-source-handoff-boot.service", None),
    "monitor_source_events": ("stockagent-monitor-source-events.service", None),
    "finmind_quota": ("stockagent-finmind-quota-snapshot.service", "stockagent-finmind-quota-snapshot.timer"),
    "finmind_announcements": ("stockagent-finmind-announcements.service", "stockagent-finmind-announcements.timer"),
    "finmind_source_audit": ("stockagent-finmind-source-audit.service", "stockagent-finmind-source-audit.timer"),
    "finlab_quota": ("stockagent-finlab-quota-snapshot.service", "stockagent-finlab-quota-snapshot.timer"),
    "finlab_workload": ("stockagent-finlab-workload.service", "stockagent-finlab-workload.timer"),
    "openbb_archive": ("stockagent-openbb-archive.service", "stockagent-openbb-archive.timer"),
    "bybit_training_refresh": ("stockagent-crypto-training-refresh.service", "stockagent-crypto-training-refresh.timer"),
}

_DATA_ENV_PATH = re.compile(r"(?:^|/)\.env(?:\.[\w-]+)?(?=$|[\s}])")
_SHELL_VARIABLE = re.compile(r"\$(?:\{([A-Za-z_][A-Za-z0-9_]*)[^}]*\}|([A-Za-z_][A-Za-z0-9_]*))")


def shared_dotenv_sources(source):
    """Find shell evaluation of repository dotenv files, including simple path aliases."""
    data_aliases = set()
    for number, line in enumerate(source.splitlines(), 1):
        lexer = shlex.shlex(line, posix=True, punctuation_chars=";&|()")
        lexer.whitespace_split = True
        try:
            parts = list(lexer)
        except ValueError:
            continue  # bash -n separately checks the complete script, including multiline syntax.
        for index, part in enumerate(parts):
            name, separator, value = part.partition('=')
            variables = {a or b for a, b in _SHELL_VARIABLE.findall(value if separator else part)}
            uses_dotenv = bool(_DATA_ENV_PATH.search(value if separator else part) or variables & data_aliases)
            if separator and name.isidentifier():
                if uses_dotenv:
                    data_aliases.add(name)
                else:
                    data_aliases.discard(name)
            if (uses_dotenv and index and parts[index - 1] in ('source', '.')
                    and (index == 1 or parts[index - 2] in {';', '&&', '||', '&', '|', 'then', 'do', 'else', 'if', '{'})):
                yield number


def shell_checks(path, root):
    program = path.relative_to(root).as_posix()
    try:
        result = subprocess.run(["bash", "-n", str(path)], capture_output=True, timeout=5,
                                env={"PATH": os.defpath, "LC_ALL": "C"})
    except (OSError, subprocess.SubprocessError) as error:
        return [{"program": program, "state": "unverified", "reason": type(error).__name__, "line": None}]
    if result.returncode:
        return [{"program": program, "state": "failed", "reason": "bash_syntax", "line": None}]
    unsafe = [{"program": program, "state": "failed", "reason": "dotenv_executed_as_shell", "line": line}
              for line in shared_dotenv_sources(path.read_text(encoding="utf-8-sig"))]
    return unsafe or [{"program": program, "state": "passed", "reason": "bash_syntax_and_dotenv_scan", "line": None}]


def _observed_clock(value):
    try:
        stamp = datetime.fromisoformat(value)
        return stamp if stamp.tzinfo is not None else None
    except (ValueError, TypeError):
        return None


def monotonic_us(row, key):
    value = row.get(key, "")
    return int(value) if isinstance(value, str) and value.isascii() and value.isdecimal() else 0


def dependency_failures(unit_names):
    """Read only PID 1's structured dependency failures in this userspace."""
    if not unit_names:
        return {}
    userspace_stamp = subprocess.check_output(
        ["systemctl", "show", "--property=UserspaceTimestampMonotonic", "--value"], text=True, timeout=5,
    ).strip()
    if not userspace_stamp.isdecimal() or int(userspace_stamp) <= 0:
        raise ValueError("systemd userspace start unavailable")
    boot_started = int(userspace_stamp)
    records = subprocess.check_output([
        "journalctl", "--boot", "--no-pager", "--output=json", "--output-fields=UNIT",
        "_PID=1", "JOB_TYPE=start", "JOB_RESULT=dependency", *(f"UNIT={name}" for name in sorted(unit_names)),
    ], text=True, timeout=10)
    latest = {}
    for line in records.splitlines():
        row = json.loads(line)
        unit = row.get("UNIT")
        seen = monotonic_us(row, "__MONOTONIC_TIMESTAMP")
        if unit in unit_names and seen >= boot_started:
            latest[unit] = max(latest.get(unit, 0), seen)
    return latest


def owner_service_check(unit, timer=None, dependency_failed_at=0):
    """Audit invocation evidence independently of the dashboard's provider status."""
    if unit.get('LoadState') != 'loaded':
        return 'unverified', 'service_unavailable'
    activity, substate = unit.get('ActiveState'), unit.get('SubState')
    if unit.get('ExecMainStatus') == '75' and activity in {'failed', 'inactive', 'activating'}:
        return 'deferred', 'temporary_owner_admission'
    if (unit.get('Id') == 'stockagent-crypto-training-refresh.service'
            and substate == 'auto-restart' and unit.get('ExecMainStatus') == '79'):
        return 'deferred', 'source_refresh_retry_scheduled'
    if activity in {'inactive', 'failed'} and monotonic_us(unit, 'Job') > 0:
        return 'unverified', 'waiting_on_queued_job'
    if activity == 'inactive' and unit.get('Result') == 'exec-condition':
        return 'deferred', 'service_condition'
    if activity == 'failed' or substate == 'auto-restart':
        return 'failed', 'service_restarting' if substate == 'auto-restart' else 'service_failed'
    if activity == 'active':
        return 'observed', 'service_active'
    if activity == 'activating':
        return 'unverified', 'service_starting'
    last_run_mono = max(monotonic_us(unit, key) for key in (
        'ExecMainStartTimestampMonotonic', 'ExecMainExitTimestampMonotonic'))
    if dependency_failed_at > last_run_mono:
        return 'failed', 'start_job_dependency_failure'
    if timer is not None:
        if timer.get('LoadState') != 'loaded' or timer.get('ActiveState') != 'active':
            return 'unverified', 'timer_unavailable'
        if timer.get('SubState') == 'elapsed' and not any(
            timer.get(key) not in {None, '', '0', 'infinity', 'n/a'}
            for key in ('NextElapseUSecRealtime', 'NextElapseUSecMonotonic')
        ):
            return 'unverified', 'timer_has_no_next_trigger'
        trigger = _observed_clock(timer.get('LastTriggerUSec'))
        if 'LastTriggerUSecMonotonic' in timer:
            trigger_mono = monotonic_us(timer, 'LastTriggerUSecMonotonic')
            if trigger_mono > last_run_mono:
                return 'unverified', 'timer_trigger_without_later_owner_run'
            # systemctl can pretty-print a timer's nonzero monotonic clock as
            # a duration, even with --timestamp=unix. Its zero is the sentinel.
            if not trigger_mono and timer['LastTriggerUSecMonotonic'] not in {'', '0', 'n/a', None}:
                last_run = [_observed_clock(unit.get(key)) for key in ('ExecMainStartTimestamp', 'ExecMainExitTimestamp')]
                if trigger and all(not stamp or stamp < trigger for stamp in last_run):
                    return 'unverified', 'timer_trigger_without_later_owner_run'
            if not last_run_mono:
                return 'unverified', 'persisted_timer_stamp_without_current_run' if trigger else 'awaiting_first_owner_run'
            return 'observed', 'timer_active'
        last_run = [_observed_clock(unit.get(key)) for key in ('ExecMainStartTimestamp', 'ExecMainExitTimestamp')]
        if trigger and all(not stamp or stamp < trigger for stamp in last_run):
            return 'unverified', 'timer_trigger_without_later_owner_run'
        return 'observed', 'timer_active'
    if unit.get('ExecMainStatus') == '0' and _observed_clock(unit.get('ExecMainExitTimestamp')):
        return 'observed', 'previous_invocation_exited'
    return 'unverified', 'owner_has_no_current_invocation_evidence'


def bybit_refresh_receipt_check(receipt, latest_start):
    """A successful systemd exit can carry an explicit source deferral."""
    started = _observed_clock(receipt.get('started_at_utc'))
    earliest = _observed_clock(latest_start)
    if started is None or earliest is None or started < earliest:
        return None
    outcome = receipt.get('state')
    if isinstance(outcome, str) and (outcome.startswith('deferred_') or outcome == 'capacity_deferred'):
        return 'deferred', outcome
    if outcome == 'needs_reconciliation':
        return 'unverified', 'publication_requires_reconciliation'
    return None


def openbb_compaction_receipt_check(receipt, latest_start):
    started = _observed_clock(receipt.get('started_at_utc'))
    finished = _observed_clock(receipt.get('finished_at_utc'))
    earliest = _observed_clock(latest_start)
    if (receipt.get('event') != 'openbb_l1_compaction_attempt' or receipt.get('mode') != 'compact'
            or not all((started, finished, earliest)) or not earliest <= started <= finished):
        return 'unverified', 'no_current_compaction_receipt'
    state = receipt.get('state')
    if state == 'deferred':
        return 'deferred', 'compaction_' + str(receipt.get('reason') or 'waiting')
    if state == 'completed_with_deferred_segments':
        return 'deferred', 'compaction_has_deferred_segments'
    if state in {'failed', 'interrupted', 'completed_with_failures'}:
        return 'failed', 'compaction_' + state
    if state != 'completed' or receipt.get('publication_stage') != 'status_published':
        return 'unverified', 'compaction_publication_unverified'
    return None


def function_rows(path: Path, root: Path):
    relative = path.relative_to(root).as_posix()
    source = path.read_text(encoding="utf-8-sig")
    def entry(kind, name, line, description=""):
        return dict(program=relative, kind=kind, name=name, line=line, description=description)
    if path.suffix == ".py":
        tree = ast.parse(source, filename=relative)
        def walk(node, parent=""):
            for child in ast.iter_child_nodes(node):
                scope = parent
                if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    scope = f"{parent}.{child.name}" if parent else child.name
                    doc = (ast.get_docstring(child) or "").splitlines()
                    yield entry(type(child).__name__, scope, child.lineno, doc[0] if doc else "")
                elif isinstance(child, ast.Call) and isinstance(child.func, ast.Attribute) and child.func.attr == "add_argument":
                    for arg in child.args:
                        if isinstance(arg, ast.Constant) and isinstance(arg.value, str) and arg.value.startswith("-"):
                            yield entry("cli_option", arg.value, child.lineno)
                yield from walk(child, scope)
        yield from walk(tree)
    else:
        pattern = (r"^\s*function\s+([\w-]+)\b" if path.suffix == ".ps1" else
                   r"^\s*(?:function\s+([\w-]+)\b|([\w-]+)\s*\(\s*\)\s*\{)")
        for number, line in enumerate(source.splitlines(), 1):
            match = re.match(pattern, line, re.IGNORECASE if path.suffix == ".ps1" else 0)
            if match:
                yield entry("function", next(x for x in match.groups() if x), number)


def snapshot_checks(snapshot, now, max_age):
    from stockagent.live.data_monitor_dashboard import _monitor_integrity_checks
    rows = snapshot.get("sources")
    summary = snapshot.get("summary") or {}
    if not isinstance(rows, list) or not rows or any(not isinstance(row, dict) or not row.get("id") for row in rows):
        return {"source_registry": "failed"}
    stamp = datetime.fromisoformat(snapshot["generated_at_utc"].replace("Z", "+00:00"))
    age = (now - stamp).total_seconds()
    counts = _monitor_integrity_checks(rows, active_data_endpoints=summary["active_data_endpoints"])["checks"]
    counts["registered_count_mismatch"] = int(summary.get("registered_items") != len(rows))
    counts["invalid_ordered_date_bounds"] = sum(
        bool(first and last and str(first)[:10] > str(last)[:10])
        for row in rows for stats in [row.get("record_stats") or {}]
        for first, last in [(stats.get("first"), stats.get("last"))]
        if re.match(r"^\d{4}-\d{2}-\d{2}", str(first)) and re.match(r"^\d{4}-\d{2}-\d{2}", str(last)))
    checks = {key: "failed" if count else "passed" for key, count in counts.items()}
    checks["snapshot_clock"] = "passed" if -5 <= age <= max_age else "unverified"
    record = snapshot.get("record_inventory_progress") or {}
    if str(record.get("state") or "").startswith("retained_"):
        checks["record_inventory_observation"] = "deferred"
        checks["registry_observation"] = (
            "deferred" if _observed_clock(record.get("last_verified_snapshot_at_utc")) else "unverified")
    freshness = ((snapshot.get("bar_inventory") or {}).get("collection") or {}).get("freshness")
    if isinstance(freshness, dict):
        checks["bar_inventory_observation"] = "passed" if freshness.get("fresh") is True else "unverified"
    return checks


def workspace_checks():
    """Read the enrolled mount and the current alias identities without starting an owner."""
    from stockagent.data_sync import provider_workspace, workspace_source_handoff, workspace_volume
    from stockagent.data_sync.desync_snapshots import SnapshotError

    checks = {"workspace_mount": "passed", "workspace_source_aliases": "unverified"}
    try:
        workspace_volume.check()
    except SnapshotError as error:
        return {**checks, "workspace_mount": "failed"}, [], str(error)
    except (OSError, subprocess.SubprocessError, ValueError) as error:
        return {**checks, "workspace_mount": "unverified"}, [], type(error).__name__

    rows = []
    for name in workspace_source_handoff.registered_names():
        try:
            with workspace_source_handoff.selected_source(name):
                journal = workspace_source_handoff.read_journal()
                if journal is None:
                    continue
                if journal["state"] != "active":
                    state, reason = "deferred", journal["state"]
                elif provider_workspace.exact_mount(
                        workspace_source_handoff._scope().source, Path(journal["destination"])):
                    state, reason = "passed", "alias_identity_matched"
                else:
                    state, reason = "failed", "alias_missing_or_changed"
        except (OSError, RuntimeError, ValueError, KeyError, TypeError) as error:
            state, reason = "failed", type(error).__name__
        rows.append({"source": name, "state": state, "reason": reason})
    states = {row["state"] for row in rows}
    checks["workspace_source_aliases"] = next(
        (state for state in ("failed", "deferred", "passed") if state in states), "unverified")
    return checks, rows, None


def crypto_lock_owners(root):
    """Attribute live acquisition locks using their current device and inode."""
    from stockagent.data_sync.kernel_locks import exclusive_flock_owner

    paths = [f"data_{provider}/1m/.download.lock" for provider in ("binance", "okx", "bybit")]
    paths.append("artifacts/daily_downloader/bybit_source_publish.lock")
    with Path("/proc/locks").open(encoding="ascii") as stream:
        table = stream.read(4 * 1024**2 + 1)
    if len(table) > 4 * 1024**2:
        raise ValueError("kernel lock observation exceeded its read budget")
    rows = []
    for name in paths:
        path = root / name
        try:
            info = path.lstat()
        except FileNotFoundError:
            continue
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            rows.append({"path": name, "state": "unverified"})
            continue
        pid = exclusive_flock_owner(table, (os.major(info.st_dev), os.minor(info.st_dev)), info.st_ino)
        unit = None
        if pid is not None:
            try:
                groups = Path(f"/proc/{pid}/cgroup").read_text().splitlines()
                unit = next((part for group in groups for part in group.split("/")
                             if part.startswith("stockagent-") and part.endswith(".service")), None)
            except OSError:
                pass
        rows.append({"path": name, "state": "held" if pid is not None else "no_exclusive_owner_observed",
                     "owner_pid": pid, "owner_unit": unit})
    return rows


def read_market(path):
    from stockagent.data.partitioned_parquet import ParquetSource, source_exists
    if not source_exists(path):
        return {"state": "unverified", "reason": "source_not_materialized"}
    with ParquetSource(path, verify_cache=False) as source:
        if not source.rows or not source.schema.names:
            return {"state": "failed", "reason": "empty_expected_nonempty_sample"}
        tail = source.table(tail_rows=1, columns=[source.schema.names[0]])
        return {"state": "passed" if tail.num_rows == 1 else "failed", "rows": source.rows,
                "sha256": source.byte_sha256 or sha256_file(source.path),
                "members": len(source.members), "basis": "physical_hash_footer_and_decoded_tail"}


def receipt_readback(base, pattern):
    from downloader.parquet_integrity import parquet_receipt_error
    # Restrict the query to an identified receipt family. Empty source responses
    # do not stand in for a non-empty physical sample.
    for path in sorted(base.glob(pattern), reverse=True):
        receipt = json.loads(path.read_text())
        if type(receipt.get("rows")) is not int or receipt["rows"] <= 0:
            continue
        error = parquet_receipt_error(base, receipt, verify_hash=True)
        return {"state": "failed" if error else "passed", "reason": error, "rows": receipt["rows"],
                "receipt": str(path.relative_to(base)), "sha256": receipt.get("sha256"),
                "basis": "native_receipt_sha256_and_row_count"}
    return {"state": "unverified", "reason": "no_nonempty_receipt"}


def tej_readback(base):
    from stockagent.live.tej_dashboard import _read
    import pyarrow.parquet as pq
    with closing(_read(base)) as db:
        task = db.execute("SELECT task_id,actual_rows,receipt_path FROM tasks WHERE state='complete' "
                          "AND actual_rows>0 LIMIT 1").fetchone()
    if task is None:
        return {"state": "unverified", "reason": "no_nonempty_completed_task"}
    def member(relative):
        path = (base / relative).resolve(strict=True)
        if not path.is_relative_to(base.resolve()):
            raise ValueError("outside_tej_root")
        return path
    receipt = json.loads(member(task["receipt_path"]).read_text())
    raw_hash = sha256_file(member(receipt["raw_path"]))
    path = member(receipt["parquet_path"])
    file_hash = sha256_file(path)
    with pq.ParquetFile(path) as table:
        rows = table.metadata.num_rows
    match = (task["task_id"] == receipt["task_id"] and rows == receipt["exported_rows"] == task["actual_rows"]
             and raw_hash == receipt["raw_sha256"] and file_hash == receipt["parquet_sha256"])
    return {"state": "passed" if match else "failed", "rows": rows, "receipt": task["receipt_path"],
            "sha256": file_hash, "basis": "native_task_receipt_raw_and_parquet"}


def shioaji_readback(base):
    from datetime import date
    from downloader.download_shioaji_tw_minute_kbars import minute_receipt_valid
    directory = base / "minute_chunks/2330"
    for path in sorted(directory.glob("*.receipt.json"), reverse=True):
        receipt = json.loads(path.read_bytes())
        if not receipt.get("rows"):
            continue
        first, last = path.name.removesuffix(".receipt.json").split("_")
        valid = minute_receipt_valid(path, symbol="2330", start=date.fromisoformat(first), end=date.fromisoformat(last))
        return {"state": "passed" if valid else "failed", "rows": receipt["rows"], "receipt": str(path.relative_to(base)),
                "sha256": (receipt.get("output_receipt") or {}).get("sha256"), "basis": "native_symbol_date_and_content_validation"}
    return {"state": "unverified", "reason": "no_nonempty_receipt"}


def shioaji_us_readback(base, kind):
    from downloader.download_shioaji_us_history import retained_page

    database = base / "history.sqlite3"
    if not database.is_file():
        return {"state": "unverified", "reason": "awaiting_first_us_history_run"}
    with closing(sqlite3.connect(f"{database.resolve().as_uri()}?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        kinds = ("ticks",) if kind == "ticks" else ("regular", "kbars", "extended")
        placeholders = ",".join("?" for _ in kinds)
        row = db.execute(
            f"""SELECT w.*,p.offset AS p_offset,p.sum_rows,p.sha,p.receipt
            FROM (SELECT work_id,offset,rows AS sum_rows,sha,receipt,rowid AS serial FROM pages WHERE rows>0) p
            JOIN work w ON w.id=p.work_id WHERE w.kind IN ({placeholders}) ORDER BY p.serial DESC LIMIT 1""",
            kinds,
        ).fetchone()
        if row is None:
            return {"state": "unverified", "reason": "awaiting_nonempty_us_page"}
        task = dict(row, offset=row["p_offset"])
        receipt = retained_page(base, task, verify_stored=True)
        valid = (
            receipt is not None
            and row["sum_rows"] == receipt["rows"]
            and any(f["role"] == "source" and f["sha256"] == row["sha"] for f in receipt["files"])
        )
        return {
            "state": "passed" if valid else "failed",
            "rows": row["sum_rows"],
            "receipt": row["receipt"],
            "sha256": row["sha"],
            "basis": "native_us_page_row_count_and_sha256",
        }


def finlab_intraday_readback(root, kind):
    from scripts.audit_finlab_runtime import verify_recent_partitions

    samples = verify_recent_partitions(root, 3, kind=kind)
    return {"state": ("unverified" if not samples else
                      "passed" if all(row["accepted"] for row in samples) else "failed"),
            "samples": samples, "basis": "native_partition_receipt_hash_rows_and_semantics"}


def shioaji_history_readback(base, asset, code, kind):
    import pyarrow.parquet as pq
    from downloader.download_shioaji_historical_market_data import _valid_receipt

    for path in sorted((base / "contracts" / asset / code / kind).glob("*/receipt.json"), reverse=True):
        receipt = json.loads(path.read_bytes())
        if not receipt.get("rows") or receipt.get("session_finalized") is False:
            continue
        table = path.with_name("data.parquet")
        valid = _valid_receipt(path, table, method=kind, code=code)
        accepted = bool(valid and pq.read_metadata(table).num_rows == receipt["rows"])
        return {"state": "passed" if accepted else "failed", "rows": receipt["rows"],
                "sha256": receipt.get("sha256"), "receipt": str(path.relative_to(base)),
                "basis": "native_symbol_date_hash_and_rows"}
    return {"state": "unverified", "reason": "no_nonempty_receipt"}


def physical_checks(root, providers=()):
    tasks = [(name, "", read_market, (root / path,)) for name, path in MARKET_SAMPLES.items()]
    for name, provider, directory, pattern in [
        ("FinLab", "finlab", "data_finlab", "receipts/monthly_revenue-*.json"),
        ("FinMind Free", "finmind", "data_finmind", "receipts/TaiwanStockInfoWithWarrant/*.json"),
        ("FinMind Complement", "finmind", "data_finmind/complement", "receipts/GoldPrice/all/*.json"),
        ("FinMind Sponsor 歷史", "finmind", "data_finmind/sponsor", "receipts/TaiwanOptionDaily/all/*.json"),
    ]:
        tasks.append((name, provider, receipt_readback, (root / directory, pattern)))
    tasks.append(("TEJ Smart Wizard", "", tej_readback, (root / "data_tej",)))
    tasks.append(("永豐台股分鐘", "shioaji", shioaji_readback, (root / "data_tw_minute/shioaji_1m",)))
    for kind in ("kbars","ticks"):
        tasks.append((f"永豐美股 {kind}", "shioaji", shioaji_us_readback, (root / "data_us_shioaji", kind)))
    if providers:
        tasks.append(("FinLab 台股日行情", "finlab", receipt_readback,
                      (root / "data_finlab", "receipts/price-*.json")))
        for kind in ("tw_minute", "tw_tick"):
            tasks.append((f"FinLab {kind}", "finlab", finlab_intraday_readback, (root, kind)))
        for label, asset, code in (("期貨", "futures", "TXFL6"), ("指數", "index", "IR0001"),
                                   ("選擇權", "options", "TXO42800W6")):
            for kind in ("kbars", "ticks"):
                tasks.append((f"永豐{label} {kind}", "shioaji", shioaji_history_readback,
                              (root / "data_tw_shioaji_history", asset, code, kind)))
    results = []
    for name, provider, function, args in tasks:
        if providers and provider not in providers:
            continue
        try:
            result = function(*args)
        except sqlite3.OperationalError as error:
            code = getattr(error, "sqlite_errorcode", None)
            transient = code in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_INTERRUPT}
            result = {"state": "unverified" if transient else "failed", "reason": getattr(error, "sqlite_errorname", "OperationalError")}
        except (FileNotFoundError, PermissionError) as error:
            result = {"state": "unverified", "reason": type(error).__name__}
        except Exception as error:
            result = {"state": "failed", "reason": type(error).__name__}
        results.append({"source": name, "provider_scope": provider, **result})
    return results


def provider_observations(root, providers):
    """Read bounded native receipts independently of the projected panel."""
    sources = (
        ("shioaji", "台股分鐘", "data_tw_minute/shioaji_1m/latest_run_summary.json",
         "end_date api_requests_started_this_run selected_symbols reported_symbols stopped_for_traffic "
         "traffic_sample_unavailable traffic_used_bytes traffic_limit_bytes stopped_for_schedule "
         "observed_request_start_rps scheduled_stop_at fatal_error"),
        ("shioaji", "台股分鐘驗收", "data_tw_minute/shioaji_1m/download_summary.json",
         "end_date complete_symbols complete_with_source_gap_symbols contract_unavailable_symbols selected_symbols"),
        ("shioaji", "期權及指數", "data_tw_shioaji_history/summary.json",
         "completed_session pending_queries provider_unavailable_contracts positive_activity_empty_queries "
         "resolved_kbar_chunks resolved_tick_dates traffic_used_bytes traffic_limit_bytes traffic_observed_at_utc"),
        ("shioaji", "期權及指數排程", "artifacts/data_repair/shioaji_historical_market_data/scheduler.json",
         "reason next_attempt_at_utc wait_seconds"),
        ("shioaji", "連續期貨排程", "artifacts/data_repair/shioaji_futures_history/scheduler.json",
         "reason next_attempt_at_utc wait_seconds"),
        ("shioaji", "美股", "artifacts/data_repair/shioaji_us_history/scheduler.json",
         "history_start reason next_check_at_utc next_eligible_timer_at_utc capacity provider_calls market_data_response_verified"),
        ("shioaji", "美股舊登入紀錄（非行情證據）", "artifacts/data_repair/shioaji_us_history/marketdata_access.json",
         "read_only market_data_response_verified"),
        ("finlab", "帳戶配額", "artifacts/live/finlab/quota_latest.json",
         "account_role limit_mb used_mb remaining_mb reset_at_utc next_expected_reset_at_utc"),
        ("finlab", "寫入調度", "artifacts/live/finlab/dispatch_capacity.json",
         "reason available_bytes required_bytes data_paths_removed"),
        ("finlab", "一般表", "data_finlab/core_acquisition_status.json",
         "required_pending required_blocked catalog_keys general_catalog_keys general_missing_receipts "
         "unresolved_source_empty_keys actionable_pending"),
        ("finlab", "分鐘及逐筆", "data_finlab/intraday/market_status.json",
         "by_kind completion_eta completion_eta_reason"),
        ("finlab", "下載估時", "artifacts/live/finlab/workload_latest.json",
         "all_data_finish_at_utc all_data_finish_reason stages"),
        ("finmind", "帳戶配額", "data_finmind/account_status.json",
         "tier official_requests_per_hour provider_used_in_hour"),
        ("finmind", "免費", "data_finmind/status.json",
         "pending_session_day_tasks requests_this_process capacity_admission"),
        ("finmind", "補缺", "data_finmind/complement/status.json",
         "requests_this_process capacity_admission next_check_at_utc"),
        ("finmind", "Sponsor", "data_finmind/sponsor/status.json",
         "requests_this_process capacity_admission next_check_at_utc"),
        ("finmind", "排程及估時", "data_finmind/health_status.json",
         "issues outstanding scenarios registered_datasets workload_at_utc"),
        ("finmind", "公告", "data_finmind/announcements/monitor_status.json",
         "latest_notice_date repair_scope_count next_check_taipei data_api_requests"),
        ("finmind", "驗證", "artifacts/data_quality/finmind_sponsor_source_audit/latest.json",
         "first_date last_date exact_symbol_date_pairs close_mismatches volume_mismatches missing_in_finmind"),
    )
    rows = []
    for provider, stage, path, keys in sources:
        if provider not in providers:
            continue
        try:
            data = inventory.read_object(root / path)
        except (OSError, ValueError):
            data = {"state": "invalid_receipt"}
        observed = next((data[key] for key in ("observed_at_utc", "checked_at_utc", "generated_at_utc",
                                                "written_at_utc") if data.get(key)), None)
        rows.append({"provider": provider, "stage": stage, "receipt": path, "observed_at_utc": observed,
                     "state": data.get("state") or ("observed" if observed else "unverified"),
                     "evidence": {key: data[key] for key in keys.split() if key in data}})
    return rows


def provider_quota_checks(observations, now):
    """A stale cached account value cannot establish the current dispatch budget."""
    checks = {}
    for row in observations:
        provider = row["provider"]
        if row["stage"] != "帳戶配額" or provider not in {"finlab", "finmind"}:
            continue
        name = f"{provider}_current_account_quota"
        checks[name] = "unverified"
        at = _observed_clock(row["observed_at_utc"])
        if at is None or not -5 <= (now - at).total_seconds() <= 180:
            continue
        evidence = row["evidence"]
        if provider == "finlab":
            limit, used, remaining = (evidence.get(key) for key in ("limit_mb", "used_mb", "remaining_mb"))
            cells = (limit, used, remaining)
            if (all(type(value) in {float, int} and math.isfinite(value) and value >= 0 for value in cells)
                    and limit > 0 and math.isclose(remaining, max(0, limit - used), abs_tol=0.01)):
                checks[name] = "passed"
        else:
            limit, used = (evidence.get(key) for key in ("official_requests_per_hour", "provider_used_in_hour"))
            if type(limit) is int and limit > 0 and type(used) is int and used >= 0:
                checks[name] = "passed"
    return checks


def test_results(xml: Path):
    groups = {}
    if xml.is_file():
        for case in ET.parse(xml).iter("testcase"):
            module = case.get("classname", "").split(".")
            name = next((part[5:] for part in module if part.startswith("test_")), "")
            outcome = next((tag for tag in ("failure", "error", "skipped") if case.find(tag) is not None), "passed")
            groups.setdefault(name, Counter())[outcome] += 1
    return groups


def capability_results(groups, capabilities=CAPABILITIES):
    rows = []
    for label, suite_names in capabilities.items():
        suites = suite_names.split()
        counts = sum((groups.get(suite, Counter()) for suite in suites), Counter())
        missing = [suite for suite in suites if not groups.get(suite)]
        state = ("failed" if counts["failure"] or counts["error"] else
                 "unverified" if missing or counts["skipped"] or not counts["passed"] else "passed")
        rows.append({"capability": label, "state": state, "suites": suites, "missing": missing, **counts})
    return rows


def test_inputs(root, suites):
    """Local source identities only. Provider payloads and credentials are excluded."""
    paths = {root / "test" / f"test_{suite}.py" for suite in suites}
    paths.update((root / "test").glob("conftest.py"))
    for directory in ("downloader", "scripts", "stockagent"):
        paths.update((root / directory).rglob("*.py"))
    for directory in ("downloader", "scripts"):
        paths.update((root / directory).glob("*.sh"))
    for directory in ("finmind_dashboard", "data_monitor"):
        paths.update((root / "services" / directory).glob("*.js"))
        paths.update((root / "services" / directory).glob("*.html"))
    result = {}
    for path in paths:
        try:
            st = path.stat()
        except FileNotFoundError:
            continue
        result[path.relative_to(root).as_posix()] = (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
    return result


def changed_test_inputs(before, after, called):
    names = before.keys() | after.keys()
    if called is not None:
        names = {n for n in names if n in called or n.startswith("test/") or not n.endswith(".py")}
    return sorted(n for n in names if before.get(n) != after.get(n))


def run_tests(run, suites):
    for attempt in (1, 2):
        before = test_inputs(ROOT, suites)
        called = run / "called.json"
        with (run / "pytest.log").open("w") as log:
            code = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "scripts.check_downloader_functions",
                                   f"--junitxml={run / 'junit.xml'}", *(f"test/test_{suite}.py" for suite in suites)],
                                  cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
                                  env={**os.environ, "STOCKAGENT_DOWNLOADER_CALL_REPORT": str(called)}).returncode
        executed = {file for file, _ in json.loads(called.read_text())} if called.exists() else None
        changed = changed_test_inputs(before, test_inputs(ROOT, suites), executed)
        if not changed:
            verified_files = {path: sha256_file(ROOT / path) for path in sorted(before)
                              if executed is None or path in executed or path.startswith("test/") or not path.endswith(".py")}
            changed = changed_test_inputs(before, test_inputs(ROOT, suites), executed)
            if not changed:
                atomic_write_json(run / "tested-source.json", {"algorithm": "sha256", "files": verified_files})
                return "passed" if code == 0 else "failed"
        previous = run / f"changed-inputs-{attempt}"
        previous.mkdir()
        atomic_write_json(previous / "changed.json", {"paths": changed, "exit_code": code})
        for name in ("pytest.log", "junit.xml", "called.json"):
            path = run / name
            if path.exists():
                path.rename(previous / name)
    return "unverified"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "artifacts/data_quality/downloader_functions")
    parser.add_argument("--snapshot", type=Path, default=inventory.DEFAULT_SNAPSHOT)
    parser.add_argument("--providers", nargs="+", choices=PROVIDER_SCOPES,
                        help="Limit code, scheduled owners, monitor endpoints and receipt probes to these providers")
    parser.add_argument("--run-tests", action="store_true", help="Run the named behavioral suites in this invocation")
    parser.add_argument("--extended", action="store_true", help="Also run every test module directly importing an inventoried Python program")
    parser.add_argument("--max-snapshot-age", type=int, default=300, help="Maximum age of the live projection in seconds")
    args = parser.parse_args(argv)
    providers = set(args.providers or ())
    stamp = datetime.now(UTC)
    run = args.output_dir.resolve() / "runs" / f"{stamp:%Y%m%dT%H%M%S%fZ}-{os.getpid()}"
    run.mkdir(parents=True)
    checks = {}
    groups = CAPABILITIES
    if providers:
        groups = {
            "共享配額、排程、儲存與功能檢查": " ".join(sorted(PROVIDER_SHARED_SUITES)),
            **{provider: " ".join(sorted(path.stem[5:] for path in (ROOT / "test").glob("test_*.py")
                                        if provider_matches(path.stem, {provider})))
               for provider in sorted(providers)},
        }
    suites = sorted(related_suites(ROOT) if args.extended and not providers
                    else {suite for names in groups.values() for suite in names.split()})
    if args.run_tests:
        checks["pytest_exit"] = run_tests(run, suites)
    capabilities = capability_results(test_results(run / "junit.xml"), groups)
    inventory.write_csv(run / "capabilities.csv", capabilities)
    physical = physical_checks(ROOT, providers)
    inventory.write_csv(run / "readbacks.csv", physical)
    workspace, aliases, workspace_error = workspace_checks()
    checks.update(workspace)
    inventory.write_csv(run / "source_aliases.csv", aliases, ("source", "state", "reason"))
    if not providers:
        try:
            lock_owners = crypto_lock_owners(ROOT)
        except (OSError, ValueError):
            lock_owners = []
        inventory.write_csv(run / "crypto_lock_owners.csv", lock_owners, ("path", "state", "owner_pid", "owner_unit"))
    try:
        runtime = inventory.write_runtime_inventory(run / "runtime", ROOT)
    except (OSError, subprocess.SubprocessError) as error:
        runtime = {"systemd_observation": "unavailable", "reason": type(error).__name__}
    checks["runtime_inventory"] = "passed" if runtime.get("systemd_observation") == "available" else "unverified"
    programs = set()
    candidate_file = run / "runtime/collector_program_candidates.csv"
    if candidate_file.exists():
        with candidate_file.open() as stream:
            programs = {ROOT / row["program"] for row in csv.DictReader(stream)}
    programs.update(audit.discover_python_entrypoints(ROOT))
    if providers:
        programs = {path for path in programs if provider_matches(path.stem, providers)}
        # Include local control-plane programs without collector-style names.
        programs.update(path for path in (ROOT / "scripts").glob("*.py")
                        if provider_matches(path.stem, providers))
    functions = []
    unparsed = []
    shells = []
    for path in sorted(programs):
        try:
            functions.extend(function_rows(path, ROOT))
            if path.suffix.lower() == '.sh':
                shells.extend(shell_checks(path, ROOT))
        except (OSError, SyntaxError, UnicodeError) as error:
            unparsed.append({"program": str(path.relative_to(ROOT)), "reason": type(error).__name__})
    call_path = run / "called.json"
    observed = {tuple(pair) for pair in json.loads(call_path.read_text())} if call_path.is_file() else None
    for row in functions:
        if row["kind"] in {"FunctionDef", "AsyncFunctionDef"} and observed is not None:
            row["test_execution"] = "called" if (row["program"], row["name"]) in observed else "not_observed"
        else:
            row["test_execution"] = "unmeasured"
    inventory.write_csv(run / "functions.csv", functions)
    inventory.write_csv(run / "shell_checks.csv", shells, ("program", "state", "reason", "line"))
    checks["entrypoint_parsing"] = "failed" if unparsed else "passed"
    shell_states = Counter(row['state'] for row in shells)
    checks['shell_entrypoints'] = ('failed' if shell_states['failed'] else 'unverified'
                                   if not shells or shell_states['unverified'] else 'passed')
    snapshot = {}
    data = []
    try:
        snapshot = json.loads(args.snapshot.read_text())
        checks.update(snapshot_checks(snapshot, datetime.now(UTC), args.max_snapshot_age))
        if checks.get("source_registry") != "failed":
            data = inventory.rows_from_snapshot(snapshot)
            if providers:
                data = [row for row in data if provider_matches(row["provider"], providers)]
            if not providers or "finmind" in providers:
                inventory.enrich_finmind_receipts(data, ROOT)
            inventory.write_csv(run / "endpoints.csv", data, inventory.FIELDS)
    except (OSError, ValueError, KeyError, TypeError) as error:
        checks["source_registry"] = "unverified" if isinstance(error, OSError) else "failed"
    owners = snapshot.get("refresh_services") or {}
    from stockagent.live.data_monitor_dashboard import _REFRESH_UNITS
    units = {}
    unit_file = run / "runtime/service_units.csv"
    if unit_file.exists():
        with unit_file.open() as stream:
            units = {row["Id"]: row for row in csv.DictReader(stream)}
    owner_rows = []
    expected = {name: (spec['service'], spec['timer']) for name, spec in _REFRESH_UNITS.items()}
    expected.update(ADDITIONAL_OWNERS)
    try:
        dependency_errors = dependency_failures({
            service for name, (service, _) in expected.items()
            if service in units and (not providers or provider_matches(name, providers))
        })
        checks['dependency_failure_observation'] = 'passed' if units else 'unverified'
    except (OSError, subprocess.SubprocessError, ValueError):
        dependency_errors = {}
        checks['dependency_failure_observation'] = 'unverified'
    for name, (service_name, timer_name) in expected.items():
        if providers and not provider_matches(name, providers):
            continue
        unit = units.get(service_name, {})
        timer = units.get(timer_name, {}) if timer_name else None
        service = owners.get(name) or {}
        failed_at = dependency_errors.get(service_name, 0)
        state, reason = owner_service_check(unit, timer, failed_at)
        if name == 'bybit_training_refresh' and state == 'observed' and unit.get('ActiveState') == 'inactive':
            try:
                receipt = json.loads((ROOT / 'artifacts/data_quality/crypto_training_latest/refresh_receipt.json').read_bytes())
                state, reason = bybit_refresh_receipt_check(receipt, unit.get('ExecMainStartTimestamp')) or (state, reason)
            except (OSError, ValueError, TypeError, AttributeError):
                state, reason = 'unverified', 'source_refresh_receipt_unavailable'
        if name == 'openbb_l1_compaction' and state == 'observed' and unit.get('ActiveState') == 'inactive':
            try:
                receipt = json.loads((ROOT / 'data_openBB/_state/l1_compaction_attempt_latest.json').read_bytes())
                state, reason = openbb_compaction_receipt_check(receipt, unit.get('ExecMainStartTimestamp')) or (state, reason)
            except (OSError, ValueError, TypeError, AttributeError):
                state, reason = 'unverified', 'compaction_receipt_unavailable'
        if name == 'monitor_source_events' and state == 'observed':
            from stockagent.data_sync.storage_automation import source_observer_checkpoint
            checkpoint = source_observer_checkpoint(ROOT)
            if checkpoint != 'valid':
                state = {'pending': 'deferred', 'invalid': 'failed'}.get(checkpoint, 'unverified')
                reason = 'source_observer_checkpoint_' + checkpoint
        owner_rows.append({"owner": name, "unit": service_name, "timer": timer_name,
                           "state": state, "reason": reason, "restarts": unit.get("NRestarts"),
                           "substate": unit.get("SubState"), "result": unit.get("Result"), "job": unit.get("Job"),
                           "last_start": unit.get("ExecMainStartTimestamp"), "last_exit": unit.get("ExecMainExitTimestamp"),
                           "dependency_failure_monotonic_us": failed_at or None,
                           "last_trigger": (timer or {}).get("LastTriggerUSec"),
                           "next_run": (timer or {}).get("NextElapseUSecRealtime") or service.get("next_run_at_utc")})
    inventory.write_csv(run / "owners.csv", owner_rows)
    blocked = []
    sources = {row["id"]: row for row in snapshot.get("sources", []) if isinstance(row, dict) and row.get("id")}
    for row in data:
        if row["in_active_scope"] and row["operation_state"] == "unable":
            native = sources[row["id"]]
            economic = native.get("economic_history") or {}
            reason = ("source_quality_review" if economic.get("rejected_rows") or economic.get("suspicious_transaction_dates")
                      else "historical_publication_evidence" if row["id"].startswith("tw-public:provisional")
                      else "provider_entitlement" if (native.get("status_label") or "").startswith("權限")
                      else native.get("execution_state") or "unclassified")
            blocked.append({**row, "reason_class": reason, "native_reason": native.get("operation_reason")})
    inventory.write_csv(run / "blocked.csv", blocked, (*inventory.FIELDS, "reason_class", "native_reason"))
    provider_summaries = snapshot.get("provider_summaries") or []
    if providers:
        provider_summaries = [row for row in provider_summaries
                              if provider_matches(row.get("provider"), providers)]
    inventory.write_csv(run / "providers.csv", provider_summaries)
    native = provider_observations(ROOT, providers)
    if providers:
        atomic_write_json(run / "provider_observations.json", native)
        checks.update(provider_quota_checks(native, datetime.now(UTC)))
    evidence = [*checks.values(), *(row["state"] for row in capabilities + physical + owner_rows)]
    blocking_work = sum(row["work_class"] not in {"reference_not_work", "disabled_not_acquired"} for row in blocked)
    code = 1 if "failed" in evidence else 2 if blocking_work or "unverified" in evidence or "deferred" in evidence else 0
    report = {"schema_version": 1, "started_at_utc": stamp.isoformat(), "completed_at_utc": datetime.now(UTC).isoformat(),
              "provider_scope": sorted(providers),
              "snapshot_at_utc": snapshot.get("generated_at_utc"), "exit_code": code, "checks": checks,
              "workspace_error": workspace_error, "workspace_alias_states": dict(Counter(row["state"] for row in aliases)),
              "registered_items": len(data), "provider_labels": len({row["provider"] for row in data}),
              "active_blocked": len(blocked), "operation_states": dict(Counter(row["operation_state"] for row in data)),
              "blocked_work_items": blocking_work,
              "blocked_by_work_class": dict(Counter(row["work_class"] for row in blocked)),
              "programs": len(programs), "function_entries": len(functions), "native_observations": len(native),
              "unparsed": unparsed,
              "function_execution": dict(Counter(row["test_execution"] for row in functions)),
              "test_suites_requested": len(suites) if args.run_tests else 0,
              "physical_sample_states": dict(Counter(row["state"] for row in physical)),
              "shell_check_states": dict(shell_states),
              "owner_states": dict(Counter(row["state"] for row in owner_rows)), "runtime": runtime,
              "capability_states": dict(Counter(row["state"] for row in capabilities)),
              "test_counts": dict(sum(test_results(run / "junit.xml").values(), Counter())),
              "data_scope": "named independent readback samples; endpoint inventory covers all registered rows",
              "run": str(run)}
    atomic_write_json(run / "summary.json", report)
    atomic_write_json(args.output_dir / "latest.json", report)
    print(json.dumps(report, ensure_ascii=False))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
