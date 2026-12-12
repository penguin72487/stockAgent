"""Canonical TEJ desktop acquisition CLI. Raw licensed values never serve HTTP."""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import time
import signal
from threading import Event
from zoneinfo import ZoneInfo

from downloader.dataset_lock import exclusive_dataset_lock
from downloader.tej_history import (
    DesktopBridge, compact_queue, configure_runtime_policy, configure_preview_planning, isolate_failed_metadata,
    mark_batch_finished, mark_worker_wait, recover_desktop_response, recover_evidence,
    PREQUERY_FAILURES, recover_legacy_local_input, recover_verified_input, connect, refresh_axis_profiles, register_inventory,
    revalidate_source_scopes, run_one, settle_metadata_failure, settle_preview_column_limit,
    verify_desktop_input,
)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=("register", "prioritize", "recover-unlaunched", "reconcile-metadata", "run", "watch", "recover", "recover-desktop", "retry-metadata", "retry-unknown", "restart-unknown", "repair-key-layout", "repair-period-grid", "reopen-query", "restart-addin", "verify-interface", "compact-queue", "revalidate-scopes", "settle-metadata-error", "isolate-metadata", "isolate-source-response", "recover-local-input", "settle-preview-limit", "upgrade-preview-planning", "upgrade-query-tiling", "upgrade-query-capacity", "verify-input"))
    p.add_argument("--root", type=Path, default=Path("data_tej"))
    p.add_argument("--inventory", type=Path)
    p.add_argument("--priority-plan", type=Path, help="Finite verified source scopes; metadata only, existing service executes")
    p.add_argument("--priority-receipt", type=Path)
    p.add_argument("--repair-pending-bounds", action="store_true",
                   help="Replace exact never-attempted priority tasks below the native 100-cell minimum")
    p.add_argument("--config", type=Path, default=Path("configs/tej_history.json"))
    p.add_argument("--session", type=Path, default=Path("data_tej/desktop_session.json"))
    p.add_argument("--cutoff", default=datetime.now(ZoneInfo("Asia/Taipei")).date().isoformat())
    p.add_argument("--max-tasks", type=int, default=1)
    modes=p.add_mutually_exclusive_group()
    modes.add_argument("--discover-only", action="store_true", help="Inventory table axes only; never send a Preview data query")
    modes.add_argument("--download-only", action="store_true", help="Download already verified scopes; do not select new tables for discovery")
    p.add_argument("--task-id")
    p.add_argument('--finite-discovery-request-id',
                   help='Run at most one globally selected discovery from this active priority request')
    p.add_argument('--table-id',help='One exact registered table for download-only acceptance; same canonical queue and lock')
    p.add_argument("--evidence", type=Path)
    p.add_argument('--acknowledge-unknown-usage', action='store_true',
                   help='Explicit one-shot operator replay may consume additional provider usage; never automatic')
    p.add_argument('--allow-unstaged-interop-replay', action='store_true',
                   help='Explicit replay of one exact WSL launch failure without a query stage; unknown cost retained')
    p.add_argument('--allow-unstaged-script-prepare-replay', action='store_true',
                   help='Explicit one-shot replay of an exact pre-entry script copy failure; unknown evidence and cost retained')
    p.add_argument('--allow-discard-query-settings',action='store_true',
                   help='Explicitly allow closing ONLY the scratch Wizard, retaining Excel and all workbooks')
    p.add_argument('--allow-restart-addin',action='store_true',
                   help='Separate operator permission to restart ONLY the exact independently inspected TEJAddin process')
    p.add_argument('--recovery-run',type=Path,
                   help='Reconcile an exact recorded scratch-query close/open or authorized add-in restart; never repeat an unknown launch')
    p.add_argument("--response", choices=("preview", "empty", "excel_error", "plan", "plan-empty-fields", "plan-preparation"))
    p.add_argument("--error-window", type=int)
    p.add_argument('--record-density-prior',type=int,
        help='Explicit restart-unknown only: smaller native-record query geometry; a prior, not an observed row count')
    a = p.parse_args(argv)
    if a.allow_unstaged_interop_replay and (a.action != 'retry-unknown' or not a.acknowledge_unknown_usage):
        p.error('--allow-unstaged-interop-replay requires explicit retry-unknown and usage acknowledgement')
    if a.allow_unstaged_script_prepare_replay and (a.action != 'retry-unknown' or not a.acknowledge_unknown_usage
            or a.allow_unstaged_interop_replay):
        p.error('--allow-unstaged-script-prepare-replay requires a separate explicit retry-unknown and usage acknowledgement')
    if not 1 <= a.max_tasks <= 1000:
        p.error("max-tasks must be between 1 and 1000; finite desktop ownership only")
    if (a.discover_only or a.download_only) and a.action != "run":
        p.error("task-kind selectors are only valid with run")
    if a.table_id is not None and (a.action!='run' or not a.download_only):
        p.error('--table-id requires run --download-only')
    if a.finite_discovery_request_id is not None and (
            a.action != 'run' or a.max_tasks != 1 or a.discover_only or a.download_only
            or a.table_id is not None or a.task_id is not None):
        p.error('--finite-discovery-request-id requires run, one task and the global selector')
    root = a.root.resolve()
    if root == root.parent or root in {Path.home().resolve(), Path.cwd().resolve()}:
        p.error("root must be a dedicated acquisition directory, not a home or workspace root")
    if a.finite_discovery_request_id is not None:
        # Check the enrolled physical backing before the owner takes a lock or
        # opens the shared desktop. An unknown result cannot admit this finite
        # exception; this remains a dispatch check, not a write reservation.
        from stockagent.data_sync.cache_capacity import acquisition_dispatch_status
        from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
        try:
            capacity = acquisition_dispatch_status(root)
        except CapacityDeferred as exc:
            capacity = {'state': 'deferred', 'reason': exc.details.get('reason'), 'retryable': True}
        print(json.dumps(capacity), flush=True)
        if capacity.get('state') != 'admitted':
            return 75
    config = json.loads(a.config.read_text())
    if a.action == "prioritize":
        if (a.priority_plan is None or a.priority_receipt is None or a.task_id is not None
                or a.evidence is not None or a.response is not None or a.acknowledge_unknown_usage
                or a.allow_restart_addin or a.allow_discard_query_settings or a.recovery_run is not None
                or a.error_window is not None or a.record_density_prior is not None or a.max_tasks != 1):
            p.error("prioritize requires --priority-plan and --priority-receipt; no desktop/recovery selectors")
        from downloader.tej_priority import register_priority_requests
        print(json.dumps(register_priority_requests(root, a.priority_plan, a.priority_receipt,
                                                   repair_pending_bounds=a.repair_pending_bounds)))
        return 0
    if a.priority_plan is not None or a.priority_receipt is not None or a.repair_pending_bounds:
        p.error("priority arguments are only valid with prioritize")
    if a.action == "watch":
        if (a.task_id is not None or a.table_id is not None or a.evidence is not None
                or a.acknowledge_unknown_usage or a.allow_discard_query_settings
                or a.allow_restart_addin or a.recovery_run is not None or a.response is not None
                or a.error_window is not None or a.max_tasks != 1):
            p.error("watch uses reviewed configured grants; one-shot CLI recovery selectors are not accepted")
        from downloader.tej_scheduler import WatchPolicy, watch_queue
        WatchPolicy.from_config(config)
        stop = Event()
        previous_handlers = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
        for sig in previous_handlers:
            signal.signal(sig, lambda _signum, _frame: stop.set())
        try:
            with exclusive_dataset_lock(root / ".scheduler.lock", provider="tej_smart_wizard_automatic", timeout_seconds=0):
                # The interactive boot task may still be establishing the
                # owned workbook. Wait for that bounded metadata/GUI lease
                # instead of exhausting systemd's rapid restart budget.
                with exclusive_dataset_lock(root / ".download.lock", provider="tej_smart_wizard", timeout_seconds=180):
                    refresh_axis_profiles(root)
                    configure_runtime_policy(root, config)
                    if config.get("download_planning_contract"):
                        configure_preview_planning(root, config)
                bridge = DesktopBridge(Path(__file__).resolve().parents[1], json.loads(a.session.read_text()))
                return watch_queue(root, bridge, config, stop=stop, session_path=a.session.resolve())
        finally:
            for sig, handler in previous_handlers.items():
                signal.signal(sig, handler)
    if a.acknowledge_unknown_usage and a.action not in {'retry-metadata','retry-unknown','restart-unknown'}:
        p.error('--acknowledge-unknown-usage is only valid for explicit retry-metadata/retry-unknown/restart-unknown')
    if a.allow_discard_query_settings and a.action not in {'reopen-query','restart-addin','restart-unknown'}:
        p.error('--allow-discard-query-settings is only valid for explicit query lifecycle recovery')
    if a.allow_restart_addin and a.action not in {'restart-addin','restart-unknown'}:
        p.error('--allow-restart-addin is only valid for explicit restart-addin/restart-unknown')
    if a.recovery_run is not None and a.action not in {'restart-addin','restart-unknown','reopen-query'}:
        p.error('--recovery-run is only valid for explicit query lifecycle recovery')
    if a.record_density_prior is not None and a.action!='restart-unknown':
        p.error('--record-density-prior is only valid for explicit restart-unknown')
    with exclusive_dataset_lock(root / ".download.lock", provider="tej_smart_wizard", timeout_seconds=0):
        if a.action == "reconcile-metadata":
            if a.task_id is None or a.evidence is not None or a.response is not None:
                p.error("reconcile-metadata requires exact --task-id; reads only the owner's saved evidence")
            from downloader.tej_metadata_recovery import reconcile_uncommitted_plan_failure
            recovered = reconcile_uncommitted_plan_failure(root, task_id=a.task_id)
            print(json.dumps({"task_id": a.task_id, "metadata_failure_reconciled": recovered,
                              "desktop_actions": 0, "provider_queries_sent": 0}))
            return 0 if recovered else 1
        elif a.action == "recover-unlaunched":
            if a.task_id is None or a.evidence is None:
                p.error("recover-unlaunched requires exact --task-id and original prepared --evidence; no desktop query")
            from downloader.tej_desktop_attempts import recover_unlaunched_metadata_claim
            recovered = recover_unlaunched_metadata_claim(root, a.task_id, a.evidence)
            print(json.dumps({"task_id": a.task_id, "unlaunched_claim_recovered": recovered,
                              "desktop_actions": 0, "unknown_outcomes_retried": 0}))
            return 0 if recovered else 1
        elif a.action == "compact-queue":
            print(json.dumps(compact_queue(root)))
        elif a.action == "revalidate-scopes":
            print(json.dumps(revalidate_source_scopes(root)))
        elif a.action == 'verify-input':
            if a.task_id is None:
                p.error('verify-input requires --task-id; re-enter the same dates only, no Search/Preview or recovery')
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            print(json.dumps(verify_desktop_input(root,a.task_id,bridge)))
        elif a.action == 'retry-metadata':
            if (a.task_id is None or a.evidence is None or not a.acknowledge_unknown_usage
                    or a.response is not None or a.error_window is not None or a.max_tasks != 1):
                p.error('retry-metadata requires one exact --task-id/--evidence and --acknowledge-unknown-usage')
            from downloader.tej_metadata_recovery import requeue_legacy_metadata
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            result=requeue_legacy_metadata(root,a.task_id,bridge,a.evidence,
                acknowledge_unknown_usage=True,
                acknowledge_known_notices=config.get('acknowledge_known_metadata_runtime_notices') is True)
            print(json.dumps(result))
        elif a.action == 'retry-unknown':
            if a.task_id is None or a.evidence is None or not a.acknowledge_unknown_usage:
                p.error('retry-unknown requires exact --task-id, original --evidence and --acknowledge-unknown-usage')
            from downloader.tej_desktop_attempts import retry_unknown_download
            configure_runtime_policy(root,config)
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            result=retry_unknown_download(root,a.task_id,bridge,a.evidence,
                allow_unstaged_interop=a.allow_unstaged_interop_replay,
                allow_unstaged_script_preparation=a.allow_unstaged_script_prepare_replay)
            print(json.dumps(result))
            return 0 if result['state']=='completed_task' else 1
        elif a.action=='restart-addin':
            if a.task_id is None or not a.allow_restart_addin or not a.allow_discard_query_settings:
                p.error('restart-addin requires exact --task-id and both explicit --allow-restart-addin/--allow-discard-query-settings')
            from downloader.tej_query_lifecycle import restart_addin
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            print(json.dumps(restart_addin(root,a.task_id,bridge,a.session,
                allow_restart=a.allow_restart_addin,allow_discard=a.allow_discard_query_settings,recovery_run=a.recovery_run)))
        elif a.action=='restart-unknown':
            if (a.task_id is None or a.evidence is None or not a.allow_restart_addin
                    or not a.allow_discard_query_settings or not a.acknowledge_unknown_usage):
                p.error('restart-unknown requires exact --task-id/--evidence and explicit restart/discard/usage acknowledgements')
            from downloader.tej_query_lifecycle import restart_unknown_download
            configure_runtime_policy(root,config)
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            result=restart_unknown_download(root,a.task_id,bridge,a.session,a.evidence,
                allow_restart=a.allow_restart_addin,allow_discard=a.allow_discard_query_settings,
                acknowledge_unknown_usage=a.acknowledge_unknown_usage,record_density_prior=a.record_density_prior,
                adopt_previous=a.recovery_run)
            print(json.dumps(result))
            return 0 if result['state'] in {'completed_task','operator_unknown_geometry_replanned'} else 1
        elif a.action in {'reopen-query','verify-interface'}:
            if a.task_id is None or a.action=='reopen-query' and not a.allow_discard_query_settings:
                p.error('Exact --task-id required; reopen-query also requires explicit --allow-discard-query-settings')
            from downloader.tej_query_lifecycle import adopt_open_query, reopen_query, verify_interface
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            result=(adopt_open_query(root,a.task_id,bridge,a.session,a.recovery_run) if a.recovery_run is not None else
                    reopen_query(root,a.task_id,bridge,a.session,allow_discard=a.allow_discard_query_settings)
                    if a.action=='reopen-query' else verify_interface(root,a.task_id,bridge))
            print(json.dumps(result))
        elif a.action == 'repair-key-layout':
            if a.task_id is None:
                p.error('repair-key-layout requires one exact rejected/unsent --task-id')
            from downloader.tej_key_layout import repair_source_key_plan
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            print(json.dumps(repair_source_key_plan(root,a.task_id,bridge)))
        elif a.action == 'repair-period-grid':
            if a.task_id is None:
                p.error('repair-period-grid requires one exact completed YYYYMM --task-id; metadata only, no Preview')
            from downloader.tej_period_keys import replan_month_periods, approve_saved_month_interpretation
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            if a.evidence is not None:
                approve_saved_month_interpretation(root,a.task_id,a.evidence)
                recover_evidence(root,a.task_id,a.evidence)
            print(json.dumps(replan_month_periods(root,a.task_id,bridge)))
        elif a.action == 'settle-metadata-error':
            if a.task_id is None or a.evidence is None:
                p.error('settle-metadata-error requires --task-id and exact private --evidence')
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            print(json.dumps(settle_metadata_failure(root,a.task_id,bridge,a.evidence)))
        elif a.action in ('upgrade-query-tiling','upgrade-query-capacity'):
            from downloader.tej_planning import upgrade_query_tiling
            print(json.dumps(upgrade_query_tiling(root,config,capacity_upgrade=a.action=='upgrade-query-capacity')))
        elif a.action == 'isolate-source-response':
            if a.task_id is None:
                p.error('isolate-source-response requires one exact invalid-response --task-id')
            from downloader.tej_source_isolation import isolate_invalid_response
            print(json.dumps(isolate_invalid_response(root,a.task_id)))
        elif a.action == 'upgrade-preview-planning':
            print(json.dumps(configure_preview_planning(root,config)))
        elif a.action == 'settle-preview-limit':
            if a.task_id is None or a.evidence is None or a.error_window is None:
                p.error('settle-preview-limit requires --task-id, exact prepared --evidence and independently inspected --error-window')
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            print(json.dumps(settle_preview_column_limit(root,a.task_id,bridge,a.evidence,a.error_window)))
        elif a.action == 'recover-local-input':
            if a.task_id is None or a.evidence is None:
                p.error('recover-local-input requires --task-id and exact original private download --evidence')
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            with closing(connect(root)) as con:
                row=con.execute('SELECT last_error_code FROM tasks WHERE task_id=?',(a.task_id,)).fetchone()
            recover=recover_verified_input if row and row[0] in PREQUERY_FAILURES.values() else recover_legacy_local_input
            print(json.dumps(recover(root,a.task_id,bridge,a.evidence)))
        elif a.action == 'isolate-metadata':
            if a.task_id is None or a.evidence is None:
                p.error('isolate-metadata requires --task-id and exact original private plan --evidence')
            bridge=DesktopBridge(Path(__file__).resolve().parents[1],json.loads(a.session.read_text()))
            print(json.dumps(isolate_failed_metadata(root,a.task_id,bridge,a.evidence,
                acknowledge_known_notices=config.get('acknowledge_known_metadata_runtime_notices') is True)))
        elif a.action == "register":
            if a.inventory is None:
                p.error("register requires --inventory")
            print(json.dumps(register_inventory(root, a.inventory, config, cutoff=a.cutoff)))
        elif a.action == "recover":
            if a.task_id is None or a.evidence is None:
                p.error("recover requires --task-id and --evidence; no new provider request")
            configure_runtime_policy(root,config)
            recover_evidence(root, a.task_id, a.evidence)
            print(json.dumps({"state":json.loads((root/'worker_status.json').read_text())['state']}))
        elif a.action == "recover-desktop":
            if a.task_id is None or a.response is None:
                p.error("recover-desktop requires --task-id and --response; no new Preview")
            configure_runtime_policy(root,config)
            bridge = DesktopBridge(Path(__file__).resolve().parents[1], json.loads(a.session.read_text()))
            print(json.dumps(recover_desktop_response(root, a.task_id, bridge, response=a.response,
                                                      error_window=a.error_window)))
        else:
            # Populate old discovery menu bounds once from exact local
            # evidence. The public projection never opens these source files.
            refresh_axis_profiles(root)
            configure_runtime_policy(root,config)
            if config.get('download_planning_contract'):
                configure_preview_planning(root,config)
            bridge = DesktopBridge(Path(__file__).resolve().parents[1], json.loads(a.session.read_text()))
            kind='discover' if a.discover_only else 'download' if a.download_only else None
            for index in range(a.max_tasks):
                query_started = time.monotonic()
                state = run_one(root, bridge, kind=kind,table_id=a.table_id,
                                finite_discovery_request_id=a.finite_discovery_request_id)
                print(json.dumps({"state": state}), flush=True)
                if state == 'finite_priority_not_ready':
                    return 75
                if state == "prequery_retry_scheduled":
                    mark_worker_wait(root,kind='download',seconds=5,local_retry=True)
                    time.sleep(5)
                    continue
                if state == 'idle':
                    mark_batch_finished(root,reason='no_ready_tasks_in_selected_mode',attempted=index,mode=kind or 'interleaved')
                    return 0
                # Batch and persistent owners consume the same queue states.
                # Local planning did not submit a provider request and must
                # neither abort the batch nor pay another source query gap.
                from downloader.tej_scheduler import LOCAL_PLANNING_STATES, PROGRESS_STATES, remaining_query_interval
                if state not in PROGRESS_STATES:
                    return 1
                if state in LOCAL_PLANNING_STATES:
                    continue
                delay=remaining_query_interval(config,time.monotonic()-query_started)
                if delay:
                    mark_worker_wait(root,kind=kind or 'interleaved',seconds=delay)
                    time.sleep(delay)
            mark_batch_finished(root,reason='finite_task_limit_reached',attempted=a.max_tasks,mode=kind or 'interleaved')
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
