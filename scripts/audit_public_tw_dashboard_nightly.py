"""Real browser regression against an accepted completed close; no trading or source writes."""
from __future__ import annotations

from datetime import date, datetime, time
import json
import os
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from downloader.artifact_io import atomic_write_json
from scripts.watch_tw_public_publication_group import _latest_completed_taiex_session
from scripts.observe_tw_day_trade_signal_phases import EXPECTED as FORMAL_MARKETS
from scripts.tw_day_trade_guardian_evidence import PUBLIC_READBACK_CONTRACT, ROLLOVER_GUARD_START
from scripts.tw_signal_phase_evidence import native_reference_heads


# This is a verifier of the UI contract, not merely the exit code of its
# producer. A short-circuited/duplicated list must never certify all features.
REQUIRED_CHECKS = frozenset("""
01.shell_health_clock_roster 01b.loaded_asset_version_matches_bytes 02.overview_modes_operations_latency_audit 03.section_navigation
04.preview_current_phase_and_paging 04b.preview_retained_reference_not_counted 05.completed_close_reference 06.preopen_0830_reference
07.latest_positions_and_events 08.minute_curve_and_benchmarks 08b.minute_curve_all_strategy_coverage
08c.minute_curve_all_benchmark_coverage 09.chart_series_visibility 09b.historical_positive_detail_control
10.signal_details 11.position_lifecycle 12.event_history_lazy_load 13.feature_summary_keyboard
14.page_signals 14.page_positions 14.page_events 15.refresh_preserves_paged_window
16.mode_symbol_status_revision_reset 17_calendar_historical_and_follow_latest
18.year_to_date_range 18.year_to_date_curve 18.year_to_date_signals 18.year_to_date_positions
18.year_to_date_events 18b.year_to_date_archive_coverage 19_official_source_progress_and_price_provenance
20_phone_tablet_laptop_2k_layout 21_public_research_expected_denials 22_no_document_reload_uncaught_error_or_api_failure
""".split())
REQUIRED_TRANSPORT = frozenset(f"/tw-day-trade/api/{name}" for name in (
    "status", "published-signals", "live-snapshot", "live-events", "notifications",
    "signals", "positions", "events", "history", "public-data-status",
))


def feature_failures(report):
    """Retain actionable negative evidence even when other controls pass."""
    checks = report.get("checks")
    seen, issues = set(), []
    for row in checks if isinstance(checks, list) else ():
        if not isinstance(row, dict) or not isinstance(row.get("id"), str):
            issues.append({"id":None,"state":"invalid_check"})
            continue
        name = row["id"]
        if name in seen:
            issues.append({"id":name,"state":"duplicate_check"})
        seen.add(name)
        if row.get("state") != "passed":
            detail = row.get("detail")
            issues.append({"id":name,"state":row.get("state") or "invalid_check",
                           "reason":detail.get("reason") if isinstance(detail,dict) else None})
    for name in sorted(REQUIRED_CHECKS-seen):
        issues.append({"id":name,"state":"missing_check"})
    return issues


def complete_browser(report):
    checks = report.get("checks")
    if report.get("status") != "passed" or not isinstance(checks, list) or not checks:
        return False
    if any(not isinstance(c, dict) or c.get("state") != "passed" or not isinstance(c.get("id"), str) for c in checks):
        return False
    by_id = {c["id"]: c.get("detail") for c in checks}
    if (len(checks) != len(by_id) or not REQUIRED_CHECKS <= by_id.keys()
            or report.get("counts") != {"passed":len(checks)}):
        return False
    shell = by_id["01.shell_health_clock_roster"]
    terminal = by_id["22_no_document_reload_uncaught_error_or_api_failure"]
    if not isinstance(shell, dict) or not isinstance(terminal, dict):
        return False
    modes = shell.get("actual")
    transport = terminal.get("transport")
    if (not isinstance(transport, list) or any(not isinstance(row, dict)
            or not isinstance(row.get("path"), str) or type(row.get("status")) is not int
            or not 200 <= row["status"] < 400 for row in transport)
            or not REQUIRED_TRANSPORT <= {row["path"] for row in transport}):
        return False
    return (isinstance(modes, list) and all(isinstance(m, str) and m for m in modes)
            and len(modes) == len(FORMAL_MARKETS) and set(modes) == FORMAL_MARKETS and modes == shell.get("expected")
            and shell.get("simulation") is True and shell.get("real_orders") is False
            and terminal.get("same_document") is True)


def browser_latency_readback(report):
    """Keep initial paint/interaction separate from the API's wire timings."""
    def valid_ms(value):
        return type(value) in (int, float) and 0 <= value <= 3_600_000

    checks = report.get("checks")
    actions = [{"id": row["id"], "state": row.get("state"), "ms": row["ms"]}
               for row in (checks if isinstance(checks, list) else [])
               if isinstance(row, dict) and isinstance(row.get("id"), str) and valid_ms(row.get("ms"))]
    wire = report.get("wire_timing")
    calls, incomplete, invalid_inventory = [], 0, 0
    inventory_route = "/tw-day-trade/api/live-snapshot"
    for row in wire if isinstance(wire, list) else []:
        if (not isinstance(row, dict) or not isinstance(row.get("path"), str)
                or not row["path"].startswith("/tw-day-trade/api/")):
            continue
        first, total = row.get("ttfb_ms"), row.get("duration_ms")
        if (type(row.get("status")) is not int or not 200 <= row["status"] <= 599
                or not valid_ms(first) or not valid_ms(total) or first > total):
            incomplete += 1
            invalid_inventory += row["path"] == inventory_route
            continue
        origin = row.get("origin_ms")
        spans = {k:origin[k] for k in ("app","build","cache_wait")
                 if isinstance(origin,dict) and valid_ms(origin.get(k))}
        # Server-Timing ends at header construction. A slow admission,
        # filesystem stall or exit revalidation is not CDN transit or build CPU.
        outside = None
        if len(spans) == 3:
            delta = spans["app"] - spans["build"] - spans["cache_wait"]
            if delta >= 0:
                outside = round(delta, 3)
        calls.append({"route": row["path"], "status": row["status"],
                      "start_date": row.get("start_date"), "end_date": row.get("end_date"),
                      **{k:row[k] for k,allowed in (("range",("1h","1d","1w","1mo","1q","1y","all")),
                         ("resolution",("1m","sampled")),("encoding",("v1","v2"))) if row.get(k) in allowed},
                      "origin_ms":spans,  # absent upstream instrumentation is unknown, not zero
                      "origin_outside_build_and_key_wait_ms": outside,
                      "first_byte_ms": first, "after_first_byte_ms": round(total-first, 3),
                      "total_ms": total})
    inventory = [r for r in calls if r["route"] == inventory_route]
    bodies = [r for r in inventory if r["status"] == 200]
    failures = [r for r in inventory if r["status"] not in (200, 304) or r["total_ms"] >= 30_000]
    inventory_state = ("failed" if failures else "not_observed" if not bodies or invalid_inventory else "passed")
    return {"contract": "public_browser_latency_readback_v1", "timed_checks": len(actions),
            "timed_api_responses": len(calls), "api_responses_without_valid_timing": incomplete,
            "live_inventory":{"state":inventory_state, "limit_ms":30_000, "cache_state":"not_inferred",
                              "bodies":len(bodies), "revalidations":sum(r["status"]==304 for r in inventory),
                              "invalid_samples":invalid_inventory, "failure_count":len(failures),
                              "worst":max(inventory,key=lambda r:r["total_ms"],default=None)},
            "slowest_checks": sorted(actions, key=lambda row: row["ms"], reverse=True)[:5],
            "slowest_origin_residual": max(
                (r for r in calls if r["origin_outside_build_and_key_wait_ms"] is not None),
                key=lambda r: r["origin_outside_build_and_key_wait_ms"], default=None),
            "slowest_first_byte": sorted(calls, key=lambda row: row["first_byte_ms"], reverse=True)[:5],
            "clock_scope": "browser_elapsed_includes_network_not_server_cpu_time"}


def accepted_day(receipt, expected):
    if not isinstance(receipt,dict) or not isinstance(receipt.get("after"),dict):
        return False
    after=receipt["after"]
    return (receipt.get("status")=="ok" and receipt.get("expected_date")==expected
            and after.get("current") is True and after.get("errors")==[] and isinstance(after.get("dates"),dict)
            and all(after["dates"].get(k)==expected for k in
                    ("stock_panel","public_features","twse_close","tpex_close")))


def _fresh_on_day(timestamp, expected, now):
    try:
        stamp = datetime.fromisoformat(timestamp)
        return (stamp.utcoffset() is not None
                and stamp.astimezone(ZoneInfo("Asia/Taipei")).date().isoformat() == expected
                and 0 <= (now - stamp).total_seconds() <= 600)
    except (TypeError, ValueError, OverflowError):
        return False


def session_proof(guardian, expected, now):
    """The UI can work correctly while the actual trading day is incomplete.

    Join only a fresh same-day guardian to the eight independent scheduled
    identities. Replayed/historical controls and a working URL do not qualify.
    A failure here is never an instruction to rerun the opening or send an order.
    """
    def obj(value):
        return value if isinstance(value, dict) else {}
    guardian = obj(guardian)
    roster = guardian.get("expected_markets")
    base = (guardian.get("session_date") == expected and guardian.get("session_state") == "open"
            and guardian.get("simulation_only") is True and guardian.get("production_order_possible") is False
            and _fresh_on_day(guardian.get("observed_at_taipei"), expected, now)
            and isinstance(roster, list) and all(isinstance(m, str) for m in roster)
            and sorted(roster) == sorted(FORMAL_MARKETS))
    if not base:
        return {"status":"unverified", "failed_checks":["fresh_same_session_guardian"], "session":expected}
    comp = obj(guardian.get("components"))
    states = {}
    if date.fromisoformat(expected) >= ROLLOVER_GUARD_START:
        row = obj(comp.get("scheduled_public_rollover"))
        states["rollover_display"] = (row.get("state") == "complete" and row.get("ready") is True
            and row.get("same_tab") is True and row.get("no_5xx_verified") is True
            and row.get("observed_modes") == row.get("expected_modes") == len(roster)
            and row.get("missing_modes") == [] and row.get("late_modes") == [])
    for phase in ("preopen", "futures_preopen", "opening", "close"):
        row = obj(obj(comp.get("scheduled_public_phases")).get(phase))
        states[phase] = (row.get("ready") is True and row.get("state") == "complete"
                         and row.get("same_tab") is True and row.get("missing_modes") == []
                         and row.get("late_modes") == [] and row.get("observed_modes") == len(roster)
                         and row.get("expected_modes") == len(roster)
                         and row.get("no_5xx_verified") is True)
    external = obj(obj(comp.get("public_dashboard")).get("external_readback"))
    grid = obj(external.get("minute_grid"))
    states["public_grid"] = (external.get("contract") == PUBLIC_READBACK_CONTRACT
            and external.get("day") == expected and external.get("ready") is True
            and external.get("expected_modes") == sorted(roster)
            and _fresh_on_day(external.get("sampled_at"), expected, now)
            and grid.get("ready") is True and grid.get("expected_per_mode") == 270
            and grid.get("missing_by_mode") == {} and grid.get("missing_by_benchmark") == {})
    signals = obj(comp.get("session_signals"))
    states["stock_benchmark_sanity"] = obj(external.get("stock_benchmark_sanity")).get("state") in (
        "no_constant_stock_curve", "constant_not_contradicted_by_daily_endpoints")
    states["signal_commits"] = (signals.get("ready") is True and signals.get("committed") is True
                                and signals.get("session_date") == expected and signals.get("missing_markets") == [])
    for key in ("post_close_accounting","runtime_sync","source_events","post_close_artifact_maintenance"):
        states[key] = obj(comp.get(key)).get("ready") is True
    failed = [k for k,v in states.items() if not v]
    return {"status":"not_verified" if failed else "verified", "session":expected,
            "guardian_observed_at":guardian["observed_at_taipei"], "failed_checks":failed, "checks":states}


def read_object(path):
    try:
        value = json.loads(path.read_bytes())
    except (OSError,ValueError,RecursionError):
        return {}
    return value if isinstance(value,dict) else {}


def futures_reference_proof(root, day, now, *, head_reader=native_reference_heads, public_phase=None):
    """Original 08:45 futures cut and same-session references; not a browser paint or a fill."""
    receipt=read_object(root/"artifacts/live/tw_day_trade_simulation/opening_audits"/day/"coverage_summary.json")
    cut=receipt.get("stock_futures_opening")
    cut=cut if isinstance(cut,dict) else {}
    eligible=(receipt.get("contract")=="daily_opening_provider_coverage_summary_v1" and receipt.get("session_date")==day
              and cut.get("contract")=="tw_stock_futures_opening_coverage_v1" and cut.get("session")==day
              and cut.get("state")=="cut_observed" and type(cut.get("verified_open_count")) is int
              and cut["verified_open_count"]>0)
    heads=head_reader(root,"futures_preopen",day,FORMAL_MARKETS,now)
    published=sorted(m for m in FORMAL_MARKETS if isinstance(heads.get(m),dict)
                     and heads[m].get("status")=="published" and heads[m].get("key"))
    return {"ready":eligible and len(published)==len(FORMAL_MARKETS),"original_cut_verified":eligible,
            "session":day,"published":published,"missing":sorted(FORMAL_MARKETS.difference(published)),
            "public_paint_at_0845_verified":(public_phase.get("ready") is True and public_phase.get("same_tab") is True
                and public_phase.get("physical_cut_verified") is True and public_phase.get("no_5xx_verified") is True)
                if isinstance(public_phase,dict) and public_phase.get("ready") is not None else None}


def main():
    from playwright.sync_api import Error as BrowserError
    now=datetime.now(ZoneInfo("Asia/Taipei"))
    if time(4,30)<=now.time()<time(14,31):
        return 0  # a late boot does not run an expensive annual browser audit at opening
    directory=ROOT/"artifacts/operations/tw_public_nightly_acceptance"
    directory.mkdir(parents=True,exist_ok=True,mode=0o700)
    path=directory/(now.strftime("%Y%m%dT%H%M%S%f")+".json")
    latest=directory/"latest.json"
    progress={"started_at":now.isoformat(),"status":"checking_source","receipt":str(path),"broker_calls":0,"ledger_writes":0}
    atomic_write_json(latest,progress,durable=True)
    try:
        expected=str(_latest_completed_taiex_session(ROOT/"data_tw_public",observed=now))
        source_path=ROOT/"artifacts/data_refresh/tw_public/completed_session/latest.json"
        # Source deferral must not suppress the independent browser tests.
        progress.update(session=expected, source_ready_at_start=accepted_day(read_object(source_path),expected))
        # A known populated historical test session exercises pagination even
        # when today's genuine opening was empty. It is reported separately.
        control=date.fromisoformat(os.environ["STOCKAGENT_TW_UI_POSITIVE_SESSION"]).isoformat()
        command=[sys.executable,"-B",str(ROOT/"scripts/verify_tw_day_trade_dashboard_functions.py"),
            "--url","https://penguin72487.dpdns.org/tw-day-trade/","--mode-count","8",
            "--expect-phase","close","--expect-preview",expected,"--detail-control-date",control,
            "--annual","--verify-assets","--require-complete","--output",str(path)]
        # Keep the flushed per-case evidence if the browser or unit reaches
        # its outer deadline before it can write a final JSON. It is not a pass.
        log_path=path.with_suffix(".browser.log")
        progress.update(browser_log=str(log_path),session=expected,positive_control=control)
        atomic_write_json(latest,{**progress,"status":"browser_running"},durable=True)
        with os.fdopen(os.open(log_path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),"wb") as log:
            result=subprocess.run(command,cwd=ROOT,timeout=450,check=False,stdout=log,stderr=subprocess.STDOUT)
        result_data=json.loads(path.read_bytes())
        ui_passed=result.returncode==0 and complete_browser(result_data)
        guardian=read_object(ROOT/"artifacts/operations/tw_day_trade_guardian/latest.json")
        as_of=datetime.now(now.tzinfo)
        business=session_proof(guardian,expected,as_of)
        source_ready=accepted_day(read_object(source_path),expected)
        public_phase=None
        if business.get("guardian_observed_at"):
            public_phase=guardian["components"].get("scheduled_public_phases",{}).get("futures_preopen")
        futures=futures_reference_proof(ROOT,expected,as_of,public_phase=public_phase)
        latency = browser_latency_readback(result_data)
        speed_passed = latency["live_inventory"]["state"] == "passed"
        passed=ui_passed and speed_passed and source_ready and business["status"]=="verified" and futures["ready"]
        summary={**progress,"status":"verified" if passed else "not_verified","session":expected,
                 "ui_verified":ui_passed,"source_verified":source_ready,"business":business,"futures_0845":futures,
                 "scope":"ui_source_and_original_session_v2",
                 "function_failures":feature_failures(result_data),
                 "latency":latency,"live_inventory_latency_verified":speed_passed,
                 "positive_control":control,"counts":result_data.get("counts"),"returncode":result.returncode}
    except (OSError,ValueError,KeyError,RuntimeError,subprocess.SubprocessError) as error:
        summary={**progress,"status":"not_verified","error_type":type(error).__name__}
        if not path.exists():
            atomic_write_json(path,summary,durable=True)
        passed=False
    # Release consistency is independent of a missing financial observation.
    # Reuse this existing off-session audit; never deploy or restart from it.
    try:
        from stockagent.live.service_code_release import configured_release
        from scripts.record_public_dashboard_version import observe
        pin = configured_release(ROOT,role="public")
        if pin and json.loads(pin.read_bytes()).get("public_ui"):
            version = observe(ROOT,expected=pin)
            summary["public_release_history"] = {"state":version["status"],"commit":version["commit"]}
    except (BrowserError,ValueError,RuntimeError,OSError,subprocess.SubprocessError) as error:
        summary["public_release_history"] = {"state":"not_verified","error":type(error).__name__}
        summary["status"]="not_verified"
        passed=False
    summary["finished_at"]=datetime.now(now.tzinfo).isoformat()
    atomic_write_json(path.with_suffix(".session.json"),summary,durable=True)
    atomic_write_json(latest,summary,durable=True)
    if summary.get("ui_verified"):
        atomic_write_json(directory/"last_ui_verified.json",summary,durable=True)
    if passed:
        atomic_write_json(directory/"last_verified.json",summary,durable=True)
    return 0 if passed else 1


if __name__=="__main__":
    raise SystemExit(main())
