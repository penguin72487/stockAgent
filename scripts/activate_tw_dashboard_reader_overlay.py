"""Guarded public-reader-only handoff. Does not restart Discord or the paper engine."""
from __future__ import annotations

import argparse
from datetime import date, datetime, time as wall_time
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if __package__ in (None, ''):
    sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json
from scripts.activate_tw_day_trade_signal_tiers import PUBLIC, _verify_role, live_api, manager, read_starting_public
from scripts.reload_tw_day_trade_services_if_flat import owner as _unit_owner
from stockagent.live.day_trade_maintenance import control_lease
from stockagent.live.service_code_release import (
    configured_release, freeze_source, install_drop_in, native_owner_pid, run_in_namespace,
    verify_configured_bindings, verify_frozen_source,
)

ALLOWED = {"stockagent/live/carried_valuation_view.py", "stockagent/live/tw_day_trade_dashboard.py",
           "scripts/serve_public_dashboards.py", "scripts/benchmark_tw_day_trade_signal_page.py"}
READER_TESTS = ["-B","-m","pytest","-q","-p","no:cacheprovider","test/test_carried_valuation_view.py",
                "test/test_public_opening_commit_retention.py","test/test_tw_day_trade_dashboard_session_projection.py",
                "test/test_public_dashboards.py"]
# Deploy these four reviewed reader changes together. Full benchmark-history
# reconstruction has a different bounded source contract than an account JSON.
HISTORY_SOURCE_MEMBERS = {"scripts/serve_public_dashboards.py","stockagent/live/tw_day_trade_dashboard.py",
                          "scripts/rebuild_tw_day_trade_minute_curves.py","stockagent/live/benchmark_history_projection.py"}
HISTORY_SOURCE_TESTS = READER_TESTS + ["test/test_benchmark_history_projection.py",
                                       "test/test_tw_day_trade_live_snapshot.py"]
SIGNAL_LOOKUP_MEMBERS = {"stockagent/live/tw_day_trade_dashboard.py","scripts/maintain_public_signal_read_model.py"}
SESSION_CARD_MEMBERS = {"scripts/serve_public_dashboards.py", "stockagent/live/tw_day_trade_dashboard.py",
    "stockagent/live/tw_day_trade_live_snapshot.py", "stockagent/live/carried_valuation_view.py",
    "stockagent/live/public_daily_quotes.py", "stockagent/live/benchmark_history_projection.py"}
VERSION_RECORDER = "scripts/record_public_dashboard_version.py"
COLD_LIVE_MEMBERS = {"stockagent/live/public_daily_quotes.py", "stockagent/live/tw_day_trade_live_snapshot.py"}
COLD_LIVE_TESTS = ["-B","-m","pytest","-q","-p","no:cacheprovider",
                   "test/test_public_daily_quotes.py", "test/test_tw_day_trade_live_snapshot.py",
                   "test/test_tw_dashboard_session_valuations.py", "test/test_public_opening_commit_retention.py"]
COLD_LIVE_HOST_TESTS = ["-B","-m","pytest","-q","-p","no:cacheprovider","test/test_public_dashboard_readiness.py"]
VERSION_MEMBERS = {"scripts/serve_public_dashboards.py", "stockagent/live/dashboard_access.py",
                   "stockagent/live/service_code_release.py", VERSION_RECORDER}
VERSION_TESTS = ["-B","-m","pytest","-q","-p","no:cacheprovider","test/test_public_dashboard_version_flow.py",
                 "test/test_service_code_release.py::test_install_validates_replacement_and_restores_only_own_config",
                 "test/test_tw_dashboard_session_valuations.py","test/test_tw_day_trade_dashboard_session_projection.py",
                 "test/test_public_opening_commit_retention.py","test/test_public_dashboards.py::test_static_cache_detects_same_size_restored_mtime"]
SESSION_CARD_TESTS = ["-B","-m","pytest","-q","-p","no:cacheprovider","test/test_tw_dashboard_session_valuations.py",
    "test/test_public_daily_quotes.py","test/test_tw_day_trade_live_snapshot.py",
    "test/test_carried_valuation_view.py","test/test_benchmark_history_projection.py",
    "test/test_tw_day_trade_dashboard_session_projection.py","test/test_public_opening_commit_retention.py"]
SIGNAL_LOOKUP_TESTS = READER_TESTS + ["test/test_public_signal_read_model_recovery.py",
                                      "test/test_tw_day_trade_signal_record_count.py"]


def signal_lookup_trials(proof, *, release, head, positive):
    """This gate certifies selected signal lookup, never whole-account restore."""
    if (not isinstance(proof,dict) or proof.get("contract") != "public_closed_signal_lookup_trials_v1"
            or proof.get("release")!=str(release) or not isinstance(head,str) or len(head)!=64
            or proof.get("head")!=head or not isinstance(proof.get("trials"),list)
            or len(proof["trials"])<2):
        return False
    ids=set(); negative_days=set()
    for t in proof["trials"]:
        if not isinstance(t,dict):return False
        key=t.get("cache_instance"); neg=t.get("checked_missing_session")
        try:
            exact_negative=isinstance(neg,str) and date.fromisoformat(neg).isoformat()==neg and neg!=positive
        except ValueError:
            exact_negative=False
        if (not isinstance(key,str) or not key or key in ids or not exact_negative
                or t.get("isolated") is not True or t.get("namespace_verified") is not True
                or type(t.get("initial_cache_files")) is not int or t["initial_cache_files"]!=0
                or t.get("checked_positive_session")!=positive or type(t.get("missing_total")) is not int
                or t["missing_total"]!=0 or type(t.get("positive_total")) is not int or t["positive_total"]<=0
                or type(t.get("expected_positive_total")) is not int or t["positive_total"]!=t["expected_positive_total"]
                or t.get("correct_first_page") is not True or t.get("status")!=200
                or type(t.get("wall_ms")) not in (int,float) or not 0<t["wall_ms"]<145_000):
            return False
        ids.add(key); negative_days.add(neg)
    return len(negative_days)==1
RECOVERY_MEMBERS = ALLOWED | {"stockagent/live/tw_day_trade_live_events.py", "scripts/maintain_public_signal_read_model.py"}
# The public process reads ranges, it never creates/rotates/rebinds a trading
# ledger. The full journal and producer suites remain separate writer acceptance.
RECOVERY_TESTS = READER_TESTS + ["test/test_tw_day_trade_live_snapshot.py", "test/test_public_signal_read_model_recovery.py",
    "test/test_paper_journal.py::test_bounded_range_verifies_only_selected_ancestors_and_never_serves_earlier_bytes",
    "test/test_paper_journal.py::test_bounded_range_rejects_invalid_offsets",
    "test/test_paper_journal.py::test_live_reader_fences_concurrent_flat_mutation",
    "test/test_paper_journal.py::test_corrupt_immutable_chunk_never_becomes_empty_or_cached_good_bytes"]
SCORE_MEMBERS = {"stockagent/live/tw_signal_research.py","stockagent/live/score_attribution_evidence.py"}
SCORE_TESTS = ["-B","-m","pytest","-q","-p","no:cacheprovider","test/test_explainability_reader.py","test/test_tw_signal_research.py"]
REFERENCE_CLOCK_MEMBERS = {"stockagent/live/tw_day_trade_published_signals.py"}
REFERENCE_CLOCK_TESTS = ["-B", "-m", "pytest", "-q", "-p", "no:cacheprovider",
                         "test/test_tw_day_trade_published_signals.py",
                         "test/test_tw_day_trade_dashboard_session_projection.py"]
SIGNAL_ISOLATION_MEMBERS = {"scripts/serve_public_dashboards.py", "stockagent/live/tw_day_trade_notifications.py"}
SIGNAL_ISOLATION_TESTS = ["-B", "-m", "pytest", "-q", "-p", "no:cacheprovider",
                          "test/test_tw_day_trade_notifications.py"]
OPENING_READ_RACE_TESTS = SIGNAL_ISOLATION_TESTS + ["test/test_public_opening_commit_retention.py"]
OPENING_PREVIEW_MEMBERS = SIGNAL_ISOLATION_MEMBERS | {
    "stockagent/live/tw_day_trade_published_signals.py",
    "stockagent/live/tw_intraday_research_preview.py",
}
OPENING_PREVIEW_TESTS = OPENING_READ_RACE_TESTS + [
    "test/test_tw_day_trade_published_signals.py",
    # The reader does not own Discord's GPU model-admission contract.
    "test/test_tw_intraday_research_preview.py::test_output_is_separate_exact_and_does_not_publish_prices_or_trades",
    "test/test_tw_intraday_research_preview.py::test_new_formal_enabled_mode_can_publish_and_retired_mode_is_not_read",
]


def reference_clock_runway(now, session):
    """A one-reader urgent repair must finish before protected opening work."""
    local = now.astimezone(ZoneInfo("Asia/Taipei"))
    return local.date().isoformat() == session and wall_time(8, 3) <= local.time() < wall_time(8, 15)


def reference_clock_admitted(proof, *, session, prior, now):
    from scripts.observe_tw_day_trade_signal_phases import EXPECTED

    if not isinstance(proof, dict):
        return False
    try:
        observed = datetime.fromisoformat(proof["observed_at"])
        modes = proof["completed_modes"]
        return (observed.utcoffset() is not None and reference_clock_runway(observed, session)
                and 0 <= (now - observed).total_seconds() <= 600
                and proof["session_date"] == session and proof["previous_price_date"] == prior < session
                and proof["expected_close_date"] == prior and proof["simulation_only"] is True
                and proof["production_order_possible"] is False and isinstance(modes, dict)
                and set(modes) == EXPECTED and all(row == {
                    "price_date": prior, "stale": False, "executable": False, "phase": "close",
                } for row in modes.values()))
    except (ValueError, KeyError, TypeError, OverflowError):
        return False


def read_paper_roster(fetch, *, retry_wait=time.sleep, before_fetch=None):
    """Retry only transient transport faults; never retry away a bad trading identity."""
    for attempt in range(2):
        if before_fetch is not None:
            before_fetch()
        try:
            snapshot = fetch()
            break
        except (TimeoutError, ConnectionError, URLError) as error:
            if isinstance(error, HTTPError) and error.code not in (502,503,504):
                raise
            if attempt:
                raise
            retry_wait(0.25)
    if snapshot.get("simulation_only") is not True or snapshot.get("production_order_possible") is not False:
        raise ValueError("public paper-only scope not verified")
    rows=snapshot.get("modes")
    if not isinstance(rows,list) or len(rows)!=8 or any(
            not isinstance(row,dict) or not isinstance(row.get("market"),str) or not row["market"] for row in rows):
        raise ValueError("public reader roster incomplete")
    roster=sorted(row["market"] for row in rows)
    if len(set(roster))!=len(roster):
        raise ValueError("public reader roster duplicated")
    return roster


def _control_bytes(path, *, maximum=None, receipt=False):
    """Frozen overlays may supply this file alone. Keep the original per-input limits."""
    import stat

    if receipt:
        from stockagent.live import service_code_release as owner

        if hasattr(owner, "_receipt_bytes"):
            return owner._receipt_bytes(path)
    before = path.lstat()
    if maximum is not None and before.st_size > maximum:
        raise ValueError("public control file exceeds limit")
    # A standalone recovery worker must not import deployment code to read a proof.
    reader = getattr(sys.modules.get("stockagent.runtime_identity"), "read_regular_bytes", None)
    if reader is not None:
        return reader(path, expected=before)

    def stamp(info):
        return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink,
                info.st_size, info.st_mtime_ns, info.st_ctime_ns)

    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode):
            raise ValueError("public control is not a regular file")
        if stamp(before) != stamp(opened):
            raise RuntimeError("public control changed before open")
        os.set_blocking(fd, True)
        with os.fdopen(fd, "rb", closefd=False) as stream:
            data = stream.read(opened.st_size + 1)
        if (len(data) != opened.st_size or stamp(os.fstat(fd)) != stamp(opened)
                or stamp(path.lstat()) != stamp(opened)):
            raise RuntimeError("public control changed during read")
        return data
    finally:
        os.close(fd)


def cold_reader_admitted(proofs, release, *, operations, expected_head):
    """Separate unit readiness from repeatable cold browser recovery. No service mutations."""
    from scripts.audit_public_tw_dashboard_nightly import complete_browser
    from urllib.parse import urlparse
    if len(proofs)!=2 or not expected_head:
        return False
    seen_dirs, seen_observations = set(),set()
    for path in proofs:
        path=Path(path)
        try:
            if path.resolve(strict=True)!=path or not path.is_relative_to(operations) or path in seen_dirs:
                return False
            def result(name):
                file=path/name
                if file.is_symlink() or file.stat().st_size>8<<20:
                    raise ValueError("invalid proof member")
                try:
                    raw = _control_bytes(file, maximum=8 << 20)
                except RuntimeError as exc:
                    raise ValueError("changed proof member") from exc
                return json.loads(raw)
            c,r,b=result("private-capture.json"),result("private-restore.json"),result("cold-browser.json")
            when=b.get("observed_at")
            if (not when or when in seen_observations or not complete_browser(b)
                    or urlparse(b["origin"]).hostname not in {"127.0.0.1","localhost"}
                    or c["source_code"]!=str(release) or r["source_code"]!=str(release)
                    or c["status"]!="verified_checkpoint" or c["head"]!=expected_head or r["head"]!=expected_head
                    or c["annual_curve"]!="verified" or c["position_archives"]<=0 or c["closed_event_files"]<=0
                    or r["status"]!="restored" or r["initial_cache_files"]!=0 or r["restored"]!=c["files"]
                    or r["curve_restored"]!=1 or r["position_index_restored"]!=1):
                return False
        except (OSError,ValueError,TypeError,KeyError):
            return False
        seen_dirs.add(path);seen_observations.add(when)
    return True


def adapted_reader(requested, expected, current, work, *, members=ALLOWED, tests=READER_TESTS):
    """Carry this exact reviewed overlay across unrelated releases, never merge a changed selected file."""
    if current in (None, expected, requested):
        return requested, expected
    value = json.loads(_control_bytes(requested, receipt=True))
    live = json.loads(_control_bytes(current, receipt=True))
    receipts = work/"reviewed-bases"
    receipts.mkdir(mode=0o700,exist_ok=True)

    def passed(item, base, release=None):
        return (item.get("requested") == str(requested) and item.get("base") == str(base)
                and (release is None or item.get("release") == str(release)) and item.get("returncode") == 0
                and item.get("command", READER_TESTS if members == ALLOWED else None) == tests)

    if live.get("source_overlay"):
        prior = Path(live["source_overlay"]["base_receipt"])
        accepted = receipts/(prior.parent.name+".json")
        if accepted.exists():
            item = json.loads(_control_bytes(accepted))
            if passed(item, prior, current):
                return current, prior
    base = json.loads(_control_bytes(expected, receipt=True))
    if any(base["code"]["files"].get(n) != live["code"]["files"].get(n) for n in members):
        raise ValueError("public source overlap changed; automatic merge not admitted")
    candidate_ui = value.get("public_ui")
    ui_changes = candidate_ui != base.get("public_ui")
    if ui_changes and live.get("public_ui") not in (base.get("public_ui"), candidate_ui):
        raise ValueError("public UI changed in both releases; requalify against the latest UI")
    path = receipts/(current.parent.name+".json")
    if path.is_file():
        item = json.loads(_control_bytes(path))
        if passed(item, current):
            release=Path(item["release"])
            verify_frozen_source(release,ROOT)
            return release,current
    from stockagent.live.service_code_release import verified_public_assets
    ui_root = verified_public_assets(ROOT,candidate_ui) if ui_changes else None
    release = freeze_source(ROOT,ROOT/"artifacts/operations/service_code_releases",base_receipt=current,
                            include_sources=tuple(sorted(members)),include_root=requested.parent/"source",
                            **({"public_ui_root":ui_root} if ui_changes else {}))
    new = json.loads(_control_bytes(release, receipt=True))
    merged = dict(live["code"]["files"])
    merged.update({n:value["code"]["files"][n] for n in members})
    if new["code"]["files"] != merged:
        raise ValueError("unexpected code in rebased public reader")
    checked = run_in_namespace(release,ROOT,tests,timeout=480,mount_role="public")
    atomic_write_json(path,{"requested":str(requested),"base":str(current),"release":str(release),
        "command":tests,"returncode":checked.returncode,"result":checked.stdout[-1500:],"stderr":checked.stderr[-300:]},durable=True)
    if checked.returncode or "passed" not in checked.stdout:
        raise ValueError("rebased public reader did not pass the same frozen tests")
    return release,current


def qualify_version_browser(release, work):
    """Run the candidate server in its own frozen namespace, before changing the native unit."""
    from stockagent.live.dashboard_access import public_release_version
    receipt = json.loads(_control_bytes(release, receipt=True))
    expected = public_release_version(receipt["code"]["source_sha256"],receipt["public_ui"]["sha256"])
    path = work/("qualified-ui-"+release.parent.name+".json")
    if path.is_file():
        last=json.loads(_control_bytes(path))
        if last.get("release")==str(release) and last.get("version")==expected and last.get("passed") is True:
            return
    # Only the ephemeral listener and its metrics are new; use the real
    # read-only dashboard inputs. No mock CDN, provider call or trade writer.
    code = """
import json,sys,threading
from pathlib import Path
from stockagent.live.service_code_release import verify_frozen_source
from stockagent.live.dashboard_access import public_release_version
from scripts.serve_public_dashboards import PublicDashboardServer
from scripts.record_public_dashboard_version import browser_version
root=Path.cwd(); assets=root/'services'; receipt=Path(sys.argv[1])
proof=verify_frozen_source(receipt,root)
version=public_release_version(proof['source_sha256'],proof['public_ui_sha256'])
with PublicDashboardServer(('127.0.0.1',0),public_static_root=assets/'public_dashboards',
    taifex_static_root=assets/'taifex_dashboard',tw_static_root=assets/'tw_day_trade_dashboard',
    shioaji_static_root=assets/'shioaji_api_dashboard',openbb_static_root=assets/'openbb_archive_dashboard',
    data_monitor_static_root=assets/'data_monitor_dashboard',traffic_static_root=assets/'traffic_dashboard',
    repo_root=root,taifex_upstream='http://127.0.0.1:8765',tw_upstream='http://127.0.0.1:8766',
    traffic_history_root=Path(sys.argv[2]),verified_ui_root=Path(proof['public_ui_root']),
    verified_code_version=version,verified_ui_version=proof['public_ui_sha256']) as server:
    thread=threading.Thread(target=server.serve_forever,daemon=True); thread.start()
    try:
        shell,assets=browser_version('http://127.0.0.1:'+str(server.server_port),version,proof['public_ui_sha256'])
        print(json.dumps({'passed':True,'release':str(receipt),'version':version,'shell':shell,'assets':assets}))
    finally:
        server.shutdown();thread.join(5)
"""
    run=run_in_namespace(release, ROOT, ["-B","-c",code,str(release),str(work/"probe-traffic")],
                         timeout=210,mount_role="public")
    if run.returncode:
        atomic_write_json(work/"failed-ui-probe.json",{"release":str(release),"error":run.stderr[-1400:]},durable=True)
        raise ValueError("isolated candidate browser did not pass; existing public service retained")
    result=json.loads(run.stdout.strip().splitlines()[-1])
    if result.get("version")!=expected or result.get("passed") is not True or result.get("release")!=str(release):
        raise ValueError("isolated candidate browser observed another release")
    atomic_write_json(path,result,durable=True)


def _reader_identity():
    unit = _unit_owner(PUBLIC)
    invocation, main = unit.get("InvocationID"), unit.get("MainPID")
    if (unit.get("ActiveState") != "active" or not invocation
            or not isinstance(main, str) or not main.isdecimal() or int(main) <= 0):
        raise RuntimeError("missing active public invocation")
    return invocation, int(main), native_owner_pid(ROOT, role="public")


def _check_reader(release, expected):
    verify_configured_bindings(release, ROOT, role="public")
    if (_verify_role(release, "public")["native_python_pid"] != expected[2]
            or configured_release(ROOT, role="public") != release or _reader_identity() != expected):
        raise RuntimeError("public invocation changed during verification")


def _restart_reader(release, previous):
    # The pin changes before the service. Never restart a successor on its behalf.
    if configured_release(ROOT, role="public") != release or _reader_identity() != previous:
        raise RuntimeError("public owner changed before restart")
    manager("restart", PUBLIC)
    current = _reader_identity()
    if current[0] == previous[0] or current[2] == previous[2]:
        raise RuntimeError("unconfirmed new public invocation")
    _check_reader(release, current)
    return current


def _read_starting_roster(release, expected, paper_scope, *, lose_owner=None,
                          clock=time.monotonic, retry_wait=time.sleep):
    def validate():
        if configured_release(ROOT, role="public") != release or _reader_identity() != expected:
            raise RuntimeError("public owner changed during readiness check")

    return read_starting_public(paper_scope, validate, lose_owner=lose_owner,
                                clock=clock, retry_wait=retry_wait)


def _handoff_reader(release, prior, roster, paper_scope, browser, record):
    """Keep local handoff and its recovery inside the caller's control lease."""
    installed = False
    previous = started = rollback_owner = None

    def lose_owner():
        # Once an unexpected owner or unreadable pin is observed, a later
        # matching sample cannot restore this transaction's authority.
        nonlocal rollback_owner
        rollback_owner = None

    try:
        previous = _reader_identity()
        _check_reader(prior, previous)
        install_drop_in(release, ROOT, role="public", verification_timeout_seconds=120,
                        expected_previous=prior)
        installed = True
        started = _restart_reader(release, previous)
        rollback_owner = started
        if _read_starting_roster(release, started, paper_scope, lose_owner=lose_owner) != roster:
            raise ValueError("paper roster changed during handoff")
        local = browser("http://127.0.0.1:8770", "local-grid")
        if paper_scope() != roster:
            raise ValueError("paper roster changed during local verification")
        rollback_owner = None  # A failed final identity check is not permission to restart.
        _check_reader(release, started)
    except BaseException as error:
        # Failure before install_drop_in returns can include a failed rollback.
        # The old file alone does not establish what the manager or reader uses.
        try:
            if installed:
                if rollback_owner is None:
                    raise RuntimeError("unconfirmed public restart ownership")
                _check_reader(release, rollback_owner)
                install_drop_in(prior, ROOT, role="public", verification_timeout_seconds=120,
                                expected_previous=release, rollback_from=release)
                previous = _restart_reader(prior, rollback_owner)
                restored = _read_starting_roster(prior, previous, paper_scope)
            elif previous is None or getattr(error, "unit_rollback_verified", None) is False:
                raise RuntimeError("public pin recovery not confirmed")
            else:
                restored = paper_scope()
            if restored != roster:
                raise ValueError("previous public reader or paper roster changed")
            _check_reader(prior, previous)
        except Exception as recovery:
            error.add_note(f"prior reader recovery unverified ({type(recovery).__name__})")
            status = "admission_failed_prior_reader_unverified"
            fields = dict(recovery_error=type(recovery).__name__, service_restore_verified=False)
        else:
            status = "admission_failed_prior_reader_restored"
            fields = dict(service_restore_verified=True)
        try:
            record(status, reason=type(error).__name__, **fields)
        except Exception as write_error:
            error.add_note(f"failure receipt not confirmed ({type(write_error).__name__})")
        raise
    # A persistence error on an already verified handoff must not restart a service.
    record("native_reader_verified", local_browser=local)


def main():
    from playwright.sync_api import Error as BrowserError
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", type=Path, required=True)
    parser.add_argument("--tests", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--session", type=str, required=True)
    parser.add_argument("--also-session")
    parser.add_argument("--expires-at", type=datetime.fromisoformat)
    parser.add_argument("--profile",choices=("curves","history_source_repair","signal_lookup","score_evidence","read_recovery","reference_clock",
                                             "signal_isolation","opening_read_race",
                                             "opening_preview_recovery","session_cards","version_identity","ui_only","cold_live_positions"),default="curves")
    parser.add_argument("--proof-target",action="append",help="actual exact dated link for private score readback")
    parser.add_argument("--cold-proof",action="append",type=Path,default=[],
                        help="two independent empty-cache, same-release full browser receipts for read_recovery")
    parser.add_argument("--qualify-cold", type=Path,
                        help="run both independent cold probes into a fresh private work directory before handoff")
    parser.add_argument("--positive-session", type=lambda value:date.fromisoformat(value).isoformat(),
                        help="source-backed historical day with populated detail rows for both cold probes")
    parser.add_argument("--prior-session", type=lambda value:date.fromisoformat(value).isoformat(),
                        help="the original completed close for the gated preopen reference-clock repair")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if bool(args.qualify_cold) != bool(args.positive_session):
        parser.error("--qualify-cold and --positive-session are supplied together")
    if args.qualify_cold and (not args.apply or args.profile!="read_recovery" or args.cold_proof):
        parser.error("automatic qualification is read_recovery apply only, without external cold proofs")
    reference_clock = args.profile == "reference_clock"
    preview_recovery = args.profile == "opening_preview_recovery"
    read_race = args.profile == "opening_read_race"
    signal_isolation = preview_recovery or read_race or args.profile == "signal_isolation"
    if reference_clock != bool(args.prior_session) or (reference_clock and
            (args.cold_proof or args.proof_target or args.also_session or not args.expires_at)):
        parser.error("reference clock repair requires a prior day and an explicit expiry, with no other proof profile")
    release = args.release.resolve(strict=True)
    scope = ROOT/"artifacts/operations"
    work = args.work.resolve()
    if not work.is_relative_to(scope) or not args.tests.resolve(strict=True).is_relative_to(scope):
        raise ValueError("readback and admission belong in private operations")
    work.mkdir(parents=True, exist_ok=True, mode=0o700)
    tests = json.loads(_control_bytes(args.tests))
    receipt = json.loads(_control_bytes(release, receipt=True))
    overlay = receipt["source_overlay"]
    expected = Path(overlay["base_receipt"])
    score = args.profile=="score_evidence"
    recovery = args.profile=="read_recovery"
    history_source = args.profile == "history_source_repair"
    lookup = args.profile == "signal_lookup"
    cards = args.profile == "session_cards"
    versions = args.profile in {"version_identity","ui_only"}
    inventory = args.profile == "cold_live_positions"
    if inventory:
        operator = tests.get("operator", {})
        if (operator.get("command") != COLD_LIVE_HOST_TESTS or operator.get("returncode") != 0
                or "passed" not in operator.get("result", "")):
            raise ValueError("missing operator-side readiness and admission tests")
    if (versions or inventory) and not receipt.get("public_ui"):
        raise ValueError("public version requires a sealed UI")
    version_members = VERSION_MEMBERS
    if args.profile == "version_identity" and json.loads(_control_bytes(expected, receipt=True)).get("public_ui"):
        version_members = set(overlay["included_sources"])
        if not version_members or not version_members <= VERSION_MEMBERS:
            raise ValueError("version maintenance outside the reviewed website release machinery")
    tests_required = (COLD_LIVE_TESTS if inventory else VERSION_TESTS if versions else SESSION_CARD_TESTS if cards else SIGNAL_LOOKUP_TESTS if lookup else HISTORY_SOURCE_TESTS if history_source else REFERENCE_CLOCK_TESTS if reference_clock else OPENING_PREVIEW_TESTS if preview_recovery
                      else OPENING_READ_RACE_TESTS if read_race
                      else SIGNAL_ISOLATION_TESTS if signal_isolation
                      else SCORE_TESTS if score else RECOVERY_TESTS if recovery else READER_TESTS)
    members_required = (COLD_LIVE_MEMBERS if inventory else set() if args.profile=="ui_only" else version_members if versions else SESSION_CARD_MEMBERS if cards else SIGNAL_LOOKUP_MEMBERS if lookup else HISTORY_SOURCE_MEMBERS if history_source else REFERENCE_CLOCK_MEMBERS if reference_clock else OPENING_PREVIEW_MEMBERS if preview_recovery
                        else SIGNAL_ISOLATION_MEMBERS if signal_isolation
                        else SCORE_MEMBERS if score else RECOVERY_MEMBERS if recovery else ALLOWED)
    if score and (not args.proof_target or tests.get("same_model") is not True or
                  not tests.get("model_fingerprint") or not tests.get("test_inputs") or tests.get("role")!=args.profile):
        raise ValueError("missing pinned-model, input or scored-stock qualification")
    if (tests["release"] != str(release) or tests["returncode"] != 0 or tests["command"] != tests_required
            or "passed" not in tests["result"] or set(overlay["included_sources"]) != members_required
            or overlay.get("unselected_workspace_changes_promoted") is not False):
        raise ValueError("no passing admission for this exact public reader")
    if reference_clock or signal_isolation or history_source or lookup or cards or versions or inventory:
        prior_files = json.loads(_control_bytes(expected, receipt=True))["code"]["files"]
        new_files = receipt["code"]["files"]
        permitted_new = {VERSION_RECORDER} if args.profile=="version_identity" else set()
        if (set(prior_files)-set(new_files) or (set(new_files)-set(prior_files))-permitted_new
                or {name for name in new_files if prior_files.get(name) != new_files[name]}
                != members_required):
            raise ValueError("reader overlay changed another source member")
    output = work / ("activation.json" if args.apply else "preflight.json")
    result = {"requested_release":str(release),"release":str(release),"prior":str(expected),"role":"public","broker_orders":0,"strategy_ledger_writes":0}
    def record(status, **updates):
        result.update(status=status,updated_at=datetime.now(ZoneInfo("Asia/Taipei")).isoformat(),**updates)
        atomic_write_json(output,result,durable=True)
    def browser(origin, name):
        if versions or inventory:
            from scripts.record_public_dashboard_version import observe, ORIGIN
            result = observe(ROOT,expected=release,origin=origin,store=origin==ORIGIN)
            path=work/(name+"-version.json")
            atomic_write_json(path,result,durable=True)
            return [str(path)]
        if cards:
            path = work / (name + "-session-cards.json")
            subprocess.run([sys.executable, "-B", str(ROOT / "scripts/verify_tw_dashboard_session_cards.py"),
                "--origin", origin, "--session", args.session, "--expected-dir", str(work),
                "--output", str(path)], cwd=ROOT, timeout=130, check=True)
            return [str(path)]
        if signal_isolation or lookup:
            # Prove existing browser features and a populated control date, not
            # that the unrelated most recent session has all accounting inputs.
            path = work / (name + "-signal-isolation.json")
            command = [sys.executable, "-B", str(ROOT / "scripts/verify_tw_day_trade_dashboard_functions.py"),
                "--url", origin + "/tw-day-trade/", "--mode-count", "8", "--verify-assets",
                "--detail-control-date", args.session, "--output", str(path)]
            subprocess.run(command, cwd=ROOT, timeout=170, check=True)
            proof = json.loads(_control_bytes(path))
            if lookup:
                checks={item["id"]:item for item in proof.get("checks",[]) if isinstance(item,dict) and "id" in item}
                for name in ("01.shell_health_clock_roster","01b.loaded_asset_version_matches_bytes","09b.historical_positive_detail_control",
                             "10.signal_details","22_no_document_reload_uncaught_error_or_api_failure"):
                    if checks.get(name,{}).get("state")!="passed":raise ValueError("incomplete public signal lookup readback: "+name)
                if not (checks["10.signal_details"]["detail"]["count"]>0
                        and checks["22_no_document_reload_uncaught_error_or_api_failure"]["detail"]["same_document"] is True):
                    raise ValueError("empty or reloaded signal lookup control")
                return [str(path)]
            if any(item.get("id") == "09b.historical_positive_detail_control" and item.get("state") == "passed"
                   for item in proof.get("checks", ())):
                return [str(path)]
            raise ValueError("no positive signal-details browser readback for the control date")
        if reference_clock:
            path = work / (name + "-reference-clock.json")
            command = [sys.executable, "-B", str(ROOT / "scripts/verify_tw_day_trade_dashboard_functions.py"),
                "--url", origin + "/tw-day-trade/", "--mode-count", "8", "--opening-surfaces-only",
                "--verify-assets", "--expect-phase", "close", "--expect-preview", args.prior_session,
                "--require-complete", "--output", str(path)]
            subprocess.run(command, cwd=ROOT, timeout=75, check=True)
            return [str(path)]
        if score:
            from scripts.audit_explainability_health import stock_version_browser, target_spec
            from scripts.verify_tw_research_explorer import check
            specs=[target_spec(text) for text in args.proof_target]
            private="http://127.0.0.1:8771" if origin.startswith("http://127.") else "https://penguin72487.ddnsgeek.com"
            deny=check(origin,args.session,owner=False,shots=None)
            targets,errors,_=stock_version_browser(private,specs)
            if (errors or len(targets)!=len(specs) or any(t.get("failure") for t in targets)
                    or not any(t.get("shap") and t.get("replace") for t in targets)
                    or not any(t.get("missing_semantics")=="waiting_baseline" for t in targets)):
                raise ValueError("group charts or proven missing-baseline state not rendered on private edge")
            return {"deny":deny["denied"],"owner":targets}
        records = []
        for session in dict.fromkeys(filter(None,(args.session,args.also_session))):
            path = work/(name+"-"+session+".json")
            command = [sys.executable,"-B",str(ROOT/"scripts/verify_tw_day_trade_dashboard_functions.py"),
                "--url",origin+"/tw-day-trade/","--mode-count","8","--closed-curve-date",session,
                "--require-complete","--output",str(path)]
            subprocess.run(command,cwd=ROOT,timeout=210,check=True)
            records.append(str(path))
        return records
    if args.apply and output.is_file():
        previous = json.loads(_control_bytes(output))
        if previous.get("status")=="public_verified" and previous.get("requested_release",previous.get("release"))==str(release):
            # History records a past success, not the generation currently serving.
            last = Path(previous["release"])
            if configured_release(ROOT,role="public") != last:
                atomic_write_json(work/"superseded.json",{"status":"superseded_not_reactivated",
                                  "previous_verified":str(last)},durable=True)
                return 75
            if json.loads(_control_bytes(last, receipt=True)).get("public_ui"):
                from scripts.record_public_dashboard_version import observe
                try:
                    observe(ROOT,expected=last)
                except (BrowserError,RuntimeError,ValueError,OSError,subprocess.SubprocessError) as error:
                    atomic_write_json(work/"repeat-readback.json",{"status":"waiting_public_readback",
                                      "error":type(error).__name__},durable=True)
                    return 75
            return 0
    now = datetime.now(ZoneInfo("Asia/Taipei"))
    if args.expires_at and (args.expires_at.utcoffset() is None or now >= args.expires_at):
        record("expired_without_new_handoff"); return 75
    def phase_active():
        current_time = datetime.now(ZoneInfo("Asia/Taipei"))
        protected = (not reference_clock_runway(current_time, args.session) if reference_clock
                     else 7 <= current_time.hour < 14)
        return protected or any(subprocess.run(
            ["systemctl","show","--value","-p","ActiveState",f"stockagent-tw-signal-phase-observer@{phase}.service"],
            check=True,capture_output=True,text=True).stdout.strip() not in ("inactive","failed")
            for phase in ("rollover","preopen","futures_preopen","opening","close"))
    def current_cold_proof():
        from scripts.maintain_public_signal_read_model import SOURCE, source_key
        return cold_reader_admitted(args.cold_proof, release, operations=scope,
                                    expected_head=source_key(SOURCE)[2])
    def current_lookup_proof():
        from scripts.maintain_public_signal_read_model import SOURCE, source_key
        if len(args.cold_proof)!=1:return False
        p=args.cold_proof[0].absolute()
        if p.resolve(strict=True)!=p or not p.is_relative_to(scope) or p.stat().st_size>2_000_000:return False
        return signal_lookup_trials(json.loads(_control_bytes(p, maximum=2_000_000)),release=release,head=source_key(SOURCE)[2],positive=args.session)
    if args.apply and configured_release(ROOT,role="public")!=release and phase_active():
        record("waiting_monitored_trade_phase"); return 75
    def current_reference_proof():
        return reference_clock_admitted(tests.get("reference_projection"), session=args.session,
                    prior=args.prior_session, now=datetime.now(ZoneInfo("Asia/Taipei")))
    if reference_clock and not current_reference_proof():
        record("waiting_exact_reference_projection"); return 75
    if recovery and args.apply and configured_release(ROOT,role="public")!=release:
        if args.qualify_cold:
            from scripts.qualify_tw_dashboard_cold_reader import qualify

            record("qualifying_two_independent_cold_readers", qualification_path=str(args.qualify_cold))
            try:
                args.cold_proof = qualify(release, args.qualify_cold, positive_session=args.positive_session)
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                record("waiting_repeated_cold_browser_readback", reason=str(error)[:500]); return 75
            if args.expires_at and datetime.now(ZoneInfo("Asia/Taipei")) >= args.expires_at:
                record("expired_without_new_handoff"); return 75
        if not current_cold_proof():
            record("waiting_repeated_cold_browser_readback"); return 75
    verify_frozen_source(release,ROOT)
    try:
        current=configured_release(ROOT,role="public")
        if preview_recovery or read_race or cards or versions:
            release,expected=adapted_reader(release,expected,current,work,
                    members=members_required,tests=tests_required)
        elif inventory or score or recovery or reference_clock or signal_isolation or history_source or lookup or cards:
            if current not in {release,expected}:raise ValueError("reader requires a newly qualified exact base")
        else:
            release,expected=adapted_reader(release,expected,current,work)
    except ValueError as error:
        record("waiting_verified_compatible_public_base",reason=str(error));return 75
    result.update(release=str(release),prior=str(expected))
    def inventory_trial():
        from scripts.benchmark_tw_live_positions_cold import qualify
        from stockagent.live.public_daily_quotes import OfficialDailyQuoteSource
        return qualify(work,base=expected,candidate=release,source=OfficialDailyQuoteSource(ROOT/"data_tw_public").revision(),
                       day=args.session)
    if inventory:
        result["cold_live_positions"] = inventory_trial()
        browser_trial = json.loads(_control_bytes(work / "browser-comparison.json"))
        suite = browser_trial.get("version_suites", {})
        if (browser_trial.get("release") != str(release) or browser_trial.get("browser_ok") is not True
                or suite.get("returncode") != 0 or "passed" not in suite.get("tail", "")):
            raise ValueError("missing process-cold browser and concurrent version-suite proof for this release")
    if versions or inventory:
        qualify_version_browser(release,work)
    with control_lease(owner="verified-public-reader-only",timeout_seconds=10):
        old = configured_release(ROOT,role="public")
        if lookup and not current_lookup_proof():
            record("waiting_exact_cold_signal_lookup_trials"); return 75
        if old not in (release,expected):
            record("waiting_newer_public_base"); return 75
        _verify_role(old,"public")
        def paper_scope(*, before_fetch=None):
            return read_paper_roster(live_api, before_fetch=before_fetch)
        try:
            roster = paper_scope()
        except (ValueError,OSError) as error:
            record("waiting_verified_paper_roster",reason=type(error).__name__); return 75
        if not args.apply:
            record("preflight_passed",mode_count=len(roster)); return 0
        if old != release:
            if phase_active():
                record("waiting_monitored_trade_phase"); return 75
            if args.expires_at and datetime.now(ZoneInfo("Asia/Taipei")) >= args.expires_at:
                record("expired_without_new_handoff"); return 75
            if reference_clock and not current_reference_proof():
                record("reference_projection_aged_before_handoff"); return 75
            if recovery and not current_cold_proof():
                record("cold_source_advanced_before_handoff"); return 75
            if lookup and not current_lookup_proof():
                record("signal_source_advanced_before_handoff"); return 75
            if inventory and inventory_trial() != result["cold_live_positions"]:
                record("inventory_source_advanced_before_handoff"); return 75
            record("handoff_started")
            _handoff_reader(release, old, roster, paper_scope, browser, record)
    # A failed WAN path is not a reason to roll back a verified local reader.
    try:
        public = browser("https://penguin72487.dpdns.org","public-grid")
        if configured_release(ROOT,role="public")!=release:
            raise ValueError("public release changed during external readback")
        if not (versions or inventory) and json.loads(_control_bytes(release, receipt=True)).get("public_ui"):
            from scripts.record_public_dashboard_version import observe
            atomic_write_json(work/"verified-public-version.json",observe(ROOT,expected=release),durable=True)
    except (BrowserError,ValueError,OSError,RuntimeError,subprocess.SubprocessError) as error:
        record("waiting_public_readback",reason=str(error)[:400]); return 75
    record("public_verified",public_browser=public,mode_count=len(roster))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
