"""Profile a fresh, loopback-only dashboard from a frozen source and a fixed query."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DAY = "2026-11-19"
EQUIVALENCE_DAYS = ("2026-01-05", "2026-08-13", DEFAULT_DAY)


def detail_query(day, *, signals):
    fields = {"start_date": day, "end_date": day, "mode": "all", "symbol": "", "status": "all"}
    if signals:
        fields.update(hide_zero_targets=1, revision_scope="latest")
    return "?" + urlencode({**fields, "offset": 0, "limit": 100})


def digest_json(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def write_receipt(path, value):
    from downloader.artifact_io import atomic_write_json

    atomic_write_json(path, value, durable=True)


def require_private_mounts():
    if Path("/proc/self/ns/mnt").samefile("/proc/1/ns/mnt"):
        raise OSError("the benchmark cannot mount anything in the host namespace")


def mount_frozen_code(source):
    """Use the same absolute import and source-root paths as the native unit."""
    require_private_mounts()
    source = source.resolve(strict=True)
    releases = ROOT / "artifacts/operations/service_code_releases"
    if source.name != "source" or source.parent.parent != releases:
        raise ValueError("benchmark code must be a frozen StockAgent release")
    for name in ("stockagent", "downloader", "scripts"):
        member = source / name
        target = ROOT / name
        if not member.is_dir() or member.is_symlink() or not target.is_dir() or target.is_symlink():
            raise ValueError("frozen code member is not an exact directory")
        subprocess.run(["mount", "--bind", str(member), str(target)], check=True, timeout=10)
        subprocess.run(["mount", "-o", "remount,bind,ro", str(target)], check=True, timeout=10)


def mask_retained_original(work):
    # This bootstrap must not import the checkout's engine before the frozen
    # owner starts. Use only the layout receipt's exact authorized paths.
    require_private_mounts()
    work = work.resolve(strict=True)
    plan = json.loads((work / "signal-layout-install.json").read_bytes())
    source = ROOT / "service_data/live/tw_day_trade_simulation/signals.jsonl"
    original = work / "retained-original-signals.jsonl"
    if (plan.get("contract") != "paper_closed_signal_storage_cutover_v1"
            or plan.get("state") != "installed_waiting_native_acceptance"
            or plan.get("signals") != str(source) or plan.get("incoming") != str(original)
            or not original.is_file() or original.is_symlink()):
        raise ValueError("mask requires a qualified production layout receipt and exact files")
    info = original.stat()
    generation = [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]
    aliases = [original]
    service_ops = ROOT / "service_data/operations"
    artifact_ops = ROOT / "artifacts/operations"
    for primary, other in ((service_ops, artifact_ops), (artifact_ops, service_ops)):
        if original.is_relative_to(primary):
            alias = other / original.relative_to(primary)
            if not alias.samefile(original):
                raise OSError("legacy alias does not match the admitted original inode")
            aliases.append(alias)
            break
    if (not original.is_relative_to(service_ops) and not original.is_relative_to(artifact_ops)
            or len(aliases) != 2 or generation != plan["retained_generation"]
            or info.st_nlink != 1 or not source.is_file()):
        raise OSError("refuse to mask anything except the exact raw alias in a private mount namespace")
    for alias in aliases:
        subprocess.run(["mount", "--bind", "/dev/null", str(alias)], check=True, timeout=10)
    if not all(alias.samefile("/dev/null") and not alias.is_file() for alias in aliases):
        raise OSError("an admitted raw alias is still readable")
    return source


def child(source, ports, directory, static_root, prewarm=True, *, hide_work=None):
    mount_frozen_code(source)
    if hide_work is not None:
        mask_retained_original(hide_work)
    from scripts import serve_public_dashboards as app
    from stockagent.live import tw_day_trade_service_sync as sync
    from stockagent.live import public_daily_quotes as daily, public_dashboards as projection
    from stockagent.live import tw_day_trade_dashboard as dashboard

    def log(name, start, **data):
        print("BENCH " + json.dumps({"name": name, "start": start, "elapsed_ms": (time.monotonic()-start)*1000,
            "thread": threading.current_thread().name, **data}), flush=True)

    for owner, names in ((app.PublicDashboardServer, ("prewarm_default_views", "prewarm_overview", "tw_status", "tw_history",
                       "cached_paper_json", "content_token", "cached_local_json", "tw_execution_notification")),
                         (app, ("build_dashboard_signal_page", "sanitize_tw_signals", "sanitize_tw_status",
                                "build_dashboard_snapshot", "build_dashboard_revision", "_prepared")),
                         (dashboard, ("dashboard_opening_attempt_rows", "dashboard_opening_diagnostics",
                                      "_capture_committed_snapshot_inputs",
                                      "_opening_signal_latency_summary", "_available_session_dates",
                                      "_tail_for_session", "_unattended_guardian_status",
                                      "_load_opening_tail_projection", "_hash_jsonl_prefix",
                                      "_rehydrate_narrow_signal_page", "_signal_position_overlays",
                                      "_signal_page_position_overlays", "_overlay_signal_page_rows",
                                      "_lookup_signal_feature_drivers", "_narrow_signal_page_projection",
                                      "_latest_committed_signal_rows", "_position_history_source_signature")),
                         (daily.OfficialDailyQuoteSource, ("_load_sessions",)),
                         (daily, ("_projected_daily_quote_rows",)),
                         (projection, ("_scrub_public_value",))):
        for name in names:
            function = getattr(owner, name, None)
            if function is None:
                continue

            def profiled(*args, fn=function, stage=name, **kwargs):
                t0, fields = time.monotonic(), {}
                if stage == "build_dashboard_signal_page":
                    kwargs.setdefault("timing_ms", fields)
                try:
                    return fn(*args, **kwargs)
                finally:
                    extra = {}
                    if stage == "_load_sessions" and len(args) >= 2:
                        extra = {"dates":len(args[1]),"symbols":len(kwargs.get("symbols") or ())}
                    log(stage, t0, stages=fields, **extra)

            setattr(owner, name, profiled)
    captured = sync.captured_paper_read_guard

    @contextmanager
    def profiled_capture(*args, **kwargs):
        t0 = time.monotonic()
        with captured(*args, **kwargs) as receipt:
            log("capture_enter", t0)
            yield receipt

    sync.captured_paper_read_guard = profiled_capture
    if not prewarm:
        app.PublicDashboardServer.prewarm_default_views = lambda self: None
    return app.main(["--host", "127.0.0.1", "--port", str(ports[0]), "--owner-port", str(ports[1]),
        "--member-port", str(ports[2]), "--repo-root", str(ROOT), "--tw-static-root", str(static_root),
        "--traffic-history-root", str(directory / "traffic")])


def browser(url):
    from playwright.sync_api import sync_playwright
    from scripts.observe_tw_day_trade_signal_phases import browser_profile_launch_options

    init = """(() => {
      const marks={}, tasks=[]; window.startupMarks=marks; window.startupTasks=tasks;
      if (PerformanceObserver.supportedEntryTypes.includes('longtask'))
        new PerformanceObserver(e=>tasks.push(...e.getEntries().map(x=>[x.startTime,x.duration]))).observe({type:'longtask',buffered:true});
      function sample(){
        for (const [name,selector,n] of [['modes','#mode-cards article[data-public-signal-key]',8],
            ['signals','#signal-body tr[data-signal-key]',100],['positions','#position-body tr[data-position-key]',1]]) {
          if(marks[name]===undefined && document.querySelectorAll(selector).length>=n) marks[name]=performance.now();
        }
      }
      new MutationObserver(sample).observe(document,{subtree:true,childList:true});
    })();"""
    with sync_playwright() as api:
        chromium = api.chromium.launch(**browser_profile_launch_options("cpu-2d"), timeout=10_000)
        try:
            tab = chromium.new_page(viewport={"width": 1280, "height": 800}, service_workers="block")
            tab.add_init_script(init)
            navigation, endpoints, failures = [], [], []
            status_responses = []
            tab.on("framenavigated", lambda frame: navigation.append(frame.url) if frame == tab.main_frame else None)
            def capture_response(value):
                parsed = urlsplit(value.url)
                if "/api/" in parsed.path:
                    endpoints.append({"path":parsed.path, "query":parsed.query,
                        "status":value.status, "timing":value.headers.get("server-timing")})
                if parsed.path == "/tw-day-trade/api/status" and value.status == 200:
                    status_responses.append(value)

            tab.on("response", capture_response)
            tab.on("requestfailed", lambda request: failures.append({"path":urlsplit(request.url).path,
                "failure":request.failure}) if "/api/" in request.url else None)
            tab.goto(url, wait_until="domcontentloaded", timeout=30_000)
            tab.wait_for_function("() => window.startupMarks?.modes !== undefined && window.startupMarks?.signals !== undefined",
                                  timeout=45_000)
            result = tab.evaluate("""() => ({marks:window.startupMarks,longtasks:window.startupTasks,
                modeCount:document.querySelectorAll('#mode-cards article[data-public-signal-key]').length,
                signalCount:document.querySelectorAll('#signal-body tr[data-signal-key]').length,
                timing:[...performance.getEntriesByType('navigation'),...performance.getEntriesByType('resource')]
                   .map(e=>({path:new URL(e.name).pathname,query:new URL(e.name).search,start:e.startTime,
                    request:e.requestStart,response:e.responseStart,end:e.responseEnd,
                    bytes:e.transferSize,body:e.encodedBodySize,protocol:e.nextHopProtocol}))})""")
            # Verify content after recording the DOM clocks so the check itself
            # is not in the latency measurement.
            if status_responses:
                accepted = status_responses[0].json()
                result["status_proof"] = {
                    "session_date": accepted["session_date"],
                    "mode_count": len(accepted["modes"]),
                    "opening_diagnostics_sha256": digest_json(accepted.get("opening_signal_latency")),
                }
            return {**result, "navigation_count": len(navigation), "endpoints": endpoints, "failed": failures}
        finally:
            chromium.close()


def request_json(url, path):
    t0 = time.monotonic()
    with urlopen(url + path, timeout=35) as response:
        first = time.monotonic()
        body = response.read()
        timing = response.headers.get("Server-Timing")
    return {"start":t0,"ttfb_ms":(first-t0)*1000,"full_ms":(time.monotonic()-t0)*1000,
            "server_timing":timing, "bytes":len(body)}, json.loads(body)


def origin(url, *, rows_output=None):
    live, _ = request_json(url, "api/live-snapshot")
    signals, page = request_json(url, "api/signals" + detail_query(DEFAULT_DAY, signals=True))
    if rows_output:
        if rows_output.exists():
            raise FileExistsError("retain the original public sample")
        write_receipt(rows_output, {"rows": page["rows"], "paper_view": page.get("paper_view")})
    return {"preceding_live_snapshot":live,"signals":signals,"count":len(page["rows"]),
            "total":page["total"],"rows_sha256":digest_json(page["rows"])}


def readback_facts(url):
    _, live = request_json(url, "api/live-snapshot")
    _, status = request_json(url, "api/status?date=" + DEFAULT_DAY)
    stable = ("public_signal_key", "session_date", "open_position_count", "entry_requested_shares",
              "entry_filled_shares", "entry_unfilled_shares", "total_equity_twd", "cumulative_realized_net_pnl_twd")
    modes = {row["market"]: {key: row.get(key) for key in stable} for row in status["modes"]}
    facts = {"modes": modes, "live_open_rows_sha256": digest_json(live["rows"]), "sessions": {}}
    for day in EQUIVALENCE_DAYS:
        current = facts["sessions"][day] = {}
        for name in ("signals", "positions"):
            _, page = request_json(url, "api/" + name + detail_query(day, signals=name == "signals"))
            if (page["start_date"] != day or page["end_date"] != day
                    or not (page["paper_view"]["as_of_committed_version"] is True)
                    or not len(page["rows"]) == page["returned"] == min(100, page["total"])):
                raise ValueError(f"{name} did not prove its complete first page for {day}")
            current[name] = {"total": page["total"], "rows_sha256": digest_json(page["rows"])}
        _, chart = request_json(url, "api/history?"+urlencode({
            "start_date": day, "end_date": day, "range": "all", "resolution": "1m", "encoding": "v2"}))
        if not chart["minute_series"]:
            raise ValueError(f"minute-series proof is missing for {day}")
        current["minute_series_sha256"] = digest_json(chart["minute_series"])
    return facts


def launch(args):
    sockets = []
    for _ in range(3):
        server = socket.socket()
        server.bind(("127.0.0.1", 0))
        sockets.append(server)
    ports = [server.getsockname()[1] for server in sockets]
    for server in sockets:
        server.close()
    static = args.static_root or (ROOT / "services/tw_day_trade_dashboard")
    log = args.output.with_suffix(".log")
    trace = []
    hide_work = getattr(args, "hide_work", None)
    with log.open("x") as handle:
        env = {**os.environ, "PYTHONDONTWRITEBYTECODE":"1", "MALLOC_ARENA_MAX":"2", "KMP_AFFINITY":"disabled",
               "OMP_NUM_THREADS":"1","MKL_NUM_THREADS":"1","OPENBLAS_NUM_THREADS":"1","NUMEXPR_NUM_THREADS":"1"}
        env.setdefault("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", "/var/cache/stockagent-public-dashboards")
        env.pop("STOCKAGENT_PUBLIC_PINNED_SOURCE", None)  # exact isolated source, not the native owner mount
        cmd = ["unshare","--mount","--propagation","private",
            sys.executable,"-B","-m","scripts.benchmark_tw_dashboard_startup","--child",str(args.source),
            "--ports",*(str(x) for x in ports),"--output",str(args.output),"--static-root",str(static)]
        if args.no_prewarm:
            cmd.append("--no-prewarm")
        if hide_work:
            cmd.extend(("--hide-work", str(hide_work)))
        with subprocess.Popen(cmd, cwd=ROOT, stdout=handle, stderr=handle, env=env) as proc:
            try:
                deadline = time.monotonic() + 30
                while time.monotonic()<deadline and "[public-dashboards] listening=" not in log.read_text():
                    if proc.poll() is not None:
                        raise RuntimeError("fresh gateway exited before listening; see " + str(log))
                    time.sleep(.02)
                if proc.poll() is not None:
                    raise RuntimeError("fresh gateway is not active; see " + str(log))
                url = f"http://127.0.0.1:{ports[0]}/tw-day-trade/"
                def read_origin(address):
                    return origin(address, rows_output=args.output.with_suffix(".rows.json") if args.save_rows else None)
                reader = {"origin": read_origin, "browser": browser, "equivalence": readback_facts}[args.kind]
                result = reader(url)
            finally:
                proc.terminate()
                proc.wait(timeout=8)
        for line in log.read_text().splitlines():
            if line.startswith("BENCH "):
                try:
                    trace.append(json.loads(line[6:]))
                except json.JSONDecodeError:
                    continue
    receipt = {"kind":args.kind,"source":str(args.source),"original_hidden":bool(hide_work),
               "production_paths_frozen_mount":True,
               "prewarm_disabled_for_ablation":bool(args.no_prewarm),"result":result,"server_trace":trace}
    write_receipt(args.output, receipt)
    print(json.dumps({"output":str(args.output),"kind":args.kind,"summary":result.get("marks",result.get("signals"))}),flush=True)
    return result


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source",type=Path)
    parser.add_argument("--static-root", type=Path)
    parser.add_argument("--kind",choices=("origin","browser","equivalence"),default="origin")
    parser.add_argument("--public-url")
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--child",type=Path)
    parser.add_argument("--ports",type=int,nargs=3)
    parser.add_argument("--no-prewarm",action="store_true")
    parser.add_argument("--hide-work",type=Path)
    parser.add_argument("--restart-audit-masked",type=Path)
    parser.add_argument("--engine-source",type=Path)
    parser.add_argument("--save-rows", action="store_true", help="store the exact already-public first-page rows for parity analysis")
    args=parser.parse_args()
    if args.child:
        return child(args.child.resolve(), args.ports, args.output.parent, args.static_root,
                     not args.no_prewarm, hide_work=args.hide_work)
    if args.restart_audit_masked:
        mount_frozen_code(args.engine_source)
        state_dir = mask_retained_original(args.restart_audit_masked).parent
        from scripts.audit_tw_day_trade_restart import audit
        audit(state_dir, args.output, require_full_modes=True, require_committed=True)
        return 0
    if args.output.exists():
        parser.error("receipt must be new")
    if args.public_url:
        if args.kind == "origin":
            result = origin(args.public_url, rows_output=args.output.with_suffix(".rows.json") if args.save_rows else None)
        elif args.kind == "equivalence":
            result = readback_facts(args.public_url)
        else:
            result = browser(args.public_url)
        write_receipt(args.output, {"kind":"external_" + args.kind,"result":result})
        print(json.dumps(result.get("marks", result.get("signals"))),flush=True)
    else:
        args.source=args.source.resolve(strict=True)
        launch(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
