"""Qualify a frozen public reader in two empty caches, without installing it."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date
import hashlib
import inspect
import json
from pathlib import Path
import subprocess
import sys
import time

from downloader.artifact_io import atomic_write_json
from scripts.audit_public_tw_dashboard_nightly import complete_browser
from stockagent.live.service_code_release import run_in_namespace, verify_frozen_source


ROOT = Path(__file__).resolve().parents[1]
BROWSER = ROOT / "scripts/verify_tw_day_trade_dashboard_functions.py"
AUDITOR = (BROWSER, ROOT / "scripts/tw_day_trade_guardian_evidence.py",
           ROOT / "scripts/observe_tw_day_trade_signal_phases.py",
           ROOT / "scripts/tw_signal_phase_evidence.py", ROOT / "scripts/probe_browser_runtime.py")


def _frozen_worker():
    # Only inputs in the pinned public namespace are imported here. The outer
    # operator, deployment control and independent Playwright auditor are not
    # members of a production public release (and must not be made members).
    from datetime import datetime, timezone
    import inspect
    import json
    import os
    from pathlib import Path
    import sys
    import tempfile
    import threading
    import time

    from downloader.artifact_io import atomic_write_json
    from scripts import maintain_public_signal_read_model as reader
    from stockagent.live.service_code_release import verify_mounted_source

    root = Path.cwd().resolve()
    operation, release_name, work_name, *args = sys.argv[1:]
    release, work = Path(release_name), Path(work_name)
    verify_mounted_source(release, root, os.getpid(), role="public")
    if (work.resolve(strict=True) != work or not work.is_relative_to(root / "artifacts/operations")
            or work.stat().st_mode & 0o077):
        raise ValueError("cold probe workset is not private and canonical")
    store = work / "private-source-bound.sqlite3"
    if operation == "capture" and not args:
        spool = root / "artifacts/operations/tw_closed_signal_shards"
        head = json.loads((spool / "latest.json").read_bytes())
        proof = Path(head["receipt"]).resolve(strict=True)
        if head["status"] != "verified" or not proof.is_relative_to(spool):
            raise ValueError("closed-source shard proof is not verified")
        began = time.monotonic()
        capture = reader.publish(reader.SOURCE, reader.DEFAULT_CACHE, store, json.loads(proof.read_bytes()))
        capture.update(source_code=str(release), closed_source=str(proof), capture_seconds=time.monotonic()-began)
        atomic_write_json(work / "capture.json", capture, durable=True)
        if (capture["status"] != "verified_checkpoint" or capture["annual_curve"] != "verified"
                or capture["position_archives"] < 1 or capture["closed_event_files"] < 1):
            raise ValueError("source checkpoint lacks verified annual history, positions or events")
        return
    if operation != "serve" or len(args) != 1 or args[0] not in ("1", "2"):
        raise ValueError("unknown cold probe operation")
    trial = work / f"cold-{args[0]}"
    if trial.resolve(strict=True) != trial or trial.stat().st_mode & 0o077:
        raise ValueError("unsafe trial directory")
    capture = json.loads((work / "capture.json").read_bytes())
    atomic_write_json(trial / "private-capture.json", capture, durable=True)
    with tempfile.TemporaryDirectory(prefix="empty-cache-", dir=trial) as temporary:
        cache = Path(temporary)
        initial_files = len(list(cache.iterdir()))
        if initial_files:
            raise ValueError("cold probe must start in an empty cache")
        began = time.monotonic()
        r = reader.restore(reader.SOURCE, cache, store)
        r.update(source_code=str(release), initial_cache_files=initial_files, restore_seconds=time.monotonic()-began)
        atomic_write_json(trial / "private-restore.json", r, durable=True)
        if (r["status"] != "restored" or r["head"] != capture["head"] or r["restored"] != capture["files"]
                or r["curve_restored"] != 1 or r["position_index_restored"] != 1):
            raise ValueError("empty cache was not restored from the requested source version")
        os.environ["STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR"] = str(cache)
        os.environ["STOCKAGENT_DASHBOARD_PERFORMANCE_DIR"] = str(trial / "telemetry")
        from scripts.serve_public_dashboards import PublicDashboardServer, build_parser

        opts = {k: v for k, v in vars(build_parser().parse_args([])).items()
                if k in inspect.signature(PublicDashboardServer).parameters}
        opts["traffic_history_root"] = trial / "traffic"
        server = PublicDashboardServer(("127.0.0.1", 0), audience="public", **opts)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            atomic_write_json(trial / "server-ready.json", {"origin":f"http://127.0.0.1:{server.server_port}/tw-day-trade/",
                "release":str(release),"head":r["head"],"pid":os.getpid(),
                "ready_at":datetime.now(timezone.utc).isoformat()}, durable=True)
            deadline = time.monotonic() + 470
            while not (trial / "browser-finished.json").is_file():
                if time.monotonic() >= deadline:
                    raise TimeoutError("independent browser did not finish")
                if not thread.is_alive():
                    raise RuntimeError("private loopback reader exited")
                time.sleep(.25)
        finally:
            server.shutdown()
            server.server_close()


def _worker_command(release, work, operation, *args):
    # Use code as a literal argv element; the canonical scripts directory is
    # deliberately hidden by the frozen mount. No shell or workspace import.
    source = inspect.getsource(_frozen_worker) + "\n_frozen_worker()\n"
    return ["-B", "-c", source, operation, str(release), str(work), *args]


def _probe_command(release, work, operation, *args, timeout=640):
    return run_in_namespace(release, ROOT, _worker_command(release, work, operation, *args),
                            timeout=timeout, mount_role="public")


def _done(result, label):
    if result.returncode:
        raise RuntimeError(f"{label}: {(result.stderr or result.stdout)[-2600:]}")


def _auditor_identity():
    return {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in AUDITOR}


def _browser_trial(release, work, ordinal, positive_session, capture, auditor):
    trial = work / f"cold-{ordinal}"
    trial.mkdir(mode=0o700)
    with ThreadPoolExecutor(max_workers=1) as pool:
        worker = pool.submit(_probe_command, release, work, "serve", str(ordinal))
        try:
            ready_path = trial / "server-ready.json"
            deadline = time.monotonic() + 185
            while not ready_path.is_file():
                if worker.done():
                    _done(worker.result(), "private reader bootstrap")
                    raise RuntimeError("private reader exited without a socket proof")
                if time.monotonic() >= deadline:
                    raise TimeoutError("private reader never reached its socket")
                time.sleep(.25)
            ready = json.loads(ready_path.read_bytes())
            from urllib.parse import urlparse

            origin = urlparse(ready["origin"])
            if (ready["release"] != str(release) or ready["head"] != capture["head"] or worker.done()
                    or origin.scheme != "http" or origin.hostname != "127.0.0.1" or not origin.port
                    or origin.path != "/tw-day-trade/" or origin.username or origin.password
                    or origin.query or origin.fragment or _auditor_identity() != auditor):
                raise ValueError("browser trial cannot prove the pinned loopback reader and audit code")
            with (trial / "browser.log").open("xb") as log:
                result = subprocess.run([sys.executable, "-B", str(BROWSER), "--url", ready["origin"],
                    "--mode-count", "8", "--annual", "--detail-control-date", positive_session,
                    "--require-complete", "--verify-assets", "--output", str(trial / "cold-browser.json")],
                    cwd=ROOT, timeout=440, stdout=log, stderr=subprocess.STDOUT, check=False)
            report = json.loads((trial / "cold-browser.json").read_bytes())
            if (result.returncode or not complete_browser(report) or report["origin"] != ready["origin"]
                    or _auditor_identity() != auditor or worker.done()):
                raise ValueError(f"cold trial {ordinal} did not complete; see {trial / 'cold-browser.json'}")
            print(f"cold trial {ordinal} passed in a distinct pinned reader", flush=True)
        finally:
            atomic_write_json(trial / "browser-finished.json", {"finished": True}, durable=True)
    _done(worker.result(), f"private reader {ordinal} teardown")
    return trial


def qualify(release, work, *, positive_session):
    frozen = verify_frozen_source(release, ROOT)
    release = Path(frozen["receipt"])
    if (work.resolve() != work or not work.is_relative_to(ROOT / "artifacts/operations")
            or work.exists()):
        raise ValueError("qualification needs a new canonical private operations directory")
    work.mkdir(mode=0o700)
    auditor = _auditor_identity()
    atomic_write_json(work / "audit-identity.json", auditor, durable=True)
    try:
        _done(_probe_command(release, work, "capture", timeout=445), "fixed source checkpoint")
        capture = json.loads((work / "capture.json").read_bytes())
        trials = [_browser_trial(release, work, n, positive_session, capture, auditor) for n in (1, 2)]
        if verify_frozen_source(release, ROOT) != frozen:
            raise ValueError("frozen reader changed before qualification completed")
    except Exception as error:
        atomic_write_json(work / "qualification.json", {"status":"not_verified", "release":str(release),
            "reason":str(error), "error_type":type(error).__name__}, durable=True)
        raise
    atomic_write_json(work / "qualification.json", {"status":"two_independent_cold_reads_verified",
        "release":str(release),"source_head":capture["head"],"trials":[str(t) for t in trials]}, durable=True)
    return trials


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--positive-session", required=True, type=lambda value:date.fromisoformat(value).isoformat())
    args = parser.parse_args()
    qualify(args.release, args.output, positive_session=args.positive_session)
    return 0


if __name__ == "__main__":
    sys.exit(main())
