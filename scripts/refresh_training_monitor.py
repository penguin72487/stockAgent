#!/usr/bin/env python3
"""Fetch one minute of remote queue metadata for the private dashboard."""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
import gzip
import io
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json
from stockagent.live import training_backtest_day, training_monitor, training_monitor_detail as detail
from stockagent.live import training_forward_report
from stockagent.live import training_result_mirror as receipt_mirror
from stockagent.remote_ssh import post_quantum_ssh


MAX_WIRE_BYTES = 8 * 1024**2
MAX_DECODED_BYTES = 24 * 1024**2
REMOTE_POLL_TIMEOUT_SECONDS = 40
REMOTE_COMMAND = (
    'cd /root/stockAgent && '
    'if [[ -z "${FINTECH_ENV_PATH:-}" && ! -x /venv/fintech/bin/python ]]; then '
    'legacy_prefix=$(jq -er .conda_prefix artifacts/markets/tw_futures_full_history_20261030_v1/cuda-preflight-20261030.json 2>/dev/null) && '
    '[[ "$legacy_prefix" == /* && -x "$legacy_prefix/bin/python" ]] && export FINTECH_ENV_PATH="$legacy_prefix"; '
    'fi; '
    'export CUDA_VISIBLE_DEVICES="" OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MPLBACKEND=Agg && '
    'source scripts/runtime_env.sh && exec_fintech_python -B -P -'
)


def _remote_program(known, known_days, known_receipts=None):
    modules = [(module.__name__, Path(module.__file__).read_text(encoding="utf-8"))
               for module in (training_monitor, training_backtest_day, training_forward_report, detail, receipt_mirror)]
    return f"""import gzip, json, sys, types
from pathlib import Path
for name, source in {modules!r}:
    code = types.ModuleType(name)
    sys.modules[name] = code
    exec(compile(source, name, "exec"), code.__dict__)
monitor = sys.modules[{training_monitor.__name__!r}]
details = sys.modules[{detail.__name__!r}]
repo = Path.cwd()
status = monitor.collect_raw(repo)
try:
    studies = details.collect_experiments(repo, status, {known!r}, {known_days!r})
except (OSError, TypeError, ValueError, KeyError, ImportError):
    studies = None
if studies:
    available = 12 * 1024**2
    for entry in studies.values():
        for row in entry.get("folds", ()):
            if "days" in row:
                size = len(json.dumps(row["days"], separators=(",", ":")).encode())
                if size > available:
                    del row["days"]
                else:
                    available -= size
receipts = sys.modules[{receipt_mirror.__name__!r}].collect(repo, {known_receipts or {}!r})
payload = json.dumps({{"status": status, "experiments": studies, "study_receipts": receipts}}, separators=(",", ":"))
sys.stdout.buffer.write(gzip.compress(payload.encode(), compresslevel=3))
""".encode()


def _known_records(root, previous):
    # A missing report dependency can leave hundreds of completed folds with
    # only raw metrics. Rotate unchanged incomplete comparisons by last write
    # time so their recovery cannot time out the live queue. A changed local
    # file or a changed remote revision always triggers a fresh read.
    known = {}
    pending = []
    for run, entry in previous.get("runs", {}).items():
        known[run] = {}
        for row in entry["folds"]:
            fold = row["fold"]
            token = detail._file_token(detail.record_file(root, run, fold))
            if not token or row.get("local_identity") != list(token):
                continue
            if row["reusable"]:
                known[run][str(fold)] = row["revision"]
            elif row["summary"].get("state") == "complete":
                pending.append((token[3], run, fold, row["revision"], entry.get("started_at") or ""))
    # The daily-position projection has a separate four-fold budget. For
    # whole comparisons, always include the newest completed publication.
    if len(pending) > 6:
        newest = max(pending, key=lambda item: (item[4], item[2], item[0]))
        pending.remove(newest)
        for _, run, fold, revision, _ in sorted(pending)[5:]:
            known[run][str(fold)] = revision
    return known


def _known_days(root, previous):
    return {
        run: [str(row["fold"]) for row in entry["folds"]
              if row.get("day_projection_version") == training_backtest_day.PROJECTION_VERSION
              and all(detail._file_token(training_backtest_day.day_file(root, run, row["fold"], month))
                      for month in row["day_months"])]
        for run, entry in previous.get("runs", {}).items()
    }


def _publish_experiments(root, previous, updates, stamp):
    if updates is None:
        runs = previous.get("runs", {})
        observed, state = previous.get("observed_at"), "unavailable"
    else:
        runs = {}
        previous_runs = previous.get("runs", {})

        def retain_completed(run, entry, location):
            folds = entry.get("folds", ())
            if (entry.get("location") == location and entry.get("started_at") and folds
                    and all(row["summary"]["state"] == "complete"
                            and row.get("local_identity") == list(detail._file_token(
                                detail.record_file(root, run, row["fold"])) or ()) for row in folds)):
                runs[run] = entry

        for run, entry in updates.items():
            old_run = previous_runs.get(run, {})
            if entry.get("retained_completion") is True:
                retain_completed(run, old_run, entry["location"])
                continue
            prior = {row["fold"]: row for row in old_run.get("folds", [])}
            rows = []
            for row in entry["folds"]:
                fold = row["fold"]
                days = {}
                if "days" in row:
                    months = training_backtest_day.write_day_projection(root, run, fold, row["revision"], row["days"])
                    days = {"day_months": months, "day_projection_version": training_backtest_day.PROJECTION_VERSION}
                if "record" in row:
                    destination = detail.record_file(root, run, fold)
                    atomic_write_json(destination, row["record"], compact=True)
                    rows.append({**{key: row[key] for key in ("fold", "revision", "reusable", "summary")},
                                 **days,
                                 "local_identity": list(detail._file_token(destination) or ())})
                else:
                    if prior[fold]["revision"] != row["revision"]:
                        raise ValueError("experiment delta has no matching prior generation")
                    rows.append({**prior[fold], **days})
            review = old_run.get("year_review")
            completed = [row for row in rows if row["summary"].get("scopes")]
            if completed and (not review or any(prior.get(row["fold"], {}).get("revision") != row["revision"] for row in completed)
                              or [row["fold"] for row in completed] != review.get("folds")):
                from stockagent.live.training_history import first_year_review

                review = first_year_review([
                    {"fold": row["fold"], **training_monitor._read_json(detail.record_file(root, run, row["fold"]),
                                                                      limit=detail.MAX_RECORD_BYTES)}
                    for row in completed])
            runs[run] = {**entry, "folds": rows, "year_review": review if completed else None}
        for run in previous_runs.keys() - updates.keys():
            entry = previous_runs[run]
            if entry.get("recovery_state") == "complete":
                retain_completed(run, entry, entry.get("location"))
        observed, state = stamp, "ok"
    atomic_write_json(root / "index.json", {"contract": detail.CONTRACT, "source_state": state,
                                           "observed_at": observed, "checked_at": stamp, "runs": runs}, compact=True)


def observer_ssh_options(target, port, identity):
    if (not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*@[A-Za-z0-9.-]+", target)
            or not 1 <= port <= 65535 or not identity.is_absolute()):
        raise ValueError("use an enrolled SSH user/host, port and absolute identity path")
    profile = os.environ.get("STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG")
    profile_target = os.environ.get("STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG_TARGET")
    if profile_target and target != profile_target:
        profile = None
    guard = ""
    if profile:
        path = Path(profile)
        if (not path.is_absolute() or path.is_symlink() or not path.is_file()
                or path.stat().st_uid != os.geteuid() or path.stat().st_mode & 0o077):
            raise ValueError("training observer SSH configuration must be a private owned file")
        instance = os.environ.get("STOCKAGENT_TRAINING_OBSERVER_INSTANCE_ID", "")
        if not re.fullmatch(r"[1-9][0-9]{0,11}", instance):
            raise ValueError("the training observer SSH configuration needs a Vast instance identity")
        guard = f'test "${{CONTAINER_ID:-}}" = {instance} || exit 21; '
        runtime = os.environ.get("STOCKAGENT_TRAINING_OBSERVER_FINTECH_ENV_PATH")
        if runtime:
            runtime_path = Path(runtime)
            if not runtime_path.is_absolute() or any(ord(char) < 32 for char in runtime):
                raise ValueError("the training observer runtime must be an absolute remote path")
            guard += (
                f"test -x {shlex.quote(str(runtime_path / 'bin' / 'python'))} || exit 22; "
                f"export FINTECH_ENV_PATH={shlex.quote(runtime)}; "
            )
    prefix = (None if profile else post_quantum_ssh(target, port, identity)) or [
        "ssh", "-F", profile or "/dev/null", "-p", str(port), "-i", str(identity),
        "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes", "-o", "IdentityAgent=none",
        "-o", "StrictHostKeyChecking=yes",
    ]
    return [
        *prefix, "-T", "-o", "ClearAllForwardings=yes",
        "-o", "ConnectTimeout=5", "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=1",
        "-o", "LogLevel=ERROR",
    ], guard


def enrolled_ssh(target, port, identity, command):
    options, guard = observer_ssh_options(target, port, identity)
    return [*options, target, shlex.join(["bash", "-c", guard + command[0], *command[1:]])]


def pending_session_delivery(repo, view):
    """Expose the local intent while preserving the remote queue's own count."""
    import hashlib
    study = repo / training_monitor.SESSION_OPPORTUNITY_STUDY
    op = repo / "artifacts/operations/futures-issuer-horizon-20261207"
    try:
        raw = (study / "request.json").read_bytes()
        request = json.loads(raw)
        attempt = json.loads((op / "delivery.json").read_bytes())
    except (OSError, ValueError):
        return None
    if (not isinstance(request, dict) or not isinstance(attempt, dict)
            or request.get("contract") != "stockagent_fold14_session_opportunity_v1"
            or request.get("case_order") != training_monitor.SESSION_OPPORTUNITY_ORDER
            or hashlib.sha256(raw).hexdigest() != attempt.get("request")
            or any(row.get("study") == "session_opportunity" for row in (view or {}).get("queue", []))):
        return None
    state = attempt.get("state")
    if state not in {"pending_remote_connection", "pending_remote_activation", "pending_remote_readback",
                      "remote_queue_verified"}:
        return None
    return {"state": state, "positions": [118, 119], "checked_at": attempt.get("time")}


def refresh(target, port, identity, output):
    ssh = enrolled_ssh(target, port, identity, (REMOTE_COMMAND,))
    previous = training_monitor.read_training_monitor_snapshot(output)
    detail_root = detail.detail_root(output)
    previous_detail = detail.read_index(detail_root)
    experiments = None
    known_receipts = {}
    receipt_updates = {}
    if os.environ.get("STOCKAGENT_TRAINING_MIRROR_RESULTS") == "1":
        known_receipts = receipt_mirror.local_enrollments(ROOT, (
            training_monitor.BUDGET_STUDY, training_monitor.TRANSFER_STUDY, training_monitor.OPEN_CLOSE_STUDY,
            training_monitor.HIERARCHY_STUDY, training_monitor.HIERARCHY_GAIN_STUDY, training_monitor.ISSUER_PATH_STUDY,
            training_monitor.ISSUER_BLEND_STUDY, training_monitor.SESSION_OPPORTUNITY_STUDY, training_monitor.ONE_LOT_STUDY,
            training_monitor.MARGIN_PRICE_STUDY))
    try:
        result = subprocess.run(ssh, input=_remote_program(_known_records(detail_root, previous_detail),
                                                           _known_days(detail_root, previous_detail), known_receipts),
                                capture_output=True, timeout=REMOTE_POLL_TIMEOUT_SECONDS, check=True)
        if len(result.stdout) > MAX_WIRE_BYTES:
            raise ValueError("oversized training metadata")
        with gzip.GzipFile(fileobj=io.BytesIO(result.stdout)) as payload:
            content = payload.read(MAX_DECODED_BYTES + 1)
        if len(content) > MAX_DECODED_BYTES:
            raise ValueError("oversized decoded training metadata")
        data = json.loads(content)
        receipt_updates = data.get("study_receipts", {})
        view = training_monitor.project_snapshot(data["status"])
        instance=os.environ.get("STOCKAGENT_TRAINING_OBSERVER_INSTANCE_ID","")
        if (os.environ.get("STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG")
                and os.environ.get("STOCKAGENT_TRAINING_OBSERVER_SSH_CONFIG_TARGET")==target
                and re.fullmatch(r"[1-9][0-9]{0,11}",instance)):
            view["remote_node"]=f"vast-{instance}"
        experiments = data.get("experiments")
    except (OSError, EOFError, subprocess.SubprocessError, ValueError, RecursionError, KeyError):
        view = previous["view"]
        observed, state = previous["observed_at"], "unavailable"
    else:
        observed, state = datetime.now(UTC).isoformat(), "ok"
    stamp = datetime.now(UTC).isoformat()
    pending = pending_session_delivery(ROOT, view)
    if pending:
        view = {**(view or {}), "session_delivery": pending}
    elif view:
        view.pop("session_delivery", None)
    atomic_write_json(output, {
        "contract": training_monitor.SNAPSHOT_CONTRACT,
        "source_state": state, "observed_at": observed,
        "checked_at": stamp, "view": view,
    }, compact=True)
    _publish_experiments(detail_root, previous_detail, experiments, stamp)
    if receipt_updates:
        delivered = receipt_mirror.apply_receipts(ROOT, known_receipts, receipt_updates)
        atomic_write_json(output.parent / "study-results.json", {"checked_at": stamp, "studies": delivered})
    return state


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--identity", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=training_monitor.SNAPSHOT_PATH)
    args = parser.parse_args()
    print(refresh(args.target, args.port, args.identity, args.output))


if __name__ == "__main__":
    main()
