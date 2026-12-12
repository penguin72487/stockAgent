#!/usr/bin/env python3
"""Publish a current training inventory from this node and enrolled SSH nodes."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
import gzip
import io
import json
from pathlib import Path
import re
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from downloader.artifact_io import atomic_write_json
from scripts.refresh_training_monitor import enrolled_ssh
from stockagent.live import training_live, training_monitor


MAX_SNAPSHOT_BYTES = 1024**2
MAX_WIRE_BYTES = 16 * 1024**2
REMOTE_ATTEMPT_SECONDS = 12
REMOTE_BUDGET_SECONDS = 18
CURVE_NAME = re.compile(r"[A-Za-z0-9_-]{1,40}\.[0-9a-f]{24}\.[0-9a-f]{64}\.json")
REMOTE_COMMAND = (
    'cd -- "$1" && export CUDA_VISIBLE_DEVICES="" OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 && '
    'source scripts/runtime_env.sh && exec_fintech_python -B -P -'
)


def _remote_program(known_curves):
    # The observer owns the projection version. An enrolled no-write node can
    # still be running pinned trainers from an earlier immutable source release.
    modules = [(module.__name__, Path(module.__file__).read_text(encoding="utf-8"))
               for module in (training_monitor, training_live)]
    return f"""import gzip, json, sys, types
from pathlib import Path
sys.path.insert(0, str(Path.cwd()))
for name, source in {modules!r}:
    module = types.ModuleType(name)
    sys.modules[name] = module
    exec(compile(source, name, 'exec'), module.__dict__)
jobs = sys.modules[{training_live.__name__!r}].collect_live_trainers(Path.cwd(), known_curves={known_curves!r})
payload = json.dumps(jobs, separators=(',', ':'), allow_nan=False).encode()
sys.stdout.buffer.write(gzip.compress(payload, compresslevel=3))
""".encode()


def _collect_remote(ssh, program):
    deadline = time.monotonic() + REMOTE_BUDGET_SECONDS
    def capture(seconds):
        return subprocess.run(ssh, input=program, capture_output=True, timeout=seconds, check=True)
    try:
        result = capture(REMOTE_ATTEMPT_SECONDS)
    except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as error:
        if isinstance(error,subprocess.CalledProcessError):
            stderr=(error.stderr or b"").lower()
            transient=(b"connection reset",b"connection refused",b"connection closed",b"connection timed out",
                       b"broken pipe",b"mux_client_request_session: read from master failed")
            if error.returncode!=255 or not any(text in stderr for text in transient):
                raise
        remaining=deadline-time.monotonic()
        if remaining<=0:
            raise
        # This command only reads the enrolled trainer. Reuse the same instance check and overall deadline.
        result = capture(remaining)
        print(f"live training read recovered after {type(error).__name__}",file=sys.stderr)
    if len(result.stdout) > MAX_WIRE_BYTES:
        raise ValueError("oversized remote training inventory")
    with gzip.GzipFile(fileobj=io.BytesIO(result.stdout)) as stream:
        raw = stream.read(training_live.MAX_CURVE_BYTES + 1)
    if len(raw) > training_live.MAX_CURVE_BYTES:
        raise ValueError("oversized decoded live training inventory")
    jobs = json.loads(raw)
    if not isinstance(jobs, list) or any(not isinstance(job, dict) for job in jobs):
        raise ValueError("invalid remote training inventory")
    return jobs


def _known_curves(output, node):
    known = {}
    for job in node.get("jobs", []):
        revision = job.get("curve_revision")
        if revision and training_monitor._file_token(training_live.curve_file(output, node["node"], job["id"], revision)):
            known[job["id"]] = revision
    return known


def _publish_curves(output, nodes):
    current = set()
    for node in nodes:
        for job in node["jobs"]:
            update = job.pop("curve_update", None)
            revision = job.get("curve_revision")
            if not revision:
                continue
            path = training_live.curve_file(output, node["node"], job["id"], revision)
            current.add(path)
            if update is not None:
                if update["revision"] != revision:
                    raise ValueError("inconsistent live curve revision")
                atomic_write_json(path, update, compact=True, durable=False)
    return current


def _remember_experiments(output, nodes):
    # Keep only the latest observed curve of each fold. A job can leave /proc
    # before its completed artifacts are admitted to the history catalog.
    owners = {}
    for node in nodes:
        if node["source_state"] == "ok":
            for job in node["jobs"]:
                if job.get("experiment"):
                    owners.setdefault(job["experiment"], []).append((node, job))
    for experiment, jobs in owners.items():
        if len(jobs) != 1:
            continue
        node, job = jobs[0]
        alias = training_live.observed_job_file(output, node["node"], job["id"])
        if training_monitor._read_json(alias).get("experiment") != experiment:
            atomic_write_json(alias, {"experiment": experiment}, compact=True, durable=False)
        source = training_live.observed_experiment_file(output, experiment)
        previous = training_monitor._read_json(source, limit=1024**2)
        observed = {"node": node["node"], "observed_at": node["observed_at"], "job": job}
        folds = previous.get("folds", {})
        fold = job["fold"]["id"]
        if type(fold) is int and 0 <= fold <= 999:
            revision = job.get("curve_revision")
            path = training_live.observed_fold_file(output, experiment, fold)
            last = folds.get(str(fold), {})
            if revision and (last.get("job", {}).get("curve_revision") != revision or not path.is_file()):
                curve = training_monitor._read_json(training_live.curve_file(output, node["node"], job["id"], revision),
                                                    limit=training_live.MAX_CURVE_BYTES)
                if curve.get("revision") == revision:
                    atomic_write_json(path, curve, compact=True, durable=False)
            if revision or str(fold) not in folds:
                folds[str(fold)] = observed
        atomic_write_json(source, {"experiment": experiment, "last": observed, "folds": folds}, compact=True, durable=False)


def _retire_live_projections(output, current):
    cutoff = time.time() - 120
    for path in output.with_suffix(".curves").glob("*.json"):
        if path not in current and CURVE_NAME.fullmatch(path.name) and path.lstat().st_mtime < cutoff:
            path.unlink()


def refresh(output, local, remotes):
    old = training_monitor._read_json(output, limit=MAX_SNAPSHOT_BYTES)
    old_nodes = old.get("nodes", []) if old.get("contract") == training_live.CONTRACT else []
    previous = {row["node"]: row for row in old_nodes}
    commands = [enrolled_ssh(target, port, identity, (REMOTE_COMMAND, "training-observer", str(repo)))
                for _, target, port, identity, repo in remotes]
    with ThreadPoolExecutor(max_workers=min(8, 1 + len(commands))) as executor:
        futures = {local: executor.submit(training_live.collect_live_trainers, ROOT,
                                          known_curves=_known_curves(output, previous.get(local, {})))}
        futures.update({remote[0]: executor.submit(_collect_remote, command,
                                                  _remote_program(_known_curves(output, previous.get(remote[0], {}))))
                        for remote, command in zip(remotes, commands, strict=True)})
        nodes = []
        for node, future in futures.items():
            try:
                jobs = future.result()
            except (OSError, EOFError, subprocess.SubprocessError, ValueError, KeyError, StopIteration, ImportError) as error:
                print(f"{node}: {type(error).__name__}", file=sys.stderr)
                prior = previous.get(node, {})
                nodes.append({"node": node, "source_state": "unavailable", "jobs": prior.get("jobs", []),
                              "observed_at": prior.get("observed_at"), "checked_at": datetime.now(UTC).isoformat()})
            else:
                stamp = datetime.now(UTC).isoformat()
                nodes.append({"node": node, "source_state": "ok", "jobs": jobs, "observed_at": stamp, "checked_at": stamp})
    value = {"contract": training_live.CONTRACT, "nodes": nodes}
    curves = _publish_curves(output, nodes)
    if len(json.dumps(value, separators=(",", ":"), allow_nan=False).encode()) > MAX_SNAPSHOT_BYTES:
        raise ValueError("oversized combined training inventory")
    _remember_experiments(output, nodes)
    atomic_write_json(output, value, compact=True, durable=False)
    _retire_live_projections(output, curves)
    return nodes


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local", required=True, help="Name of this node in the training inventory")
    parser.add_argument("--remote", action="append", nargs=5, default=[],
                        metavar=("NODE", "SSH_USER_HOST", "PORT", "IDENTITY", "REPO"))
    parser.add_argument("--output", type=Path, default=training_live.SNAPSHOT_PATH)
    args = parser.parse_args()
    nodes = [args.local, *(item[0] for item in args.remote)]
    if len(set(nodes)) != len(nodes) or not all(training_live.NODE_ID.fullmatch(node) for node in nodes):
        parser.error("use unique enrolled node names")
    remotes = []
    for name, target, port, identity, repo_text in args.remote:
        repo = Path(repo_text)
        if not repo.is_absolute():
            parser.error("remote StockAgent repository must be absolute")
        remotes.append((name, target, int(port), Path(identity), repo))
    rows = refresh(args.output, args.local, remotes)
    print("; ".join(f"{row['node']} {row['source_state']} {len(row['jobs'])}" for row in rows))


if __name__ == "__main__":
    main()
