"""Private empty-ledger probe served by an independently frozen native engine.

No broker login, live state, orders or credentials. A localhost Unix socket
connects the model probe to the separately mounted engine release. Only the
named benchmark helpers are compiled, not the Gateway/model import graph.
"""
from __future__ import annotations

import argparse
import ast
from dataclasses import asdict
from datetime import datetime, timedelta
import hashlib
import json
import os
from pathlib import Path
import socket
import re
import subprocess
from types import SimpleNamespace
import time
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]


def align_temporary_probe_priority(role):
    """Match native relative priorities on THIS transient probe, without quotas."""
    unit = re.search(r"/(stockagent-code-probe-[0-9a-f]{32}\.service)(?:/|$)",
                     Path('/proc/self/cgroup').read_text())
    native = {"model": "stockagent-discord-bot.service", "engine": "stockagent-tw-day-trade-simulation.service"}.get(role)
    if unit is None or native is None:
        raise RuntimeError("relative-priority alignment requires an exact private probe owner")
    def properties(name):
        value = subprocess.check_output(['systemctl','show',name,'-p','MainPID','-p','CPUWeight',
            '-p','IOWeight','-p','Nice','-p','CPUQuotaPerSecUSec','-p','MemoryMax'],text=True)
        return dict(line.split('=',1) for line in value.splitlines() if '=' in line)
    before, target = properties(unit[1]), properties(native)
    if (int(before['MainPID']) != os.getpid() or int(target['MainPID']) <= 0
            or any(value != 'infinity' for value in (before['CPUQuotaPerSecUSec'], target['CPUQuotaPerSecUSec']))
            or before['MemoryMax'] != 'infinity' or target['MemoryMax'] != 'infinity'):
        raise RuntimeError("temporary/native priority owner or unbounded resource profile changed")
    subprocess.run(['systemctl','set-property','--runtime',unit[1],
        'CPUWeight='+target['CPUWeight'],'IOWeight='+target['IOWeight']],check=True)
    for thread in Path('/proc/self/task').iterdir():
        try:
            os.setpriority(os.PRIO_PROCESS,int(thread.name),int(target['Nice']))
        except ProcessLookupError:
            pass
    return {'unit':unit[1],'native_unit':native,'before':before,'native':target,
        'after':properties(unit[1]),'thread_nice':int(target['Nice']),
        'ceilings_added':False,'scope':'only_this_temporary_probe_and_threads_before_timing'}


def _helpers():
    path = ROOT / "scripts/benchmark_opening_signal_pipeline.py"
    raw = path.read_bytes()
    names = {"_new_isolated_entry_engine", "_isolated_paper_entry_probe",
             "_paper_ledger_financial_oracle"}
    functions = [node for node in ast.parse(raw).body
                 if isinstance(node, ast.FunctionDef) and node.name in names]
    if len(functions) != len(names) or {node.name for node in functions} != names or any(node.decorator_list for node in functions):
        raise ValueError("native probe helper closure missing or ambiguous")
    namespace = dict(globals())
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(path), "exec"), namespace)
    return namespace, hashlib.sha256(raw).hexdigest()


def _mode_spec(value):
    from stockagent.live.tw_day_trade_simulation import ModeSpec
    from stockagent.backtest.tw_execution import TaiwanFeeSchedule

    value = dict(value)
    for name in ("parquet_root", "live_output_dir", "margin_corporate_action_reference_path"):
        if value.get(name) is not None:
            value[name] = Path(value[name])
    value["fee_schedule"] = TaiwanFeeSchedule(**value["fee_schedule"])
    return ModeSpec(**value)


def _private_profile_path(value, private_root: Path) -> Path | None:
    """Never let a diagnostic profile overwrite or escape an isolated book."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("entry profile path must be a string")
    path = Path(value).absolute()
    if (path.resolve(strict=False) != path or not path.is_relative_to(private_root)
            or path.suffix != ".pstats"
            or path.exists()):
        raise ValueError("entry profile must be a new private pstats file")
    return path


def serve(socket_path: Path, private_root: Path):
    from stockagent.live.service_code_release import verify_mounted_source

    release = Path(os.environ["STOCKAGENT_SERVICE_CODE_RELEASE"])
    proof = verify_mounted_source(release, ROOT, os.getpid())
    priority = align_temporary_probe_priority('engine')
    helpers, helper_sha = _helpers()
    engine = None
    source_rows = None
    private_root = private_root.resolve(strict=True)
    if not private_root.is_relative_to(ROOT / "artifacts/operations"):
        raise ValueError("paper probe root must be an explicit private operations directory")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
        server.bind(str(socket_path))
        os.chmod(socket_path, 0o600)
        server.listen(1)
        while True:
            client, _ = server.accept()
            with client, client.makefile("rwb") as stream:
                request = json.loads(stream.readline(64 * 1024**2))
                command = request.get("command")
                try:
                    if command == "identity":
                        result = {"pid": os.getpid(), "release": str(release),
                            "relative_resource_profile": priority,
                            "mounted_source": proof, "benchmark_helper_sha256": helper_sha,
                            "scope": "independent_native_engine_private_empty_ledger"}
                    elif command == "prepare":
                        destination = Path(request["path"]).absolute()
                        if not destination.is_relative_to(private_root) or destination == private_root:
                            raise ValueError("private ledger destination escaped the explicit probe root")
                        engine = helpers["_new_isolated_entry_engine"](destination,
                            created_at=datetime.fromisoformat(request["created_at"]))
                        source_rows = request["source_rows"]
                        # Warm the canonical rule reader, not an alternative
                        # unfenced eligibility cache. Register still invokes
                        # that reader again and validates its current source.
                        from stockagent.live.tw_day_trade_simulation import (
                            load_live_eligibility, resolve_day_trade_rule_data_dir)
                        preparation = []
                        for mode in request.get("prewarm_modes", ()):
                            spec = _mode_spec(mode["spec"])
                            started = time.perf_counter()
                            rule_root = resolve_day_trade_rule_data_dir(None,
                                parquet_root=spec.parquet_root, repo_root=ROOT)
                            load_live_eligibility(rule_data_dir=rule_root, parquet_root=spec.parquet_root,
                                symbols=mode["symbols"], trading_date=datetime.fromisoformat(request["session_date"]).date(),
                                require_latest=False)
                            preparation.append({"market": spec.market,
                                "canonical_rule_preparation_ms": (time.perf_counter() - started) * 1000})
                        result = {"ready": True, "state": str(engine.state_path),
                                  "canonical_rule_preparation_outside_timing": preparation}
                    elif command == "register":
                        if engine is None:
                            raise RuntimeError("private ledger was not prepared")
                        profile_path = _private_profile_path(request.get("profile_path"), private_root)
                        result = helpers["_isolated_paper_entry_probe"](engine,
                            _mode_spec(request["spec"]), SimpleNamespace(summary=request["summary"],
                            weights_rows=request["weights_rows"]),
                            datetime.fromisoformat(request["observed"]), source_rows,
                            profile_path=profile_path, verify_after=False)
                        result["native_worker_completed_monotonic"] = time.perf_counter()
                    elif command == "oracle":
                        if engine is None:
                            raise RuntimeError("private ledger was not prepared")
                        started = time.perf_counter()
                        result = {"financial_oracle": helpers["_paper_ledger_financial_oracle"](engine),
                            "oracle_ms_outside_timed_batch": (time.perf_counter() - started) * 1000}
                    elif command == "shutdown":
                        result = {"closed": True}
                    else:
                        raise ValueError("unknown native paper probe command")
                    response = {"ok": True, "result": result}
                except Exception as exc:
                    response = {"ok": False, "error_type": type(exc).__name__, "error": str(exc)}
                stream.write(json.dumps(response, ensure_ascii=False, default=str).encode() + b"\n")
                stream.flush()
                if command == "shutdown":
                    return


def request(socket_path, payload):
    """One serialized worker request; no pickle or executable request payloads."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(180)
        client.connect(str(socket_path))
        with client.makefile("rwb") as stream:
            stream.write(json.dumps(payload, ensure_ascii=False, default=str).encode() + b"\n")
            stream.flush()
            response = json.loads(stream.readline(64 * 1024**2))
    if not response["ok"]:
        raise RuntimeError(f"native paper probe: {response['error_type']}: {response['error']}")
    return response["result"]


def register(socket_path, *, started, spec, summary, weights_rows, observed, profile_path=None):
    result = request(socket_path, {"command": "register", "spec": asdict(spec),
        "summary": summary, "weights_rows": weights_rows, "observed": observed.isoformat(),
        "profile_path": str(profile_path) if profile_path is not None else None})
    # Same Linux monotonic epoch across the two native namespaces. Keep IPC
    # delivery separate from actual native durable completion.
    completed = result.pop("native_worker_completed_monotonic")
    return result, (completed - started) * 1000, (time.perf_counter() - started) * 1000


if __name__ == "__main__":
    import sys
    sys.path.insert(0, str(ROOT))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True, type=Path)
    parser.add_argument("--private-root", required=True, type=Path)
    args = parser.parse_args()
    serve(args.socket, args.private_root)
