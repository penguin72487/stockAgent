#!/usr/bin/env python3
"""Run the canonical inference entrypoint from a verified service release.

Only the code bytes are frozen.  The canonical repository path remains
``__file__`` so existing config, data, output and source-lease resolution is
unchanged.  This launcher is intentionally limited to single-process inference;
training or a self-relaunch would otherwise reopen the mutable root train.py.
"""
from __future__ import annotations

import argparse
import errno
import hashlib
import json
import os
from pathlib import Path
import sys
import subprocess
from types import ModuleType

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stockagent.live.service_code_release import (
    FORMAL_HISTORY_ENTRYPOINT,
    _read_source_bytes,
    verify_frozen_source,
)


def _validate_inference_arguments(arguments: list[str]) -> None:
    for option, expected in (("--mode", "infer"), ("--multi-gpu-strategy", "none")):
        if (arguments.count(option) != 1 or any(arg.startswith(option + "=") for arg in arguments)
                or arguments.index(option) + 1 >= len(arguments)
                or arguments[arguments.index(option) + 1] != expected):
            raise ValueError(f"frozen formal history requires exactly {option} {expected}")
    if os.environ.get("WORLD_SIZE", "1") != "1":
        raise ValueError("frozen formal history requires a single-process owner")


def _verified_entrypoint(receipt: Path, root: Path) -> tuple[bytes, str]:
    proof = verify_frozen_source(receipt, root)
    actual_receipt = Path(proof["receipt"])
    manifest = json.loads(actual_receipt.read_bytes())
    expected = manifest["code"]["files"].get(FORMAL_HISTORY_ENTRYPOINT)
    if not isinstance(expected, str):
        raise ValueError("service release lacks a frozen train.py; build and verify a compatible release")
    source = Path(proof["source_root"]) / FORMAL_HISTORY_ENTRYPOINT
    body, _ = _read_source_bytes(source)
    if hashlib.sha256(body).hexdigest() != expected:
        raise ValueError("frozen formal-history entrypoint differs from its verified release")
    return body, expected


def _enrolled_minute_cache(arguments: list[str]) -> Path | None:
    """Select only the known archived workset used by yearly TW inference."""
    if "--inference-year" not in arguments or arguments.count("--config") != 1:
        return None
    config_index = arguments.index("--config") + 1
    if config_index >= len(arguments) or arguments[config_index].startswith("--"):
        return None  # The trainer owns ordinary argument validation.
    from stockagent.config import load_config
    from stockagent.data_sync.working_set_policy import SCOPES

    config = load_config(arguments[config_index])
    if config.trading.execution_mode != "tw_day_trade":
        return None
    value = config.data.day_trade_minute_execution_cache_dir
    if not value:
        return None
    path = Path(value).absolute()
    # Resolve the parent alias, not the managed leaf: that could block on a
    # volume download/full readback before this process can report waiting.
    canonical = path.parent.resolve() / path.name
    return canonical if canonical == SCOPES["offline-workset-minute-parity"] else None


_CACHE_MOUNT_ERRNOS = frozenset({errno.ENODEV, errno.ENXIO, errno.ESTALE})


def _mounted_minute_cache(path: Path) -> bool:
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        fields = line.split()
        if fields[4] == str(path) and "rw" in fields[5].split(",") and fields[fields.index("-") + 1] != "autofs":
            return True
    return False


def _cache_is_offline(error: OSError, path: Path) -> bool:
    if error.errno not in _CACHE_MOUNT_ERRNOS or not isinstance(error.filename, str):
        return False
    filename = Path(error.filename).absolute()
    cache_alias = ROOT / "artifacts/cache" / path.name
    return filename.is_relative_to(path) or filename.is_relative_to(cache_alias)


def _wait_for_minute_cache(path: Path, *, os_errno: int | None = None) -> None:
    """Wake the *existing* mount owner without waiting or writing fallback files."""
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred

    requested = False
    try:
        unit = subprocess.run(["systemd-escape", "--path", "--suffix=mount", str(path)],
                              capture_output=True, text=True, check=True, timeout=2).stdout.strip()
        if unit and unit.endswith(".mount"):
            requested = subprocess.run(["systemctl", "--no-block", "start", unit],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                check=False, timeout=2).returncode == 0
    except (OSError, subprocess.SubprocessError):
        pass  # Accepted enqueue isn't readiness; the canonical retry owns it.
    raise CapacityDeferred("formal_minute_cache_unavailable", cache_mount=str(path),
                           os_errno=os_errno, mount_start_requested=requested)


def _run_trainer(body: bytes, canonical: str, namespace: dict, arguments: list[str]) -> None:
    from stockagent.data_sync.completed_forward_capacity import CapacityDeferred
    from stockagent.live.tw_public_source_guard import report_maintenance_pending_to_parent

    path = _enrolled_minute_cache(arguments)
    try:
        if path is not None and not _mounted_minute_cache(path):
            _wait_for_minute_cache(path)
        try:
            exec(compile(body, canonical, "exec"), namespace)
        except OSError as error:
            if path is not None and _cache_is_offline(error, path):
                _wait_for_minute_cache(path, os_errno=error.errno)
            raise
    except CapacityDeferred as error:
        if error.details.get("reason") == "formal_minute_cache_unavailable":
            report_maintenance_pending_to_parent(error)
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release", required=True, type=Path)
    parser.add_argument("train_arguments", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    arguments = args.train_arguments
    if arguments[:1] == ["--"]:
        arguments = arguments[1:]
    _validate_inference_arguments(arguments)
    body, digest = _verified_entrypoint(args.release, ROOT)
    canonical = str(ROOT / FORMAL_HISTORY_ENTRYPOINT)
    print(f"[formal-history] verified frozen train.py sha256={digest}", flush=True)
    # Only the isolated yearly reporting pass opts in. It still persists and
    # reopens final reports, reads the real source, and uses all physical reserves.
    if "--inference-year" in arguments and "--optional-history-panel-cache" not in arguments:
        arguments = [*arguments, "--optional-history-panel-cache"]
    sys.argv = [canonical, *arguments]
    sys.path[0] = str(ROOT)
    # Libraries may resolve/pickle objects through sys.modules['__main__']; a
    # detached dict would give the right __name__ but the wrong actual module.
    previous_main = sys.modules.get("__main__")
    trainer_main = ModuleType("__main__")
    trainer_main.__file__ = canonical
    trainer_main.__package__ = None
    trainer_main.__cached__ = None
    sys.modules["__main__"] = trainer_main
    try:
        _run_trainer(body, canonical, trainer_main.__dict__, arguments)
    finally:
        if previous_main is None:
            del sys.modules["__main__"]
        else:
            sys.modules["__main__"] = previous_main


if __name__ == "__main__":
    main()
