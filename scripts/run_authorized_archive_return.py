#!/usr/bin/env python3
"""Dispatch the existing E-to-D placement owner during an explicitly authorized Taipei day."""

from __future__ import annotations

import json
import os
from datetime import datetime
from pathlib import Path
import stat
import sys
import time
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from stockagent.data_sync import (
    packed_archive_headroom as returns,
    packed_object_placement as placement,
)
from stockagent.data_sync.desync_snapshots import SnapshotError
from stockagent.data_sync.packed_snapshots import PackedPublicationBusy

AUTHORIZATION = Path("/run/stockagent/packed-archive-return-today.json")
CONTRACT = "stockagent.packed_archive_return.taipei_day.v1"
TAIPEI = ZoneInfo("Asia/Taipei")
ORDINARY = {
    "condition": [
        "scripts/check_outside_tw_opening_resource_window.py",
        "--minimum-runway-minutes",
        "20",
        "--protected-until",
        "13:30",
        "--official-calendar-root",
        "data_tw_public",
    ],
    "run": [
        "scripts/run_bounded_storage_maintenance.py",
        "scripts/run_packed_object_placement.py",
        "--apply",
    ],
}


def active(path=AUTHORIZATION, *, now=None):
    now = datetime.now(TAIPEI) if now is None else now.astimezone(TAIPEI)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as handle:
            s = os.fstat(fd)
            if (
                not stat.S_ISREG(s.st_mode)
                or s.st_uid != 0
                or stat.S_IMODE(s.st_mode) != 0o600
                or s.st_nlink != 1
                or not 0 < s.st_size <= 2048
            ):
                return False
            value = json.loads(handle.read(2049))
        return (
            value.get("contract") == CONTRACT
            and value.get("scope") == "registered_E_to_D_only"
            and value.get("taipei_date") == now.date().isoformat()
            and value.get("boot_id")
            == Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        )
    except (OSError, ValueError, TypeError, AttributeError):
        return False


def main(mode):
    if mode not in ORDINARY:
        raise SystemExit("select condition or run")
    if not active():
        os.execv(sys.executable, [sys.executable, *ORDINARY[mode]])
    if mode == "condition":
        print(
            json.dumps(
                {
                    "contract": CONTRACT,
                    "allowed": True,
                    "scope": "registered_E_to_D_only",
                    "taipei_date": datetime.now(TAIPEI).date().isoformat(),
                }
            )
        )
        return
    policy = placement.load_policy()
    if not policy or not returns.single_cold_volume(policy):
        raise SnapshotError("single D destination is not enrolled")

    next_check = 0.0
    day = datetime.now(TAIPEI).date()

    def guard():
        nonlocal next_check
        tick = time.monotonic()
        if tick >= next_check:
            if datetime.now(TAIPEI).date() != day or not active():
                raise SnapshotError(
                    "dated return window ended; original owner retains its journal"
                )
            next_check = tick + 1

    # The same placement queue lock, resolver, independent D checksum, journal and reserve
    # apply to each bounded wave. This path only returns previously enrolled E objects.
    try:
        result = returns.run_if_needed(apply=True, guard=guard, max_objects=64)
    except PackedPublicationBusy:
        print(
            json.dumps({"state": "waiting", "reason": "original_placement_owner_busy"})
        )
        return 75
    if result is not None:
        print(
            json.dumps(
                {
                    k: result.get(k)
                    for k in (
                        "state",
                        "completed_objects",
                        "remaining_archive_objects",
                        "remaining_archive_bytes",
                        "reclaimed_E_allocated_bytes",
                        "reason",
                    )
                }
            )
        )


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1] if len(sys.argv) == 2 else None))
