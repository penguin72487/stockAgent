#!/usr/bin/env python3
"""Read-only production-shaped TW recent query; supports a masked child mount."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
from unittest.mock import patch

from stockagent.live import tw_day_trade_dashboard as dashboard
from stockagent.live.paper_journal import head_for_source_generation

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT/"service_data/live/tw_day_trade_simulation"
LIVE_CACHE = Path("/var/cache/stockagent-public-dashboards")


def mount_type(path):
    # findmnt can list both an underlying mount and the top overlay.
    return subprocess.run(["stat", "-f", "-c", "%T", path], capture_output=True,
                          text=True, check=True, timeout=10).stdout.strip()


def read_day(day, expect_masked, legacy_tail=False):
    d, e = mount_type("/srv/stockagent-packed"), mount_type("/srv/stockagent-workspace")
    if expect_masked and d != "tmpfs":
        raise ValueError("private audit did not isolate D")
    source = STATE/"signals.jsonl"
    generation = dashboard.metadata_signature(source.stat())
    state_before = dashboard.metadata_signature((STATE/"state.json").stat())
    head = head_for_source_generation(source, generation)
    live = os.environ.get("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR")
    os.environ["STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR"] = str(LIVE_CACHE)
    found = [(source, False), (STATE/"fills.jsonl", True), (STATE/"orders.jsonl", True)]
    index_files = [p for path, fallback in found if
                   (p := dashboard._persistent_ledger_index_path(path, recorded_at_fallback=fallback)) and p.is_file()]
    if not any(p == dashboard._persistent_ledger_index_path(source, recorded_at_fallback=False) for p in index_files):
        raise ValueError("no persisted C signal index; do not initiate an unbounded full-history scan")
    try:
        with tempfile.TemporaryDirectory(prefix="stockagent-hot-read-", dir="/var/tmp") as scratch:
            for path in index_files:
                shutil.copy2(path, Path(scratch)/path.name)
            os.environ["STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR"] = scratch
            timings = {}
            latest = dashboard._latest_committed_signal_rows
            clock = dashboard._available_session_dates

            def measured_latest(*args, **kwargs):
                mark = time.perf_counter()
                kwargs.setdefault("_hot_first", not legacy_tail)
                try:
                    return latest(*args, **kwargs)
                finally:
                    timings["latest_rows_ms"] = round((time.perf_counter()-mark)*1000, 3)

            def measured_dates(*args, **kwargs):
                mark = time.perf_counter()
                try:
                    return clock(*args, **kwargs)
                finally:
                    timings["catalog_dates_ms"] = round((time.perf_counter()-mark)*1000, 3)

            with (patch.object(dashboard, "_latest_committed_signal_rows", measured_latest),
                  patch.object(dashboard, "_available_session_dates", measured_dates)):
                started = time.perf_counter()
                payload = dashboard.build_dashboard_signal_page(state_dir=STATE, session_date=day, limit=100,
                               revision_scope="latest", hide_zero_targets=True, timing_ms=timings)
                elapsed = time.perf_counter()-started
    finally:
        if live is None:
            os.environ.pop("STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR", None)
        else:
            os.environ["STOCKAGENT_DASHBOARD_INDEX_CACHE_DIR"] = live
    if (head_for_source_generation(source, generation) != head
            or dashboard.metadata_signature((STATE/"state.json").stat()) != state_before):
        raise OSError("live book changed during read; no parity claim")
    rows = payload.get("rows")
    if not isinstance(rows, list) or not rows:
        raise ValueError("recent signal response has no comparable rows")
    encoded = json.dumps(rows, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    dates = payload["available_session_dates"]
    return {"state": "compared", "session_date": day, "head": head, "state_generation": state_before,
            "rows": len(rows), "rows_sha256": hashlib.sha256(encoded).hexdigest(),
            "total": payload["total"], "available_session_count": len(dates),
            "available_session_sha256": hashlib.sha256(json.dumps(dates).encode()).hexdigest(),
            "D_filesystem": d, "E_filesystem": e, "legacy_tail": legacy_tail,
            "elapsed_ms": round(elapsed*1000, 3), "stages_ms": timings}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", required=True)
    parser.add_argument("--expect-d-masked", action="store_true")
    parser.add_argument("--legacy-tail", action="store_true")
    args = parser.parse_args()
    print(json.dumps(read_day(args.day, args.expect_d_masked, args.legacy_tail), ensure_ascii=False), flush=True)
