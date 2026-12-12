#!/usr/bin/env python3
"""Verify persisted paper state can restart without editing the production ledger.

Copies only canonical restart inputs into an isolated directory, constructs the
same engine there and compares its restored inventory and consumed signals. The
retained byte hashes can later prove production ledgers kept their exact prefix.
No services, signal pointers, production state or orders are modified.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine, _atomic_json
from stockagent.live.paper_mode_snapshot import MANIFEST_KEY, expand_paper_state
from stockagent.live.paper_journal import open_paper_journal

INPUTS = ("state.json", "events.jsonl", "orders.jsonl", "fills.jsonl")


def prefix_sha256(path, size):
    """Digest the actual logical bytes, including sparse immutable prefixes."""
    from collections import deque
    from concurrent.futures import ThreadPoolExecutor
    from stockagent.live.paper_journal import snapshot_of

    if type(size) is not int or size < 0:
        raise ValueError("invalid journal prefix size")
    digest = hashlib.sha256()
    remaining = size
    with open_paper_journal(path) as handle:
        snap = snapshot_of(handle)
        if snap is not None and size > snap.size:
            raise RuntimeError(f"ledger was truncated: {path.name}")
        # Large immutable signal blocks can be independently decompressed and
        # verified. Keep SHA256 in byte order and the queue bounded. The
        # canonical reader still verifies its selected generation on close.
        if snap is not None and path.name == "signals.jsonl" and size >= 32 * 1024**2:
            indices = iter(i for i, start in enumerate(snap.starts) if start < size)
            with ThreadPoolExecutor(max_workers=4) as pool:
                queue = deque()
                for _ in range(6):
                    i = next(indices, None)
                    if i is not None:
                        queue.append(pool.submit(snap.read_chunk, i))
                while queue:
                    data = queue.popleft().result()
                    n = min(remaining, len(data))
                    digest.update(memoryview(data)[:n])
                    remaining -= n
                    i = next(indices, None)
                    if i is not None:
                        queue.append(pool.submit(snap.read_chunk, i))
            if remaining:
                raise RuntimeError(f"ledger was truncated: {path.name}")
            return digest.hexdigest()
        while remaining:
            chunk = handle.read(min(1024 * 1024, remaining))
            if not chunk:
                raise RuntimeError(f"ledger was truncated: {path.name}")
            digest.update(chunk)
            remaining -= len(chunk)
    return digest.hexdigest()


def inventory(state):
    return {market: {
        "signal_id": mode.get("signal_id"),
        "processed_signal_ids": mode.get("processed_signal_ids") or [],
        "session_sizing_nav_twd": mode.get("session_sizing_nav_twd"),
        "cumulative_realized_net_pnl_twd": mode.get("cumulative_realized_net_pnl_twd"),
        "positions": mode.get("positions") or {},
        "pending_entry_orders": mode.get("pending_entry_orders") or {},
    } for market, mode in (state.get("modes") or {}).items()}


def verify_prefix(state_dir, previous):
    results = {}
    for name, original in previous["inputs"].items():
        if name == "state.json":  # mutable checkpoint, not an append-only ledger
            continue
        path = state_dir / name
        size = original["size_bytes"]
        digest = prefix_sha256(path, size)
        if digest != original["sha256"]:
            raise RuntimeError(f"ledger prefix changed: {name}")
        results[name] = {"verified_prefix_bytes": size, "sha256": digest,
                         "current_size_bytes": path.stat().st_size}
    return results


def mode_values(state, *, isolated_restore=False):
    """Complete mode values, including reduction orders, fees and all clocks.

    Only an isolated constructor rewrites its own executed_positions_path.
    The native hold comparison has no exclusions at all.
    """
    return {market: {key: value for key, value in mode.items()
                     if not (isolated_restore and key == "executed_positions_path")}
            for market, mode in state["modes"].items()}


def committed_financial_fence(state_dir):
    """A matching restored dict is not proof that all fill rows were committed.

    Paper settlement can append orders/fills and die before state publication.
    Reject that unknown outcome; never silently ignore rows or create a close.
    The caller still owes its full byte-prefix and financial reconciliation
    proof. This is the canonical local commit boundary, not a replacement hash.
    """
    from stockagent.live.tw_day_trade_service_sync import (
        paper_journal_generations, paper_projection_generations,
    )
    from stockagent.live.paper_mode_commit import pending
    if pending(state_dir) is not None:
        raise RuntimeError("paper financial decision still awaits native recovery")
    sync = json.loads((state_dir / "service_sync.json").read_bytes())
    if (sync.get("production_order_possible") is not False
            or sync.get("ledger_integrity_ready") is not True
            or paper_journal_generations(state_dir) != sync.get("journal_generations")
            or paper_projection_generations(state_dir) != sync.get("projection_generations")):
        raise RuntimeError("unacknowledged paper journal/checkpoint outcome; explicit financial reconciliation required")
    return {"contract": "exact_committed_paper_restart_fence_v1",
            "state_revision": sync["state_revision"], "engine_run_id": sync["engine_run_id"],
            "journals": sync["journal_generations"], "projections": sync["projection_generations"]}


def audit(state_dir, output, *, require_full_modes=False, require_committed=False):
    financial_fence = committed_financial_fence(state_dir) if require_committed else None
    with tempfile.TemporaryDirectory(prefix="tw-paper-restart-") as temporary:
        isolated = Path(temporary)
        # Reject a checkpoint copied across an in-flight append/commit. Retrying
        # this read-only audit is safe; silently accepting mismatched state is not.
        # With no pending retry commit, construction reads only checkpoint and
        # commit events. Do not copy/reparse gigabytes of historical signal rows.
        paths = [state_dir / name for name in ("state.json", "events.jsonl") if (state_dir / name).is_file()]
        before = {path.name: (path.stat().st_size, path.stat().st_mtime_ns) for path in paths}
        hashes = {}
        for path in paths:
            copy = isolated / path.name
            # A restart audit exports exact accepted bytes into its private
            # standalone legacy fixture; never bypass a bad immutable head.
            with open_paper_journal(path) as incoming, copy.open("wb") as outgoing:
                shutil.copyfileobj(incoming, outgoing, 1024 * 1024)
            hashes[path.name] = {"size_bytes": copy.stat().st_size,
                                 "sha256": hashlib.sha256(copy.read_bytes()).hexdigest()}
        after = {path.name: (path.stat().st_size, path.stat().st_mtime_ns) for path in paths}
        if before != after:
            raise RuntimeError("canonical state changed during audit; retry at a stable boundary")
        disk_state = json.loads((isolated / "state.json").read_text())
        original = expand_paper_state(disk_state, state_dir)
        if MANIFEST_KEY in disk_state:
            # The retained recovery checkpoint must stand alone. Hashes above
            # still bind the exact source manifest; export complete values,
            # never a manifest with missing children in the isolated folder.
            _atomic_json(isolated / "state.json", original)
        for market, mode in (original.get("modes") or {}).items():
            if mode.get("entry_retry_pending_commit") or mode.get("ledger_state_divergence"):
                raise RuntimeError(f"{market}: pending or divergent ledger commit; reload not accepted")
        from stockagent.live.paper_signal_commit_recovery import export_abort_receipts
        export_abort_receipts(state_dir, isolated)
        engine = TwDayTradeSimulationEngine(isolated)
        if require_full_modes and mode_values(original, isolated_restore=True) != mode_values(engine.state, isolated_restore=True):
            raise RuntimeError("restart altered complete mode values, including orders, fees or clocks")
        if inventory(original) != inventory(engine.state):
            raise RuntimeError("restart altered persisted inventory, raw targets or consumed signals")
        for market, mode in (engine.state.get("modes") or {}).items():
            if mode.get("ledger_state_divergence"):
                raise RuntimeError(f"{market}: restart found ledger-state divergence")
        for name in ("orders.jsonl", "fills.jsonl"):
            path = state_dir / name
            if path.is_file():
                size = path.stat().st_size
                hashes[name] = {"size_bytes": size, "sha256": prefix_sha256(path, size)}
        # Retain the exact checkpoint for independent recovery; ledger data stays
        # append-only in production and is protected by its byte-prefix hashes.
        output.parent.mkdir(parents=True, exist_ok=True)
        if require_committed and committed_financial_fence(state_dir) != financial_fence:
            raise RuntimeError("paper commit changed during independent restore audit")
        shutil.copyfile(isolated / "state.json", output.with_suffix(".state.json"))
        receipt = {"schema_version": 1, "status": "accepted", "simulation_only": True,
                   "production_order_possible": False, "production_state_modified": False,
                   "observed_at": datetime.now(ZoneInfo("Asia/Taipei")).isoformat(),
                   "state_dir": str(state_dir), "inputs": hashes,
                   "inventory_restored_exactly": True,
                   "complete_mode_values_verified": require_full_modes,
                   "committed_financial_boundary_verified": require_committed,
                   "state_export": {"representation": "standalone_complete_inline_json",
                       "source_partitioned": MANIFEST_KEY in disk_state,
                       "sha256": hashlib.sha256(output.with_suffix(".state.json").read_bytes()).hexdigest()},
                   "open_position_count": sum(bool(p.get("signed_shares"))
                       for mode in original.get("modes", {}).values()
                       for p in (mode.get("positions") or {}).values()),
                   "markets": {market: {"signal_id": mode.get("signal_id"),
                       "open_position_count": sum(bool(p.get("signed_shares"))
                           for p in (mode.get("positions") or {}).values())}
                       for market, mode in original.get("modes", {}).items()}}
        _atomic_json(output, receipt)
        return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, default=ROOT / "artifacts/live/tw_day_trade_simulation")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--verify-prefix", type=Path)
    parser.add_argument("--full-mode-values", action="store_true")
    parser.add_argument("--require-committed", action="store_true")
    args = parser.parse_args()
    if args.verify_prefix:
        previous = json.loads(args.verify_prefix.read_text())
        receipt = {"status": "accepted", "production_state_modified": False,
                   "observed_at": datetime.now(ZoneInfo("Asia/Taipei")).isoformat(),
                   "ledger_prefixes": verify_prefix(args.state_dir, previous)}
        _atomic_json(args.output, receipt)
    else:
        receipt = audit(args.state_dir, args.output, require_full_modes=args.full_mode_values,
                        require_committed=args.require_committed)
    print(json.dumps(receipt, ensure_ascii=False), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
