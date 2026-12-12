"""Resume closed TW signal read models with the public role's accepted implementation."""
from __future__ import annotations

from datetime import date, datetime, time, timedelta
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from downloader.artifact_io import atomic_write_json
from stockagent.live.service_code_release import configured_release, run_in_namespace

TAIPEI = ZoneInfo("Asia/Taipei")


def scope(now: datetime):
    local = now.astimezone(TAIPEI)
    # A persistent timer can catch up on late boot. Leave a full 90-minute
    # retry window before any market preparation; do not compete at opening.
    if time(4, 30) <= local.time() < time(14, 31):
        return None
    first = date(local.year, 1, 1)
    last = local.date() - timedelta(days=1)
    return (first, last) if last >= first else None


def main() -> int:
    now = datetime.now(TAIPEI)
    dates = scope(now)
    if dates is None:
        return 0
    status = ROOT / "artifacts/operations/tw_closed_signal_shards"
    status.mkdir(mode=0o700, parents=True, exist_ok=True)
    cache = Path("/var/cache/stockagent-public-dashboards")
    if not cache.is_dir() or cache.is_symlink():
        raise ValueError("verified public cache directory unavailable")
    with (status / "owner.lock").open("a+") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 75
        release = configured_release(ROOT, role="public")
        if release is None:
            raise ValueError("no admitted public reader for signal shard maintenance")
        receipt = status / (now.strftime("%Y%m%d-%H%M%S%f") + ".json")
        command = ["-B", "scripts/benchmark_tw_day_trade_signal_page.py",
                   "--state-dir", str(ROOT/"artifacts/live/tw_day_trade_simulation"), "--cache-dir", str(cache),
                   "--start-date", str(dates[0]), "--end-date", str(dates[1]), "--closed-shard-receipt", str(receipt)]
        initial = {"status":"verifying", "release":str(release), "receipt":str(receipt),
                   "started_at":now.isoformat(), "range":[str(day) for day in dates], "ledger_writes":0}
        atomic_write_json(status/"latest.json", initial, durable=True)
        try:
            result = run_in_namespace(release, ROOT, command, timeout=5200, mount_role="public")
            proof = json.loads(receipt.read_bytes()) if receipt.is_file() else {}
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
            atomic_write_json(status/"latest.json", {**initial,"status":"retry_required",
                              "reason":type(exc).__name__, "finished_at":datetime.now(TAIPEI).isoformat()},durable=True)
            raise
        days = proof.get("days", {})
        passed = (result.returncode == 0 and proof.get("status") == "complete" and proof.get("scope_current") is True
                  and proof.get("start_date") == str(dates[0]) and proof.get("end_date") == str(dates[1])
                  and bool(days) and len(days) == proof.get("expected")
                  and all(row.get("status") in {"reused_verified","rebuilt_verified"} for row in days.values())
                  and configured_release(ROOT, role="public") == release)
        state = {"status":"verified" if passed else "retry_required","shard_status":"verified" if passed else "retry_required",
                 "release":str(release),"receipt":str(receipt),
                 "range":[str(day) for day in dates],"days":len(days),
                 "rebuilt":sum(row.get("status")=="rebuilt_verified" for row in days.values()),
                 "reused":sum(row.get("status")=="reused_verified" for row in days.values()),
                 "verified_at":datetime.now(TAIPEI).isoformat(),"ledger_writes":0}
        # The public reader, not this worker, owns financial semantics. Retain
        # its checked closed projections outside the disposable HTTP cache.
        checkpoint_enabled = os.environ.get("STOCKAGENT_PUBLIC_CLOSED_READ_MODEL") == "1"
        state["recovery_checkpoint"] = {"status":"not_configured" if not checkpoint_enabled else "waiting_verified_shards"}
        if passed and checkpoint_enabled:
            from scripts.maintain_public_signal_read_model import run_pinned
            try:
                state["recovery_checkpoint"] = run_pinned("publish", cache=cache, closed_receipt=receipt)
                if state["recovery_checkpoint"].get("status") != "verified_checkpoint":
                    raise ValueError("no verified immutable-source read checkpoint")
            except Exception as exc:
                state["status"] = "retry_required"
                state["recovery_checkpoint"] = {"status":"retry_required","error_type":type(exc).__name__}
                atomic_write_json(status/"latest.json", state, durable=True)
                raise
        atomic_write_json(status/"latest.json", state, durable=True)
        print(json.dumps(state))
        return 0 if passed else 75


if __name__ == "__main__":
    raise SystemExit(main())
