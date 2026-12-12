"""Change hints for the native opening activators. None of these admit a trade."""
from __future__ import annotations

from functools import lru_cache
from datetime import datetime
import fcntl
import json
from pathlib import Path
import threading
import time
from zoneinfo import ZoneInfo

from stockagent.live.tw_opening_source_scope import PRICE_ONLY_MODE, PRICE_UNUSED


def lane(command):
    if "scripts/activate_tw_public_opening_data.py" in command:
        return "stock"
    if "scripts/update_tw_day_trade_factorized_live.py" in command and any(
        value == "--phase" and command[i + 1:i + 2] and command[i + 1] == "preopen"
        for i, value in enumerate(command)
    ):
        return "projection"
    return None


def _identity(path):
    try:
        s = path.stat()
        return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns
    except OSError:
        return None


def writer_active(path):
    """Nonblocking observation only; never create a lock or own a provider."""
    try:
        with path.open("rb") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            return False
    except OSError:
        return None


@lru_cache(maxsize=24)
def _facts(path, identity, role):
    # Atomic source writers refresh their heartbeat even when nothing usable
    # changed. Decode at most once per observed file identity across all modes.
    if identity is None or identity[2] > 4_000_000:
        return None
    try:
        with path.open("rb") as f:
            raw = f.read(4_000_001)
        if len(raw) != identity[2]:
            return None
        o = json.loads(raw)
        if role.startswith("event"):
            ignored = PRICE_UNUSED if role == "event_price_only" else frozenset()
            # Record freshness separately so stale -> fresh wakes once, while
            # each refresh within the valid window does not spawn a new job.
            try:
                ts = datetime.fromisoformat(o.get("updated_at_taipei"))
                timestamp = ts.timestamp() if ts.tzinfo is not None else None
            except (TypeError, ValueError, OverflowError, OSError):
                timestamp = None
            return timestamp, (o.get("status") if not ignored else o.get("status") in ("ok", "degraded"),
                    tuple(sorted(set(o.get("failed_probe_datasets") or ()) - ignored)),
                    tuple(sorted(set(o.get("blocking_unapplied_event_datasets") or ()) - ignored)),
                    tuple(sorted((k, r.get("observed_version"), r.get("applied_version"))
                                 for k, r in o["datasets"].items() if k not in ignored)))
        if role == "close":
            after = o.get("after") or {}
            return (o.get("status"), o.get("expected_date"), o.get("price_anchor"), after.get("current"),
                    tuple(sorted((after.get("dates") or {}).items())), o.get("source_publication_completed_at_taipei"))
        if role == "eligibility":
            return (o.get("status"), o.get("trading_date"), o.get("observed_rule_date"),
                    *((o.get(v) or {}).get("body_sha256") for v in ("twse", "tpex")))
        return (o.get("status"), o.get("phase"), o.get("download_end_date"),
                tuple(sorted(r["dataset"] for r in (o.get("failed_datasets") or ()))))
    except (OSError, TypeError, KeyError, ValueError, AttributeError, RecursionError):
        return None


def source_epoch(root, command):
    kind = lane(command)
    if not kind:
        return None
    root = Path(root)
    base = root / "artifacts/data_refresh"
    def option(flag, default):
        try:
            return root / command[command.index(flag) + 1]
        except (ValueError, IndexError):
            return default
    def facts(path, role):
        return _facts(path, _identity(path), role)
    official = base / "tw_public"
    eligibility = option("--eligibility-receipt", base / "tw_day_trade_eligibility/latest.json")
    now = datetime.now(ZoneInfo("Asia/Taipei"))
    live = option("--live-root", root / "data_tw_public")
    link = root / "data_tw_public" if kind == "projection" else live
    common = (now.date(), facts(eligibility, "eligibility"), facts(official / "completed_session/latest.json", "close"),
              writer_active(link.resolve().parent / ".locks/tw-public-refresh.lock"))
    if kind == "projection":
        projection = root / "artifacts/data_preparation/tw_factorized_scale_cash_live_v1"
        return common + (_identity(projection / "current/factorized_manifest.json"), writer_active(projection / "prepare.lock"))
    role = "event_price_only" if ("--market" in command and PRICE_ONLY_MODE in command) else "event"
    event = facts(option("--event-receipt", official / "events/latest.json"), role)
    if event is not None:
        stamp, evidence = event
        event = (stamp is not None and 0 <= now.timestamp() - stamp <= 180, evidence)
    return common + (_identity(official / "0830/accepted.json"), _identity(live / "download_summary.json"),
                     event, facts(option("--publication-receipt", official / "publications/preopen_all/latest.json"), "publication"))


class DeviceRetry:
    """Process-local, bounded source of retry clocks, never a device-ready proof."""
    def __init__(self, clock=time.monotonic):
        self.clock, self.states, self.lock = clock, {}, threading.Lock()

    def failed(self, device, error, market):
        name = str(device or "").lower()
        if (not (name == "cuda" or name.startswith("cuda:")) or not isinstance(error, RuntimeError)
                or not any(x in str(error).lower() for x in
                           ("cuda error: unknown error", "cuda error: device-side assert triggered"))):
            return
        with self.lock:
            now = self.clock()
            last, count, until, _ = self.states.get(name, (0., 0, 0., None))
            if now < until:  # Failures from the same in-flight burst are one episode.
                return
            count = 1 if now - last > 120 else min(count + 1, 5)
            self.states[name] = now, count, now + min(30., 2. ** count), market

    def waiting(self, device):
        with self.lock:
            state = self.states.get(str(device or "").lower())
            if state and (remaining := state[2] - self.clock()) > 0:
                return {"retry_in_seconds": remaining, "origin_market": state[3]}
        return None
