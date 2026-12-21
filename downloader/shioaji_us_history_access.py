"""Offline policy observer for the existing Shioaji US history timer.

Shioaji documents US history only outside IDC. The currently authorized
credential policy excludes production-enabled credentials. No permitted
provider route exists, so this entry has no credential or network code.
Its receipt cannot authorize collection, publication, or a training head.
"""

from __future__ import annotations

import argparse
from datetime import UTC, date, datetime, time, timedelta
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from downloader.artifact_io import atomic_write_json


ROOT = Path(__file__).resolve().parents[1]
CONTROL = ROOT / "artifacts/data_repair/shioaji_us_history"
FIRST = date(2026, 10, 27)
SOURCE = "shioaji_us_equity_all_sessions_v1"
SCHEDULER = "stockagent-shioaji-us-history.timer"
ROUTE_NOT_AUTHORIZED = "production_route_not_authorized"
TAIPEI = ZoneInfo("Asia/Taipei")


def calendar_wakes(now: datetime) -> list[datetime]:
    """Match the native timer's two calendar expressions, including 05:00:20."""
    if now.tzinfo is None:
        raise ValueError("timezone-aware clock required")
    local = now.astimezone(TAIPEI)
    hour = local.replace(minute=0, second=0, microsecond=0)
    candidates = {hour + timedelta(hours=i, minutes=5) for i in range(72)}
    candidates.update(
        datetime.combine(local.date() + timedelta(days=i), time(5, 0, 20), TAIPEI)
        for i in range(4)
    )
    return sorted(value for value in candidates if value > local)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--control-dir", type=Path, default=CONTROL)
    parser.add_argument("--native-exit", type=int, choices=range(129, 193), help=argparse.SUPPRESS)
    # Historical callers may pass these. Do not resolve or open their
    # paths or use them to re-enable a provider or supersede the policy.
    for legacy in ("output-dir", "env-file", "lock", "max-calls", "max-seconds"):
        parser.add_argument(f"--{legacy}", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    stamp = datetime.now(UTC)
    record = {
        "source": SOURCE,
        "scheduler": SCHEDULER,
        "history_start": str(FIRST),
        "state": "deferred",
        "reason": ROUTE_NOT_AUTHORIZED,
        "observed_at_utc": stamp.isoformat(),
        "next_check_at_utc": calendar_wakes(stamp)[0].astimezone(UTC).isoformat(),
        "next_eligible_timer_at_utc": None,
        "provenance": {
            "stage": "route_admission",
            "environment": None,
            "simulation": None,
            "login_attempted": False,
            "query_attempted": False,
        },
        "provider_calls": 0,
        "market_data_response_verified": False,
    }
    if args.native_exit is not None:
        record.update(
            state="failed",
            reason="native_process_signal",
            signal=args.native_exit - 128,
            provenance={"stage": "process_exit"},
        )
        # A native termination reporter cannot assert what an unknown
        # terminated process did before it died.
        record.pop("provider_calls")
        record.pop("market_data_response_verified")

    atomic_write_json(args.control_dir / "scheduler.json", record, mode=0o600)
    print(json.dumps(record), flush=True)
    return 0 if args.native_exit is not None else 75
