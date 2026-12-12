#!/usr/bin/env python3
"""Cheap local FinLab timer admission; no SDK, login, network or dataset scan.

The minute timer is a dispatch clock, not a mandate to run a heavy sweep. Local
fresh workload and quota receipts suppress idle processes; uncertain/stale
evidence falls through to the canonical collector for recovery.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import UTC, datetime, timedelta
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stockagent.data.finlab_acquisition_contract import (  # noqa: E402
    INTRADAY_MINIMUM_FREE_GB, TAIPEI, WORKLOAD_CONTRACT_VERSION, quota_cycle_start, utc_time,
)
from stockagent.data.finlab_quota_policy import catalog_current, load_policy, quota_admission  # noqa: E402


def read(path: Path) -> dict:
    try:
        if path.stat().st_size > 16 * 1024**2:
            return {}
        value = json.loads(path.read_text())
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def intraday_source_identity(root: Path, *, public_root: Path | None = None) -> str | None:
    """Bind idle admission to the actual calendar/lifecycle inputs, metadata only.

    Inspect exact file stat identities, including replacements and symlink
    targets. Never decode Parquet or import the SDK. A public-source correction,
    new symbol/date, policy or collector change must wake the canonical owner.
    This is an idle hint; the collector still validates its source and receipts.
    """
    public = public_root or root / "data_tw_public"
    paths = [public / name for name in (
        "stocks/symbols.csv", "twse_market_index.parquet", "twse_listed_company_basic.parquet",
        "tpex_basic_company.parquet", "twse_delisted_company.parquet", "tpex_delisted_company.parquet")]
    try:
        paths += sorted((entry for entry in (public / "stocks").iterdir()
                         if entry.name.endswith("_features.parquet")), key=lambda path: path.name)
        # Earlier sessions are optional for a bounded post-2009 library run.
        paths += [public / name for name in ("twse_daily_ohlcv.parquet", "tpex_daily_ohlcv.parquet")
                  if (public / name).exists()]
        paths += [root / name for name in ("scripts/download_finlab_market_intraday.py",
            "scripts/check_finlab_refresh_due.py", "stockagent/data/finlab_quota_policy.py")]
        config = root / "configs/finlab_quota_policy.json"
        if config.exists():
            paths.append(config)
        facts = []
        for path in paths:
            link, target = path.lstat(), path.stat()
            facts.append([str(path), *[(info.st_dev, info.st_ino, info.st_size,
                                      info.st_mtime_ns, info.st_ctime_ns) for info in (link, target)]])
        return hashlib.sha256(json.dumps(facts, separators=(",", ":")).encode()).hexdigest()
    except (OSError, RuntimeError):
        return None  # Unknown evidence admits recovery rather than suppressing work.


def _source_wait(priority: dict, now: datetime) -> bool:
    pending = priority.get("actionable_known_window_partitions", priority.get("pending_known_window_partitions"))
    due = priority.get("due_publication_rechecks")
    next_check = utc_time(priority.get("next_source_check_at_utc"))
    return (type(pending) is int and pending == 0 and type(due) is int and due == 0
            and next_check is not None and now < next_check)


def actionable_futures_priority(root: Path, *, now: datetime, stock_kind: str | None = None,
                               finlab_root: Path | None = None,
                               before_general_history: bool = False) -> bool | None:
    """Check the finite intraday intent registry without contacting a provider.

    An attempt already made in this quota cycle has the same retry semantics
    as the canonical owner. Unknown index state admits recovery, not fake idle.
    """
    finlab = finlab_root if finlab_root is not None else root / "data_finlab"
    index = finlab / "intraday/market_index.sqlite3"
    if index.is_symlink():
        return None
    if not index.exists():
        return False  # There is no canonical registry to contain an intent.
    if not index.is_file():
        return None
    try:
        from downloader.provider_priority import (
            finlab_futures_candidates, finlab_historical_publication_retry, finlab_stock_candidates,
        )
        from scripts.download_finlab_intraday import (
            _attempt_checked_this_cycle, _partition_paths, _priority_scope_path, _priority_scope_wait,
            _stored_receipt,
        )
        with closing(sqlite3.connect(index.resolve().as_uri() + "?mode=ro", uri=True, timeout=0.2)) as con:
            candidates = (finlab_futures_candidates(con, now) if stock_kind is None
                          else finlab_stock_candidates(con, now, stock_kind))
            source_identity = None
            identity_checked = False
            for key, day in candidates:
                receipt, attempt = _partition_paths(finlab, key, day)
                if _stored_receipt(receipt, finlab, key, day, verify_hash=True) is not None:
                    continue
                observed = read(attempt)
                if _attempt_checked_this_cycle(observed, "attempted_at_utc", now):
                    continue
                if before_general_history and stock_kind is None and finlab_historical_publication_retry(
                        con, key, day, now, observed):
                    continue
                if stock_kind is not None and _priority_scope_path(finlab, key, day).is_file():
                    if not identity_checked:
                        source_identity = intraday_source_identity(root)
                        identity_checked = True
                    if _priority_scope_wait(finlab, key, day, now=now, source_identity=source_identity):
                        continue
                return True
        return False
    except (OSError, ValueError, sqlite3.Error):
        return None


def stock_minute_handoff_due(finlab_root: Path, *, now: datetime) -> bool:
    """Use the existing sampler to avoid starting a priority turn with no quota runway."""
    from stockagent.data.finlab_gap_priority import FINITE_INTRADAY_RESERVE_MB

    sample = read(finlab_root.parent / 'artifacts/live/finlab/quota_latest.json')
    observed = utc_time(sample.get('observed_at_utc'))
    remaining = sample.get('remaining_mb')
    return bool(observed and observed >= quota_cycle_start(now)
        and timedelta(0) <= now - observed <= timedelta(minutes=3)
        and type(remaining) in (float, int) and math.isfinite(remaining)
        and remaining > FINITE_INTRADAY_RESERVE_MB
        and actionable_futures_priority(finlab_root.parent, now=now, stock_kind='tw_minute',
                                        finlab_root=finlab_root) is True)


def _writer_busy(lock: Path) -> bool | None:
    """Make a local scheduling observation of an existing lease inode."""
    try:
        fd = os.open(lock, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                return None
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return True if os.path.samestat(info, lock.lstat()) else None
            return False if os.path.samestat(info, lock.lstat()) else None
        finally:
            os.close(fd)
    except (OSError, RuntimeError):
        return None


def research_owner_busy(root: Path) -> bool | None:
    try:
        public = (root / "data_tw_public").resolve(strict=True)
        lock = public.parent / ".locks/tw-public-refresh.lock"
        return _writer_busy(lock) if lock.resolve(strict=True) == lock else None
    except (OSError, RuntimeError):
        return None


def refresh_due(root: Path, *, now: datetime) -> tuple[bool, str]:
    if _writer_busy(root / "data_finlab/.sync.lock") is True:
        return False, "finlab_account_owner_busy"
    try:
        policy = load_policy(root / "configs/finlab_quota_policy.json")
    except (OSError, ValueError):
        return True, "quota_policy_unverified_recovery"  # Collector fails closed with an explicit error.
    local = now.astimezone(TAIPEI)
    if local.hour == 8 and local.minute < 20:
        return True, "reset_confirmation_window"
    from stockagent.data.finlab_gap_priority import pending_gap_requests
    from stockagent.data.finlab_plan_access import account_plan, catalog_access, free_scope_hold

    finlab = root / "data_finlab"
    free_mode = account_plan(finlab, now) == "free"
    access = catalog_access(finlab) if free_mode else {}
    quota = read(root / "artifacts/live/finlab/quota_latest.json")
    quota_at = utc_time(quota.get("observed_at_utc"))
    remaining = quota.get("remaining_mb")
    prior_run = read(finlab / "runs/latest.json")
    prior_run_at = utc_time(prior_run.get("finished_at_utc"))
    floor = prior_run.get("quota_reserve_mb")
    current_floor = quota_admission(kind="tw_minute", now=now, policy=policy)["effective_reserve_mb"]
    new_payload_quota_low = (
        quota_at is not None and quota_at >= quota_cycle_start(now)
        and timedelta(0) <= now - quota_at <= timedelta(minutes=3)
        and prior_run_at is not None and quota_cycle_start(now) <= prior_run_at <= now
        and prior_run.get("state") in {"quota_margin_reached", "quota_exhausted"}
        and type(remaining) in {int, float} and type(floor) in {int, float}
        and 0 <= remaining <= min(floor, current_floor)
    )
    try:
        requests = pending_gap_requests(finlab, now=now)
        if (free_mode or new_payload_quota_low) and requests:
            from stockagent.data.finlab_acquisition_contract import safe_stem
            actionable = {}
            for key, intent in requests.items():
                retained = (finlab / "receipts" / f"{safe_stem(key)}.json").is_file()
                if new_payload_quota_low and not retained:
                    continue
                if not free_mode or not free_scope_hold(access.get(key), has_retained_value=retained):
                    actionable[key] = intent
            requests = actionable
        if requests:
            return True, "owner_gap_recheck_due"
    except (OSError, ValueError, TypeError):
        return True, "gap_priority_unverified_recovery"
    workload = read(root / "artifacts/live/finlab/workload_latest.json")
    observed = utc_time(workload.get("generated_at_utc"))
    rows = workload.get("datasets")
    if (workload.get("contract_version") not in {3, WORKLOAD_CONTRACT_VERSION}
            or workload.get("state") != "available" or not observed
            or not timedelta(0) <= now - observed <= timedelta(minutes=3)
            or not isinstance(rows, list) or not rows or len(rows) != workload.get("general_keys")):
        return True, "workload_unverified_recovery"
    for row in rows:
        if not isinstance(row, dict):
            return True, "workload_unverified_recovery"
        if free_mode and free_scope_hold(access.get(row.get("key")), has_retained_value=row.get("downloaded") is True):
            continue
        if new_payload_quota_low and row.get("downloaded") is False:
            continue  # New history would hit the known account floor. Retained SDK checks still qualify.
        due = utc_time(row.get("next_source_check_at_utc"))
        if row.get("needs_refresh") or (due and due <= now):
            retry = utc_time(row.get("retry_at_utc"))
            if retry is None or retry <= now:
                return True, "general_work_due"
    if free_mode:
        return False, "free_plan_general_work_idle"
    market = read(root / "data_finlab/intraday/market_status.json")
    if market.get("state") == "disk_reserve_reached":
        try:
            disk_ready = intraday_disk_admission(root)["allowed"]
        except OSError:
            disk_ready = True  # Unknown evidence falls through to the original worker.
        if not disk_ready and research_owner_busy(root) is True:
            # Both independent branches are currently excluded by their real
            # resources. Recheck statvfs/flock next minute; no fixed cooldown,
            # provider call, SDK import, partition scan or false completion.
            return False, "intraday_disk_full_research_owner_busy"
    # A provider's shared cooldown applies to intraday work, not unrelated
    # general releases. Avoid starting an idle process pool every timer tick.
    retry = utc_time(read(root / "data_finlab/intraday/source_backoff.json").get("retry_at_utc"))
    if retry is not None and now < retry:
        return False, "intraday_source_cooldown"
    if (not quota_at or not timedelta(0) <= now - quota_at <= timedelta(minutes=3)
            or isinstance(remaining, bool) or not isinstance(remaining, (int, float))
            or not math.isfinite(remaining) or remaining < 0):
        return True, "quota_unverified_recovery"
    core = read(root / "data_finlab/core_acquisition_status.json")
    reserve = core.get("scheduled_reserve_mb", 500)
    if isinstance(reserve, bool) or not isinstance(reserve, (int, float)) or not math.isfinite(reserve):
        reserve = 500
    kinds = market.get("by_kind")
    tick = kinds.get("tw_tick", {}) if isinstance(kinds, dict) else {}
    tick = tick if isinstance(tick, dict) else {}
    minute_first = (market.get("acquisition_mode") == "minute_first_tick_residual"
                    or type(core.get("minute_residual_allowed")) is bool)
    minute = kinds.get("tw_minute", {}) if isinstance(kinds, dict) else {}
    minute = minute if isinstance(minute, dict) else {}
    def remaining_work(item):
        count = item.get("remaining_partitions", 1)
        return count if type(count) is int and count >= 0 else 1
    checked = utc_time(market.get("observed_at_utc"))
    # A fully searched frontier can only advance after another source cycle;
    # keep unknown history incomplete without rediscovering it every minute.
    exhausted = (not minute_first and market.get("state") == "frontiers_scanned; retries_due_next_cycle"
                 and checked and checked >= quota_cycle_start(now))
    # Futures priorities share the minute owner's quota and resource gates,
    # but the stock-minute frontier's publication wait does not apply to them.
    admitted = core.get("minute_residual_allowed", core.get("supplemental_allowed")) is True
    minute_policy = quota_admission(kind="tw_minute", now=now, policy=policy)
    if admitted and remaining > minute_policy["effective_reserve_mb"]:
        futures_due = actionable_futures_priority(root, now=now)
        if futures_due is None:
            return True, "futures_priority_unverified_recovery"
        if futures_due:
            return True, "futures_priority_due"
        stock_minute_due = actionable_futures_priority(root, now=now, stock_kind='tw_minute')
        if stock_minute_due is None:
            return True, "stock_priority_unverified_recovery"
        if stock_minute_due:
            return True, "stock_minute_priority_due"
        tick_policy = quota_admission(kind='tw_tick', now=now, policy=policy,
                                      scheduled_reserve_mb=reserve)
        stock_tick_admitted = (core.get('supplemental_allowed') is True or
                               type(core.get('actionable_pending')) is int and
                               core.get('actionable_pending') == 0)
        if stock_tick_admitted and remaining > tick_policy['effective_reserve_mb']:
            stock_tick_due = actionable_futures_priority(root, now=now, stock_kind='tw_tick')
            if stock_tick_due is None:
                return True, "stock_priority_unverified_recovery"
            if stock_tick_due:
                return True, "stock_tick_priority_due"
    minute_wait = False
    if minute_first:
        priority = market.get("minute_priority", {})
        priority = priority if isinstance(priority, dict) else {}
        minute_wait = _source_wait(priority, now)
        if minute_wait and core.get("supplemental_allowed") is not True:
            return False, "minute_source_wait_tick_general_debt"
    tick_wait = False
    if (minute_wait and market.get("active_kind") == "tw_tick"
            and market.get("state") in {"waiting_older_publication", "frontiers_scanned; retries_due_next_cycle"}
            and checked and quota_cycle_start(now) <= checked <= now
            and isinstance(market.get("quota_policy"), dict)
            and market["quota_policy"].get("configuration_fingerprint") == policy.fingerprint
            and isinstance(market.get("tick_priority"), dict) and _source_wait(market["tick_priority"], now)):
        identity = intraday_source_identity(root)
        tick_wait = identity is not None and identity == market.get("dispatch_inputs_sha256")
        if tick_wait and not catalog_current(read(root / "data_finlab/catalog/discovery.json"), now=now, policy=policy):
            return True, "catalog_refresh_due"
    if tick_wait:
        return False, "intraday_waiting_source_publication"
    if minute_first and admitted and not minute_wait and remaining_work(minute) > 0:
        if remaining > minute_policy["effective_reserve_mb"]:
            return True, "minute_pre_reset_drain" if minute_policy["mode"] == "pre_reset_drain" else "minute_first_residual_capacity"
        return False, "minute_quota_floor_reached"
    tick_policy = quota_admission(kind="tw_tick", now=now, scheduled_reserve_mb=reserve, policy=policy)
    if (core.get("supplemental_allowed") is True and not exhausted and remaining_work(tick) > 0
            and remaining > tick_policy["effective_reserve_mb"]):
        return True, "tick_pre_reset_drain" if tick_policy["mode"] == "pre_reset_drain" else "residual_tick_capacity"
    return False, "nothing_actionable_now"


def intraday_disk_admission(root: Path) -> dict:
    """One statvfs, no inventory/SDK; collector still checks every boundary.

    This preflight belongs after general/research work, not in the overall
    ExecCondition: low intraday headroom must not suppress an independently
    recoverable general download or a pending verified research publication.
    """
    available = shutil.disk_usage(root / "data_finlab").free
    required = int(INTRADAY_MINIMUM_FREE_GB * 1024**3)
    allowed = available >= required
    return {"allowed": allowed, "reason": "intraday_disk_ready" if allowed else "disk_reserve_reached",
            "free_bytes": available, "minimum_free_bytes": required, "provider_calls": 0}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--intraday-disk-only", action="store_true",
                        help="preflight only the shared intraday disk floor, after independent research work")
    args = parser.parse_args(argv)
    if args.intraday_disk_only:
        try:
            admission = intraday_disk_admission(args.root)
        except OSError:
            print(json.dumps({"allowed": False, "reason": "intraday_disk_probe_failed", "provider_calls": 0}))
            return 2
        print(json.dumps(admission))
        return 0 if admission["allowed"] else 1
    allowed, reason = refresh_due(args.root, now=datetime.now(UTC))
    print(json.dumps({"allowed": allowed, "reason": reason, "provider_calls": 0}))
    return 0 if allowed else 1  # systemd ExecCondition skips, not fails.


if __name__ == "__main__":
    raise SystemExit(main())
