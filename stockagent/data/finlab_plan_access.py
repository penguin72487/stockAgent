"""Use FinLab's catalog and observed account tier at collector boundaries."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
import json
from pathlib import Path
import re

from stockagent.data.finlab_acquisition_contract import utc_time


CATALOG_CONTRACT = "finlab_public_catalog_access_v1"
PAID_CAPTURE_CONTRACT = "finlab_paid_capture_before_downgrade_v1"
FREE_PLAN_MB = 500.0
PAID_PLAN_MB = 5_000.0
ROLE_MAX_AGE = timedelta(minutes=20)


class FreePlanScopeLimited(RuntimeError):
    """The free provider scope cannot safely refresh this generation."""


def read_object(path: Path) -> dict:
    try:
        if path.stat().st_size <= 4 * 1024**2:
            value = json.loads(path.read_bytes())
            if isinstance(value, dict):
                return value
    except (OSError, ValueError):
        pass
    return {}


def account_plan_kind(sample: dict, now: datetime) -> str:
    quota_at = utc_time(sample.get("observed_at_utc"))
    role_at = utc_time(sample.get("role_observed_at_utc"))
    if (not quota_at or not role_at or not -timedelta(seconds=5) <= now - quota_at <= timedelta(minutes=3)
            or not -timedelta(seconds=5) <= now - role_at <= ROLE_MAX_AGE):
        return "unknown"
    role, limit = sample.get("account_role"), sample.get("limit_mb")
    if role == "free" and limit == FREE_PLAN_MB:
        return "free"
    if role in {"vip", "vip_m", "vip_y", "trial", "ai", "ai_max"} and limit == PAID_PLAN_MB:
        return "paid"
    return "unknown"


def account_plan(source_root: Path, now: datetime) -> str:
    return account_plan_kind(read_object(source_root.absolute().parent / "artifacts/live/finlab/quota_latest.json"), now)


@dataclass(frozen=True)
class TableAccess:
    auth: str | None
    free_until: str | None
    requires_date_range: bool


def catalog_access(source_root: Path) -> dict[str, TableAccess]:
    catalog = read_object(source_root / "catalog/plan_access.json")
    markets = catalog.get("markets")
    if catalog.get("contract") != CATALOG_CONTRACT or not utc_time(catalog.get("observed_at_utc")) or not isinstance(markets, dict):
        return {}
    keys = {}
    for rows in markets.values():
        if not isinstance(rows, list):
            return {}
        for row in rows:
            if (not isinstance(row, dict) or not isinstance(row.get("dataset"), str)
                    or row.get("auth") not in {"free", "vip", None}
                    or (row.get("free_until") is not None and not isinstance(row["free_until"], str))
                    or type(row.get("requires_date_range")) is not bool):
                return {}
            key = row["dataset"]
            access = TableAccess(row.get("auth"), row.get("free_until"), row["requires_date_range"])
            if access.free_until is not None:
                try:
                    date.fromisoformat(access.free_until)
                except ValueError:
                    return {}
            if key in keys and keys[key] != access:
                # Conflicting market metadata cannot authorize an automatic request.
                access = TableAccess(None, None, keys[key].requires_date_range or access.requires_date_range)
            keys[key] = access
    return keys


def free_scope_hold(access: TableAccess | None, *, has_retained_value: bool) -> bool:
    """Keep restricted or already acquired date-capped keys out of the free queue."""
    return (access is None or access.auth != "free" or access.requires_date_range
            or bool(access.free_until and has_retained_value))


def capped_history_regression(access: TableAccess | None, previous: dict, incoming: dict) -> bool:
    """Catch a free cutoff even when a legacy SDK omits its response role."""
    if not access or not access.free_until:
        return False

    def last_date(receipt):
        index = str(receipt.get("last_non_null_source_index") or "")
        period = re.fullmatch(r"(\d{4})-(?:M(\d{2})|Q([1-4]))", index)
        try:
            if period:
                year, month, quarter = period.groups()
                return date(int(year), int(month) if month else 3 * int(quarter), 1)
            return date.fromisoformat(index[:10])
        except ValueError:
            return None

    limit = date.fromisoformat(access.free_until)
    old, current = last_date(previous), last_date(incoming)
    return old is not None and current is not None and current <= limit < old


def general_selection_scope(
    source_root: Path, available: list[str], now: datetime,
) -> tuple[list[str], dict[str, dict], dict[str, TableAccess]]:
    """Resolve one canonical scope for dispatch and its progress readback."""
    from stockagent.data.finlab_gap_priority import pending_gap_requests

    access = catalog_access(source_root)
    base = set(available)
    external = {key for key, scope in access.items()
                if key not in base and not scope.requires_date_range and not is_windowed_key(key)}
    requests = pending_gap_requests(source_root, now=now, available=external) if external else {}
    continuing = set()
    plan = account_plan(source_root, now)
    if plan == "free":
        continuing = {key for key in external if access[key].auth == "free" and not access[key].free_until}
    elif plan == "paid" and external:
        capture = read_object(source_root / "catalog/paid_capture.json")
        keys = capture.get("keys")
        if (capture.get("contract") == PAID_CAPTURE_CONTRACT and isinstance(keys, list)
                and all(isinstance(key, str) for key in keys)):
            from scripts.download_finlab_history import has_local_download

            continuing = {key for key in set(keys) & external
                          if access[key].auth == "vip" and not has_local_download(key, source_root)}
    return [*available, *sorted(set(requests) | continuing)], requests, access


def is_windowed_key(key: str) -> bool:
    return key.startswith(("tw_minute:", "tw_tick:", "tw_futures_minute:"))
