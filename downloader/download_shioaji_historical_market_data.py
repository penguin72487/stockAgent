#!/usr/bin/env python3
"""Download receipt-backed Shioaji option, exact-future, and index history.

The collector deliberately separates four claims:

* Contract V2 discovery says what is queryable *now*.
* A KBar chunk receipt proves that one bounded ``api.kbars`` query completed.
* Futures Tick targets also include independently verified official activity.
* A Tick receipt proves that one ``api.ticks`` trading-date query completed.

This avoids inventing a holiday calendar, querying every option strike on every
calendar day, or treating a running process as completed historical coverage.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from functools import lru_cache
import fcntl
import hashlib
import heapq
import json
import os
from pathlib import Path
import re
import sys
import time
from typing import Any, Callable, Iterable, Sequence
from zoneinfo import ZoneInfo

import polars as pl
try:
    from downloader.source_parquet_io import read_parquet as read_source_parquet, scan_parquet as scan_source_parquet
except ModuleNotFoundError:  # direct downloader CLI
    from source_parquet_io import read_parquet as read_source_parquet, scan_parquet as scan_source_parquet
from stockagent.data.working_parquet import source_is_file

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from downloader.common import (  # noqa: E402
    PersistentProgress,
    SharedRateLimiter,
    describe_rate_limit,
    resolve_request_interval,
)
from downloader.download_shioaji_tw_kbars import (  # noqa: E402
    TrafficBudgetReached,
    TrafficUsageUnavailable,
    _admit_traffic_budget,
    _atomic_write_json,
    _check_traffic_budget,
    _payload_dict,
    _sha256,
    _write_parquet_atomic,
    iter_date_chunks,
)
from stockagent.data.taifex_sessions import taifex_trading_date  # noqa: E402
from stockagent.live.shioaji_schedule import (  # noqa: E402
    HISTORICAL_MAX_TRAFFIC_FRACTION,
    historical_query_is_protected,
)
from stockagent.live.shioaji_traffic_ledger import shioaji_query  # noqa: E402
from downloader.shioaji_history_repair import (
    DEFAULT_FUTURES_ACTIVITY, FuturesActivity, load_futures_activity,
    retry_due, retry_metadata, utc_stamp, verified_sha, latest_completed_futures_session,
    futures_date_is_closed,
)


TAIPEI = ZoneInfo("Asia/Taipei")
SOURCE = "shioaji_historical_market_data_v2"
INVENTORY_SCHEMA_VERSION = 2
RECEIPT_SCHEMA_VERSION = 2
SUMMARY_SCHEMA_VERSION = 2
FOP_HISTORY_START = date(2020, 3, 22)
# This is the requested lower bound for all-option source probes, not a
# claim that the broker makes options data available back to 2011. The 2020
# broker documentation specifically describes futures, not options.
OPTION_RESEARCH_QUERY_START = date(2011, 1, 1)
INDEX_HISTORY_START = date(2020, 3, 2)
MAX_KBAR_QUERY_DAYS = 29
CONNECTION_CAPACITY_EXIT = 79
TRAFFIC_BUDGET_EXIT = 75
MARKET_WINDOW_EXIT = 76
TRAFFIC_SAMPLE_EXIT = 77
WEEKLY_OPTION_ROOT_RE = re.compile(r"^TX(?:[1-5UVWXY])$")
LEGACY_OPTION_SCOPE = "latest_txo"
ALL_OPTION_SCOPE = "all_available"
OPTION_SCOPE_VERSION = "shioaji-option-discovery-v1"
COLLECTION_PRIORITY = {
    "latest_weekly_option": 0,
    "latest_monthly_option": 1,
    "exact_futures": 2,
    "indices": 3,
    "all_options": 4,
}
DEFAULT_COLLECTIONS = ("latest_weekly_option", "latest_monthly_option", "exact_futures", "indices")
ALL_OPTION_COLLECTIONS = ("all_options", "exact_futures", "indices")


class HistoricalWindowReached(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class HistoryContract:
    collection: str
    priority: int
    security_type: str
    asset_class: str
    code: str
    root: str
    name: str
    exchange: str
    begin_date: date
    end_date: date
    delivery_date: date | None = None
    delivery_month: str = ""
    tenor_rank: int | None = None
    strike_price: float | None = None
    option_right: str = ""
    expiry_weekday: str = ""
    active_selection: bool = True
    # These are native contract metadata, not the clipped history-query range.
    # In particular delivery_date can be later than last_trading_date.
    source_begin_date: date | None = None
    last_trading_date: date | None = None
    underlying_kind: str = ""
    underlying_code: str = ""
    quote_ccy: str = ""
    spec_kind: str = ""


@dataclass(frozen=True, slots=True)
class HistoryTask:
    collection_priority: int
    end_ordinal_desc: int
    code: str
    method_rank: int
    method: str
    contract: HistoryContract
    start: date
    end: date

    def heap_key(self) -> tuple[int, int, str, int, str, HistoryTask]:
        return (
            self.collection_priority,
            self.end_ordinal_desc,
            self.code,
            self.method_rank,
            self.start.isoformat(),
            self,
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output-dir", type=Path, default=Path("data_tw_shioaji_history")
    )
    parser.add_argument(
        "--taifex-calendar",
        type=Path,
        default=Path("data_tw_index_futures/day_session_contracts.parquet"),
    )
    parser.add_argument(
        "--twse-calendar",
        type=Path,
        default=Path("data_tw_public/twse_taiex_ohlc.parquet"),
    )
    parser.add_argument("--chunk-days", type=int, default=MAX_KBAR_QUERY_DAYS)
    parser.add_argument("--timeout-ms", type=int, default=120_000)
    parser.add_argument("--retries", type=int, default=2)
    parser.add_argument("--retry-backoff", type=float, default=3.0)
    parser.add_argument("--request-interval", type=float, default=None)
    parser.add_argument(
        "--max-traffic-fraction",
        type=float,
        default=HISTORICAL_MAX_TRAFFIC_FRACTION,
    )
    parser.add_argument(
        "--collections",
        default=None,
        help="Comma-separated collection ids; defaults depend on --option-scope.",
    )
    parser.add_argument(
        "--option-scope", choices=(LEGACY_OPTION_SCOPE, ALL_OPTION_SCOPE),
        default=LEGACY_OPTION_SCOPE,
        help="Current broker catalog: nearest TXO series or all available option roots and series.",
    )
    parser.add_argument(
        "--contract-codes",
        default="",
        help="Optional comma-separated exact contract codes for a bounded run.",
    )
    parser.add_argument("--max-queries", type=int, default=0)
    parser.add_argument("--kbars-only", action="store_true",
                        help="Download and verify one-minute KBars only; never schedule or read ticks.")
    parser.add_argument("--simulation", action="store_true")
    parser.add_argument("--allow-market-hours", action="store_true")
    parser.add_argument("--no-refresh-inventory", action="store_true")
    parser.add_argument("--inventory-only", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--summary-only", action="store_true",
                        help="Rebuild receipt-backed metadata under the original writer lock; no login or API calls.")
    parser.add_argument('--refresh-empty', action='store_true')
    parser.add_argument('--official-activity', type=Path, default=DEFAULT_FUTURES_ACTIVITY)
    parser.add_argument('--prioritize-futures', action='store_true')
    parser.add_argument('--plan-output', type=Path)
    return parser.parse_args()


def _enum_text(value: Any) -> str:
    return str(getattr(value, "value", value) or "").strip()


def _date_value(value: Any) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _info_dict(info: Any) -> dict[str, Any]:
    if hasattr(info, "dict"):
        payload = info.dict()
        if isinstance(payload, dict):
            return payload
    names = (
        "code",
        "name",
        "root",
        "exchange",
        "security_type",
        "begin_date",
        "delivery_date",
        "last_trading_date",
        "delivery_month",
        "strike_price",
        "option_right",
        "expiry_weekday",
        "underlying_kind",
        "underlying_code",
        "quote_ccy",
        "spec_kind",
    )
    return {name: getattr(info, name, None) for name in names}


def _completed_from_calendar(path: Path, *, column: str = "date") -> date | None:
    if not source_is_file(path):
        return None
    today = datetime.now(TAIPEI).date()
    try:
        value = (
            scan_source_parquet(path)
            .select(pl.col(column).cast(pl.Date, strict=False).alias("date"))
            .filter(pl.col("date") <= pl.lit(today))
            .select(pl.col("date").max())
            .collect()
            .item()
        )
    except (OSError, pl.exceptions.PolarsError, ValueError):
        return None
    return value if isinstance(value, date) else None


def latest_completed_session(taifex_calendar: Path, twse_calendar: Path) -> date:
    return latest_completed_futures_session(taifex_calendar)


def select_latest_option_infos(
    infos: Iterable[Any], *, completed_session: date
) -> tuple[list[Any], list[Any]]:
    """Select every strike/right in the nearest weekly and monthly expiries."""

    normalized: list[tuple[Any, dict[str, Any]]] = []
    for info in infos:
        values = _info_dict(info)
        expiry = _date_value(values.get("delivery_date"))
        if expiry is None or expiry <= completed_session:
            continue
        if str(values.get("underlying_code") or "") != "IX0001":
            continue
        normalized.append((info, values))
    monthly_expiries = sorted(
        {
            _date_value(values.get("delivery_date"))
            for _info, values in normalized
            if str(values.get("root") or "").upper() == "TXO"
        }
        - {None}
    )
    weekly_expiries = sorted(
        {
            _date_value(values.get("delivery_date"))
            for _info, values in normalized
            if WEEKLY_OPTION_ROOT_RE.fullmatch(
                str(values.get("root") or "").upper()
            )
        }
        - {None}
    )
    monthly_expiry = monthly_expiries[0] if monthly_expiries else None
    weekly_expiry = weekly_expiries[0] if weekly_expiries else None
    monthly = [
        info
        for info, values in normalized
        if str(values.get("root") or "").upper() == "TXO"
        and _date_value(values.get("delivery_date")) == monthly_expiry
    ]
    weekly = [
        info
        for info, values in normalized
        if WEEKLY_OPTION_ROOT_RE.fullmatch(str(values.get("root") or "").upper())
        and _date_value(values.get("delivery_date")) == weekly_expiry
    ]
    return weekly, monthly


def _history_contract(
    info: Any,
    *,
    collection: str,
    completed_session: date,
    tenor_rank: int | None = None,
) -> HistoryContract | None:
    values = _info_dict(info)
    code = str(values.get("code") or getattr(info, "code", "")).strip()
    security_type = _enum_text(
        values.get("security_type") or getattr(info, "security_type", "")
    ).upper()
    if not code or security_type not in {"OPT", "FUT", "IND"}:
        return None
    if security_type == "IND":
        begin = INDEX_HISTORY_START
        end = completed_session
        asset_class = "index"
    else:
        source_begin = _date_value(values.get("begin_date"))
        last_trading = _date_value(values.get("last_trading_date"))
        query_floor = (OPTION_RESEARCH_QUERY_START
                       if security_type == "OPT" and collection == "all_options"
                       else FOP_HISTORY_START)
        begin = max(source_begin or query_floor, query_floor)
        final = (
            last_trading
            or _date_value(values.get("delivery_date"))
            or completed_session
        )
        end = min(final, completed_session)
        asset_class = "options" if security_type == "OPT" else "futures"
    if begin > end:
        # Preserve a newly listed/currently offered contract even when its
        # first day follows the last completed history session. The inverted
        # query interval is explicitly empty; no future history is requested.
        if (security_type == "IND" or source_begin is None or source_begin <= completed_session
                or (last_trading is not None and last_trading < source_begin)):
            return None
    strike = values.get("strike_price")
    return HistoryContract(
        collection=collection,
        priority=COLLECTION_PRIORITY[collection],
        security_type=security_type,
        asset_class=asset_class,
        code=code,
        root=str(values.get("root") or "").strip().upper(),
        name=str(values.get("name") or code).strip(),
        exchange=_enum_text(values.get("exchange") or getattr(info, "exchange", "")),
        begin_date=begin,
        end_date=end,
        delivery_date=_date_value(values.get("delivery_date")),
        delivery_month=str(values.get("delivery_month") or ""),
        tenor_rank=tenor_rank,
        strike_price=float(strike) if strike is not None else None,
        option_right=_enum_text(values.get("option_right")),
        expiry_weekday=str(values.get("expiry_weekday") or ""),
        source_begin_date=_date_value(values.get("begin_date")),
        last_trading_date=_date_value(values.get("last_trading_date")),
        underlying_kind=_enum_text(values.get("underlying_kind")),
        underlying_code=_enum_text(values.get("underlying_code")),
        quote_ccy=_enum_text(values.get("quote_ccy")),
        spec_kind=_enum_text(values.get("spec_kind")),
    )


def discover_contracts(
    api: Any, *, completed_session: date, option_scope: str = LEGACY_OPTION_SCOPE
) -> list[HistoryContract]:
    if option_scope not in {LEGACY_OPTION_SCOPE, ALL_OPTION_SCOPE}:
        raise ValueError(f"unknown option scope: {option_scope}")
    option_infos: list[Any] = []
    for root_item in api.contracts.option_roots():
        root = str(root_item[0] if isinstance(root_item, (tuple, list)) else root_item)
        root = root.strip().upper()
        if option_scope == LEGACY_OPTION_SCOPE and root != "TXO" and not WEEKLY_OPTION_ROOT_RE.fullmatch(root):
            continue
        try:
            option_infos.extend(api.contracts.options(root))
        except Exception as exc:
            raise RuntimeError(f'option catalog discovery failed for root {root}; inventory preserved') from exc
    rows: list[HistoryContract] = []
    if option_scope == ALL_OPTION_SCOPE:
        option_selections = (("all_options", option_infos),)
    else:
        weekly, monthly = select_latest_option_infos(
            option_infos, completed_session=completed_session
        )
        option_selections = (("latest_weekly_option", weekly), ("latest_monthly_option", monthly))
    for collection, selected in option_selections:
        for info in selected:
            row = _history_contract(info, collection=collection, completed_session=completed_session)
            if row is not None:
                rows.append(row)
    if option_scope == ALL_OPTION_SCOPE and not rows:
        raise RuntimeError("empty all-option catalog; previous inventory preserved")

    futures: list[tuple[Any, dict[str, Any]]] = []
    for root_item in api.contracts.futures_roots():
        root = str(root_item[0] if isinstance(root_item, (tuple, list)) else root_item)
        try:
            chain = api.contracts.futures(root)
        except Exception as exc:
            raise RuntimeError(f'futures catalog discovery failed for root {root}; inventory preserved') from exc
        for info in chain:
            values = _info_dict(info)
            code = str(values.get("code") or "")
            if code.endswith("R1") or code.endswith("R2"):
                continue
            futures.append((info, values))
    ranks: dict[str, dict[str, int]] = {}
    for _info, values in futures:
        root = str(values.get("root") or "")
        delivery = _date_value(values.get("delivery_date")) or date.max
        code = str(values.get("code") or "")
        ranks.setdefault(root, {})[code] = 0
        ranks[root][code] = int(delivery.toordinal())
    rank_values: dict[tuple[str, str], int] = {}
    for root, codes in ranks.items():
        ordered = sorted(codes, key=lambda code: (codes[code], code))
        rank_values.update({(root, code): index + 1 for index, code in enumerate(ordered)})
    for info, values in futures:
        root = str(values.get("root") or "")
        code = str(values.get("code") or "")
        row = _history_contract(
            info,
            collection="exact_futures",
            completed_session=completed_session,
            tenor_rank=rank_values.get((root, code)),
        )
        if row is not None:
            rows.append(row)

    for base in api.contracts.list("IND"):
        try:
            info = api.contracts.info(base) or base
        except Exception:
            info = base
        row = _history_contract(
            info,
            collection="indices",
            completed_session=completed_session,
        )
        if row is not None:
            rows.append(row)
    deduped: dict[tuple[str, str], HistoryContract] = {}
    for row in rows:
        key = row.security_type, row.code
        if option_scope == ALL_OPTION_SCOPE and row.security_type == "OPT" and key in deduped and deduped[key] != row:
            raise RuntimeError(f"conflicting contract catalog entries for {key}; inventory preserved")
        deduped[key] = row
    return sorted(
        deduped.values(),
        key=lambda row: (
            row.priority,
            row.delivery_date or date.max,
            row.root,
            row.strike_price if row.strike_price is not None else float("inf"),
            row.option_right,
            row.code,
        ),
    )


def _contract_record(row: HistoryContract, *, observed_at: str) -> dict[str, Any]:
    return {
        "collection": row.collection,
        "priority": row.priority,
        "security_type": row.security_type,
        "asset_class": row.asset_class,
        "code": row.code,
        "root": row.root,
        "name": row.name,
        "exchange": row.exchange,
        "begin_date": row.begin_date,
        "end_date": row.end_date,
        "has_completed_history": row.begin_date <= row.end_date,
        "source_begin_date": row.source_begin_date,
        "last_trading_date": row.last_trading_date,
        "underlying_kind": row.underlying_kind,
        "underlying_code": row.underlying_code,
        "quote_ccy": row.quote_ccy,
        "spec_kind": row.spec_kind,
        "delivery_date": row.delivery_date,
        "delivery_month": row.delivery_month,
        "tenor_rank": row.tenor_rank,
        "strike_price": row.strike_price,
        "option_right": row.option_right,
        "expiry_weekday": row.expiry_weekday,
        "active_selection": row.active_selection,
        "first_observed_at_utc": observed_at,
        "last_observed_at_utc": observed_at,
    }


def _scope_fingerprint(option_scope: str) -> str:
    return hashlib.sha256(f"{OPTION_SCOPE_VERSION}:{option_scope}".encode()).hexdigest()


def _validate_inventory_scope(root: Path, option_scope: str) -> None:
    if option_scope not in {LEGACY_OPTION_SCOPE, ALL_OPTION_SCOPE}:
        raise ValueError(f"unknown option scope: {option_scope}")
    inventory = root / "inventory" / "contracts.parquet"
    path = root / "inventory" / "manifest.json"
    if not source_is_file(path):
        if source_is_file(inventory):
            raise RuntimeError("existing inventory has no scope manifest; inventory preserved")
        return
    manifest = json.loads(path.read_text(encoding="utf-8"))
    existing_scope = manifest.get("option_scope", LEGACY_OPTION_SCOPE)
    if existing_scope != option_scope:
        raise ValueError(f"inventory option scope {existing_scope} is incompatible with {option_scope}")
    fingerprint = manifest.get("option_scope_fingerprint")
    if fingerprint is not None and fingerprint != _scope_fingerprint(option_scope):
        raise ValueError("inventory option scope fingerprint is incompatible")
    if option_scope == ALL_OPTION_SCOPE and fingerprint is None:
        raise ValueError("all-available inventory is missing its scope fingerprint")


def _write_inventory(
    root: Path, rows: Sequence[HistoryContract], *, completed_session: date,
    option_scope: str = LEGACY_OPTION_SCOPE,
) -> dict[str, Any]:
    _validate_inventory_scope(root, option_scope)
    inventory_dir = root / "inventory"
    inventory_dir.mkdir(parents=True, exist_ok=True)
    observed = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    current_records = [_contract_record(row, observed_at=observed) for row in rows]
    if not current_records:
        raise RuntimeError('empty contract catalog; previous inventory preserved')
    path = inventory_dir / "contracts.parquet"
    previous: dict[tuple[str, str], dict[str, Any]] = {}
    if source_is_file(path):
        for item in read_source_parquet(path).to_dicts():
            item["active_selection"] = False
            item["has_completed_history"] = item["begin_date"] <= item["end_date"]
            previous[(str(item["security_type"]), str(item["code"]))] = item
    for item in current_records:
        key = str(item["security_type"]), str(item["code"])
        prior = previous.get(key)
        if prior is not None:
            item["first_observed_at_utc"] = prior.get("first_observed_at_utc") or observed
            item['begin_date'] = min(item['begin_date'], prior['begin_date'])
            item['end_date'] = max(item['end_date'], prior['end_date'])
            item['has_completed_history'] = item['begin_date'] <= item['end_date']
        previous[key] = item
    merged = sorted(
        previous.values(),
        key=lambda item: (
            not bool(item.get("active_selection")),
            int(item.get("priority") or 99),
            str(item.get("code") or ""),
        ),
    )
    # Old retained rows have no native lifecycle fields. Leave them null;
    # clipped query bounds and delivery dates cannot reconstruct these values.
    date_fields = {"source_begin_date": pl.Date, "last_trading_date": pl.Date}
    frame = pl.DataFrame(merged, infer_schema_length=None, schema_overrides=date_fields)
    from stockagent.data.working_parquet import write_working_parquet
    path = write_working_parquet(path,frame)
    current_path = inventory_dir / "current_contracts.parquet"
    current_path = write_working_parquet(current_path,pl.DataFrame(current_records,infer_schema_length=None,schema_overrides=date_fields))
    by_collection = {
        collection: sum(row.collection == collection for row in rows)
        for collection in COLLECTION_PRIORITY
    }
    option_expiries = {
        collection: sorted(
            {
                row.delivery_date.isoformat()
                for row in rows
                if row.collection == collection and row.delivery_date is not None
            }
        )
        for collection in ("latest_weekly_option", "latest_monthly_option", "all_options")
    }
    manifest = {
        "schema_version": INVENTORY_SCHEMA_VERSION,
        "source": "shioaji_contract_v2",
        "option_scope": option_scope,
        "option_scope_version": OPTION_SCOPE_VERSION,
        "option_scope_fingerprint": _scope_fingerprint(option_scope),
        "generated_at_utc": observed,
        "completed_session": completed_session.isoformat(),
        "current_contracts": len(rows),
        "current_contracts_without_completed_history": sum(row.begin_date > row.end_date for row in rows),
        "retained_contracts": len(merged),
        "by_collection": by_collection,
        "option_expiries": option_expiries,
        "exact_futures_r3_or_later": sum(
            row.collection == "exact_futures" and int(row.tenor_rank or 0) >= 3
            for row in rows
        ),
        "contracts_path": str(path),
        "contracts_sha256": _sha256(path),
        "current_contracts_path": str(current_path),
        "current_contracts_sha256": _sha256(current_path),
        "lifecycle_date_contract": (
            "source_begin_date and last_trading_date are native nullable Contract V2 fields; "
            "begin_date and end_date remain clipped history-query bounds; delivery_date "
            "is not a substitute for last_trading_date; retained metadata is only known "
            "at each row's last_observed_at_utc; active selection is catalog membership, "
            "not proof of trading eligibility; an inverted query interval has no completed history"
        ),
        "retention_contract": (
            "current Contract V2 selections are merged into a stable union; expired "
            "codes are never silently removed"
        ),
        "option_scope_contract": (
            "all_available records every physical option contract returned by current broker roots; "
            "catalog membership and quote currency are a current snapshot, not historical listing, "
            "settlement currency, source coverage or executable-fill proof; its 2011 query floor "
            "is a requested bound and not a promise of broker historical coverage"
        ),
    }
    _atomic_write_json(inventory_dir / "manifest.json", manifest)
    return manifest


def _row_from_record(item: dict[str, Any]) -> HistoryContract:
    return HistoryContract(
        collection=str(item["collection"]),
        priority=int(item["priority"]),
        security_type=str(item["security_type"]),
        asset_class=str(item["asset_class"]),
        code=str(item["code"]),
        root=str(item.get("root") or ""),
        name=str(item.get("name") or item["code"]),
        exchange=str(item.get("exchange") or ""),
        begin_date=_date_value(item.get("begin_date")) or INDEX_HISTORY_START,
        end_date=_date_value(item.get("end_date")) or date.today(),
        delivery_date=_date_value(item.get("delivery_date")),
        delivery_month=str(item.get("delivery_month") or ""),
        tenor_rank=(int(item["tenor_rank"]) if item.get("tenor_rank") is not None else None),
        strike_price=(
            float(item["strike_price"]) if item.get("strike_price") is not None else None
        ),
        option_right=str(item.get("option_right") or ""),
        expiry_weekday=str(item.get("expiry_weekday") or ""),
        active_selection=bool(item.get("active_selection")),
        source_begin_date=_date_value(item.get("source_begin_date")),
        last_trading_date=_date_value(item.get("last_trading_date")),
        underlying_kind=str(item.get("underlying_kind") or ""),
        underlying_code=str(item.get("underlying_code") or ""),
        quote_ccy=str(item.get("quote_ccy") or ""),
        spec_kind=str(item.get("spec_kind") or ""),
    )


def load_inventory(root: Path, *, current_only: bool = False) -> list[HistoryContract]:
    path = root / "inventory" / (
        "current_contracts.parquet" if current_only else "contracts.parquet"
    )
    if not source_is_file(path):
        raise FileNotFoundError(f"historical contract inventory missing: {path}")
    return [_row_from_record(item) for item in read_source_parquet(path).to_dicts()]


def _contract_root(root: Path, row: HistoryContract) -> Path:
    return root / "contracts" / row.asset_class / row.code


def _kbar_paths(root: Path, row: HistoryContract, start: date, end: date) -> tuple[Path, Path]:
    base = _contract_root(root, row) / "kbars" / (
        f"start={start.isoformat()}_end={end.isoformat()}"
    )
    return base / "data.parquet", base / "receipt.json"


def _tick_paths(root: Path, row: HistoryContract, trading_date: date) -> tuple[Path, Path]:
    base = _contract_root(root, row) / "ticks" / (
        f"trading_date={trading_date.isoformat()}"
    )
    return base / "data.parquet", base / "receipt.json"


def _read_receipt(path: Path) -> dict[str, Any] | None:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def _file_signature(path: Path) -> tuple[int, int, int, int, int] | None:
    try:
        stat = path.stat()
    except OSError:
        return None
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


@lru_cache(maxsize=4_096)
def _valid_receipt_at_signature(
    path: Path, data_path: Path, method: str, code: str,
    receipt_signature: tuple[int, int, int, int, int] | None,
    data_signature: tuple[int, int, int, int, int] | None,
) -> dict[str, Any] | None:
    payload = _read_receipt(path)
    if not payload or not (
        payload.get("schema_version") == RECEIPT_SCHEMA_VERSION
        and payload.get("source") == SOURCE
        and payload.get("method") == method
        and payload.get("contract") == code
        and payload.get("status") in {"complete", "source_empty"}
        and payload.get('session_finalized') is not False
    ):
        return None
    partition = (f"start={payload.get('start')}_end={payload.get('end')}" if method == 'kbars'
                 else f"trading_date={payload.get('trading_date')}")
    if data_path.parent.name != partition:
        return None
    if payload.get("status") != "source_empty" and (
        data_signature is None or verified_sha(data_path) != payload.get("sha256")
    ):
        return None
    # An atomic replacement between stat/read/hash is not a reusable proof.
    if _file_signature(path) != receipt_signature or _file_signature(data_path) != data_signature:
        return None
    return payload


def _valid_receipt(path: Path, data_path: Path, *, method: str, code: str) -> dict[str, Any] | None:
    receipt_signature = _file_signature(path)
    if receipt_signature is None:
        return None
    data_signature = _file_signature(data_path)
    try:
        payload = _valid_receipt_at_signature(
            path, data_path, method, code, receipt_signature, data_signature
        )
    except OSError:
        # Concurrent publication is not a valid receipt, nor a reason to abort
        # the entire archive audit. Do not memoize a transient hash failure.
        return None
    return dict(payload) if payload is not None else None


def _naive_wall_clock(ts_ns: int) -> datetime:
    return datetime(1970, 1, 1) + timedelta(microseconds=int(ts_ns) / 1_000)


def _kbar_frame(payload: Any, *, row: HistoryContract) -> tuple[pl.DataFrame, list[date]]:
    values = _payload_dict(payload)
    required = ("ts", "Open", "High", "Low", "Close", "Volume", "Amount")
    missing = [name for name in required if name not in values]
    if missing:
        raise ValueError(f"Shioaji Kbars missing fields for {row.code}: {missing}")
    lengths = {name: len(values[name]) for name in required}
    if len(set(lengths.values())) != 1:
        raise ValueError(f"inconsistent Shioaji Kbar field lengths: {lengths}")
    if not values["ts"]:
        return pl.DataFrame(), []
    timestamps = [int(value) for value in values["ts"]]
    if row.security_type in {"FUT", "OPT"}:
        trading_dates = [taifex_trading_date(_naive_wall_clock(value)) for value in timestamps]
    else:
        trading_dates = [_naive_wall_clock(value).date() for value in timestamps]
    frame = (
        pl.DataFrame({name: values[name] for name in required})
        .with_columns(
            pl.col("ts").cast(pl.Int64),
            pl.col("ts").cast(pl.Datetime("ns")).alias("event_ts"),
            pl.Series("trading_date", trading_dates, dtype=pl.Date),
            pl.lit(row.code).alias("query_contract"),
            pl.lit(row.collection).alias("collection"),
            pl.lit(row.security_type).alias("security_type"),
        )
        .filter(
            (pl.col("trading_date") >= pl.lit(row.begin_date))
            & (pl.col("trading_date") <= pl.lit(row.end_date))
        )
        .sort(["ts"], maintain_order=True)
    )
    bounded_dates = (
        list(frame.get_column("trading_date").unique().sort()) if frame.height else []
    )
    return frame, bounded_dates


def _chunk_receipts(root: Path, row: HistoryContract, *, chunk_days: int) -> Iterable[dict[str, Any]]:
    for start, end in iter_date_chunks(row.begin_date, row.end_date, chunk_days):
        data_path, receipt_path = _kbar_paths(root, row, start, end)
        receipt = _valid_receipt(
            receipt_path, data_path, method="kbars", code=row.code
        )
        if receipt is not None:
            yield receipt


def observed_tick_dates(root: Path, row: HistoryContract, *, chunk_days: int) -> list[date]:
    values: set[date] = set()
    for receipt in _chunk_receipts(root, row, chunk_days=chunk_days):
        for value in receipt.get("observed_trading_dates") or []:
            parsed = _date_value(value)
            if parsed is not None:
                values.add(parsed)
    return sorted(values)


def missing_kbar_activity(receipt: dict[str, Any], start: date, end: date,
                          official_dates: set[date]) -> set[date]:
    observed = {_date_value(value) for value in receipt.get('observed_trading_dates', [])}
    return {day for day in official_dates if start <= day <= end and day not in observed}


def _receipt_needs_query(
    receipt: dict[str, Any] | None, *, refresh_empty: bool,
    positive_activity: bool, missing_activity: bool = False,
) -> bool:
    """One retry predicate for both dispatch and coverage summaries."""

    if receipt is None:
        return True
    if not refresh_empty:
        return False
    if receipt['status'] == 'source_empty':
        return retry_due(receipt, positive_activity=positive_activity)
    return bool(missing_activity and retry_due(
        receipt.get('coverage_retry'), positive_activity=True,
    ))


def _contract_queries_deferred(availability: dict[str, Any] | None, *, refresh_empty: bool) -> bool:
    return bool(refresh_empty and availability
                and availability.get('status') in {'contract_unavailable', 'query_failed'}
                and not retry_due(availability))


def build_tasks(
    root: Path,
    rows: Sequence[HistoryContract],
    *,
    chunk_days: int,
    kbars_only: bool = False,
    refresh_empty: bool = False,
    activity: FuturesActivity | None = None,
) -> list[HistoryTask]:
    tasks: list[HistoryTask] = []
    for row in rows:
        unavailable = _read_receipt(root / 'availability' / f'{row.code}.json')
        if _contract_queries_deferred(unavailable, refresh_empty=refresh_empty):
            continue
        official_dates = (activity or FuturesActivity()).exact_dates(row)
        observed_dates: set[date] = set()
        for start, end in iter_date_chunks(row.begin_date, row.end_date, chunk_days):
            data_path, receipt_path = _kbar_paths(root, row, start, end)
            receipt = _valid_receipt(receipt_path, data_path, method='kbars', code=row.code)
            if receipt is not None and not kbars_only:
                for value in receipt.get('observed_trading_dates') or ():
                    parsed = _date_value(value)
                    if parsed is not None:
                        observed_dates.add(parsed)
            positive = any(start <= day <= end for day in official_dates)
            gaps = bool(receipt and receipt['status'] == 'complete'
                        and missing_kbar_activity(receipt, start, end, official_dates))
            if not _receipt_needs_query(receipt, refresh_empty=refresh_empty,
                                        positive_activity=positive, missing_activity=gaps):
                continue
            tasks.append(
                HistoryTask(
                    row.priority,
                    -end.toordinal(),
                    row.code,
                    0,
                    "kbars",
                    row,
                    start,
                    end,
                )
            )
        if kbars_only:
            continue
        dates = observed_dates | official_dates
        for trading_date in sorted(dates):
            data_path, receipt_path = _tick_paths(root, row, trading_date)
            receipt = _valid_receipt(receipt_path, data_path, method='ticks', code=row.code)
            if not _receipt_needs_query(receipt, refresh_empty=refresh_empty, positive_activity=True):
                continue
            tasks.append(
                HistoryTask(
                    row.priority,
                    -trading_date.toordinal(),
                    row.code,
                    1,
                    "ticks",
                    row,
                    trading_date,
                    trading_date,
                )
            )
    return sorted(
        tasks,
        key=lambda task: (
            task.collection_priority,
            task.end_ordinal_desc,
            task.code,
            task.method_rank,
            task.start,
        ),
    )


def _write_summary(
    root: Path,
    rows: Sequence[HistoryContract],
    *,
    chunk_days: int,
    state: str,
    usage: tuple[int, int] | None,
    progress_path: Path,
    persist: bool = True,
    kbars_only: bool = False,
    refresh_empty: bool = False,
    activity: FuturesActivity | None = None,
    on_progress: Callable[[], None] | None = None,
) -> dict[str, Any]:
    collection_rows: dict[str, dict[str, Any]] = {}
    tick_days: dict[str, set[date]] = {}
    tick_symbols: dict[str, set[str]] = {}
    kbar_days: dict[str, set[date]] = {}
    kbar_symbols: dict[str, set[str]] = {}
    kbar_unknown_dates: dict[str, int] = {}
    totals = {
        "contracts": 0,
        "kbar_chunks": 0,
        "resolved_kbar_chunks": 0,
        "kbar_rows": 0,
        "tick_dates": 0,
        "resolved_tick_dates": 0,
        "tick_rows": 0,
        "stored_bytes": 0,
    }
    completed_contracts = 0
    source_empty_queries = positive_empty_queries = unavailable_contracts = failed_contracts = 0
    partial_kbar_chunks = missing_kbar_dates = 0
    pending_queries = 0
    last_heartbeat = 0.0
    for row in rows:
        if on_progress is not None and time.monotonic()-last_heartbeat >= 2:
            on_progress()
            last_heartbeat = time.monotonic()
        official_dates = (activity or FuturesActivity()).exact_dates(row)
        availability = _read_receipt(root / 'availability' / f'{row.code}.json') or {}
        queries_deferred = _contract_queries_deferred(availability, refresh_empty=refresh_empty)
        unavailable_contracts += availability.get('status') == 'contract_unavailable'
        failed_contracts += availability.get('status') == 'query_failed'
        bucket = collection_rows.setdefault(
            row.collection,
            {
                "contracts": 0,
                "complete_contracts": 0,
                "kbar_chunks": 0,
                "resolved_kbar_chunks": 0,
                "kbar_rows": 0,
                "tick_dates": 0,
                "resolved_tick_dates": 0,
                "tick_rows": 0,
                "stored_bytes": 0,
            },
        )
        bucket["contracts"] += 1
        contract_kbar_total = 0
        contract_kbar_resolved = 0
        observed_dates: set[date] = set()
        for start, end in iter_date_chunks(row.begin_date, row.end_date, chunk_days):
            contract_kbar_total += 1
            data_path, receipt_path = _kbar_paths(root, row, start, end)
            receipt = _valid_receipt(
                receipt_path, data_path, method="kbars", code=row.code
            )
            positive = any(start <= day <= end for day in official_dates)
            gaps = missing_kbar_activity(receipt, start, end, official_dates) if receipt else set()
            if not queries_deferred and _receipt_needs_query(
                receipt, refresh_empty=refresh_empty, positive_activity=positive,
                missing_activity=bool(gaps and receipt['status'] == 'complete'),
            ):
                pending_queries += 1
            if receipt is not None:
                contract_kbar_resolved += 1
                bucket["kbar_rows"] += int(receipt.get("rows") or 0)
                bucket["stored_bytes"] += int(receipt.get("size") or 0)
                missing_kbar_dates += len(gaps)
                partial_kbar_chunks += bool(gaps and receipt['status'] == 'complete')
                if receipt['status'] == 'complete' and int(receipt.get('rows') or 0) > 0:
                    actual_days = {_date_value(value) for value in receipt.get('observed_trading_dates') or ()}
                    actual_days.discard(None)
                    if not actual_days:
                        kbar_unknown_dates[row.collection] = kbar_unknown_dates.get(row.collection, 0) + 1
                    kbar_days.setdefault(row.collection, set()).update(actual_days)
                    kbar_symbols.setdefault(row.collection, set()).add(row.code)
                if receipt['status'] == 'source_empty':
                    source_empty_queries += 1
                    positive_empty_queries += positive
                if not kbars_only:
                    for value in receipt.get('observed_trading_dates') or ():
                        parsed = _date_value(value)
                        if parsed is not None:
                            observed_dates.add(parsed)
        # These dates have already passed the receipt, SHA and file-signature
        # gates above. Do not revisit the entire KBar tree to rediscover them.
        dates = [] if kbars_only else sorted(observed_dates | official_dates)
        resolved_ticks = 0
        for trading_date in dates:
            data_path, receipt_path = _tick_paths(root, row, trading_date)
            receipt = _valid_receipt(
                receipt_path, data_path, method="ticks", code=row.code
            )
            if not queries_deferred and _receipt_needs_query(
                receipt, refresh_empty=refresh_empty, positive_activity=True,
            ):
                pending_queries += 1
            if receipt is not None:
                resolved_ticks += 1
                bucket["tick_rows"] += int(receipt.get("rows") or 0)
                bucket["stored_bytes"] += int(receipt.get("size") or 0)
                if receipt.get('status') == 'complete' and int(receipt.get('rows') or 0) > 0:
                    tick_days.setdefault(row.collection, set()).add(trading_date)
                    tick_symbols.setdefault(row.collection, set()).add(row.code)
                if receipt['status'] == 'source_empty':
                    source_empty_queries += 1
                    positive_empty_queries += 1
        bucket["kbar_chunks"] += contract_kbar_total
        bucket["resolved_kbar_chunks"] += contract_kbar_resolved
        bucket["tick_dates"] += len(dates)
        bucket["resolved_tick_dates"] += resolved_ticks
        if contract_kbar_resolved == contract_kbar_total and resolved_ticks == len(dates):
            bucket["complete_contracts"] += 1
            completed_contracts += 1
    for bucket in collection_rows.values():
        for key in totals:
            if key in bucket:
                totals[key] += int(bucket[key])
    # tick_dates is an additive contract-day target count. These separate
    # statistics describe the union of actual nonempty, verified Tick dates.
    for collection, bucket in collection_rows.items():
        actual_kbars = kbar_days.get(collection, set())
        bucket.update(kbar_data_days=len(actual_kbars) if not kbar_unknown_dates.get(collection) else None,
                      kbar_known_data_days=len(actual_kbars),
                      kbar_unknown_date_chunks=kbar_unknown_dates.get(collection, 0),
                      kbar_first_data_date=min(actual_kbars).isoformat() if actual_kbars else None,
                      kbar_last_data_date=max(actual_kbars).isoformat() if actual_kbars else None,
                      kbar_symbols_with_data=len(kbar_symbols.get(collection, set())))
        actual = tick_days.get(collection, set())
        bucket.update(tick_data_days=len(actual) if not kbars_only else None,
                      tick_first_data_date=min(actual).isoformat() if actual else None,
                      tick_last_data_date=max(actual).isoformat() if actual else None,
                      tick_symbols_with_data=len(tick_symbols.get(collection, set())) if not kbars_only else None)
    all_tick_days = set().union(*tick_days.values()) if tick_days else set()
    unresolved = totals['kbar_chunks'] - totals['resolved_kbar_chunks'] + totals['tick_dates'] - totals['resolved_tick_dates']
    final_state = state if pending_queries else ('waiting_source' if unresolved or positive_empty_queries or missing_kbar_dates or failed_contracts else 'complete')
    payload = {
        "schema_version": SUMMARY_SCHEMA_VERSION,
        "source": SOURCE,
        "methods": ["kbars"] if kbars_only else ["kbars", "ticks"],
        "written_at_utc": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "state": final_state,
        'query_receipt_state': 'complete' if not unresolved else 'partial',
        'source_empty_queries': source_empty_queries,
        'positive_activity_empty_queries': positive_empty_queries,
        'partial_kbar_chunks': partial_kbar_chunks,
        'official_activity_missing_kbar_dates': missing_kbar_dates,
        'provider_unavailable_contracts': unavailable_contracts,
        'failed_contracts': failed_contracts,
        'coverage_state': 'source_gaps' if positive_empty_queries or missing_kbar_dates or unresolved or failed_contracts or unavailable_contracts else ('empty_replies_present' if source_empty_queries else 'observed_data'),
        'completed_session': max((row.end_date for row in rows), default=date.today()).isoformat(),
        'official_activity': (activity or FuturesActivity()).provenance,
        **totals,
        "tick_data_days": len(all_tick_days) if not kbars_only else None,
        "tick_first_data_date": min(all_tick_days).isoformat() if all_tick_days else None,
        "tick_last_data_date": max(all_tick_days).isoformat() if all_tick_days else None,
        "complete_contracts": completed_contracts,
        "pending_queries": pending_queries,
        "tick_target_universe_finalized": bool(
            not kbars_only and totals["resolved_kbar_chunks"] == totals["kbar_chunks"]
        ),
        "by_collection": collection_rows,
        "traffic_used_bytes": usage[0] if usage else None,
        "traffic_limit_bytes": usage[1] if usage else None,
        "max_traffic_fraction": HISTORICAL_MAX_TRAFFIC_FRACTION,
        "progress_path": str(progress_path),
        "completeness_contract": (
            "Only receipt-verified one-minute KBar chunks are required; no Tick coverage is claimed"
            if kbars_only else "KBar chunks are complete/source_empty receipts; Tick targets are the "
            "union of trading dates observed by those verified KBar chunks, and each "
            "target requires its own complete/source_empty Tick receipt; futures targets also "
            "include official positive-volume dates matched by root and expiry. Empty replies "
            "expire under the repair policy and are not evidence of no trading."
        ),
        "historical_depth_contract": (
            "KBars only; no quote depth is claimed" if kbars_only else
            "historical ticks contain only the one best bid/ask attached to each trade; "
            "historical five-level books are not claimed"
        ),
        "no_data_fabricated": True,
    }
    if persist:
        _atomic_write_json(root / ("summary_kbars.json" if kbars_only else "summary.json"), payload)
    return payload


def _needs_intermediate_summary(
    completed_queries: int, *, max_queries: int, pending_tasks: bool
) -> bool:
    """Bound full-tree audits; per-query progress remains available meanwhile."""

    return (
        pending_tasks
        and not max_queries
        and (completed_queries == 1 or completed_queries % 250 == 0)
    )


def _query_with_retries(
    call,
    *,
    retries: int,
    retry_backoff: float,
) -> Any:
    last_error: BaseException | None = None
    for attempt in range(max(0, retries) + 1):
        try:
            return call()
        except Exception as exc:  # Interrupts and process exits must not be retried.
            if isinstance(exc, (TrafficBudgetReached, TrafficUsageUnavailable, HistoricalWindowReached)) or getattr(exc, 'code', None) == 451:
                raise
            last_error = exc
            if attempt >= max(0, retries):
                raise
            time.sleep(max(0.0, retry_backoff) * (2**attempt))
    assert last_error is not None
    raise last_error


def _query_task(
    api: Any,
    task: HistoryTask,
    *,
    output_root: Path,
    timeout_ms: int,
    retries: int,
    retry_backoff: float,
    rate_limiter: SharedRateLimiter,
    kbars_only: bool = False,
    activity: FuturesActivity | None = None,
    max_traffic_fraction: float | None = None,
    allow_market_hours: bool = True,
    allow_archived_contract: bool = False,
    observe_traffic=None,
) -> tuple[dict[str, Any], list[HistoryTask]]:
    if kbars_only and task.method != "kbars":
        raise ValueError("KBar-only collection cannot execute a tick task")
    row = task.contract
    official_dates = (activity or FuturesActivity()).exact_dates(row)
    contract = api.contracts.get(row.code)
    archived_lookup = contract is None
    if contract is None and allow_archived_contract:
        # Historical-only opt-in for a dated physical contract from an audited
        # official inventory. The current trading catalog is not an archive.
        # A backend empty/error response remains missing source, never success.
        if (row.collection != 'exact_futures' or row.security_type != 'FUT'
                or row.exchange != 'TAIFEX' or not re.fullmatch(r'\d{6}', row.delivery_month)
                or not 1 <= int(row.delivery_month[4:]) <= 12
                or row.code != row.root + 'ABCDEFGHIJKL'[int(row.delivery_month[4:]) - 1] + row.delivery_month[3]
                or not 0 <= int(row.delivery_month[:4]) - task.start.year <= 1):
            raise ValueError('invalid archived physical futures identity')
        import shioaji as sj
        contract = sj.BaseContract(security_type='FUT', exchange='TAIFEX', code=row.code)
    if contract is None:
        raise LookupError(f"contract_not_in_current_catalog:{row.security_type}:{row.code}")
    started = datetime.now(UTC)
    samples = {}

    def quota_pair(usage):
        return (usage["used_bytes"], usage["limit_bytes"]) if usage is not None else None

    def admit(usage):
        if not allow_market_hours and historical_query_is_protected():
            raise HistoricalWindowReached('history query entered the live-priority window')
        if max_traffic_fraction is not None:
            _admit_traffic_budget(quota_pair(usage), max_fraction=max_traffic_fraction)
        rate_limiter.wait()
        if not allow_market_hours and historical_query_is_protected():
            raise HistoricalWindowReached('history query entered the live-priority window')

    def verify_reply(*, empty: bool):
        sample = quota_pair(samples.get("after"))
        if empty and max_traffic_fraction is not None:
            # An exhausted upstream may return an empty response. Use the
            # observation already taken immediately after that very response.
            sample = (_admit_traffic_budget(sample, max_fraction=max_traffic_fraction)
                      if sample is not None else _check_traffic_budget(api, max_fraction=max_traffic_fraction))
        if observe_traffic is not None:
            observe_traffic(sample or quota_pair(samples.get("before")))

    if task.method == "kbars":
        def call_kbars():
            with shioaji_query(
                api,
                consumer="historical_market_data_backfill",
                method="kbars",
                asset_class=row.asset_class,
                admit_usage=admit,
                usage_samples=samples,
                details={
                    "contract": row.code,
                    "start": task.start.isoformat(),
                    "end": task.end.isoformat(),
                },
            ) as set_result:
                payload = api.kbars(
                    contract=contract,
                    start=task.start.isoformat(),
                    end=task.end.isoformat(),
                    timeout=int(timeout_ms),
                )
                set_result(getattr(payload, "ts", []))
                return payload

        payload = _query_with_retries(
            call_kbars, retries=retries, retry_backoff=retry_backoff
        )
        frame, trading_dates = _kbar_frame(payload, row=row)
        data_path, receipt_path = _kbar_paths(
            output_root, row, task.start, task.end
        )
        verify_reply(empty=not frame.height)
        previous = _read_receipt(receipt_path)
        response_rows = frame.height
        previous_valid = _valid_receipt(receipt_path, data_path, method='kbars', code=row.code)
        if previous_valid and previous_valid['status'] == 'complete':
            # A partial/empty retry cannot discard previously verified minutes.
            preserved = read_source_parquet(data_path)
            frame = (pl.concat([preserved, frame], how='diagonal_relaxed')
                     .unique(subset=['ts'], keep='last', maintain_order=True).sort('ts')) if frame.height else preserved
            trading_dates = list(frame.get_column('trading_date').unique().sort())
        gaps = {day for day in official_dates if task.start <= day <= task.end} - set(trading_dates)
        output = (
            _write_parquet_atomic(frame, data_path) if frame.height else {}
        )
        receipt = {
            "schema_version": RECEIPT_SCHEMA_VERSION,
            "source": SOURCE,
            "status": "complete" if frame.height else "source_empty",
            "method": "kbars",
            "contract": row.code,
            "security_type": row.security_type,
            "collection": row.collection,
            "contract_resolution": "archived_physical_contract" if archived_lookup else "current_catalog",
            "physical_contract": f"{row.root}:{row.delivery_month}" if row.delivery_month else None,
            "start": task.start.isoformat(),
            "end": task.end.isoformat(),
            "rows": frame.height,
            "observed_trading_dates": [value.isoformat() for value in trading_dates],
            "started_at_utc": started.isoformat().replace("+00:00", "Z"),
            "finished_at_utc": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            **output,
            **retry_metadata(previous, empty=not frame.height,
                             positive_activity=any(task.start <= day <= task.end for day in official_dates)),
            'latest_response_rows': response_rows,
            'merged_previous_sha256': previous_valid.get('sha256') if previous_valid else None,
            'official_activity_missing_dates': [str(day) for day in sorted(gaps)],
            'coverage_retry': {'status': 'source_gaps' if gaps else 'complete',
                               **retry_metadata((previous or {}).get('coverage_retry'), empty=bool(gaps), positive_activity=True)},
            'session_finalized': futures_date_is_closed(task.end),
        }
        _atomic_write_json(receipt_path, receipt)
        added: list[HistoryTask] = []
        if kbars_only:
            return receipt, added
        for trading_date in trading_dates:
            tick_data, tick_receipt = _tick_paths(output_root, row, trading_date)
            if _valid_receipt(
                tick_receipt, tick_data, method="ticks", code=row.code
            ):
                continue
            added.append(
                HistoryTask(
                    row.priority,
                    -trading_date.toordinal(),
                    row.code,
                    1,
                    "ticks",
                    row,
                    trading_date,
                    trading_date,
                )
            )
        return receipt, added

    def call_ticks():
        with shioaji_query(
            api,
            consumer="historical_market_data_backfill",
            method="ticks",
            asset_class=row.asset_class,
            admit_usage=admit,
            usage_samples=samples,
            details={"contract": row.code, "date": task.start.isoformat()},
        ) as set_result:
            payload = api.ticks(
                contract=contract,
                date=task.start.isoformat(),
                timeout=int(timeout_ms),
            )
            set_result(getattr(payload, "ts", []))
            return payload

    payload = _query_with_retries(
        call_ticks, retries=retries, retry_backoff=retry_backoff
    )
    from downloader.download_shioaji_tx_futures_ticks import _ticks_frame

    frame, source_order_monotonic = _ticks_frame(
        payload, trading_date=task.start, contract_code=row.code
    )
    if frame.height:
        frame = frame.with_columns(
            pl.lit(row.collection).alias("collection"),
            pl.lit(row.security_type).alias("security_type"),
        )
    data_path, receipt_path = _tick_paths(output_root, row, task.start)
    verify_reply(empty=not frame.height)
    previous = _read_receipt(receipt_path)
    output = _write_parquet_atomic(frame, data_path) if frame.height else {}
    receipt = {
        "schema_version": RECEIPT_SCHEMA_VERSION,
        "source": SOURCE,
        "status": "complete" if frame.height else "source_empty",
        "method": "ticks",
        "contract": row.code,
        "security_type": row.security_type,
        "collection": row.collection,
        "trading_date": task.start.isoformat(),
        "rows": frame.height,
        "source_order_monotonic": source_order_monotonic,
        "quote_depth": 1,
        "started_at_utc": started.isoformat().replace("+00:00", "Z"),
        "finished_at_utc": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        **output,
        **retry_metadata(previous, empty=not frame.height, positive_activity=True),
        'session_finalized': futures_date_is_closed(task.end),
    }
    _atomic_write_json(receipt_path, receipt)
    return receipt, []


def main() -> int:
    args = parse_args()
    if not 1 <= int(args.chunk_days) <= MAX_KBAR_QUERY_DAYS:
        raise ValueError(f"--chunk-days must be within 1..{MAX_KBAR_QUERY_DAYS}")
    if not 0.0 < float(args.max_traffic_fraction) <= HISTORICAL_MAX_TRAFFIC_FRACTION:
        raise ValueError(
            f"--max-traffic-fraction must be within (0, {HISTORICAL_MAX_TRAFFIC_FRACTION}]"
        )
    if args.max_queries < 0 or args.timeout_ms < 1 or args.retries < 0:
        raise ValueError("query limits, timeout, and retries must be non-negative")
    scope_collections = ALL_OPTION_COLLECTIONS if args.option_scope == ALL_OPTION_SCOPE else DEFAULT_COLLECTIONS
    collections = {
        value.strip()
        for value in str(args.collections or ",".join(scope_collections)).split(",")
        if value.strip()
    }
    unknown = collections - set(scope_collections)
    if unknown:
        raise ValueError(f"collections incompatible with option scope: {sorted(unknown)}")
    _validate_inventory_scope(args.output_dir, args.option_scope)
    selected_codes = {
        value.strip().upper()
        for value in str(args.contract_codes).split(",")
        if value.strip()
    }
    def selected_rows():
        selected = [row for row in load_inventory(args.output_dir)
                    if row.collection in collections and (not selected_codes or row.code in selected_codes)]
        if args.prioritize_futures:
            selected = [replace(row, priority=-1) if row.collection == 'exact_futures' else row for row in selected]
        return selected

    def official_activity(rows):
        if not args.refresh_empty or not rows:
            return FuturesActivity()
        return load_futures_activity(args.official_activity,
                                     start=min(row.begin_date for row in rows),
                                     end=max(row.end_date for row in rows))

    if args.summary_only:
        if selected_codes or collections != set(scope_collections) or args.kbars_only or args.dry_run:
            raise ValueError('--summary-only requires the full existing inventory and Tick scope')
        with (args.output_dir / 'download.lock').open('a+b') as summary_lock:
            fcntl.flock(summary_lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            previous = _read_receipt(args.output_dir / 'summary.json') or {}
            used, limit = previous.get('traffic_used_bytes'), previous.get('traffic_limit_bytes')
            rows = selected_rows()
            if not rows:
                raise ValueError('--summary-only requires a nonempty existing inventory')
            summary = _write_summary(args.output_dir, rows, chunk_days=args.chunk_days,
                                     state=previous.get('state', 'observed'),
                                     usage=(used, limit) if used is not None and limit is not None else None,
                                     progress_path=args.output_dir / 'progress.json',
                                     refresh_empty=args.refresh_empty, activity=official_activity(rows))
        print(json.dumps({key: summary[key] for key in ('state', 'tick_rows', 'tick_data_days',
                                                       'tick_first_data_date', 'tick_last_data_date')}))
        return 0

    if args.dry_run:
        rows = selected_rows()
        activity = official_activity(rows)
        summary = _write_summary(args.output_dir, rows, chunk_days=args.chunk_days,
                                 state='planned', usage=None, progress_path=args.output_dir / 'progress.json',
                                 persist=False, kbars_only=args.kbars_only,
                                 refresh_empty=args.refresh_empty, activity=activity)
        if args.plan_output:
            _atomic_write_json(args.plan_output, summary)
        print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
        return 0
    if historical_query_is_protected() and not args.allow_market_hours:
        print("[shioaji-history] state=waiting_market protected=07:45-14:31")
        return MARKET_WINDOW_EXIT
    args.output_dir.mkdir(parents=True, exist_ok=True)
    lock = (args.output_dir / "download.lock").open("a+b")
    try:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        print("[shioaji-history] state=already_running")
        return 0

    import shioaji as sj

    key = os.environ.get("SHIOAJI_API_KEY", "").strip()
    secret = os.environ.get("SHIOAJI_SECRET_KEY", "").strip()
    if not key or not secret:
        raise RuntimeError("SHIOAJI_API_KEY and SHIOAJI_SECRET_KEY are required")
    api = sj.Shioaji(simulation=bool(args.simulation))
    logged_in = False
    progress_path = args.output_dir / ("progress_kbars.json" if args.kbars_only else "progress.json")
    usage: tuple[int, int] | None = None
    try:
        api.set_event_callback(lambda *_args: None)
        try:
            api.login(api_key=key, secret_key=secret, subscribe_trade=False)
        except Exception as exc:
            if getattr(exc, "code", None) == 451 or "Too Many Connections" in str(exc):
                print("[shioaji-history] state=waiting_connection_capacity code=451")
                return CONNECTION_CAPACITY_EXIT
            raise
        logged_in = True
        if not args.inventory_only:
            try:
                usage = _check_traffic_budget(api, max_fraction=float(args.max_traffic_fraction))
            except (TrafficBudgetReached, TrafficUsageUnavailable) as exc:
                exhausted = isinstance(exc, TrafficBudgetReached)
                state = "waiting_traffic" if exhausted else "waiting_traffic_sample"
                path = args.output_dir / ("summary_kbars.json" if args.kbars_only else "summary.json")
                previous = _read_receipt(path)
                receipt = {
                    "state": state,
                    "traffic_used_bytes": exc.usage[0] if exhausted else None,
                    "traffic_limit_bytes": exc.usage[1] if exhausted else None,
                    "traffic_observed_at_utc": utc_stamp(),
                }
                # Retain the date and coverage from the last full proof. An
                # admission veto cannot add coverage, and needs no tree scan.
                if previous and previous.get("source") == SOURCE:
                    _atomic_write_json(path, {**previous, **receipt})
                else:
                    _atomic_write_json(args.output_dir / "acquisition_admission.json",
                                       {"source": SOURCE, **receipt})
                print("[shioaji-history] admission " + json.dumps(receipt, sort_keys=True), flush=True)
                return TRAFFIC_BUDGET_EXIT if exhausted else TRAFFIC_SAMPLE_EXIT
        completed_session = latest_completed_session(
            args.taifex_calendar, args.twse_calendar
        )
        if not args.no_refresh_inventory:
            inventory = discover_contracts(
                api, completed_session=completed_session, option_scope=args.option_scope
            )
            manifest = _write_inventory(
                args.output_dir, inventory, completed_session=completed_session,
                option_scope=args.option_scope,
            )
            print(
                "[shioaji-history] inventory "
                f"current={manifest['current_contracts']} "
                f"weekly={manifest['by_collection']['latest_weekly_option']} "
                f"monthly={manifest['by_collection']['latest_monthly_option']} "
                f"all_options={manifest['by_collection']['all_options']} "
                f"exact_futures={manifest['by_collection']['exact_futures']} "
                f"indices={manifest['by_collection']['indices']}",
                flush=True,
            )
        if args.inventory_only:
            return 0
        rows = selected_rows()
        activity = official_activity(rows)
        tasks = build_tasks(
            args.output_dir, rows, chunk_days=int(args.chunk_days), kbars_only=args.kbars_only,
            refresh_empty=args.refresh_empty, activity=activity,
        )
        if args.dry_run:
            summary = _write_summary(
                args.output_dir,
                rows,
                chunk_days=int(args.chunk_days),
                state="planned",
                usage=None,
                progress_path=progress_path,
                persist=False,
                kbars_only=args.kbars_only,
                refresh_empty=args.refresh_empty,
                activity=activity,
            )
            print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
            return 0
        progress = PersistentProgress(
            progress_path,
            label="Shioaji option, exact-future, and index historical data",
            total=len(tasks),
            unit="API query receipts",
            basis=(
                "Receipt-verified one-minute KBar chunks only" if args.kbars_only else
                ("exact futures first; " if args.prioritize_futures else "weekly, monthly, exact futures, indices; ")
                + "newest chunks first; Tick dates use verified KBars and official root/expiry activity"
            ),
        )
        heap = [task.heap_key() for task in tasks]
        heapq.heapify(heap)
        scheduled = {
            (task.method, task.code, task.start, task.end) for task in tasks
        }
        request_interval = resolve_request_interval(
            "shioaji_quote_query", args.request_interval
        )
        rate_limiter = SharedRateLimiter(
            request_interval, name="shioaji_quote_query"
        )
        print(
            "[shioaji-history] "
            f"{describe_rate_limit('shioaji_quote_query', request_interval)} "
            f"pending={len(tasks)} contracts={len(rows)} "
            "summary_strategy=single_pass_receipt_v1",
            flush=True,
        )
        completed_queries = 0
        unavailable_codes = set()
        observed_available = set()
        consecutive_failures = 0
        state = "running"

        def observe_traffic(sample):
            nonlocal usage
            usage = sample

        while heap and (not args.max_queries or completed_queries < args.max_queries):
            if historical_query_is_protected() and not args.allow_market_hours:
                state = "waiting_market"
                break
            *_key, task = heapq.heappop(heap)
            if task.code in unavailable_codes:
                continue
            try:
                receipt, added = _query_task(
                    api,
                    task,
                    output_root=args.output_dir,
                    timeout_ms=int(args.timeout_ms),
                    retries=int(args.retries),
                    retry_backoff=float(args.retry_backoff),
                    rate_limiter=rate_limiter,
                    kbars_only=args.kbars_only,
                    activity=activity, max_traffic_fraction=float(args.max_traffic_fraction),
                    allow_market_hours=args.allow_market_hours,
                    observe_traffic=observe_traffic,
                )
            except HistoricalWindowReached:
                state = 'waiting_market'
                break
            except TrafficBudgetReached as exc:
                state = 'waiting_traffic'
                usage = exc.usage
                break
            except TrafficUsageUnavailable:
                state = 'waiting_traffic_sample'
                usage = None
                break
            except LookupError as exc:
                # Retained expired catalog rows remain explicit unresolved gaps.
                progress.update(
                    f"{task.contract.collection}:{task.code}:{task.method}",
                    "contract_unavailable",
                )
                unavailable_codes.add(task.code)
                path = args.output_dir / 'availability' / f'{task.code}.json'
                previous = _read_receipt(path)
                _atomic_write_json(path, {'status':'contract_unavailable', 'contract':task.code,
                                         'reason':'shioaji_contract_catalog_missing',
                                         **retry_metadata(previous, empty=True, positive_activity=True)})
                print(f"[shioaji-history] status=contract_unavailable contract={task.code}")
                continue
            except Exception as exc:
                if getattr(exc, 'code', None) == 451:
                    state = 'waiting_connection_capacity'
                    break
                unavailable_codes.add(task.code)
                consecutive_failures += 1
                _atomic_write_json(args.output_dir / 'availability' / f'{task.code}.json',
                                   {'status':'query_failed', 'contract':task.code,
                                    'error_type':type(exc).__name__, 'checked_at_utc':utc_stamp(),
                                    'next_retry_at_utc':utc_stamp(datetime.now(UTC) + timedelta(hours=1))})
                print(f'[shioaji-history] status=query_failed contract={task.code} error_type={type(exc).__name__}', flush=True)
                if consecutive_failures >= 3:
                    state = 'waiting_source'
                    break
                continue
            consecutive_failures = 0
            if task.code not in observed_available:
                _atomic_write_json(args.output_dir / 'availability' / f'{task.code}.json',
                                   {'status':'available', 'contract':task.code, 'checked_at_utc':utc_stamp()})
                observed_available.add(task.code)
            completed_queries += 1
            for new_task in added:
                identity = (
                    new_task.method,
                    new_task.code,
                    new_task.start,
                    new_task.end,
                )
                if identity in scheduled:
                    continue
                scheduled.add(identity)
                heapq.heappush(heap, new_task.heap_key())
                progress.total += 1
            progress.update(
                f"{task.contract.collection}:{task.code}:{task.method}",
                str(receipt["status"]),
            )
            # The full receipt audit is O(total targets).  Progress JSON is
            # already refreshed per query, so audit the canonical summary at a
            # bounded cadence instead of turning every few API responses into
            # a 100k+ filesystem scan.
            if _needs_intermediate_summary(
                completed_queries, max_queries=args.max_queries, pending_tasks=bool(heap)
            ):
                summary_started = time.perf_counter()
                _write_summary(
                    args.output_dir,
                    rows,
                    chunk_days=int(args.chunk_days),
                    state=state,
                    usage=usage,
                    progress_path=progress_path,
                    kbars_only=args.kbars_only,
                    refresh_empty=args.refresh_empty, activity=activity,
                )
                print(
                    f"[shioaji-history] summary_audit query={completed_queries} "
                    f"kind=intermediate coverage_passes=1 elapsed_seconds={time.perf_counter() - summary_started:.3f}",
                    flush=True,
                )
            print(
                f"[shioaji-history] query={completed_queries} "
                f"collection={task.contract.collection} contract={task.code} "
                f"method={task.method} range={task.start}..{task.end} "
                f"status={receipt['status']} rows={int(receipt.get('rows') or 0):,} "
                f"traffic={usage[0]:,}/{usage[1]:,}",
                flush=True,
            )
        # No provider call follows this point. Keep the output owner, but do
        # not hold an authenticated account/history fence during a full-tree
        # receipt audit. Logout failure deliberately does not release it.
        if logged_in:
            api.logout()
            logged_in = False
            from downloader.shioaji_history_repair import release_history_slot_after_logout
            release_history_slot_after_logout(logout_complete=True)
        summary_started = time.perf_counter()
        summary = _write_summary(
            args.output_dir,
            rows,
            chunk_days=int(args.chunk_days),
            state=state,
            usage=usage,
            progress_path=progress_path,
            kbars_only=args.kbars_only,
            refresh_empty=args.refresh_empty, activity=activity,
            on_progress=lambda: progress.heartbeat('source_receipt_audit'),
        )
        print(
            f"[shioaji-history] summary_audit query={completed_queries} "
            f"kind=final coverage_passes=1 elapsed_seconds={time.perf_counter() - summary_started:.3f}",
            flush=True,
        )
        final_state = str(summary["state"])
        progress.finish(
            state="complete" if final_state == "complete" else final_state,
            require_exact=final_state == "complete",
            phase=final_state,
        )
        print(json.dumps(summary, ensure_ascii=False, sort_keys=True), flush=True)
        if final_state == "waiting_traffic":
            return TRAFFIC_BUDGET_EXIT
        if final_state == "waiting_traffic_sample":
            return TRAFFIC_SAMPLE_EXIT
        if final_state == "waiting_market":
            return MARKET_WINDOW_EXIT
        if final_state == 'waiting_connection_capacity':
            return CONNECTION_CAPACITY_EXIT
        return 0
    finally:
        if logged_in:
            try:
                api.logout()
            except Exception:
                pass
        lock.close()


if __name__ == "__main__":
    raise SystemExit(main())
