"""Offline evidence for Binance one-minute quarantine rows, without archive or file I/O."""

from __future__ import annotations

from calendar import monthrange
from collections import Counter
from collections.abc import Callable, Iterable
from datetime import date, datetime, timedelta
from hashlib import sha256
import json
import re

__all__ = ["assess_repairs"]

_PREFIX = {"spot": "data/spot", "um": "data/futures/um", "cm": "data/futures/cm"}
_MARKET = {v: k for k, v in _PREFIX.items()}
_REPAIR = "quarantined_repair_required"
_INVALID = "quarantined_source_invalid"
_MAX_MONTHS = 8192
_MAX_ISSUES = 16384


def _need(condition):
    if not condition:
        raise ValueError("invalid Binance repair evidence")


def _identity(market, symbol, month):
    _need(type(market) is str and market in _PREFIX)
    _need(
        type(symbol) is str
        and 0 < len(symbol) <= 256
        and symbol.isprintable()
        and symbol.strip() == symbol
        and symbol not in (".", "..")
        and not re.search(r"[/\\:]", symbol)
    )
    _need(market == "spot" or re.search(r"_[0-9]{6}\Z", symbol))
    _need(type(month) is str and re.fullmatch(r"[0-9]{4}-[0-9]{2}", month))
    _need(1 <= int(month[:4]) and 1 <= int(month[-2:]) <= 12)
    return market, symbol, month


def _key(identity, day=0):
    market, symbol, month = identity
    grain = "daily" if day else "monthly"
    period = f"{month}-{day:02d}" if day else month
    return f"{_PREFIX[market]}/{grain}/klines/{symbol}/1m/{symbol}-1m-{period}.zip"


def _issue_key(key):
    _need(type(key) is str and 0 < len(key) <= 1024)
    parts = key.rsplit("/", 5)
    _need(len(parts) == 6)
    prefix, grain, _, symbol, _, leaf = parts
    _need(prefix in _MARKET and grain in ("daily", "monthly"))
    period = leaf[len(symbol) + 4 : -4]
    identity = _identity(_MARKET[prefix], symbol, period[:7])
    day = 0
    if grain == "daily":
        _need(re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", period))
        try:
            day = date.fromisoformat(period).day
        except ValueError:
            raise ValueError("invalid calendar day") from None
    _need(key == _key(identity, day))
    return identity, day


def _cause(text):
    if not text:
        return "none"
    if "invalid OHLCV rows" in text:
        return "ohlcv"
    if "conflicting duplicate open timestamp" in text:
        return "duplicate"
    return "other"


def _row(row, key):
    _need(type(row) is tuple and len(row) == 8)
    actual, etag, status, h, n, path, when, error = row
    _need(
        type(actual) is str
        and actual == key
        and type(etag) is str
        and 0 < len(etag) <= 512
    )
    _need(type(error) is str and len(error) <= 16384 or error is None)
    _need(type(status) is str and status in ("complete", "failed", _REPAIR, _INVALID))
    _need(type(when) is str and len(when) <= 64 and "T" in when)
    try:
        utc = datetime.fromisoformat(when)
    except ValueError:
        raise ValueError("invalid ledger timestamp") from None
    _need(utc.utcoffset() == timedelta(0))
    if status == "complete":
        _need(type(h) is str and re.fullmatch("[0-9a-f]{64}", h) and h != "0" * 64)
        _need(type(n) is int and 0 < n < 1 << 63 and not error)
        _need(type(path) is str and 0 < len(path) <= 4096)
    else:
        _need(h is n is path is None)
    return _commit(row)


def _commit(value):
    raw = json.dumps(
        value, ensure_ascii=True, separators=(",", ":"), allow_nan=False
    ).encode()
    return sha256(raw).digest()


def _span(n, total):
    return "none" if not n else "all" if n == total else "partial"


def assess_repairs(
    *,
    repairs: list,
    noncomplete: Iterable[tuple],
    lookup: Callable[[str], tuple | None],
    has_partition: Callable[[str, str, str], bool],
    tick: Callable[[], object],
) -> dict:
    """Compare a fixed plan with all durable non-complete rows of one approved ledger.

    The caller pins the plan, full partition mask and one stable read-only ledger,
    verifies the schema, guards uniqueness and checks that the exception scan
    is exhaustive. Both scan and lookup supply native archive_objects tuples in
    table order. A missing lookup returns None. The mask is membership only.
    Callbacks must raise on failed guards. Revalidate the source after return.

    Counts cover the union of planned and durable monthly repairs. All days
    means every UTC calendar date, with no listing or tradability assumption.
    A daily source-invalid row is also counted separately outside the union.
    No row count, complete flag or output path proves minute data coverage.
    """
    _need(type(repairs) is list and len(repairs) <= _MAX_MONTHS)
    _need(
        isinstance(noncomplete, Iterable)
        and not isinstance(noncomplete, (bytes, str, dict))
    )
    _need(callable(lookup) and callable(has_partition) and callable(tick))
    tick()
    planned = set()
    for i, item in enumerate(repairs):
        if i % 128 == 0:
            tick()
        _need(
            i < _MAX_MONTHS
            and type(item) is dict
            and item.keys() == {"market", "symbol", "month"}
        )
        unit = _identity(item["market"], item["symbol"], item["month"])
        _need(unit not in planned)
        planned.add(unit)

    ledger = {}
    durable = set()
    exceptions = Counter()
    for i, row in enumerate(noncomplete):
        if i % 128 == 0:
            tick()
        _need(i < _MAX_ISSUES and type(row) is tuple and len(row) == 8)
        key = row[0]
        unit, day = _issue_key(key)
        _need(key not in ledger)
        ledger[key] = _row(row, key)
        status = row[2]
        _need(status == "failed" or status == (_INVALID if day else _REPAIR))
        exceptions[status] += 1
        if status == _REPAIR:
            durable.add(unit)

    months = planned | durable
    _need(len(months) <= _MAX_MONTHS)
    audit = sha256(b"binance-repair-coverage-v1\0")
    invalid = Counter()
    invalid_causes = Counter()
    invalid_markets = Counter()
    calls = 0

    def read(key, unit):
        nonlocal calls
        if calls % 128 == 0:
            tick()
        calls += 1
        value = lookup(key)
        expected = ledger.pop(key, None)
        if value is None:
            _need(expected is None)
            audit.update(_commit([key, None]))
            return None
        actual = _row(value, key)
        _need(expected == (None if value[2] == "complete" else actual))
        audit.update(actual)
        if value[2] == _INVALID:
            invalid["within_repairs" if unit in months else "outside_repairs"] += 1
            invalid_markets[unit[0]] += 1
            invalid_causes[_cause(value[7])] += 1
        return value

    by_market = {market: Counter() for market in _PREFIX}
    monthly = Counter()
    causes = Counter()
    days = Counter()
    spans = {
        k: Counter()
        for k in ("state", "complete", "expected_output", "rows_1440_at_output")
    }
    overlap = Counter()
    for unit in sorted(months):
        market, symbol, month = unit
        fields = by_market[market]
        present = has_partition(*unit)
        _need(type(present) is bool)
        audit.update(_commit([unit, unit in planned, unit in durable, present]))
        fields["months"] += 1
        fields["planned"] += int(unit in planned)
        fields["durable"] += int(unit in durable)
        fields["missing_partition"] += int(not present)
        target = f"partitions/{market}/{symbol}/{month}.parquet"
        row = read(_key(unit), unit)
        monthly[row[2] if row else "absent"] += 1
        if row and row[2] == _REPAIR:
            causes[_cause(row[7])] += 1
        if row and row[2] == "complete":
            fields[
                "monthly_output_ok" if row[5] == target else "monthly_output_wrong"
            ] += 1

        total = monthrange(int(month[:4]), int(month[5:]))[1]
        days["calendar"] += total
        local = Counter()
        for day in range(1, total + 1):
            row = read(_key(unit, day), unit)
            days[row[2] if row else "absent"] += 1
            if not row:
                continue
            local["state"] += 1
            if row[2] != "complete":
                continue
            local["complete"] += 1
            count = row[4]
            days["reported_rows"] += count
            days[
                "lt_1440" if count < 1440 else "eq_1440" if count == 1440 else "gt_1440"
            ] += 1
            if row[5] != target:
                days["wrong_output"] += 1
                continue
            local["expected_output"] += 1
            days["expected_output"] += 1
            local["rows_1440_at_output"] += int(count == 1440)
            days["rows_1440_at_output"] += int(count == 1440)
        for name, counts in spans.items():
            counts[_span(local[name], total)] += 1
        fields["state_" + _span(local["state"], total)] += 1
        overlap[
            ("present_" if present else "missing_") + _span(local["state"], total)
        ] += 1
        if local["rows_1440_at_output"] == total:
            fields["all_1440_partition_" + ("present" if present else "missing")] += 1
        if not present and not local["state"]:
            fields["missing_without_state"] += 1

    # Cross-check remaining exceptions by exact key without retaining private rows.
    outside = len(ledger)
    for key in sorted(ledger):
        unit, _ = _issue_key(key)
        _need(unit not in months)
        read(key, unit)
    tick()
    _need(not ledger and sum(invalid.values()) == exceptions[_INVALID])
    _need(calls == len(months) + days["calendar"] + outside)
    audit.update(_commit([len(months), calls, outside]))
    return dict(
        schema=1,
        scope="binance_repair_ledger",
        planned=len(planned),
        durable=len(durable),
        both=len(planned & durable),
        plan_only=len(planned - durable),
        durable_only=len(durable - planned),
        months=len(months),
        missing_partitions=sum(v["missing_partition"] for v in by_market.values()),
        markets={k: dict(v) for k, v in by_market.items()},
        monthly=dict(monthly),
        partition_by_day_state=dict(overlap),
        repair_causes=dict(causes),
        noncomplete=dict(exceptions),
        outside_rows=outside,
        daily=dict(days),
        month_spans={
            k: {s: v[s] for s in ("none", "partial", "all")} for k, v in spans.items()
        },
        daily_source_invalid=dict(
            total=exceptions[_INVALID],
            within_repairs=invalid["within_repairs"],
            outside_repairs=invalid["outside_repairs"],
            markets=dict(invalid_markets),
            causes=dict(invalid_causes),
        ),
        lookups=calls,
        audit_sha256=audit.hexdigest(),
        authorization=False,
        partition_contents_verified=False,
        minute_coverage_verified=False,
        source_current=False,
    )
