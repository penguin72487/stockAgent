"""Opt-in replay of two already admitted bounded Polars Parquet bodies.

prepare verifies row semantics once against an independent, complete FINAL
month. Only a trusted owner may issue the resulting plan. replay requires
a separately authenticated digest of that plan and the same installed reader.
It does not authenticate a source, permit publication or parse untrusted files.
No input lookup, filesystem path, deserialization of Python objects or cache.
"""

from hashlib import sha256
from io import BytesIO
import json
import re
import sys

import polars as pl

from stockagent.data_sync import binance_closed_month as closed

_DAY = 1440
_PLAN_LIMIT = 4096
_BASE_LIMIT = 64 << 20
_DAY_LIMIT = 8 << 20
_VIEW_LIMIT = 128 << 20
_PROTOCOL = "binance-spot-fixed-day-polars-parquet-1"


def _require(condition, error):
    if not condition:
        raise ValueError(error)


def _hash(value):
    return sha256(value).hexdigest()


def _digest(value):
    _require(type(value) is str and re.fullmatch("[0-9a-f]{64}", value), "digest")
    return value


def _raw(data, limit):
    _require(type(data) is bytes and 0 < len(data) <= limit, "body")
    return data


def _read(data, counts, limit):
    # n+1 ensures even one extra row is visible to the exact layout check.
    # Physical/decoded limits are admission requirements, not a sandbox.
    try:
        frame = pl.read_parquet(
            BytesIO(data),
            n_rows=max(counts) + 1,
            parallel="none",
            use_pyarrow=False,
            rechunk=False,
        )
    except (pl.exceptions.PolarsError, OSError, OverflowError, TypeError) as exc:
        raise ValueError("parquet") from exc
    closed._layout(frame, counts)
    _require(frame.estimated_size() <= limit, "frame_size")
    return frame


def _environment():
    # Source and native wheel hashes are enrolled by the outer owner, not
    # inferred from a local file path here. A changed runtime must re-prepare.
    return {
        "python": sys.version,
        "platform": sys.platform,
        "implementation": sys.implementation.cache_tag,
        "word_max": sys.maxsize,
        "byteorder": sys.byteorder,
        "polars": pl.__version__,
        "polars_threads": pl.thread_pool_size(),
    }


def _inputs(base, daily, month, symbol):
    _require(type(month) is str and type(symbol) is str, "scope")
    first, n = closed._period(month, symbol)
    _raw(base, _BASE_LIMIT)
    _raw(daily, _DAY_LIMIT)
    control = {
        "protocol": _PROTOCOL,
        "environment": _environment(),
        "month": month,
        "symbol": symbol,
        "base": {"bytes": len(base), "sha256": _hash(base)},
        "daily": {"bytes": len(daily), "sha256": _hash(daily)},
        "rows": n,
        "schema_sha256": _hash(
            closed._json([(k, str(v)) for k, v in closed._SCHEMA.items()])
        ),
    }
    return int(first.timestamp()) * 1000, n, control


def prepare(
    base: bytes, daily: bytes, reference: pl.DataFrame, *, month: str, symbol: str
) -> bytes:
    """Verify an independently established final month before issuing a plan."""
    start, n, control = _inputs(base, daily, month, symbol)
    closed._layout(reference, (n,))
    _require(reference.estimated_size() <= _VIEW_LIMIT, "reference_size")
    full = _read(base, (n, n - _DAY), _VIEW_LIMIT)
    incoming = _read(daily, (_DAY,), _DAY_LIMIT)
    result = closed.splice_day(full, incoming, month=month, symbol=symbol)
    audit = closed.compare_month(reference, result, month=month, symbol=symbol)
    _require(
        audit["schema_sha256"] == control["schema_sha256"] and audit["rows"] == n,
        "audit",
    )
    _require(result.estimated_size() <= _VIEW_LIMIT, "result_size")
    plan = closed._json(
        {
            **control,
            "base_rows": full.height,
            "offset": (incoming.item(0, "open_time") - start) // 60000,
            "ordered_values_sha256": _digest(audit["ordered_values_sha256"]),
        }
    )
    return _raw(plan, _PLAN_LIMIT)


def replay(
    base: bytes, daily: bytes, plan: bytes, *, plan_sha256: str, month: str, symbol: str
) -> pl.DataFrame:
    """Verify the externally pinned version and both exact byte strings before decoding."""
    _require(_hash(_raw(plan, _PLAN_LIMIT)) == _digest(plan_sha256), "plan_pin")
    try:
        decoded = json.loads(plan)
    except (ValueError, RecursionError):
        raise ValueError("plan") from None
    _require(type(decoded) is dict, "plan")
    start, n, control = _inputs(base, daily, month, symbol)
    offset, count = decoded.get("offset"), decoded.get("base_rows")
    _require(
        type(offset) is int and 0 <= offset <= n - _DAY and offset % _DAY == 0, "offset"
    )
    _require(type(count) is int and count in (n, n - _DAY), "base_rows")
    expected = closed._json(
        {
            **control,
            "offset": offset,
            "base_rows": count,
            "ordered_values_sha256": _digest(decoded.get("ordered_values_sha256")),
        }
    )
    _require(plan == expected, "version_or_environment")
    full = _read(base, (count,), _VIEW_LIMIT)
    incoming = _read(daily, (_DAY,), _DAY_LIMIT)
    end = offset if count < n else offset + _DAY
    at = start + offset * 60000
    _require(
        incoming.item(0, "open_time") == at
        and incoming.item(_DAY - 1, "close_time") == at + 86400000 - 1,
        "day_position",
    )
    if offset:
        _require(full.item(offset - 1, "close_time") == at - 1, "left_boundary")
    if end < count:
        _require(full.item(end, "open_time") == at + 86400000, "right_boundary")
    result = pl.concat(
        (full.slice(0, offset), incoming, full.slice(end)), rechunk=False
    )
    _require(result.height == n and result.estimated_size() <= _VIEW_LIMIT, "result")
    return result
