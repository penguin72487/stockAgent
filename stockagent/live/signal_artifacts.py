"""Readers for the immutable execution payload published by signal_engine."""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any
from contextlib import contextmanager

from stockagent import private_json


class OpeningSignalParentChanged(RuntimeError):
    """An in-flight projection's exact parent is no longer the execution head."""


def signal_publication_pointer(summary: dict[str, Any]) -> str:
    """Execution targets and non-executable TW references have separate heads.

    execution_preview_only describes paper targets even during the open; it is
    NOT a phase discriminator. Preserve the existing opening-price contract.
    Other products keep their existing publisher/consumer path.
    """
    if summary.get('execution_mode') != 'tw_day_trade':
        return 'latest_signal.json'
    contract = summary.get('signal_price_contract')
    opening = (isinstance(contract, dict)
        and contract.get('opening_execution_eligible') is True
        and contract.get('model_observation') == 'session_open'
        and summary.get('day_trade_model_observation') == 'session_open'
        and summary.get('live_session_open_feature_applied') is True
        and summary.get('price_source') != 'panel_close'
        and not summary.get('counterfactual_signal_regeneration')
        and not summary.get('simulation_replay'))
    return 'latest_signal.json' if opening else 'latest_reference.json'


@contextmanager
def signal_publication_lease(root: Path):
    """Short cross-process head commit/recovery lease, never a model/GPU lock."""
    import fcntl
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    with (root/'.publication.lock').open('a+b') as stream:
        fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def read_execution_weight_rows(
    path: Path, *, market: str, signal_id: str,
) -> list[dict[str, Any]]:
    """Read schema-1 compact weights without recreating a Parquet artifact.

    This is the producer's actual execution payload, not a top-positions
    preview. Keep the same identity/schema checks in live and replay readers;
    replay callers separately pin and recheck the original file bytes.
    """
    payload = private_json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"execution weights must be an object: {path}")
    rows = payload.get("rows")
    if (not market or not signal_id
            or int(payload.get("schema_version") or 0) != 1
            or str(payload.get("market") or "") != market
            or str(payload.get("signal_id") or "") != signal_id
            or not isinstance(rows, list)
            or not all(isinstance(row, dict) for row in rows)):
        raise ValueError(f"execution weights identity/schema mismatch: {path}")
    # Every consumer must see one unambiguous finite target per symbol.  Do
    # not coerce missing values or booleans to zero: that can silently remove
    # or reverse a paper position while still looking like a valid artifact.
    seen: set[str] = set()
    for row in rows:
        symbol, weight = row.get("symbol"), row.get("target_weight")
        if (not isinstance(symbol, str) or not symbol or len(symbol) > 32
                or symbol in seen or type(weight) not in (int, float)):
            raise ValueError(f"invalid execution target row: {path}")
        try:
            finite = math.isfinite(weight)
        except OverflowError:
            finite = False
        if not finite:
            raise ValueError(f"invalid execution target row: {path}")
        seen.add(symbol)
    # These dictionaries already belong exclusively to this decode. No
    # mutable cache or shared object needs a second copy of every target.
    return rows
