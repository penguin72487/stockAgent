"""Small, durably committed paper projections for the live dashboard.

This is not a second ledger.  It reads only the engine's atomic projections
at one acknowledged commit; journal history remains with the canonical
complete-history reader.  An already opened projection is safe to read even
if a later commit appears, provided the opened file itself did not change.
"""

from __future__ import annotations

from contextlib import nullcontext
from datetime import datetime
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import stat
import time
from typing import Any

from stockagent.live.public_dashboards import sanitize_tw_positions, sanitize_tw_status
from stockagent.live.public_quote_display import public_quote_display_policy
from stockagent.live.tw_day_trade_notifications import committed_valuation_revision
from stockagent.live.tw_day_trade_service_sync import (
    PaperReadChanged, SERVICE_SYNC_DURABLE_ACK_FILENAME, load_service_sync,
)


_FILES = {"status.json": 2 * 1024 * 1024, "positions.json": 32 * 1024 * 1024}
_PAPER_COMMIT_WAIT_SECONDS = 0.75
_MODE_FIELDS = (
    "market", "label", "session_date", "engine_status", "readiness_error", "signal_at", "signal_id",
    "signal_counts", "entry_requested_shares", "entry_filled_shares", "entry_unfilled_shares",
    "entry_fill_outcome", "entry_completed_at",
    "pending_entry_shares", "open_position_count", "stale_position_count", "initial_capital_twd",
    "total_equity_twd", "cumulative_realized_net_pnl_twd", "open_net_liquidation_pnl_twd",
    "cumulative_carry_cost_twd", "cumulative_corporate_action_net_twd",
    "cumulative_nontrade_settlement_net_pnl_twd", "nontrade_settlement_count", "nontrade_settlement_shares",
    "execution_evidence_complete", "unresolved_exit_count", "force_exit_failures",
)


def _signature(info: os.stat_result) -> list[int]:
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def _ack_revision(path: Path) -> list[int] | None:
    try:
        return _signature(path.lstat())
    except OSError:
        return None


def _capture_live_projection(root: Path) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """Wait for evidence of a new commit; do not decode an unusable one in a loop."""
    ack_path = root / SERVICE_SYNC_DURABLE_ACK_FILENAME
    revision = _ack_revision(ack_path)
    deadline = time.monotonic() + _PAPER_COMMIT_WAIT_SECONDS
    for _ in range(16):
        try:
            return _read_once(root)
        except (OSError, ValueError, TypeError) as error:
            failure = error
            while (remaining := deadline - time.monotonic()) > 0:
                changed = _ack_revision(ack_path)
                if changed != revision:
                    revision = changed
                    break  # Still verify the new marker and both projections.
                time.sleep(min(0.02, remaining))
            else:
                break
    raise PaperReadChanged("committed live paper snapshot unavailable") from failure


def _read_once(root: Path) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    receipt = load_service_sync(root)
    if not isinstance(receipt, dict) or not isinstance(receipt.get("durability_ack"), dict):
        raise PaperReadChanged("paper commit is not durably acknowledged")
    identity = (receipt.get("engine_run_id"), receipt.get("state_revision"), receipt.get("content_revision"))
    if (not isinstance(identity[0], str) or not identity[0]
            or type(identity[1]) is not int or identity[1] <= 0
            or type(identity[2]) is not int or identity[2] < 0
            or receipt.get("simulation_only") is not True or receipt.get("production_order_possible") is not False):
        raise PaperReadChanged("invalid paper commit identity")
    generations = receipt.get("projection_generations")
    if not isinstance(generations, dict):
        raise PaperReadChanged("paper projection generations unavailable")
    opened: list[tuple[str, Any, list[int]]] = []
    try:
        # Capture both open handles at the SAME receipt before reading either.
        for name, maximum in _FILES.items():
            fd = os.open(root / name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            stream = os.fdopen(fd, "rb")
            info = os.fstat(stream.fileno())
            signature = _signature(info)
            opened.append((name, stream, signature))
            if (not stat.S_ISREG(info.st_mode) or info.st_size > maximum
                    or signature != generations.get(name)):
                raise PaperReadChanged("projection is not at the acknowledged commit")
        result: dict[str, dict[str, Any]] = {}
        for name, stream, signature in opened:
            raw = stream.read(_FILES[name] + 1)
            if len(raw) != signature[2] or _signature(os.fstat(stream.fileno())) != signature:
                raise PaperReadChanged("projection changed during capture")
            value = json.loads(raw)
            if (not isinstance(value, dict)
                    or tuple(value.get(k) for k in ("engine_run_id", "state_revision", "content_revision")) != identity
                    or value.get("simulation_only") is not True
                    or value.get("production_order_possible") is not False):
                raise PaperReadChanged("projection identity differs from committed paper state")
            result[name] = value
        return receipt, result
    finally:
        for _, stream, _ in opened:
            stream.close()


@lru_cache(maxsize=16)
def _no_trade_symbols(source, generation, day, missing):
    """An absent price is not a zero-volume receipt. Reuse only its source generation."""
    facts = source.verified_nontrade(day, set(missing))
    if source.revision() != generation:
        raise PaperReadChanged("official daily generation changed during no-trade verification")
    return tuple(sorted(s for s, r in facts.items() if r.get("session_date") == day
                        and r.get("volume_shares") == 0 and r.get("trade_count") == 0))


def build_live_paper_snapshot(*, state_dir: Path, quote_source=None, private_prices: bool = False) -> dict[str, Any]:
    """Return all currently open positions and mode summaries, never history.

    Retries are short and bounded, since the writer can be between atomic
    replacements.  The exact receipt and each opened file are checked; a
    newer commit after capture does not invalidate this explicitly as-of view.
    """
    receipt, files = _capture_live_projection(Path(state_dir))
    status, positions = files["status.json"], files["positions.json"]
    status_modes, position_modes = status.get("modes"), positions.get("modes")
    if (not isinstance(status_modes, dict) or not isinstance(position_modes, dict)
            or set(status_modes) != set(position_modes)):
        raise PaperReadChanged("committed mode projections disagree")
    modes, rows = [], []
    for market, mode in status_modes.items():
        position_mode = position_modes[market]
        if (not isinstance(mode, dict) or not isinstance(position_mode, dict)
                or mode.get("market") != market or position_mode.get("market") != market
                or not isinstance(position_mode.get("positions"), list)):
            raise PaperReadChanged("invalid committed mode projection")
        mode_rows = position_mode["positions"]
        count = mode.get("open_position_count")
        if (type(count) is not int or count < 0 or count != len(mode_rows)
                or position_mode.get("open_position_count") != count
                or any(not isinstance(row, dict) or row.get("market") != market for row in mode_rows)):
            raise PaperReadChanged("committed open-position count mismatch")
        modes.append({key: mode[key] for key in _MODE_FIELDS if key in mode})
        rows.extend(mode_rows)
    envelope = {"schema_version": 1, "simulation_only": True, "production_order_possible": False}
    safe_status = sanitize_tw_status({**envelope, "modes": modes}, private_prices=private_prices)
    from stockagent.live.carried_valuation_view import closed_for_display, closed_mode_summaries
    from stockagent.live.tw_day_trade_dashboard import dashboard_session_clock

    display_day, close_day, day_views, references, no_trade = None, None, {}, {}, ()
    try:
        observed = datetime.fromisoformat(positions.get("generated_at") or "")
    except (ValueError, TypeError):
        observed = None
    if observed is not None and observed.tzinfo is not None:
        clock = dashboard_session_clock(observed)
        display_day = clock.get("display_session_date") if clock.get("calendar_verified") else None
        if display_day and closed_for_display(display_day, observed):
            close_day = display_day
            day_views = closed_mode_summaries(state_dir, display_day, modes, observed=observed)
    context = (quote_source.read_view(rows,live_close_day=close_day,live_inventory=True)
               if quote_source is not None and rows else nullcontext(None))
    with context as view:
        safe_positions = sanitize_tw_positions({**envelope, "rows":rows},quote_source=view,
                                              private_prices=private_prices)
        if view is not None and close_day:
            symbols=sorted({r["symbol"] for r in rows if isinstance(r.get("symbol"),str)})
            references=view.published_closes(close_day,symbols,public_quote_display_policy())
            missing=tuple(s for s in symbols if s not in references)
            if missing and hasattr(quote_source,"verified_nontrade"):
                no_trade=_no_trade_symbols(quote_source,quote_source.revision(),close_day,missing)
    for mode in safe_status["modes"]:
        if mode["market"] in day_views:
            mode["session_valuation"] = day_views[mode["market"]]
    valuation_key = json.dumps([display_day,day_views,references,no_trade], sort_keys=True, allow_nan=False).encode()
    return {**envelope, "as_of": positions.get("generated_at"),
            "display_session_date": display_day, "close_reference_session":close_day,
            "session_no_trade_symbols": list(no_trade),
            "session_close_references":references, "session_valuation_revision":hashlib.sha256(valuation_key).hexdigest(),
            "status_updated_at": status.get("updated_at"),
            # Same public correlation domain as build_dashboard_revision;
            # the native run ID never leaves the private commit receipt.
            "engine_generation": hashlib.sha256(
                ("public_paper_engine_v1:" + receipt["engine_run_id"]).encode()
            ).hexdigest()[:32],
            "state_revision": receipt["state_revision"], "content_revision": receipt["content_revision"],
            "valuation_revision": committed_valuation_revision(receipt),
            "health": safe_status.get("health", status.get("health")),
            "modes": safe_status["modes"], "rows": safe_positions["rows"],
            "scope": "committed_open_positions_only"}
