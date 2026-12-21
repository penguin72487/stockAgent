#!/usr/bin/env python3
"""Keep every completed TW day-trade replay at audited one-minute grain."""

from __future__ import annotations

import argparse
from datetime import date, datetime, time as wall_time, timedelta
import fcntl
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any, Mapping
import uuid

import polars as pl

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from stockagent.live.paper_journal import open_paper_journal
from scripts.promote_tw_day_trade_replay import (  # noqa: E402
    MINUTE_CURVE_CONTRACT,
    MINUTE_CURVE_SESSION_POINTS,
    _validate_benchmarks,
    _validate_minute_curve_coverage,
)
from scripts.rebuild_tw_day_trade_benchmark_history import (  # noqa: E402
    IncompleteTXCapture,
    _tx_complete_minute_books,
    _tx_day_books,
    _tx_front_contract_metadata,
    _tx_historical_fallback,
)
from scripts.rebuild_tw_day_trade_minute_curves import (  # noqa: E402
    _iter_jsonl,
    historical_minute_mark_has_source,
    missing_accepted_endpoints,
)
from stockagent.live.shioaji_schedule import (  # noqa: E402
    HISTORICAL_MAX_TRAFFIC_FRACTION,
    TAIPEI,
    historical_query_is_protected,
)
from stockagent.live.tw_day_trade_simulation import (
    DEFAULT_TAIFEX_INDEX_FINAL_SETTLEMENT_PATH,
    MARGIN_CARRY_CONTRACT,
    TERMINAL_CLOSE_UNLIMITED_CONTRACT,
)
from downloader.download_shioaji_tx_futures_ticks import _valid_receipt  # noqa: E402
from downloader.download_tw_public_data import (  # noqa: E402
    _validated_taiex_session_dates,
)


def _object(path: Path) -> dict[str, Any]:
    from stockagent.live.paper_mode_snapshot import read_paper_state
    payload = read_paper_state(path)
    if not isinstance(payload, dict):
        raise ValueError(f"JSON root must be an object: {path}")
    return payload


def _atomic_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + f".tmp.{uuid.uuid4().hex}")
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        temporary.unlink(missing_ok=True)


def _maintain_event_catalogs(state_dir, status_path, observed):
    """Use this timer's off-hours slot; a disposable view must never block accounting or curves."""
    if wall_time(8, 20) <= observed.time() < wall_time(14, 31):
        return
    from stockagent.live.tw_day_trade_dashboard import (
        _DURABLE_SESSION_POLICIES, _event_catalog_contract, build_dashboard_revision, dashboard_opening_diagnostics,
        maintain_event_session_index, maintain_physical_event_projection,
    )
    results = {}
    for name in _DURABLE_SESSION_POLICIES:
        try:
            source = state_dir / name
            results[name] = maintain_event_session_index(source) if _event_catalog_contract(source) else {"status": "not_enrolled"}
            if name in ("orders.jsonl","fills.jsonl") and results[name]["status"] in ("published","unchanged_verified"):
                results[name]["physical_order"] = maintain_physical_event_projection(source)
        except (OSError, ValueError) as error:
            results[name] = {"status":"retry_next_cycle", "reason":str(error)[:400]}
    try:
        revision = build_dashboard_revision(state_dir=state_dir, now=observed)
        day = (revision.get("session_clock") or {}).get("display_session_date")
        roster = revision.get("enabled_markets")
        parsed = (dashboard_opening_diagnostics(state_dir, day, roster, publish_catalog=True)
                  if day and isinstance(roster, list) and roster else None)
        results["opening_diagnostics"] = ({"status":"source_bound_window","session":day,"modes":len(roster),
                                            "integrity":parsed[2]["integrity"]}
                                           if parsed else {"status":"waiting_source"})
        if parsed and (state_dir / "status.json").is_file():
            # Only prepare the last sessions of enrolled accounts, never fill
            # gaps with today's prices or advance the holdings ledger.
            modes = _object(state_dir / "status.json").get("modes", {})
            prior = {modes[m].get("session_date") for m in roster if isinstance(modes.get(m),dict)}
            for old in sorted(d for d in prior if isinstance(d,str) and d < day):
                cached = dashboard_opening_diagnostics(state_dir, old, roster,
                            publish_catalog=True, dated_slot=True)
                results.setdefault("retained_diagnostics", {})[old] = (
                    {"status":"source_bound_window","integrity":cached[2]["integrity"]}
                    if cached else {"status":"waiting_source"})
    except (OSError, ValueError, RuntimeError) as error:
        results["opening_diagnostics"] = {"status":"retry_next_cycle","reason":str(error)[:400]}
    try:
        _atomic_json(status_path.with_name("event_session_indexes.json"),
                     {"observed_at":observed.isoformat(), "sources":results})
    except OSError as error:
        print(f"[event-session-index] telemetry unavailable: {error}", file=sys.stderr)
    return results


def _prewarm_public_history() -> dict[str, Any]:
    """Move the post-close all-minute projection cost off the first visitor.

    This is a best-effort read of the local sanitized gateway, not another
    source acceptance gate. The gateway's revision-keyed cache remains the
    authority for whether the response can be reused by a later visitor.
    """
    try:
        port = int(os.environ.get("STOCKAGENT_PUBLIC_DASHBOARD_PORT", "8770"))
        if not 1 <= port <= 65_535:
            raise ValueError("invalid local public-dashboard port")
    except ValueError:
        return {"status": "not_warmed", "reason": "invalid_local_port"}
    started = time.monotonic()
    connection = HTTPConnection("127.0.0.1", port, timeout=20)
    try:
        connection.request(
            "GET", "/tw-day-trade/api/history?range=all&resolution=1m&encoding=v2"
        )
        response = connection.getresponse()
        # Drain a bounded response so the gateway can finish writing cleanly.
        # The complete 2026-02-25 onward history is currently about 15 MiB.
        body = response.read(64 * 1024 * 1024 + 1)
        status = "warmed" if (
            response.status == 200
            and "application/json" in str(response.getheader("Content-Type") or "")
            and 0 < len(body) <= 64 * 1024 * 1024
        ) else "not_warmed"
        return {
            "status": status,
            "http_status": response.status,
            "response_bytes": len(body),
            "elapsed_seconds": round(time.monotonic() - started, 6),
        }
    except (OSError, TimeoutError, HTTPException) as error:
        return {
            "status": "not_warmed",
            "reason": type(error).__name__,
            "elapsed_seconds": round(time.monotonic() - started, 6),
        }
    finally:
        connection.close()


def _completed_scope(
    state_dir: Path,
) -> tuple[list[str], set[str]]:
    rebuild = _object(state_dir / "rebuild_receipt.json")
    completed = {
        str(session.get("session_date") or "")
        for session in rebuild.get("sessions") or ()
        if isinstance(session, dict)
        and isinstance(session.get("close"), dict)
        and session["close"].get("status") == "settled_official_close"
    }
    state = _object(state_dir / "state.json")
    modes = state.get("modes")
    if not isinstance(modes, dict) or not modes:
        raise RuntimeError("state has no active day-trade modes")
    markets = {str(market) for market in modes}
    # A one-time replay receipt stops at its deployment day; current state
    # retains only the latest session. Include intervening settled sessions
    # from the append-only engine ledger or their gaps disappear from audits.
    events_path = state_dir / "events.jsonl"
    if events_path.is_file():
        for event in _iter_jsonl(events_path):
            if event.get("market") not in markets:
                continue
            official_settlement = event.get("event") == "closing_auction_settled"
            paper_settlement = (
                event.get("event") == "unlimited_close_paper_settlement"
                and event.get("assumption_contract") == TERMINAL_CLOSE_UNLIMITED_CONTRACT
                and type(event.get("remaining_count")) is int
                and event["remaining_count"] == 0
                and type(event.get("settled_count")) is int
                and event["settled_count"] > 0
            )
            if not (official_settlement or paper_settlement):
                continue
            settled_at = datetime.fromisoformat(str(event["recorded_at"]))
            if settled_at.tzinfo is None:
                settled_at = settled_at.replace(tzinfo=TAIPEI)
            completed.add(settled_at.astimezone(TAIPEI).date().isoformat())
    session_dates = {
        str(mode.get("session_date") or "")
        for mode in modes.values()
        if isinstance(mode, dict)
    }
    current_is_terminal = bool(
        len(session_dates) == 1
        and all(
            isinstance(mode, dict)
            and not any(
                int(position.get("signed_shares") or 0) != 0 and not (
                    mode.get("margin_carry_contract") == MARGIN_CARRY_CONTRACT
                    and position.get("margin_carry_contract") == MARGIN_CARRY_CONTRACT)
                for position in (mode.get("positions") or {}).values()
                if isinstance(position, dict)
            )
            and (
                bool(mode.get("closing_auction_settled_at"))
                or str(mode.get("engine_status") or "") == "terminal"
            )
            for mode in modes.values()
        )
    )
    if current_is_terminal:
        completed.update(session_dates)
    return sorted(value for value in completed if value), markets


def _endpoint_source_signature(path: Path) -> list[int]:
    """Identify the exact append-only marks snapshot used by a prior preflight."""

    info = path.stat()
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def _missing_endpoints_with_cache(
    marks_path: Path,
    *,
    completed: list[str],
    markets: set[str],
    previous_status: Mapping[str, Any] | None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Avoid re-scanning unchanged marks on path events and scheduled retries."""

    before = _endpoint_source_signature(marks_path)
    cached = (previous_status or {}).get("accepted_endpoint_preflight")
    if (
        isinstance(cached, dict)
        and cached.get("contract_version") == 2
        and cached.get("source_signature") == before
        and cached.get("completed_session_dates") == completed
        and cached.get("markets") == sorted(markets)
        and _endpoint_source_signature(marks_path) == before
    ):
        retained = cached.get("missing_endpoints")
        if isinstance(retained, list) and len(retained) == cached.get("missing_endpoint_pairs"):
            allowed_dates = set(completed)
            seen = set()
            for row in retained:
                key = (row.get("session_date"), row.get("market")) if isinstance(row, dict) else (None, None)
                if (not all(isinstance(value, str) for value in key)
                        or key[0] not in allowed_dates or key[1] not in markets or key in seen
                        or row.get("missing_clocks") not in (["09:01"], ["13:30"], ["09:01", "13:30"])):
                    break
                seen.add(key)
            else:
                return retained, {**cached, "reused": True}
    missing = missing_accepted_endpoints(
        _iter_jsonl(marks_path),
        start=date.fromisoformat(completed[0]),
        end=date.fromisoformat(completed[-1]),
        expected_sessions=completed,
        expected_markets=markets,
    )
    after = _endpoint_source_signature(marks_path)
    if before != after:
        raise RuntimeError("marks ledger changed during accepted endpoint preflight")
    return missing, {
        "contract_version": 2,
        "source_signature": after,
        "completed_session_dates": completed,
        "markets": sorted(markets),
        "missing_endpoint_pairs": len(missing),
        "missing_endpoints": missing,
        "reused": False,
    }


def _validate_current(
    state_dir: Path,
    *,
    completed_session_dates: list[str],
    expected_markets: set[str],
) -> dict[str, Any]:
    failures: list[str] = []
    result = _validate_minute_curve_coverage(
        state_dir,
        completed_session_dates=completed_session_dates,
        expected_markets=expected_markets,
        failures=failures,
    )
    if failures:
        raise RuntimeError("; ".join(failures))
    return result


def _tx_benchmark_source_state(
    tx_history_root: Path,
    completed_session: str,
    capture_root: Path | None = None,
    *,
    final_settlement_path: Path = DEFAULT_TAIFEX_INDEX_FINAL_SETTLEMENT_PATH,
) -> dict[str, Any]:
    """Validate the same retained-capture-first source used by the rebuild."""

    trading_date = date.fromisoformat(completed_session)
    capture_error: str | None = None
    capture_contract = None
    interrupted = None
    if capture_root is not None:
        manifest_root = capture_root / "manifests" / f"trade_date={completed_session}"
        if any(manifest_root.glob("worker=*.json")):
            try:
                capture_contract, manifests = _tx_front_contract_metadata(
                    capture_root=capture_root, trading_date=trading_date
                )
            except IncompleteTXCapture as exc:
                interrupted = exc
                capture_error = str(exc)
            except (OSError, TypeError, ValueError, pl.exceptions.PolarsError) as exc:
                return {
                    "ready": False,
                    "trading_date": completed_session,
                    "status": "invalid_capture",
                    "reason": f"{type(exc).__name__}: {exc}",
                }
        if capture_contract is not None:
            try:
                books = _tx_day_books(capture_root=capture_root, trading_date=trading_date,
                    contract_code=capture_contract["code"],
                    end_at=datetime.combine(trading_date, wall_time(13, 45), tzinfo=TAIPEI))
                minutes = _tx_complete_minute_books(
                    books,
                    trading_date=trading_date,
                    timestamp_column="snapshot_ts_ns",
                    epoch_utc=True,
                )
            except (FileNotFoundError, RuntimeError, ValueError, pl.exceptions.PolarsError) as exc:
                capture_error = f"{type(exc).__name__}: {exc}"
            else:
                return {
                    "ready": True,
                    "trading_date": completed_session,
                    "status": "complete",
                    "source": "retained_shioaji_fop_book_1s",
                    "contract_code": capture_contract["code"],
                    "minutes": len(minutes),
                    "fresh_minutes": sum(fresh for _, _, fresh in minutes),
                    "manifest_receipts": manifests,
                }

    receipt_path = (
        tx_history_root
        / "receipts"
        / f"trading_date={completed_session}.json"
    )
    receipt = _valid_receipt(tx_history_root, trading_date)
    ready = bool(receipt is not None and receipt.get("status") == "complete")
    if ready:
        try:
            minutes, metadata, history_receipt, _ = _tx_historical_fallback(
                history_root=tx_history_root, capture_root=capture_root,
                final_settlement_path=final_settlement_path, trading_date=trading_date,
                captured_contract=capture_contract, interrupted=interrupted,
            )
        except (OSError, RuntimeError, TypeError, ValueError, pl.exceptions.PolarsError) as exc:
            return {
                "ready": False,
                "trading_date": completed_session,
                "status": "invalid_history",
                "reason": f"{type(exc).__name__}: {exc}",
                "receipt_path": str(receipt_path),
                "capture_open_error": capture_error,
            }
        return {
            "ready": True,
            "trading_date": completed_session,
            "status": "complete",
            "source": "receipt_backed_shioaji_txfr1_historical_tick_l1",
            "contract_code": metadata["code"],
            "minutes": len(minutes),
            "fresh_minutes": sum(fresh for _, _, fresh in minutes),
            "receipt": history_receipt,
            "capture_open_error": capture_error,
        }
    return {
        "ready": ready,
        "trading_date": completed_session,
        "receipt_path": str(receipt_path),
        "status": receipt.get("status") if receipt is not None else "missing_or_invalid",
        "capture_open_error": capture_error,
    }


def _tx_comparison_grid_state(state_dir: Path, session_date: str) -> dict[str, Any]:
    """Check TX independently of any stock strategy's open/close endpoints."""
    from datetime import timedelta
    from stockagent.live.benchmark_history_projection import load_benchmark_projection
    from stockagent.live.tw_day_trade_simulation import TX_CONTINUOUS_BENCHMARK_ID

    projection = load_benchmark_projection(
        state_dir=state_dir, source_path=state_dir / "benchmark_history.json",
        selected_sessions=(session_date,))
    rows = (() if projection is None else projection.marks_by_session.get(session_date, ()))
    start = datetime.combine(date.fromisoformat(session_date), wall_time(9, 1), TAIPEI)
    expected = [(start + timedelta(minutes=i)).isoformat(timespec="minutes")
                for i in range(MINUTE_CURVE_SESSION_POINTS)]
    clocks = [str(row.get("minute") or "") for row in rows
              if (row.get("benchmark_id") == TX_CONTINUOUS_BENCHMARK_ID
                  and expected[0] <= str(row.get("minute") or "") <= expected[-1])]
    complete = sorted(clocks) == expected
    return {"status": "verified_grid" if complete else "waiting_tx_comparison_publication",
            "session_date": session_date, "required_points": len(expected),
            "observed_points": len(clocks), "unique_points": len(set(clocks)),
            "missing_clocks": sorted(set(expected) - set(clocks)),
            "source_projection_verified": projection is not None}


def _recover_tx_comparison_if_ready(tx_grid, *, state_dir, session, observed, args, writer):
    """Stock engine endpoints do not own or veto the independently sourced TX curve."""
    if tx_grid.get("status") == "verified_grid":
        return tx_grid
    from scripts.extend_tw_day_trade_tx_chart import pending_tx_extension_days, recover_completed_tx

    calendar = args.calendar_root.resolve()
    history = args.tx_history_root.resolve()
    capture = args.fop_capture_root.resolve()
    ready_days = []
    waiting = None
    try:
        for day in pending_tx_extension_days(state_dir, session, calendar):
            source = (tx_grid.get("source") or {}) if day == session else (
                _tx_benchmark_source_state(history, day.isoformat(), capture)
            )
            if source.get("ready") is not True:
                waiting = {"session_date": day.isoformat(), "source": source}
                break  # The next day cannot skip a missing prior TX state or an expiry.
            ready_days.append(day)
        if not ready_days:
            if waiting is None or waiting["session_date"] == session.isoformat():
                return tx_grid
            return {**tx_grid, "blocked_tx_prefix": waiting}
        receipt = recover_completed_tx(live=state_dir, day=ready_days[-1], observed=observed,
            calendar_root=calendar, history_root=history, capture_root=capture, writer=writer)
        checked = {
            day.isoformat(): _tx_comparison_grid_state(state_dir, day.isoformat())
            for day in ready_days
        }
        # Earlier dates can be repaired while the newest day remains honestly pending.
        verified = checked.get(session.isoformat(), tx_grid)
        return {**verified, "source":tx_grid["source"], "recovery":receipt,
                "recovery_grid_readback": checked, **({"blocked_tx_prefix":waiting} if waiting else {})}
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, pl.exceptions.PolarsError) as exc:
        return {**tx_grid, "recovery":{"status":"deferred", "type":type(exc).__name__, "reason":str(exc)}}


def _recover_stock_comparison(state_dir, session, observed, writer, *, calendar_root=None):
    from scripts.extend_tw_day_trade_tx_chart import recover_completed_stocks, stock_grid_backlog
    try:
        result = recover_completed_stocks(live=state_dir,day=session,observed=observed,writer=writer)
    except (OSError,ValueError,RuntimeError,KeyError,TypeError,pl.exceptions.PolarsError) as exc:
        result = {"status":"deferred","type":type(exc).__name__,"reason":str(exc)}
    # Independently find missed *prior* dates. A complete newest day does not
    # say anything about the interior of an annually selected chart. Conversely
    # a gap in one stock session must not veto progress on another session.
    try:
        calendar = Path(calendar_root or (REPO_ROOT/"data_tw_public")).resolve()
        census_path = Path(writer.name).parent / "stock_grid_census.json"
        def census():
            return stock_grid_backlog(state_dir, session, calendar, census_path)
        backlog = census()
        gaps = [s for s in backlog["missing_sessions"] if s != session.isoformat()]
        attempted = {}
        for ds in gaps:
            try:
                actual = recover_completed_stocks(live=state_dir, day=date.fromisoformat(ds),
                                                  observed=observed, writer=writer)
                attempted[ds] = {"status":actual["status"]}
                if actual["status"] in {"source_verified_existing_stock_grid","canonical_benchmark_readback_verified"}:
                    # Re-read the exact published shard rather than regarding
                    # a candidate, date tag or successful command as acceptance.
                    backlog = census()
                    if ds in backlog["missing_sessions"]:
                        raise ValueError("repaired stock session still missing from the published grid")
                    break  # one new full-file benchmark publication per pass
            except (OSError,ValueError,RuntimeError,KeyError,TypeError,pl.exceptions.PolarsError) as exc:
                attempted[ds] = {"status":"deferred", "type":type(exc).__name__, "reason":str(exc)}
        result["historical_grid"] = {**backlog, "attempts":attempted}
    except (OSError,ValueError,RuntimeError,KeyError,TypeError,pl.exceptions.PolarsError) as exc:
        result["historical_grid"] = {"status":"deferred","type":type(exc).__name__,"reason":str(exc)}
    return {**result,"observed_at":observed.isoformat(),"session_date":session.isoformat()}


def _stock_calendar_source_state(
    calendar_root: Path,
    completed_session: str,
) -> dict[str, Any]:
    """Require the same verified session calendar as the minute collector."""

    trading_date = date.fromisoformat(completed_session)
    try:
        sessions, digest = _validated_taiex_session_dates(
            calendar_root, trading_date, trading_date
        )
    except (OSError, RuntimeError, ValueError) as exc:
        return {
            "ready": False,
            "trading_date": completed_session,
            "status": "missing_or_invalid",
            "reason": f"{type(exc).__name__}: {exc}",
            "summary_path": str(
                (calendar_root / "twse_taiex_ohlc.summary.json").resolve()
            ),
        }
    return {
        "ready": trading_date in sessions,
        "trading_date": completed_session,
        "status": "complete" if trading_date in sessions else "not_a_verified_session",
        "sha256": digest,
        "summary_path": str(
            (calendar_root / "twse_taiex_ohlc.summary.json").resolve()
        ),
    }


def _official_session_scope_state(calendar_root: Path, completed: list[str]) -> dict[str, Any]:
    """Expose missing whole trading days instead of inferring the calendar from fills."""
    if not completed or completed != sorted(set(completed)):
        raise ValueError("completed session scope must be nonempty, sorted, and unique")
    first, last = date.fromisoformat(completed[0]), date.fromisoformat(completed[-1])
    try:
        sessions, digest = _validated_taiex_session_dates(calendar_root, first, last)
    except (OSError, RuntimeError, ValueError) as exc:
        return {"ready": False, "status": "calendar_invalid",
                "reason": f"{type(exc).__name__}: {exc}"}
    official = {day.isoformat() for day in sessions}
    recorded = set(completed)
    missing, extra = sorted(official - recorded), sorted(recorded - official)
    return {"ready": not missing and not extra,
            "status": "complete" if not missing and not extra else "session_scope_mismatch",
            "start_date": completed[0], "end_date": completed[-1],
            "official_session_count": len(official), "recorded_session_count": len(recorded),
            "missing_recorded_sessions": missing, "unverified_recorded_sessions": extra,
            "sha256": digest}


def _inspect_strategy_price_provenance(
    state_dir: Path,
    *,
    completed_session_dates: list[str],
    expected_markets: set[str],
) -> dict[str, Any]:
    """Inspect completed-session opening and interior prices, not just timestamps."""

    expected_sessions = set(completed_session_dates)
    opening_by_session = {
        session_date: datetime.fromisoformat(f"{session_date}T09:01:00+08:00")
        for session_date in completed_session_dates
    }
    # The append-only ledger may contain multiple marks for one minute.  The
    # latest row is what the dashboard projects, so audit that exact row.
    source_by_key: dict[tuple[str, str, int], bool] = {}
    marks_path = state_dir / "marks.jsonl"
    with open_paper_journal(marks_path, "r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            row = json.loads(line)
            if not isinstance(row, dict):
                continue
            session_date = str(row.get("session_date") or "")
            market = str(row.get("market") or "")
            if session_date not in expected_sessions or market not in expected_markets:
                continue
            try:
                minute = datetime.fromisoformat(str(row.get("minute") or ""))
            except ValueError:
                raise RuntimeError(f"marks.jsonl:{line_number}: invalid minute")
            try:
                opening = opening_by_session[session_date]
                offset = int((minute - opening).total_seconds() // 60)
            except TypeError:
                # A naive timestamp is not one of the +08:00 contract keys.
                continue
            if not (0 <= offset < 269 and minute == opening + timedelta(minutes=offset)):
                continue
            source_by_key[(session_date, market, offset)] = historical_minute_mark_has_source(row)
    audited_opening = sum(bool(source) for (_, _, offset), source in source_by_key.items() if offset == 0)
    audited_interior = sum(bool(source) for (_, _, offset), source in source_by_key.items() if offset > 0)
    expected_opening = len(completed_session_dates) * len(expected_markets)
    expected_interior = expected_opening * 268
    unverified_opening = expected_opening - audited_opening
    unverified_interior = expected_interior - audited_interior
    unverified_sample: list[str] = []
    if unverified_opening or unverified_interior:
        for session_date in sorted(completed_session_dates):
            for market in sorted(expected_markets):
                for offset in range(269):
                    if source_by_key.get((session_date, market, offset)):
                        continue
                    minute = opening_by_session[session_date] + timedelta(minutes=offset)
                    unverified_sample.append(
                        f"{session_date}:{market}:{minute.isoformat(timespec='minutes')}"
                    )
                    if len(unverified_sample) == 20:
                        break
                if len(unverified_sample) == 20:
                    break
            if len(unverified_sample) == 20:
                break
    return {
        "contract": "right_labelled_historical_last_trade_mark_v1",
        "expected_opening_rows": expected_opening,
        "audited_opening_rows": audited_opening,
        "unverified_opening_rows": unverified_opening,
        "expected_interior_rows": expected_interior,
        "audited_interior_rows": audited_interior,
        "unverified_interior_rows": unverified_interior,
        "unverified_sample": unverified_sample,
    }


def _proven_price_state_from_curve_validation(
    validation: Mapping[str, Any] | None,
    *,
    completed_session_dates: list[str],
    expected_markets: set[str],
) -> dict[str, Any] | None:
    """Reuse the stronger, hash-checked mark scan only when it covers 09:01."""

    expected_sessions = len(completed_session_dates)
    mode_count = len(expected_markets)
    from scripts.rebuild_tw_day_trade_minute_curves import opening_assumption_policy
    first_bar = bool(isinstance(validation, Mapping) and validation.get(opening_assumption_policy(True)["key"]))
    policy = opening_assumption_policy(first_bar)
    cost = validation.get(policy["key"]) if isinstance(validation, Mapping) else None
    cost_points = cost.get("points") if isinstance(cost, Mapping) else None
    cost_count = cost.get("verified_minute_points") if isinstance(cost, Mapping) else None
    cost_accepted = bool(isinstance(cost_points, list) and type(cost_count) is int
        and cost_count > 0 and len(cost_points) == cost_count
        and all(isinstance(point, list) and len(point) == 2
                and all(isinstance(value, str) for value in point)
                and point[0] in expected_markets
                and point[1][:10] in completed_session_dates and point[1][10:] == "T09:01+08:00"
                for point in cost_points)
        and len({tuple(point) for point in cost_points}) == cost_count
        and cost.get("contract") == policy["contract"]
        and (not first_bar or cost.get("later_bar_source_verified") is True)
        and cost.get("market_observation_verified") is False
        and cost.get("financial_journals_changed") is False)
    if not (
        isinstance(validation, Mapping)
        and validation.get("required") is True
        and validation.get("contract") == MINUTE_CURVE_CONTRACT
        and (validation.get("opening_marks_revalued_at_completed_minute") is True or cost_accepted)
        and validation.get("completed_session_dates") == completed_session_dates
        and validation.get("points_per_session_mode") == MINUTE_CURVE_SESSION_POINTS
        and validation.get("validated_rows")
        == expected_sessions * mode_count * MINUTE_CURVE_SESSION_POINTS
        and validation.get("unverified_historical_interior_rows") == 0
    ):
        return None
    opening = expected_sessions * mode_count
    interior = opening * (MINUTE_CURVE_SESSION_POINTS - 2)
    return {
        "contract": MINUTE_CURVE_CONTRACT,
        "basis": "hash_checked_complete_minute_curve_validation",
        "expected_opening_rows": opening,
        "audited_opening_rows": opening - (cost_count if cost_accepted else 0),
        "unverified_opening_rows": cost_count if cost_accepted else 0,
        **({"authorized_provisional_opening_rows": cost_count,
            "market_price_completeness_verified": False,
            "provisional_opening_reference_policy": "later_first_bar" if first_bar else "entry_cost"} if cost_accepted else {}),
        "expected_interior_rows": interior,
        "audited_interior_rows": interior,
        "unverified_interior_rows": 0,
        "unverified_sample": [f"{market}:{minute}" for market, minute in cost_points] if cost_accepted else [],
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--state-dir",
        type=Path,
        default=Path("artifacts/live/tw_day_trade_simulation"),
    )
    parser.add_argument(
        "--output-root",
        type=Path,
        default=Path(
            "artifacts/data_repair/tw_day_trade_minute_curve/maintenance/current"
        ),
    )
    parser.add_argument(
        "--status-path",
        type=Path,
        default=Path("artifacts/operations/tw_day_trade_minute_curves/latest.json"),
    )
    parser.add_argument("--no-fetch", action="store_true")
    parser.add_argument("--catalog-only", action="store_true",
                        help="Refresh derived dashboard indexes under the existing lease without replay or ledger writes.")
    parser.add_argument("--valuation-only-recovery", action="store_true",
                        help="Recover retained valuations only; never run the execution replay worker.")
    parser.add_argument("--automatic-postclose-recovery", action="store_true",
        help="Use the existing strict paper-only replay owner for today’s missing accepted endpoints")
    parser.add_argument(
        "--tx-history-root",
        type=Path,
        default=Path("data_tw_index_futures/shioaji_history/TXFR1"),
    )
    parser.add_argument(
        "--fop-capture-root",
        type=Path,
        default=Path("data_tw_index_derivatives_ticks/shioaji_fop_captures"),
    )
    parser.add_argument(
        "--calendar-root",
        type=Path,
        default=Path("data_tw_public"),
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    state_dir = args.state_dir.resolve()
    output_root = args.output_root.resolve()
    status_path = args.status_path.resolve()
    status_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = status_path.with_suffix(".lock")
    with lock_path.open("a+", encoding="utf-8") as lock:
        try:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print("[tw-day-trade-minute-curves] another maintenance run is active")
            return

        observed = datetime.now(TAIPEI)
        if getattr(args, "catalog_only", False):
            if args.automatic_postclose_recovery or args.valuation_only_recovery:
                raise ValueError("catalog-only cannot be combined with paper recovery")
            catalogs = _maintain_event_catalogs(state_dir, status_path, observed)
            if not catalogs:
                raise RuntimeError("catalogs deferred during the protected session")
            print(json.dumps(catalogs, sort_keys=True))
            if any(r.get("status") == "retry_next_cycle" for r in catalogs.values()):
                raise RuntimeError("incomplete dashboard catalog update")
            return
        if getattr(args, "automatic_postclose_recovery", False):
            _maintain_event_catalogs(state_dir, status_path, observed)
        if getattr(args, "valuation_only_recovery", False) and historical_query_is_protected(observed):
            payload = {
                "schema_version": 1, "status": "waiting_live_priority_window",
                "observed_at": observed.isoformat(timespec="seconds"),
                "reason": "Read-only source verification and rebuild resume after the protected stock session.",
                "simulation_only": True, "production_order_possible": False,
            }
            _atomic_json(status_path, payload)
            print(json.dumps(payload, ensure_ascii=False, sort_keys=True))
            return
        preflight_seconds: dict[str, float] = {}
        stage_started = time.monotonic()
        completed, markets = _completed_scope(state_dir)
        preflight_seconds["completed_scope"] = round(time.monotonic() - stage_started, 6)
        automatic_postclose = getattr(args, "automatic_postclose_recovery", False)
        session = None
        if automatic_postclose:
            from scripts.prepare_tw_day_trade_recovery_batch import (
                latest_postclose_recovery_session, recovery_opening_scope_confirmed,
            )
            session = latest_postclose_recovery_session(observed)
        recovery_day = session.isoformat() if session is not None else None
        # An entire session can fail before any mode writes a terminal mark.
        # Use independent opening-audit evidence to discover that day; a
        # market date is not evidence of execution or ledger completion.
        audited_unrecorded_day = False
        if session is not None and recovery_day not in completed:
            audited_unrecorded_day = recovery_opening_scope_confirmed(state_dir, markets, observed, session=session)
        expected_endpoint_days = sorted([*completed, recovery_day]) if audited_unrecorded_day else completed
        if not expected_endpoint_days:
            payload = {
                "schema_version": 1,
                "status": "waiting_completed_session",
                "observed_at": observed.isoformat(timespec="seconds"),
                "simulation_only": True,
                "production_order_possible": False,
            }
            _atomic_json(status_path, payload)
            print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
            return

        try:
            previous_status = _object(status_path)
        except (OSError, ValueError):
            previous_status = None
        stage_started = time.monotonic()
        missing_endpoints, endpoint_preflight = _missing_endpoints_with_cache(
            state_dir / "marks.jsonl",
            completed=expected_endpoint_days,
            markets=markets,
            previous_status=previous_status,
        )
        preflight_seconds["accepted_endpoints"] = round(time.monotonic() - stage_started, 6)
        latest_grid, target_markets = None, set()
        if session is not None and recovery_day in expected_endpoint_days:
            from scripts.prepare_tw_day_trade_recovery_batch import read_minute_gap_census

            try:
                latest_grid = read_minute_gap_census(state_dir, day=session, markets=markets)
            except (OSError, RuntimeError, ValueError) as error:
                latest_grid = {"status": "waiting_stable_minute_ledger", "reason": str(error)}
            target_markets = {market for market, row in (latest_grid.get("modes") or {}).items()
                              if row["recovery_kind"] != "none"}
            target_markets.update(row["market"] for row in missing_endpoints if row["session_date"] == recovery_day)
            # A complete observed cash curve needs no synthetic carry. Keep the
            # missing execution endpoints untouched for the independent audit.
            if getattr(args, "valuation_only_recovery", False):
                target_markets.difference_update(latest_grid.get("verified_cash_valuation_only", ()))
        if missing_endpoints or target_markets:
            payload = {
                "schema_version": 1,
                "status": "waiting_accepted_endpoints" if missing_endpoints else "waiting_verified_interior_repair",
                "observed_at": observed.isoformat(timespec="seconds"),
                "completed_session_dates": completed,
                "expected_endpoint_session_dates": expected_endpoint_days,
                "missing_endpoint_pairs": len(missing_endpoints),
                "missing_endpoints": missing_endpoints[:50],
                "accepted_endpoint_preflight": endpoint_preflight,
                "latest_postclose_minute_grid": latest_grid,
                "preflight_seconds": preflight_seconds,
                "reason": "Missing execution endpoints and valuations have separate source and accounting gates.",
                "simulation_only": True,
                "production_order_possible": False,
            }
            if recovery_day is not None:
                # Stock execution gaps must not starve independent benchmark
                # detection. An available TX receipt is not a published curve.
                tx_grid = _tx_comparison_grid_state(state_dir, recovery_day)
                if tx_grid["status"] != "verified_grid":
                    tx_grid["source"] = _tx_benchmark_source_state(
                        args.tx_history_root.resolve(), recovery_day, args.fop_capture_root.resolve())
                    if automatic_postclose:
                        # Persist the gap before staging the independent benchmark; the
                        # original writer lock is reused, and stock accounting is untouched.
                        _atomic_json(status_path, {**payload, "tx_comparison_grid":tx_grid})
                        tx_grid = _recover_tx_comparison_if_ready(tx_grid, state_dir=state_dir,
                            session=session, observed=observed, args=args, writer=lock)
                payload["tx_comparison_grid"] = tx_grid
                payload["stock_comparison_source_readback"] = _recover_stock_comparison(
                    state_dir,session,observed,lock,calendar_root=getattr(args,"calendar_root",None))
            if target_markets:
                from scripts.prepare_tw_day_trade_recovery_batch import run_automatic_postclose_recovery
                _atomic_json(status_path, payload)  # the durable census precedes any lengthy repair
                try:
                    valuation_options = ({"valuation_only": True}
                                         if getattr(args, "valuation_only_recovery", False) else {})
                    payload["automatic_postclose_recovery"] = run_automatic_postclose_recovery(
                        live_dir=state_dir, markets_dir=REPO_ROOT / "services/discord_bot/markets",
                        receipt_root=status_path.parent / "postclose_recovery", expected_markets=markets,
                        target_markets=target_markets, observed=observed, **valuation_options)
                except (OSError, ValueError, RuntimeError) as exc:
                    payload["automatic_postclose_recovery"] = {"status": "deferred", "reason": str(exc),
                                                              "error_type": type(exc).__name__}
            _atomic_json(status_path, payload)
            print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
            return

        if session is not None:
            # A timestamp-complete stock series can still be an old flat carry. Verify
            # original observed prices/quality flags even with no strategy gaps.
            stock_readback = _recover_stock_comparison(state_dir,session,observed,lock,
                                                       calendar_root=getattr(args,"calendar_root",None))
            _atomic_json(status_path.parent/"stock_comparison_latest.json",stock_readback)
        completed = expected_endpoint_days
        stage_started = time.monotonic()
        calendar_state = _stock_calendar_source_state(
            getattr(args, "calendar_root", Path("data_tw_public")).resolve(),
            completed[-1],
        )
        preflight_seconds["stock_calendar"] = round(time.monotonic() - stage_started, 6)
        if not calendar_state["ready"]:
            payload = {
                "schema_version": 1,
                "status": "waiting_source",
                "failed_stage": "stock_session_calendar_preflight",
                "observed_at": observed.isoformat(timespec="seconds"),
                "completed_session_dates": completed,
                "source": calendar_state,
                "accepted_endpoint_preflight": endpoint_preflight,
                "preflight_seconds": preflight_seconds,
                "retry_contract": (
                    "Retry on verified TAIEX calendar publication or the next "
                    "post-close timer; do not start price queries or a "
                    "benchmark rebuild without this source"
                ),
                "simulation_only": True,
                "production_order_possible": False,
            }
            _atomic_json(status_path, payload)
            print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
            return

        scope_clock = time.monotonic()
        official_scope = _official_session_scope_state(
            getattr(args, "calendar_root", Path("data_tw_public")).resolve(), completed)
        preflight_seconds["official_session_scope"] = round(time.monotonic() - scope_clock, 6)
        if (not official_scope.get("ready")
                or official_scope.get("sha256") != calendar_state.get("sha256")):
            payload = {
                "schema_version": 1,
                "status": "waiting_unrecorded_official_sessions",
                "observed_at": observed.isoformat(timespec="seconds"),
                "completed_session_dates": completed,
                "official_scope": official_scope,
                "accepted_endpoint_preflight": endpoint_preflight,
                "preflight_seconds": preflight_seconds,
                "reason": "The official calendar and recorded account sessions differ or changed; inspect missing-session evidence before rebuilding.",
                "simulation_only": True,
                "production_order_possible": False,
            }
            _atomic_json(status_path, payload)
            print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
            return

        # A prior waiting-source result is not completion. Verify the exact
        # futures benchmark receipt on every retry, after the calendar scope.
        stage_started = time.monotonic()
        source_state = _tx_benchmark_source_state(
            getattr(args, "tx_history_root", Path("data_tw_index_futures/shioaji_history/TXFR1")).resolve(),
            completed[-1],
            getattr(args, "fop_capture_root", Path("data_tw_index_derivatives_ticks/shioaji_fop_captures")).resolve(),
        )
        preflight_seconds["benchmark_source"] = round(time.monotonic() - stage_started, 6)
        if not source_state["ready"]:
            payload = {
                "schema_version": 1, "status": "waiting_source",
                "failed_stage": "benchmark_source_preflight",
                "observed_at": observed.isoformat(timespec="seconds"),
                "completed_session_dates": completed, "source": source_state,
                "official_scope": official_scope,
                "accepted_endpoint_preflight": endpoint_preflight,
                "preflight_seconds": preflight_seconds,
                "retry_contract": "Retry when a verified futures benchmark source becomes available; no subprocess was started.",
                "simulation_only": True, "production_order_possible": False,
            }
            if (session is not None and recovery_day == completed[-1]
                    and not historical_query_is_protected(observed)):
                chart = _tx_comparison_grid_state(state_dir, recovery_day)
                chart["source"] = source_state
                payload["tx_comparison_grid"] = _recover_tx_comparison_if_ready(
                    chart, state_dir=state_dir, session=session, observed=observed, args=args, writer=lock,
                )
            _atomic_json(status_path, payload)
            print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
            return

        validation_clock = time.monotonic()
        check_clock = validation_clock
        try:
            strategy_validation = _validate_current(
                state_dir,
                completed_session_dates=completed,
                expected_markets=markets,
            )
        except (OSError, RuntimeError, TypeError, ValueError):
            strategy_validation = None
        preflight_seconds["strategy_validation"] = round(time.monotonic() - check_clock, 6)
        check_clock = time.monotonic()
        price_validation = _proven_price_state_from_curve_validation(
            strategy_validation,
            completed_session_dates=completed,
            expected_markets=markets,
        )
        if price_validation is None:
            try:
                price_validation = _inspect_strategy_price_provenance(
                    state_dir,
                    completed_session_dates=completed,
                    expected_markets=markets,
                )
            except (OSError, RuntimeError, TypeError, ValueError, json.JSONDecodeError):
                price_validation = None
        preflight_seconds["strategy_price_provenance"] = round(time.monotonic() - check_clock, 6)
        check_clock = time.monotonic()
        try:
            benchmark_validation = _validate_benchmarks(
                state_dir,
                completed_session_dates=completed,
            )
        except (OSError, RuntimeError, TypeError, ValueError):
            benchmark_validation = None
        preflight_seconds["benchmark_validation"] = round(time.monotonic() - check_clock, 6)
        preflight_seconds["existing_validation"] = round(time.monotonic() - validation_clock, 6)
        price_provenance_ready = bool(
            price_validation is not None
            and int(price_validation.get("unverified_opening_rows") or 0) == 0
            and int(price_validation.get("unverified_interior_rows") or 0) == 0
        )
        authorized_cost_only = bool(
            price_validation is not None
            and type(price_validation.get("authorized_provisional_opening_rows")) is int
            and price_validation["authorized_provisional_opening_rows"] > 0
            and price_validation.get("unverified_opening_rows")
                == price_validation["authorized_provisional_opening_rows"]
            and price_validation.get("unverified_interior_rows") == 0
            and price_validation.get("market_price_completeness_verified") is False)
        if (
            strategy_validation is not None
            and benchmark_validation is not None
            and (price_provenance_ready or authorized_cost_only)
        ):
            payload = {
                "schema_version": 1,
                "status": "verified_with_data_gaps" if authorized_cost_only else "ready",
                "action": (("no_op_authorized_provisional_first_bar_valuation"
                            if price_validation.get("provisional_opening_reference_policy") == "later_first_bar"
                            else "no_op_authorized_provisional_cost_valuation")
                           if authorized_cost_only else "no_op_already_complete"),
                "observed_at": observed.isoformat(timespec="seconds"),
                "completed_session_dates": completed,
                "accepted_endpoint_preflight": endpoint_preflight,
                "stage_seconds": preflight_seconds,
                "validation": {
                    "strategy": strategy_validation,
                    "strategy_price_provenance": price_validation,
                    "benchmarks": benchmark_validation,
                },
                "simulation_only": True,
                "production_order_possible": False,
            }
            _atomic_json(status_path, payload)
            print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
            return

        # The worker always publishes rebuilt marks.  Skipping API fallback
        # does not make that write safe during the protected live window.
        if historical_query_is_protected(observed):
            payload = {
                "schema_version": 1,
                "status": "waiting_live_priority_window",
                "observed_at": observed.isoformat(timespec="seconds"),
                "completed_session_dates": completed,
                "strategy_price_provenance": price_validation,
                "retry_contract": (
                    "scheduled post-close attempts at 14:35, 15:30 and 18:00; "
                    "do not compete with live quote traffic before 14:31"
                ),
                "simulation_only": True,
                "production_order_possible": False,
            }
            _atomic_json(status_path, payload)
            print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
            return

        output_root.mkdir(parents=True, exist_ok=True)
        benchmark_command = [
            sys.executable,
            str(
                REPO_ROOT
                / "scripts"
                / "rebuild_tw_day_trade_benchmark_history.py"
            ),
            "--state-dir",
            str(state_dir),
            "--start-date",
            completed[0],
            "--end-date",
            completed[-1],
            "--fop-capture-root",
            str(getattr(
                args,
                "fop_capture_root",
                Path("data_tw_index_derivatives_ticks/shioaji_fop_captures"),
            ).resolve()),
            "--tx-history-root",
            str(getattr(
                args,
                "tx_history_root",
                Path("data_tw_index_futures/shioaji_history/TXFR1"),
            ).resolve()),
        ]
        benchmark_started = datetime.now(TAIPEI)
        benchmark_clock = time.monotonic()
        benchmark_process = subprocess.run(
            benchmark_command,
            cwd=REPO_ROOT,
            check=False,
            capture_output=True,
            text=True,
        )
        preflight_seconds["benchmark_rebuild"] = round(time.monotonic() - benchmark_clock, 6)
        if benchmark_process.returncode != 0:
            stderr_tail = benchmark_process.stderr.strip()[-4000:]
            stdout_tail = benchmark_process.stdout.strip()[-4000:]
            payload = {
                "schema_version": 1,
                "status": "failed",
                "failed_stage": "benchmark_history_rebuild",
                "observed_at": datetime.now(TAIPEI).isoformat(timespec="seconds"),
                "started_at": benchmark_started.isoformat(timespec="seconds"),
                "completed_session_dates": completed,
                "returncode": benchmark_process.returncode,
                "stage_seconds": preflight_seconds,
                "stderr_tail": stderr_tail,
                "stdout_tail": stdout_tail,
                "simulation_only": True,
                "production_order_possible": False,
            }
            _atomic_json(status_path, payload)
            if stdout_tail:
                print(stdout_tail, file=sys.stdout, flush=True)
            if stderr_tail:
                print(stderr_tail, file=sys.stderr, flush=True)
            raise RuntimeError(
                "benchmark-history rebuild failed with "
                f"{benchmark_process.returncode}"
            )
        if benchmark_process.stdout.strip():
            print(benchmark_process.stdout.strip(), flush=True)
        if benchmark_process.stderr.strip():
            print(benchmark_process.stderr.strip(), file=sys.stderr, flush=True)

        command = [
            sys.executable,
            str(REPO_ROOT / "scripts" / "rebuild_tw_day_trade_minute_curves.py"),
            "--state-dir",
            str(state_dir),
            "--start-date",
            completed[0],
            "--end-date",
            completed[-1],
            "--output-dir",
            str(output_root),
            "--simulation",
            "--max-traffic-fraction",
            str(HISTORICAL_MAX_TRAFFIC_FRACTION),
            "--publish",
        ]
        for session_date in completed:
            command.extend(["--expected-session-date", session_date])
        for market in sorted(markets):
            command.extend(["--expected-market", market])
        if not args.no_fetch:
            command.append("--fetch-missing-kbars")
        if price_validation is not None and int(price_validation.get("unverified_opening_rows") or 0) > 0:
            command.append("--revalue-opening-marks")
        has_margin_carry = any(m.get("margin_carry_contract") == MARGIN_CARRY_CONTRACT
                              for m in _object(state_dir / "state.json").get("modes", {}).values())
        if price_provenance_ready and (strategy_validation is not None or has_margin_carry):
            command.append("--validate-existing-strategy-marks")
        elif has_margin_carry:
            command.append("--revalue-carried-marks")
        elif price_validation is not None and not price_provenance_ready:
            command.append("--repair-unverified-strategy-marks")
        started = datetime.now(TAIPEI)
        minute_clock = time.monotonic()
        completed_process = subprocess.run(
            command,
            cwd=REPO_ROOT,
            check=False,
            capture_output=True,
            text=True,
        )
        preflight_seconds["minute_curve_rebuild"] = round(time.monotonic() - minute_clock, 6)
        if completed_process.returncode != 0:
            stderr_tail = completed_process.stderr.strip()[-4000:]
            stdout_tail = completed_process.stdout.strip()[-4000:]
            payload = {
                "schema_version": 1,
                "status": "failed",
                "observed_at": datetime.now(TAIPEI).isoformat(timespec="seconds"),
                "started_at": started.isoformat(timespec="seconds"),
                "completed_session_dates": completed,
                "returncode": completed_process.returncode,
                "stage_seconds": preflight_seconds,
                "stderr_tail": stderr_tail,
                "stdout_tail": stdout_tail,
                "simulation_only": True,
                "production_order_possible": False,
            }
            _atomic_json(status_path, payload)
            if stdout_tail:
                print(stdout_tail, file=sys.stdout, flush=True)
            if stderr_tail:
                print(stderr_tail, file=sys.stderr, flush=True)
            raise RuntimeError(
                f"minute-curve rebuild failed with {completed_process.returncode}"
            )
        if completed_process.stdout.strip():
            print(completed_process.stdout.strip(), flush=True)
        if completed_process.stderr.strip():
            print(completed_process.stderr.strip(), file=sys.stderr, flush=True)
        validation_clock = time.monotonic()
        try:
            strategy_validation = _validate_current(
                state_dir,
                completed_session_dates=completed,
                expected_markets=markets,
            )
            price_validation = _proven_price_state_from_curve_validation(
                strategy_validation,
                completed_session_dates=completed,
                expected_markets=markets,
            )
            if price_validation is None:
                price_validation = _inspect_strategy_price_provenance(
                    state_dir,
                    completed_session_dates=completed,
                    expected_markets=markets,
                )
            if (int(price_validation.get("unverified_opening_rows") or 0) != 0
                    or int(price_validation.get("unverified_interior_rows") or 0) != 0):
                raise RuntimeError(
                    "minute-curve rebuild left unverified opening/interior strategy prices: "
                    f"{price_validation['unverified_sample']}"
                )
            benchmark_validation = _validate_benchmarks(
                state_dir,
                completed_session_dates=completed,
            )
        except (OSError, RuntimeError, TypeError, ValueError) as error:
            preflight_seconds["post_validation"] = round(time.monotonic() - validation_clock, 6)
            _atomic_json(status_path, {
                "schema_version": 1,
                "status": "failed",
                "failed_stage": "post_publication_validation",
                "observed_at": datetime.now(TAIPEI).isoformat(timespec="seconds"),
                "started_at": started.isoformat(timespec="seconds"),
                "completed_session_dates": completed,
                "stage_seconds": preflight_seconds,
                "error_type": type(error).__name__,
                "error": str(error)[-4000:],
                "simulation_only": True,
                "production_order_possible": False,
            })
            raise
        preflight_seconds["post_validation"] = round(time.monotonic() - validation_clock, 6)
        public_history_prewarm = _prewarm_public_history()
        preflight_seconds["public_history_prewarm"] = public_history_prewarm.get(
            "elapsed_seconds", 0.0
        )
        payload = {
            "schema_version": 1,
            "status": "ready",
            "action": "benchmarks_and_minute_curves_rebuilt_and_published",
            "observed_at": datetime.now(TAIPEI).isoformat(timespec="seconds"),
            "started_at": started.isoformat(timespec="seconds"),
            "completed_session_dates": completed,
            "accepted_endpoint_preflight": endpoint_preflight,
            "stage_seconds": preflight_seconds,
            "public_history_prewarm": public_history_prewarm,
            "validation": {
                "strategy": strategy_validation,
                "strategy_price_provenance": price_validation,
                "benchmarks": benchmark_validation,
            },
            "simulation_only": True,
            "production_order_possible": False,
        }
        _atomic_json(status_path, payload)
        print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
