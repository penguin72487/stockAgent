"""Read the signal producer's published pointers without reading a paper ledger.

These are model targets, not orders, positions, or evidence of a fill.  Each
mode is independently fenced by its atomic pointer and identity-checked
execution payload so a changing ledger cannot delay the first signal view.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from functools import lru_cache
import json
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from stockagent import private_json
from stockagent.live.market_config import load_market_configs, resolved_live_output_dir
from stockagent.live.public_dashboards import public_paper_signal_key
from stockagent.live.signal_artifacts import read_execution_weight_rows, signal_publication_pointer
from stockagent.live.tw_day_trade_daily_references import (
    REFERENCE_HEADS, clock as reference_clock, validate_reference,
)
from stockagent.live.tw_day_trade_dashboard import (
    TW_DAY_TRADE_DASHBOARD_ROLLOVER, dashboard_session_clock,
)


_TAIPEI = ZoneInfo("Asia/Taipei")
_MAX_POINTER_BYTES = 64 * 1024
_MAX_SUMMARY_BYTES = 16 * 1024 * 1024
_MAX_WEIGHTS_BYTES = 16 * 1024 * 1024
_MAX_ROWS = 20_000


def _signature(path: Path) -> tuple[int, int, int, int, int]:
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _object(path: Path, maximum_bytes: int) -> dict[str, Any]:
    before = _signature(path)
    if before[2] > maximum_bytes:
        raise ValueError("published artifact too large")
    value = private_json.loads(path.read_bytes())
    if before != _signature(path) or not isinstance(value, dict):
        raise ValueError("published artifact changed or is not an object")
    return value


def _artifact_path(repo: Path, root: Path, value: Any, filename: str) -> Path:
    if not isinstance(value, str) or not value:
        raise ValueError("missing artifact path")
    path = Path(value)
    path = (path if path.is_absolute() else repo / path).resolve(strict=True)
    if path.name != filename or not path.is_relative_to(root):
        raise ValueError("artifact is outside its configured signal root")
    return path


def _time(value: Any, session: str) -> str:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.astimezone(_TAIPEI).date().isoformat() != session:
        raise ValueError("invalid signal time")
    return str(value)


@lru_cache(maxsize=48)
def _read_market(
    repo_string: str, root_string: str, market: str, session: str,
    pointer_signature: tuple[int, int, int, int, int],
    pointer_name: str = 'latest_signal.json', source_generations: tuple | None = None,
) -> tuple[dict[str, Any], tuple[dict[str, Any], ...]]:
    repo, root = Path(repo_string), Path(root_string)
    phase = next((key for key, name in REFERENCE_HEADS.items() if pointer_name == name), None)
    if pointer_name not in {'latest_signal.json','latest_reference.json'} and phase is None:
        raise ValueError('unknown publication channel')
    pointer_path = root / pointer_name
    if _signature(pointer_path) != pointer_signature:
        raise ValueError("signal pointer changed")
    pointer = _object(pointer_path, _MAX_POINTER_BYTES)
    signal_id = pointer.get("signal_id")
    if (pointer.get("schema_version") != 2 or pointer.get("market") != market
            or not isinstance(signal_id, str) or not signal_id
            or Path(signal_id).name != signal_id or "\\" in signal_id):
        raise ValueError("signal pointer identity mismatch")
    ready_at = _time(pointer.get("signal_ready_at"), session)
    artifact_at = _time(pointer.get("artifact_published_at"), session)
    summary_path = _artifact_path(repo, root, pointer.get("summary_path"), "summary.json")
    weights_path = _artifact_path(repo, root, pointer.get("execution_weights_path"), "execution_weights.json")
    if summary_path.parent != weights_path.parent or summary_path.parent.name != signal_id:
        raise ValueError("signal artifact location mismatch")
    generations = (_signature(summary_path), _signature(weights_path))
    if source_generations is not None and source_generations != generations:
        raise ValueError('publication members changed before read')
    summary = _object(summary_path, _MAX_SUMMARY_BYTES)
    if (summary.get("market") != market or summary.get("signal_id") != signal_id
            or str(summary.get("asof_date") or "")[:10] != session
            or summary.get("execution_mode") != "tw_day_trade"
            or summary.get("day_trade_model_observation") != "session_open"
            or summary.get("signal_ready_at") != ready_at):
        raise ValueError("signal summary identity mismatch")
    reference_fields = {}
    if phase is not None:
        if summary.get("artifact_published_at") != artifact_at:
            raise ValueError("reference artifact clock mismatch")
        generation = validate_reference(pointer, summary, phase=phase)
        reference_fields = {
            "reference_phase": phase, "reference_session_date": generation.session_date,
            "source_accepted_at": generation.source_ready_at,
            "reference_published_at": pointer["reference_evidence"]["published_at"],
        }
        if phase == "futures_preopen":
            # This is a source count, not the restricted provider's quotes.
            reference_fields["futures_input_count"] = summary["futures_preview"]["used_count"]
    revision = summary.get("opening_signal_revision") or {}
    if not isinstance(revision, dict):
        raise ValueError("invalid signal revision")
    revision_index = revision.get("index")
    if revision_index is not None and (type(revision_index) is not int or revision_index < 0):
        raise ValueError("invalid signal revision index")
    weights_signature = _signature(weights_path)
    if weights_signature[2] > _MAX_WEIGHTS_BYTES:
        raise ValueError("execution payload too large")
    source_rows = read_execution_weight_rows(weights_path, market=market, signal_id=signal_id)
    if len(source_rows) > _MAX_ROWS or _signature(weights_path) != weights_signature:
        raise ValueError("execution payload changed or too large")
    public_key = public_paper_signal_key({"market": market, "session_date": session, "signal_id": signal_id})
    rows: list[dict[str, Any]] = []
    for source in source_rows:
        # The shared artifact reader already validates symbol identity and
        # finite numeric weights for both the dashboard and the executor.
        symbol, weight = source["symbol"], source["target_weight"]
        if weight == 0:
            continue
        name = source.get("name")
        rows.append({"market": market, "symbol": symbol,
                     "name": name if isinstance(name, str) and len(name) <= 128 else "",
                     "target_weight": weight, "side": "long" if weight > 0 else "short",
                     "public_signal_key": public_key})
    if (_signature(pointer_path) != pointer_signature
            or (_signature(summary_path),_signature(weights_path)) != generations):
        raise ValueError("signal pointer changed during read")
    return ({"status": "published", "signal_ready_at": ready_at,
             "artifact_published_at": artifact_at, "revision_index": revision_index,
             "completed_session_calculation": summary.get("price_source") == "panel_close",
             "execution_preview_only": summary.get("execution_preview_only") is True,
             "publication_channel": ('opening' if signal_publication_pointer(summary) == 'latest_signal.json'
                                     else 'reference'),
             "price_data_date": str(summary.get("price_data_date") or "")[:10],
             "target_count": len(rows), "public_signal_key": public_key, **reference_fields}, tuple(rows))


def _read_pointer(repo: Path, root: Path, market: str, name: str, now: datetime):
    """Cache only exact pointer AND immutable member generations; no tree scan."""
    path = root/name
    signature = _signature(path)
    pointer = _object(path,_MAX_POINTER_BYTES)
    ready = datetime.fromisoformat(str(pointer.get('signal_ready_at','')).replace('Z','+00:00'))
    if ready.utcoffset() is None:
        raise ValueError('publication clock is not timezone aware')
    publication_day = ready.astimezone(_TAIPEI).date().isoformat()
    summary = _artifact_path(repo,root,pointer.get('summary_path'),'summary.json')
    weights = _artifact_path(repo,root,pointer.get('execution_weights_path'),'execution_weights.json')
    generations = (_signature(summary),_signature(weights))
    detail,rows = _read_market(str(repo),str(root),market,publication_day,signature,name,generations)
    artifact = datetime.fromisoformat(detail['artifact_published_at'].replace('Z','+00:00'))
    if (artifact < ready or artifact > now or _signature(path) != signature
            or (_signature(summary),_signature(weights)) != generations):
        raise ValueError('publication is future or changed after read')
    if detail.get("reference_phase") and reference_clock(detail["reference_published_at"]) > now:
        raise ValueError("reference publication is in the future")
    return detail,rows,publication_day


def build_published_signal_snapshot(*, repo_root: Path, observed_at: datetime | None = None,
                                    stock_symbol: str | None = None,
                                    include_references: bool = True) -> dict[str, Any]:
    """Return targets for the dashboard's verified session, not calendar midnight."""
    repo = Path(repo_root).resolve(strict=True)
    now = observed_at or datetime.now(_TAIPEI)
    if now.tzinfo is None:
        raise ValueError("observation time must be timezone-aware")
    clock = dashboard_session_clock(now)
    session = clock.get("display_session_date")
    configs = load_market_configs(repo / "services/discord_bot/markets")
    modes, rows = [], []
    reference_modes, reference_rows = [], []
    futures_modes, futures_rows = [], []
    completed_modes, completed_rows = [], []
    local_now = now.astimezone(_TAIPEI)
    # The previous trading session is the last display day before this
    # session's actual rollover, not before an independent 08:30 phase clock.
    previous_session = None
    if session and include_references:
        rollover = datetime.combine(date.fromisoformat(session), TW_DAY_TRADE_DASHBOARD_ROLLOVER, _TAIPEI)
        previous_session = dashboard_session_clock(rollover - timedelta(microseconds=1)).get("display_session_date")
    if previous_session == session:
        previous_session = None
    completed_ceiling = (previous_session if session == local_now.date().isoformat()
        and local_now.time() < time(13, 30) else session)

    def include(target, candidates):
        target.extend(candidates if stock_symbol is None else
                      (row for row in candidates if row["symbol"].removesuffix(".TW").removesuffix(".TWO") == stock_symbol))

    for market, config in sorted(configs.items()):
        if not config.enabled or not config.day_trade_simulation_enabled:
            continue
        mode: dict[str, Any] = {"market": market, "label": config.label}
        if session is None:
            mode.update(status="calendar_unverified")
            modes.append(mode)
            continue
        configured_root = resolved_live_output_dir(config)
        root = (configured_root if configured_root.is_absolute() else repo / configured_root).resolve()
        legacy_reference = None
        try:
            detail,target_rows,published_day = _read_pointer(repo,root,market,'latest_signal.json',now)
            if detail['publication_channel'] == 'reference':
                # Migration compatibility only: read it as a reference, never
                # an opening decision. The new producer no longer writes here.
                legacy_reference = (detail,target_rows)
                mode.update(status='waiting')
            elif published_day < session:
                # A fully verified prior session is normal until the producer
                # publishes today's opening head. Never carry its target rows.
                mode.update(status="waiting")
            elif published_day != session:
                raise ValueError('opening signal belongs to another session')
            else:
                mode.update(detail)
                include(rows, target_rows)
        except FileNotFoundError:
            mode.update(status="waiting")
        except (OSError, TypeError, ValueError, json.JSONDecodeError):
            mode.update(status="unavailable")
        modes.append(mode)
        if not include_references:
            continue
        try:
            try:
                detail, candidate_rows, _ = _read_pointer(repo, root, market, REFERENCE_HEADS["close"], now)
            except FileNotFoundError:
                try:
                    detail, candidate_rows, _ = _read_pointer(repo, root, market, "latest_reference.json", now)
                except FileNotFoundError:
                    if legacy_reference is None:
                        raise
                    detail, candidate_rows = legacy_reference
            price_day = detail['price_data_date']
            close = datetime.fromisoformat(price_day+'T13:30:00+08:00')
            ready = datetime.fromisoformat(detail['signal_ready_at'].replace('Z','+00:00'))
            if (detail['publication_channel'] != 'reference' or not detail['completed_session_calculation']
                    or not detail['execution_preview_only'] or not completed_ceiling
                    or price_day > completed_ceiling or ready < close
                    or (not detail.get("reference_phase") and price_day != completed_ceiling)):
                raise ValueError('reference is not the verified latest completed-session calculation')
            ref = {'market':market,'label':config.label,**detail,
                   'reference_only':True,'opening_execution_eligible':False,
                   'stale':price_day != completed_ceiling}
            completed_modes.append(ref)
            include(completed_rows, candidate_rows)
        except (OSError,TypeError,ValueError,json.JSONDecodeError):
            pass
        for phase, phase_modes, phase_rows in (
                ("preopen", reference_modes, reference_rows),
                ("futures_preopen", futures_modes, futures_rows)):
            try:
                detail, candidate_rows, _ = _read_pointer(repo, root, market, REFERENCE_HEADS[phase], now)
                if (detail["reference_session_date"] == session and previous_session
                        and detail["price_data_date"] == previous_session):
                    phase_modes.append({"market": market, "label": config.label, **detail,
                                        "reference_only": True, "opening_execution_eligible": False})
                    include(phase_rows, candidate_rows)
            except (OSError, TypeError, ValueError):
                pass
    rows.sort(key=lambda row: (-abs(row["target_weight"]), row["market"], row["symbol"]))
    reference_rows.sort(key=lambda row: (-abs(row["target_weight"]), row["market"], row["symbol"]))
    futures_rows.sort(key=lambda row: (-abs(row["target_weight"]), row["market"], row["symbol"]))
    completed_rows.sort(key=lambda row: (-abs(row['target_weight']),row['market'],row['symbol']))
    from stockagent.live.tw_intraday_research_preview import visible as visible_intraday_research
    research = (visible_intraday_research(repo, session, now, markets=(mode["market"] for mode in modes))
                if include_references else [])
    if stock_symbol is not None:
        research = [{**record,"rows":[r for r in record["rows"]
                     if r["symbol"].removesuffix(".TW").removesuffix(".TWO") == stock_symbol]} for record in research]
    return {"schema_version": 1, "simulation_only": True, "production_order_possible": False,
            "session_date": session, "modes": modes, "rows": rows,
            "reference_schedule": {"expected_close_date": completed_ceiling,
                                   "expected_preopen_session": session,
                                   "previous_price_date": previous_session},
            "preopen_reference": {"modes": reference_modes, "rows": reference_rows},
            "intraday_research": research,
            "futures_preopen_reference": {"modes": futures_modes, "rows": futures_rows},
            "completed_reference": {"modes": completed_modes, "rows": completed_rows}}
