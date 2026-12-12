"""Isolated non-executable TW model output. Never writes an execution pointer, order, or ledger."""
from __future__ import annotations

from collections import Counter
from datetime import date, datetime, time
from functools import lru_cache
import hashlib
import json
import math
from pathlib import Path
import re
from zoneinfo import ZoneInfo

from downloader.artifact_io import atomic_write_json

TZ = ZoneInfo("Asia/Taipei")
CONTRACT = "tw_intraday_non_executable_model_preview_v1"
_MARKET_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,127}")
# Wait on the model owner's condition, not on a fixed sampling phase. Formal
# jobs retain their priority. The next minute coalesces any still-running job.
GPU_WAIT_SECONDS = 55.0
_PRIOR_LIQUIDATION_STATUS = "critical_prior_inventory_liquidation"


def store(root):
    return Path(root)/"service_data/discord_bot/intraday_research"


def registered_markets(configs):
    """Use the same enabled formal paper roster as the dashboard.

    A mode's independent original-input and prior-inventory checks are still
    required before it can calculate. Do not glob previously published files.
    """
    return tuple(sorted(market for market, cfg in configs.items()
                        if _MARKET_ID.fullmatch(market) and cfg.enabled and cfg.day_trade_simulation_enabled))


def least_recent_first(root, day, markets):
    """Missing publications go first. File times only order work, never date a signal."""
    directory = store(root) / day
    def last_publication(market):
        try:
            return (directory / (market + ".json")).stat().st_mtime_ns
        except FileNotFoundError:
            return -1
    return sorted(markets, key=last_publication)


def dispatch_research_tasks(pending, order, start):
    """At most one job per mode, without waiting for a different mode to finish."""
    for market in order:
        previous = pending.get(market)
        if previous is None or previous.done():
            pending[market] = start(market)


def _hash(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",",":"),
                                     allow_nan=False).encode()).hexdigest()


def _clock(value):
    t=datetime.fromisoformat(str(value).replace("Z","+00:00"))
    if t.utcoffset() is None:raise ValueError("research clock must be timezone-aware")
    return t.astimezone(TZ)


def blocked_prior(mode, day):
    """Only prior inventory lacking a complete terminal/carry pair. Never admit ledger corruption."""
    if not isinstance(mode, dict) or mode.get("ledger_state_divergence"):
        return False
    status = str(mode.get("engine_status", ""))
    if status.startswith("critical") and status != _PRIOR_LIQUIDATION_STATUS:
        return False
    session=mode.get("session_date");n=mode.get("open_position_count")
    return bool(isinstance(session,str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}",session) and session<day
                and type(n) is int and n>0 and (mode.get("margin_carry_position_count")!=n
                    or not all(str(mode.get(k) or "").startswith(session+"T")
                               for k in ("closing_auction_settled_at","residual_conversion_completed_at"))))


def publish(root, *, market, markets, result, prefetch, input_hash, computed_at, prior, release):
    """Persist the full private input evidence first; publish only an allowlisted research view."""
    computed=_clock(computed_at);day=computed.date().isoformat();received=_clock(prefetch.received_at_utc)
    if (market not in markets or not _MARKET_ID.fullmatch(market)
            or not (time(9)<=computed.time()<time(13,20)) or received.date()!=computed.date()
            or received>computed or not re.fullmatch("[0-9a-f]{64}",input_hash) or not blocked_prior(prior,day)):
        raise ValueError("not an eligible same-session non-executable preview")
    sm=result.summary
    if (sm.get("market")!=market or sm.get("day_trade_model_observation")!="session_open"
            or sm.get("simulation_replay") or str(sm.get("asof_date",""))[:10]!=day
            or not sm.get("checkpoint_fingerprint") or not sm.get("config_fingerprint") or not release):
        raise ValueError("model, session or checkpoint provenance absent")
    sources={};targets=[];counts=Counter()
    for row in result.weights_rows:
        symbol=str(row["symbol"])
        if not symbol or symbol in sources:raise ValueError("duplicate/empty research symbol")
        w=float(row["target_weight"]); price=row.get("model_input_price")
        basis=row.get("model_input_price_basis");source_day=row.get("model_input_price_source_date")
        if not math.isfinite(w):raise ValueError("nonfinite research target")
        if price is not None:
            if not isinstance(price,(int,float)) or not math.isfinite(price) or price<=0 or not isinstance(source_day,str):
                raise ValueError("invalid observed model input")
            d=date.fromisoformat(source_day)
            if (basis=="session_open" and source_day!=day) or d>computed.date():
                raise ValueError("noncausal model price")
        group="open" if price is not None and basis=="session_open" else "prior" if price is not None else "unavailable"
        counts[group]+=1
        sources[symbol]=[basis,source_day,price,row.get("model_weight"),w]
        if w:targets.append({"symbol":symbol,"target_weight":w})
    if not counts["open"]:raise ValueError("no confirmed current-session input")
    targets.sort(key=lambda r:(-abs(r["target_weight"]),r["symbol"]))
    private={"contract":CONTRACT,"market":market,"day":day,"computed_at":computed.isoformat(),
        "source_received_at":received.isoformat(),"source":str(prefetch.snapshot.source),
        "source_snapshot_clock":prefetch.snapshot.timestamp,"opening_input_hash":input_hash,"request_key":prefetch.request_key,
        "code_release":release,"checkpoint":sm["checkpoint_fingerprint"],"config":sm["config_fingerprint"],
        "fold":sm["fold_id"],"panel_date":sm.get("panel_date"),"panel_source":sm.get("completed_panel_source_fingerprint"),
        "model_row_fields":["model_input_price_basis","source_date","model_input_price","model_weight","target_weight"],
        "model_rows":sources}
    proof=_hash(private);directory=store(root)/day
    atomic_write_json(directory/"proofs"/(proof+".json"),private,durable=True)
    view={"contract":CONTRACT,"market":market,"session_date":day,"computed_at":computed.isoformat(),
          "source_received_at":received.isoformat(),"opening_count":counts["open"],"prior_count":counts["prior"],
          "unknown_count":counts["unavailable"],"axis_count":len(sources),"proof":proof,"rows":targets,
          "executable":False,"simulation_orders":False,"ledger_writes":False}
    view["public_sha256"]=_hash(view)
    atomic_write_json(directory/(market+".json"),view,durable=True)
    return view


@lru_cache(maxsize=32)
def _public_file(path, sig):
    if sig.st_size>2*1024**2 or path.is_symlink():raise ValueError("invalid research view")
    x=json.loads(path.read_bytes())
    if x.pop("public_sha256",None)!=_hash(x):
        raise ValueError("research output checksum mismatch")
    if (x.get("contract")!=CONTRACT or x.get("session_date")!=path.parent.name or x.get("market")!=path.stem
            or any(x.get(k) is not False for k in ("executable","simulation_orders","ledger_writes"))
            or not isinstance(x.get("rows"),list) or len(x["rows"])>6000
            or not re.fullmatch("[0-9a-f]{64}",str(x.get("proof","")))):
        raise ValueError("unverified research view")
    proofpath=path.parent/"proofs"/(x["proof"]+".json")
    if not proofpath.is_file() or proofpath.is_symlink():
        raise ValueError("research evidence missing")
    stamps=(_clock(x["source_received_at"]),_clock(x["computed_at"]))
    if stamps[0]>stamps[1] or any(s.date().isoformat()!=x["session_date"] for s in stamps):
        raise ValueError("invalid clocks")
    counts=[x[k] for k in ("opening_count","prior_count","unknown_count","axis_count")]
    if any(type(v) is not int or v<0 for v in counts) or not counts[0] or sum(counts[:3])!=counts[3] or len(x["rows"])>counts[3]:
        raise ValueError("invalid research coverage")
    rows=[];seen=set()
    for r in x["rows"]:
        ticker=r["symbol"];w=r["target_weight"]
        if (not isinstance(ticker,str) or len(ticker)>35 or ticker in seen or not ticker
                or type(w) not in (float,int) or not math.isfinite(w) or not w):raise ValueError("invalid target")
        seen.add(ticker);rows.append({"symbol":ticker,"target_weight":w})
    # No private prices, provider source paths, raw account details or formal signal key.
    if path.stat().st_mtime_ns!=sig.st_mtime_ns:raise ValueError("changed research publication")
    return {**{k:x[k] for k in ("market","session_date","computed_at","source_received_at",
            "opening_count","prior_count","unknown_count","axis_count","proof")},"rows":rows,"executable":False}


def visible(root, session, now, *, markets):
    if session!=_clock(now).date().isoformat():return []
    out=[]
    for market in markets:
        if not _MARKET_ID.fullmatch(market):
            continue
        path=store(root)/session/(market+".json")
        try:
            x=_public_file(path,path.stat())
            if _clock(x["computed_at"])<=_clock(now):out.append(x)
        except (OSError,TypeError,ValueError,KeyError):
            continue
    return out


def run_blocked_mode(runtime, cfg, *, now=None):
    """Run only inside the existing native Discord model owner; no separate login or device."""
    from stockagent.live.opening_signal_revision import opening_input_fingerprint
    from stockagent.live.signal_engine import OPENING_PROVISIONAL_REFERENCE_POLICY
    import os
    now=now or (lambda:datetime.now(TZ))
    clock=_clock(now());day=clock.date().isoformat()
    markets = registered_markets(runtime._market_configs())
    if (cfg.market not in markets or not runtime._market_enabled(cfg)
            or not time(9,0,30)<=clock.time()<time(13,20)
            or not runtime._scheduled_market_session_day(cfg,clock)[0]):return None
    def prior():
        receipt = runtime.load_service_sync(runtime._day_trade_state_dir())
        row = runtime.mode_from_service_sync(receipt, cfg.market)
        if isinstance(row, dict) and row.get("engine_status") == _PRIOR_LIQUIDATION_STATUS:
            # The order gate stays closed. This exception is only for model
            # visibility when the same old inventory has a durable, coherent
            # and paper-only receipt, not any other critical state.
            if not (isinstance(receipt, dict) and receipt.get("durability_ack")
                    and receipt.get("ledger_integrity_ready") is True
                    and receipt.get("simulation_only") is True
                    and receipt.get("production_order_possible") is False):
                return None
            try:
                current_clock = _clock(now())
                published_at = _clock(receipt.get("published_at"))
            except (ValueError, TypeError):
                return None
            if (published_at.date() != current_clock.date()
                    or not 0 <= (current_clock - published_at).total_seconds() <= 30):
                return None
        return row
    held=prior()
    if not blocked_prior(held,day) or runtime._day_trade_schedule_state(cfg,day)!="blocked_open_position":return None
    cfg=runtime._effective_market_config(cfg)
    opts=cfg.signal_kwargs(price_source="tw_mis",asof_date=clock.isoformat(),ensure_previous_signal=False,
                          write=False,publish_latest=False,defer_rich_artifacts=True)
    if (opts.get("write") is not False or opts.get("publish_latest") is not False or opts.get("ensure_previous_signal") is not False
            or opts.get("price_source")!="tw_mis" or opts.get("day_trade_opening_reference_policy")!=OPENING_PROVISIONAL_REFERENCE_POLICY
            or opts.get("day_trade_model_observation","session_open")!="session_open"):
        raise ValueError("research requires the original cache-only nonpublishing session-open model")
    release=os.environ.get("STOCKAGENT_SERVICE_CODE_RELEASE")
    if not release:raise ValueError("only a pinned native model owner can publish intraday research")
    # This exact provisional session_open price request reads the canonical
    # collector cache only. Keep expensive preparation outside model admission.
    quote=runtime.prefetch_live_signal_prices(**opts)
    # Keep the ticket for the observation window; several short serial tickets
    # can all expire in a single real GPU busy period. Never hold the GPU while
    # waiting for another mode, writing disk, or deciding whether to reschedule.
    requested = _clock(now())
    remaining = (datetime.combine(clock.date(), time(13,20), tzinfo=TZ) - requested).total_seconds()
    if remaining <= 0 or requested.date() != clock.date():return None
    wait = min(GPU_WAIT_SECONDS, remaining)
    if not runtime._MODEL_INFERENCE_LOCK.acquire(timeout=wait,owner="research-only:"+cfg.market,priority=3):return None
    try:
        observed=_clock(now())
        if observed.date()!=clock.date() or observed.time()>=time(13,20):return None
        quote=runtime.refresh_provisional_opening_prefetch(quote)
        fingerprint=opening_input_fingerprint(quote.request_key,quote.snapshot,session_date=day)
        opts.update(asof_date=_clock(now()).isoformat(),_prefetched_quote=quote)
        continuation=runtime.generate_live_signal(**opts,_defer_cpu_projection=True)
    finally:
        runtime._MODEL_INFERENCE_LOCK.release()
    result=continuation.finish()
    completed=_clock(now())
    current=prior()
    if (completed.date()!=clock.date() or completed.time()>=time(13,20)
            or not blocked_prior(current,day) or current.get("session_date")!=held.get("session_date")
            or runtime._day_trade_schedule_state(cfg,day)!="blocked_open_position"):return None
    return publish(runtime.ROOT,market=cfg.market,markets=markets,result=result,prefetch=quote,input_hash=fingerprint,
                   computed_at=completed,prior=current,release=release)


def run_with_source_retry(runtime, cfg, *, operation=None, monotonic=None, sleep=None):
    """Retry only an actual source writer, without any model or source lease held."""
    from time import monotonic as real_clock, sleep as real_sleep
    from stockagent.live.tw_public_source_guard import TWPublicSourceUpdatePending
    operation = operation or run_blocked_mode
    monotonic, sleep = monotonic or real_clock, sleep or real_sleep
    deadline = monotonic() + GPU_WAIT_SECONDS
    delay = 0.25
    while True:
        try:
            return operation(runtime,cfg)
        except TWPublicSourceUpdatePending:
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise
            sleep(min(remaining,delay))
            delay = min(4.,delay*2)
