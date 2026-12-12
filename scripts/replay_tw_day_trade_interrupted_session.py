#!/usr/bin/env python3
"""Build private minute-replay candidates from a committed, interrupted paper session.

There is deliberately no apply flag. The existing accounting/restore/promotion
owner must independently verify the delta and the original financial generation.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from copy import deepcopy
from datetime import date, datetime, time, timedelta
import json
import math
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import polars as pl

from downloader.artifact_io import atomic_write_json
from downloader.finmind_volume_units import FINMIND_CASH_INTRADAY_SHARE_MULTIPLIERS
from scripts import prepare_finmind_tw_day_trade_repair_source as source
from scripts import prepare_finmind_tw_day_trade_tick_repair_source as ticks
from scripts import repair_tw_day_trade_flat_opening as paper
from scripts.settle_tw_day_trade_official_close import official_closes
from stockagent.live.tw_day_trade_dashboard import _ordered_latest_minute_values, _rows_for_sessions
from stockagent.live.tw_day_trade_service_sync import captured_paper_read_guard
from stockagent.live.signal_artifacts import signal_publication_pointer
from stockagent.live.tw_day_trade_simulation import (
    HISTORICAL_BRACKET_FULL_CROSS_CONTRACT, INTERRUPTED_TARGETS_REPLAY_CONTRACT,
    TERMINAL_CLOSE_UNLIMITED_CONTRACT,
)


def working_scope(mode, day):
    cutoff = datetime.fromisoformat(mode["last_mark_at"])
    if (cutoff.utcoffset() != timedelta(hours=8) or cutoff.date() != day
            or mode["session_date"] != str(day) or not time(9, 1) <= cutoff.time() < time(13, 30)
            or not mode.get("signal_id") or any(mode.get(k) for k in (
                "ledger_state_divergence", "entry_retry_pending_commit", "research_terminal_pending_commit"))):
        raise ValueError("requires a dated, committed intraday account with its original signal")
    owned = {p["symbol"] for p in mode["positions"].values() if p.get("signed_shares")}
    working = {}
    for kind in ("pending_entry_orders", "pending_reduction_orders"):
        working[kind] = {}
        for symbol, order in (mode.get(kind) or {}).items():
            if order.get("status") != "working":
                continue
            qty = order.get("remaining_shares")
            if type(qty) is not int or qty <= 0:
                raise ValueError(f"unknown working quantity: {symbol}/{kind}")
            working[kind][symbol] = qty
    return cutoff, owned, working


def confirmed_modes(live, markets, day):
    with captured_paper_read_guard(live, projection_names=("state.json", "status.json"),
                                   reads_journals=False) as commit:
        state = paper._object(live / "state.json")
        if (not commit or not commit.get("durability_ack") or state.get("simulation_only") is not True
                or state.get("production_order_possible") is not False):
            raise ValueError("requires a committed, acknowledged simulation-only book")
        modes = {m: deepcopy(state["modes"][m]) for m in markets}
        for mode in modes.values():
            working_scope(mode, day)
        identity = {k: commit[k] for k in ("engine_run_id", "state_revision", "durability_ack")}
    return modes, identity


def minute_label(stamp):
    t = stamp.time()
    if time(9) <= t < time(13, 25):
        return stamp.replace(second=0, microsecond=0) + timedelta(minutes=1)
    if (t.hour, t.minute, t.second) in {(13, 30, 0), (13, 33, 0)}:
        return stamp.replace(microsecond=0)
    if (t.hour, t.minute, t.second) == (14, 30, 0):
        return None  # separately matched fixed-price session
    raise ValueError(f"unexpected stock transaction time: {t}")


def tick_bar(rows):
    if not rows:
        return None
    prices = [p for _, p, _ in rows]
    qty = sum(q for _, _, q in rows)
    return dict(open=prices[0], high=max(prices), low=min(prices), close=prices[-1],
                vwap=math.fsum(p*q for _, p, q in rows)/qty, volume_shares=qty)


def bind_bars(frame, tape, venues, day):
    """Never label a bar close as VWAP. Reconcile both sources before using tick turnover."""
    groups = defaultdict(list)
    for symbol, clock, price, quantity in tape.select("stock_id", "Time", "deal_price", "volume").iter_rows():
        stamp = datetime.fromisoformat(f"{day}T{clock}").replace(tzinfo=paper.TAIPEI)
        label = minute_label(stamp)
        if label is None:
            continue
        if (symbol not in venues or not math.isfinite(price) or price <= 0
                or type(quantity) is not int or quantity <= 0):
            raise ValueError("invalid transaction or missing dated stock-unit evidence")
        groups[symbol, label].append((stamp, price, quantity*FINMIND_CASH_INTRADAY_SHARE_MULTIPLIERS[venues[symbol]]))
    for rows in groups.values():
        rows.sort(key=lambda row: row[0])  # stable; preserve native row order at equal clocks
    bars = defaultdict(dict)
    remaining = set(groups)
    for sym, stamp, o, h, l, c, q in frame.select(
            "symbol", "ts", "Open", "High", "Low", "Close", "volume_shares").iter_rows():
        key = (sym, stamp.replace(tzinfo=paper.TAIPEI))
        if q == 0 and key not in remaining:
            continue
        b = tick_bar(groups.get(key, []))
        if not b or [b[k] for k in ("open","high","low","close","volume_shares")] != [o,h,l,c,q]:
            raise ValueError(f"minute/tape OHLC or share volume differs: {sym} {stamp}")
        remaining.remove(key)
        bars[sym][key[1].isoformat(timespec="minutes")] = b
    if remaining:
        raise ValueError(f"unmatched transaction minutes: {len(remaining)}, first={min(remaining)}")
    return bars, groups


def cutoff_bars(bars, groups, symbols, cutoff, *, boundary):
    """Do not reuse volume from before the retained last mark. Bound its precision."""
    floor = cutoff.replace(second=0, microsecond=0)
    label = (floor + timedelta(minutes=1)).isoformat(timespec="minutes")
    # The owner's last_mark_at is serialized to whole seconds. Fractional
    # transactions in that second may be on either side. Run both bounds.
    if not cutoff <= boundary <= cutoff+timedelta(seconds=1):
        raise ValueError("cutoff is outside the persisted clock precision")
    out = {s: dict(bars.get(s, {})) for s in symbols}
    for symbol in symbols:
        selected = [r for r in groups.get((symbol, floor+timedelta(minutes=1)), ()) if r[0] >= boundary]
        b = tick_bar(selected)
        out[symbol].pop(label, None)
        if b:
            out[symbol][label] = b
    return out, floor


def journal(path):
    if not path.is_file():
        return []
    with paper.open_paper_journal(path, "r", encoding="utf-8") as stream:
        return [json.loads(row) for row in stream if row.strip()]


def verify_day_grid(prefix, suffix, market, day, cutoff):
    """Check cardinality, ownership and order; do not deduplicate conflicting NAVs."""
    first = datetime.combine(day, time(9, 1), paper.TAIPEI)
    floor = cutoff.replace(second=0, microsecond=0)
    originals = [r for r in prefix if r.get("market")==market]
    # The live owner appends several observations in one minute. Preserve its
    # complete raw prefix and use the same last-appended edition as the UI.
    # A duplicate in our *new* suffix is not a revision and must still fail.
    rows = _ordered_latest_minute_values({(market,r["minute"]):r for r in originals})
    count = len(rows)
    for i, row in enumerate([*rows, *suffix]):
        expected = first+timedelta(minutes=i)
        stamp = datetime.fromisoformat(row["minute"])
        if (row.get("market") != market or row.get("session_date")!=str(day)
                or stamp.utcoffset()!=timedelta(hours=8) or stamp!=expected
                or (i < count) != (stamp <= floor) or not math.isfinite(float(row["total_equity_twd"]))):
            raise ValueError(f"unexpected, missing or duplicated equity point at {expected}")
    if count+len(suffix)!=270:
        raise ValueError("original plus reconstructed NAV does not cover the 270-minute session")
    return {"points":270,"retained_prefix":count,"reconstructed_suffix":len(suffix),
            "original_observations":len(originals),"raw_prefix_sha256":paper._digest(originals),
            "prefix_sha256":paper._digest(rows),"suffix_sha256":paper._digest(suffix)}


def verify_rejected_targets(original, after, bars, fills):
    """Certify that no frozen working entry was dropped, and none became a fill."""
    from stockagent.live.tw_day_trade_simulation import entry_price_guard_reason
    if any(f["purpose"] in {"entry","entry_completion"} for f in fills):
        return None  # requires the additions/partial-entry accounting verifier
    if any(o.get("status")=="working" for o in (original.get("pending_reduction_orders") or {}).values()):
        return None
    verified = {}
    for symbol, old in (original.get("pending_entry_orders") or {}).items():
        if old.get("status")!="working":
            continue
        new = after["pending_entry_orders"][symbol]
        template = old["position"]
        stamp = datetime.fromisoformat(new["cancelled_at"])
        quote = bars[symbol][stamp.isoformat(timespec="minutes")]
        reason = entry_price_guard_reason(side=template["side"], price=quote["vwap"],
            stop_trigger_price=template["stop_trigger_price"],take_profit_price=template["take_profit_price"])
        if (reason is None or new.get("status")!="cancelled_entry_price_guard" or new.get("last_wait_reason")!=reason
                or new["remaining_shares"]!=old["remaining_shares"] or new["rejected_entry_price"]!=quote["vwap"]
                or stamp<=datetime.fromisoformat(original["last_mark_at"])):
            raise ValueError(f"working target {symbol} has no independently sourced terminal disposition")
        verified[symbol] = {"shares":old["remaining_shares"],"effective_at":stamp.isoformat(),"reason":reason}
    return verified


def replay_one(root, market, original, bars, groups, day, official, proof_sha, recorded, boundary, *, boundary_only=False):
    cutoff, owned, orders = working_scope(original, day)
    symbols = owned | set().union(*orders.values())
    selected, start = cutoff_bars(bars, groups, symbols, cutoff, boundary=boundary)
    paper._write_private_paper_seed(root, market, original)
    engine = paper.TwDayTradeSimulationEngine(root, publication_clock=lambda: recorded)
    if engine._broker_first_owner is not None:
        raise RuntimeError("no broker attachment allowed for replay")
    mode = engine.state["modes"][market]
    context = {"contract": INTERRUPTED_TARGETS_REPLAY_CONTRACT, "session_date": str(day),
        "completed_after": cutoff.isoformat(), "reconstructed_at": recorded.isoformat(),
        "original_entries_unchanged": True, "original_signal_id": original["signal_id"],
        "original_entry_policy": original.get("entry_fill_policy"), "original_entry_contract": original.get("entry_fill_contract"),
        "source_proof_sha256": proof_sha, "simulation_only": True, "broker_orders": False}
    mode.update(historical_execution_continuation=context, simulation_replay=True, historical_minute_valuation=True,
        historical_bracket_cross_assumption=HISTORICAL_BRACKET_FULL_CROSS_CONTRACT)
    if any(orders.values()):
        mode.update(entry_fill_policy=paper.ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
                    entry_fill_contract=paper.REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE)
    def close_quotes():
        result = {}
        for s in symbols:
            auction = selected.get(s, {}).get(f"{day}T13:30+08:00")
            if auction and auction["close"] == official[s]["price"]:
                result[s] = {"session_close_evidence": official[s]}
        return result
    engine.begin_deferred_ledger_writes()
    paper._replay_historical_intraday(engine, markets=[market], bars=selected, trading_date=day,
        start_after_by_market={market:start}, terminal_close_quote_provider=close_quotes,
        end_at=(start+timedelta(minutes=1)).time() if boundary_only else time(13,30))
    engine.flush_deferred_ledger_writes()
    engine._persist(recorded)
    fills, marks = journal(engine.fills_path), journal(engine.marks_path)
    outcome = paper._outcome(mode)
    economic = [(f["purpose"], f["position_id"], f["fill_at"], f["price"], f["quantity"],
                 f.get("fee_and_tax_twd"), f.get("net_pnl_twd")) for f in fills]
    for f in fills:
        if (f.get("simulation_only") is not True or f.get("broker_fill") is not False
                or not cutoff < datetime.fromisoformat(f["fill_at"]) <= datetime.combine(day,time(13,30),paper.TAIPEI)
                or datetime.fromisoformat(f["recorded_at"]).date() < recorded.date()):
            raise ValueError(f"unlabelled or misdated reconstruction: {f['purpose']}")
    return dict(fills=fills, marks=marks, economic=economic, outcome=outcome, mode=mode, bars=selected)


def boundary_invariant(bars, groups, scope, cutoff):
    """Prove every possible partial boundary bar drives the same decisions.

    At the handoff, a held position consumes OHLC for strict brackets, close
    for NAV, and volume for constrained exits. Only frozen orders consume VWAP.
    If a boundary bar varies, use short independent engine runs instead.
    """
    end = cutoff+timedelta(seconds=1)
    label = cutoff.replace(second=0,microsecond=0)+timedelta(minutes=1)
    transitions = {stamp+timedelta(microseconds=1) for s in scope for stamp,_,_ in groups.get((s,label),())
        if cutoff <= stamp < end}
    clocks = sorted({cutoff,end,*transitions})
    keys = sorted(scope)
    distinct = {}
    for clock in clocks:
        sample, _ = cutoff_bars(bars,groups,scope,cutoff,boundary=clock)
        values = [(s,sample[s].get(label.isoformat(timespec="minutes"))) for s in keys]
        distinct.setdefault(paper._digest(values),clock)
    return list(distinct.values()), len(clocks)


def first_step_witness(result):
    # Full decision/valuation state, including latched stops and exact pending
    # orders. The same next state + the same remaining source bars suffice.
    # Exclude only the observed input cache and persistence bookkeeping; an
    # unexplained difference is not grounds to promote a candidate.
    mode = deepcopy(result["mode"])
    for field in ("last_mark_at",):
        mode.pop(field,None)
    return paper._digest({"positions":mode["positions"],"orders":{k:mode.get(k) for k in
        ("pending_entry_orders","pending_reduction_orders","margin_exit_capacity_used")},
        "outcome":result["outcome"],"economic":result["economic"],
        "mark_economics":[[r["minute"],r["total_equity_twd"],r["open_position_count"]] for r in result["marks"]]})


def interrupted_accounts(modes, day, targets):
    """An old margin carry or a completed session is not a same-day interruption."""
    selected=[]
    for market in sorted(targets):
        mode = modes.get(market,{})
        if (mode.get("session_date")!=str(day) or mode.get("margin_carry_contract")
                or mode.get("terminal_close_contract")!=TERMINAL_CLOSE_UNLIMITED_CONTRACT
                or mode.get("configured_intraday_contract")!="flatten_same_day_adverse_limit_exception_only_v1"):
            continue
        try:
            _,owned,working = working_scope(mode,day)
        except (KeyError,ValueError,TypeError):
            continue
        if owned or any(working.values()):
            selected.append(market)
    return selected


def execution_publications(mode,day):
    """Inspect the dated native artifacts, not the 223GB multi-year journal."""
    folder=Path(mode["live_output_dir"]).resolve(strict=True)
    cutoff,_,_ = working_scope(mode,day)
    def members():
        return sorted(folder.glob(f"{day}*/**/summary.json"))
    paths=members()
    versions=[]
    no_pointer=[]
    pins=[]
    for path in paths:
        pin=source._pin(path)
        item=source._json(path)
        if source._pin(path)!=pin:
            raise ValueError("publication changed during bounded read")
        pins.append(pin)
        if signal_publication_pointer(item)!="latest_signal.json" or not item.get("opening_signal_revision"):
            continue
        if item.get("market")!=(mode.get("signal_market") or mode["market"]) or item.get("asof_date","")[:10]!=str(day):
            raise ValueError("intraday publication scope mismatch")
        identifier=item["signal_id"]
        if not item.get("execution_pointer_written_at"):
            no_pointer.append({"signal_id":identifier,"artifact_published_at":item.get("artifact_published_at")})
            continue
        stamp=datetime.fromisoformat(item["execution_pointer_written_at"])
        artifact=datetime.fromisoformat(item["artifact_published_at"])
        if any(d.utcoffset()!=timedelta(hours=8) or d.date()!=day for d in (stamp,artifact)):
            raise ValueError("invalid intraday publication time")
        versions.append((max(stamp,artifact),identifier))
        if identifier==mode["signal_id"]:
            pins.append(source._pin(path.with_name("target_weights.parquet")))
    if members()!=paths or not versions or len({s for _,s in versions})!=len(versions):
        raise ValueError("dated opening publication set changed, is empty, or contains duplicate revisions")
    clock,head=max(versions)
    if clock>=cutoff+timedelta(seconds=1) or head!=mode["signal_id"]:
        raise ValueError("there is a newer published target; replay all actual revisions before adoption")
    return {"retained_execution_signal":head,"latest_confirmed_publication":clock.isoformat(),
            "confirmed_publications":len(versions),"without_execution_pointer":no_pointer}, pins


def dated_publication_version(mode,day):
    folder=Path(mode["live_output_dir"])
    members=[]
    for path in sorted(folder.glob(f"{day}*/**/summary.json")):
        for member in (path,path.with_name("target_weights.parquet")):
            try:
                st=member.stat()
                members.append((str(member),st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns))
            except FileNotFoundError:
                members.append((str(member),None))
    return paper._digest(members)


def build(live, dest, markets, day):
    if (not markets or len(markets) != len(set(markets))
            or datetime.now(paper.TAIPEI) < datetime.combine(day,time(13,40),paper.TAIPEI)
            or not dest.resolve().is_relative_to((ROOT/"artifacts/operations").resolve())):
        raise ValueError("private completed-session scope under operations required")
    dest.mkdir(mode=0o700, parents=True, exist_ok=False)
    modes, commit = confirmed_modes(live, markets, day)
    if set(interrupted_accounts(modes,day,markets))!=set(markets):
        raise ValueError("account mandates a different carry/settlement contract")
    recorded = datetime.now(paper.TAIPEI)
    journal_names=("marks.jsonl","orders.jsonl","fills.jsonl")
    with captured_paper_read_guard(live,projection_names=("state.json","status.json"),journal_names=journal_names) as receipt:
        if not receipt:
            raise ValueError("no committed original account journals")
        # Bind the actual financial snapshot to the SAME guarded journal capture.
        pinned = paper._object(live/"state.json")["modes"]
        if any(paper._digest(pinned[k])!=paper._digest(modes[k]) for k in markets):
            raise ValueError("book changed between retained snapshot and journal capture")
        prefix={name:[r for r in _rows_for_sessions(live/name,[str(day)],None).get(str(day),())
                     if r.get("market") in modes] for name in journal_names}
        commit={k:receipt[k] for k in ("engine_run_id","state_revision","durability_ack","journal_generations")}
    original_marks=prefix["marks.jsonl"]
    publications,publication_pins={},[]
    for k in markets:
        publications[k],current_pins=execution_publications(modes[k],day)
        publication_pins.extend(current_pins)
    for row in prefix["fills.jsonl"]:
        effective=datetime.fromisoformat(row["fill_at"])
        cutoff=working_scope(modes[row["market"]],day)[0]
        if effective.utcoffset()!=timedelta(hours=8) or effective.date()!=day or effective>=cutoff+timedelta(seconds=1):
            raise ValueError("original fill lies outside the presumed retained interval")
    original_snapshot=dest/"original.json"
    atomic_write_json(original_snapshot,{"session_date":str(day),"commit":commit,"modes":modes,"journals":prefix,
        "intraday_publications":publications})
    owners = {key:working_scope(m,day) for key,m in modes.items()}
    scope = {k:sorted(owned | set().union(*working.values())) for k,(_,owned,working) in owners.items()}
    symbols = set().union(*scope.values())
    fm, public = ROOT/"data_finmind/complement", ROOT/"data_tw_public"
    data, summary, pins, tape = source.read_scoped_minutes_and_tape(day=str(day), symbols=symbols,
        finmind_root=fm,public_root=public)
    records = source.pin_official_market_inputs(public, {str(day)})
    prices = source._official_prices(records,symbols)
    original_close,_ = official_closes(public/"raw",day)
    by_venue = {r["venue"]:r for r in records}
    official = {}
    for s,v in prices.items():
        r = original_close[s]
        pinned = by_venue[v["venue"]]
        if r["source_sha256"]!=pinned["sha256"] or r["price"]!=v["close"]:
            raise ValueError(f"official proof disagrees with normalized close: {s}")
        official[s] = {k:r[k] for k in ("symbol","price","source","source_sha256","price_basis")}
        official[s].update(session_date=str(day),source_path=pinned["path"])
    all_pins = pins+publication_pins+[source._pin(ROOT/p) for p in (
        "scripts/replay_tw_day_trade_interrupted_session.py","scripts/repair_tw_day_trade_flat_opening.py",
        "scripts/rebuild_tw_day_trade_open_price_replay.py","scripts/settle_tw_day_trade_official_close.py",
        "scripts/prepare_finmind_tw_day_trade_tick_repair_source.py","stockagent/live/tw_day_trade_simulation.py")]
    for r in records:
        if not any(p["sha256"]==r["sha256"] and Path(p["path"]).resolve()==Path(r["path"]).resolve() for p in pins):
            raise ValueError("daily source moved between volume and close checks")
    evidence = {"scope":scope,"source_summary":summary,"source_pins":all_pins,"commit":commit,
                "original_snapshot":source._pin(original_snapshot),"intraday_publications":publications,
                "original_mode_sha256":{k:paper._digest(v) for k,v in modes.items()}}
    atomic_write_json(dest/"sources.json",evidence)
    results = {}
    for key, mode in modes.items():
        selected = scope[key]
        try:
            bars, groups = bind_bars(data.filter(pl.col("symbol").is_in(selected)),
                tape.filter(pl.col("stock_id").is_in(selected)), {s:prices[s]["venue"] for s in selected}, day)
            cutoff = owners[key][0]
            boundaries, time_cases = boundary_invariant(bars,groups,selected,cutoff)
            first_steps = [first_step_witness(replay_one(dest/key/f"boundary_{i}",key,mode,bars,groups,day,official,
                paper._digest(evidence),recorded,clock,boundary_only=True)) for i,clock in enumerate(boundaries)]
            a = replay_one(dest/key/"candidate",key,mode,bars,groups,day,official,paper._digest(evidence),recorded,
                cutoff+timedelta(seconds=1))
            _,_,working = owners[key]
            missing_proof = sorted(set(selected)-summary["board_lot_coverage"]["symbols"].keys())
            remaining = sum(abs(int(p.get("signed_shares") or 0)) for p in a["mode"]["positions"].values())
            clocks = [str(row["minute"]) for row in a["marks"]]
            cutoff_minute = owners[key][0].replace(second=0,microsecond=0)
            until = datetime.combine(day,time(13,30),paper.TAIPEI)
            expected = [cutoff_minute+timedelta(minutes=i) for i in range(1,int((until-cutoff_minute).total_seconds()//60)+1)]
            complete = [datetime.fromisoformat(s) for s in clocks] == expected
            comparison = len(set(first_steps)) == 1
            proof = None
            rejected = verify_rejected_targets(mode,a["mode"],a["bars"],a["fills"])
            if not remaining and rejected is not None:
                proof = paper.verify_inventory_continuation(before={"modes":{key:mode}},after={"modes":{key:a["mode"]}},
                    fills=a["fills"],bars=a["bars"],official_prices=official,day=day)
            grid = verify_day_grid(original_marks,a["marks"],key,day,owners[key][0])
            valid = comparison and not remaining and not missing_proof and proof and complete
            candidate_files = [dest/key/"candidate"/name for name in (*journal_names,"events.jsonl","state.json")]
            results[key] = {"status":"validated_private_candidate" if valid else "incomplete_candidate",
                "candidate_files":[source._pin(p) for p in candidate_files if p.is_file()],
                "day_grid":grid,"verified_rejected_targets":rejected,"source_unconfirmed_symbols":missing_proof,"original_open_positions":sum(
                bool(p.get("signed_shares")) for p in mode["positions"].values()),"original_working_orders":working,
                "boundary_time_cases":time_cases,"distinct_boundary_inputs":len(boundaries),
                "boundary_economic_outcomes_equal":comparison,"remaining_shares":remaining,
                "suffix_marks":len(clocks),"suffix_clock_complete":complete,"replay_fills":len(a["fills"]),
                "ending_equity_twd":a["mode"].get("total_equity_twd"),"independent_retained_inventory_check":proof}
        except (ValueError, RuntimeError, KeyError, TypeError) as exc:
            results[key] = {"status":"blocked","error":f"{type(exc).__name__}: {exc}"}
    latest,_ = confirmed_modes(live,markets,day)
    if any(paper._digest(latest[k])!=evidence["original_mode_sha256"][k] for k in markets):
        raise RuntimeError("original account changed during replay")
    if any(execution_publications(latest[k],day)[0]!=publications[k] for k in markets):
        raise RuntimeError("published target history changed during replay")
    if any(source._pin(Path(p["path"])) != p for p in all_pins):
        raise RuntimeError("an original source changed during replay")
    receipt = {"contract": INTERRUPTED_TARGETS_REPLAY_CONTRACT, "session_date":str(day),
        "reconstructed_at":recorded.isoformat(),"source_proof_sha256":paper._digest(evidence),
        "modes":results,"ledger_modified":False,"broker_orders":0,"original_fills_unchanged":True,
        "reconstructed_signal_versions":0,"source_availability_at_original_time_proven":False}
    atomic_write_json(dest/"candidate.json",receipt)
    return receipt


def stage_for_postclose_owner(live, parent, targets, day, *, source_generation):
    """The existing maintenance owner may stage, never book, a financial delta.

    Keep an unchanged per-account result across timer retries. Recheck small
    immutable output receipts; a missing/corrupt receipt is not a cache hit.
    Each account retries independently. No timer opens a broker connection.
    """
    if live.resolve()!=(ROOT/"artifacts/live/tw_day_trade_simulation").resolve():
        return {}
    with captured_paper_read_guard(live,projection_names=("state.json","status.json"),reads_journals=False) as commit:
        if not commit:
            raise RuntimeError("no durable paper generation available for interruption census")
        state=paper._object(live/"state.json")
        if state.get("simulation_only") is not True or state.get("production_order_possible") is not False:
            raise ValueError("not a simulation-only interruption census")
        modes=state["modes"]
        active=interrupted_accounts(modes,day,targets)
        accounts={k:paper._digest(modes[k]) for k in active}
    results={}
    for market in active:
        fingerprint=paper._digest([INTERRUPTED_TARGETS_REPLAY_CONTRACT,source_generation,accounts[market],
                                   dated_publication_version(modes[market],day),str(day)])
        root=parent/str(day)/"interrupted_minutes"/market
        root.mkdir(mode=0o700,parents=True,exist_ok=True)
        head=root/"latest.json"
        try:
            prior=source._json(head) if head.is_file() else {}
            if prior.get("fingerprint")==fingerprint and prior.get("status")=="validated_private_candidate":
                path=Path(prior["candidate_path"]).resolve(strict=True)
                if path.is_relative_to(root.resolve()) and source._sha(path)==prior["candidate_sha256"]:
                    parsed=source._json(path)
                    result=parsed["modes"][market]
                    if (parsed["session_date"]==str(day) and parsed["ledger_modified"] is False
                            and result["status"]=="validated_private_candidate" and result["candidate_files"]
                            and all(Path(p["path"]).resolve().is_relative_to(path.parent)
                                    and source._pin(Path(p["path"]))==p for p in result["candidate_files"])):
                        results[market]={**prior,"reused_candidate":True}
                        continue
        except (TypeError,ValueError,KeyError,OSError):
            pass  # preserve the failed prior attempt; build in a new directory
        stage=Path(tempfile.mkdtemp(prefix="attempt-",dir=root))/"proof"
        try:
            result=build(live,stage,[market],day)["modes"][market]
            path=stage/"candidate.json"
            note={"status":result["status"],"candidate_path":str(path.resolve()),
                  "candidate_sha256":source._sha(path),"reason":result.get("error"),
                  "remaining_shares":result.get("remaining_shares")}
        except (OSError,ValueError,KeyError,RuntimeError,pl.exceptions.PolarsError) as exc:
            note={"status":"waiting_verified_interrupted_inputs","reason":f"{type(exc).__name__}: {exc}"}
        results[market]={**note,"session_date":str(day),"market":market,"fingerprint":fingerprint,
            "observed_at":datetime.now(paper.TAIPEI).isoformat(),"reused_candidate":False,
            "ledger_modified":False,"broker_orders":0}
        atomic_write_json(head,results[market])
    return results


def retained_terminal_observations(live,output):
    """Audit the market tape on EACH retained position's original session, not execution."""
    if output.exists() or not output.resolve().is_relative_to((ROOT/"artifacts/operations").resolve()):
        raise ValueError("a new private observation receipt is required")
    def capture():
        with captured_paper_read_guard(live,projection_names=("state.json","status.json"),reads_journals=False) as commit:
            state=paper._object(live/"state.json")
            if not commit or state.get("simulation_only") is not True or state.get("production_order_possible") is not False:
                raise ValueError("official simulated account not durably acknowledged")
            positions=[(str(datetime.fromisoformat(p["entry_at"]).astimezone(paper.TAIPEI).date()),m,
                       pid,p["symbol"],int(p["signed_shares"])) for m,mode in state["modes"].items()
                       for pid,p in mode["positions"].items() if p.get("signed_shares")]
            return sorted(positions),{k:commit[k] for k in ("engine_run_id","state_revision")}
    positions,commit=capture()
    reports={}
    fm=(ROOT/"data_finmind/complement").resolve(strict=True)
    for day in sorted({r[0] for r in positions}):
        scope=[r for r in positions if r[0]==day]
        symbols=sorted({r[3] for r in scope})
        records=source.pin_official_market_inputs(ROOT/"data_tw_public",{day})
        if {r["venue"] for r in records}!={"twse","tpex"}:
            raise ValueError(f"{day}: missing official venue")
        venues=pl.concat([source.read_official_market_evidence(r,symbols=symbols) for r in records])
        if venues["symbol"].is_duplicated().any():
            raise ValueError(f"{day}: ambiguous dated venue")
        market=dict(venues.select("symbol","venue").iter_rows())
        kp,kpins,_=ticks._native_object(fm,ticks.KBAR_DATASET,day)
        tp,tpins,_=ticks._native_object(fm,ticks.TICK_DATASET,day)
        selected=(pl.col("stock_id").is_in(symbols)) & (pl.col("date")==day)
        ksession=pl.scan_parquet(kp).filter(selected & (pl.col("volume")>0) & (
            ((pl.col("minute")>=pl.lit("09:00:00")) & (pl.col("minute")<pl.lit("13:25:00"))) |
            (pl.col("minute")==pl.lit("13:30:00"))))
        quotes=ksession.filter(pl.col("minute")=="13:30:00").select(
            "stock_id","open","high","low","close","volume").collect()
        if quotes["stock_id"].is_duplicated().any():
            raise ValueError(f"{day}: duplicate 13:30 native KBar")
        kb={s:(o,h,l,c,q) for s,o,h,l,c,q in quotes.iter_rows()}
        tsession=pl.scan_parquet(tp).filter(selected & (
            ((pl.col("Time")>=pl.lit("09:00:00")) & (pl.col("Time")<pl.lit("13:25:00"))) |
            pl.col("Time").str.starts_with("13:30:00")))
        tape=tsession.filter(pl.col("Time").str.starts_with("13:30:00")).select(
            "stock_id","Time","deal_price","volume").collect()
        trades=defaultdict(list)
        for s,t,p,q in tape.iter_rows():
            if not math.isfinite(p) or p<=0 or type(q) is not int or q<=0:
                raise ValueError(f"{day}: invalid closing market observation {s}")
            trades[s].append((t,p,q))
        observed={}
        lastbars=ksession.sort("stock_id","minute").group_by("stock_id").agg(
            pl.col("minute").last(),pl.col("close").last()).collect()
        lastticks=tsession.sort("stock_id","Time",maintain_order=True).group_by("stock_id").agg(
            pl.col("Time").last(),pl.col("deal_price").last(),pl.col("volume").last()).collect()
        final_bar={s:(t,p) for s,t,p in lastbars.iter_rows()}
        final_tick={s:(t,p,q) for s,t,p,q in lastticks.iter_rows()}
        for s in symbols:
            k=kb.get(s)
            t=trades.get(s,[])
            value={"status":"closing_trade_not_proven"}
            if k and t and s in market:
                o,h,l,c,q=k
                amounts={p for _,p,_ in t}
                if len(amounts)==1 and min(amounts)==o==h==l==c and q==sum(q for _,_,q in t) and q>0:
                    value={"status":"auction_price_and_market_shares_crosschecked",
                      "price":c,"market_shares":q*FINMIND_CASH_INTRADAY_SHARE_MULTIPLIERS[market[s]],
                      "last_observed_at":f"{day}T{max(x[0] for x in t)}+08:00"}
                else:
                    value={"status":"minute_and_tick_disagree"}
            if s in final_bar and s in final_tick and s in market:
                t,p,q=final_tick[s]
                bar,close=final_bar[s]
                if (bar[:5]==t[:5] and math.isfinite(p) and p==close and p>0 and q>0):
                    value["last_regular_trade_mark"]={"price":p,"effective_at":f"{day}T{t}+08:00",
                        "price_only_not_a_fill":True,"known_by_1330_minute_end":True}
            observed[s]=value
        pins=kpins+tpins
        if any(source._pin(Path(p["path"]))!=p for p in pins):
            raise ValueError(f"{day}: native source changed")
        reports[day]={"positions":len(scope),"symbols":len(symbols),"market_evidence":observed,
            "crosschecked_positions":sum(observed[r[3]]["status"]=="auction_price_and_market_shares_crosschecked" for r in scope),
            "retained_positions":scope,"source_pins":pins,"venue_pins":records}
    if capture()[0]!=positions:
        raise ValueError("retained positions changed during the source audit")
    result={"contract":"original_session_1330_tape_observation_not_execution_v1","recorded_at":datetime.now(paper.TAIPEI).isoformat(),
            "original_commit":commit,"reports":reports,"positions":len(positions),
            "broker_fills_inferred":0,"ledger_modified":False,"not_a_settlement_candidate":True}
    atomic_write_json(output,result)
    return result


if __name__ == "__main__":
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--session",required=True,type=date.fromisoformat)
    ap.add_argument("--market",action="append",required=True)
    ap.add_argument("--output",required=True,type=Path)
    args=ap.parse_args()
    receipt=build(ROOT/"artifacts/live/tw_day_trade_simulation",args.output,args.market,args.session)
    print(json.dumps(receipt,ensure_ascii=False))
    sys.exit(any(m["status"]!="validated_private_candidate" for m in receipt["modes"].values()))
