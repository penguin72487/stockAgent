from datetime import date, datetime, timedelta
import polars as pl
import pytest
from scripts import replay_tw_day_trade_interrupted_session as repair


DAY = date(2026, 12, 4)
FIRST = datetime.fromisoformat("2026-12-04T09:01:00+08:00")
CUTOFF = FIRST.replace(minute=19,second=41)
LABEL = FIRST.replace(minute=20)
T = repair.paper.TAIPEI


def test_working_scope_includes_owned_and_both_kinds_of_unfilled_targets():
    mode = dict(last_mark_at=CUTOFF.isoformat(),session_date=str(DAY),signal_id="frozen",
                positions={"a":{"symbol":"11","signed_shares":-1000},"b":{"symbol":"12","signed_shares":0}},
                pending_entry_orders={"20":{"status":"working","remaining_shares":1000}},
                pending_reduction_orders={"11":{"status":"working","remaining_shares":1000}})
    _,owned,working = repair.working_scope(mode,DAY)
    assert owned=={"11"} and working["pending_entry_orders"]=={"20":1000}
    mode["session_date"]="2026-12-03"
    with pytest.raises(ValueError): repair.working_scope(mode,DAY)


@pytest.mark.parametrize(("clock","result"),[("13:24:59.500000","13:25"),("13:30:00.455","13:30"),
    ("13:33:00","13:33"),("14:30:00",None)])
def test_transaction_labels_do_not_invent_trades_in_auction_wait(clock,result):
    label = repair.minute_label(datetime.fromisoformat(f"{DAY}T{clock}"))
    assert (label.strftime("%H:%M") if label else None)==result


def test_outside_matching_window_is_an_error():
    with pytest.raises(ValueError): repair.minute_label(CUTOFF.replace(hour=13,minute=27))


def test_boundary_slice_keeps_only_in_scope_size_and_true_weighted_price():
    sym="20"
    rows=[(CUTOFF-timedelta(seconds=10),90.,1000),(CUTOFF,130.,3000),
          (CUTOFF+timedelta(milliseconds=50),110.,1000),(CUTOFF+timedelta(seconds=5),100.,2000)]
    groups={(sym,LABEL):rows}
    original={sym:{LABEL.isoformat(timespec="minutes"):repair.tick_bar(rows)}}
    variants,cases=repair.boundary_invariant(original,groups,[sym],CUTOFF)
    assert cases==4 and len(variants)==3
    cut,_=repair.cutoff_bars(original,groups,[sym],CUTOFF,boundary=CUTOFF+timedelta(seconds=1))
    b=cut[sym][LABEL.isoformat(timespec="minutes")]
    assert b["volume_shares"]==2000 and b["vwap"]==100
    assert original[sym][LABEL.isoformat(timespec="minutes")]["volume_shares"]==7000


def test_tick_minute_crosscheck_requires_ohlc_and_exact_shares():
    native=pl.DataFrame({"symbol":["20"],"ts":[LABEL.replace(tzinfo=None)],"Open":[90.],"High":[110.],
                         "Low":[90.],"Close":[110.],"volume_shares":[3000]})
    tape=pl.DataFrame({"stock_id":["20","20"],"Time":["09:19:00","09:19:50"],
        "deal_price":[90.,110.],"volume":[2,1]})
    bars,_=repair.bind_bars(native,tape,{"20":"tpex"},DAY)
    assert bars["20"][LABEL.isoformat(timespec="minutes")]["vwap"]==pytest.approx(290/3)
    with pytest.raises(ValueError,match="OHLC"):
        repair.bind_bars(native.with_columns(pl.lit(110.).alias("Open")),tape,{"20":"tpex"},DAY)


def test_exact_grid_accepts_original_revisions_but_not_duplicate_or_missing_new_minutes():
    def row(i):
        return dict(market="m",session_date=str(DAY),minute=(FIRST+timedelta(minutes=i)).isoformat(),
                    total_equity_twd=100.+i)
    prefix=[row(0),dict(row(0),total_equity_twd=100.5),*(row(i) for i in range(1,19))]
    suffix=[row(i) for i in range(19,270)]
    proof=repair.verify_day_grid(prefix,suffix,"m",DAY,CUTOFF)
    assert (proof["points"],proof["original_observations"],proof["retained_prefix"])==(270,20,19)
    with pytest.raises(ValueError): repair.verify_day_grid(prefix,[suffix[0],*suffix[:-1]],"m",DAY,CUTOFF)
    with pytest.raises(ValueError): repair.verify_day_grid(prefix,suffix[:-1],"m",DAY,CUTOFF)


@pytest.mark.parametrize("change", [None, "duplicate", "excess", "late", "external", "entry", "missing_source"])
def test_adoption_requires_unique_exact_original_inventory_and_paper_provenance(change):
    from scripts.apply_tw_day_trade_retained_replays import _verified_exit_count

    old = {"positions": {"a": {"signed_shares": -2000}}}
    fill = {"position_id":"a", "order_id":"cover", "market":"m", "session_date":str(DAY),
            "price":99., "quantity":1000, "purpose":"stop_loss", "entry_fee_allocated_twd":10.,
            "net_pnl_twd":100., "fill_at":LABEL.isoformat(),
            "recorded_at":(LABEL+timedelta(days=1)).isoformat(), "broker_fill":False,
            "exchange_fill":False, "simulation_only":True, "simulation_replay":True,
            "historical_execution_continuation":{"source_proof_sha256":"bound"}}
    later = dict(fill,fill_at=(LABEL+timedelta(minutes=1)).isoformat())
    if change == "duplicate":
        later = dict(fill)
    elif change == "excess":
        later["quantity"] = 2000
    elif change == "late":
        later["fill_at"] = LABEL.replace(hour=13,minute=31).isoformat()
    elif change == "external":
        later["broker_fill"] = True
    elif change == "entry":
        later["purpose"] = "entry"
    elif change == "missing_source":
        later.pop("historical_execution_continuation")
    run = lambda: _verified_exit_count([fill,later], old, DAY, CUTOFF, market="m", source_proof="bound")
    if change:
        with pytest.raises(ValueError, match="paper exit|exactly once"):
            run()
    else:
        assert run() == 1


def test_existing_owner_reuses_only_the_exact_intact_private_candidate(tmp_path,monkeypatch):
    from contextlib import nullcontext
    live=tmp_path/"artifacts/live/tw_day_trade_simulation"
    live.mkdir(parents=True)
    parent=tmp_path/"artifacts/operations/curves"
    mode={"last_mark_at":CUTOFF.isoformat(),"session_date":str(DAY),"signal_id":"original",
        "positions":{"a":{"symbol":"11","signed_shares":-1000}},"live_output_dir":str(tmp_path/"publications"),
        "terminal_close_contract":repair.TERMINAL_CLOSE_UNLIMITED_CONTRACT,
        "configured_intraday_contract":"flatten_same_day_adverse_limit_exception_only_v1"}
    state={"modes":{"m":mode,"carry":dict(mode,margin_carry_contract="old-original-contract")},
           "simulation_only":True,"production_order_possible":False}
    monkeypatch.setattr(repair,"ROOT",tmp_path)
    monkeypatch.setattr(repair,"captured_paper_read_guard",lambda *a,**kw:nullcontext({"ack": True}))
    monkeypatch.setattr(repair.paper,"_object",lambda p:state)
    calls=[]
    def build(owner,path,markets,day):
        assert owner==live and markets==["m"]
        path.mkdir()
        journal=path/"rows.json"
        repair.atomic_write_json(journal,{"private":True})
        receipt={"session_date":str(DAY),"ledger_modified":False,"modes":{
            "m":{"status":"validated_private_candidate","candidate_files":[repair.source._pin(journal)]}}}
        repair.atomic_write_json(path/"candidate.json",receipt)
        calls.append(journal)
        return receipt
    monkeypatch.setattr(repair,"build",build)
    def stage(gen):
        return repair.stage_for_postclose_owner(live,parent,{"m","carry"},DAY,source_generation=gen)
    assert set(stage("a"))=={"m"}
    assert stage("a")["m"]["reused_candidate"] is True and len(calls)==1
    repair.atomic_write_json(calls[0],{"private":False})
    assert not stage("a")["m"]["reused_candidate"] and len(calls)==2
    assert not stage("b")["m"]["reused_candidate"] and len(calls)==3


def test_tick_backfill_is_an_antijoin_not_a_price_override():
    raw=pl.DataFrame({"stock_id":["20"],"date":[str(DAY)],"minute":["09:01:00"],"close":[10.]})
    observed=pl.DataFrame({"stock_id":["20","20"],"date":[str(DAY)]*2,
        "minute":["09:01:00","09:03:00"],"close":[11.,12.]})
    merged,added=repair.source._add_observed_tick_minutes(raw,observed)
    assert merged["close"].to_list()==[10.,12.] and [r["minute"] for r in added]==["09:03:00"]
    with pytest.raises(ValueError,match="duplicate"):
        repair.source._add_observed_tick_minutes(raw,pl.concat([observed,observed]))
    integer=raw.with_columns(pl.lit(1,dtype=pl.Int64).alias("volume"))
    floats=observed.with_columns(pl.lit(2.).alias("volume"))
    assert repair.source._add_observed_tick_minutes(integer,floats)[0].schema==integer.schema
    assert repair.source._add_observed_tick_minutes(integer,floats.head(1))[0] is integer
    with pytest.raises(ValueError,match="integral"):
        repair.source._add_observed_tick_minutes(integer,floats.with_columns(pl.lit(1.5).alias("volume")))
