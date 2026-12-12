from datetime import datetime, timedelta
import gzip
import json
import subprocess

import pytest

from scripts import tw_day_trade_guardian_evidence as ev
from scripts import check_tw_day_trade_unattended_health as guardian

DAY = "2026-11-30"
def at(clock):
    return datetime.fromisoformat(f"{DAY}T{clock}+08:00")


def proof():
    return {"contract":"native_public_tw_signal_phase_observation_v2", "session_date":DAY,
            "phase":"preopen", "simulated":True,"broker_orders":False,"sample_only":False,
            "expected_modes":["a","b"], "phase_start":at("08:30").isoformat(),
            "display_deadline":at("08:45").isoformat(),"armed_at":at("08:29").isoformat(),
            "finished_at":at("08:31").isoformat(),"status":"complete","same_tab_update_verified":True,
            "browser_loaded_before_phase":True,"browser_navigations_after_load":0,
            "public_http_status_counts":{"published-signals":{"200":1}},
            "coherent_seven_mode_readback":{"a":"k1","b":"k2"},
            "first_per_mode":{m:{"key":"k"+m, "browser_painted_at":at("08:30:10").isoformat(),
                                 "published_at":at("08:30:09").isoformat()} for m in ["a","b"]}}


def check(tmp, when="11:00", session="open"):
    return ev.scheduled_phase_evidence(tmp, observed=at(when), session_state=session,expected=["a","b"])["preopen"]


def store(tmp, data, suffix="first"):
    destination = tmp/DAY/f"preopen-{suffix}.json"
    destination.parent.mkdir(exist_ok=True)
    destination.write_text(json.dumps(data))


def test_scheduled_uses_only_real_visible_same_tab_on_time(tmp_path):
    assert check(tmp_path, "07:40")["ready"] is None
    assert check(tmp_path, session="closed")["ready"] is None
    assert check(tmp_path)["state"] == "missing_scheduled_arm"
    store(tmp_path, proof())
    store(tmp_path, {**proof(),"sample_only": True}, "sample")
    assert check(tmp_path)["ready"] is True
    store(tmp_path, proof(), "other")
    assert check(tmp_path)["state"] == "conflicting_arms"


@pytest.mark.parametrize("damage",[
    {"session_date":"2026-11-27"},{"sample_only":True},{"broker_orders":True},
    {"expected_modes":["a","a"]},{"expected_modes":["a"]},{"browser_navigations_after_load":1},
    {"same_tab_update_verified":False},{"status":"complete_late"},{"first_per_mode":{}},
    {"public_http_status_counts":{}},{"public_http_status_counts":{"published-signals":{"200":1,"503":1}}},
    {"finished_at":at("12:00").isoformat()},{"armed_at":at("08:30:00").isoformat()},
])
def test_missing_foreign_late_or_reloaded_proof_never_passes(tmp_path, damage):
    store(tmp_path,{**proof(),**damage})
    assert check(tmp_path)["ready"] is False


def test_failed_receipt_does_not_hide_painted_modes_or_original_blocker(tmp_path):
    p = proof();p["first_per_mode"].pop("b")
    p.update(status="incomplete",same_tab_update_verified=False,mode_timings={"b":{"state":"source_gate_unverified"}})
    store(tmp_path,p)
    result = check(tmp_path)
    assert not result["ready"] and result["observed_modes"] == 1
    assert result["missing_reasons"] == {"b":"source_gate_unverified"}


def test_stale_in_progress_or_corrupt_receipt_not_accepted(tmp_path):
    p=proof(); p.pop("finished_at");store(tmp_path,p)
    assert check(tmp_path,"08:33")["ready"] is None
    assert check(tmp_path)["state"] == "observer_unfinished"
    (tmp_path/DAY/"preopen-first.json").write_text("not-json")
    assert check(tmp_path)["state"] == "unverified_receipt"


def test_rollover_is_a_fresh_date_with_prior_references_and_clean_transport(tmp_path):
    prior, day = "2026-12-03", "2026-12-04"
    wall = lambda t: f"{day}T{t}+08:00"
    path = tmp_path / day / "rollover-original.json"
    path.parent.mkdir()
    cached = {m: {"key":m,"price_data_date":prior,"published_at":f"{prior}T15:00:00+08:00",
                  "painted_at":wall("08:00:00.400"),"new_signal_at_rollover":False} for m in ("a","b")}
    valid = {**proof(), "session_date":day, "phase":"rollover", "phase_start":wall("08:00:00"),
             "display_deadline":wall("08:01:10"), "armed_at":wall("07:59:00"), "finished_at":wall("08:00:01"),
             "prior_verified_display_session":prior, "rollover_visible_at":wall("08:00:00.400"),
             "latest_rollover_filter":{"start":day,"end":day,"follow":True},
             "baseline_before_phase":{"painted_at":wall("07:59:20"),"visible_date":prior},
             "coherent_rollover_reference_readback":cached}
    get = lambda t: ev.scheduled_rollover_evidence(tmp_path, observed=datetime.fromisoformat(wall(t)),
                                                   session_state="open", expected=("a","b"))
    assert get("07:59:59")["ready"] is None
    assert get("08:02:00")["state"] == "missing_scheduled_arm"
    path.write_text(json.dumps(valid))
    actual = get("08:02:00")
    assert actual["ready"] and actual["rollover_to_mode_visible_ms"] == {"a":400.,"b":400.}
    for changes in ({"browser_navigations_after_load":1},{"sample_only":True},
                    {"public_http_status_counts":{"published-signals":{"200":1,"503":1}}},
                    {"latest_rollover_filter":{"start":prior,"end":prior,"follow":True}},
                    {"coherent_rollover_reference_readback":{"a":cached["a"],
                            "b":cached["b"]|{"new_signal_at_rollover":True}}}):
        path.write_text(json.dumps(valid|changes))
        assert get("08:02:00")["ready"] is False


PAPER = {"simulation_only":True,"production_order_possible":False}


def ready_route(kind, expected):
    return {"ready": True, **({"mode_roster": list(expected)} if kind in ev.PUBLIC_ROSTER_VIEWS else {})}


def signal():
    return dict(PAPER, start_date=DAY,end_date=DAY,rows=[],total=0,returned=0,offset=0,
                revision_scope="latest",paper_view={"as_of_committed_version":True,"engine_generation":"x"})


def test_empty_committed_signals_valid_but_bad_range_or_account_not_ready():
    assert ev._public_summary("signals", signal(),DAY)["total"] == 0
    for delta in [{"start_date":"2026-11-27"},{"paper_view":{}},{"total":1},{"revision_scope":"all"},
                  {"simulation_only":False}, {"rows":[{"session_date":DAY}]}]:
        with pytest.raises(ValueError):
            ev._public_summary("signals",signal()|delta,DAY)


def test_public_stable_surfaces_validate_their_own_source_contracts():
    modes = [{"market":"a"},{"market":"b"}]
    note = {**PAPER, "contract":"tw_signal_and_execution_notification_v1", "session_date":DAY,
            "signal_revision":"a"*64,"execution_available":False,"execution_revision":None}
    assert ev._public_summary("notifications", note, DAY)["execution_hint_available"] is False
    with pytest.raises(ValueError, match="notification_contract"):
        ev._public_summary("notifications", note | {"execution_available":True}, DAY)
    preview = {**PAPER, "session_date":DAY, "modes":modes, "rows":[]}
    assert ev._public_summary("published-signals", preview, DAY)["mode_roster"] == ["a","b"]
    with pytest.raises(ValueError, match="duplicate_market"):
        ev._public_summary("published-signals", preview | {"modes":[modes[0]]*2}, DAY)
    with pytest.raises(ValueError, match="invalid_rows"):
        ev._public_summary("published-signals", preview | {"rows":[{"market":"unknown"}]}, DAY)
    status = {**PAPER, "modes":modes,"session_date":DAY,"ledger_integrity":{"ready":False}}
    assert ev._public_summary("status", status, DAY)["ledger_ready_reported"] is False
    snapshot = {**PAPER, "scope":"committed_open_positions_only", "as_of":at("09:16").isoformat(),
                "state_revision":12,"engine_generation":"fixture", "modes":modes, "rows":[]}
    assert ev._public_summary("live-snapshot", snapshot, DAY)["revision"] == 12
    with pytest.raises(ValueError, match="live_inventory_commit"):
        ev._public_summary("live-snapshot", snapshot | {"as_of":None}, DAY)
    portfolio = {k: v for k,v in signal().items() if k != "revision_scope"}
    assert ev._public_summary("positions", portfolio, DAY)["total"] == 0


def test_curve_checks_per_strategy_interior_not_union_of_benchmark_points():
    first = int(at("09:00").timestamp()//60)
    series = lambda k,idx: {"series_id":k,"series_type":"strategy","minute_indexes":idx,
                            "return_pct":[0]*len(idx)}
    history=dict(PAPER,start_date=DAY,end_date=DAY,history_revision="v",curve_granularity="1m",
                 history_encoding="minute_columns_v2",minute_axis=[first+n for n in range(5)],
                 minute_series=[series("a",[1,2,3,4]),series("b",[1,3,4])])
    proved=ev._public_summary("history",history,DAY,observed=at("09:05"))
    assert proved["expected_minutes_through_cut"] == 4
    assert proved["observed_minutes_through_cut"] == {"a":4,"b":3}
    r=ev.public_readback(DAY,now=at("09:05"),prior={},expected=["a","b","c"],
        fetch=lambda k,*_: ({"ready":True}|proved) if k=="history" else ready_route(k, ["a","b","c"]))
    assert r["ready"] and r["minute_grid"]["missing_by_mode"] == {"b":1,"c":4}
    with pytest.raises(ValueError):
        ev._public_summary("history",history | {"minute_series":[series("a",[1,1])]},DAY)


def test_fetch_never_treats_http_or_retained_frame_as_fresh(monkeypatch):
    def response(footer, body=b"{}", rc=0):
        monkeypatch.setattr(ev.subprocess,"run",lambda *a,**k:subprocess.CompletedProcess([],rc,body+b"\n"+footer))
        return ev._one_view("signals","https://localhost/unused",DAY)
    assert response(b"503\t")["ready"] is False
    assert response(b"200\tretained")["reason"]=="previous_committed_view"
    assert not response(b"200\t",b"<html>")["ready"]
    assert not response(b"200\t", b'{"rows":[]}')["ready"]
    assert response(b"200\t",json.dumps(signal()).encode())["ready"]


def test_whole_roster_readback_works_above_old_cap_without_trusting_truncation(monkeypatch):
    raw = json.dumps({**PAPER, "scope":"committed_open_positions_only", "as_of":at("09:16").isoformat(),
                      "state_revision":12, "engine_generation":"run", "modes":[{"market":"a"}],
                      "rows":[{"market":"a","memo":"x"*5000} for _ in range(458)]}).encode()
    assert len(raw) > 2 << 20
    compressed = gzip.compress(raw)
    def read(body, encoding=b"gzip", retained=b"", rc=0):
        def run(cmd, **kwargs):
            assert "Accept-Encoding: gzip" in cmd and "--compressed" not in cmd
            assert int(cmd[cmd.index("--max-filesize")+1]) >= len(raw)
            return subprocess.CompletedProcess(cmd,rc,body+b"\n200\t"+retained+b"\t"+encoding)
        monkeypatch.setattr(ev.subprocess, "run", run)
        return ev._one_view("live-snapshot","https://localhost/unused",DAY)
    result=read(compressed)
    assert result["ready"] and result["open_rows"]==458
    assert result["wire_bytes"]==len(compressed) and result["decoded_bytes"]==len(raw)
    assert read(raw,b"")["ready"]
    assert read(compressed,retained=b"retained")["reason"]=="previous_committed_view"
    assert read(compressed,rc=63)["reason"]=="wire_view_too_large"
    assert read(compressed,b"unknown")["reason"]=="unsupported_view_encoding"
    for bad in (compressed[:-1], compressed+compressed, b"bad"):
        assert read(bad)["reason"]=="invalid_view_gzip"
    monkeypatch.setattr(ev, "_FULL_VIEW_LIMIT",len(raw)-1)
    with pytest.raises(ValueError,match="decoded_view_too_large"):
        ev._view_body(compressed,b"gzip",len(raw)-1)


def test_weekend_chart_uses_verified_display_day_not_scheduler_or_arbitrary_old_day():
    now = datetime.fromisoformat("2026-12-12T09:30:00+08:00")
    friday = "2026-12-11"
    history = dict(ready=True,http=200,sampled_at=now.isoformat(),expected_minutes_through_cut=270,
                   observed_minutes_through_cut={"a":270},
                   benchmark_minutes_through_cut={m:270 for m in ev.PUBLIC_BENCHMARK_SERIES})
    web = dict(ready=True,display_session_date=friday,external_readback={"day":friday,"routes":{"history":history}})
    report = dict(simulation_only=True, production_order_possible=False,session_date="2026-12-12",
                  session_state="closed", observed_at_taipei=now.isoformat(),expected_markets=["a","b"],
                  components={"public_dashboard":web,"eligibility":{"ready":False},
                              "session_signals":{"state":"not_applicable"},
                              "scheduled_public_phases":{"opening":{"state":"not_a_session","ready":None}}})
    def read():
        return ev.dashboard_function_inventory(report,discord_status={},expected=["a","b"],observed=now)
    v=read()
    assert v["minute_session_date"]==friday and v["session_date"]=="2026-12-12"
    assert not any(i["service"]=="eligibility" for i in v["issues"])
    assert v["modes"]["a"]["public_phases"]["opening"]=="not_a_session"
    assert v["modes"]["a"]["original_opening"]=="not_applicable"
    assert v["modes"]["a"]["minutes"]["state"]=="complete"
    assert v["modes"]["b"]["minutes"]==dict(state="missing",observed=0,due=270)
    assert all(b["state"]=="complete" for b in v["benchmarks"].values())
    hold = dict(state="waiting_subscription_election_evidence", session_date=friday, observed_at=now.isoformat())
    web["last_observed_valuation_holds"] = {"a":hold, "b":hold}
    probes = dict(event_observed_at=now.isoformat(),by_dataset={
        "mof_customs_trade":{"probe_failed":True}, "other":{"publication_pending":True}})
    report["components"]["public_0830"] = {"source_diagnostics":probes}
    v = read()
    assert v["observed_failed_probes"] == ["mof_customs_trade"]
    assert v["modes"]["b"]["minutes"] == dict(state="missing",observed=0,due=270,hold=hold["state"])
    assert "hold" not in v["modes"]["a"]["minutes"]
    assert [i["markets"] for i in v["issues"] if i["service"]=="corporate-action-reconciliation"] == [["b"]]
    probes["event_observed_at"] = (now-timedelta(hours=2)).isoformat()
    hold["session_date"] = "2026-12-10"
    assert read()["observed_failed_probes"] == []
    assert "hold" not in read()["modes"]["b"]["minutes"]
    for d in (None,"invalid","2026-12-10","2026-12-13"):
        web["display_session_date"]=d
        assert read()["modes"]["a"]["minutes"]["state"]=="unverified"
    web["display_session_date"]=friday
    history.update(expected_minutes_through_cut=10,observed_minutes_through_cut={"a":10})
    assert read()["modes"]["a"]["minutes"]["state"]=="unverified"


def test_subscription_hold_is_scoped_diagnostic_not_filled_curve(monkeypatch):
    now=at("17:00")
    monkeypatch.setattr(guardian, "EXPECTED_MARKETS", ("a", "b"))
    item=dict(contract="automatic_tw_paper_postclose_recovery_v1", session_date=DAY,
              valuation_only=True,simulation_only=True,production_order_possible=False,
              observed_at=now.isoformat(),broker_orders=0,
              modes={"a":"waiting_subscription_election_evidence",
                     "b":"waiting_subscription_election_evidence",
                     "unregistered":"waiting_subscription_election_evidence"})
    def holds(**override):
        return guardian._valuation_holds(item|override,DAY,{"a":270, "unregistered":270},now)
    assert holds()=={"a":{"state":"waiting_subscription_election_evidence",
                          "session_date":DAY,"observed_at":now.isoformat()}}
    for change in (dict(observed_at=now.replace(tzinfo=None).isoformat()),
                   dict(observed_at=(now-timedelta(hours=4)).isoformat()),
                   dict(observed_at=(now+timedelta(seconds=1)).isoformat()),
                   dict(session_date="2026-12-01"), dict(simulation_only=False),
                   dict(broker_orders=1),dict(valuation_only=False),dict(modes=[])):
        assert not holds(**change)


def test_regular_grid_counts_real_zeros_but_not_blank_returns_or_other_series():
    start = int(at("09:01").timestamp()//60)
    axis = list(range(start,start+270))
    def series(name,kind):
        return {"series_id":name,"series_type":kind,"minute_indexes":list(range(270)),"return_pct":[0.0]*270}
    rows = [series("a","strategy")] + [series(name,"benchmark") for name in ev.PUBLIC_BENCHMARK_SERIES]
    source = dict(PAPER,start_date=DAY,end_date=DAY,history_revision="v",curve_granularity="1m",
                  history_encoding="minute_columns_v2",minute_axis=axis,minute_series=rows)
    def observe():
        hist=ev._public_summary("history",source,DAY,observed=at("13:31"))
        return ev.public_readback(DAY,now=at("13:31"),prior={},expected=["a"],
            check_flat=lambda *args:{"state":"test_only"},
            fetch=lambda k,*_: ({"ready":True}|hist) if k=="history" else ready_route(k,["a"]))
    assert observe()["minute_grid"] == {"ready":True,"expected_per_mode":270,"missing_by_mode":{},
        "missing_by_benchmark":{},"basis":"visible_regular_minutes_not_source_valuation_or_fills"}
    rows[0]["return_pct"][10:13] = [None,False,float("nan")]
    rows[1]["return_pct"][0] = float("inf")
    rows.pop()
    result=observe()
    assert result["ready"] and not result["minute_grid"]["ready"]  # transport is independent
    assert result["minute_grid"]["missing_by_mode"] == {"a":3}
    assert result["minute_grid"]["missing_by_benchmark"] == {"benchmark_0050":1,"benchmark_tx_continuous":270}
    rows.append(series("a","benchmark"))
    with pytest.raises(ValueError, match="duplicate_minute_series"):
        observe()


def test_constant_stock_benchmark_checks_native_day_without_pretending_daily_ohlc_are_minutes():
    series=["benchmark_0050","benchmark_2330","benchmark_tx_continuous"]
    def row(o,c,qty="12,345"):
        return {"price_date":DAY,"source_sha256":"abc","official_row":{"開盤價":o,"收盤價":c,"成交股數":qty}}
    fetch=lambda *_:{"0050":row("99.50","99.50"),"2330":row("2,300","2,400")}
    v=ev.flat_stock_check(DAY,series,read_close=fetch)
    assert v["conflicting"]==["benchmark_2330"] and v["unverified"]==[]
    assert ev.flat_stock_check(DAY,[],read_close=lambda _:pytest.fail("no source read"))["state"]=="no_constant_stock_curve"
    assert ev.flat_stock_check(DAY,["benchmark_0050"],read_close=fetch)["state"]=="constant_not_contradicted_by_daily_endpoints"
    for invalid in (row(1,2,0),row("NaN",2),row(1,2)|{"price_date":"1900-01-01"},{}):
        assert ev.flat_stock_check(DAY,["benchmark_0050"],read_close=lambda _:{"0050":invalid})["unverified"]==["benchmark_0050"]


def test_public_probe_does_not_recount_an_old_sample_and_retries_failure():
    log=[]
    def get(k,url,day):
        assert url.startswith(ev.PUBLIC_URL+"api/")
        log.append(k)
        return {**ready_route(k,["a","b"]), "ready": k != "notifications"}
    kwargs={"day":DAY,"fetch":get,"expected":["a","b"]}
    old=ev.public_readback(now=at("09:07"),prior={},**kwargs)
    assert not old["ready"] and set(log)=={"history","live-events","signals","positions","live-snapshot",
                                            "notifications","published-signals","status"}
    reused=ev.public_readback(now=at("09:07:19"),prior=old,**kwargs)
    assert not reused["sampled_this_tick"] and reused["sampled_at"]==old["sampled_at"] and len(log)==8
    retried=ev.public_readback(now=at("09:08"),prior=old,**kwargs)
    assert log[8:]==["notifications"] and retried["routes"]["history"]["sampled_at"]==old["routes"]["history"]["sampled_at"]
    ev.public_readback(now=at("09:06"),prior=old,**kwargs);assert len(log)==17
    ev.public_readback(now=at("09:07:10"),prior=old,day="2026-12-01",fetch=get,expected=["a","b"])
    assert len(log)==25


def test_public_roster_must_equal_enabled_modes_and_transport_failures_are_isolated():
    expected=["a","b"]
    def read(kind, *_):
        if kind=="live-snapshot":
            raise OSError("fixture edge unavailable")
        if kind=="published-signals":
            return ready_route(kind, ["a","c"])
        return ready_route(kind,expected)
    sample=ev.public_readback(DAY,now=at("09:08"),prior={},expected=expected,fetch=read)
    assert not sample["ready"]
    assert sample["routes"]["published-signals"]["reason"]=="registered_mode_roster_mismatch"
    assert sample["routes"]["live-snapshot"]["reason"]=="OSError"
    assert sample["routes"]["history"]["ready"]


def test_guardian_clock_probe_failure_cannot_stop_other_observations(monkeypatch):
    def timeout(*args,**kwargs):
        raise subprocess.TimeoutExpired("clock",20)
    monkeypatch.setattr(guardian.subprocess,"run",timeout)
    assert guardian._run_time_check(repair=False) == {"ready":False,"returncode":None,
                                                        "receipt":{},"error_type":"TimeoutExpired"}


def test_future_heartbeat_is_not_current_evidence():
    assert guardian._age_seconds(at("09:01:00").isoformat(),at("09:00:01")) == -59
    assert not guardian._runtime_sync_checks({},{},engine_age=-59,discord_age=0,
                                               acknowledgement={})["heartbeat_fresh"]


def test_prior_risk_is_observed_before_open_without_rolling_or_flattening_state(monkeypatch):
    monkeypatch.setattr(guardian,"EXPECTED_MARKETS",("active","old","allowed","flat"))
    monkeypatch.setattr(guardian,"_accepted_margin_residual",lambda m,s:m.get("accepted") is True)
    m={"active":{"session_date":DAY,"open_position_count":2},
       "old":{"session_date":"2026-11-27","open_position_count":4},
       "allowed":{"session_date":"2026-11-27","open_position_count":2,"accepted":True},
       "flat":{"session_date":"2026-11-27","open_position_count":0}}
    before=json.dumps(m)
    assert guardian._prior_inventory(m,day=DAY)=={"old":{"session_date":"2026-11-27","open_positions":4}}
    assert json.dumps(m)==before


def test_guardian_rearms_both_scoped_phase_timers_and_the_whole_page_observer():
    assert {f"stockagent-tw-signal-phase-{phase}.timer" for phase in ev.WINDOWS} <= set(guardian.REQUIRED_TIMERS)
    assert {"stockagent-tw-opening-browser.timer","stockagent-tw-opening-audit.timer"} <= set(guardian.REQUIRED_TIMERS)
