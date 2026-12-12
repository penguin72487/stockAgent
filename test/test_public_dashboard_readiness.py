from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import subprocess
import threading

import pytest


SCRIPT=Path(__file__).resolve().parents[1]/'scripts/wait_public_dashboard_ready.sh'


@contextmanager
def gateway(statuses):
    requests=[]
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            self.send_response(statuses[min(len(requests)-1,len(statuses)-1)])
            self.end_headers()
        def log_message(self,*_):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    worker=threading.Thread(target=server.serve_forever,daemon=True);worker.start()
    try:yield server.server_port,requests
    finally:server.shutdown();server.server_close();worker.join(timeout=2)


def run(port,timeout='3'):
    return subprocess.run(['bash',str(SCRIPT)],capture_output=True,text=True,timeout=8,
        env={**os.environ,'STOCKAGENT_PUBLIC_DASHBOARD_PORT':str(port),
             'STOCKAGENT_PUBLIC_DASHBOARD_READY_TIMEOUT_SECONDS':timeout})


def test_ready_gate_uses_selected_loopback_port():
    with gateway([200]) as (port,requests):
        assert run(port).returncode==0 and requests==['/healthz']


def test_startup_retries_unready_responses_before_accepting_health():
    with gateway([503,200]) as (port,requests):
        assert run(port).returncode==0 and len(requests)>=2


def test_persistent_failure_is_bounded_and_remains_failure():
    with gateway([503]) as (port,requests):
        result=run(port,'2')
        assert result.returncode==1 and requests
        assert 'timed out after 2s' in result.stderr


@pytest.mark.parametrize('timeout',['0','-1','601','1; true','x'])
def test_invalid_wait_never_contacts_gateway(timeout):
    with gateway([200]) as (port,requests):
        assert run(port,timeout).returncode==2 and not requests


def test_closed_grid_retains_complete_series_when_other_series_fail():
    from datetime import datetime

    from scripts.verify_tw_day_trade_dashboard_functions import closed_minute_grid_census

    day = "2026-12-03"
    start = int(datetime.fromisoformat(day + "T09:01:00+08:00").timestamp() // 60)
    axis = list(range(start, start + 270))
    axis.append(axis[-1])
    indices = list(range(270))

    def row(identifier, idx):
        return {"id": identifier, "idx": idx, "values": [0.0] * len(idx)}

    census = closed_minute_grid_census(day, {"axis": axis, "series": [
        row("benchmark", indices), row("duplicate_clock", indices[:-2] + [269, 270]),
        row("duplicate_id", indices), row("duplicate_id", indices), row("outside_scope", indices),
    ]}, {"benchmark", "duplicate_clock", "duplicate_id", "missing"})
    assert census["verified_series"] == ["benchmark"]
    assert census["minutes_by_series"] == {"benchmark": 270, "duplicate_clock": 270, "duplicate_id": 0,
                                           "missing": 0, "outside_scope": 270}
    assert census["invalid_series"] == {"duplicate_clock": "wrong_or_incomplete_clock_grid",
                                          "duplicate_id": "duplicate_series"}
    assert census["missing_series"] == ["missing"]
    assert census["unexpected_series"] == ["outside_scope"]


def test_explicit_dashboard_features_cannot_be_skipped_by_a_closed_grid():
    from types import SimpleNamespace
    from scripts.verify_tw_day_trade_dashboard_functions import closed_grid_scope

    assert closed_grid_scope(SimpleNamespace(annual=True)) == "none"
    day = {"closed_curve_date": "2026-12-10", "verify_assets": True}
    assert closed_grid_scope(SimpleNamespace(**day)) == "grid_only"
    for option in ("annual", "screenshot_dir", "detail_control_date", "expect_phase", "expect_preview"):
        assert closed_grid_scope(SimpleNamespace(**day, **{option: True})) == "combined"
    with pytest.raises(ValueError, match="separately"):
        closed_grid_scope(SimpleNamespace(**day, event_history_date="2026-12-10"))


def test_strict_grid_separates_past_due_missing_prices_from_a_not_yet_due_observation():
    from scripts.verify_tw_day_trade_dashboard_functions import NotObserved, checked_due_series
    grid={"expected_minutes_through_cut":3,"history_revision":"v","counts":{"a":3}}
    with pytest.raises(ValueError,match="of 3.*'b': 3"):
        checked_due_series(grid,{"a","b"},"counts",strict=True)
    with pytest.raises(NotObserved):
        checked_due_series(grid,{"a","b"},"counts",strict=False)
    with pytest.raises(NotObserved,match="no regular minutes due"):
        checked_due_series({**grid,"expected_minutes_through_cut":0},{"a","b"},"counts",strict=True)
    assert checked_due_series(grid,{"a"},"counts",strict=True)["revision"]=="v"
def test_source_diagnostics_distinguish_attempt_stage_clock_and_do_not_publish_raw_messages():
    from datetime import datetime
    from scripts.tw_day_trade_guardian_evidence import publication_source_diagnostics

    now = datetime.fromisoformat("2026-12-11T09:00:00+08:00")
    clock = "2026-12-11T08:30:01+08:00"
    rows = [{"dataset":"price", "message":"provider_working_source_capacity_deferred"},
            {"dataset":"other", "message":"ConnectionResetError and private request metadata"},
            {"dataset":"unregistered", "message":"secret"}]
    group = {"completed_at_taipei":clock, "failed_datasets":rows}
    events = {"updated_at_taipei":clock, "failed_probe_datasets":["other"],
              "blocking_unapplied_event_datasets":["price"]}
    call = lambda g,e: publication_source_diagnostics(g,e,known={"price","other"},session_date="2026-12-11",observed=now)
    assert call(group,events)["by_dataset"] == {
        "price":{"last_group_failure":"working_capacity_deferred","publication_pending":True},
        "other":{"last_group_failure":"connection_reset","probe_failed":True}}
    later = "2026-12-11T08:55:00+08:00"
    applied = {"last_download_status":"ok","applied_version":"v","observed_version":"v",
               "last_applied_at_taipei":later}
    succeeded = {**events, "updated_at_taipei":later, "blocking_unapplied_event_datasets":[],
                 "datasets":{"price":applied}}
    assert call(group,succeeded)["by_dataset"]["price"] == {
        "last_group_failure":"working_capacity_deferred","subsequent_native_apply_at":later}
    succeeded["datasets"]["price"] = {**applied, "observed_version":"newer"}
    assert "subsequent_native_apply_at" not in call(group,succeeded)["by_dataset"]["price"]
    for bad in ["2026-12-10T09:00:00+08:00", "2026-12-11T11:00:00+08:00", "2026-12-11", None]:
        result = call({**group, "completed_at_taipei":bad}, {**events, "updated_at_taipei":bad})
        assert result == {"last_group_at":None, "event_observed_at":None, "by_dataset":{}}


def _retained_preview():
    return {"phase": "opening", "expected_date": "2026-12-03", "previous_price_date": "2026-12-02",
            "roster": ["mode"], "ready": 0, "ready_markets": [], "rendered_phase": "opening",
            "fallback": [{"market": "mode", "phase": "close", "price_date": "2026-12-02",
                          "executable": False}],
            "display": "暫顯 2026-12-02 盤後：非本階段新訊號", "fallback_rows": 1,
            "current_or_calculated_rows": False, "visible_reference_rows": 1}


def test_reachable_prior_preview_does_not_pass_current_phase_acceptance():
    from scripts.verify_tw_day_trade_dashboard_functions import ready_stage, retained_preview

    value = _retained_preview()
    proof = retained_preview(value, {"mode"})
    assert proof["fallback_markets"] == ["mode"]
    assert proof["fallback_price_dates"] == ["2026-12-02"]
    assert proof["ready"] == 0
    with pytest.raises(ValueError, match="0/1 ready"):
        ready_stage(value, {"mode"}, "2026-12-03", "opening")


@pytest.mark.parametrize("markets", [["mode","mode"],["mode","retired"],["mode"],None])
def test_preview_count_cannot_substitute_for_unique_enabled_markets(markets):
    from scripts.verify_tw_day_trade_dashboard_functions import ready_stage
    value={**_retained_preview(),"roster":["mode","other"],"ready":2,"ready_markets":markets}
    with pytest.raises(ValueError, match="identities"):
        ready_stage(value, {"mode","other"})
    value.update(ready=1,ready_markets=["mode"])
    with pytest.raises(ValueError, match="missing: other"):
        ready_stage(value, {"mode","other"}, "2026-12-03","opening")


@pytest.mark.parametrize("change", ["future", "hidden", "executable", "unmarked", "overlap"])
def test_retained_preview_rejects_misleading_display(change):
    from scripts.verify_tw_day_trade_dashboard_functions import retained_preview

    value = _retained_preview()
    if change == "future":
        value["fallback"][0]["price_date"] = "2026-12-03"
    elif change == "hidden":
        value["visible_reference_rows"] = 0
    elif change == "executable":
        value["fallback"][0]["executable"] = True
    elif change == "unmarked":
        value["display"] = "本階段新訊號"
    else:
        value["ready"] = 1
    with pytest.raises(ValueError):
        retained_preview(value, {"mode"})


def test_intraday_calculation_has_its_own_current_non_executable_readback():
    from scripts.verify_tw_day_trade_dashboard_functions import retained_preview

    value = _retained_preview()
    row = {"market": "another", "computed_at": "2026-12-03T09:16:58+08:00",
           "opening_count": 1760, "executable": False}
    value.update(calculations=[row], visible_calculations_marked=True, visible_calculation_rows=30)
    proof = retained_preview(value, {"mode", "another"})
    assert proof["ready"] == 0 and proof["intraday_calculations"] == [row]
    for changed in ({"computed_at":"2026-12-02T09:16:58+08:00"}, {"opening_count":0}, {"executable":True}):
        with pytest.raises(ValueError, match="same-session evidence"):
            retained_preview({**value,"calculations":[{**row, **changed}]}, {"mode", "another"})


def test_paper_surfaces_distinguish_publication_prior_inventory_and_same_version_ack():
    from datetime import datetime
    from scripts.verify_tw_day_trade_dashboard_functions import NotObserved, verify_paper_surfaces

    prior, session, key = "2026-11-30", "2026-12-03", "b" * 32
    mode = {"market": "m", "date": prior, "count": 1, "status": "critical_prior_inventory_liquidation", "key": key}
    stamp = f"{session}T09:32:18+08:00"
    value = {"as_of": stamp, "observed_ms": datetime.fromisoformat(stamp).timestamp() * 1000, "session": session,
             "phase": "opening",
             "error": "", "modes": [mode], "rows": [{"market": "m", "date": prior}],
             "live_cards": [{**mode, "visible": f"{prior}：1 筆"}],
             "preview": [{"market": "m", "published_open": True, "key": key, "rendered": "different_commit"}],
             "visible_positions": [[prior, "2330"]], "expected_visible_positions": [[prior, "2330"]]}
    proof = verify_paper_surfaces(value, {"m"})
    assert proof["total"] == 1 and proof["registered"] == {"m": "different_commit"}
    with pytest.raises(NotObserved, match="retained"):
        verify_paper_surfaces({**value, "error": "retained"}, {"m"})
    with pytest.raises(NotObserved, match="not current"):
        verify_paper_surfaces({**value, "observed_ms": value["observed_ms"] + 121_000}, {"m"})
    with pytest.raises(ValueError, match="different original date"):
        verify_paper_surfaces({**value, "visible_positions": [[session, "2330"]]}, {"m"})
    with pytest.raises(ValueError, match="holding dates"):
        verify_paper_surfaces({**value, "live_cards": [{**mode, "visible": "等待訊號"}]}, {"m"})
    fake_ack = {**value, "preview": [{**value["preview"][0], "rendered": "confirmed"}]}
    with pytest.raises(ValueError, match="exact opening registration"):
        verify_paper_surfaces(fake_ack, {"m"})
    current = {**mode, "date": session}
    accepted = {**fake_ack, "modes": [current], "live_cards": [{**current, "visible": prior}]}
    assert verify_paper_surfaces(accepted, {"m"})["registered"] == {"m": "confirmed"}
def test_feature_inventory_keeps_trading_valuation_and_reference_independent():
    from datetime import datetime, timedelta
    from scripts.tw_day_trade_guardian_evidence import dashboard_function_inventory as inventory
    from scripts.tw_day_trade_guardian_evidence import PUBLIC_BENCHMARK_SERIES
    now = datetime.fromisoformat("2026-12-11T18:00:00+08:00")
    date = now.date().isoformat(); expected={"one","two"}
    phase=dict(state="missed_or_unverified",ready=False,missing_modes=["one","two"],late_modes=[],observed_modes=0,expected_modes=2)
    historical={"day":date,"routes":{"history":{"ready":True,"http":200,"sampled_at":now.isoformat(),
        "expected_minutes_through_cut":270,"observed_minutes_through_cut":{"one":270},
        "benchmark_minutes_through_cut":{k:270 for k in PUBLIC_BENCHMARK_SERIES}}}}
    c={"session_signals":{"session_date":date,"state":"assessed","missing_markets":["one"],
        "noncausal_recovery_markets":["two"],"modes":{"one":{"market":"one","session_date":"2026-11-27","signal_id":"old"}}},
       "scheduled_public_phases":{"opening":phase,"close":dict(phase,state="complete",ready=True,
            missing_modes=[],observed_modes=2,same_tab=True,no_5xx_verified=True)}, "public_dashboard":{"external_readback":historical},
       "prior_session_inventory":{"blocked_modes":{"one":{"session_date":"2026-11-27","open_positions":1}}}}
    report={"session_date":date,"expected_markets":sorted(expected),"simulation_only":True,"production_order_possible":False,
            "observed_at_taipei":now.isoformat(),"components":c,"warnings":["other independent observer"]}
    bot={"run_id":"new","updated_at":now.isoformat(),"startup_inference_warmup":{"status":"ready","run_id":"old"}}
    audit=lambda:inventory(report,discord_status=bot,expected=expected,observed=now)
    proof=audit(); rows=proof["modes"]
    assert rows["one"]["original_opening"]=="missing" and rows["two"]["original_opening"]=="replay_not_live"
    assert rows["one"]["minutes"]=={"state":"complete","observed":270,"due":270} and rows["two"]["minutes"]["state"]=="missing"
    assert rows["one"]["public_phases"]["close"]=="verified" and rows["one"]["public_phases"]["opening"]=="missed_or_unverified"
    assert proof["native_warmup"]=="unverified" and proof["source_warnings"]==report["warnings"] and not proof["broker_fill_inferred"]
    h=historical["routes"]["history"];h["sampled_at"]=(now-timedelta(minutes=7)).isoformat()
    assert audit()["modes"]["one"]["minutes"]["state"]=="unverified"
    h["sampled_at"]=(now+timedelta(seconds=1)).isoformat()
    assert audit()["modes"]["one"]["minutes"]["state"]=="unverified"
    report["expected_markets"]=["one","one"]
    assert audit()["state"]=="unverified_scope"


def test_lookup_cutover_cannot_use_warm_repeated_or_different_source_result():
    from copy import deepcopy
    from scripts.activate_tw_dashboard_reader_overlay import signal_lookup_trials
    p="/fixed/reader/release.json"; h="b"*64
    row=dict(initial_cache_files=0,isolated=True,namespace_verified=True,checked_missing_session="2026-12-03",
             checked_positive_session="2026-12-02",missing_total=0,positive_total=55,expected_positive_total=55,
             correct_first_page=True,status=200,wall_ms=2200)
    sample=dict(contract="public_closed_signal_lookup_trials_v1",release=p,head=h,
                trials=[dict(row,cache_instance="fresh1"),dict(row,cache_instance="fresh2")])
    check=lambda s:signal_lookup_trials(s,release=p,head=h,positive="2026-12-02")
    assert check(sample)
    for changes in (dict(initial_cache_files=1),dict(cache_instance="fresh1"),dict(missing_total=1),
                    dict(positive_total=1),dict(namespace_verified=False),dict(correct_first_page=False),
                    dict(wall_ms=float("nan")),dict(checked_missing_session="2026-12-02")):
        s=deepcopy(sample);s["trials"][1].update(changes);assert not check(s)
    assert not check(dict(sample,head="a"*64)) and not check(dict(sample,release=p+"-old"))

def test_visible_holding_identity_keeps_original_day_separate_from_close_reference():
    from scripts.verify_tw_day_trade_dashboard_functions import visible_holding_identity
    assert visible_holding_identity("原交易日 2026-11-27 · 0050 元大台灣50") == ["2026-11-27", "0050"]
    assert visible_holding_identity("2026-11-30 · 00844B") == ["2026-11-30", "00844B"]
    assert visible_holding_identity("2026-12-11 官方收盤參考：145（非成交）") == ["", ""]
    assert visible_holding_identity("原交易日 缺漏 · 2330 台積電") == ["", ""]


def test_cold_inventory_gate_needs_all_slow_samples_and_full_same_ack_equivalence(tmp_path):
    import json
    from scripts.benchmark_tw_live_positions_cold import qualify
    base, new = tmp_path / "base-release", tmp_path / "next-release"
    metrics = {}
    routes = ["live-snapshot", "status", "published-signals", "live-events", "live-snapshot"]
    for label, release, ms in (("A", base, 31000), ("B", new, 1500)):
        for trial in (1, 2, 3):
            r = {"contract":"cold_live_positions_http_v1","release":str(release),"routes":routes,
                 "process_cold":True,"host_cache_dropped":False,"cpus":[1,2],"contenders":2,"deadline_ms":30000,
                 "source_revision":"proof","source_after":"proof","samples":[
                    {"route":name,"status":200,"body_ms":ms,"modes":8,"rows":4,"session":"2026-12-11",
                     "economic_sha":"a"*64} for name in routes]}
            p = tmp_path / f"{label}{trial}.json"
            p.write_text(json.dumps(r))
            metrics[p] = r
        o = {"contract":"fixed_durable_ack_full_response_v1","release":str(release),"source":"proof",
             "rows":4,"modes":8,"capture_sha256":"c"*64,"response_sha256":"d"*64,
             "simulation_only":True,"production_order_possible":False}
        (tmp_path / f"oracle-{label}.json").write_text(json.dumps(o))
    def check():
        return qualify(tmp_path, base=base, candidate=new, source="proof", day="2026-12-11")
    assert check()["median_ms"] == {"A":31000, "B":1500}
    p = tmp_path / "B2.json"
    for bad in ({"body_ms":30000}, {"status":503}, {"retained":"retained"}, {"rows":0}):
        sample = metrics[p]["samples"][0]
        saved = sample.copy()
        sample.update(bad)
        p.write_text(json.dumps(metrics[p]))
        with pytest.raises(ValueError):
            check()
        sample.clear()
        sample.update(saved)
        p.write_text(json.dumps(metrics[p]))
    p = tmp_path / "oracle-B.json"
    o = json.loads(p.read_bytes())
    p.write_text(json.dumps({**o, "response_sha256":"e"*64}))
    with pytest.raises(ValueError, match="did not match"):
        check()
