from datetime import datetime

from scripts.reconcile_public_signal_shards import TAIPEI,scope


def test_empty_partial_duplicate_or_live_roster_cannot_certify_nightly_browser():
    from copy import deepcopy
    from scripts.audit_public_tw_dashboard_nightly import FORMAL_MARKETS, REQUIRED_CHECKS, REQUIRED_TRANSPORT, complete_browser

    modes = sorted(FORMAL_MARKETS)
    rows = [{"id":k,"state":"passed","detail":{}} for k in sorted(REQUIRED_CHECKS)]
    by_id = {r["id"]:r for r in rows}
    by_id["01.shell_health_clock_roster"]["detail"] = {
        "actual":modes,"expected":modes,"simulation":True,"real_orders":False}
    terminal = by_id["22_no_document_reload_uncaught_error_or_api_failure"]["detail"] = {
        "same_document": True, "transport": [{"path": path, "status": 200} for path in sorted(REQUIRED_TRANSPORT)]}
    report = {"status":"passed","checks":rows,"counts":{"passed":len(rows)}}
    assert complete_browser(report)
    for bad in ([],rows[:-1],rows[:-1]+[rows[0]]):
        assert not complete_browser({**report,"checks":bad,"counts":{"passed":len(bad)}})
    changed=deepcopy(report)
    changed["checks"][0]["detail"]["real_orders"]=True
    assert not complete_browser(changed)
    wrong_modes = deepcopy(report)
    wrong_modes["checks"][0]["detail"].update(actual=[*modes[:-1], "unrelated"], expected=[*modes[:-1], "unrelated"])
    assert not complete_browser(wrong_modes)
    for corrupt in (terminal["transport"][:-1], [*terminal["transport"], {"path": "/tw-day-trade/api/events", "status": 503}]):
        broken = deepcopy(report)
        broken["checks"][-1]["detail"]["transport"] = corrupt
        assert not complete_browser(broken)


def test_late_boot_does_not_start_archive_reconstruction_over_opening():
    for hour,minute in ((4,30),(8,29),(9,0),(13,30)):
        assert scope(datetime(2026,12,2,hour,minute,tzinfo=TAIPEI)) is None
    assert [str(x) for x in scope(datetime(2026,12,2,0,35,tzinfo=TAIPEI))]==["2026-01-01","2026-12-01"]
    assert scope(datetime(2027,1,1,0,35,tzinfo=TAIPEI)) is None


def test_nightly_retains_named_partial_and_absent_checks_for_operator():
    from scripts.audit_public_tw_dashboard_nightly import REQUIRED_CHECKS, feature_failures
    named, absent = sorted(REQUIRED_CHECKS)[:2]
    rows=[{"id":k,"state":"passed"} for k in sorted(REQUIRED_CHECKS-{absent,named})]
    rows.extend([{"id":named,"state":"not_observed","detail":{"reason":"4/8 ready; missing: unit"}},
                 {"id":named,"state":"passed"}])
    issues=feature_failures({"checks":rows})
    assert [row["state"] for row in issues]==["not_observed","duplicate_check","missing_check"]
    assert issues[0]["reason"].endswith("missing: unit") and issues[-1]["id"]==absent


def test_nightly_audit_never_calls_stale_or_incomplete_close_ready():
    from scripts.audit_public_tw_dashboard_nightly import accepted_day
    day="2026-12-01"
    after={"current":True,"errors":[],"dates":dict.fromkeys(("stock_panel","public_features","twse_close","tpex_close"),day)}
    data={"status":"ok","expected_date":day,"after":after}
    assert accepted_day(data,day) and not accepted_day(data,"2026-12-02")
    assert not accepted_day({**data,"after":{**after,"errors":["source changed"]}},day)
    assert not accepted_day({**data,"after":{**after,"dates":{}}},day)
    assert not accepted_day({**data,"after":"incomplete"},day)
    assert not accepted_day({**data,"after":{**after,"dates":[]}},day)


def test_ui_and_market_day_are_separate_acceptance_contracts():
    from copy import deepcopy
    from scripts import audit_public_tw_dashboard_nightly as nightly
    day="2026-12-02"
    now=datetime.fromisoformat(day+"T21:50:00+08:00")
    markets=sorted(nightly.FORMAL_MARKETS)
    phase={"ready":True,"state":"complete","same_tab":True,"no_5xx_verified":True,"missing_modes":[],"late_modes":[],
           "observed_modes":8,"expected_modes":8}
    ext={"contract":nightly.PUBLIC_READBACK_CONTRACT,"day":day,"expected_modes":markets,"ready":True,
         "stock_benchmark_sanity":{"state":"no_constant_stock_curve"},
         "sampled_at":now.isoformat(),"minute_grid":{"ready":True,"expected_per_mode":270,
         "missing_by_mode":{},"missing_by_benchmark":{}}}
    comp={"scheduled_public_phases":{k:dict(phase) for k in ("preopen","futures_preopen","opening","close")},
          "public_dashboard":{"external_readback":ext},
          "session_signals":{"ready":True,"committed":True,"session_date":day,"missing_markets":[]},
          **{k:{"ready":True} for k in ("runtime_sync","post_close_accounting","source_events",
                                        "post_close_artifact_maintenance")}}
    g={"observed_at_taipei":now.isoformat(),"session_date":day,"session_state":"open",
       "simulation_only":True,"production_order_possible":False,"expected_markets":markets,"components":comp}
    check=lambda obj: nightly.session_proof(obj,day,now)
    assert check(g)["status"]=="verified"
    bad=deepcopy(g)
    bad["components"]["scheduled_public_phases"]["opening"]["observed_modes"]=2
    bad["components"]["public_dashboard"]["external_readback"]["minute_grid"]["missing_by_benchmark"]={"benchmark_tx_continuous":270}
    assert check(bad)["failed_checks"]==["opening","public_grid"]
    assert check(dict(g,observed_at_taipei=day+"T21:20:00+08:00"))["status"]=="unverified"
    assert check(dict(g,observed_at_taipei=day+"T21:51:00+08:00"))["status"]=="unverified"
    assert check(dict(g,session_date="2026-12-01"))["status"]=="unverified"
    assert check(dict(g,expected_markets=["x"]*8))["status"]=="unverified"
    assert check(dict(g,production_order_possible=True))["status"]=="unverified"
    outage=deepcopy(g)
    outage["components"]["scheduled_public_phases"]["opening"]["no_5xx_verified"]=False
    assert check(outage)["failed_checks"]==["opening"]
    bad=deepcopy(g)
    bad["components"]["public_dashboard"]["external_readback"]["sampled_at"]=day+"T21:10:00+08:00"
    assert check(bad)["failed_checks"]==["public_grid"]
    bad=deepcopy(g)
    bad["components"]["public_dashboard"]["external_readback"]["stock_benchmark_sanity"]={
        "state":"requires_minute_source_reconciliation"}
    assert check(bad)["failed_checks"]==["stock_benchmark_sanity"]


def test_browser_asset_contract_compares_the_actual_http_body():
    from hashlib import sha256
    from types import SimpleNamespace
    import pytest
    from scripts.verify_tw_day_trade_dashboard_functions import checked_asset_versions,HASHED_TW_ASSETS
    base="https://dashboard.test/tw-day-trade/"
    def response(url,name,core=False):
        buf=name.encode(); key=sha256(buf).hexdigest()
        return SimpleNamespace(url=url+name+"?v="+("core-"+key if core else key[:12]),status=200,body=lambda:buf)
    items=[response(base,name) for name in HASHED_TW_ASSETS]+[response("https://dashboard.test/","dashboard-core.js",True)]
    assert len(checked_asset_versions(base,items))==len(items)
    with pytest.raises(ValueError,match="incomplete"):
        checked_asset_versions(base,items[:-1])
    items[0].body=lambda:b"stale CDN object"
    with pytest.raises(ValueError,match="delivered bytes"):
        checked_asset_versions(base,items)


def test_futures_reference_needs_original_source_and_all_eight_native_publications(tmp_path):
    import json
    from scripts import audit_public_tw_dashboard_nightly as nightly
    day="2026-12-02"; now=datetime.fromisoformat(day+"T17:00:00+08:00")
    path=tmp_path/"artifacts/live/tw_day_trade_simulation/opening_audits"/day/"coverage_summary.json"
    path.parent.mkdir(parents=True)
    heads=dict.fromkeys(nightly.FORMAL_MARKETS,{"status":"published","key":"witness"})
    check=lambda:nightly.futures_reference_proof(tmp_path,day,now,head_reader=lambda *args: heads)
    assert not check()["ready"]
    record={"session_date":day,"contract":"daily_opening_provider_coverage_summary_v1","stock_futures_opening":{
        "session":day,"contract":"tw_stock_futures_opening_coverage_v1","state":"cut_observed","verified_open_count":8}}
    path.write_text(json.dumps(record))
    assert check()["ready"] and check()["public_paint_at_0845_verified"] is None
    market=next(iter(heads));heads[market]={"status":"previous_session"}
    assert check()["missing"]==[market] and not check()["ready"]


def test_staged_asset_probe_never_intercepts_dynamic_or_unrelated_resources():
    from scripts.verify_tw_day_trade_dashboard_functions import staged_asset_route
    base="http://127.0.0.1:1234/tw-day-trade/"
    rule=staged_asset_route("tw-day-trade")
    assert all(rule.search(base+p) for p in ("","app.js?v=checked","styles.css","index.html"))
    assert not any(rule.search(base+p) for p in ("api/events?offset=0","api/updates","api/signals","app.js.old","research.html"))


def test_private_denials_distinguish_availability_and_do_not_short_circuit_or_follow_redirects():
    import pytest
    from types import SimpleNamespace
    from scripts.verify_tw_day_trade_dashboard_functions import check_public_denials,PRIVATE_RESEARCH_ROUTES
    base="https://example.test/"
    seen=[]
    def get(url, *, max_redirects):
        assert max_redirects == 0
        name=url.removeprefix(base); seen.append(name)
        status={"stock/":502,"market/":302}.get(name,403)
        cache="x-no-store" if name=="api/research-library" else "private, No-Store"
        return SimpleNamespace(status=status,headers={"cache-control":cache})
    with pytest.raises(ValueError) as error:
        check_public_denials(get,base)
    assert tuple(seen)==PRIVATE_RESEARCH_ROUTES
    assert all(s in str(error.value) for s in ("availability_failure","unexpected_public_response","denial_missing_no_store"))


def test_public_cutover_retries_only_transport_and_never_approves_duplicate_or_non_paper_modes():
    import pytest
    from scripts.activate_tw_dashboard_reader_overlay import read_paper_roster
    good={"simulation_only":True,"production_order_possible":False,"modes":[{"market":str(i)} for i in range(8)]}
    calls=[]
    def transient():
        calls.append(1)
        if len(calls)==1: raise TimeoutError()
        return good
    assert read_paper_roster(transient,retry_wait=lambda _:None)==[str(i) for i in range(8)]
    assert len(calls)==2
    for invalid in (dict(good,production_order_possible=True),dict(good,modes=[{"market":"one"}]*8)):
        with pytest.raises(ValueError):
            read_paper_roster(lambda:invalid,retry_wait=lambda _:pytest.fail("identity must not retry"))


def test_cold_release_gate_requires_two_complete_distinct_same_head_and_release_runs(tmp_path,monkeypatch):
    import json
    from scripts import activate_tw_dashboard_reader_overlay as deploy
    from scripts import audit_public_tw_dashboard_nightly as nightly
    release=tmp_path/"release";root=tmp_path.resolve()
    monkeypatch.setattr(nightly,"complete_browser",lambda r:r.get("status")=="passed")
    a,b=root/"cold-a",root/"cold-b"
    for i,d in enumerate((a,b)):
        d.mkdir()
        data={"head":"abc","source_code":str(release),"files":21,"annual_curve":"verified",
              "position_archives":6,"closed_event_files":4,"status":"verified_checkpoint"}
        (d/"private-capture.json").write_text(json.dumps(data))
        (d/"private-restore.json").write_text(json.dumps(dict(data,status="restored",restored=21,
              initial_cache_files=0,curve_restored=1,position_index_restored=1)))
        (d/"cold-browser.json").write_text(json.dumps(dict(status="passed",observed_at=str(i),origin="http://127.0.0.1:9090")))
    def check(paths,head="abc"):
        return deploy.cold_reader_admitted(paths,release,operations=root,expected_head=head)
    assert check([a,b]) and not check([a,a]) and not check([a]) and not check([a,b],"new")
    (b/"cold-browser.json").write_text((a/"cold-browser.json").read_text())
    assert not check([a,b])
    (b/"cold-browser.json").write_text('{"status":"failed"}')
    assert not check([a,b])
