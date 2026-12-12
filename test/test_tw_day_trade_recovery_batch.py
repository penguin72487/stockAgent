from datetime import date, datetime
import json

import pytest

from scripts import prepare_tw_day_trade_recovery_batch as batch


def test_verified_cash_resolves_only_mark_work_not_execution():
    from datetime import timedelta
    from stockagent.live.carried_valuation_view import verified_cash_closes
    from stockagent.live.tw_day_trade_cash_valuation import CASH_WAITING_MARK
    day = date(2026, 12, 11)
    first = datetime(2026, 12, 11, 9, 1, tzinfo=batch.repair.TAIPEI)
    mode = dict(market="a", session_date="2026-12-08", initial_capital_twd=100,
                total_equity_twd=104, cumulative_realized_net_pnl_twd=4,
                open_net_liquidation_pnl_twd=0, open_position_count=0)
    rows = [dict(mode, session_date=str(day), valuation_source=CASH_WAITING_MARK,
                 minute=(first+timedelta(minutes=i)).isoformat(timespec="minutes")) for i in range(270)]
    status = dict(simulation_only=True,production_order_possible=False,ledger_integrity={"ready": True},
                  modes={"a":mode})
    census = batch.minute_gap_census(rows, day=day, markets={"a"})
    check = lambda: batch._cash_valuation_matches(census, verified_cash_closes(rows, str(day)), status)
    assert check() == ["a"]
    assert census["modes"]["a"]["recovery_kind"]=="execution_endpoints"
    assert len(census["modes"]["a"]["missing_clocks"])==270
    for field, value in (("session_date",str(day)), ("initial_capital_twd",200), ("total_equity_twd",103),
                         ("cumulative_realized_net_pnl_twd",3), ("open_position_count",1)):
        status["modes"]["a"]={**mode,field:value}
        assert not check()
    status["modes"]["a"]=mode
    rows.append(rows[-1])
    assert not check()
    rows.pop()
    rows.pop(115)
    assert not check()


def test_retained_signed_cash_ex_date_paid_once_and_no_native_or_position_mutation():
    from copy import deepcopy
    d=date(2026,12,1)
    positions={name:{"position_id":name,"symbol":"ETF","signed_shares":quantity,"session_date":entry}
               for name,quantity,entry in (("long",2000,"2026-11-27"),("short",-1000,"2026-11-30"),
                                            ("new",9000,"2026-12-01"))}
    mode={"positions":positions,"corporate_action_ledger":[],"cumulative_corporate_action_net_twd":0.}
    before=deepcopy(mode)
    events=[("ETF",d)]; terms={("ETF",d):(.085,date(2026,12,23))}
    early,claims=batch._new_carry_claims(mode,events,terms,day=d)
    assert mode==before and len(claims)==2
    assert (early["cumulative_corporate_action_net_twd"],early["corporate_action_cash_net_twd"],
            early["corporate_action_receivable_twd"],early["corporate_action_payable_twd"])==(85,0,170,85)
    paid,new=batch._new_carry_claims(early,events,terms,day=date(2026,12,23))
    assert new==[] and paid["cumulative_corporate_action_net_twd"]==85 and paid["corporate_action_cash_net_twd"]==85
    assert paid["corporate_action_receivable_twd"]==paid["corporate_action_payable_twd"]==0
    assert all(c["paid_at"] is None for c in early["corporate_action_ledger"])
    with pytest.raises(ValueError,match="differs"):
        batch._new_carry_claims(early,events,{("ETF",d):(.09,date(2026,12,23))},day=d)


@pytest.mark.parametrize("violation",["none","earlier_bytes","at_original_offset","later_same_market","later_unknown_market"])
def test_restart_valuation_requires_original_journal_ancestry_and_exact_rows(tmp_path,violation):
    import hashlib
    from stockagent.private_json import ledger_lines_bytes
    d={"rows":{},"parents":{}}
    for name in ("orders.jsonl","fills.jsonl","events.jsonl"):
        prior=ledger_lines_bytes([{"market":"X","v":1}])
        original=[{"market":"A","v":3}]
        suffix={"market":"B","v":3}
        a,b=prior,ledger_lines_bytes(original)
        if name=="orders.jsonl":
            if violation=="earlier_bytes": a=a.replace(b"1",b"2")
            if violation=="at_original_offset": b=b.replace(b"3",b"4")
            if violation=="later_same_market": suffix["market"]="A"
            if violation=="later_unknown_market": suffix.pop("market")
        (tmp_path/name).write_bytes(a+b+ledger_lines_bytes([suffix]))
        d["rows"][name]=original;d["parents"][name]={"managed":False,"size":len(prior),
            "prefix_sha256":hashlib.sha256(prior).hexdigest()}
    if violation=="none":
        assert all(p["later_rows"]==1 for p in batch._financial_journal_witness(tmp_path,d,market="A").values())
    else:
        with pytest.raises(ValueError):
            batch._financial_journal_witness(tmp_path,d,market="A")


def test_restart_economics_only_ignores_explicit_monitor_fields():
    a={"last_mark_at":"old","positions":{"a":{"signed_shares":1000,"cash_sell_fee_rate":0.001}},"cash":2.}
    assert batch._restart_economics(a) == batch._restart_economics({
        **a, "last_mark_at":"new", "readiness_error":"waiting_for_opening_sources"})
    for edit in ({"cash":3},{"new_policy":True},{"positions":{"a":{"signed_shares":1000,"cash_sell_fee_rate":0.003}}},
                 {"ledger_state_divergence":{"kind":"missing"}}, {"research_terminal_pending_commit":{"id":"different"}}):
        assert batch._restart_economics(a)!=batch._restart_economics({**a,**edit})


def test_retained_chart_publication_ignores_only_position_quote_clocks():
    lot = {"signed_shares":1000, "remaining_entry_fee_twd":3.2, "last_quote_at":"old", "last_mark_at":"old"}
    original = {"positions":{"p":lot}, "cumulative_realized_net_pnl_twd":0}
    def changed(**fields):
        return {**original, "positions":{"p":{**lot, **fields}}}
    fresher = changed(last_quote_at="new",last_mark_at="new")
    assert batch._carried_chart_commit_projection(original) == batch._carried_chart_commit_projection(fresher)
    assert batch._restart_economics(original) != batch._restart_economics(fresher)
    for fields in ({"signed_shares":2000}, {"remaining_entry_fee_twd":3.3}, {"last_mark_price":8.05},
                   {"closing_auction_order_status":"filled"}):
        assert batch._carried_chart_commit_projection(original) != batch._carried_chart_commit_projection(changed(**fields))


@pytest.mark.parametrize("variant", ["old_shares", "basis_today", "cash", "later_notice", "changed_bytes"])
def test_pre_exchange_halt_requires_dated_issuer_bytes_and_unchanged_share_basis(tmp_path, variant):
    import hashlib
    from downloader import download_tw_share_replacement_reference as owner
    from downloader import download_tw_corporate_action_entitlements as archive

    day = date(2026, 12, 3)
    directory = tmp_path / "raw" / "tw_share_replacement_reference"
    directory.mkdir(parents=True)
    body = ("本資料由2431聯昌提供。舊股票停止交易期間:115年12月3日至115年12月11日。"
            "舊股票最後交易日:115年12月2日。新股票上市買賣日期:115年12月14日。"
            f"減資換發股票基準日:115年12月{'3' if variant == 'basis_today' else '11'}日。").encode()
    path = directory / "issuer.html"
    path.write_bytes(body)
    archive._reset_raw_receipt_requests()
    try:
        archive._record_raw_receipt_request(path, url=owner.MOPS_ANNOUNCEMENT_URL, content=body,
            data={"co_id":"2431", "spoke_date":"20261204" if variant == "later_notice" else "20261104", "seq_no":"2"})
        manifest = batch.Path(archive._write_content_addressed_receipt_manifest(output_dir=tmp_path, raw_root=directory)["path"])
    finally:
        archive._reset_raw_receipt_requests()
    if variant == "changed_bytes":
        path.write_bytes(body+b"changed")
    event = {"symbol":"2431", "market":"twse", "reason":"彌補虧損", "historical_halt_evidence":True,
             "executable_price":False, "suspension_date":day, "resume_date":date(2026,12,14),
             "cash_return_per_old_share":1 if variant == "cash" else 0, "cash_dividend_per_old_share":0,
             "subscription_shares_per_1000":0, "detail_source_sha256":"a" * 64, "new_shares_per_1000_old":727.6355244}
    if variant == "old_shares":
        result = batch._pre_exchange_halt_schedule(manifest, event, day)
        assert (result["share_exchange_record_date"], result["last_old_share_trade_date"]) == ("2026-12-11", "2026-12-02")
        assert result["issuer_sha256"] == hashlib.sha256(body).hexdigest()
        second=batch._pre_exchange_halt_schedule(manifest,event,date(2026,12,4))
        assert second["suspended_from"]=="2026-12-03" and second["last_old_share_trade_date"]=="2026-12-02"
        with pytest.raises(ValueError):
            batch._pre_exchange_halt_schedule(manifest,event,date(2026,12,11))
    else:
        with pytest.raises(ValueError):
            batch._pre_exchange_halt_schedule(manifest, event, day)


@pytest.mark.parametrize("change", ["heartbeat","owner","journal","quantity","reused_revision","regression","real"])
def test_rebind_prior_decision_only_on_unchanged_economics(tmp_path, monkeypatch, change):
    from contextlib import nullcontext
    from stockagent.live import tw_day_trade_service_sync as sync

    prior = dict(state_revision=10,engine_run_id="owner",journal_generations={"fills":[1]},durability_ack={"id":"a"})
    next_ack = dict(prior,state_revision=11,durability_ack={"id":"b"})
    original = dict(quantity=1000,engine_status="waiting")
    current = dict(original,engine_status="ready")
    if change=="owner": next_ack["engine_run_id"]="other"
    if change=="journal": next_ack["journal_generations"]={"fills":[2]}
    if change=="quantity": current["quantity"]=999
    if change=="reused_revision": next_ack["state_revision"]=10
    if change=="regression": next_ack["state_revision"]=9
    state=dict(simulation_only=True,production_order_possible=change=="real",modes={"m":current})
    monkeypatch.setattr(sync,"captured_paper_read_guard",lambda *a,**kw: nullcontext(next_ack))
    monkeypatch.setattr(sync,"captured_paper_object",lambda path:state)
    monkeypatch.setattr(batch,"_quiet_restart_financial_witness",lambda live,ack,*a,**kw:ack)
    def check():
        return batch._recapture_quiet_witness(tmp_path,prior,{},market="m",original_mode=original)
    if change=="heartbeat":
        assert check() is next_ack
    else:
        with pytest.raises(ValueError,match="economic scope"):
            check()


@pytest.mark.parametrize("state", ["quiet", "no_ack", "unreconciled", "new_commit", "moves_during_read", "later_trade"])
def test_quiet_restart_witness_requires_exact_durable_state_and_no_new_economics(tmp_path, monkeypatch, state):
    from scripts import audit_tw_day_trade_restart as restart
    from stockagent.live.tw_day_trade_service_sync import SERVICE_SYNC_DURABLE_ACK_CONTRACT

    commit = {"engine_run_id":"new", "state_revision":9, "journal_generations":{"fills.jsonl":[2]},
              "projection_generations":{"state.json":[3]}, "ledger_integrity_ready":True,
              "durability_ack":{"contract":SERVICE_SYNC_DURABLE_ACK_CONTRACT,"commit_id":"native-ack"}}
    exact = {"engine_run_id":"new", "state_revision":9, "journals":commit["journal_generations"],
             "projections":commit["projection_generations"]}
    ahead = {**exact, "state_revision":10}
    samples = iter([ahead if state == "new_commit" else exact, ahead if state == "moves_during_read" else exact])
    if state == "no_ack":
        commit.pop("durability_ack")
    if state == "unreconciled":
        commit["ledger_integrity_ready"] = False
    monkeypatch.setattr(restart, "committed_financial_fence", lambda live: next(samples))
    witness = {"fills.jsonl":{"rows_sha256":"original", "later_rows":1}}

    def verify(live, decision, *, market):
        assert live == tmp_path and decision == {"source":"original"} and market == "A"
        if state == "later_trade":
            raise ValueError("later economic journal row")
        return witness

    monkeypatch.setattr(batch, "_financial_journal_witness", verify)
    if state == "quiet":
        proof = batch._quiet_restart_financial_witness(tmp_path, commit, {"source":"original"}, market="A")
        assert proof["next_durable_ack_id"] == "native-ack" and proof["previous_journals"] == witness
    else:
        with pytest.raises(ValueError):
            batch._quiet_restart_financial_witness(tmp_path, commit, {"source":"original"}, market="A")


@pytest.mark.parametrize("product,symbol",[("etf","0050"),("stock","7780")])
def test_retained_cash_disclosure_requires_prior_dated_unchanged_provider_receipt(tmp_path,monkeypatch,product,symbol):
    import hashlib,os
    from downloader import download_tw_corporate_action_entitlements as etfs
    import json
    from datetime import timedelta
    ex=date(2026,12,1); prior=ex-timedelta(days=1); pay=date(2026,12,23)
    reference=tmp_path/"tw_corporate_action_reference.parquet"
    raw=tmp_path/"raw/tw_corporate_action_entitlements"
    p=(raw/"etf_distributions"/f"twse-2026-asof-{prior}-etf-v1.html" if product=="etf" else
       raw/"bulk_dividends"/f"twse-115-asof-{prior:%Y%m%d}-v{etfs.PARSER_CONTRACT_VERSION}.html")
    p.parent.mkdir(parents=True);(raw/"manifests").mkdir()
    p.write_bytes(f"official {symbol} cash disclosure".encode())
    cutoff=datetime.combine(ex,batch.time(0),batch.repair.TAIPEI).timestamp()
    os.utime(p,(cutoff-3600,cutoff-3600))
    url="https://example.invalid/official"
    monkeypatch.setattr(etfs,"parse_etf_distributions" if product=="etf" else "parse_mops_bulk_dividends",
        lambda data,key:[{"symbol":symbol,"date":ex,"announcement_date":prior,"stock_dividend_ratio":0,
        "cash_dividend_per_share":1.2,"cash_payment_date":pay,"source_url":url}])
    body=(json.dumps({"path":p.relative_to(tmp_path).as_posix(),"request":{"url":url},
            "response_sha256":hashlib.sha256(p.read_bytes()).hexdigest(),"response_size":p.stat().st_size})+"\n").encode()
    path=raw/"manifests"/(hashlib.sha256(body).hexdigest()+".jsonl")
    path.write_bytes(body)
    os.utime(path,(cutoff-3500,cutoff-3500))
    def check(amount):
        return batch._prior_cash_terms(reference,symbol,ex,amount,pay,security_type=product)
    assert check(1.2)["source_asof"]==str(prior)
    with pytest.raises(ValueError): check(1.3)
    os.utime(path,(cutoff+1,cutoff+1))
    with pytest.raises(ValueError): check(1.2)
from scripts.prepare_tw_day_trade_scoped_repair_batch import _read_committed_state, _require_flat
from stockagent.live.tw_day_trade_service_sync import load_service_sync


def test_isolated_paper_seed_retains_consumer_capability_through_native_commit(tmp_path):
    seed = {"market": "paper", "session_date": "2026-11-19", "positions": {}}
    batch.repair._write_private_paper_seed(tmp_path, "paper", seed)
    engine = batch.repair._ScopedRepairEngine(tmp_path)
    engine._persist(datetime.fromisoformat("2026-11-20T17:30:00+08:00"))

    committed = _read_committed_state(tmp_path)
    receipt = load_service_sync(tmp_path)
    assert committed["simulation_only"] is receipt["simulation_only"] is True
    assert committed["production_order_possible"] is receipt["production_order_possible"] is False
    assert set(committed["modes"]) == {"paper"}
    _require_flat(committed)
    del committed["production_order_possible"]
    with pytest.raises(RuntimeError, match="not explicitly paper-only"):
        _require_flat(committed)


def test_repair_uses_canonical_capacity_lease_key(tmp_path):
    from stockagent.data_sync.completed_forward_capacity import reserve_capacity

    day = date(2026, 11, 20)
    key = batch._repair_capacity_key(day, tmp_path, {"paper": {"manifest_sha256": "1" * 64}})
    assert key != batch._repair_capacity_key(day, tmp_path, {"paper": {"manifest_sha256": "2" * 64}})
    with reserve_capacity(tmp_path, key=key, maximum_growth_bytes=4096, capacity_bytes=2**30) as lease:
        assert lease["other_reserved_growth_bytes"] == 0


def test_scheduled_recovery_fences_calendar_retries_and_publishes_only_ready_modes(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from stockagent.live import day_trade_maintenance

    live, report_root = tmp_path / "live", tmp_path / "reports"
    day = date(2026, 11, 20)
    stamp = lambda clock: datetime.fromisoformat(f"{day}T{clock}+08:00")
    target, roster = {"ready", "missing"}, {"ready", "missing", "exists"}
    kwargs = dict(live_dir=live, markets_dir=tmp_path, receipt_root=report_root,
                  expected_markets=roster, target_markets=target)
    monkeypatch.setattr(batch, "service_path", lambda _: live)
    monkeypatch.setattr(batch, "enabled_day_trade_markets", lambda _: roster)
    monkeypatch.setattr(batch, "latest_postclose_recovery_session", lambda local: day if local.hour >= 14 or local.date() > day else None)
    generation = {"key": "prior"}
    monkeypatch.setattr(batch, "recovery_source_generation", lambda _: generation["key"])
    assert batch.run_automatic_postclose_recovery(**kwargs, observed=stamp("08:59:59"))["status"] == "waiting_stock_live_priority_window"
    assert batch.run_automatic_postclose_recovery(**kwargs, observed=stamp("14:35:00"))["status"] == "waiting_opening_scope"
    audit = live / "opening_audits" / str(day) / "latest.json"
    audit.parent.mkdir(parents=True)
    audit.write_text(json.dumps({"contract": "daily_native_opening_latency_audit_v1", "session_date": str(day),
        "scope_matches_preopen": True, "simulation_only": True, "ledger_modified": False, "expected_markets": sorted(roster),
        "observed_at": stamp("09:15:00").isoformat(), "calendars": {m: [True, "verified"] for m in roster}}))
    calls = []
    control = {"acquired": False}
    monkeypatch.setattr(day_trade_maintenance, "control_lease", lambda: nullcontext(control))

    def prepare(session, root, market_dir, ledger, expected, *, now, target_markets, retained_finmind_fallback,
                scheduled_recovery, repair_retained_curves):
        assert session == day and expected == roster and ledger == live and target_markets == target
        assert retained_finmind_fallback is True
        assert scheduled_recovery is repair_retained_curves is True
        calls.append("prepare")
        return {"modes": {"ready": {"status": "candidate_validated_not_applied", "candidate_manifest": str(root / "ready.json")},
            "missing": {"status": "waiting_canonical_download"}, "exists": {"status": "not_missing_endpoints"}}}

    def apply(session, result, *, manifests, **kw):
        assert session == day and len(manifests) == 1 and manifests[0].name == "ready.json"
        calls.append("apply")
        return {"status": "applied_native_readback_verified", "live_ledger_replaced": True, "verified": {"ready": {}}}

    monkeypatch.setattr(batch, "prepare_batch", prepare)
    monkeypatch.setattr(batch, "apply_verified_batch", apply)
    # Arrival of the native opening audit bypasses an old source retry clock.
    initial = batch.run_automatic_postclose_recovery(**kwargs, observed=stamp("14:45:00"))
    assert initial["status"] == "waiting_paper_service_control" and not calls
    assert batch.run_automatic_postclose_recovery(**kwargs, observed=stamp("14:45:01"))["retry_deferred"]
    generation["key"] = "new-completed-source"
    blocked = batch.run_automatic_postclose_recovery(**kwargs, observed=stamp("14:45:02"))
    assert blocked["status"] == "waiting_paper_service_control" and not calls
    control["acquired"] = True
    result = batch.run_automatic_postclose_recovery(**kwargs, observed=datetime.fromisoformat("2026-11-21T00:15:00+08:00"))
    assert calls == ["prepare", "apply"]
    assert result["status"] == "partially_recovered"
    assert result["published_markets"] == ["ready"] and result["remaining_markets"] == ["missing"]
    assert result["modes"]["missing"] == "waiting_canonical_download"
    assert result["broker_orders"] == 0


def test_scheduled_recovery_backoff_preserves_waiting_and_rechecks_new_financial_input(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from stockagent.live import day_trade_maintenance

    day = date(2026, 11, 20)
    stamp = lambda clock: datetime.fromisoformat(f"{day}T{clock}+08:00")
    live = tmp_path / "live"
    live.mkdir()
    roster = {"paper"}
    kwargs = dict(live_dir=live, markets_dir=tmp_path, receipt_root=tmp_path / "reports",
                  expected_markets=roster, target_markets=roster)
    monkeypatch.setattr(batch, "service_path", lambda _: live)
    monkeypatch.setattr(batch, "enabled_day_trade_markets", lambda _: roster)
    monkeypatch.setattr(batch, "latest_postclose_recovery_session", lambda _: day)
    monkeypatch.setattr(batch, "recovery_source_generation", lambda _: "same-source")
    monkeypatch.setattr(batch, "recovery_opening_scope_confirmed", lambda *a, **k: True)
    monkeypatch.setattr(day_trade_maintenance, "control_lease", lambda: nullcontext({"acquired": True}))
    prepared = []

    def prepare(*args, **kwargs):
        prepared.append(kwargs["now"])
        return {"modes": {"paper": {"status": "waiting_verified_no_fill_account_valuation"}}}

    monkeypatch.setattr(batch, "prepare_batch", prepare)
    first = batch.run_automatic_postclose_recovery(**kwargs, observed=stamp("14:40:00"))
    delayed = batch.run_automatic_postclose_recovery(**kwargs, observed=stamp("14:55:00"))
    assert delayed["status"] == first["status"] == "waiting_verified_candidates"
    assert delayed["published_markets"] == [] and delayed["remaining_markets"] == ["paper"]
    assert delayed["next_attempt_at"] == stamp("15:23:00").isoformat()
    (live / "marks.jsonl").write_text("valuation heartbeat\n")
    assert batch.run_automatic_postclose_recovery(**kwargs, observed=stamp("15:00:00"))["retry_deferred"]
    (live / "fills.jsonl").write_text("new exact ledger evidence\n")
    changed = batch.run_automatic_postclose_recovery(**kwargs, observed=stamp("15:00:01"))
    assert prepared == [stamp("14:40:00"), stamp("14:55:00"), stamp("15:00:01")]
    assert changed["unchanged_rechecks"] == 0 and changed["next_attempt_at"] == stamp("15:14:01").isoformat()


def test_completed_source_is_eligible_after_evening_cutoff_until_live_priority(monkeypatch):
    from stockagent.live import shioaji_schedule

    friday, monday = date(2026, 11, 20), date(2026, 11, 23)
    monkeypatch.setattr(shioaji_schedule, "historical_query_is_protected", lambda now:
                        now.date() == monday and 7 <= now.hour < 14)
    monkeypatch.setattr(shioaji_schedule, "latest_completed_tw_stock_session", lambda now, **kw:
                        monday if now.date() == monday and now.hour >= 15 else friday)
    target = lambda text: batch.latest_postclose_recovery_session(datetime.fromisoformat(text + "+08:00"))
    assert target("2026-11-20T21:15:00") == friday
    assert target("2026-11-22T10:15:00") == friday
    assert target("2026-11-23T09:00:00") is None
    assert target("2026-11-23T15:00:00") == monday


def test_valuation_only_batch_never_replays_missing_fills(tmp_path, monkeypatch):
    day = date(2026, 11, 30)
    now = datetime.fromisoformat("2026-11-30T16:00:00+08:00")
    monkeypatch.setattr(batch, "latest_postclose_recovery_session", lambda _: day)
    monkeypatch.setattr(batch, "enabled_day_trade_markets", lambda _: {"carried", "recorded"})
    monkeypatch.setattr(batch.repair, "_has_live_fill", lambda _, market, _day: market == "recorded")
    monkeypatch.setattr(batch, "prepare_retained_curve",
                       lambda *a: {"status": "retained_curve_candidate_validated_not_applied"})
    monkeypatch.setattr(batch.repair, "plan_published_revisions",
                       lambda _: pytest.fail("valuation-only maintenance must not call replay"))

    report = batch.prepare_batch(day, tmp_path / "candidate", tmp_path, tmp_path,
                                 {"carried", "recorded"}, now=now, scheduled_recovery=True,
                                 repair_retained_curves=True, valuation_only=True)
    assert report["modes"]["carried"]["status"] == "waiting_verified_no_fill_account_valuation"
    assert report["modes"]["recorded"]["status"] == "retained_curve_candidate_validated_not_applied"
    assert report["broker_orders"] == 0 and report["ledger_modified"] is False


def test_batch_binds_source_blocked_mode_to_completed_session_after_midnight(tmp_path, monkeypatch):
    day = date(2026, 11, 20)
    now = datetime.fromisoformat("2026-11-21T00:15:00+08:00")
    monkeypatch.setattr(batch, "latest_postclose_recovery_session", lambda observed: day)
    monkeypatch.setattr(batch, "enabled_day_trade_markets", lambda _: {"paper"})
    monkeypatch.setattr(batch.repair, "_has_live_fill", lambda *_: False)
    monkeypatch.setattr(batch.repair, "_object", lambda _: {"modes": {"paper": {"session_date": str(day)}}})

    def plan(args):
        assert args.scheduled_completed_session_recovery is args.repair_current_session is True
        assert args.session_date == str(day)
        return {"unverified_official_open_symbols": ["2330"], "missing_minute_symbols": 0}

    monkeypatch.setattr(batch.repair, "plan_published_revisions", plan)
    monkeypatch.setattr(batch, "_refresh_official_oddlot_evidence", lambda *args: {"status": "already_available"})
    result = batch.prepare_batch(day, tmp_path / "recover", tmp_path, tmp_path, {"paper"}, now=now,
                                 scheduled_recovery=True)
    assert result["modes"]["paper"]["status"] == "waiting_canonical_download"


def test_scheduled_oddlot_fetch_refreshes_original_plan_before_replay(tmp_path, monkeypatch):
    day = date(2026, 11, 20)
    now = datetime.fromisoformat("2026-11-20T18:00:00+08:00")
    monkeypatch.setattr(batch, "latest_postclose_recovery_session", lambda _: day)
    monkeypatch.setattr(batch, "enabled_day_trade_markets", lambda _: {"paper"})
    monkeypatch.setattr(batch.repair, "_has_live_fill", lambda *_: False)
    monkeypatch.setattr(batch.repair, "_object", lambda _: {"modes": {"paper": {}}})
    calls = []

    def plan(_):
        calls.append("plan")
        return {"unverified_official_open_symbols": ["00681R"] if calls == ["plan"] else [],
                "missing_minute_symbols": 0}

    def refresh(session, root):
        assert session == day and root.name == "official_oddlot"
        calls.append("fetch")
        return {"status": "raw_reports_available"}

    def prepare(_):
        calls.append("prepare")
        return {"status": "candidate_validated_not_applied", "minute_curves": []}

    monkeypatch.setattr(batch.repair, "plan_published_revisions", plan)
    monkeypatch.setattr(batch, "_refresh_official_oddlot_evidence", refresh)
    monkeypatch.setattr(batch.repair, "prepare", prepare)
    result = batch.prepare_batch(day, tmp_path / "recover", tmp_path, tmp_path, {"paper"}, now=now,
                                 scheduled_recovery=True)
    assert calls == ["plan", "fetch", "plan", "prepare"]
    assert result["modes"]["paper"]["status"] == "candidate_validated_not_applied"


@pytest.mark.parametrize("finite,expected", [(True, "candidate_validated_not_applied"), (False, "waiting_canonical_download")])
@pytest.mark.parametrize("scheduled,fallback", [(True, False), (False, True), (False, False)])
def test_price_limit_recovery_retries_only_after_same_scope_is_verified(
        tmp_path, monkeypatch, finite, expected, scheduled, fallback):
    day = date(2026, 11, 20)
    now = datetime.fromisoformat("2026-11-20T18:00:00+08:00")
    monkeypatch.setattr(batch, "latest_postclose_recovery_session", lambda _: day)
    monkeypatch.setattr(batch, "enabled_day_trade_markets", lambda _: {"paper"})
    monkeypatch.setattr(batch.repair, "_has_live_fill", lambda *_: False)
    monkeypatch.setattr(batch.repair, "_object", lambda _: {"modes": {"paper": {}}})
    monkeypatch.setattr(batch.repair, "plan_published_revisions", lambda _: {
        "unverified_official_open_symbols": [], "missing_minute_symbols": 0})
    calls = []

    def stage(session, inventory, symbols):
        assert session == day and inventory.name == "source_inventory.json" and symbols == {"2330"}
        calls.append("stage")
        return {"status": "source_verified_not_ledger_applied", "root": str(tmp_path / "sealed"),
                "summary": {"finite_bound_symbols": ["2330"] if finite else []}}

    def prepare(args):
        calls.append("prepare")
        if not hasattr(args, "price_limit_dir"):
            raise batch.repair.MissingReplayPriceLimits(day, {"2330"})
        assert args.price_limit_dir == args.finmind_price_limit_source_root == tmp_path / "sealed"
        return {"status": "candidate_validated_not_applied", "minute_curves": []}

    monkeypatch.setattr(batch, "_stage_finmind_price_limits", stage)
    monkeypatch.setattr(batch.repair, "prepare", prepare)
    report = batch.prepare_batch(day, tmp_path / "recover", tmp_path, tmp_path, {"paper"}, now=now,
                                 scheduled_recovery=scheduled, retained_finmind_fallback=fallback)
    if scheduled or fallback:
        assert report["modes"]["paper"]["status"] == expected
        assert calls == (["prepare", "stage", "prepare"] if finite else ["prepare", "stage"])
    else:
        assert report["modes"]["paper"]["status"] == "blocked_or_unverified"
        assert calls == ["prepare"]


def test_census_routes_missing_interior_around_duplicate_cash_and_close_events():
    from stockagent.live.tw_day_trade_cash_valuation import CASH_WAITING_MARK

    day = date(2026, 11, 20)
    row = lambda t, **kw: {"market": "retained", "session_date": str(day), "minute": f"{day}T{t}+08:00", **kw}
    rows = [row("09:01"), row("13:30"), row("09:03", valuation_source=CASH_WAITING_MARK),
            row("09:01", valuation_source=CASH_WAITING_MARK), row("13:33")]
    facts = batch.minute_gap_census(rows, day=day, markets={"retained", "absent"})["modes"]
    assert facts["retained"]["recovery_kind"] == "retained_valuations"
    assert facts["retained"]["observed_points"] == 2 and facts["retained"]["cash_only_points"] == 1
    assert len(facts["retained"]["missing_clocks"]) == 268 and "09:03" in facts["retained"]["missing_clocks"]
    assert facts["retained"]["unverified_valuation_clocks"] == ["09:01"]
    assert facts["absent"]["recovery_kind"] == "execution_endpoints"


def test_retained_curve_manifest_rechecks_candidate_bytes_without_writing_live(tmp_path, monkeypatch):
    live, root, day = tmp_path / "live", tmp_path / "candidate", date(2026, 11, 20)
    live.mkdir()
    rows = [{"market": "retained", "minute": "2026-11-20T09:02+08:00", "total_equity_twd": 1}]
    proof = {"retained_execution": {}, "recovered_grid": {"observed_points": 270}, "account_sha256": "account"}
    monkeypatch.setattr(batch, "_retained_curve_inputs", lambda *a, **kw: (rows, proof, lambda: None))
    candidate = batch.prepare_retained_curve(live, "retained", day, root)
    manifest = batch.Path(candidate["candidate_manifest"])
    pin = batch._pin_retained_curve(manifest, live, day=day, manifest=json.loads(manifest.read_bytes()))
    assert pin["kind"] == "retained_valuation" and set(pin["expected_hashes"]) == {"marks.jsonl"}
    assert not list(live.iterdir())
    (root / "marks.jsonl").write_text("{}\n")
    with pytest.raises(RuntimeError, match="valuation changed"):
        batch._pin_retained_curve(manifest, live, day=day, manifest=json.loads(manifest.read_bytes()))


def test_batch_preserves_fills_and_keeps_independent_mode_results(tmp_path, monkeypatch):
    day = date(2026, 11, 20)
    markets = {"existing", "missing", "ok", "invalid"}
    monkeypatch.setattr(batch, "enabled_day_trade_markets", lambda _: tuple(markets))
    monkeypatch.setattr(batch.repair, "_has_live_fill", lambda _root, market, _day: market == "existing")
    monkeypatch.setattr(batch.repair, "_object", lambda _: {
        "modes": {market: {"session_date": "2026-11-19"} for market in markets}
    })

    def plan(args):
        assert args.session_date == str(day) and args.published_revisions and not args.repair_current_session
        if args.market == "invalid":
            raise RuntimeError("original source lineage invalid")
        return {"missing_minute_symbols": int(args.market == "missing"), "unverified_official_open_symbols": []}

    def prepare(args):
        assert args.market == "ok"
        return {"status": "candidate_validated_not_applied", "minute_curves": [{"unique_minute_points": 270}]}

    monkeypatch.setattr(batch.repair, "plan_published_revisions", plan)
    monkeypatch.setattr(batch.repair, "prepare", prepare)
    operation = tmp_path / "operation"
    args = (day, operation, tmp_path, tmp_path, markets)
    with pytest.raises(ValueError, match="after 13:35"):
        batch.prepare_batch(*args, now=datetime.fromisoformat("2026-11-20T13:34:59+08:00"))
    assert not operation.exists()
    result = batch.prepare_batch(*args, now=datetime.fromisoformat("2026-11-20T13:35:00+08:00"))
    assert result["ledger_modified"] is False and result["broker_orders"] == 0
    assert {key: row["status"] for key, row in result["modes"].items()} == {
        "existing": "existing_fills_preserved_curve_owner_only",
        "invalid": "blocked_or_unverified",
        "missing": "waiting_canonical_download",
        "ok": "candidate_validated_not_applied",
    }
    assert json.loads((operation / "batch_receipt.json").read_bytes()) == result
    with pytest.raises(FileExistsError):
        batch.prepare_batch(*args, now=datetime.fromisoformat("2026-11-20T15:50:00+08:00"))


def test_retained_finmind_fills_only_verified_source_inventory_gaps(tmp_path, monkeypatch):
    day = date(2026, 11, 20)
    markets = {"ready", "provider_gap", "official_gap", "bad_provider"}
    monkeypatch.setattr(batch, "enabled_day_trade_markets", lambda _: markets)
    monkeypatch.setattr(batch.repair, "_has_live_fill", lambda *args: False)
    monkeypatch.setattr(batch.repair, "_object", lambda _: {"modes": {m: {} for m in markets}})
    monkeypatch.setattr(batch.repair, "plan_published_revisions", lambda a: {
        "missing_minute_symbols": int(a.market != "ready"),
        "unverified_official_open_symbols": ["1234"] if a.market == "official_gap" else [],
    })
    staged, prepared = [], []

    def stage(day_arg, root):
        assert day_arg == day
        staged.append(root.name)
        if root.name == "bad_provider":
            raise ValueError("volume proof missing")
        return {"status": "source_verified_not_ledger_applied", "root": str(tmp_path / "private-source")}

    def prepare(args):
        prepared.append(args.market)
        assert getattr(args, "finmind_replay_source_root", []) == (
            [tmp_path / "private-source"] if args.market == "provider_gap" else [])
        return {"status": "candidate_validated_not_applied", "minute_curves": []}

    monkeypatch.setattr(batch, "_stage_retained_finmind_minutes", stage)
    monkeypatch.setattr(batch.repair, "prepare", prepare)
    actual = batch.prepare_batch(day, tmp_path / "batch", tmp_path, tmp_path, markets,
        now=datetime.fromisoformat("2026-11-20T15:50:00+08:00"), retained_finmind_fallback=True)["modes"]
    assert set(staged) == {"provider_gap", "bad_provider"}
    assert set(prepared) == {"provider_gap", "ready"}
    assert actual["bad_provider"]["retained_finmind"]["status"] == "canonical_finmind_source_not_verified"
    assert actual["official_gap"]["status"] == "waiting_canonical_download"
def test_verified_subscription_requires_election_not_a_cash_dividend(tmp_path):
    from datetime import date
    import pytest
    import polars as pl
    from scripts import prepare_tw_day_trade_recovery_batch as batch

    p = tmp_path / "entitlement.parquet"
    day = date(2026, 12, 7)
    row = dict(symbol="2646", date=day, handling="avoid", handling_reason="stock_or_subscription_action",
               stock_terms_complete=True, cash_dividend_per_share=0., stock_dividend_ratio=0.,
               subscription_ratio=.07976774292, subscription_price=15.5)
    pl.DataFrame([row]).write_parquet(p)
    with pytest.raises(batch.SubscriptionElectionPending, match="不發布未核實報酬"):
        batch._require_subscription_evidence_if_applicable(p, "2646", day)
    for other in ([row,row], [{**row,"subscription_price":0.}], [{**row,"stock_terms_complete":False}],
                  [{**row,"symbol":"other"}], [{**row,"cash_dividend_per_share":2.}]):
        pl.DataFrame(other).write_parquet(p)
        assert batch._require_subscription_evidence_if_applicable(p, "2646", day) is None


def test_carry_chain_reads_one_window_and_returns_the_earliest_unproven_day():
    ds = [date(2026,12,d) for d in (4,7,8,9)]
    before = dict(zip(ds[1:],ds))
    reads = []
    def proof(**q):
        reads.append(q)
        return {str(ds[2]):{"paper":"ok"}}
    with pytest.raises(batch.MissingCarriedValuation) as caught:
        batch._accepted_carry_chain(ds[0], ds[-1], "paper", preceding=before.__getitem__, readback=proof)
    assert caught.value.day == ds[1]
    assert reads == [{"start":ds[1],"end":ds[-1],"markets":("paper",)}]
    assert batch._accepted_carry_chain(ds[0],ds[0],"paper",preceding=None,readback=None) == ds[:1]


def test_historical_chart_accepts_only_dated_subsequent_marks_never_account_changes():
    from copy import deepcopy
    day=date(2026,12,10)
    observed=datetime.fromisoformat("2026-12-11T10:01+08:00")
    old={"positions":{"p":{"signed_shares":1000,"last_mark_price":10.,"remaining_entry_fee_twd":3.,
                           "last_mark_at":"2026-12-11T10:00+08:00","last_quote_at":"2026-12-11T09:59+08:00",
                           "closing_auction_order_status":"waiting"}},
         "total_equity_twd":1000.,"cumulative_realized_net_pnl_twd":3.}
    current=deepcopy(old)
    current["positions"]["p"].update(last_mark_price=11.,last_quote_at="2026-12-11T10:00+08:00")
    current["total_equity_twd"]+=1000.
    same=lambda a,b: batch._same_closed_day_valuation_book(a,b,day=day,observed=observed)
    assert same(old,current)
    for change in ({"signed_shares":0},{"remaining_entry_fee_twd":3.1},{"closing_auction_order_status":"filled"},
                   {"last_quote_at":"2026-12-10T11:00+08:00"},{"last_mark_at":None},
                   {"last_quote_at":"2026-12-11T10:02+08:00"},{"last_mark_at":"2026-12-11T09:59+08:00"},
                   {"last_mark_at":"2026-12-11T10:00"}):
        trial=deepcopy(current)
        trial["positions"]["p"].update(change)
        assert not same(old,trial)
    assert not same(old,{**current,"cumulative_realized_net_pnl_twd":5.})
    assert not same(old,{**old,"total_equity_twd":1001.})
    assert not same(old,{**current,"positions":{}})


def test_postclose_repairs_one_prerequisite_then_revalidates_without_executions(tmp_path, monkeypatch):
    target, missing = date(2026,12,10), date(2026,12,9)
    calls = []
    def stage(live, market, day, root, *, publish_chart):
        calls.append((day,publish_chart))
        if len(calls)==1: raise batch.MissingCarriedValuation(missing)
        return {"chart_view_published":True, "chart_view_sha256":"0"*64, "journal_modified":False, "orders":0, "fills":0}
    monkeypatch.setattr(batch, "prepare_retained_carry_curve", stage)
    monkeypatch.setattr(batch.repair, "_has_live_fill", lambda *_: False)
    monkeypatch.setattr(batch, "latest_postclose_recovery_session", lambda _: target)
    row = {}
    assert batch._stage_carry_with_prerequisite(tmp_path,"paper",target,tmp_path,scheduled=True,row=row)["fills"] == 0
    assert calls == [(target,True),(missing,True),(target,True)]
    assert row["prerequisite_day"] == str(missing)
    calls.clear()
    with pytest.raises(batch.MissingCarriedValuation):
        batch._stage_carry_with_prerequisite(tmp_path,"paper",target,tmp_path,scheduled=False,row={})
    assert calls == [(target,False)]
    calls.clear()
    monkeypatch.setattr(batch, "latest_postclose_recovery_session", lambda _: None)
    with pytest.raises(RuntimeError, match="live priority"):
        batch._stage_carry_with_prerequisite(tmp_path,"paper",target,tmp_path,scheduled=True,row={})
    assert calls == [(target,True)]


def test_carry_source_queue_is_deduplicated_by_market_day_not_symbol_and_preserves_pending(monkeypatch):
    from datetime import timedelta
    from downloader import provider_priority
    from scripts.rebuild_tw_day_trade_minute_curves import CarryMinuteEvidenceMissing
    day = date(2026,12,10)
    prior = day - timedelta(days=1)
    observed = datetime.fromisoformat("2026-12-10T16:00:00+08:00")
    monkeypatch.setattr(batch, "latest_postclose_recovery_session", lambda _: day)
    plans = []
    def register(root,plan,*,now):
        plans.append(plan)
        return {"request_id":"one","items":[{"key":"receipt_key","state":"pending"}]}
    monkeypatch.setattr(provider_priority,"register",register)
    error = CarryMinuteEvidenceMissing(["a","b"],[("a",prior),("b",prior),("b",prior)])
    for t in [observed, observed+timedelta(hours=1)]:
        result = batch._queue_carry_minute_evidence(error,session=day,observed=t)
        assert result["status"]=="native_receipts_require_readback" and result["items"][0]["state"]=="pending"
    assert plans[0]==plans[1] and len(plans[0]["items"])==2
    assert all(x["partition"]==str(prior) and x["data_id"]=="" for x in plans[0]["items"])
    monkeypatch.setattr(batch, "latest_postclose_recovery_session", lambda _: None)
    assert batch._queue_carry_minute_evidence(error,session=day,observed=observed) is None
