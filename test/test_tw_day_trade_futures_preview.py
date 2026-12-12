from datetime import date, datetime, timedelta
from math import log
from types import SimpleNamespace as NS

import numpy as np
import pytest

from stockagent.live import tw_day_trade_futures_preview as preview


DAY = date(2026, 11, 24)
PRIOR = date(2026, 11, 23)


def at(clock, day=DAY):
    return datetime.fromisoformat(f"{day}T{clock}+08:00")


def sub(symbol="2330", code="CDFL6"):
    return preview.Subscription(symbol, code[:3], "202612", code, preview.DailyAnchor(100., 98., 25, "a" * 64))


def tick(**overrides):
    fields = dict(code="CDFL6", datetime=at("08:45:00.500").replace(tzinfo=None),
                  simtrade=False, volume=3, total_volume=3, open=101., close=101.)
    return NS(**{**fields, **overrides})


def test_preopen_lane_can_use_idle_quotes_without_resolving_prior_paper_inventory():
    retained = {"positions": {"position-1": {"session_date": str(PRIOR), "signed_shares": -1000}},
                "pending_entry_orders": {"2330": {"status": "cancelled_exit_priority"}},
                "pending_reduction_orders": {"2330": {"status": "inventory_target_retained"}}}
    assert preview.cash_lane_blockers_for_futures_preview({"paper": retained}, DAY) == ()
    assert retained["positions"]["position-1"]["signed_shares"] == -1000


@pytest.mark.parametrize("patch,blocked", [
    ({"ledger_state_divergence": True}, "cash_ledger_divergence"),
    ({"positions": {"id": {"signed_shares": 1000}}}, "cash_inventory_clock_unverified"),
    ({"positions": {"id": {"session_date": str(DAY), "signed_shares": -1000}}}, "cash_inventory_current_or_future"),
    ({"pending_entry_orders": {"2330": {"status": "waiting_source"}}}, "cash_work_pending_or_unverified"),
    ({"pending_reduction_orders": {"2330": {"status": "working"}}}, "cash_work_pending_or_unverified"),
    ({"pending_reduction_orders": None}, "cash_work_pending_or_unverified"),
])
def test_preopen_lane_fails_closed_for_cash_risk_or_unverified_state(patch, blocked):
    assert blocked in preview.cash_lane_blockers_for_futures_preview({"paper": {"positions": {}, **patch}}, DAY)


def test_gate_checks_running_producer_hook_not_module_name_or_checkout(tmp_path):
    from scripts import check_tw_day_trade_preopen_readiness as gate
    assert gate._native_futures_hook(gate.REPO_ROOT) == "producer_hook_present"
    assert gate._native_futures_hook(tmp_path) == "producer_source_absent"
    impl=tmp_path/"stockagent/live/tw_day_trade_futures_preview.py"
    runner=tmp_path/"scripts/run_tw_day_trade_simulation.py"
    impl.parent.mkdir(parents=True); runner.parent.mkdir()
    impl.write_text("def capture_native_futures_opening(): pass")
    runner.write_text('"""capture_native_futures_opening _start_native_futures_preview"""')
    assert gate._native_futures_hook(tmp_path) == "producer_hook_absent"
    runner.write_text("invalid Python !!!")
    assert gate._native_futures_hook(tmp_path) == "native_source_unverified"


def test_gate_distinguishes_before_due_missing_source_paper_identity_and_real_cuts(tmp_path):
    import json
    from scripts import check_tw_day_trade_preopen_readiness as gate

    def observe(wall, *, identity="generation", owner=True, native="producer_hook_present", session="open"):
        paper={"simulation_only":owner,"production_order_possible":not owner,"engine_run_id":"generation"}
        return gate._futures_preview_observation(observed=at(wall),session_state=session,state_root=tmp_path,
            native={"state":native},status={**paper,"updated_at":at(wall).isoformat()},
            sync={**paper,"engine_run_id":identity,"published_at":at(wall).isoformat()})
    assert observe("08:32:00")["ready"] is None
    assert observe("08:46:00",session="closed")["state"]=="not_a_session"
    assert observe("08:46:00",native="producer_source_absent")["ready"] is False
    assert observe("08:46:00")["source_cut"]["verified_open_count"] is None
    path=preview.opening_cut_path(tmp_path,DAY)
    path.parent.mkdir()
    attempt_path = path.with_suffix(".native-attempt.json")
    attempt = {"contract": "tw_stock_futures_native_capture_attempt_v1", "session_date": DAY.isoformat(),
               "state": preview.ATTEMPT_STARTED_NO_TERMINAL, "started_at": at("08:40:00").isoformat(),
               "finished_at": None}
    attempt_path.write_text(json.dumps(attempt))
    assert "native_attempt" not in observe("08:38:00")
    assert observe("08:44:00")["native_attempt"]["state"] == preview.ATTEMPT_STARTED_NO_TERMINAL
    assert observe("08:44:00")["ready"] is None
    started_only = observe("08:46:00")
    assert started_only["state"] == "capture_started_cut_and_terminal_unverified" and not started_only["ready"]
    assert started_only["source_cut"]["verified_open_count"] is None
    cap=preview.FirstPrintCapture(session=DAY,previous=PRIOR)
    cap.arm(sub(),at("08:40:00"))
    cap.on_tick(tick(),received_at=at("08:45:01"))
    cut=cap.seal(at("08:45:08"))
    path.write_text(json.dumps({**cut.source_payload(),"input_generation":cut.generation}))
    assert observe("08:45:07")["source_cut"] is None
    assert observe("08:46:00",identity="other")["state"]=="current_paper_owner_unverified"
    assert not observe("08:46:00",owner=False)["ready"]
    result=observe("08:46:00")
    assert result["ready"] and result["source_cut"]["model_basis_count"]==1
    assert result["executable"] is False and result["broker_calls"]==0


def test_first_real_regular_print_is_frozen_and_receipt_recovers_exactly():
    capture = preview.FirstPrintCapture(session=DAY, previous=PRIOR)
    assert capture.arm(sub(), at("08:39:00"))
    assert not capture.arm(sub("2317", "DHFL6"), at("08:45:00"))
    for untrusted in (
        tick(simtrade=True), tick(simtrade=None), tick(volume=0, total_volume=0),
        tick(total_volume=400), tick(open=100., close=102.), tick(volume=True, total_volume=1),
        tick(datetime=at("18:45:00", PRIOR)), tick(datetime=at("08:44:59")),
        tick(datetime=at("08:45:02")), tick(code="CDFR1"),
    ):
        capture.on_tick(untrusted, received_at=at("08:45:01"))
    assert capture.seal(at("08:45:01")) is None
    assert not capture._prints
    capture.on_tick(tick(), received_at=at("08:45:01"))
    capture.on_tick(tick(open=102., close=102.), received_at=at("08:45:03"))
    cut = capture.seal(at("08:45:08"))
    capture.on_tick(tick(open=103., close=103.), received_at=at("08:45:09"))
    assert capture.seal(at("08:51:00")) is cut
    assert len(cut.prints) == 1
    assert cut.prints[0].gap == pytest.approx(log(101. / 100.))
    assert cut.prints[0].gap != pytest.approx(log(101. / 98.))  # Never use settlement.
    payload = {**cut.source_payload(), "input_generation": cut.generation}
    assert preview.FuturesOpeningCut.from_receipt(payload) == cut
    payload["prints"][0]["price"] = 99.
    with pytest.raises(ValueError, match="digest"):
        preview.FuturesOpeningCut.from_receipt(payload)


def test_daily_anchor_is_strictly_the_previous_regular_monthly_real_close(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    base = dict(date=PRIOR, product="CDF", contract="202612", close=100., settlement=98.,
                volume=25, source_sha256="a" * 64, session="一般", session_reported=True,
                series_type="monthly")
    path = tmp_path / "daily.parquet"
    pq.write_table(pa.Table.from_pylist([
        base, {**base, "session": "盤後", "close": 97.},
        {**base, "date": DAY, "close": 300.},
        {**base, "contract": "202701", "volume": 0},
        {**base, "contract": "202702", "series_type": "weekly"},
        {**base, "contract": "202703", "session_reported": False},
    ]), path)
    assert preview.load_daily_anchors(path, PRIOR, {"CDF"}) == {
        ("CDF", "202612"): sub().anchor}
    pq.write_table(pa.Table.from_pylist([base, base]), path)
    with pytest.raises(ValueError, match="ambiguous"):
        preview.load_daily_anchors(path, PRIOR, {"CDF"})


def _contracts(changes=None):
    rows = {}
    for symbol, product in (("2330", "CDF"), ("2317", "DHF"), ("0050", "NYF")):
        code = f"{product}L6"
        rows[f"{product}R1"] = NS(target_code=code)
        rows[code] = NS(code=code, root=product, delivery_month="202612", underlying_code=symbol,
                        quote_ccy="TWD", spec_kind="stock_fut", reference=98.,
                        update_date=DAY, begin_date=PRIOR, last_trading_date=date(2026, 12, 16))
    if changes:
        for field, value in changes.items():
            setattr(rows["CDFL6"], field, value)
    return NS(contracts=NS(get=rows.get, info=lambda contract: contract))


def test_matches_exact_underlying_month_and_prefers_liquid_contracts():
    products = {"2330": ["CD"], "2317": ["DH"], "0050": ["NY"]}
    anchors = {(key, "202612"): preview.DailyAnchor(100., 98., volume, "a" * 64)
               for key, volume in (("CDF", 100), ("DHF", 10), ("NYF", 50))}
    items = preview.resolve_subscriptions(_contracts(), products_by_symbol=products, anchors=anchors,
                                           session=DAY, previous=PRIOR, capacity=2)
    assert [item.symbol for item, _ in items] == ["2330", "0050"]
    for conditions in ({"underlying_code": "2317"}, {"reference": 92.}, {"update_date": PRIOR},
                       {"last_trading_date": DAY}, {"delivery_month": "202611"}, {"quote_ccy": "USD"}):
        items = preview.resolve_subscriptions(_contracts(conditions), products_by_symbol=products, anchors=anchors,
                                               session=DAY, previous=PRIOR, capacity=2)
        assert [item.symbol for item, _ in items] == ["0050", "2317"]


def test_failed_subscription_cannot_add_a_print_or_unsubscribe_someone_elses_contract():
    callbacks, attempted, removed = [], [], []

    def subscribe(contract, **_):
        attempted.append(contract)
        if contract == "unavailable":
            raise RuntimeError("simulated failure")

    api = NS(set_on_tick_fop_v1_callback=callbacks.append, subscribe=subscribe,
             unsubscribe=lambda contract, **_: removed.append(contract))
    capture = preview.FirstPrintCapture(session=DAY, previous=PRIOR)
    stream = preview.ShioajiPreviewStream(api, capture)
    now = [at("08:41:00")]
    assert stream.subscribe([(sub(), "unavailable"), (sub("2317", "DHFL6"), "live")],
                            quote_type="tick", version=1, now=lambda: now[0], pace=lambda _: None) == 1
    now[0] = at("08:45:01")
    callbacks[0](tick())
    callbacks[0](tick(code="DHFL6"))
    cut = capture.seal(at("08:45:09"))
    assert [p.subscription.symbol for p in cut.prints] == ["2317"]
    assert stream.unsubscribe(quote_type="tick", version=1, pace=lambda _: None) == 0
    assert attempted == ["unavailable", "live"] and removed == attempted


def test_native_owner_freezes_one_receipt_and_releases_shared_capacity(tmp_path, monkeypatch):
    from stockagent.data import tw_stock_futures_catalog as catalog
    from stockagent.live import fugle_futures_opening, market_status, quote_provider, tw_day_trade_dashboard

    now, callbacks, requests, slots = [at("08:41:50")], [], [], []
    api = _contracts()
    api.set_on_tick_fop_v1_callback = callbacks.append
    api.subscribe = lambda contract, **_: requests.append(("sub", contract.code))
    api.unsubscribe = lambda contract, **_: requests.append(("unsub", contract.code))

    def pause(seconds):
        before = now[0]
        now[0] += timedelta(seconds=seconds)
        if before < at("08:45:00.600") <= now[0]:
            callbacks[-1](tick())

    monkeypatch.setattr(preview, "_now", lambda: now[0])
    monkeypatch.setattr(preview, "time_module", NS(sleep=pause))
    monkeypatch.setattr(tw_day_trade_dashboard, "dashboard_session_clock",
                        lambda _: pytest.fail("browser rollover is not a price source"))
    monkeypatch.setattr(market_status, "tw_stock_day_decision",
                        lambda day, **_: NS(status="actual_open" if day == PRIOR else "unknown"))
    monkeypatch.setattr(catalog, "load_stock_futures_catalog", lambda **_: NS(
        reason="", products={"2330": ["CD"]}, observed_at=at("16:00:00", PRIOR).isoformat()))
    monkeypatch.setattr(preview, "load_daily_anchors",
                        lambda *_: {("CDF", "202612"): sub().anchor})
    monkeypatch.setattr(quote_provider, "prepare_shioaji_futures_preview_client", lambda *_1, **_2: api)
    monkeypatch.setattr(quote_provider, "reserve_shioaji_futures_preview_slots",
                        lambda _, count: slots.append(count))
    # A startup error in the optional feed cannot hide the healthy native lane.
    def fugle_start(*_):
        attempt = preview.read_native_futures_capture_attempt(tmp_path, DAY, now[0])
        assert attempt["state"] == preview.ATTEMPT_STARTED_NO_TERMINAL and attempt["finished_at"] is None
        assert attempt["stage"] == "fugle_setup"
        assert not preview.opening_cut_path(tmp_path, DAY).exists()
        raise RuntimeError("independent start failed")
    monkeypatch.setattr(fugle_futures_opening, "start_fugle_futures_capture", fugle_start)

    preview.capture_native_futures_opening(repo=tmp_path, state_dir=tmp_path, session=DAY)
    cut = preview.read_opening_cut(tmp_path, DAY)
    assert cut and len(cut.prints) == 1 and cut.prints[0].subscription.symbol == "2330"
    assert requests == [("sub", "CDFL6"), ("unsub", "CDFL6")] and slots == [1, 0]
    proof = preview.opening_coverage_summary(tmp_path, session=DAY, observed=at("08:46:00"))
    assert proof["native_attempt"]["state"] == "cut_published"
    assert proof["native_attempt"]["stage"] == "first_prints"
    assert proof["verified_open_count"] == 1
    now[0] = at("08:40:00")  # Replace neither that immutable receipt nor live orders.
    preview.capture_native_futures_opening(repo=tmp_path, state_dir=tmp_path, session=DAY)
    assert preview.read_opening_cut(tmp_path, DAY) == cut and slots == [1, 0]


@pytest.mark.parametrize("status", ["scheduled_open", "unknown"])
def test_native_owner_never_skips_unverified_preceding_day_and_records_it(tmp_path, monkeypatch, status):
    from stockagent.live import market_status, quote_provider

    requested_days = []
    def decision(day, **_):
        requested_days.append(day)
        return NS(status=status if day == PRIOR else "actual_open")
    monkeypatch.setattr(market_status, "tw_stock_day_decision", decision)
    monkeypatch.setattr(preview, "_now", lambda: at("08:40:00"))
    monkeypatch.setattr(quote_provider, "prepare_shioaji_futures_preview_client",
                        lambda *_1, **_2: pytest.fail("unverified session must not borrow a client"))
    preview.capture_native_futures_opening(repo=tmp_path, state_dir=tmp_path, session=DAY)
    assert requested_days == [PRIOR]
    assert preview.read_opening_cut(tmp_path, DAY) is None
    proof = preview.opening_coverage_summary(tmp_path, session=DAY, observed=at("08:46:00"))
    assert proof["state"] == "cut_not_observed"
    assert proof["verified_open_count"] is None
    assert proof["native_attempt"]["state"] == "previous_completed_session_unverified"
    assert "native_attempt" not in preview.opening_coverage_summary(
        tmp_path, session=DAY, observed=at("08:39:00"))


def test_previous_cash_session_skips_only_verified_closure(tmp_path, monkeypatch):
    from stockagent.live import market_status

    earlier = PRIOR - timedelta(days=1)
    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda day, **_: NS(
        status={PRIOR: "closed", earlier: "actual_open"}[day]))
    assert preview._previous_completed_cash_session(tmp_path, at("08:40:00")) == earlier


def test_native_quote_lane_retires_only_stale_owned_cash_subscriptions(monkeypatch):
    from stockagent.live import quote_provider as quotes

    released = []
    api = NS(contracts=NS(get=lambda code: code),
             unsubscribe=lambda code, **_: released.append(code))
    monkeypatch.setattr(quotes, "_shioaji_stock_api", lambda: api)
    monkeypatch.setattr(quotes, "_SHIOAJI_STOCK_API", api)
    monkeypatch.setattr(quotes, "_SHIOAJI_STOCK_ORDER_OWNER", None)
    monkeypatch.setattr(quotes, "_SHIOAJI_FUTURES_PREVIEW_SLOTS", None)
    monkeypatch.setattr(quotes, "_SHIOAJI_STREAM_API", api)
    monkeypatch.setattr(quotes, "_SHIOAJI_STREAM_SESSION", DAY)
    monkeypatch.setattr(quotes, "_SHIOAJI_STREAM_TARGET", ("2330",))
    monkeypatch.setattr(quotes, "_SHIOAJI_STREAM_TARGET_READY", True)
    monkeypatch.setattr(quotes, "_SHIOAJI_STREAM_SUBSCRIPTIONS", {("2330", "quote")})
    assert quotes.prepare_shioaji_futures_preview_client(DAY, now=lambda: at("08:55:00")) is None
    assert quotes.prepare_shioaji_futures_preview_client(DAY, now=lambda: at("08:39:00")) is None
    assert released == []
    monkeypatch.setattr(quotes, "_SHIOAJI_STREAM_SESSION", PRIOR)
    assert quotes.prepare_shioaji_futures_preview_client(DAY, now=lambda: at("08:39:00")) is api
    assert released == ["2330"] and not quotes._SHIOAJI_STREAM_SUBSCRIPTIONS
    assert not quotes._SHIOAJI_STREAM_TARGET_READY


@pytest.mark.parametrize("factorized", [False, True])
def test_only_the_preview_gap_changes_on_the_original_cash_axis(factorized):
    from stockagent.data.factorized_panel import FactorizedLiveWindow
    from stockagent.live import signal_engine as signals

    # Ordered axis deliberately differs from the subscription/source order.
    cash = np.arange(12, dtype=np.float32).reshape(2, 3, 2)
    cash.flags.writeable = False
    base = FactorizedLiveWindow(cash, 0, 2) if factorized else cash
    panel = NS(symbols=["0050", "2330.TW", "2317"],
               feature_names=["another_feature", signals.DAY_TRADE_OPEN_GAP_FEATURE])
    capture = preview.FirstPrintCapture(session=DAY, previous=PRIOR)
    capture.arm(sub(), at("08:39:00"))
    capture.arm(sub("2317", "DHFL6"), at("08:39:00"))
    capture.on_tick(tick(), received_at=at("08:45:01"))
    capture.on_tick(tick(code="DHFL6"), received_at=at("08:45:01"))
    cut = capture.seal(at("08:45:08"))
    overlay, evidence = signals._apply_futures_preview_feature(
        base, panel, np.array([True, True, False]), cut)
    result = overlay[-1] if factorized else overlay.last_row()
    expected = cash[-1].copy()
    expected[1, 1] = log(101. / 100.)
    np.testing.assert_array_equal(result, expected)
    np.testing.assert_array_equal(np.asarray(base[-1]), cash[-1])
    assert evidence["used_count"] == 1 and evidence["observed_count"] == 2
    assert evidence["input_generation"] == cut.generation
