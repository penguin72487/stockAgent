from datetime import date, datetime
from dataclasses import replace
from itertools import product
import json
from string import ascii_uppercase
from time import perf_counter

import pytest

from stockagent.live import fugle_futures_opening as fugle
from stockagent.live.tw_day_trade_futures_preview import (
    DailyAnchor, FirstPrint, FuturesOpeningCut, Subscription, fugle_cut_path,
    opening_coverage_summary, opening_cut_path, read_opening_cut,
)


DAY, PRIOR = date(2026, 11, 24), date(2026, 11, 23)
ANCHOR = DailyAnchor(100., 99., 60, "a" * 64)


def at(clock):
    return datetime.fromisoformat(f"{DAY}T{clock}+08:00")


def micros(clock):
    return int(at(clock).timestamp() * 1_000_000)


def exhibit(code="CDFL6", **extra):
    return {"symbol": code, "type": "FUTURE", "openDatetime": at("08:45:00").isoformat(),
            "startDate": "2026-10-21", "settlementDate": "2026-12-16", "endDate": "2026-12-16",
            "referencePrice": 99., **extra}


def test_full_roster_plan_uses_dated_physical_month_and_separates_basis():
    body = {"date": DAY.isoformat(), "exchange": "TAIFEX", "type": "FUTURE", "session": "REGULAR",
            "data": [exhibit(), exhibit("QFFL6", referencePrice=50.),
                     exhibit("NYFL6", startDate=DAY.isoformat()), exhibit("NYF1L6"),
                     exhibit("CDFK6"), exhibit("TXFL6"), exhibit("XKFC7", isSpread=True)]}
    options = {"session": DAY, "previous": PRIOR, "products_by_symbol":
        {"2330": ["CD", "QF"], "0050": ["NY"]}, "anchors": {("CDF", "202612"): ANCHOR,
                                                  ("NYF", "202612"): ANCHOR}, "capacity": 300}
    result = fugle.bind_regular_contracts(body, **options)
    assert [(r.symbol, r.code, r.anchor is not None) for r in result] == [
        ("2330", "CDFL6", True), ("0050", "NYFL6", False)]
    with pytest.raises(ValueError, match="regular"):
        fugle.bind_regular_contracts({**body, "session": "AFTERHOURS"}, **options)
    with pytest.raises(ValueError, match="duplicated"):
        fugle.bind_regular_contracts({**body, "data": [exhibit(), exhibit()]}, **options)


def agg(**extra):
    return {"exchange": "TAIFEX", "type": "FUTURE", "date": DAY.isoformat(), "symbol": "CDFL6",
            "openPrice": 102., "openTime": micros("08:45:00.125"),
            "lastTrade": {"time": micros("08:45:00.125"), "price": 102., "size": 7},
            "total": {"tradeVolume": 7}, **extra}


def test_snapshot_after_reconnect_uses_real_open_not_latest_or_cumulative_qty():
    binding = Subscription("2330", "CDF", "202612", "CDFL6", ANCHOR)
    same = fugle.regular_open_from_aggregate(agg(), binding=binding, session=DAY,
                                            received_at=at("08:45:01"))
    assert same.volume == 7
    later = fugle.regular_open_from_aggregate(agg(
        lastTrade={"time": micros("08:45:03"), "price": 105., "size": 1},
        total={"tradeVolume": 50}), binding=binding, session=DAY, received_at=at("08:45:04"))
    assert later.price == 102. and later.volume is None
    assert later.exchanged_at == same.exchanged_at and later.received_at > same.received_at
    assert replace(later, subscription=replace(binding, anchor=None)).gap is None
    for invalid in (agg(type="FUTURE_AH"), agg(isTrial=True), agg(afterHours=True), agg(openPrice=float("inf")),
                    agg(symbol="CDFR1"), agg(openTime=micros("08:44:20")), agg(lastTrade=None),
                    agg(total={"tradeVolume": 0}), agg(date=PRIOR.isoformat())):
        assert fugle.regular_open_from_aggregate(invalid, binding=binding, session=DAY,
                                               received_at=at("08:45:04")) is None


def test_source_ack_and_late_receive_are_independent_of_model_cut():
    item = Subscription("2330", "CDF", "202612", "CDFL6", ANCHOR)
    measure = fugle._FugleEvidence((item,), ("2330", "2317"), DAY, PRIOR)
    message = {"event": "snapshot", "channel": "aggregates", "id": "x", "data": agg()}
    ids = {}
    measure.accept(message, at("08:45:01"), ids)
    assert not measure.opens
    measure.accept({"event": "subscribed", "data": [{"id": "x", "symbol": "CDFL6", "channel": "aggregates"}]},
                   at("08:45:02"), ids)
    measure.accept(message, at("08:45:10"), ids)
    assert not measure.early_cut().prints
    assert measure.early_cut().covered_symbols == ("2330",)
    receipt = measure.session_receipt("session_ended", at("13:46:00"))
    assert len(receipt["opening_observations"]) == 1 and receipt["missing_is_not_no_trade"]


def test_auth_allows_non_auth_frames_but_separates_refusal_from_transient_failure():
    class Socket:
        def __init__(self, *messages):
            self.messages = iter(messages)

        def send(self, raw):
            assert json.loads(raw)["event"] == "auth"

        def recv(self, **kwargs):
            return json.dumps(next(self.messages))

    fugle._authenticate(Socket({"event": "heartbeat"}, {"event": "authenticated"}), "fixture")
    with pytest.raises(fugle._StreamDenied):
        fugle._authenticate(Socket({"event": "error", "code": 1000}), "fixture")
    with pytest.raises(OSError) as transient:
        fugle._authenticate(Socket({"event": "error", "code": 1011}), "fixture")
    assert not isinstance(transient.value, fugle._StreamDenied)


@pytest.mark.parametrize("meta_status", [200, 403])
def test_capture_integration_no_reconnect_on_entitlement_and_separate_late_receipt(
        tmp_path, monkeypatch, meta_status):
    import requests
    import websockets.sync.client

    seen = at("08:40:00")
    tick_calls = []
    ticker_payload = {"date": DAY.isoformat(), "exchange": "TAIFEX", "type": "FUTURE",
                      "session": "REGULAR", "data": [exhibit()]}

    class CaptureClock(datetime):
        @classmethod
        def now(cls, tz):
            return seen.astimezone(tz)

    class Resource:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    class Metadata(Resource):
        status_code = meta_status

        def json(self):
            return ticker_payload

    class Stream(Resource):
        messages = iter([
            ("08:40:00", {"event": "heartbeat"}),
            ("08:40:00", {"event": "authenticated"}),
            ("08:40:01", {"event": "subscribed", "data": [
                {"id": "token", "channel": "aggregates", "symbol": "CDFL6"}]}),
            ("08:45:09", {"event": "snapshot", "id": "token", "channel": "aggregates", "data": agg()}),
        ])

        def recv(self, *, timeout):
            nonlocal seen
            stamp, message = next(self.messages)
            seen = at(stamp)
            return json.dumps(message)

        def send(self, raw):
            message = json.loads(raw)
            if message["event"] == "subscribe":
                assert message["data"] == {"channel": "aggregates", "symbols": ["CDFL6"], "afterHours": False}

    def connect(url, **kwargs):
        tick_calls.append(url)
        return Stream()

    monkeypatch.setattr(fugle, "datetime", CaptureClock)
    monkeypatch.setattr(requests, "get", lambda *a, **k: Metadata())
    monkeypatch.setattr(websockets.sync.client, "connect", connect)
    path = fugle_cut_path(tmp_path, DAY)
    fugle._capture_fugle(path, session=DAY, previous=PRIOR, products_by_symbol={"2330": ["CD"]},
                         anchors={("CDF", "202612"): ANCHOR}, capacity=300, key="fixture")
    summary = opening_coverage_summary(tmp_path, session=DAY, observed=at("09:00:00"))
    final = summary["fugle_eventual_capture"]
    if meta_status == 403:
        assert not tick_calls and summary["verified_open_count"] is None
        assert final["state"] == "instrument_http_403" and final["observed_count"] == 0
    else:
        assert tick_calls == [fugle._STREAM_URL]
        assert summary["verified_open_count"] == 0 and final["preopen_acknowledged_count"] == 1
        assert final["state"] == "all_planned_opens_observed" and final["observed_count"] == 1
    assert "fixture" not in path.with_suffix(".coverage.json").read_text()


def test_roll_day_prefers_nonexpiring_month_and_preserves_the_same_contract_basis():
    day, prior = date(2026, 11, 18), date(2026, 11, 17)
    opening = f"{day}T08:45:00+08:00"
    body = {"date": day.isoformat(), "exchange": "TAIFEX", "type": "FUTURE", "session": "REGULAR",
            "data": [exhibit("CDFK6", openDatetime=opening, settlementDate=str(day), endDate=str(day)),
                     exhibit("CDFL6", openDatetime=opening)]}
    options = {"session": day, "previous": prior, "products_by_symbol": {"2330": ["CD"]},
               "anchors": {(f"CDF", month): ANCHOR for month in ("202611", "202612")}, "capacity": 300}
    assert fugle.bind_regular_contracts(body, **options)[0].code == "CDFL6"
    selected = fugle.bind_regular_contracts({**body, "data": body["data"][:1]}, **options)[0]
    assert selected.code == "CDFK6" and selected.anchor is None


def test_price_conflicts_are_compared_only_for_same_physical_contract_and_never_blended(tmp_path):
    def p(symbol, code, price, source):
        binding = Subscription(symbol, code[:3], "202612", code, ANCHOR)
        return FirstPrint(binding, price, 1, at("08:45:00.125"), at("08:45:02"), source)

    earlier, alternative = "shioaji_tick", "fugle_regular_aggregates"
    expect = ("0050", "1101", "2317", "2330")
    primary = FuturesOpeningCut(DAY, PRIOR, at("08:45:08"), 3, (
        p("0050", "NYFL6", 77., earlier), p("2317", "DHFL6", 194., earlier),
        p("2330", "CDFL6", 12345., earlier)), expect, ("0050", "2317", "2330"))
    backup = FuturesOpeningCut(DAY, PRIOR, at("08:45:08"), 4, (
        p("0050", "NYFL6", 77., alternative), p("2317", "DHAL6", 196., alternative),
        p("2330", "CDFL6", 104., alternative), p("1101", "CAFL6", 25., alternative)),
        expect, expect)
    for path, cut in ((opening_cut_path(tmp_path, DAY), primary), (fugle_cut_path(tmp_path, DAY), backup)):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({**cut.source_payload(), "input_generation": cut.generation}))
    combined = read_opening_cut(tmp_path, DAY)
    assert combined.matching_count == 1 and combined.price_conflicts == ("2330",)
    assert combined.different_contracts == ("2317",)
    assert [r.subscription.symbol for r in combined.prints] == ["0050", "1101", "2317"]
    summary = opening_coverage_summary(tmp_path, session=DAY, observed=at("09:00:00"))
    assert summary["unresolved_count"] == 1 and summary["same_contract_price_conflict_count"] == 1
    assert "12345" not in json.dumps(summary) and summary["union_subscription_count"] == 4
    assert opening_coverage_summary(tmp_path, session=DAY, observed=at("08:45:01"))["verified_open_count"] is None


def test_273_full_axis_reserves_slots_and_compares_200_overlap_without_double_count(tmp_path):
    started = perf_counter()
    products = {str(1000 + i): ["".join(root)] for i, root in enumerate(product(ascii_uppercase, repeat=2))
                if i < 273}
    axis = tuple(products)
    anchors = {(f"{values[0]}F", "202612"): ANCHOR for values in products.values()}
    body = {"date": DAY.isoformat(), "exchange": "TAIFEX", "type": "FUTURE", "session": "REGULAR",
            "data": [exhibit(f"{values[0]}FL6") for values in products.values()]}
    targets = fugle.bind_regular_contracts(body, session=DAY, previous=PRIOR, products_by_symbol=products,
                                          anchors=anchors, capacity=300)
    assert len(targets) == len(axis) == 273
    evidence, ids = fugle._FugleEvidence(targets, axis, DAY, PRIOR), {}
    evidence.accept({"event": "subscribed", "data": [
        {"id": f"id-{i}", "symbol": binding.code, "channel": "aggregates"}
        for i, binding in enumerate(targets)]}, at("08:40:00"), ids)
    for i, binding in enumerate(targets):
        evidence.accept({"event": "data", "channel": "aggregates", "id": f"id-{i}", "data":
                         agg(symbol=binding.code)}, at("08:45:01"), ids)
    alternate = evidence.early_cut()
    primary = FuturesOpeningCut(DAY, PRIOR, at("08:45:08"), 200, tuple(
        replace(row, source="shioaji_tick") for row in alternate.prints[:200]), axis, axis[:200])
    fugle._publish_cut(opening_cut_path(tmp_path, DAY), primary)
    fugle._publish_cut(fugle_cut_path(tmp_path, DAY), alternate)
    summary = opening_coverage_summary(tmp_path, session=DAY, observed=at("08:56:00"))
    assert summary["union_subscription_count"] == summary["verified_open_count"] == 273
    assert summary["same_contract_price_match_count"] == 200
    assert summary["verified_open_milestones"] == {"1000": 0, "5000": 273, "8000": 273}
    assert summary["unresolved_count"] == 0
    print(f"synthetic 273 contracts, 200 overlaps, two durable cuts and audit: {(perf_counter()-started)*1000:.2f} ms")
