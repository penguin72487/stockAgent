from __future__ import annotations

from copy import deepcopy
from contextlib import nullcontext
from datetime import date, datetime, time, timedelta
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import repair_tw_day_trade_flat_opening as repair
import stockagent.live.tw_day_trade_dashboard as dashboard
from stockagent.backtest.tw_execution import TaiwanFeeSchedule
from stockagent.live.tw_day_trade_simulation import LiveEligibility, ModeSpec, TwDayTradeSimulationEngine


def test_repair_uses_native_promoted_accounting_admission(monkeypatch, tmp_path):
    seen = {}
    def mode_specs(markets_dir, **kwargs):
        seen.update(markets_dir=markets_dir, **kwargs)
        return [SimpleNamespace(market="research")], {"research": "live-config"}, {}
    monkeypatch.setattr(repair, "_mode_specs", mode_specs)
    monkeypatch.setattr(repair, "replace", lambda spec, **changes: SimpleNamespace(**vars(spec), **changes))
    markets_dir, live_dir = tmp_path / "markets", tmp_path / "live"
    spec, live = repair._spec("research", markets_dir, live_dir, True)
    assert seen == {"markets_dir": markets_dir, "promoted_research_state_dir": live_dir}
    assert spec.historical_progressive_revision_replay is True
    assert live == "live-config"


def test_repair_pins_current_official_partition_not_legacy_bytes(tmp_path):
    import polars as pl
    from stockagent.data.working_parquet import reference_path, store_table

    path = tmp_path / "twse_daily_ohlcv.parquet"
    pl.DataFrame({"date": ["2026-11-13"], "open": [100.0]}).write_parquet(path)
    retained_sha = repair._sha256(path)
    store_table(
        path, pl.DataFrame({"date": ["2026-11-13", "2026-11-16"],
                            "open": [100.0, 105.0]}).to_arrow(),
        source_identity={"provider": "test"}, partition_rows=1,
    )

    lineages, pins = repair._pin_official_daily_sources((path,))
    assert lineages[str(path)]["kind"] == "partitioned"
    assert repair._sha256(path) == retained_sha
    assert str(path) not in {pin["path"] for pin in pins}
    assert str(reference_path(path)) in {pin["path"] for pin in pins}
    assert len(pins) == 4  # manifest, two members, exact mutable reference
    repair._assert_source_pins(pins)

    store_table(
        path, pl.DataFrame({"date": ["2026-11-13", "2026-11-16"],
                            "open": [100.0, 106.0]}).to_arrow(),
        source_identity={"provider": "test-revision"}, partition_rows=1,
    )
    changed, _ = repair._pin_official_daily_sources((path,))
    assert changed != lineages
    with pytest.raises(RuntimeError, match="repair source changed"):
        repair._assert_source_pins(pins)


def _flat() -> dict:
    return {"engine_status": "flat_no_executable_signal", "positions": {},
            "pending_entry_orders": {}, "pending_reduction_orders": {},
            "entry_requested_shares": 0, "entry_filled_shares": 0,
            "initial_capital_twd": 10_000_000, "cumulative_realized_net_pnl_twd": 2_000_000,
            "total_equity_twd": 12_000_000, "session_sizing_nav_twd": 12_000_000,
            "session_date": "2026-10-07", "signal_id": "original-7",
            "entry_completed_at": "2026-10-07T09:00:03+08:00",
            "processed_signal_ids": ["original-6", "original-7"]}


@pytest.mark.parametrize("change", [
    {"positions": {"p": {"signed_shares": 0}}},
    {"entry_requested_shares": 1000}, {"entry_filled_shares": 1000},
    {"pending_entry_orders": {"p": {}}}, {"pending_reduction_orders": {"p": {}}},
    {"ledger_state_divergence": {"kind": "unknown"}}, {"engine_status": "active"},
])
def test_repair_refuses_existing_orders_fills_and_even_closed_history(change):
    with pytest.raises(RuntimeError):
        repair._require_empty_target({**_flat(), **change})


def test_missing_session_append_retains_prior_closed_history_without_rearming():
    mode = {**_flat(), "positions": {"closed": {"signed_shares": 0}},
            "entry_requested_shares": 1000, "entry_filled_shares": 1000}
    repair._require_missing_session_target(mode, date(2026, 10, 8))
    assert mode["positions"] == {"closed": {"signed_shares": 0}}
    with pytest.raises(RuntimeError):
        repair._require_empty_target(mode)


@pytest.mark.parametrize("fault", [None, "wrong_market", "wrong_session", "unbound",
                                   "broker_claim", "live_window"])
def test_missing_session_accepts_only_exact_promoted_terminal_replay(tmp_path, monkeypatch, fault):
    mode = {**_flat(), "market": "m", "execution_evidence_complete": False,
            "pending_entry_orders": {"2330": {"status": "cancelled_exit_priority"}}}
    before = deepcopy(mode)
    evidence = {"contract": "promoted_completed_replay_terminal_orders_v1", "market": "m",
                "session_date": mode["session_date"], "account_and_execution_intentions_unchanged": True,
                "source_or_runtime_readiness_claimed": False, "broker_fill_claimed": False,
                "admission_scope": "off_session_reload_only"}
    for change, values in {
        "wrong_market": {"market": "other"},
        "wrong_session": {"session_date": "2026-10-06"},
        "unbound": {"account_and_execution_intentions_unchanged": False},
        "broker_claim": {"broker_fill_claimed": True},
    }.items():
        if fault == change:
            evidence.update(values)
    now = datetime(2026, 10, 9, 10 if fault == "live_window" else 14, tzinfo=repair.TAIPEI)

    def read_bound_evidence(root, candidate, *, now, allow_after_close_reload):
        assert root == tmp_path and candidate == before and allow_after_close_reload is True
        return evidence

    monkeypatch.setattr("stockagent.live.day_trade_addition.promoted_completed_replay_orders_proof",
                        read_bound_evidence)
    kwargs = {"events_path": tmp_path / "events.jsonl", "observed": now}
    if fault:
        with pytest.raises(RuntimeError, match="active or unknown pending orders"):
            repair._require_missing_session_target(mode, date(2026, 10, 8), **kwargs)
    else:
        proof = repair._require_missing_session_target(mode, date(2026, 10, 8), **kwargs)
        assert proof == {key: value for key, value in evidence.items() if key != "admission_scope"}
        assert mode == before


def test_isolated_prior_account_only_normalizes_positions_path(tmp_path):
    original = {**_flat(), "executed_positions_path": "/canonical/positions.json"}
    candidate_path = tmp_path / "positions.json"
    candidate = {**original, "executed_positions_path": str(candidate_path)}
    assert repair._isolated_prior_mode(candidate, original, candidate_positions_path=candidate_path) == original
    candidate["cumulative_realized_net_pnl_twd"] += 1
    with pytest.raises(RuntimeError, match="does not retain"):
        repair._isolated_prior_mode(candidate, original, candidate_positions_path=candidate_path)


def test_current_source_blocked_repair_requires_consumed_empty_session():
    mode = {**_flat(), "session_date": "2026-11-17",
            "signal_reason_counts": {"exact_session_eligibility_missing": 4,
                                     "zero_target_weight": 100}}
    repair._require_current_source_blocked_target(mode, date(2026, 11, 17))
    with pytest.raises(RuntimeError, match="strictly later session"):
        repair._require_missing_session_target(mode, date(2026, 11, 17))
    for change in (
        {"session_date": "2026-11-16"}, {"entry_completed_at": None},
        {"positions": {"old": {"signed_shares": 0}}},
        {"pending_entry_orders": {"old": {"status": "cancelled"}}},
        {"pending_reduction_orders": {"old": {"status": "working"}}},
        {"entry_requested_shares": 1000}, {"entry_filled_shares": 1000},
        {"entry_fill_count": 1}, {"open_position_count": 1},
        {"pending_entry_shares": 1000}, {"pending_reduction_shares": 1000},
        {"ledger_state_divergence": {"kind": "unknown"}},
        {"signal_reason_counts": {"exact_session_eligibility_missing": 0}},
        {"signal_reason_counts": {"exact_session_eligibility_missing": 1,
                                  "quote_not_after_signal": 1}},
    ):
        with pytest.raises(RuntimeError):
            repair._require_current_source_blocked_target({**mode, **change}, date(2026, 11, 17))


def test_published_repair_distinguishes_consumed_source_from_new_repair_identity():
    source = {"repair_signal_id": "original:published-minute-repair:nonce"}
    summary = {"signal_id": "original"}
    repair._require_unconsumed_repair_identity(
        source, summary, {"processed_signal_ids": ["original"]}, published=True)
    with pytest.raises(RuntimeError, match="already consumed"):
        repair._require_unconsumed_repair_identity(
            source, summary, {"processed_signal_ids": [source["repair_signal_id"]]},
            published=True)
    with pytest.raises(RuntimeError, match="differs"):
        repair._require_unconsumed_repair_identity(
            {"repair_signal_id": "another:published-minute-repair:nonce"}, summary,
            {"processed_signal_ids": ["original"]}, published=True)
    with pytest.raises(RuntimeError, match="already consumed"):
        repair._require_unconsumed_repair_identity(
            {"repair_signal_id": "original:minute-repair:nonce"}, summary,
            {"processed_signal_ids": ["original"]}, published=False)


def test_published_repair_accepts_only_completed_explicit_session_date():
    now = datetime(2026, 11, 17, 12, 0, tzinfo=repair.TAIPEI)
    assert repair._requested_completed_day(SimpleNamespace(session_date="2026-11-16"), now=now) == date(2026, 11, 16)
    for requested in (None, "2026-11-18"):
        with pytest.raises(RuntimeError, match="completed session"):
            repair._requested_completed_day(SimpleNamespace(session_date=requested), now=now)
    assert repair._requested_completed_day(SimpleNamespace(session_date=None),
        now=datetime(2026, 11, 17, 13, 31, tzinfo=repair.TAIPEI)) == date(2026, 11, 17)


def test_published_repair_rejects_unknown_open_before_any_minute_replay(monkeypatch, tmp_path):
    import polars as pl

    summary = tmp_path / "summary.json"
    weights = tmp_path / "target_weights.parquet"
    summary.write_text(json.dumps({"signal_id": "published", "config_fingerprint": "config",
        "checkpoint_fingerprint": "checkpoint"}))
    pl.DataFrame({"symbol": ["priced", "no_trade", "unknown"],
        "open_price": [100, None, None], "target_weight": [0.1, 0.2, 0.3]}).write_parquet(weights)
    version = {"summary_path": str(summary), "weights_path": str(weights),
        "summary_sha256": repair._sha256(summary), "weights_sha256": repair._sha256(weights),
        "effective_entry_at": "2026-11-18T09:01:00+08:00",
        "publication_upper_bound": "2026-11-18T09:00:00+08:00"}
    original = {**version, "config_fingerprint": "config", "checkpoint_fingerprint": "checkpoint"}
    session = {"session_date": "2026-11-18", "summary_path": str(summary), "original": original}
    manifest = {"published_revisions": True, "minute_roots": [], "sessions": [session],
        "anchor": {}, "published_revision_plan": {"versions": [version]}}
    monkeypatch.setattr(repair, "_require_unconsumed_repair_identity", lambda *_, **__: None)
    monkeypatch.setattr(repair, "_pin_official_daily_sources", lambda paths: ({}, []))
    monkeypatch.setattr(repair, "_official_open_map",
        lambda *_, **__: ({"priced": 100.}, {"official": 1}, {"no_trade"}))
    monkeypatch.setattr(repair, "_load_price_limits", lambda *_: pytest.fail("unknown prices reached replay"))
    with pytest.raises(RuntimeError, match=r"official open unresolved for 1.*unknown"):
        repair._prepared_sessions(manifest, SimpleNamespace(market="test"), None, fetch_current=True)
    assert session["official_open_unavailable_symbols"] == ["no_trade", "unknown"]
    assert session["official_no_trade_symbols"] == ["no_trade"]
    assert session["unverified_official_open_symbols"] == ["unknown"]


def test_historical_apply_cutoff_comes_from_pinned_completed_session_not_live_capture():
    session = {"day": date(2026, 11, 16), "end_at": time(13, 30)}
    expected = datetime(2026, 11, 16, 13, 30, tzinfo=repair.TAIPEI)
    assert repair._apply_cutoff({"append_missing_session": True}, [session]) == expected
    with pytest.raises(RuntimeError, match="differs"):
        repair._apply_cutoff({"append_missing_session": True,
            "current_capture": {"completed_through": "2026-11-16T13:29:00+08:00"}}, [session])
    with pytest.raises(RuntimeError, match="complete 13:30"):
        repair._apply_cutoff({"append_missing_session": True},
                             [{**session, "end_at": time(13, 29)}])
    with pytest.raises(RuntimeError, match="lacks a pinned capture"):
        repair._apply_cutoff({"repair_current_session": True}, [session])
    assert repair._apply_cutoff({"repair_current_session": True,
        "current_capture": {"completed_through": expected.isoformat()}}, [session]) == expected


def test_consumed_session_repair_obeys_the_scheduler_frontier_after_midnight(monkeypatch):
    from stockagent.live import shioaji_schedule

    friday, monday = date(2026, 11, 20), date(2026, 11, 23)
    monkeypatch.setattr(shioaji_schedule, "historical_query_is_protected", lambda value:
                        value.date() == monday and value.hour < 14)
    monkeypatch.setattr(shioaji_schedule, "latest_completed_tw_stock_session", lambda value, **kw:
                        monday if value.date() == monday else friday)
    args = SimpleNamespace(session_date=str(friday), repair_current_session=True)
    now = datetime(2026, 11, 21, 0, 15, tzinfo=repair.TAIPEI)
    with pytest.raises(RuntimeError, match="manual current-session"):
        repair._requested_completed_day(args, now=now)
    args.scheduled_completed_session_recovery = True
    assert repair._requested_completed_day(args, now=now) == friday
    for hour in (9, 16):  # protected live window, then wrong completed-session date
        with pytest.raises(RuntimeError, match="latest completed session outside live priority"):
            repair._requested_completed_day(args, now=datetime(2026, 11, 23, hour, tzinfo=repair.TAIPEI))


@pytest.mark.parametrize("unknown_calendar,high,accepted", [(False, "40.05", True), (False, "45.00", False), (True, "40.05", False)])
def test_tpex_next_session_bounds_require_receipts_and_exact_calendar(tmp_path, monkeypatch, unknown_calendar, high, accepted):
    import polars as pl
    from stockagent.data import tw_minute_unit_evidence
    from stockagent.live import market_status

    day, previous = date(2026, 11, 23), date(2026, 11, 20)
    monkeypatch.setattr(market_status, "tw_stock_day_decision", lambda d, **_: SimpleNamespace(
        status=("actual_open" if d in {day, previous} else "unknown" if unknown_calendar else "closed")))
    monkeypatch.setattr(tw_minute_unit_evidence, "pin_official_market_inputs", lambda root, dates: [
        {"day": str(d), "venue": "tpex", "path": str(root / f"{d}.json"), "sha256": "proof"}
        for d in (previous, day) if str(d) in dates])
    monkeypatch.setattr(tw_minute_unit_evidence, "read_official_dated_report", lambda r: pl.DataFrame(
        {"代號": ["4305"], "次日漲停價": ["44.65"], "次日跌停價": ["36.55"]}
        if r["day"] == str(previous) else {"代號": ["4305"], "最高": [high], "最低": ["39.90"]}))
    limits, proof, pins = repair._official_tpex_next_session_limits(tmp_path, day, {"4305", "00681R"})
    if accepted:
        assert limits["4305"] == {"symbol": "4305", "upper_limit_price": 44.65,
                                 "lower_limit_price": 36.55, "reference_price": None}
        assert proof["symbols"] == ["4305"] and proof["report_session"] == str(previous) and len(pins) == 2
    else:
        assert not limits and not proof and not pins


@pytest.mark.parametrize("defect", [None, "regular_open", "different_amount", "no_observation", "wrong_date", "bad_footer"])
def test_official_nontrade_requires_exact_oddlot_volume_prints_and_amount(tmp_path, defect):
    from downloader.download_tw_public_data import TWSE_ODDLOT_REPORTS, HistoricalResponseError, _select_specs

    day = date(2026, 11, 20)
    symbol = "00681R"
    fields = ["證券代號", "證券名稱", "成交股數", "成交筆數", "成交金額"]
    twse_root = tmp_path / "twse_daily_ohlcv"
    twse_root.mkdir()
    (twse_root / f"{day}.json").write_text(json.dumps({"date": "20261120", "stat": "OK", "tables": [{
        "fields": [*fields, "開盤價", "最高價", "最低價", "收盤價"],
        "data": [[symbol, "Example", "1,390", "3", "30,745", "22" if defect == "regular_open" else "--",
                  "--", "--", "--"]],
    }]}))
    assert not {spec.name for spec in _select_specs(["all"])} & TWSE_ODDLOT_REPORTS.keys()
    for name, (_, title, _) in TWSE_ODDLOT_REPORTS.items():
        report_root = tmp_path / name
        report_root.mkdir()
        assert _select_specs([name])[0].name == name
        if defect == "no_observation" and name.endswith("after_hours_oddlot"):
            continue
        shares, prints, amount = ("1,390", "3", "30,744" if defect == "different_amount" else "30,745") \
            if name.endswith("intraday_oddlot") else ("0", "0", "0")
        (report_root / f"{day}.json").write_text(json.dumps({"stat": "OK", "title": f"115年11月20日 {title}",
            "date": "20261119" if defect == "wrong_date" else "20261120", "total": 2, "fields": fields,
            "data": [[symbol, "Example", shares, prints, amount],
                     ["　", "合計", shares, prints, "10" if defect == "bad_footer" else amount]]}))
    if defect in {"wrong_date", "bad_footer"}:
        with pytest.raises(HistoricalResponseError):
            repair._official_twse_oddlot_only_symbols(tmp_path, day, {symbol})
    else:
        admitted, pins = repair._official_twse_oddlot_only_symbols(tmp_path, day, {symbol})
        assert admitted == ({symbol} if defect is None else set())
        assert len(pins) == (3 if defect is None else 0)


def test_scoped_fill_guard_reads_exact_day_and_market(tmp_path):
    state = tmp_path / "live"
    state.mkdir()
    fills = state / "fills.jsonl"
    fills.write_text(json.dumps({"session_date": "2026-11-16", "market": "other", "quantity": 1000}) + "\n")
    assert not repair._has_live_fill(state, "target", "2026-11-16")
    assert not repair._has_live_fill(state, "target", "2026-11-17")
    with fills.open("a") as stream:
        stream.write(json.dumps({"session_date": "2026-11-16", "market": "target", "quantity": 1000}) + "\n")
    assert repair._has_live_fill(state, "target", "2026-11-16")
    assert not repair._has_live_fill(state, "target", "2026-11-17")


def test_scoped_fill_guard_rejects_missing_managed_projection(tmp_path):
    state = tmp_path / "live"
    (state / "journal_heads").mkdir(parents=True)
    (state / "journal_heads" / "fills.jsonl.enrolled").write_text("retained")
    with pytest.raises(RuntimeError, match="projection is missing"):
        repair._has_live_fill(state, "target", "2026-11-17")


@pytest.mark.parametrize("change", [
    {"session_date": "2026-10-08"}, {"session_date": "2026-10-09"},
    {"positions": {"open": {"signed_shares": -1000}}},
    {"ledger_state_divergence": {"bad": True}},
    {"pending_entry_orders": {"pending": {}}},
    {"pending_reduction_orders": {"pending": {}}},
])
def test_missing_session_append_cannot_replace_current_or_bypass_inventory(change):
    with pytest.raises(RuntimeError):
        repair._require_missing_session_target({**_flat(), **change}, date(2026, 10, 8))


def _settled_terminal_orders():
    signal_id = "prior-signal"
    identity = {"market": "m", "symbol": "2330", "session_date": "2026-10-07",
                "signal_id": signal_id, "signal_at": "2026-10-07T13:19:00+08:00", "requested_shares": 0}
    mode = {**_flat(), "market": "m", "engine_status": "waiting_signal", "signal_id": signal_id,
            "signal_at": "2026-10-07T13:19:00+08:00", "processed_signal_ids": [signal_id],
            "execution_evidence_complete": True, "closing_auction_settled_at": "2026-10-07T13:30:01+08:00",
            "pending_entry_shares": 0, "pending_entry_source_count": 0, "pending_reduction_shares": 0,
            "closing_auction_pending_count": 0, "unresolved_exit_count": 0,
            "pending_entry_orders": {
                "2330": {"status": "cancelled_exit_priority", "remaining_shares": 0,
                         "sizing_pending": True, "position": identity},
                "2317": {"status": "inventory_target_retained", "remaining_shares": 0,
                         "sizing_pending": False, "position": {**identity, "symbol": "2317"}},
            },
            "pending_reduction_orders": {
                "0050": {"status": "cancelled_exit_priority", "remaining_shares": 1000,
                         "requested_shares": 1000, "signal_at": "2026-10-07T13:19:00+08:00"},
            }}
    event = {"event": "signal_revision_exit_priority", "market": "m", "signal_id": signal_id,
             "recorded_at": "2026-10-07T13:20:00+08:00", "cancelled": [
                 {"kind": "entry", "symbol": "2330", "shares": 0},
                 {"kind": "reduction", "shares": 1000}]}
    return mode, event


@pytest.mark.parametrize("contract", ["user_authorized_official_close_paper_settlement_v1",
                                      "retained_prior_session_research_paper_close_v1"])
@pytest.mark.parametrize("damage", [None, "no_event", "wrong_operation", "production",
    "remaining", "wrong_count", "wrong_clock", "no_cancellation", "nonflat", "unknown_order"])
def test_manual_close_proves_terminal_orders_without_faking_auction(tmp_path, damage, contract):
    mode, cancellation = _settled_terminal_orders()
    stamp = "2026-10-08T02:40:56.388850+08:00"
    op = {"operation_id": "2026-10-07:verified", "recorded_at": stamp,
          "contract": contract,
          "session_date": "2026-10-07", "settled_count": 2, "broker_fill": False}
    mode["closing_auction_settled_at"] = None
    mode["manual_close_settlement"] = {**op, "remaining_count": 0, "operations": [op]}
    event = {**op, "event": "manual_paper_close_settlement_completed", "remaining_count": 0,
             "recorded_at": "2026-10-08T02:40:56+08:00", "settled_count": 880,
             "production_order_possible": False, "simulation_only": True}
    if damage == "wrong_operation": event["operation_id"] = "other"
    if damage == "production": event["production_order_possible"] = True
    if damage == "remaining": event["remaining_count"] = 1
    if damage == "wrong_count": event["settled_count"] = 1
    if damage == "wrong_clock": event["recorded_at"] = "2026-10-08T02:41:56+08:00"
    if damage == "nonflat": mode["positions"] = {"p": {"signed_shares": 1000}}
    if damage == "unknown_order": mode["pending_entry_orders"]["2330"]["status"] = "unknown"
    rows = ([] if damage == "no_cancellation" else [cancellation]) + ([] if damage == "no_event" else [event])
    events = tmp_path / "events.jsonl"
    events.write_text("".join(json.dumps(r) + "\n" for r in rows))
    before = deepcopy(mode)
    now = datetime(2026, 10, 8, 10, tzinfo=repair.TAIPEI)
    assert repair._previous_terminal_orders_proven(mode, now.date(), events,
        completed_same_day_at=now) is (damage is None)
    assert mode == before
    assert mode["closing_auction_settled_at"] is None


@pytest.mark.parametrize("status", ["waiting_signal", "waiting_09_00_signal",
                                    "session_flat_after_exit", "session_complete", "waiting_trading_day"])
def test_missing_session_accepts_only_evidenced_prior_terminal_orders_without_erasing_them(tmp_path, status):
    mode, event = _settled_terminal_orders()
    mode["engine_status"] = status
    before = deepcopy(mode)
    events = tmp_path / "events.jsonl"
    events.write_text(json.dumps(event) + "\n")
    repair._require_missing_session_target(mode, date(2026, 10, 8), events_path=events)
    assert mode == before


def test_prior_terminal_orders_remain_proven_when_model_path_becomes_unavailable(tmp_path):
    mode, event = _settled_terminal_orders()
    mode["engine_status"] = "blocked_mode_configuration"
    before = deepcopy(mode)
    events = tmp_path / "events.jsonl"
    events.write_text(json.dumps(event) + "\n")
    repair._require_missing_session_target(mode, date(2026, 10, 8), events_path=events)
    assert mode == before
    assert not repair._previous_terminal_orders_proven(
        mode, date(2026, 10, 7), events,
        completed_same_day_at=datetime(2026, 10, 7, 13, 40, tzinfo=repair.TAIPEI))


@pytest.mark.parametrize("wrong", [None, "price", "clock", "signal"])
def test_prior_price_guard_cancellation_reuses_exact_native_proof(tmp_path, wrong):
    from stockagent.live.tw_day_trade_simulation import ENTRY_PRICE_GUARD_CONTRACT

    mode, event = _settled_terminal_orders()
    order = mode["pending_entry_orders"]["2330"]
    order.update(status="cancelled_entry_price_guard", sizing_pending=False, remaining_shares=1000,
                 entry_price_guard_contract=ENTRY_PRICE_GUARD_CONTRACT, rejected_entry_price=110,
                 last_wait_reason="entry_price_at_or_beyond_take_profit",
                 last_quote_at="2026-10-07T13:19:15+08:00", cancelled_at="2026-10-07T13:19:16+08:00")
    order["position"].update(side="long", take_profit_price=109, stop_trigger_price=95)
    if wrong == "price":
        order["rejected_entry_price"] = 100
    if wrong == "clock":
        order["last_quote_at"] = "2026-10-07T13:19:20+08:00"
    if wrong == "signal":
        order["position"]["signal_id"] = "unconsumed"
    events = tmp_path / "events.jsonl"
    events.write_text(json.dumps(event) + "\n")
    before = deepcopy(mode)
    now = datetime(2026, 10, 8, 13, 40, tzinfo=repair.TAIPEI)
    if wrong:
        with pytest.raises(RuntimeError, match="active or unknown pending orders"):
            repair._require_missing_session_target(mode, now.date(), events_path=events, observed=now)
    else:
        assert repair._require_missing_session_target(mode, now.date(), events_path=events, observed=now) is None
    assert mode == before


def test_missing_session_accepts_cancellation_for_consumed_intraday_signal_after_close_update(tmp_path):
    mode, event = _settled_terminal_orders()
    # An after-close publication can become the latest mode signal without
    # changing which intraday signal actually owned the cancelled orders.
    mode["signal_id"] = "after-close-signal"
    mode["processed_signal_ids"].append("after-close-signal")
    mode["pending_reduction_orders"] = {}
    before = deepcopy(mode)
    events = tmp_path / "events.jsonl"
    events.write_text(json.dumps(event) + "\n")
    repair._require_missing_session_target(mode, date(2026, 10, 8), events_path=events)
    assert mode == before


@pytest.mark.parametrize("damage", ["unconsumed_old_signal", "wrong_cancel_signal", "wrong_quantity", "early_cancel",
                                    "future_old_signal", "missing_old_signal_clock"])
def test_missing_session_does_not_accept_unproved_old_signal_cancellation(tmp_path, damage):
    mode, event = _settled_terminal_orders()
    mode["signal_id"] = "after-close-signal"
    mode["processed_signal_ids"].append("after-close-signal")
    mode["pending_reduction_orders"] = {}
    if damage == "unconsumed_old_signal":
        mode["processed_signal_ids"].remove("prior-signal")
    elif damage == "wrong_cancel_signal":
        event["signal_id"] = "after-close-signal"
    elif damage == "wrong_quantity":
        event["cancelled"][0]["shares"] = 1000
    elif damage == "early_cancel":
        event["recorded_at"] = "2026-10-07T13:19:59+08:00"
    elif damage == "future_old_signal":
        mode["pending_entry_orders"]["2330"]["position"]["signal_at"] = "2026-10-07T17:00:00+08:00"
    else:
        mode["pending_entry_orders"]["2330"]["position"].pop("signal_at")
    events = tmp_path / "events.jsonl"
    events.write_text(json.dumps(event) + "\n")
    with pytest.raises(RuntimeError):
        repair._require_missing_session_target(mode, date(2026, 10, 8), events_path=events)


@pytest.mark.parametrize("status", ["waiting_signal", "session_complete"])
@pytest.mark.parametrize("change", ["missing_event", "wrong_event_signal", "wrong_event_quantity",
    "early_event", "working", "unknown_order", "unsettled", "early_settlement", "unknown_evidence",
    "pending_entry", "pending_reduction", "unresolved_exit", "unknown_position", "open_position",
    "wrong_market", "wrong_symbol", "wrong_signal", "wrong_session", "unknown_sizing",
    "unsized_nonzero", "negative_reduction", "bad_reduction_clock", "unconsumed_signal",
    "retained_nonzero", "interrupted_commit", "malformed_orders"])
def test_missing_session_rejects_unproven_terminal_orders(tmp_path, change, status):
    mode, event = _settled_terminal_orders()
    mode["engine_status"] = status
    entry = mode["pending_entry_orders"]["2330"]
    reduction = mode["pending_reduction_orders"]["0050"]
    if change == "wrong_event_signal": event["signal_id"] = "other"
    elif change == "wrong_event_quantity": event["cancelled"][1]["shares"] = 2000
    elif change == "early_event": event["recorded_at"] = "2026-10-07T13:19:59+08:00"
    elif change == "working": entry["status"] = "working"
    elif change == "unknown_order": entry["status"] = "unexpected"
    elif change == "unsettled": mode.pop("closing_auction_settled_at")
    elif change == "early_settlement": mode["closing_auction_settled_at"] = "2026-10-07T13:29:59+08:00"
    elif change == "unknown_evidence": mode["execution_evidence_complete"] = False
    elif change == "pending_entry": mode["pending_entry_shares"] = 1000
    elif change == "pending_reduction": mode["pending_reduction_shares"] = 1000
    elif change == "unresolved_exit": mode["unresolved_exit_count"] = 1
    elif change == "unknown_position": mode["positions"] = {"p": {}}
    elif change == "open_position": mode["positions"] = {"p": {"signed_shares": 1000}}
    elif change == "wrong_market": entry["position"]["market"] = "other"
    elif change == "wrong_symbol": entry["position"]["symbol"] = "0050"
    elif change == "wrong_signal": entry["position"]["signal_id"] = "other"
    elif change == "wrong_session": entry["position"]["session_date"] = "2026-10-06"
    elif change == "unknown_sizing": entry["sizing_pending"] = None
    elif change == "unsized_nonzero": entry["remaining_shares"] = 1000
    elif change == "negative_reduction": reduction["remaining_shares"] = -1
    elif change == "bad_reduction_clock": reduction["signal_at"] = "2026-10-06T13:19:00+08:00"
    elif change == "unconsumed_signal": mode["processed_signal_ids"] = []
    elif change == "retained_nonzero": mode["pending_entry_orders"]["2317"]["remaining_shares"] = 1000
    elif change == "interrupted_commit": mode["entry_retry_pending_commit"] = "pending"
    elif change == "malformed_orders": mode["pending_entry_orders"] = []
    events = tmp_path / "events.jsonl"
    events.write_text(json.dumps(event) + "\n")
    with pytest.raises(RuntimeError):
        repair._require_missing_session_target(mode, date(2026, 10, 8),
                                               events_path=None if change == "missing_event" else events)


def test_outcome_keeps_economics_but_not_new_audit_identity():
    first = _flat()
    first["positions"] = {"p": {"symbol": "2330", "side": "short", "signed_shares": -1000,
                               "entry_price": 100, "entry_fee_twd": 300, "entry_order_id": "first"}}
    second = deepcopy(first)
    second["positions"]["p"]["entry_order_id"] = "second"
    assert repair._outcome(first) == repair._outcome(second)
    second["positions"]["p"]["entry_fee_twd"] += 1
    assert repair._outcome(first) != repair._outcome(second)


def test_replay_rejects_known_1333_close_only_for_open_position():
    day = date(2026, 11, 4)
    key = "2026-11-04T13:33+08:00"
    bars = {"6516": {key: {"close": 50.4, "volume_shares": 1000}}}
    mode = {"positions": {"p": {"symbol": "6516", "signed_shares": 1000}}}
    with pytest.raises(RuntimeError, match="13:33 delayed closing trade"):
        repair._require_no_known_delayed_closing_trade(mode, bars, day)
    mode["positions"]["p"]["signed_shares"] = 0
    repair._require_no_known_delayed_closing_trade(mode, bars, day)
    mode["positions"]["p"]["signed_shares"] = 1000
    repair._require_no_known_delayed_closing_trade(mode, {}, day)


def test_delayed_auction_quote_is_split_only_with_exact_source_and_close(tmp_path):
    import hashlib
    import polars as pl

    day = date(2026, 11, 4)
    path = tmp_path / "bars.parquet"
    pl.DataFrame({"symbol": ["6516"], "ts": [datetime(2026, 11, 4, 13, 33)],
                  "Close": [50.4], "volume_shares": [1000.]}).write_parquet(path)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    sources = [{"path": str(path), "sha256": digest, "symbols": ["6516"]}]
    mode = {"positions": {"p": {"symbol": "6516", "signed_shares": -1000}}}
    bars = {"6516": {"2026-11-04T13:33+08:00": {"close": 50.4, "volume_shares": 1000.}}}
    quotes = {"6516": {"session_close_evidence": {"price": 50.4}}}
    delayed = repair._separate_delayed_auction_quotes(mode, bars, sources, day, quotes)
    assert not quotes
    assert delayed["6516"]["delayed_paper_auction"]["source_minute_at"] == "2026-11-04T13:33:00+08:00"
    for bad_quotes in ({}, {"6516": {"session_close_evidence": {"price": 50.3}}}):
        with pytest.raises(RuntimeError, match="official closing price"):
            repair._separate_delayed_auction_quotes(mode, bars, sources, day, bad_quotes)
    with pytest.raises(RuntimeError, match="source ownership"):
        repair._separate_delayed_auction_quotes(mode, bars, [], day, {"6516": {}})
    conflicting = {"6516": {**bars["6516"], "2026-11-04T13:30+08:00": {"close": 50.4}}}
    with pytest.raises(RuntimeError, match="ambiguous 13:30"):
        repair._separate_delayed_auction_quotes(mode, conflicting, sources, day, {"6516": {}})


def test_selected_finmind_limits_must_match_session_and_actual_directory(tmp_path, monkeypatch):
    from scripts import prepare_finmind_tw_day_trade_price_limits as limits

    marker = tmp_path / limits.MANIFEST
    marker.write_text("private source")
    output = tmp_path / "2026-11-04.parquet"
    output.write_bytes(b"source-bound")
    proof = {"session_date": "2026-11-04", "contract": limits.CONTRACT,
             "output": {"path": str(output), "sha256": "a" * 64},
             "source_pins": [{"path": "/source", "sha256": "b" * 64}], "summary": {}}
    monkeypatch.setattr(limits, "verify", lambda _root: proof)
    lineage, pins = repair._verified_finmind_price_limits(str(tmp_path), date(2026, 11, 4), tmp_path)
    assert lineage["contract"] == limits.CONTRACT
    assert len(pins) == 3
    with pytest.raises(RuntimeError, match="directory"):
        repair._verified_finmind_price_limits(str(tmp_path), date(2026, 11, 4), tmp_path.parent)
    with pytest.raises(RuntimeError, match="another session"):
        repair._verified_finmind_price_limits(str(tmp_path), date(2026, 11, 5), tmp_path)


def _published_fixture(tmp_path):
    import hashlib
    import polars as pl
    from stockagent.live.opening_signal_revision import revision_fields
    config, checkpoint = tmp_path / "config.yaml", tmp_path / "checkpoint.pt"
    config.write_text("config")
    checkpoint.write_bytes(b"checkpoint")
    spec = SimpleNamespace(market="m", signal_market=None, config_path=str(config),
                           checkpoint_path=str(checkpoint), live_output_dir=tmp_path / "signals")
    previous = None
    paths = []
    for index, (clock, restart) in enumerate((("09:00:10", True), ("09:00:20", False),
                                             ("09:02:10", True), ("13:19:10", False))):
        if restart:
            previous = None
        signal_id = f"signal-{index}"
        stamp = f"2026-10-29T{clock}+08:00"
        summary = dict(signal_id=signal_id, market="m", execution_mode="tw_day_trade",
            asof_date="2026-10-29", signal_started_at=stamp, generated_at=stamp,
            artifact_published_at=stamp, execution_pointer_written_at=stamp,
            config_fingerprint=repair.short_file_fingerprint(config),
            checkpoint_fingerprint=repair.short_file_fingerprint(checkpoint))
        summary.update(revision_fields(policy=repair.SIGNAL_UPDATE_PROGRESSIVE, signal_id=signal_id,
            input_fingerprint=hashlib.sha256(signal_id.encode()).hexdigest(), previous=previous))
        path = spec.live_output_dir / f"2026-10-29_{index}" / signal_id / "summary.json"
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps(summary))
        pl.DataFrame({"symbol": ["2330"], "target_weight": [.2]}).write_parquet(path.with_name("target_weights.parquet"))
        previous = summary
        paths.append(path)
    return spec, paths


def test_published_revision_plan_keeps_restarts_and_superseded_decisions(tmp_path):
    spec, paths = _published_fixture(tmp_path)
    plan = repair._published_revision_inventory(spec, date(2026, 10, 29))
    assert plan["publication_count"] == 4 and plan["source_lineage_count"] == 2
    assert plan["selected_revision_count"] == 3
    assert [row["signal_id"] for row in plan["versions"]] == [f"signal-{i}" for i in range(4)]
    assert plan["versions"][0]["effective_entry_at"].endswith("09:01:00+08:00")
    assert plan["versions"][1]["effective_entry_at"].endswith("09:02:00+08:00")
    assert plan["versions"][2]["effective_entry_at"].endswith("09:04:00+08:00")
    assert plan["versions"][3]["effective_entry_at"] is None
    assert [repair._sha256(path) for path in paths] == [row["summary_sha256"] for row in plan["versions"]]


def test_late_first_plan_discloses_0901_counterfactual_and_keeps_later_clocks(tmp_path):
    spec, paths = _published_fixture(tmp_path)
    clocks = ("10:02:00", "10:02:20", "10:03:10", "13:19:10")
    for path, clock in zip(paths, clocks, strict=True):
        summary = json.loads(path.read_text())
        stamp = f"2026-10-29T{clock}+08:00"
        for key in ("signal_started_at", "generated_at", "artifact_published_at", "execution_pointer_written_at"):
            summary[key] = stamp
        path.write_text(json.dumps(summary))
    plan = repair._published_revision_inventory(spec, date(2026, 10, 29))
    versions = plan["versions"]
    assert plan["first_entry_assumption"] == "explicit_counterfactual_09_01_not_intraminute_fill_evidence"
    assert versions[0]["publication_upper_bound"].endswith("10:02:00+08:00")
    assert versions[0]["effective_entry_at"].endswith("09:01:00+08:00")
    assert versions[1]["effective_entry_at"].endswith("10:04:00+08:00")
    assert versions[2]["effective_entry_at"].endswith("10:05:00+08:00")
    assert versions[3]["effective_entry_at"] is None


def test_published_replay_proof_versions_only_the_late_first_assumption():
    first = {"signal_id": "original", "publication_upper_bound": "2026-10-29T10:02:00+08:00",
             "opening_signal_revision": {"index": 0, "root_signal_id": "original"}}
    later = {"signal_id": "later", "publication_upper_bound": "2026-10-29T10:03:00+08:00",
             "opening_signal_revision": {"index": 1, "root_signal_id": "original"}}
    plan = {"plan_sha256": "a" * 64, "versions": [first, later]}
    opening = datetime(2026, 10, 29, 9, 1, tzinfo=repair.TAIPEI)
    proof = repair._published_replay_proof(plan, later, opening_entry_at=opening)
    assert proof["contract"] == repair.PUBLISHED_REVISION_LATE_OPEN_REPLAY_CONTRACT
    assert proof["publication_upper_bound"] == later["publication_upper_bound"]
    assert proof["first_publication_upper_bound"] == first["publication_upper_bound"]
    assert proof["first_source_signal_id"] == "original" and proof["first_entry_is_counterfactual"] is True
    early = {**first, "publication_upper_bound": "2026-10-29T09:00:59+08:00"}
    legacy = repair._published_replay_proof({**plan, "versions": [early, later]}, later,
                                            opening_entry_at=opening)
    assert legacy["contract"] == repair.PUBLISHED_REVISION_MINUTE_REPLAY_CONTRACT
    assert "first_entry_is_counterfactual" not in legacy
    with pytest.raises(ValueError, match="timezone-aware"):
        repair._published_replay_proof({**plan, "versions": [{**first, "publication_upper_bound":
                                        "2026-10-29T10:02:00"}]}, later, opening_entry_at=opening)


def test_published_revision_plan_rejects_missing_original_parent(tmp_path):
    spec, paths = _published_fixture(tmp_path)
    value = json.loads(paths[1].read_text())
    value["opening_signal_revision"]["parent_signal_id"] = "missing"
    paths[1].write_text(json.dumps(value))
    with pytest.raises(RuntimeError, match="non-contiguous"):
        repair._published_revision_inventory(spec, date(2026, 10, 29))


def test_published_revision_clock_anomaly_is_retained_not_backdated(tmp_path):
    spec, paths = _published_fixture(tmp_path)
    value = json.loads(paths[1].read_text())
    value["artifact_published_at"] = "2026-10-29T09:00:21+08:00"
    paths[1].write_text(json.dumps(value))
    version = repair._published_revision_inventory(spec, date(2026, 10, 29))["versions"][1]
    assert version["execution_pointer_written_at"].endswith("09:00:20+08:00")
    assert version["publication_upper_bound"].endswith("09:00:21+08:00")
    assert version["publication_clock_anomalies"] == ["artifact_after_pointer"]


def test_unconsumed_new_close_cache_does_not_invalidate_published_plan(tmp_path):
    spec, _ = _published_fixture(tmp_path)
    before = repair._published_revision_inventory(spec, date(2026, 10, 29))
    path = spec.live_output_dir / "2026-10-29_close" / "close" / "summary.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"execution_mode": "tw_day_trade", "generated_at": "2026-10-29T20:00:00+08:00"}))
    after = repair._published_revision_inventory(spec, date(2026, 10, 29))
    assert before["plan_sha256"] == after["plan_sha256"]
    assert len(after["excluded_close_caches"]) == 1


def test_compact_replay_summary_keeps_all_executor_consumed_fields():
    import ast
    import inspect
    import textwrap
    tree = ast.parse(textwrap.dedent(inspect.getsource(TwDayTradeSimulationEngine._register_signal_impl)))
    keys = {call.args[0].value for call in ast.walk(tree) if isinstance(call, ast.Call)
            and isinstance(call.func, ast.Attribute) and isinstance(call.func.value, ast.Name)
            and call.func.value.id == "summary" and call.func.attr == "get" and call.args
            and isinstance(call.args[0], ast.Constant) and isinstance(call.args[0].value, str)}
    assert keys <= repair.REPLAY_SUMMARY_FIELDS
    source = {key: key for key in keys} | {"large_unused_diagnostics": [1, 2, 3]}
    assert repair._compact_replay_summary(source) == {key: key for key in keys}


def _clock_failed_replay() -> dict:
    return {**_flat(), "entry_requested_shares": 4000, "entry_unfilled_shares": 4000,
            "simulation_replay": True, "counterfactual_open_replay": True,
            "entry_fill_contract": repair.REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
            "signal_reason_counts": {"quote_not_after_signal": 1, "below_one_board_lot": 2,
                                     "zero_target_weight": 2754}}


def test_original_signal_repair_accepts_only_the_explicit_never_filled_clock_failure():
    mode = _clock_failed_replay()
    repair._require_empty_target(mode, preserve_original_signal=True)
    with pytest.raises(RuntimeError):
        repair._require_empty_target(mode)


@pytest.mark.parametrize("change", [
    {"entry_filled_shares": 1000}, {"entry_unfilled_shares": 3000},
    {"simulation_replay": False}, {"counterfactual_open_replay": False},
    {"entry_fill_contract": "live"}, {"signal_reason_counts": {"price_limit_unavailable": 1}},
    {"positions": {"closed": {"signed_shares": 0}}},
    {"pending_entry_orders": {"order": {"remaining_shares": 4000}}},
])
def test_original_signal_repair_cannot_bypass_existing_fills_or_unrelated_source_failures(change):
    with pytest.raises(RuntimeError):
        repair._require_empty_target({**_clock_failed_replay(), **change}, preserve_original_signal=True)


def test_curves_require_all_270_right_labelled_minutes(tmp_path):
    observed = datetime(2026, 10, 6, 9, 1, tzinfo=repair.TAIPEI)
    item = {"day": observed.date(), "observed": observed, "end_at": time(13, 30)}
    rows = [{"market": "m", "minute": (observed+timedelta(minutes=i)).isoformat(timespec="minutes")}
            for i in range(270)]
    path = tmp_path / "marks.jsonl"
    path.write_text("\n".join(json.dumps(row) for row in [*rows, rows[0]])+"\n")
    assert repair._curve_proof(path, "m", [item])[0]["unique_minute_points"] == 270
    with pytest.raises(RuntimeError, match="duplicate completed replay minute"):
        repair._curve_proof(path, "m", [item], require_unique=True)
    path.write_text("\n".join(json.dumps(row) for row in rows[1:])+"\n")
    with pytest.raises(RuntimeError, match="269/270"):
        repair._curve_proof(path, "m", [item])


def test_changed_source_pin_is_rejected(tmp_path):
    path = tmp_path / "source"
    path.write_text("original")
    pins = [{"path": str(path), "sha256": repair._sha256(path)}]
    repair._assert_source_pins(pins)
    path.write_text("changed")
    with pytest.raises(RuntimeError, match="source changed"):
        repair._assert_source_pins(pins)


def test_interrupted_recovery_exchanges_only_after_candidate_validation_and_retains_failed_directory(tmp_path, monkeypatch):
    import hashlib

    live, operation = tmp_path / "live", tmp_path / "operation"
    live.mkdir(); operation.mkdir()
    before_mode = _flat()
    final_mode = {**_flat(), "session_date": "2026-10-08", "signal_id": "new", "total_equity_twd": 12_001_000}
    interrupted_mode = {**final_mode, "total_equity_twd": 11_999_000}
    other = {**_flat(), "signal_id": "other"}
    repair._atomic_json(live / "state.json", {"modes": {"m": interrupted_mode, "other": other}})
    repair._atomic_json(operation / "state_before_apply.json", {"modes": {"m": before_mode, "other": other}})
    repair._atomic_json(operation / "position_history_before_apply.json", {})
    names = ("signals.jsonl", "orders.jsonl", "fills.jsonl", "marks.jsonl", "events.jsonl")
    proofs = {}
    for name in names:
        source = live / name
        source.write_bytes(b"original\nfailed transaction\n")
        stat = source.stat()
        proofs[name] = dict(prefix_bytes=9, sha256=hashlib.sha256(b"original\n").hexdigest(),
                            device=stat.st_dev, inode=stat.st_ino)
    repair._atomic_json(operation / "journal_prefix_baseline.json", {"journals": proofs})
    manifest = dict(status="apply_interrupted_requires_audit", append_missing_session=True,
                    market="m", live_dir=str(live), source_pins=[], spec_sha256="same",
                    journal_prefix_bytes={name: 9 for name in names},
                    candidate_final_outcome=repair._outcome(final_mode))
    repair._atomic_json(operation / "ledger_repair_manifest.json", manifest)
    monkeypatch.setattr(repair, "control_lease", lambda **kw: nullcontext())
    monkeypatch.setattr(repair, "_spec", lambda *a: (SimpleNamespace(market="m"), None))
    monkeypatch.setattr(repair, "_spec_digest", lambda *a: "same")
    monkeypatch.setattr(repair, "_prepared_sessions", lambda *a, **kw: ([{
        "day": date(2026, 10, 8), "summary": {"signal_id": "new"}}], []))
    monkeypatch.setattr(repair, "_acquire_engine_lock", lambda *a: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(repair.subprocess, "run", lambda *a, **kw: SimpleNamespace(returncode=0))
    monkeypatch.setattr(repair, "_curve_proof", lambda *a: [])

    class Engine:
        def __init__(self, path, **kw):
            self.path, self.state = path, repair._object(path / "state.json")

    def execute(engine, *_a, **_kw):
        assert engine.state["modes"]["m"] == before_mode
        assert all((engine.path / name).read_bytes() == b"original\n" for name in names)
        engine.state["modes"]["m"] = final_mode
        repair._atomic_json(engine.path / "state.json", engine.state)
        return [{"signal_id": "new", "session_date": "2026-10-08"}]

    monkeypatch.setattr(repair, "_ScopedRepairEngine", Engine)
    monkeypatch.setattr(repair, "_execute", execute)
    result = repair.recover_interrupted(SimpleNamespace(operation_root=operation, live_dir=live,
                                                       market="m", markets_dir=tmp_path))
    rollback = Path(result["atomic_recovery"]["rollback_directory"])
    assert result["status"] == "applied" and rollback.is_dir()
    assert repair._object(live / "state.json")["modes"]["m"] == final_mode
    assert repair._object(rollback / "state.json")["modes"]["m"] == interrupted_mode
    assert all((rollback / name).read_bytes() == b"original\nfailed transaction\n" for name in names)
    assert repair._object(live / "state.json")["modes"]["other"] == other


def test_read_only_fill_guard_never_constructs_engine(tmp_path, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("read-only prepare constructed live engine")
    monkeypatch.setattr(repair.TwDayTradeSimulationEngine, "__init__", forbidden)
    path = tmp_path / "fills.jsonl"
    path.write_text(json.dumps({"market": "m", "session_date": "2026-10-06", "quantity": 1000})+"\n")
    assert repair._has_live_fill(tmp_path, "m", "2026-10-06")
    assert not repair._has_live_fill(tmp_path, "other", "2026-10-06")


def test_handoff_bridge_fills_only_before_the_first_resumed_live_minute(tmp_path):
    rows = [{"market": "m", "session_date": "2026-10-07", "minute": minute,
             "recorded_at": recorded} for minute,recorded in [
        ("2026-10-07T09:01+08:00", "2026-10-07T09:01:00+08:00"),
        ("2026-10-07T12:46+08:00", "2026-10-07T12:46:00+08:00"),
        ("2026-10-07T12:48+08:00", "2026-10-07T12:48:50+08:00")]]
    path = tmp_path / "marks.jsonl"
    path.write_text("\n".join(json.dumps(row) for row in rows)+"\n")
    manifest = {"market": "m", "current_capture": {"completed_through": "2026-10-07T12:46+08:00"},
                "applied_at": "2026-10-07T12:48:40+08:00", "journal_prefix_bytes": {"marks.jsonl": 0}}
    assert repair._handoff_gap_minutes(path, manifest) == [datetime(2026, 10, 7, 12, 47, tzinfo=repair.TAIPEI)]
    manifest["current_capture"]["completed_through"] = "2026-10-07T12:47+08:00"
    assert repair._handoff_gap_minutes(path, manifest) == []


def test_mark_bridge_inventory_guard_ignores_marks_but_not_fills():
    before = _flat()
    before["positions"] = {"p": {"symbol": "2330", "signed_shares": -1000, "entry_price": 100,
                                 "last_mark_price": 101, "realized_net_pnl_twd": 0}}
    after = deepcopy(before)
    after["positions"]["p"]["last_mark_price"] = 99
    assert repair._inventory_anchor(before) == repair._inventory_anchor(after)
    after["positions"]["p"]["signed_shares"] = 0
    assert repair._inventory_anchor(before) != repair._inventory_anchor(after)


@pytest.mark.parametrize("explicit_dates", [True, False])
def test_chart_keeps_replay_provenance_first_seen_after_inference_prefix(tmp_path, monkeypatch, explicit_dates):
    monkeypatch.setattr(dashboard, "_COLUMNAR_LEDGER_MIN_BYTES", 1)
    monkeypatch.delenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, raising=False)
    repair._atomic_json(tmp_path / "state.json", {"schema_version": repair.SIMULATION_SCHEMA_VERSION,
                        "enabled_markets": ["m"], "modes": {"m": {"market": "m", "initial_capital_twd": 10_000_000}}})
    base = {"session_date": "2026-10-06", "market": "m", "minute": "2026-10-06T09:01+08:00",
            "recorded_at": "2026-10-06T09:01:00+08:00", "initial_capital_twd": 10_000_000,
            "total_equity_twd": 9_999_900, "valuation_stale": False}
    latest = {**base, "historical_minute_replay": True, "minute_valuation_contract": "source-close-replay",
              "valuation_source": "pinned-minute-parquet", "valuation_executable": False,
              "fresh_trade_notional_coverage_ratio": 1.0}
    (tmp_path / "marks.jsonl").write_text("\n".join(json.dumps(row) for row in [*[base]*1001, latest])+"\n")
    kwargs = {"start_date": "2026-10-06", "end_date": "2026-10-06"} if explicit_dates else {}
    result = dashboard.build_dashboard_history_snapshot(state_dir=tmp_path, range_key="all", resolution="1m", **kwargs)
    assert result["historical_minute_replay_points"] == 1
    assert result["historical_minute_valuation_contracts"] == ["source-close-replay"]
    series = next(row for row in result["minute_series"] if row["series_id"] == "m")
    assert int(series["points"][0][3]) & 2 == 2


@pytest.mark.parametrize("session_projection", [False, True])
def test_chart_keeps_only_explicit_delayed_auction_event_after_regular_close(tmp_path, monkeypatch, session_projection):
    if session_projection:
        cache = tmp_path / "cache"
        cache.mkdir()
        monkeypatch.setenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, str(cache))
    else:
        monkeypatch.delenv(dashboard._LEDGER_SESSION_INDEX_CACHE_ENV, raising=False)
    repair._atomic_json(tmp_path / "state.json", {"schema_version": repair.SIMULATION_SCHEMA_VERSION,
        "enabled_markets": ["m"], "modes": {"m": {"market": "m", "initial_capital_twd": 10000000}}})
    start = datetime.fromisoformat("2026-10-06T09:01:00+08:00")
    marks = [{"session_date": "2026-10-06", "market": "m", "minute": (start + timedelta(minutes=i)).isoformat(),
              "initial_capital_twd": 10000000, "total_equity_twd": 10000000,
              "historical_minute_replay": True, "valuation_stale": False} for i in range(270)]
    marks.extend([
        {**marks[-1], "minute": "2026-10-06T13:31:00+08:00", "total_equity_twd": 10000001},
        {**marks[-1], "minute": "2026-10-06T13:33:00+08:00", "total_equity_twd": 10000002},
        {**marks[-1], "minute": "2026-10-06T13:33:00+08:00", "total_equity_twd": 10000003,
         "valuation_source": "source_pinned_delayed_auction_event_v1"},
    ])
    (tmp_path / "marks.jsonl").write_text("\n".join(json.dumps(row) for row in marks) + "\n")
    result = dashboard.build_dashboard_history_snapshot(state_dir=tmp_path, range_key="all", resolution="1m",
        start_date="2026-10-06", end_date="2026-10-06", use_memory_cache=False,
        use_persistent_cache=False, use_session_projection=session_projection)
    points = next(row for row in result["minute_series"] if row["series_id"] == "m")["points"]
    assert len(points) == 271
    assert points[-1][0] - points[0][0] == 272
    assert points[-1][0] == int(datetime.fromisoformat("2026-10-06T13:33:00+08:00").timestamp() // 60)
    assert result["historical_minute_replay_points"] == 270
    assert result["historical_delayed_auction_event_points"] == 1
    summary = next(row for row in result["range_summary"] if row["series_id"] == "m")
    assert summary["minute_coverage_ratio"] == 1.0
    assert summary["delayed_auction_event_points"] == 1


@pytest.mark.parametrize("weight", [0.025, 0.0001])
@pytest.mark.parametrize("strict_intraday", [False, True])
@pytest.mark.parametrize("postclose", [False, True])
@pytest.mark.parametrize("append_missing", [False, True])
def test_canonical_two_session_replay_keeps_capital_other_modes_and_curves(tmp_path, monkeypatch, weight, strict_intraday, postclose, append_missing):
    if append_missing and not postclose:
        pytest.skip("missing-session append is deliberately post-close only")
    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 10, 7, 14 if postclose else 11, 0, tzinfo=repair.TAIPEI)
    monkeypatch.setattr(repair, "datetime", FixedDateTime)
    monkeypatch.setattr(repair, "_close_quotes", lambda *a, **kw: ({}, {}))
    spec = ModeSpec(market="m", label="test", initial_capital_twd=10_000_000,
                    config_path="config.yaml", checkpoint_path="checkpoint.pt",
                    parquet_root=tmp_path / "stocks", live_output_dir=tmp_path / "signals",
                    fee_schedule=TaiwanFeeSchedule(commission_discount=0.2),
                    entry_fill_policy=repair.ENTRY_FILL_POLICY_0901_MINUTE_PRICE,
                    entry_price_offset_ticks=0, price_limit_offset_ticks=1,
                    strict_intraday=strict_intraday,
                    terminal_liquidation_unlimited_capacity=True)
    other = {"positions": {"untouched": {"signed_shares": 1000}}, "custom": "keep"}
    prior = {**_flat(), "terminal_curve_mark": ["2026-10-06", 12_000_000, 2_000_000, 0, 0, 0,
                                              "2026-10-06T13:30:00+08:00"]}
    if append_missing:
        prior["session_date"] = "2026-10-05"
    repair._atomic_json(tmp_path / "state.json", {"schema_version": repair.SIMULATION_SCHEMA_VERSION,
                                               "modes": {"m": prior, "other": other}})
    engine = TwDayTradeSimulationEngine(tmp_path, publication_clock=lambda: FixedDateTime.now())
    before_other = deepcopy(engine.state["modes"]["other"])
    sessions = []
    for day, end in [(date(2026, 10, 6), time(13, 30)), (date(2026, 10, 7), time(13, 30) if postclose else time(9, 2))]:
        observed = datetime.combine(day, time(9, 1), tzinfo=repair.TAIPEI)
        bars = {"2330": {}}
        for offset, close, high, volume in [(0, 102, 102, 2000), (1, 104, 104, 4000), (2, 110, 110, 10000)]:
            minute = observed + timedelta(minutes=offset)
            bars["2330"][minute.isoformat(timespec="minutes")] = {
                "open": close-1, "close": close, "high": high, "low": close-2,
                "volume_shares": volume, "vwap": close-1, "source": "pinned:test"}
        summary = {"signal_id": f"repair-{day}", "execution_mode": "tw_day_trade",
                   "signal_started_at": observed.replace(hour=9, minute=0, second=2).isoformat(),
                   "generated_at": "2026-10-07T11:00:00+08:00", "simulation_replay": True,
                   "historical_minute_valuation": True, "live_session_open_feature_applied": True,
                   "entry_fill_contract": repair.REPLAY_FILL_CONTRACT_0901_MINUTE_PRICE,
                   "opening_repair_of_signal_id": "original-6" if day.day == 6 else "original-7",
                   "opening_model_inputs_ready": True}
        rows = [{"symbol": "2330", "target_weight": weight, "open_price": 100,
                 "tradable": True, "can_buy": True, "can_sell": True}]
        quotes = {"2330": {"symbol": "2330", "open": 100, "execution_price_0901": 101,
                            "execution_price_0901_method": "minute_vwap", "last": 102,
                            "quote_at": observed.isoformat(), "minute_volume_lots": 2,
                            "upper_limit": 110, "lower_limit": 90, "entry_price_source": "pinned:test"}}
        sessions.append({"day": day, "observed": observed, "summary": summary, "rows": rows,
                         "quotes": quotes, "eligibility": {"2330": LiveEligibility(
                             symbol="2330", venue="twse", security_type="stock", eligible=True,
                             short_open=True, covered=True, source_date=str(day))},
                         "coverage": {}, "bars": bars, "end_at": end, "rule_data_dir": tmp_path})
    if append_missing:
        monkeypatch.setattr(engine, "rearm_flat_session", lambda *a, **kw: pytest.fail("a new session must not rearm history"))
        accepted = [repair._execute(engine, spec, [item], reason=repair.MISSING_SESSION_CONTRACT)[0]
                    for item in sessions]
    else:
        accepted = repair._execute(engine, spec, sessions, reason=repair.ORIGINAL_SIGNAL_CONTRACT if postclose else repair.CONTRACT)
    shares = 3000 if weight == 0.025 else 0
    assert accepted[0]["entry_requested_shares"] == shares
    assert accepted[0]["entry_filled_shares"] == shares
    assert accepted[0]["open_position_count"] == 0
    assert accepted[1]["entry_filled_shares"] == shares
    assert (accepted[1]["cumulative_realized_net_pnl_twd"] > 2_000_000) == (shares > 0)
    assert engine.state["modes"]["other"] == before_other
    mode = engine.state["modes"]["m"]
    assert mode["source_signal_at"] == "2026-10-07T09:00:02+08:00"
    assert mode["opening_repair"]["recorded_at"] == FixedDateTime.now().isoformat()
    assert set(_flat()["processed_signal_ids"]) <= set(mode["processed_signal_ids"])
    assert [p["unique_minute_points"] for p in repair._curve_proof(engine.marks_path, "m", sessions)] == [270, 270 if postclose else 2]
    assert engine.state["updated_at"] == FixedDateTime.now().isoformat()
    assert mode["entry_post_0901_minute_price_fill_count"] == (1 if shares else 0)
    restarted = TwDayTradeSimulationEngine(tmp_path)
    assert repair._outcome(restarted.state["modes"]["m"]) == repair._outcome(mode)
    assert not restarted.state["modes"]["m"].get("ledger_state_divergence")


def test_apply_failure_restarts_owner_and_preserves_audit_receipt(tmp_path, monkeypatch):
    monkeypatch.setattr(repair, "control_lease", lambda **kw: nullcontext())
    mode = _flat()
    state = {"modes": {"m": mode, "other": {"positions": {"p": {"signed_shares": 1000}}}}}
    repair._atomic_json(tmp_path / "state.json", state)
    for name in ("signals.jsonl", "orders.jsonl", "fills.jsonl", "marks.jsonl", "events.jsonl"):
        (tmp_path / name).write_text("original\n")
    manifest = {"status": "candidate_validated_not_applied", "market": "m", "live_dir": str(tmp_path),
                "anchor": repair._anchor(mode), "source_pins": [], "sessions": [],
                "current_capture": {"completed_through": (datetime.now(repair.TAIPEI)-timedelta(minutes=1)).isoformat()}}
    repair._atomic_json(tmp_path / "ledger_repair_manifest.json", manifest)
    monkeypatch.setattr(repair, "_spec", lambda *args: (SimpleNamespace(market="m"), None))
    monkeypatch.setattr(repair, "_prepared_sessions", lambda *args, **kw: ([
        {"day": datetime.now(repair.TAIPEI).date(), "end_at": time(13, 30)}], []))
    class FakeEngine:
        def __init__(self, *args, **kwargs):
            self.state = deepcopy(state)
        def _session_has_fill(self, *args):
            return False
    monkeypatch.setattr(repair, "_ScopedRepairEngine", FakeEngine)
    lock = SimpleNamespace(close=lambda: None)
    monkeypatch.setattr(repair, "_acquire_engine_lock", lambda *args: lock)
    def fail(*args, **kwargs):
        raise RuntimeError("injected replay failure")
    monkeypatch.setattr(repair, "_execute", fail)
    calls = []
    def service(command, **kwargs):
        calls.append(command)
        return SimpleNamespace(returncode=0)
    monkeypatch.setattr(repair.subprocess, "run", service)
    args = SimpleNamespace(operation_root=tmp_path, market="m", markets_dir=tmp_path, live_dir=tmp_path)
    with pytest.raises(RuntimeError, match="injected replay failure"):
        repair.apply(args)
    assert [call[1] for call in calls] == ["is-active", "stop", "start"]
    assert repair._object(tmp_path / "ledger_repair_manifest.json")["status"] == "apply_interrupted_requires_audit"
    assert repair._object(tmp_path / "state_before_apply.json") == state
    assert (tmp_path / "fills.jsonl").read_text() == "original\n"
    with pytest.raises(RuntimeError, match="inspect interrupted"):
        repair.apply(args)
