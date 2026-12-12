"""An as-of valuation is not an execution, even when their dates differ."""
from datetime import datetime, timedelta
import hashlib
import json

from stockagent.live import benchmark_history_projection as bench
from stockagent.live import carried_valuation_view as view
from stockagent.live.public_daily_quotes import OfficialDailyQuoteSource


DAY = "2026-12-11"


def at(hhmm):
    return datetime.fromisoformat(f"{DAY}T{hhmm}+08:00")


def test_prior_positions_stay_prior_and_a_missing_market_gets_no_current_pnl(tmp_path, monkeypatch):
    def accepted(root, *, start, end, markets):
        assert start == end == DAY and markets == {"a", "b"}
        return {DAY: {"a": "verified-shard"}}
    monkeypatch.setattr(view, "accepted", accepted)
    monkeypatch.setattr(view, "read_rows", lambda *_: [{"open_position_count":1,"initial_capital_twd":100,
        "total_equity_twd":91,"cumulative_realized_net_pnl_twd":0,"open_net_liquidation_pnl_twd":-9}])
    modes = [{"market":m, "session_date":"2026-11-27", "open_position_count":1, "initial_capital_twd":100}
             for m in ("a","b")]
    assert view.closed_mode_summaries(tmp_path, DAY, modes, observed=at("13:29")) == {}
    result = view.closed_mode_summaries(tmp_path, DAY, modes, observed=at("13:31"))
    assert result["a"]["basis"] == "carried_inventory" and result["a"]["total_equity_twd"] == 91
    assert result["b"] == {"session_date":DAY,"state":"unverified","valuation_only":True}
    assert all(mode["session_date"] == "2026-11-27" for mode in modes)


def test_cash_only_close_requires_whole_grid_and_unchanged_book(tmp_path, monkeypatch):
    from stockagent.live import tw_day_trade_dashboard as dashboard
    path = tmp_path / "marks.jsonl"
    path.touch()
    mode = {"market":"cash","session_date":"2026-12-08","open_position_count":0,
            "initial_capital_twd":100, "total_equity_twd":104}
    rows = [dict(mode, session_date=DAY, minute=(at("09:01")+timedelta(minutes=n)).isoformat(timespec="minutes"),
                 valuation_source="observed_paper_cash_waiting_execution_v1", cumulative_realized_net_pnl_twd=4,
                 open_net_liquidation_pnl_twd=0) for n in range(270)]
    monkeypatch.setattr(dashboard,"_rows_for_sessions",lambda *a,**kw:{DAY:rows})
    def result():
        return view.closed_mode_summaries(tmp_path,DAY,[mode],observed=at("14:00"))["cash"]
    assert result()["basis"] == "observed_cash"
    mode["total_equity_twd"] = 103
    assert result()["state"] == "unverified"
    mode["total_equity_twd"] = 104
    rows.pop(37)
    path.write_text("new generation")
    assert result()["state"] == "unverified"


def test_benchmark_does_not_publish_future_quote_or_adopt_wrong_session(tmp_path):
    row = {"benchmark_id":"benchmark_2330","session_date":DAY,"minute":at("13:30").isoformat(),
           "source":"official_daily_session_close","instrument_type":"stock_buy_and_hold",
           "benchmark_origin_rebased":True,"valuation_stale":False,"corporate_action_status":"official_reference_complete",
           "last_mark_at":at("13:30").isoformat(),"last_quote_at":at("13:30").isoformat(),
           "daily_return_pct":-2.0,"total_equity_twd":98., "last_mark_price":98., "initial_capital_twd":100.}
    source = tmp_path / "benchmark_history.json"
    source.write_text(json.dumps({"marks":[row]}))
    bench.write_benchmark_projection(state_dir=tmp_path,source_path=source,
        source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),origins={},marks=[row],created_at=at("13:31").isoformat())
    assert not bench.session_terminal_valuations(tmp_path, DAY, at("13:29"))
    assert not bench.session_terminal_valuations(tmp_path, "2026-12-10", at("16:00"))
    assert bench.session_terminal_valuations(tmp_path,DAY,at("16:00"))["benchmark_2330"]["daily_return_pct"] == -2


def test_unchanged_legacy_price_file_does_not_hide_selector_creation_or_replacement(tmp_path):
    source = OfficialDailyQuoteSource(tmp_path)
    path = source.paths[0]
    path.touch()
    selector = path.with_name(path.name + ".source.json")
    rev = source.revision()
    selector.write_text("generation A")
    selected_revision = source.revision()
    assert selected_revision != rev
    second = tmp_path / "next"
    second.write_text("generation B")
    second.replace(selector)
    assert source.revision() != selected_revision


def test_zero_trade_is_a_separate_observation_and_is_not_reused_across_generations():
    import pytest
    from stockagent.live.tw_day_trade_live_snapshot import _no_trade_symbols, PaperReadChanged
    class Source:
        generation = 1
        def verified_nontrade(self, day, missing):
            return {"zero":{"session_date":day,"volume_shares":0,"trade_count":0},
                    "unknown":{"session_date":day,"volume_shares":0,"trade_count":None},
                    "old":{"session_date":"2026-11-27","volume_shares":0,"trade_count":0}}
        def revision(self):
            return self.generation
    src = Source()
    assert _no_trade_symbols(src,1,DAY,("old","unknown","zero")) == ("zero",)
    src.generation = 3
    with pytest.raises(PaperReadChanged):
        _no_trade_symbols(src,2,DAY,("old","unknown","zero"))
