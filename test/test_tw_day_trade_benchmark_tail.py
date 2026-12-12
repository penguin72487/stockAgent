from copy import deepcopy
from datetime import date, datetime, timedelta
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
import polars as pl

from scripts import rebuild_tw_day_trade_benchmark_history as builder
from stockagent.live.tw_day_trade_simulation import TwDayTradeSimulationEngine, TX_CONTINUOUS_BENCHMARK_ID

TAIPEI = ZoneInfo("Asia/Taipei")


def test_dated_stock_reader_handles_string_dates_across_legacy_and_incremental_files(tmp_path):
    from stockagent.data.working_parquet import write_working_parquet
    stock=tmp_path/"2330_features.parquet"
    twse=tmp_path/"twse_daily_ohlcv.parquet"
    pl.DataFrame({"date":["2026-12-02"],"open":[90.],"close":[100.],"adjclose":[52.]}).write_parquet(stock)
    raw=pl.DataFrame({"date":["2026-12-03"],"證券代號":["2330"],"開盤價":["101"],"收盤價":["102"]})
    raw.write_parquet(twse)
    new=raw.with_columns(pl.lit("2026-12-04").alias("date"),pl.lit("103").alias("收盤價"))
    write_working_parquet(twse,pl.concat([raw,new]).to_arrow())
    args=dict(symbol="2330",twse_daily_ohlcv_path=twse,tpex_daily_ohlcv_path=tmp_path/"absent")
    assert builder._stock_daily_row(stock,date(2026,12,2),**args)["date"]==date(2026,12,2)
    before=builder._stock_previous_daily_row(stock,date(2026,12,4),**args)
    after=builder._stock_daily_row(stock,date(2026,12,4),**args)
    assert before["date"]==date(2026,12,3) and after["close"]==103
    assert builder._stock_daily_reference_price(before,after)==102


def test_incremental_tx_sessions_include_all_official_tail_days_and_reject_holes(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from downloader import download_tw_public_data
    from scripts import extend_tw_day_trade_tx_chart as chart

    dates = [date(2026, 11, 27), date(2026, 11, 30), date(2026, 12, 1), date(2026, 12, 2)]
    def official(root, first, last):
        assert root == tmp_path and first == dates[1]
        return {d for d in dates if first <= d <= last}, "calendar-sha"
    monkeypatch.setattr(download_tw_public_data, "_validated_taiex_session_dates", official)
    head = SimpleNamespace(session_entries={str(d):{} for d in dates[:2]})
    assert chart._tail_sessions(head, dates[-1], tmp_path) == (dates, "calendar-sha")
    with pytest.raises(ValueError, match="strict prefix"):
        chart._tail_sessions(head, dates[1], tmp_path)
    with pytest.raises(ValueError, match="confirmed comparison session"):
        chart._tail_sessions(head, date(2026, 12, 5), tmp_path)


def test_equity_only_frontier_does_not_block_later_independent_tx_recovery(tmp_path, monkeypatch):
    from datetime import datetime, time, timedelta
    from types import SimpleNamespace
    from scripts import extend_tw_day_trade_tx_chart as c
    from downloader import download_tw_public_data as official
    prior, today = date(2026,12,3), date(2026,12,4)
    head=SimpleNamespace(session_entries={str(prior):{},str(today):{}})
    grid=[dict(benchmark_id=c.TX,minute=(datetime.combine(prior,time(8,45),TAIPEI)
         +timedelta(minutes=i)).isoformat()) for i in range(c.b.TX_SESSION_MINUTES)]
    monkeypatch.setattr(official,"_validated_taiex_session_dates",lambda *_:({prior,today},"calendar"))
    load=lambda d:grid if d==prior else [dict(benchmark_id="benchmark_0050")]
    assert c._tail_sessions(head,today,tmp_path,read_session=load)==([prior,today],"calendar")
    grid.pop()
    with pytest.raises(ValueError,match="partial or duplicate"):
        c._tail_sessions(head,today,tmp_path,read_session=load)


def test_independent_tx_repair_never_credits_source_readiness_as_a_published_grid(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from scripts import extend_tw_day_trade_tx_chart as chart, maintain_tw_day_trade_minute_curves as owner

    day = date(2026,12,2)
    kwargs = dict(state_dir=tmp_path, session=day, observed=datetime(2026,12,2,15,tzinfo=TAIPEI),
                  args=SimpleNamespace(calendar_root=tmp_path, tx_history_root=tmp_path, fop_capture_root=tmp_path),
                  writer=object())
    calls = []
    monkeypatch.setattr(chart, "pending_tx_extension_days", lambda *args: [day])
    monkeypatch.setattr(chart, "recover_completed_tx", lambda **options: calls.append(options) or {"status":"candidate"})
    missing = {"status":"waiting_tx_comparison_publication","observed_points":0}
    for ready in (False, None):
        unready = {**missing, "source":{"ready":ready}}
        assert owner._recover_tx_comparison_if_ready(unready, **kwargs) == unready
    assert owner._recover_tx_comparison_if_ready({"status":"verified_grid"}, **kwargs) == {"status":"verified_grid"}
    assert calls == []
    monkeypatch.setattr(owner,"_tx_comparison_grid_state",lambda state, d: dict(missing))
    pending = owner._recover_tx_comparison_if_ready({**missing,"source":{"ready":True}}, **kwargs)
    assert len(calls) == 1 and calls[0]["writer"] is kwargs["writer"]
    assert pending["observed_points"] == 0 and pending["status"] == missing["status"]
    def unavailable(**_):
        raise RuntimeError("source changed")
    monkeypatch.setattr(chart, "recover_completed_tx", unavailable)
    retry = owner._recover_tx_comparison_if_ready({**missing,"source":{"ready":True}}, **kwargs)
    assert retry["recovery"]["status"] == "deferred" and retry["observed_points"] == 0


def test_tx_repair_commits_verified_prefix_while_newest_date_waits(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from scripts import extend_tw_day_trade_tx_chart as chart, maintain_tw_day_trade_minute_curves as owner

    earlier, later, newest = [date(2026, 12, d) for d in (4, 7, 8)]
    chart_days, sources = [], []
    monkeypatch.setattr(chart, "pending_tx_extension_days", lambda *args: [earlier, later, newest])
    def source(_history, session, _capture):
        sources.append(session)
        return {"ready": session != str(later)}
    def extend(**kwargs):
        chart_days.append(kwargs["day"])
        return {"status": "published"}
    monkeypatch.setattr(owner, "_tx_benchmark_source_state", source)
    monkeypatch.setattr(chart, "recover_completed_tx", extend)
    monkeypatch.setattr(owner, "_tx_comparison_grid_state", lambda _state, session: {
        "status": "verified_grid" if session == str(earlier) else "waiting_tx_comparison_publication",
        "observed_points": 270 if session == str(earlier) else 0,
    })
    waiting = {"status": "waiting_tx_comparison_publication", "observed_points": 0,
               "source": {"ready": False}}
    result = owner._recover_tx_comparison_if_ready(
        waiting, state_dir=tmp_path, session=newest, observed=datetime(2026,12,8,16,tzinfo=TAIPEI),
        args=SimpleNamespace(calendar_root=tmp_path,tx_history_root=tmp_path,fop_capture_root=tmp_path),
        writer=object(),
    )
    assert chart_days == [earlier]
    assert sources == [str(earlier), str(later)]
    assert result["recovery_grid_readback"][str(earlier)]["observed_points"] == 270
    assert result["blocked_tx_prefix"]["session_date"] == str(later)
    assert result["observed_points"] == 0 and result["source"] == {"ready": False}


def test_equity_watchdog_rejects_full_clock_grid_with_stale_prices_or_false_freshness():
    from scripts.extend_tw_day_trade_tx_chart import _same_stock_projection
    from stockagent.live.benchmark_history_projection import _compact_session_rows
    d = "2026-12-02"
    start = datetime.fromisoformat(d+"T09:00:00+08:00")
    wanted = [{"minute":(start+timedelta(minutes=i)).isoformat(timespec="minutes"),
               "benchmark_id":m,"session_date":d,"last_mark_price":100 if i<2 else 99.,
               "return_pct":0. if i<2 else -1., "valuation_stale":i==1} for i in range(271)
              for m in ("benchmark_0050","benchmark_2330")]
    view = _compact_session_rows(wanted)
    assert _same_stock_projection(view,wanted)
    flat = [{**r,"last_mark_price":100,"return_pct":0.} for r in view]
    assert not _same_stock_projection(flat,wanted)
    view[2]["valuation_stale"] = False
    assert not _same_stock_projection(view,wanted)


def test_cash_grid_backlog_reuses_only_unchanged_shards_and_finds_interior_calendar_holes(tmp_path, monkeypatch):
    import json
    from downloader import download_tw_public_data as public
    from scripts import extend_tw_day_trade_tx_chart as chart
    from stockagent.live.benchmark_history_projection import write_benchmark_projection
    from downloader.artifact_io import sha256_file
    days = [date(2026,12,n) for n in (7,8,9,10)]
    keys = [row[0] for row in chart.b.STOCK_BENCHMARKS]
    origins = {key:{"entry_at":"2026-12-04T13:30:00+08:00"} for key in keys}
    def calendar(root,start,end):
        assert start == date(2026,12,5) and end == days[-1]
        return set(days),"calendar-sha"
    monkeypatch.setattr(public,"_validated_taiex_session_dates",calendar)
    action_scope = {d:{k:(50,1.,[]) for k in keys} for d in days}
    monkeypatch.setattr(chart, "_stock_action_scope", lambda *args:(action_scope, lambda:None))
    def records(day):
        first=datetime.combine(day,datetime.min.time().replace(hour=9),TAIPEI)
        return [{"benchmark_id":key,"session_date":str(day),"minute":(first+timedelta(minutes=i)).isoformat(timespec="minutes"),
                 "last_mark_price":100.,"total_equity_twd":5000.,"return_pct":0.,"quantity":50,
                 "adjusted_quantity":50.,"applied_corporate_actions":[], "corporate_action_factor":1.,
                 "corporate_action_count":0,"last_corporate_action_date":None}
                for key in keys for i in range(271)]
    bad=records(days[2]);bad[8]=dict(bad[7])  # same cardinality, duplicate timestamp
    root=tmp_path/"live"; root.mkdir(); source=root/"benchmark_history.json"
    def publish(rows):
        source.write_text(json.dumps({"origins":origins,"marks":rows}))
        write_benchmark_projection(state_dir=root,source_path=source,source_sha256=sha256_file(source),
                                   origins=origins,marks=rows,created_at="2026-12-10T16:00:00+08:00")
    prior=records(days[0])+bad+records(days[-1])
    publish(prior)
    def census():
        return chart.stock_grid_backlog(root,days[-1],tmp_path,tmp_path/"census.json")
    first=census()
    assert first["missing_sessions"] == [str(days[1]),str(days[2])] and first["decoded_shards"]==3
    assert census()["decoded_shards"]==0
    with monkeypatch.context() as isolated:
        def refuse(*a,**k): raise OSError("disposable memo unavailable")
        isolated.setattr(chart,"atomic_write_json",refuse)
        no_memo=chart.stock_grid_backlog(root,days[-1],tmp_path,tmp_path/"absent.json")
        assert no_memo["proof_cache"].startswith("not_written:") and no_memo["missing_sessions"]==first["missing_sessions"]
    publish(records(days[0])+records(days[1])+records(days[2])+records(days[3]))
    fixed=census()
    assert fixed["missing_sessions"]==[] and fixed["checked_sessions"]==4 and fixed["decoded_shards"]==2
    action_scope[days[1]][keys[0]]=(50,1.02,[{"date":str(days[1]), "factor":1.02}])
    revised=census()
    assert revised["missing_sessions"]==[str(days[1])] and revised["decoded_shards"]==1
    corrupted=records(days[1]);corrupted[3].update(last_mark_price=None)
    assert not chart._stock_grid_complete(corrupted,days[1],keys)
    from stockagent.live.benchmark_history_projection import projection_head_path
    head=projection_head_path(root)
    invalid=json.loads(head.read_bytes());invalid["sessions"][str(days[1])]["mark_count"]-=1
    head.write_text(json.dumps(invalid))
    with pytest.raises(ValueError,match="source changed or is unreadable"):
        census()  # matching cached shard hash alone does not override a conflicting owner head


def test_cash_grid_repair_uses_original_owner_and_checks_after_publication(tmp_path,monkeypatch):
    from types import SimpleNamespace
    from scripts import extend_tw_day_trade_tx_chart as chart, maintain_tw_day_trade_minute_curves as owner
    days=[date(2026,12,n) for n in (8,9,11)]
    writer=SimpleNamespace(name=str(tmp_path/"latest.lock"))
    gaps=[str(d) for d in days[:-1]]
    calls=[]
    def census(live,through,calendar,cache):
        assert through==days[-1] and cache==tmp_path/"stock_grid_census.json"
        return {"missing_sessions":list(gaps)}
    def recover(*,live,day,observed,writer):
        calls.append((day,writer))
        if day==days[0]:
            raise ValueError("native source unavailable")
        if day==days[1]:
            gaps.remove(str(day))
            return {"status":"canonical_benchmark_readback_verified"}
        return {"status":"source_verified_existing_stock_grid"}
    monkeypatch.setattr(chart,"recover_completed_stocks",recover)
    monkeypatch.setattr(chart,"stock_grid_backlog",census)
    proof=owner._recover_stock_comparison(tmp_path,days[-1],datetime(2026,12,11,16,tzinfo=TAIPEI),writer,
                                         calendar_root=tmp_path)
    assert calls==[(d,writer) for d in (days[2],days[0],days[1])]
    assert proof["status"]=="source_verified_existing_stock_grid"
    assert proof["historical_grid"]["attempts"][str(days[0])]["status"]=="deferred"
    assert proof["historical_grid"]["missing_sessions"]==[str(days[0])]


def test_tx_minute_grid_does_not_open_an_unrelated_corrupt_night_part(tmp_path):
    day = date(2026, 11, 30)
    start = datetime(2026, 11, 30, 8, 45, tzinfo=TAIPEI)
    partition = tmp_path / "book_1s/trade_date=2026-11-30"
    for hour in ("08", "21"):
        (partition / ("hour=" + hour)).mkdir(parents=True)
    (partition / "hour=21/bad.parquet").write_bytes(b"not a parquet")
    stamps = [int(start.timestamp()) * 10**9 + offset * 10**9 for offset in (0, 53, 120)]
    pl.DataFrame({"code": ["TXFL6"] * 3, "snapshot_ts_ns": stamps, "stale": [False]*3,
        "simtrade": [False]*3, "suspend": [False]*3, "bid_price_1": [100, 102, 104],
        "ask_price_1": [101, 103, 105]}).write_parquet(partition / "hour=08/book.parquet")
    books = builder._tx_day_books(capture_root=tmp_path, trading_date=day, contract_code="TXFL6",
                                  end_at=start + timedelta(hours=5))
    rows = builder._tx_complete_minute_books(books, trading_date=day, timestamp_column="snapshot_ts_ns", epoch_utc=True)
    assert len(rows) == 300 and [row[1]["bid_price_1"] for row in rows[:3]] == [102, 102, 104]
    assert [row[2] for row in rows[:3]] == [True, False, True]
    assert rows[0][1]["snapshot_ts_ns"] == stamps[1] and rows[1][1] == rows[0][1]
    (partition / "hour=08/bad.parquet").write_bytes(b"not a parquet")
    with pytest.raises(pl.exceptions.PolarsError):
        builder._tx_day_books(capture_root=tmp_path, trading_date=day, contract_code="TXFL6",
                              end_at=start + timedelta(hours=5))


def quote(price):
    return {"bid": price, "ask": price + 1, "previous_close": 43000.,
            "previous_close_date": "2026-11-02", "delivery_month": "202611",
            "last_trading_date": "2026-11-18", "source": "verified_fixture"}


def retained(tmp_path):
    engine = TwDayTradeSimulationEngine(tmp_path / "full")
    start = datetime(2026, 11, 3, 8, 45, tzinfo=TAIPEI)
    rows = []
    for offset in range(300):
        at = start + timedelta(minutes=offset)
        engine._mark_tx_continuous_benchmark(current_contract_code="TXFK6", current_quote=quote(43100. + offset),
            previous_contract_quote={}, now=at)
        rows.append(builder._compact_benchmark_mark(builder._tx_engine_history_mark(engine, observed=at)))
    payload = {"simulation_only": True, "production_order_possible": False,
               "marks": rows, "roll_history": [], "provenance": {"tx_history_receipts": {"retained": {"sha256": "proof"}}}}
    path = tmp_path / "history.json"
    path.write_text(json.dumps(payload))
    return engine, path, payload


def test_retained_same_contract_continuation_has_exact_financial_parity(tmp_path):
    full, path, payload = retained(tmp_path)
    seed, rows, provenance = builder._retained_tx_prefix(path, expected_sha256=builder._sha256(path),
        session_dates=[date(2026, 11, 3), date(2026, 11, 4)])
    resumed = TwDayTradeSimulationEngine(tmp_path / "resumed")
    resumed.state["benchmarks"][TX_CONTINUOUS_BENCHMARK_ID] = seed
    assert rows == payload["marks"]
    assert provenance == payload["provenance"]
    for offset in range(300):
        at = datetime(2026, 11, 4, 8, 45, tzinfo=TAIPEI) + timedelta(minutes=offset)
        for engine in (full, resumed):
            engine._mark_tx_continuous_benchmark(current_contract_code="TXFK6", current_quote=quote(43400. + offset),
                previous_contract_quote={}, now=at)
        actual = builder._compact_benchmark_mark(builder._tx_engine_history_mark(resumed, observed=at))
        expected = builder._compact_benchmark_mark(builder._tx_engine_history_mark(full, observed=at))
        assert actual == expected


def test_offline_benchmark_avoids_duplicate_journal_and_preserves_native_marks(tmp_path):
    live = TwDayTradeSimulationEngine(tmp_path / "regular")
    offline = builder._OfflineBenchmarkEngine(tmp_path / "offline")
    for index in range(10):
        at = datetime(2026, 11, 4, 8, 45, tzinfo=TAIPEI) + timedelta(minutes=index)
        for engine in (live, offline):
            engine._mark_tx_continuous_benchmark(current_contract_code="TXFK6",
                current_quote=quote(43100. + index), previous_contract_quote={}, now=at)
        assert builder._tx_engine_history_mark(live, observed=at) == builder._tx_engine_history_mark(offline, observed=at)
    assert live.benchmark_marks_path.is_file()
    assert not offline.benchmark_marks_path.exists()


def test_roll_checkpoint_matches_native_next_expiry_and_separates_external_funding(tmp_path):
    settlement = tmp_path / "settlement.parquet"
    pl.DataFrame({"product":["TXO"]*2,"option_series":["202610","202611"],
        "settlement_date":[date(2026,10,21),date(2026,11,18)],
        "final_settlement_price":[30500.,32900.]}).write_parquet(settlement)
    full, resumed = (builder._OfflineBenchmarkEngine(tmp_path / label, final_settlement_path=settlement)
                     for label in ("full", "resumed"))
    rows = []
    def tick(engine, stamp, code, month, expires, previous, bid):
        clock = datetime.fromisoformat(stamp+"+08:00")
        engine._mark_tx_continuous_benchmark(current_contract_code=code, current_quote={
            "bid":bid,"ask":bid+1,"previous_close":previous,
            "previous_close_date":str(clock.date()-timedelta(days=1)), "delivery_month":month,
            "last_trading_date":expires,"source":"verified_fixture"}, previous_contract_quote={}, now=clock)
        return builder._compact_benchmark_mark(builder._tx_engine_history_mark(engine, observed=clock))
    for args in (("2026-10-21T13:44","TXFJ6","202610","2026-10-21",30000.,30495.),
                 ("2026-10-22T08:45","TXFK6","202611","2026-11-18",31000.,31100.),
                 ("2026-11-18T13:44","TXFK6","202611","2026-11-18",32000.,32100.)):
        rows.append(tick(full,*args))
    state = full.state["benchmarks"][TX_CONTINUOUS_BENCHMARK_ID]
    seed = {**rows[-1],"roll_history":deepcopy(state["roll_history"])}
    recovered = builder._restore_expiry_checkpoint(resumed, rows, seed)
    assert recovered["realized_gross_pnl_twd"] == state["realized_gross_pnl_twd"] == 100000.
    resumed.state["benchmarks"][TX_CONTINUOUS_BENCHMARK_ID] = {**seed,**recovered}
    args = ("2026-11-19T08:45","TXFL6","202612","2026-12-16",33500.,33600.)
    assert tick(resumed,*args) == tick(full,*args)
    assert resumed.state["benchmarks"][TX_CONTINUOUS_BENCHMARK_ID]["roll_history"] == state["roll_history"]
    seed["roll_history"][0]["old_exit_price"] += 1.
    with pytest.raises(ValueError,match="official expiry"):
        builder._restore_expiry_checkpoint(resumed, rows, seed)


@pytest.mark.parametrize("tamper", ["sha", "duplicate", "gap", "wealth", "roll", "production", "scope"])
def test_retained_prefix_rejects_unproven_continuation(tmp_path, tamper):
    _engine, path, payload = retained(tmp_path)
    expected = builder._sha256(path)
    sessions = [date(2026, 11, 3), date(2026, 11, 4)]
    if tamper == "duplicate":
        payload["marks"].append(deepcopy(payload["marks"][-1]))
    elif tamper == "gap":
        payload["marks"].pop(20)
    elif tamper == "wealth":
        payload["marks"][-1]["buy_hold_wealth_index"] += .1
    elif tamper == "roll":
        payload["marks"][-1]["roll_count"] = 1
    elif tamper == "production":
        payload["production_order_possible"] = True
    elif tamper == "scope":
        sessions.insert(0, date(2026, 11, 2))
    path.write_text(json.dumps(payload))
    if tamper != "sha":
        expected = builder._sha256(path)
    else:
        expected = "0" * 64
    with pytest.raises(ValueError):
        builder._retained_tx_prefix(path, expected_sha256=expected, session_dates=sessions)
