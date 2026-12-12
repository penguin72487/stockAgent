from __future__ import annotations

from datetime import datetime
from http.client import HTTPConnection
import json
from pathlib import Path
import threading
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from stockagent import private_json
from stockagent.live import tw_day_trade_published_signals as published


DAY = "2026-10-28"
NOW = datetime(2026, 10, 28, 9, 1, tzinfo=ZoneInfo("Asia/Taipei"))


def _before_day_clock(observed):
    return {"display_session_date": "2026-10-27"
            if observed < datetime.fromisoformat(DAY + "T08:00:00+08:00") else DAY}


@pytest.fixture
def source(tmp_path, monkeypatch):
    published._read_market.cache_clear()
    configs = {}
    monkeypatch.setattr(published, "dashboard_session_clock", lambda observed: {
        "display_session_date": observed.astimezone(published._TAIPEI).date().isoformat(),
    })
    monkeypatch.setattr(published, "load_market_configs", lambda _: configs)
    monkeypatch.setattr(published, "resolved_live_output_dir", lambda cfg: cfg.live_output_dir)

    def add(market="m", *, session=DAY, rows=None, revision=0, price_source="tw_mis"):
        root = tmp_path / "signals" / market
        signal_id = f"{market}-signal"
        directory = root / f"{session}T09:00:00+08:00" / signal_id
        directory.mkdir(parents=True)
        hour = 14 if price_source == 'panel_close' else 9
        ready = f"{session}T{hour:02}:00:01+08:00"
        stamp = f"{session}T{hour:02}:00:02+08:00"
        summary = {"market": market, "signal_id": signal_id, "asof_date": session,
                   "execution_mode": "tw_day_trade", "day_trade_model_observation": "session_open",
                   "signal_ready_at": ready, "opening_signal_revision": {"index": revision},
                   "price_source": price_source,
                   'live_session_open_feature_applied':price_source != 'panel_close',
                   'signal_price_contract':{'model_observation':'session_open',
                       'opening_execution_eligible':price_source != 'panel_close'}}
        payload = {"schema_version": 1, "market": market, "signal_id": signal_id,
                   "rows": rows if rows is not None else [
                       {"symbol": "2330", "name": "台積電", "target_weight": 0.2,
                        "open_price": 999, "current_price": 998, "filled_shares": 123},
                       {"symbol": "1101", "name": "台泥", "target_weight": -0.4},
                       {"symbol": "9999", "target_weight": 0},
                   ]}
        (directory / "summary.json").write_text(json.dumps(summary))
        (directory / "execution_weights.json").write_text(json.dumps(payload))
        pointer = {"schema_version": 2, "market": market, "signal_id": signal_id,
                   "signal_ready_at": ready, "artifact_published_at": stamp,
                   "summary_path": str(directory / "summary.json"),
                   "execution_weights_path": str(directory / "execution_weights.json")}
        (root / "latest_signal.json").write_text(json.dumps(pointer))
        configs[market] = SimpleNamespace(enabled=True, day_trade_simulation_enabled=True,
                                           live_output_dir=root, label=f"Label {market}")
        return root, directory, pointer

    return add, configs


def test_published_targets_are_independent_of_paper_ledger_and_exclude_prices_and_fills(tmp_path, source):
    add, _ = source
    add(revision=3)
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW)
    assert result["session_date"] == DAY
    assert result["simulation_only"] is True and result["production_order_possible"] is False
    assert result["modes"][0]["status"] == "published"
    assert result["modes"][0]["revision_index"] == 3
    assert result["modes"][0]["completed_session_calculation"] is False
    assert [row["symbol"] for row in result["rows"]] == ["1101", "2330"]
    assert [row["side"] for row in result["rows"]] == ["short", "long"]
    body = json.dumps(result)
    assert all(secret not in body for secret in ("open_price", "current_price", "filled_shares", "signal_id", str(tmp_path)))
    assert len(result["rows"][0]["public_signal_key"]) == 32
    assert not (tmp_path / "artifacts/live/tw_day_trade_simulation").exists()


def test_opening_drilldown_can_skip_all_reference_reads(tmp_path, source, monkeypatch):
    add, _ = source
    add(rows=[{"symbol": "0050.TW", "target_weight": 0.25}, {"symbol": "2317", "target_weight": -0.1}])
    called = []
    read = published._read_pointer

    def audit(repo, root, market, name, now):
        called.append(name)
        return read(repo, root, market, name, now)

    monkeypatch.setattr(published, "_read_pointer", audit)
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW,
        stock_symbol="0050", include_references=False)
    assert [row["symbol"] for row in result["rows"]] == ["0050.TW"]
    assert called == ["latest_signal.json"]
    assert all(not result[key]["rows"] for key in ("completed_reference", "preopen_reference", "futures_preopen_reference"))


def test_public_cold_decode_matches_legacy_projection_bit_for_bit(tmp_path, source, monkeypatch):
    add, _ = source
    add(rows=[{"symbol": "2330", "name": "台積電", "target_weight": 0.000000000000000005},
              {"symbol": "1101", "name": "台泥", "target_weight": -0.4000000000000001},
              {"symbol": "9999", "target_weight": -0.0}])

    def build():
        published._read_market.cache_clear()
        result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW)
        return json.dumps(result, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()

    native = build()
    monkeypatch.setattr(private_json, "loads", json.loads)
    assert build() == native


def test_next_year_calendar_publication_does_not_hide_todays_published_targets(tmp_path, source, monkeypatch):
    import polars as pl
    from stockagent.live import tw_day_trade_dashboard as dashboard

    add, _ = source
    add()
    calendar = tmp_path / "calendar"
    calendar.mkdir()
    pl.DataFrame({
        "Name": ["中華民國開國紀念日", "中華民國開國紀念日"],
        "Date": ["1150101", "1160101"],
        "_dataset": ["twse_api_holidayschedule_holidayschedule"] * 2,
        "_source": ["TWSE OpenAPI"] * 2,
        "_as_of_date": ["2026-09-16", DAY],
    }).write_parquet(calendar / "twse_api_holidayschedule_holidayschedule.parquet")
    monkeypatch.setattr(dashboard, "DEFAULT_CALENDAR_PARQUET_ROOT", calendar)
    monkeypatch.setattr(published, "dashboard_session_clock", dashboard.dashboard_session_clock)
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW)
    assert result["session_date"] == DAY
    assert result["modes"][0]["status"] == "published"
    assert len(result["rows"]) == 2
    assert not (tmp_path / "artifacts/live/tw_day_trade_simulation").exists()


def test_completed_session_calculation_is_not_labelled_as_an_opening_signal(tmp_path, source):
    add, _ = source
    _,directory,_ = add(price_source="panel_close")
    path=directory/'summary.json'
    summary=json.loads(path.read_bytes())
    summary.update(execution_preview_only=True,price_data_date=DAY+' 13:30:00')
    path.write_text(json.dumps(summary))
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW.replace(hour=15))
    assert result['modes'][0]['status'] == 'waiting'
    assert result['rows'] == []
    assert result['completed_reference']['modes'][0]['reference_only'] is True
    assert len(result['completed_reference']['rows']) == 2


@pytest.mark.parametrize("corruption", ["market", "signal_id", "date", "observation", "payload_id", "escape", "duplicate", "nan", "future"])
def test_unverified_or_changed_artifact_never_becomes_a_published_signal(tmp_path, source, corruption):
    add, _ = source
    root, directory, pointer = add()
    summary_path = directory / "summary.json"
    weights_path = directory / "execution_weights.json"
    summary = json.loads(summary_path.read_text())
    weights = json.loads(weights_path.read_text())
    if corruption == "market":
        summary["market"] = "other"
    elif corruption == "signal_id":
        summary["signal_id"] = "other"
    elif corruption == "date":
        summary["asof_date"] = "2026-10-27"
    elif corruption == "observation":
        summary["day_trade_model_observation"] = "latest_quote"
    elif corruption == "payload_id":
        weights["signal_id"] = "other"
    elif corruption == "escape":
        pointer["execution_weights_path"] = str(tmp_path / "outside.json")
        (tmp_path / "outside.json").write_text(json.dumps(weights))
    elif corruption == "duplicate":
        weights["rows"].append(dict(weights["rows"][0]))
    elif corruption == "nan":
        weights["rows"][0]["target_weight"] = float("nan")
    elif corruption == "future":
        pointer["artifact_published_at"] = f"{DAY}T09:02:00+08:00"
    summary_path.write_text(json.dumps(summary))
    weights_path.write_text(json.dumps(weights))
    (root / "latest_signal.json").write_text(json.dumps(pointer))
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW)
    assert result["modes"][0]["status"] == "unavailable"
    assert result["rows"] == []


def test_one_mode_failure_does_not_hide_an_independently_published_mode(tmp_path, source):
    add, configs = source
    add("good")
    configs["waiting"] = SimpleNamespace(enabled=True, day_trade_simulation_enabled=True,
                                           live_output_dir=tmp_path / "no-pointer", label="Waiting")
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW)
    assert {m["market"]: m["status"] for m in result["modes"]} == {"good": "published", "waiting": "waiting"}
    assert len(result["rows"]) == 2


def test_previous_session_is_not_shown_as_todays_signal(tmp_path, source):
    add, _ = source
    add(session="2026-10-27")
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW)
    assert result["modes"][0]["status"] == "waiting"
    assert result["rows"] == []


def test_previous_close_is_not_a_preopen_recalculation(tmp_path, source, monkeypatch):
    from stockagent.live import tw_day_trade_dashboard as dashboard

    add, _ = source
    _, directory, _ = add(session="2026-10-27", price_source="panel_close")
    summary_path = directory / "summary.json"
    summary = json.loads(summary_path.read_text())
    summary.update(execution_preview_only=True, price_data_date="2026-10-27 13:30:00")
    summary_path.write_text(json.dumps(summary))
    monkeypatch.setattr(dashboard, "DEFAULT_CALENDAR_PARQUET_ROOT", tmp_path)
    monkeypatch.setattr(dashboard, "verified_tw_stock_session_day",
        lambda day, **kw: (day.weekday() < 5, "official_fixture"))
    monkeypatch.setattr(published, "dashboard_session_clock", dashboard.dashboard_session_clock)
    after_rollover = published.build_published_signal_snapshot(
        repo_root=tmp_path, observed_at=datetime.fromisoformat(DAY + "T08:00:00+08:00"))
    assert after_rollover["session_date"] == DAY
    assert after_rollover["reference_schedule"]["previous_price_date"] == "2026-10-27"
    assert after_rollover["completed_reference"]["modes"][0]["stale"] is False
    assert after_rollover["preopen_reference"]["modes"] == after_rollover["rows"] == []
    before_open = datetime(2026, 10, 28, 8, 45, tzinfo=published._TAIPEI)
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=before_open)
    assert result["modes"][0]["status"] == "waiting"
    assert result["rows"] == []
    assert result["completed_reference"]["modes"][0]["price_data_date"] == "2026-10-27"
    assert len(result["completed_reference"]["rows"]) == 2
    assert result["preopen_reference"] == {"modes": [], "rows": []}
    at_open = published.build_published_signal_snapshot(
        repo_root=tmp_path, observed_at=datetime(2026, 10, 28, 9, 0, tzinfo=published._TAIPEI),
    )
    assert at_open["preopen_reference"] == {"modes": [], "rows": []}
    assert at_open["rows"] == []


def test_certified_preopen_is_a_distinct_persisted_stage_after_open(tmp_path, source, monkeypatch):
    from stockagent.live.tw_day_trade_daily_references import ReferenceGeneration, publish_reference

    add, _ = source
    root, _, _ = add()
    before = (root / "latest_signal.json").read_bytes()
    monkeypatch.setattr(published, "dashboard_session_clock", _before_day_clock)
    path = root / "08-30-reference"
    path.mkdir()
    ready = DAY + "T08:32:00+08:00"
    summary = {"market": "m", "signal_id": path.name, "asof_date": DAY,
               "execution_mode": "tw_day_trade", "day_trade_model_observation": "session_open",
               "execution_preview_only": True, "price_source": "panel_close",
               "price_data_date": "2026-10-27 13:30:00",
               "signal_price_contract": {"opening_execution_eligible": False},
               "signal_started_at": DAY + "T08:31:59+08:00", "signal_ready_at": ready,
               "artifact_published_at": ready}
    (path / "summary.json").write_text(json.dumps(summary))
    (path / "execution_weights.json").write_text(json.dumps({
        "schema_version": 1, "market": "m", "signal_id": path.name,
        "rows": [{"symbol": "2317", "target_weight": -0.3}],
    }))
    ticket = ReferenceGeneration("preopen", DAY, "2026-10-27", "a" * 64, DAY + "T08:31:00+08:00")
    published_at = datetime.fromisoformat(DAY + "T08:32:01+08:00")
    assert publish_reference(root, market="m", generation=ticket, summary_path=path / "summary.json",
                             observed_at=published_at)
    assert not publish_reference(root, market="m", generation=ticket, summary_path=path / "summary.json",
                                 observed_at=published_at)
    before_commit = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=published_at.replace(second=0))
    assert before_commit["preopen_reference"]["rows"] == []
    after = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW)
    assert (root / "latest_signal.json").read_bytes() == before
    assert after["rows"][0]["symbol"] == "1101"
    assert after["preopen_reference"]["rows"][0]["symbol"] == "2317"
    mode = after["preopen_reference"]["modes"][0]
    assert mode["reference_session_date"] == DAY and mode["reference_phase"] == "preopen"
    assert mode["source_accepted_at"] == ticket.source_ready_at
    assert mode["reference_only"] and mode["opening_execution_eligible"] is False
    assert ticket.source_generation not in json.dumps(after)
    assert not (root / "latest_reference.json").exists()


def test_futures_cut_only_reaches_its_own_public_reference_and_notifies(tmp_path, source, monkeypatch):
    from stockagent.live.tw_day_trade_daily_references import ReferenceGeneration, publish_reference
    from stockagent.live.tw_day_trade_futures_preview import CONTRACT
    from stockagent.live.tw_day_trade_notifications import notification_sources

    add, _ = source
    root, _, _ = add()
    before = (root / "latest_signal.json").read_bytes()
    monkeypatch.setattr(published, "dashboard_session_clock", _before_day_clock)
    path = root / "futures-reference"
    path.mkdir()
    ready = DAY + "T08:45:11+08:00"
    summary = {"market": "m", "signal_id": path.name, "asof_date": DAY,
               "execution_mode": "tw_day_trade", "day_trade_model_observation": "session_open",
               "execution_preview_only": True, "price_source": "panel_close",
               "price_data_date": "2026-10-27",
               "signal_price_contract": {"opening_execution_eligible": False},
               "signal_started_at": DAY + "T08:45:09+08:00", "signal_ready_at": ready,
               "artifact_published_at": ready, "futures_preview": {
                   "contract": CONTRACT, "input_generation": "b" * 64, "used_count": 1,
                   "observed_count": 2, "subscription_count": 12}}
    summary_path = path / "summary.json"
    weights_path = path / "execution_weights.json"
    summary_path.write_text(json.dumps(summary))
    weights_path.write_text(json.dumps({
        "schema_version": 1, "market": "m", "signal_id": path.name,
        "rows": [{"symbol": "2317", "target_weight": -.3, "open_price": 375.25}],
    }))
    ticket = ReferenceGeneration("futures_preopen", DAY, "2026-10-27", "a" * 64,
                                 DAY + "T08:45:08+08:00", "b" * 64)
    published_at = datetime.fromisoformat(DAY + "T08:45:12+08:00")
    read = lambda now: published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=now)
    assert read(published_at)["futures_preopen_reference"]["rows"] == []
    assert publish_reference(root, market="m", generation=ticket, summary_path=summary_path, observed_at=published_at)
    reference = read(published_at)["futures_preopen_reference"]
    assert reference["rows"][0]["symbol"] == "2317"
    assert reference["modes"][0]["futures_input_count"] == 1
    assert reference["modes"][0]["opening_execution_eligible"] is False
    public_body = json.dumps(reference)
    assert all(secret not in public_body for secret in ("375.25", ticket.input_generation, CONTRACT))
    assert (root / "latest_signal.json").read_bytes() == before
    assert read(NOW)["rows"][0]["symbol"] == "1101"
    assert read(NOW)["preopen_reference"]["rows"] == []
    # Canonical SSE notification enumeration includes this distinct head.
    from stockagent.live import tw_day_trade_notifications as notifications
    monkeypatch.setattr(notifications, "load_market_configs", lambda *_: source[1])
    monkeypatch.setattr(notifications, "resolved_live_output_dir", lambda config: config.live_output_dir)
    assert root / "latest_futures_preopen_reference.json" in notification_sources(tmp_path)[0]
    with pytest.raises(ValueError, match="admissible"):
        publish_reference(root, market="m", generation=ticket, summary_path=summary_path,
                          observed_at=NOW)


def test_preopen_reference_requires_last_completed_session_and_preview_flag(tmp_path, source, monkeypatch):
    add, _ = source
    _, directory, _ = add(session="2026-10-27", price_source="panel_close")
    summary_path = directory / "summary.json"
    summary = json.loads(summary_path.read_text())
    summary.update(execution_preview_only=True, price_data_date="2026-10-26")
    summary_path.write_text(json.dumps(summary))
    monkeypatch.setattr(published, "dashboard_session_clock", _before_day_clock)
    now = datetime(2026, 10, 28, 8, 45, tzinfo=published._TAIPEI)
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=now)
    assert result["preopen_reference"] == {"modes": [], "rows": []}
    summary.update(execution_preview_only=False, price_data_date="2026-10-27")
    summary_path.write_text(json.dumps(summary))
    published._read_market.cache_clear()
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=now)
    assert result["preopen_reference"] == {"modes": [], "rows": []}


@pytest.mark.parametrize("hour", [0, 8, 12, 23])
def test_nontrading_day_keeps_verified_previous_session_targets(tmp_path, source, monkeypatch, hour):
    add, _ = source
    add(session="2026-10-30")
    monkeypatch.setattr(published, "dashboard_session_clock", lambda observed: {
        "display_session_date": "2026-10-30",
    })
    result = published.build_published_signal_snapshot(
        repo_root=tmp_path, observed_at=datetime(2026, 10, 31, hour, tzinfo=published._TAIPEI),
    )
    assert result["session_date"] == "2026-10-30"
    assert result["modes"][0]["status"] == "published"
    assert len(result["rows"]) == 2


def test_unknown_calendar_cannot_select_an_arbitrary_artifact_session(tmp_path, source, monkeypatch):
    add, _ = source
    add()
    monkeypatch.setattr(published, "dashboard_session_clock", lambda observed: {
        "display_session_date": None,
    })
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW)
    assert result["session_date"] is None
    assert result["modes"][0]["status"] == "calendar_unverified"
    assert result["rows"] == []


def test_pointer_change_during_read_rejects_old_revision(tmp_path, source, monkeypatch):
    add, _ = source
    root, _, pointer = add()
    original = published.read_execution_weight_rows

    def swap(*args, **kwargs):
        rows = original(*args, **kwargs)
        (root / "latest_signal.json").write_text(json.dumps({**pointer, "signal_id": "new"}))
        return rows

    monkeypatch.setattr(published, "read_execution_weight_rows", swap)
    result = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW)
    assert result["modes"][0]["status"] == "unavailable"
    assert result["rows"] == []


def test_public_http_signal_first_and_validator_do_not_touch_paper_commit(tmp_path, source, monkeypatch):
    from scripts import serve_public_dashboards as gateway

    add, _ = source
    add()
    monkeypatch.setattr(gateway, "build_published_signal_snapshot",
                        lambda *, repo_root, observed_at=None:
                        published.build_published_signal_snapshot(repo_root=repo_root, observed_at=NOW))
    monkeypatch.setattr(gateway, "committed_paper_read_guard", lambda *_: pytest.fail("must not read paper ledger"))
    code_root = Path(__file__).resolve().parents[1]
    server = gateway.PublicDashboardServer(
        ("127.0.0.1", 0), repo_root=tmp_path, audience="public",
        public_static_root=code_root / "services/public_dashboards",
        taifex_static_root=code_root / "services/taifex_dashboard",
        tw_static_root=code_root / "services/tw_day_trade_dashboard",
        shioaji_static_root=code_root / "services/shioaji_api_dashboard",
        openbb_static_root=code_root / "services/openbb_archive_dashboard",
        data_monitor_static_root=code_root / "services/data_monitor_dashboard",
        traffic_static_root=code_root / "services/traffic_dashboard",
        taifex_upstream="http://127.0.0.1:1", tw_upstream="http://127.0.0.1:1",
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    connection = HTTPConnection("127.0.0.1", server.server_address[1], timeout=5)
    try:
        connection.request("GET", "/tw-day-trade/api/published-signals")
        response = connection.getresponse()
        assert response.status == 200
        etag = response.getheader("ETag")
        body = json.loads(response.read())
        assert len(body["rows"]) == 2 and body["modes"][0]["status"] == "published"
        connection.request("GET", "/tw-day-trade/api/published-signals", headers={"If-None-Match": etag})
        response = connection.getresponse()
        assert response.status == 304
        response.read()
        connection.request("GET", "/tw-day-trade/published-signals.js?v=1")
        response = connection.getresponse()
        assert response.status == 200
        assert b"api/published-signals" in response.read()
        connection.request("GET", "/tw-day-trade/api/published-signals?date=2026-10-27")
        response = connection.getresponse()
        assert response.status == 400
        response.read()
    finally:
        connection.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_public_snapshot_uses_formal_roster_for_read_only_previews(tmp_path, source):
    from stockagent.live import tw_intraday_research_preview as preview

    add, configs = source
    add()
    markets = ("tw_day_trade_unit_mgda_projection_l1", "tw_day_trade_unit_mgda_2m_20261103")
    for market in markets:
        configs[market] = SimpleNamespace(enabled=True, day_trade_simulation_enabled=True,
                                           live_output_dir=tmp_path / "signals" / market, label=market)
        preview.publish(tmp_path, market=market, markets=markets,
            result=SimpleNamespace(summary={"market": market, "asof_date": DAY, "fold_id": 11,
                "day_trade_model_observation": "session_open", "checkpoint_fingerprint": "model",
                "config_fingerprint": "config"},
                weights_rows=[{"symbol": "2330", "target_weight": 0.2, "model_input_price": 1000.0,
                               "model_input_price_basis": "session_open", "model_input_price_source_date": DAY}]),
            prefetch=SimpleNamespace(received_at_utc=NOW, request_key="bound-request",
                                    snapshot=SimpleNamespace(source="private-source", timestamp=NOW.isoformat())),
            input_hash="f"*64, computed_at=NOW, release="pinned-code",
            prior={"session_date": "2026-10-27", "open_position_count": 1,
                   "engine_status": "critical_prior_inventory_liquidation"})

    payload = published.build_published_signal_snapshot(repo_root=tmp_path, observed_at=NOW)
    assert {mode["market"] for mode in payload["intraday_research"]} == set(markets)
    assert all(row["executable"] is False for row in payload["intraday_research"])
    assert {row["market"] for row in payload["rows"]} == {"m"}
    assert "private-source" not in json.dumps(payload)
    assert "model_input_price" not in json.dumps(payload)
